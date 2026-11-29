"""Verifica el acceso de solo lectura a BigQuery antes de conectar la App.

    python -m backend.verificar_bigquery

Sin costo y sin escrituras: usa credenciales ADC, lee metadatos de tablas (`get_table`) y
estima las consultas del backend con `dry_run` (BigQuery no las ejecuta ni las factura).
"""
from __future__ import annotations

import sys

from backend.config import cargar
from backend.indicadores import COLS_MERCADO
from backend.consultas import PRED_COLS
from scripts.integration import lectura as L

REQUERIDAS = {
    L.MERCADO: set(COLS_MERCADO) - {"fecha_ingesta"},
    L.SAB: set(L.SAB_COLS),
    "ml_predicciones_riesgo": set(PRED_COLS),
    "ml_corridas_registro": {"run_id", "modelo_version", "fecha_ejecucion_utc", "estado"},
}
OPCIONALES = {L.MERCADO: {"fecha_ingesta"},
              "ml_corridas_registro": {"attempt_id", "metricas_json", "modelo_uri"}}


def _mb(n):
    return f"{(n or 0) / 1e6:,.1f} MB"


def main() -> int:
    cfg = cargar(dict(__import__("os").environ, BVL_LECTURAS="bigquery"))
    print(f"Proyecto {cfg.proyecto} · dataset {cfg.dataset_gold} · región {cfg.region} · "
          f"tope por consulta {_mb(cfg.bq_max_bytes_billed)}\n")
    try:
        import google.auth
        cred, proyecto_adc = google.auth.default(scopes=["https://www.googleapis.com/auth/bigquery.readonly"])
    except Exception as exc:  # noqa: BLE001
        print("✖ No hay credenciales de Google (ADC) en esta máquina.\n"
              "  Ejecuta: gcloud auth application-default login\n"
              f"  Detalle: {exc}")
        return 2
    cuenta = getattr(cred, "service_account_email", None) or getattr(cred, "_account", None) or "usuario (ADC)"
    print(f"✔ Credenciales ADC: {cuenta} · proyecto de cuota {proyecto_adc or '—'}")
    from google.cloud import bigquery
    client = bigquery.Client(project=cfg.proyecto, location=cfg.region)
    fallas = 0
    for tabla, req in REQUERIDAS.items():
        ref = f"{cfg.proyecto}.{cfg.dataset_gold}.{tabla}"
        try:
            t = client.get_table(ref)
        except Exception as exc:  # noqa: BLE001
            fallas += 1
            print(f"✖ {tabla}: {type(exc).__name__}: {str(exc)[:200]}")
            continue
        cols = {f.name for f in t.schema}
        faltan, opc = sorted(req - cols), sorted(OPCIONALES.get(tabla, set()) - cols)
        part = t.time_partitioning.field if t.time_partitioning else "—"
        marca = "✖" if faltan else "✔"
        fallas += bool(faltan)
        print(f"{marca} {tabla}: {t.num_rows:,} filas · {_mb(t.num_bytes)} · partición {part} · "
              f"version_gold={t.labels.get('version_gold', '—')}"
              + (f"\n    faltan columnas requeridas: {', '.join(faltan)}" if faltan else "")
              + (f"\n    columnas opcionales ausentes: {', '.join(opc)}" if opc else ""))
    cfg_dry = bigquery.QueryJobConfig(dry_run=True, use_query_cache=False)
    pruebas = {
        "Indicadores de mercado (110 días)": f"SELECT {', '.join(sorted(REQUERIDAS[L.MERCADO]))} FROM {cfg.tabla(L.MERCADO)} "
                                             f"WHERE fecha >= DATE_SUB(CURRENT_DATE(), INTERVAL 110 DAY)",
        "Actividad SAB (90 días)": f"SELECT {', '.join(L.SAB_COLS)} FROM {cfg.tabla(L.SAB)} "
                                   f"WHERE fecha >= DATE_SUB(CURRENT_DATE(), INTERVAL 90 DAY)",
        "Predicciones ML": f"SELECT {', '.join(PRED_COLS)} FROM {cfg.tabla('ml_predicciones_riesgo')} "
                           f"WHERE fecha_corte >= DATE_SUB(CURRENT_DATE(), INTERVAL 90 DAY)",
        "Corridas ML": f"SELECT * FROM {cfg.tabla('ml_corridas_registro')}",
    }
    print()
    for nombre, sql in pruebas.items():
        try:
            job = client.query(sql, job_config=cfg_dry, location=cfg.region)
            b = job.total_bytes_processed
            ok = b <= cfg.bq_max_bytes_billed
            fallas += not ok
            print(f"{'✔' if ok else '✖'} {nombre}: dry run {_mb(b)}" + ("" if ok else " (supera BQ_MAX_BYTES_BILLED)"))
        except Exception as exc:  # noqa: BLE001
            fallas += 1
            print(f"✖ {nombre}: {type(exc).__name__}: {str(exc)[:200]}")
    print("\nListo para conectar la App en modo lectura BigQuery." if not fallas else
          f"\n{fallas} problema(s). Con 403, la cuenta necesita roles BigQuery Data Viewer (datasets) y Job User (proyecto).")
    return 0 if not fallas else 1


if __name__ == "__main__":
    sys.exit(main())
