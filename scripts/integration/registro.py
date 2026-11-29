"""Publicación transaccional e idempotente de predicciones y auditoría.

Cada corrida se identifica por (run_id, attempt_id); el run_id llega del workflow de ingesta.
- Publicación final (ENABLE_FINAL_GOLD_WRITE=true): MERGE en ml_predicciones_riesgo y fila
  estado=PUBLICADO en ml_corridas_registro, en una transacción.
- Sin publicación final (predeterminado): las predicciones y el registro quedan solo en
  staging (`ml_analytics_staging.ml_pred_<run>_a<attempt>` y `ml_corridas_<run>_a<attempt>`,
  estado=PROCESADO). Local: misma lógica con `--db` (final) y `--staging-db`.
Las tablas staging no se borran (el dataset expira a los 7 días) y nunca se sobrescriben.
"""
import json
import re
import sqlite3
from datetime import datetime, timezone
from itertools import chain
from pathlib import Path

PRED = "ml_predicciones_riesgo"
RUN = "ml_corridas_registro"
KEY = ("nemonico", "fecha_corte", "horizonte_dias", "modelo_version")
RUN_KEY = ("run_id", "attempt_id")
VERS = ("version_gold_mercado", "version_gold_sab", "version_gold_empresa")
COMPARE = ("hash_features_entrada", *VERS)
PUBLICADO, PROCESADO = "PUBLICADO", "PROCESADO"
IDENT = re.compile(r"^[A-Za-z0-9_-]{1,91}$")   # run_id oficial F8: hasta 91 caracteres
COUNT_COLS = ("fecha_corte_min", "fecha_corte_max", "registros_evaluados", "registros_insertados",
              "registros_actualizados", "cambios_clase_detectados")


def sufijo(run_id, attempt_id):
    if not IDENT.match(str(run_id)) or not IDENT.match(str(attempt_id)):
        raise ValueError("run_id y attempt_id solo admiten letras, dígitos, '-' y '_'.")
    return f"{str(run_id).replace('-', '_')}_a{str(attempt_id).replace('-', '_')}"


def audit(args, run_id, report):
    final = bool(getattr(args, "publicar_final", False))
    return dict(run_id=run_id, attempt_id=str(getattr(args, "attempt_id", "1")), tipo_ejecucion=args.env,
                modelo_version=args.version, f1_clase_minoritaria=report["modelo"]["f1_alto"],
                f1_baseline_minoritaria=report["baseline"]["f1_alto"],
                versiones_gold_json=json.dumps(dict(zip(VERS, args.gold))),
                metricas_json=json.dumps(report), modelo_uri=str(getattr(args, "model", "") or ""),
                estado=PUBLICADO if final else PROCESADO,
                fecha_ejecucion_utc=datetime.now(timezone.utc).isoformat())


def _tipo(v):
    return "INTEGER" if isinstance(v, int) and not isinstance(v, bool) else "REAL" if isinstance(v, float) else "TEXT"


def _tabla_registro(con, log):
    """Crea o migra ml_corridas_registro local a clave (run_id, attempt_id) sin perder filas."""
    info = con.execute(f"PRAGMA table_info({RUN})").fetchall()
    if not info:
        defs = ",".join(f"{k} {_tipo(v)}" for k, v in log.items())
        con.execute(f"CREATE TABLE {RUN} ({defs}, PRIMARY KEY({','.join(RUN_KEY)}))")
        return
    cols = {r[1]: r[2] for r in info}
    for k, v in log.items():
        if k not in cols:
            con.execute(f"ALTER TABLE {RUN} ADD COLUMN {k} {_tipo(v)}")
            cols[k] = _tipo(v)
    pk = [r[1] for r in sorted(info, key=lambda r: r[5]) if r[5]]
    if pk != list(RUN_KEY):
        nombres = list(cols)
        defs = ",".join(f"{k} {t or 'TEXT'}" for k, t in cols.items())
        sel = ",".join("COALESCE(attempt_id,'1')" if k == "attempt_id" else k for k in nombres)
        con.execute(f"CREATE TABLE {RUN}_nueva ({defs}, PRIMARY KEY({','.join(RUN_KEY)}))")
        con.execute(f"INSERT INTO {RUN}_nueva ({','.join(nombres)}) SELECT {sel} FROM {RUN}")
        con.execute(f"DROP TABLE {RUN}")
        con.execute(f"ALTER TABLE {RUN}_nueva RENAME TO {RUN}")


def local(rows, db, log):
    log = dict(log)
    log.setdefault("attempt_id", "1")
    rows = iter(rows)
    first = next(rows)
    cols = list(first)
    types = {k: "REAL" for k in ("score_riesgo","frecuencia_cotizacion_20d","volatilidad_20d_pct",
                                 "hhi_mercado_fecha", *(f"probabilidad_clase_{i}" for i in range(3)))}
    types.update(clase_predicha="INTEGER", horizonte_dias="INTEGER")
    placeholders = ",".join("?" for _ in cols)
    updates = ",".join(f"{k}=excluded.{k}" for k in cols if k not in KEY)
    where = " AND ".join(f"{k}=?" for k in KEY)
    Path(db).parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(db) as con:
        con.execute("BEGIN IMMEDIATE")
        defs = ",".join(f"{k} {types.get(k,'TEXT')}" for k in cols)
        con.execute(f"CREATE TABLE IF NOT EXISTS {PRED} ({defs}, PRIMARY KEY ({','.join(KEY)}))")
        n = ins = upd = changes = 0
        lo = hi = first["fecha_corte"]
        for row in chain([first], rows):
            n += 1
            lo, hi = min(lo,row["fecha_corte"]), max(hi,row["fecha_corte"])
            old = con.execute(f"SELECT clase_predicha,{','.join(COMPARE)} FROM {PRED} WHERE {where}",
                              tuple(row[k] for k in KEY)).fetchone()
            if old and old[1:] == tuple(row[k] for k in COMPARE):
                continue
            ins += old is None
            upd += old is not None
            changes += bool(old and old[0] != row["clase_predicha"])
            con.execute(f"INSERT INTO {PRED} ({','.join(cols)}) VALUES ({placeholders}) "
                        f"ON CONFLICT ({','.join(KEY)}) DO UPDATE SET {updates}",tuple(row[k] for k in cols))
        log.update(fecha_corte_min=lo,fecha_corte_max=hi,registros_evaluados=n,registros_insertados=ins,
                   registros_actualizados=upd,cambios_clase_detectados=changes)
        _tabla_registro(con, log)
        # (run_id, attempt_id) repetido ⇒ IntegrityError: un intento nunca se sobrescribe
        con.execute(f"INSERT INTO {RUN} ({','.join(log)}) VALUES ({','.join('?' for _ in log)})",tuple(log.values()))


REGISTRY_SCHEMA = (("run_id", "STRING"), ("attempt_id", "STRING"), ("tipo_ejecucion", "STRING"),
                   ("fecha_corte_min", "DATE"), ("fecha_corte_max", "DATE"), ("registros_evaluados", "INT64"),
                   ("registros_insertados", "INT64"), ("registros_actualizados", "INT64"),
                   ("cambios_clase_detectados", "INT64"), ("modelo_version", "STRING"),
                   ("f1_clase_minoritaria", "FLOAT64"), ("f1_baseline_minoritaria", "FLOAT64"),
                   ("versiones_gold_json", "STRING"), ("metricas_json", "STRING"), ("modelo_uri", "STRING"),
                   ("estado", "STRING"), ("fecha_ejecucion_utc", "TIMESTAMP"))


def persist(preds, args, run_id, report):
    log = audit(args, run_id, report)
    final = log["estado"] == PUBLICADO
    if args.env == "local":
        local((r.asDict() for r in preds.collect()), args.db if final else args.staging_db, log)
        return
    from google.cloud import bigquery
    proyecto = getattr(args, "project", "bvl-analytics-2026")
    gold = f"{proyecto}.{getattr(args, 'gold_dataset', 'gold_analytics')}"
    staging = getattr(args, "staging_dataset", f"{proyecto}.ml_analytics_staging")
    client = bigquery.Client(project=proyecto, location=getattr(args, "region", "southamerica-west1"))
    suf = sufijo(run_id, log["attempt_id"])
    stage = f"{staging}.ml_pred_{suf}"
    target, registry = f"`{gold}.{PRED}`", f"`{gold}.{RUN}`"
    on = " AND ".join(f"t.{k}=s.{k}" for k in KEY)
    diff = " OR ".join(f"t.{k} IS DISTINCT FROM s.{k}" for k in COMPARE)
    sets = ",".join(f"{k}=s.{k}" for k in preds.columns if k not in KEY)
    # Sin borrado posterior: staging expira por política del dataset (7 días) y sirve de evidencia.
    # mode("errorifexists"): un (run_id, attempt_id) repetido falla en lugar de sobrescribir.
    preds.write.format("bigquery").option("writeMethod", "direct").option("table", stage).mode("errorifexists").save()
    params = [bigquery.ScalarQueryParameter(k, "FLOAT64" if isinstance(v, float) else
              "TIMESTAMP" if k == "fecha_ejecucion_utc" else "STRING", v) for k, v in log.items()]
    conteos = (f"SELECT {','.join('@'+k for k in log)},MIN(s.fecha_corte),MAX(s.fecha_corte),COUNT(*),"
               f"COUNTIF(t.nemonico IS NULL),COUNTIF(t.nemonico IS NOT NULL AND ({diff})),"
               f"COUNTIF(t.clase_predicha != s.clase_predicha AND ({diff})) "
               f"FROM `{stage}` s LEFT JOIN {target} t ON {on}")
    if final:
        cols = ",".join(preds.columns)
        sql = f"""
        BEGIN TRANSACTION;
        INSERT INTO {registry} ({','.join(log)},{','.join(COUNT_COLS)})
        {conteos};
        MERGE {target} t USING `{stage}` s ON {on}
        WHEN MATCHED AND ({diff}) THEN UPDATE SET {sets}
        WHEN NOT MATCHED THEN INSERT ({cols}) VALUES ({','.join('s.'+c for c in preds.columns)});
        COMMIT TRANSACTION;
        """
        client.query(sql, job_config=bigquery.QueryJobConfig(query_parameters=params)).result()
        return
    fila = list(client.query(conteos, job_config=bigquery.QueryJobConfig(query_parameters=params)).result())[0]
    valores = dict(zip((*log, *COUNT_COLS), fila.values()))
    valores = {k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in valores.items()}
    schema = [bigquery.SchemaField(n, t) for n, t in REGISTRY_SCHEMA]
    client.load_table_from_json([valores], f"{staging}.ml_corridas_{suf}", job_config=bigquery.LoadJobConfig(
        schema=schema, write_disposition="WRITE_EMPTY", create_disposition="CREATE_IF_NEEDED")).result()
