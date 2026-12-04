"""Copia de SOLO LECTURA de las tablas Gold de BigQuery a CSV locales para el pipeline ML local.

    python -m backend.exportar_gold                       # → outputs/tmp/gold_bigquery/<version>/

Lee las tres tablas que usa scripts/processing/riesgo.py con las columnas y tipos de
config/diccionario_gold.csv (el mismo contrato que valida Spark en FAILFAST) y escribe
`versiones_gold.json`. La versión se toma de la etiqueta `version_gold` de cada tabla; si la
etiqueta aún no existe, de --version (la versión oficial comunicada por el equipo), y queda
anotado en `origen_version`. No escribe nada en GCP. Tope de bytes: BQ_MAX_BYTES_BILLED.
"""
from __future__ import annotations

import argparse
import csv
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from backend.config import RAIZ

TABLAS = ("mercado_valor_diario", "actividad_sab_diaria", "empresa_trimestre")
VERSION_FASE7 = "v01-gold-v3-20261128t175208z-067ad9ef"
ENTEROS = ("int", "bigint")


def diccionario(path: Path = RAIZ / "config/diccionario_gold.csv") -> dict[str, list[tuple[str, str]]]:
    out: dict[str, list[tuple[str, str]]] = {}
    with path.open(encoding="utf8") as f:
        for r in csv.DictReader(f):
            out.setdefault(r["producto"], []).append((r["columna"], r["spark_type"]))
    return out


def tipar(df: pd.DataFrame, columnas: list[tuple[str, str]]) -> pd.DataFrame:
    """Tipos compatibles con el esquema Spark: enteros sin '.0', fechas ISO, booleanos true/false."""
    d = df.copy()
    for col, tipo in columnas:
        if tipo in ENTEROS:
            d[col] = pd.to_numeric(d[col], errors="coerce").astype("Int64")
        elif tipo == "date":
            d[col] = pd.to_datetime(d[col], errors="coerce").dt.strftime("%Y-%m-%d")
        elif tipo == "boolean":
            d[col] = d[col].map({True: "true", False: "false"})
    return d[[c for c, _ in columnas]]


def exportar(destino: Path | None = None, version: str = VERSION_FASE7, client=None,
             proyecto: str | None = None, dataset: str | None = None, region: str | None = None,
             max_bytes: int | None = None) -> dict:
    from google.cloud import bigquery
    proyecto = proyecto or os.getenv("GCP_PROJECT", "bvl-analytics-2026")
    dataset = dataset or os.getenv("GOLD_DATASET", "gold_analytics")
    region = region or os.getenv("GCP_REGION", "southamerica-west1")
    max_bytes = int(max_bytes or os.getenv("BQ_MAX_BYTES_BILLED", 1_000_000_000))
    client = client or bigquery.Client(project=proyecto, location=region)
    dic = diccionario()
    versiones, origen, filas = {}, {}, {}
    for t in TABLAS:
        meta = client.get_table(f"{proyecto}.{dataset}.{t}")
        etiqueta = (meta.labels or {}).get(os.getenv("GOLD_VERSION_LABEL", "version_gold"))
        versiones[t] = etiqueta or version
        origen[t] = "etiqueta version_gold" if etiqueta else "versión oficial comunicada por el equipo (tabla sin etiqueta)"
    carpeta = Path(destino or RAIZ / "outputs/tmp/gold_bigquery" / versiones["mercado_valor_diario"])
    carpeta.mkdir(parents=True, exist_ok=True)
    cfg = bigquery.QueryJobConfig(maximum_bytes_billed=max_bytes)
    for t in TABLAS:
        cols = ", ".join(c for c, _ in dic[t])
        df = client.query(f"SELECT {cols} FROM `{proyecto}.{dataset}.{t}`", job_config=cfg, location=region).to_dataframe()
        tipar(df, dic[t]).to_csv(carpeta / f"{t}.csv", index=False)
        filas[t] = int(len(df))
    (carpeta / "versiones_gold.json").write_text(json.dumps(versiones, indent=2), encoding="utf-8")
    info = dict(origen="bigquery", proyecto=proyecto, dataset=dataset, exportado_utc=datetime.now(timezone.utc).isoformat(),
                filas=filas, versiones=versiones, origen_version=origen)
    (carpeta / "origen.json").write_text(json.dumps(info, indent=2, ensure_ascii=False), encoding="utf-8")
    return dict(info, carpeta=str(carpeta))


def main():
    p = argparse.ArgumentParser(description="Copia de solo lectura de Gold (BigQuery) a CSV locales")
    p.add_argument("--destino", type=Path)
    p.add_argument("--version", default=VERSION_FASE7, help="Versión oficial si las tablas aún no tienen etiqueta version_gold")
    a = p.parse_args()
    info = exportar(a.destino, a.version)
    print(json.dumps(info, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
