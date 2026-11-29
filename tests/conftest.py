"""Proyecto temporal con lotes Gold sintéticos y predicciones publicadas por registro.local.

No ejecuta Spark: las predicciones son deterministas a partir del snapshot, pero se
publican con la misma rutina transaccional e idempotente del pipeline.
"""
import hashlib
import json
from pathlib import Path

import pandas as pd
import pytest
import streamlit as st

from scripts.ingestion.muestra import generate
from scripts.integration import lectura as L
from scripts.integration.registro import local
from scripts.processing.etiqueta import CLASES, HORIZON

RAIZ_REPO = Path(__file__).resolve().parents[1]
APP = str(RAIZ_REPO / "app.py")


def predicciones(gold_dir, version, desde="2024-05-01", nemonicos=("SIM0", "SIM1", "SIM2", "SIM5")):
    m = pd.read_csv(Path(gold_dir) / "mercado_valor_diario.csv")
    m = m[m["nemonico"].isin(nemonicos) & (m["fecha"] >= desde)]
    sesgo = 0.15 if version == "v2" else 0.0
    rows = []
    for _, r in m.iterrows():
        score = min(1.0, abs(r["retorno_diario_pct"]) / 4 + (0.5 if r["monto_negociado"] > 50000 else 0) + sesgo)
        clase = 2 if score >= 0.6 else 1 if score >= 0.3 else 0
        firma = json.dumps([r["nemonico"], r["fecha"], r["retorno_diario_pct"], r["monto_negociado"]])
        rows.append(dict(nemonico=r["nemonico"], ruc=str(r["ruc"]), fecha_corte=r["fecha"], horizonte_dias=HORIZON,
                         clase_predicha=clase, etiqueta_riesgo=CLASES[clase], score_riesgo=float(score),
                         frecuencia_cotizacion_20d=0.7, volatilidad_20d_pct=1.0, hhi_mercado_fecha=5200.0,
                         modelo_nombre="RandomForest", modelo_version=version, run_id="",
                         version_gold_mercado="muestra1", version_gold_sab="muestra1", version_gold_empresa="muestra1",
                         hash_features_entrada=hashlib.sha256(firma.encode()).hexdigest(),
                         fecha_prediccion_utc="2026-11-28T00:00:00"))
    return rows


def publicar(db, rows, run_id):
    rows = [dict(r, run_id=run_id) for r in rows]
    local(rows, db, dict(run_id=run_id, tipo_ejecucion="local", modelo_version=rows[0]["modelo_version"],
                         f1_clase_minoritaria=0.5, f1_baseline_minoritaria=0.0, versiones_gold_json="{}",
                         estado="OK", fecha_ejecucion_utc=f"2026-11-28T00:00:{run_id[-2:]:0>2}+00:00"))


@pytest.fixture
def proyecto(tmp_path, monkeypatch):
    """Raíz temporal con data/sample (lote 1), outputs/tmp/lote2 y una SQLite publicada con el lote 1."""
    lote1, lote2 = tmp_path / "data/sample", tmp_path / "outputs/tmp/lote2"
    generate(lote1, 1)
    generate(lote2, 2)
    db = tmp_path / "outputs/riesgo.sqlite"
    publicar(db, predicciones(lote1, "v1"), "run01")
    monkeypatch.setattr(L, "RAIZ", tmp_path)
    monkeypatch.setenv("ML_DB", str(db))
    monkeypatch.setenv("DATA_BACKEND", "sample")
    monkeypatch.setenv("ML_EVALUACION", str(tmp_path / "no-existe.json"))
    monkeypatch.delenv("GOLD_DIR", raising=False)
    st.cache_data.clear()
    return dict(raiz=tmp_path, db=db, lote1=lote1, lote2=lote2)
