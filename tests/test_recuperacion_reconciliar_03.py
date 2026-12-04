"""Recuperacion 03 de reconciliar (sin GCP)."""
import importlib.util
import json
from pathlib import Path

import pytest

DIR = Path(__file__).resolve().parents[1] / "ops/recuperacion_reconciliar_03"
spec = importlib.util.spec_from_file_location("rec03", DIR / "bootstrap.py")
B = importlib.util.module_from_spec(spec)
spec.loader.exec_module(B)
spec_g = importlib.util.spec_from_file_location("gen03", DIR / "generar_bootstrap.py")
G = importlib.util.module_from_spec(spec_g)
spec_g.loader.exec_module(G)
spec_a = importlib.util.spec_from_file_location("alc", DIR.parent / "cierre_gold_bloque4/analisis_alcance.py")
ALC = importlib.util.module_from_spec(spec_a)
spec_a.loader.exec_module(ALC)

CTX = {"run_id": "bvl-cotizaciones-20261127-caaf78e014-20261129T070055Z", "attempt_id": "gold-t22-20261129T220000Z",
       "batch_id": "bvl-gold-t21-20261129-002"}
# Bytes reales de remote_jobs/reconciliar/claim.json (generacion 1796006918737611).
CLAIM_REAL = ('{"attempt_id": "gold-t22-20261129T220000Z", "batch_id": "bvl-gold-t21-20261129-002", '
              '"executor_commit": "f74812e2f5ec626e6ada90990094d02645b7013a", "input_sha256": '
              '"7ff5ad4db010871897dafb07b982a9c58d7b362ed2c7a0bc5c566c16b6a26ceb", "run_id": '
              '"bvl-cotizaciones-20261127-caaf78e014-20261129T070055Z", "stage": "reconciliar"}')


def test_bootstrap_generado_con_adapter_v2_exacto():
    assert (DIR / "bootstrap.py").read_text(encoding="utf-8") == G.generar()
    assert B.ADAPTER is not None and __import__("hashlib").sha256(B.ADAPTER.encode()).hexdigest() == B.ADAPTER_V2_SHA


def test_alcance_sin_hallazgos():
    assert ALC.analizar((DIR / "bootstrap.py").read_text(encoding="utf-8")) == set()


def test_claim_estandar_coincide_con_el_claim_real():
    c = B.claim_estandar("reconciliar", "7ff5ad4db010871897dafb07b982a9c58d7b362ed2c7a0bc5c566c16b6a26ceb", CTX)
    assert json.dumps(c, sort_keys=True) == CLAIM_REAL


def test_recibo_estandar_formato_del_bootstrap_de_etapas():
    raw = B.recibo_estandar("reconciliar", "abc", {"status": "FINAL_READONLY_REVIEW_READY", "total_rows": 110255})
    d = json.loads(raw)
    assert d == {"stage": "reconciliar", "input_sha256": "abc", "quality_review_required": True,
                 "result": {"status": "FINAL_READONLY_REVIEW_READY", "total_rows": 110255}}
    assert raw == json.dumps(d, sort_keys=True).encode()


ORIG = {"authorization_id": "gold-t22-20261129T220000Z-bigquery", "not_before_utc": "2026-11-29T22:44:26Z",
        "expires_at_utc": "2026-11-30T00:39:31Z", "operational_payload_sha256": "002f", "sql_sha256": "e92e"}


def test_renovacion_valida_y_rechazos():
    B.verificar_renovacion(ORIG, {**ORIG, "authorization_id": ORIG["authorization_id"] + "-recovery-02",
                                  "not_before_utc": "2026-11-30T01:30:00Z", "expires_at_utc": "2026-11-30T09:30:00Z"})
    with pytest.raises(RuntimeError, match="vinculados"):
        B.verificar_renovacion(ORIG, {**ORIG, "authorization_id": "x", "operational_payload_sha256": "otro"})
    with pytest.raises(RuntimeError, match="identificador"):
        B.verificar_renovacion(ORIG, {**ORIG, "expires_at_utc": "2026-11-30T09:30:00Z"})


def test_no_presenta_escrituras_bigquery():
    src = (DIR / "bootstrap_plantilla.py").read_text(encoding="utf-8")
    for prohibido in (".query(", "load_table", ".delete(", "insert_rows", "copy_table"):
        assert prohibido not in src
    assert "bigquery_writes_allowed'] is False" in src and "claim_delete_allowed'] is False" in src
    assert "if_generation_match=0" in src


def test_solicitud_firmable_coherente():
    doc = json.loads((DIR.parents[1] / "docs/evidencias/recuperacion_reconciliar_03/recovery_authorization.json").read_text())
    assert doc["bootstrap_sha256"] == __import__("hashlib").sha256((DIR / "bootstrap.py").read_bytes()).hexdigest()
    assert doc["stage"] == "reconciliar" and doc["bigquery_writes_allowed"] is False and doc["expires_at_utc"] <= "2026-11-30T06:00:00Z"
    assert doc["original_claim"]["generation"] == "1796006918737611"
    assert doc["operational_authorization"]["uri"].endswith("bigquery-02/bigquery_authorization_renovada.json")
