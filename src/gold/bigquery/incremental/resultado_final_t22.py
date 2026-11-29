"""Resultado candidato Gold T22 para integracion Workflows."""

import hashlib
import re

from intencion_bigquery_gcs import canonico
from versionado_publicacion_t22 import versiones_esperadas

BUCKET = "bvl26-control-7f3a9c"

CONTEOS = {
    "mercado_valor_diario": 83186,
    "actividad_sab_diaria": 21911,
    "empresa_trimestre": 5158,
}

CONTROLES = {
    "historical_rows": 83130,
    "historical_modified_rows": 0,
    "inserted_rows": 56,
    "updated_rows": 0,
    "deleted_rows": 0,
    "duplicate_keys": 0,
    "invalid_keys": 0,
    "matching_delta_rows": 56,
}


def construir_resultado_candidato(
    parametros,
    conteos,
    controles,
    versiones,
    etiquetas,
):
    if conteos != CONTEOS:
        raise ValueError("Conteos incompatibles")

    if controles != CONTROLES:
        raise ValueError("Reconciliacion incompatible")

    esperado = versiones_esperadas(parametros)

    if versiones != esperado:
        raise ValueError("Versiones incompatibles")

    if etiquetas != esperado:
        raise ValueError("Etiquetas incompatibles")

    for campo in ("run_id", "attempt_id", "batch_id"):
        if not re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9_-]{0,255}",
            parametros[campo],
        ):
            raise ValueError("Identificador incompatible")

    informe = {
        "schema_version": "BVL-GOLD-RESULT-CANDIDATE-v1",
        "status": "RECONCILIATION_CANDIDATE",
        "product": "mercado_valor_diario",
        "run_id": parametros["run_id"],
        "attempt_id": parametros["attempt_id"],
        "batch_id": parametros["batch_id"],
        "previous_gold_version": (
            parametros["mercado_previous_version"]
        ),
        "candidate_gold_version": (
            parametros["mercado_new_version"]
        ),
        "applied_gold_version": None,
        "candidate_versions": dict(versiones),
        "metrics": dict(controles),
        "candidate_counts": dict(conteos),
        "total_gold_rows": sum(conteos.values()),
        "source_verified": False,
        "quality_verified": False,
        "cloud_execution": False,
        "bigquery_committed": False,
        "visible_as_production": False,
        "publication_authorized": False,
        "ml_execution_allowed": False,
    }

    return {
        "report": informe,
        "report_sha256": hashlib.sha256(
            canonico(informe)
        ).hexdigest(),
    }


def rutas_resultado(parametros):
    run = parametros["run_id"]
    attempt = parametros["attempt_id"]

    for valor in (run, attempt):
        if not re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9_-]{0,255}", valor
        ):
            raise ValueError("Identificador incompatible")

    base = f"gs://{BUCKET}/audit/gold/run_id={run}"

    return {
        "candidate_uri": (
            f"{base}/attempt_id={attempt}/"
            "resultado_run_candidato.json"
        ),
        "final_uri": f"{base}/resultado_run.json",
        "final_write_authorized": False,
    }
