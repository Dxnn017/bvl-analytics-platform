"""Planificador candidato. Ejecucion cloud bloqueada."""

import hashlib
from google.cloud import bigquery

PROJECT = "bvl-analytics-2026"
REGION = "southamerica-west1"

EXPECTED = {
    "mercado_valor_diario": 83186,
    "actividad_sab_diaria": 21911,
    "empresa_trimestre": 5158,
}


def job_id(parametros, operacion):
    identidad = "|".join([
        PROJECT,
        REGION,
        parametros["run_id"],
        parametros["attempt_id"],
        parametros["batch_id"],
        parametros["execution_scope_sha256"],
        operacion,
    ])

    return (
        "bvl_t21_" + operacion + "_"
        + hashlib.sha256(identidad.encode()).hexdigest()
    )


def planificar(parametros):
    if parametros["mercado_expected_rows"] != 56:
        raise ValueError("Conteo incompatible")

    return {
        "project": PROJECT,
        "region": REGION,
        "destination": (
            PROJECT
            + ".gold_analytics_staging.mercado_valor_diario_delta"
        ),
        "expected_delta_rows": 56,
        "load_job_id": job_id(parametros, "load"),
        "merge_job_id": job_id(parametros, "merge"),
        "reconcile_job_id": job_id(parametros, "reconcile"),
        "expected_final_counts": EXPECTED.copy(),
        "expected_total": sum(EXPECTED.values()),
        "automatic_retries": 0,
        "unknown_state_policy": "BLOCK_AND_RECOVER",
        "execution_authorized": False,
    }


def configuracion_carga():
    return bigquery.LoadJobConfig(
        source_format="PARQUET",
        create_disposition="CREATE_NEVER",
        write_disposition="WRITE_APPEND",
        autodetect=False,
        max_bad_records=0,
        ignore_unknown_values=False,
    )


def consulta_reconciliacion():
    return "\nUNION ALL\n".join(
        f"SELECT '{producto}' AS product, "
        f"COUNT(*) AS records_count "
        f"FROM `{PROJECT}.gold_analytics.{producto}`"
        for producto in EXPECTED
    )


def validar_conteos(filas):
    filas = list(filas)

    observados = {
        f["product"]: f["records_count"]
        for f in filas
    }

    if len(filas) != 3 or observados != EXPECTED:
        raise ValueError("Reconciliacion incompatible")

    return {
        "status": "COUNTS_VERIFIED",
        "counts": observados,
        "total_records": sum(observados.values()),
        "bigquery_committed": False,
        "visible_as_production": False,
    }


def ejecutar_productivo(*args, **kwargs):
    raise PermissionError(
        "T21_BIGQUERY_PENDING_QUALITY_AUTHORIZATION"
    )
