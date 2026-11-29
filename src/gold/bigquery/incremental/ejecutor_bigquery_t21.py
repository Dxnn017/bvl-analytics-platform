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


def recuperar_job(cliente, jid):
    from google.api_core.exceptions import NotFound

    try:
        job = cliente.get_job(
            jid,
            project=PROJECT,
            location=REGION,
            retry=None,
            timeout=60,
        )
    except NotFound:
        return None

    raw = job.to_api_repr()
    ref = raw["jobReference"]

    if (
        ref["projectId"] != PROJECT
        or ref["location"] != REGION
        or ref["jobId"] != jid
    ):
        raise ValueError("Identidad de job incompatible")

    return job


def estado_recuperacion(cliente, jid, marcador):
    from pathlib import Path

    job = recuperar_job(cliente, jid)

    if job is None:
        if Path(marcador).exists():
            raise RuntimeError(
                "JOB_INCIERTO: BLOCK_AND_RECOVER"
            )

        return {
            "status": "NOT_SUBMITTED",
            "job_id": jid,
            "confirmed": False,
        }

    raw = job.to_api_repr()
    estado = raw["status"]

    if estado.get("errorResult") or estado.get("errors"):
        raise RuntimeError(
            "JOB_FAILED: conservar reserva"
        )

    return {
        "status": estado["state"],
        "job_id": jid,
        "confirmed": estado["state"] == "DONE",
        "job": raw,
    }


def registrar_intencion(ruta, documento):
    import json
    import os

    raw = json.dumps(
        documento,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode()

    with open(ruta, "xb") as archivo:
        archivo.write(raw)
        archivo.flush()
        os.fsync(archivo.fileno())


def preparar_job_persistente(
    storage_cliente,
    bigquery_cliente,
    parametros,
    operacion,
    configuracion,
):
    from intencion_bigquery_gcs import (
        verificar_intencion,
        decidir_recuperacion,
    )

    from configuracion_job_t21 import (
        construir_intencion,
        verificar_job,
    )

    jid = job_id(parametros, operacion)

    documento = construir_intencion(
        parametros,
        jid,
        operacion,
        configuracion,
    )

    referencia = verificar_intencion(
        storage_cliente, documento
    )

    job = recuperar_job(bigquery_cliente, jid)

    estado = decidir_recuperacion(job, referencia)

    if estado == "NOT_SUBMITTED":
        return {
            "status": estado,
            "job_id": jid,
            "intent": documento,
            "submission_authorized": False,
            "configuration_verified": False,
        }

    verificacion = verificar_job(
        job, documento, configuracion
    )

    return {
        "status": estado,
        "job_id": jid,
        "intent_ref": referencia,
        "configuration_verified": True,
        "completed": verificacion["completed"],
        "submission_authorized": False,
    }
