"""Vinculacion estricta de identidad y configuracion BigQuery."""

import hashlib

from intencion_bigquery_gcs import canonico

PROJECT = "bvl-analytics-2026"
REGION = "southamerica-west1"


def huella_configuracion(configuracion):
    return hashlib.sha256(
        canonico(configuracion)
    ).hexdigest()


def construir_intencion(parametros, job_id, operacion, configuracion):
    if operacion not in (
        "load", "merge", "precheck", "reconcile", "verify_commit"):
        raise ValueError("Operacion incompatible")

    tipo = "load" if operacion == "load" else "query"

    if tipo not in configuracion:
        raise ValueError("Configuracion incompatible")

    return {
        "schema_version": "BVL-T21-BIGQUERY-INTENT-v1",
        "project": PROJECT,
        "location": REGION,
        "run_id": parametros["run_id"],
        "attempt_id": parametros["attempt_id"],
        "batch_id": parametros["batch_id"],
        "execution_scope_sha256": parametros[
            "execution_scope_sha256"
        ],
        "job_id": job_id,
        "operation": operacion,
        "configuration_sha256": huella_configuracion(
            configuracion
        ),
    }


def verificar_job(job, intencion, configuracion):
    raw = job.to_api_repr()
    ref = raw["jobReference"]

    esperado = {
        "projectId": intencion["project"],
        "location": intencion["location"],
        "jobId": intencion["job_id"],
    }

    for campo, valor in esperado.items():
        if ref.get(campo) != valor:
            raise ValueError(
                "Identidad incompatible: " + campo
            )

    if huella_configuracion(configuracion) != (
        intencion["configuration_sha256"]
    ):
        raise ValueError("Intencion alterada")

    if canonico(raw["configuration"]) != canonico(
        configuracion
    ):
        raise ValueError("Configuracion remota incompatible")

    estado = raw["status"]

    if estado.get("errorResult") or estado.get("errors"):
        raise RuntimeError("JOB_FAILED")

    if estado["state"] not in (
        "PENDING", "RUNNING", "DONE"
    ):
        raise RuntimeError("ESTADO_DESCONOCIDO")

    return {
        "job_id": ref["jobId"],
        "state": estado["state"],
        "configuration_verified": True,
        "completed": estado["state"] == "DONE",
    }
