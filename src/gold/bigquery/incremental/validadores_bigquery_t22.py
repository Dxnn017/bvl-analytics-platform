"""Validacion de resultados BigQuery T22."""

from configuracion_job_t21 import (
    construir_intencion,
    verificar_job,
)

from ejecutor_bigquery_t21 import job_id

from reconciliacion_t21 import (
    PREVIO,
    POSTERIOR,
    validar,
)


def verificar_job_final(
    job, parametros, operacion, configuracion
):
    intencion = construir_intencion(
        parametros,
        job_id(parametros, operacion),
        operacion,
        configuracion,
    )

    resultado = verificar_job(
        job, intencion, configuracion
    )

    if resultado["completed"] is not True:
        raise RuntimeError("JOB_NO_FINALIZADO")

    return resultado


def validar_consulta_final(
    job, parametros, operacion, configuracion
):
    esperados = {
        "precheck": PREVIO,
        "reconcile": POSTERIOR,
    }

    if operacion not in esperados:
        raise ValueError("Operacion incompatible")

    identidad = verificar_job_final(
        job, parametros, operacion, configuracion
    )

    filas = list(job.result(
        retry=None,
        job_retry=None,
        timeout=60,
    ))

    if len(filas) != 1:
        raise ValueError("Resultado ambiguo")

    observado = dict(filas[0])

    validar(observado, esperados[operacion])

    return {
        "verified": True,
        "job_id": identidad["job_id"],
        "operation": operacion,
        "metrics": observado,
    }


def validar_merge_final(
    job, parametros, configuracion
):
    identidad = verificar_job_final(
        job, parametros, "merge", configuracion
    )

    job.result(
        retry=None,
        job_retry=None,
        timeout=60,
    )

    raw = job.to_api_repr()

    if raw["statistics"]["query"].get(
        "statementType"
    ) != "SCRIPT":
        raise ValueError("MERGE transaccional incompatible")

    return {
        "verified": True,
        "job_id": identidad["job_id"],
        "script_completed": True,
        "commit_independently_verified": False,
    }
