"""Transporte interno de consultas BigQuery T21."""

from ejecutor_bigquery_t21 import (
    PROJECT,
    REGION,
    preparar_job_persistente,
    recuperar_job,
)

from intencion_bigquery_gcs import registrar_intencion
from configuracion_job_t21 import verificar_job


def _presentar_consulta_supervisada(
    storage_cliente,
    bigquery_cliente,
    parametros,
    operacion,
    sql,
    config,
    verificar_autorizacion_operativa,
):
    if operacion not in (
        "precheck", "merge", "reconcile", "verify_commit"):
        raise ValueError("Operacion incompatible")

    raw = config.to_api_repr()
    consulta = raw["query"]

    if consulta.get("useLegacySql") is not False:
        raise ValueError("Se requiere GoogleSQL")

    if consulta.get("useQueryCache") is not False:
        raise ValueError("Cache no autorizada")

    if int(consulta.get("maximumBytesBilled", 0)) <= 0:
        raise ValueError("Limite de facturacion requerido")

    consulta["query"] = sql

    verificar_autorizacion_operativa(
        parametros, operacion, raw
    )

    estado = preparar_job_persistente(
        storage_cliente,
        bigquery_cliente,
        parametros,
        operacion,
        raw,
    )

    jid = estado["job_id"]

    if estado["status"] in ("PENDING", "RUNNING"):
        return estado

    if estado["status"] == "DONE":
        return estado

    if estado["status"] != "NOT_SUBMITTED":
        raise RuntimeError("ESTADO_DESCONOCIDO")

    intencion = estado["intent"]

    verificar_autorizacion_operativa(
        parametros, operacion, raw
    )

    intent_ref = registrar_intencion(
        storage_cliente, intencion
    )

    verificar_autorizacion_operativa(
        parametros, operacion, raw
    )

    try:
        job = bigquery_cliente.query(
            sql,
            job_config=config,
            job_id=jid,
            project=PROJECT,
            location=REGION,
            retry=None,
            job_retry=None,
            timeout=60,
        )
    except Exception as exc:
        raise RuntimeError(
            "QUERY_INCIERTA: BLOCK_AND_RECOVER"
        ) from exc

    resultado = verificar_job(
        job, intencion, raw
    )

    return {
        "status": resultado["state"],
        "job_id": jid,
        "operation": operacion,
        "intent_ref": intent_ref,
        "configuration_verified": True,
        "bigquery_committed": False,
        "visible_as_production": False,
    }
