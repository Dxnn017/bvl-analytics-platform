"""Integracion interna de seguridad y secuencia BigQuery."""

from entrada_workflow_t22 import validar_entrada

from seguridad_operativa_t22 import (
    verificar_seguridad_bigquery,
    preparar_exclusion,
)

from secuencia_bigquery_t22 import (
    _ejecutar_secuencia_supervisada,
)


def preparar_ejecucion(
    evento,
    parametros,
    autorizacion_raw,
    firma,
    pem,
    contexto,
):
    entrada = validar_entrada(evento)

    for campo in ("run_id", "attempt_id"):
        if not (
            entrada[campo]
            == parametros[campo]
            == contexto[campo]
        ):
            raise PermissionError(
                "Contexto incompatible: " + campo
            )

    if parametros["batch_id"] != contexto["batch_id"]:
        raise PermissionError("Batch incompatible")

    seguridad = verificar_seguridad_bigquery(
        autorizacion_raw,
        firma,
        pem,
        contexto,
    )

    if seguridad["status"] != (
        "SIGNED_SCOPE_VALIDATED_CANDIDATE"
    ):
        raise PermissionError("Seguridad incompatible")

    exclusion = preparar_exclusion(contexto)

    return {
        "status": "PENDING_OPERATIONAL_EXCLUSION",
        "run_id": entrada["run_id"],
        "attempt_id": entrada["attempt_id"],
        "batch_id": contexto["batch_id"],
        "authorization_sha256": seguridad[
            "authorization_sha256"
        ],
        "exclusion": exclusion,
        "bigquery_committed": False,
        "visible_as_production": False,
        "ml_execution_allowed": False,
    }


def ejecutar_bigquery_integrado(
    evento,
    parametros,
    autorizacion_raw,
    firma,
    pem,
    contexto,
):
    resultado = preparar_ejecucion(
        evento,
        parametros,
        autorizacion_raw,
        firma,
        pem,
        contexto,
    )

    # No ejecutar hasta verificar lock y claim reales,
    # identidad operativa y configuracion firmada.
    return resultado
