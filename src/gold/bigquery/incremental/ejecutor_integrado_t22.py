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


from exclusion_gold_t22 import (
    verificar_exclusion,
)


def verificar_exclusion_integrada(
    cliente, preparacion, exclusion
):
    if preparacion["status"] != "PENDING_OPERATIONAL_EXCLUSION":
        raise PermissionError("Preparacion incompatible")

    if exclusion.get("status") != "EXCLUSION_VERIFIED_CANDIDATE":
        raise PermissionError("Exclusion no verificada")

    refs = exclusion["references"]
    lock = exclusion["lock_document"]
    claim = exclusion["claim_document"]

    plan = preparacion["exclusion"]

    for campo in (
        "run_id", "attempt_id", "batch_id",
        "authorization_sha256",
    ):
        if not (
            lock[campo] == claim[campo] == preparacion[campo]
        ):
            raise PermissionError("Vinculacion incompatible")

    if refs["lock"]["uri"] != plan["active_lock_uri"]:
        raise PermissionError("Ruta lock incompatible")

    if refs["claim"]["uri"] != plan["persistent_claim_uri"]:
        raise PermissionError("Ruta claim incompatible")

    if claim["lock"] != refs["lock"]:
        raise PermissionError("Claim no vinculado al lock")

    if verificar_exclusion(cliente, refs["lock"], lock) is not True:
        raise PermissionError("Lock no verificado")

    if verificar_exclusion(cliente, refs["claim"], claim) is not True:
        raise PermissionError("Claim no verificado")

    return {
        "status": "EXCLUSION_BOUND_CANDIDATE",
        "run_id": preparacion["run_id"],
        "attempt_id": preparacion["attempt_id"],
        "batch_id": preparacion["batch_id"],
        "references": refs,
        "execution_authorized": False,
        "bigquery_committed": False,
        "visible_as_production": False,
        "ml_execution_allowed": False,
    }
