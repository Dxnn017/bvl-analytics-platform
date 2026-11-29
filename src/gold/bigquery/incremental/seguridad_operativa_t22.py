"""Seguridad candidata Gold T22. Sin habilitacion productiva."""

import re
import hashlib
import json

from autorizacion_bigquery_t21 import (
    verificar_autorizacion,
)

CONTROL = "gs://bvl26-control-7f3a9c"


def canonico(documento):
    return json.dumps(
        documento,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode()


def identificador(valor):
    if not isinstance(valor, str) or not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}",
        valor,
    ):
        raise ValueError("Identificador invalido")

    return valor


def preparar_exclusion(contexto):
    run = identificador(contexto["run_id"])
    attempt = identificador(contexto["attempt_id"])

    raiz = (
        f"{CONTROL}/locks/recurrent/gold/"
        "mercado_valor_diario"
    )

    return {
        "schema_version": "BVL-GOLD-EXCLUSION-CANDIDATE-v1",
        "run_id": run,
        "attempt_id": attempt,
        "active_lock_uri": f"{raiz}/active.json",
        "persistent_claim_uri": (
            f"{raiz}/run_id={run}/"
            f"attempt_id={attempt}/claim.json"
        ),
        "if_generation_match": 0,
        "automatic_retries": 0,
        "automatic_release": False,
        "claim_delete_allowed": False,
        "execution_authorized": False,
    }


def verificar_seguridad_bigquery(
    raw, firma, pem, contexto
):
    exclusion = preparar_exclusion(contexto)

    resultado = verificar_autorizacion(
        raw, firma, pem, contexto
    )

    if (
        resultado.get("signature_verified") is not True
        or resultado.get("scope_verified") is not True
    ):
        raise PermissionError("Autorizacion incompatible")

    if resultado.get("authorization_sha256") != (
        hashlib.sha256(raw).hexdigest()
    ):
        raise PermissionError("Hash incompatible")

    return {
        "status": "SIGNED_SCOPE_VALIDATED_CANDIDATE",
        "authorization_sha256": resultado[
            "authorization_sha256"
        ],
        "exclusion": exclusion,
        "execution_authorized": False,
    }


def decidir_recuperacion(
    *,
    lock_state,
    claim_state,
    job_state,
    reconciliation_verified=False,
):
    if (
        lock_state == "ABSENT"
        and claim_state == "ABSENT"
        and job_state == "NOT_SUBMITTED"
    ):
        estado = "NEW_ATTEMPT_CANDIDATE"

    elif (
        lock_state == "VERIFIED"
        and claim_state == "VERIFIED"
        and job_state == "DONE"
        and reconciliation_verified is True
    ):
        estado = "INDEPENDENT_RELEASE_REVIEW"

    else:
        estado = "BLOCK_AND_RECOVER"

    return {
        "status": estado,
        "automatic_retry": False,
        "automatic_release": False,
        "delete_allowed": False,
        "execution_authorized": False,
    }


def construir_evidencia_recuperacion(
    contexto, estado, referencias
):
    exclusion = preparar_exclusion(contexto)

    if estado not in (
        "BLOCK_AND_RECOVER",
        "INDEPENDENT_RELEASE_REVIEW",
    ):
        raise ValueError("Estado incompatible")

    if not isinstance(referencias, list):
        raise ValueError("Referencias incompatibles")

    evidencia = {
        "schema_version": "BVL-GOLD-RECOVERY-CANDIDATE-v1",
        "run_id": exclusion["run_id"],
        "attempt_id": exclusion["attempt_id"],
        "status": estado,
        "references": referencias,
        "automatic_retry": False,
        "automatic_release": False,
        "execution_authorized": False,
    }

    evidencia["evidence_sha256"] = hashlib.sha256(
        canonico(evidencia)
    ).hexdigest()

    return evidencia


def ejecutar_productivo(*args, **kwargs):
    raise PermissionError(
        "PENDING_RATIFIED_GOLD_EXCLUSION_AND_AUTHORIZATION"
    )
