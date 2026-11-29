"""Validacion candidata de autorizacion BigQuery T21."""

import hashlib
from datetime import datetime, timezone

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec

from vinculacion_criptografica_f8 import leer_documento

QUALITY_SHA256 = (
    "b19da9a7bc0c801463003ad009223e5f"
    "5421204d5f83396f998d1fc89505439f"
)

PROJECT = "bvl-analytics-2026"
REGION = "southamerica-west1"

IDENTITY = (
    "sa-bvl-bigquery@"
    "bvl-analytics-2026.iam.gserviceaccount.com"
)


def exigir(condicion, mensaje):
    if not condicion:
        raise PermissionError(mensaje)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def validar_firma(raw, firma, pem):
    exigir(
        sha(pem) == QUALITY_SHA256,
        "Clave Quality incompatible",
    )

    clave = serialization.load_pem_public_key(pem)

    exigir(
        isinstance(clave, ec.EllipticCurvePublicKey)
        and isinstance(clave.curve, ec.SECP256R1),
        "Tipo de clave incompatible",
    )

    clave.verify(
        firma, raw, ec.ECDSA(hashes.SHA256())
    )

    return leer_documento(raw)


def validar_alcance(documento, contexto):
    exigir(
        documento["schema_version"]
        == "BVL-T21-BIGQUERY-AUTHORIZATION-v1",
        "Contrato incompatible",
    )

    exigir(
        documento["project"] == PROJECT
        and documento["region"] == REGION
        and documento["service_account"] == IDENTITY,
        "Identidad autorizada incompatible",
    )

    exigir(
        documento["bigquery_authorized"] is True
        and documento["gold_quality_approved"] is True
        and documento["delete_authorized"] is False
        and documento["truncate_authorized"] is False
        and documento["automatic_retries"] == 0,
        "Permisos incompatibles",
    )

    exigir(
        documento["affected_products"]
        == ["mercado_valor_diario"],
        "Productos fuera del alcance T21",
    )

    for campo in (
        "run_id",
        "attempt_id",
        "batch_id",
        "execution_scope_sha256",
        "executor_commit",
        "sql_sha256",
        "transfer_sha256",
        "gold_approval_sha256",
        "jobs_configuration_sha256",
        "reservation_authorization_sha256",
        "claim_authorization_sha256",
        "active_lock",
        "persistent_claim",
    ):
        exigir(
            documento[campo] == contexto[campo],
            "Vinculacion incompatible: " + campo,
        )

    def utc(valor):
        fecha = datetime.fromisoformat(
            valor.replace("Z", "+00:00")
        )

        exigir(
            fecha.utcoffset() is not None
            and fecha.utcoffset().total_seconds() == 0,
            "Fecha no UTC",
        )

        return fecha

    ahora = datetime.now(timezone.utc)

    exigir(
        utc(documento["not_before_utc"])
        <= ahora
        < utc(documento["expires_at_utc"]),
        "Autorizacion fuera de vigencia",
    )


def verificar_autorizacion(raw, firma, pem, contexto):
    documento = validar_firma(raw, firma, pem)

    validar_alcance(documento, contexto)

    return {
        "authorization_sha256": sha(raw),
        "signature_verified": True,
        "scope_verified": True,
        "submission_authorized": False,
    }
