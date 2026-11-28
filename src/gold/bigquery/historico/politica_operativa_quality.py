"""Politica externa firmada para el ejecutor historico.

El commit definitivo se ratifica fuera del repositorio.
No construye clientes ni autoriza operaciones por si sola.
"""

import hashlib
import json
import re

from datetime import datetime, timezone
from pathlib import Path

from cryptography.hazmat.primitives import (
    hashes,
    serialization,
)

from cryptography.hazmat.primitives.asymmetric import ec


PROJECT = "bvl-analytics-2026"

REGION = "southamerica-west1"

ACCOUNT = (
    "sa-bvl-bigquery@"
    "bvl-analytics-2026.iam.gserviceaccount.com"
)

OPERATOR = "pieroalexismendozasantos@gmail.com"

BATCH = "bq_hist_20261128_067ad9ef"

VERSION = "v01-gold-v3-20261128t175208z-067ad9ef"

SNAPSHOT = (
    "f308680381ab47131bcca8a42d77564e"
    "983b9e7d16eb3a17f564f66d8c8c2d4f"
)

# Pendiente de ratificacion independiente por Quality.
# No debe recibirse como argumento CLI ordinario.
# Referencia criptografica acreditada por Lizeth.
# No equivale a ratificacion operativa de la clave.
QUALITY_KEY_SHA256_ACREDITADO = (
    "b19da9a7bc0c801463003ad009223e5f"
    "5421204d5f83396f998d1fc89505439f"
)

QUALITY_KMS_REFERENCE = (
    "projects/bvl-analytics-2026/"
    "locations/southamerica-west1/"
    "keyRings/bvl-bronze-release-329c/"
    "cryptoKeys/quality-approved-signer/"
    "cryptoKeyVersions/1"
)

QUALITY_KMS_ALGORITHM = "EC_SIGN_P256_SHA256"

# Mantener bloqueada la activacion productiva.
QUALITY_KEY_SHA256_RATIFICADO = None


def exigir(condicion, mensaje):

    if not condicion:

        raise ValueError(mensaje)


def sha(datos):

    return hashlib.sha256(datos).hexdigest()


def utc(valor):

    exigir(
        isinstance(valor, str)
        and valor.endswith("Z"),
        "Fecha UTC incompatible"
    )

    return datetime.fromisoformat(
        valor[:-1] + "+00:00"
    )


def sin_duplicados(pares):

    documento = {}

    for clave, valor in pares:

        exigir(
            clave not in documento,
            "Campo JSON duplicado"
        )

        documento[clave] = valor

    return documento


def alcance_politica(commit):

    exigir(
        isinstance(commit, str)
        and re.fullmatch(
            r"[a-f0-9]{40}",
            commit,
        ) is not None,
        "Commit Git incompatible"
    )

    return {
        "executor_commit": commit,
        "project": PROJECT,
        "region": REGION,
        "service_account": ACCOUNT,
        "operator": OPERATOR,
        "batch_id": BATCH,
        "gold_version": VERSION,
        "snapshot_sha256": SNAPSHOT,
        "max_query_bytes": 104857600,
        "max_attempt_bytes": 5368709120,
        "max_load_jobs": 3,
        "automatic_retries": 0,
        "token_lifetime_seconds": 900,
        "final_truncate": False,
        "gold_mutation_allowed": False,
        "final_authorization_required": True,
        "staging_authorization_required": True,
    }


def _validar(
    raw,
    firma,
    clave,
    *,
    huella_confiable,
    commit,
    now,
):

    exigir(
        isinstance(huella_confiable, str)
        and re.fullmatch(
            r"[a-f0-9]{64}",
            huella_confiable,
        ) is not None,
        "Huella Quality no ratificada"
    )

    exigir(
        sha(clave) == huella_confiable,
        "Clave Quality incompatible"
    )

    publica = serialization.load_pem_public_key(
        clave
    )

    exigir(
        isinstance(
            publica,
            ec.EllipticCurvePublicKey,
        ),
        "Clave Quality no ECDSA"
    )

    exigir(
        isinstance(
            publica.curve,
            ec.SECP256R1,
        ),
        "Curva Quality incompatible"
    )

    # Verifica la firma de los bytes originales.
    publica.verify(
        firma,
        raw,
        ec.ECDSA(hashes.SHA256()),
    )

    documento = json.loads(
        raw.decode("utf-8"),
        object_pairs_hook=sin_duplicados,
    )

    exigir(
        set(documento) == {
            "schema_version",
            "purpose",
            "scope",
            "not_before_utc",
            "expires_at_utc",
        },
        "Estructura de politica incompatible"
    )

    exigir(
        documento["schema_version"]
        == "BVL-BQ-OPERATING-POLICY-v1",
        "Version de politica incompatible"
    )

    exigir(
        documento["purpose"]
        == "HISTORICAL_EXECUTOR_RATIFICATION",
        "Proposito de politica incompatible"
    )

    exigir(
        json.dumps(
            documento["scope"], sort_keys=True
        )
        == json.dumps(
            alcance_politica(commit), sort_keys=True
        ),
        "Alcance operativo no ratificado"
    )

    inicio = utc(
        documento["not_before_utc"]
    )

    fin = utc(
        documento["expires_at_utc"]
    )

    exigir(
        now.tzinfo is not None
        and inicio <= now < fin,
        "Politica fuera de vigencia"
    )

    return {
        "policy_sha256": sha(raw),
        "quality_key_sha256": sha(clave),
        "executor_commit": commit,
        "scope": documento["scope"],
        "expires_at_utc":
            documento["expires_at_utc"],
        "signature_verified": True,
        "execution_authorized": False,
    }


def validar_politica_operativa(
    politica,
    firma,
    clave_publica,
    *,
    commit,
    now=None,
):

    if QUALITY_KEY_SHA256_RATIFICADO is None:

        raise PermissionError(
            "QUALITY_KEY_NO_RATIFICADA"
        )

    return _validar(
        Path(politica).read_bytes(),
        Path(firma).read_bytes(),
        Path(clave_publica).read_bytes(),
        huella_confiable=(
            QUALITY_KEY_SHA256_RATIFICADO
        ),
        commit=commit,
        now=now or datetime.now(timezone.utc),
    )
