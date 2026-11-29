"""Ratificacion externa de Quality.

La clave acreditada es el ancla criptografica fija.
No se acepta una huella de confianza desde CLI o entorno.

La ratificacion no sustituye la politica operativa
ni la autorizacion independiente de STAGING.

Este modulo no obtiene credenciales ni ejecuta GCP.
"""

import hashlib
import json
import subprocess

from datetime import datetime, timezone
from pathlib import Path

from cryptography.hazmat.primitives import (
    hashes,
    serialization,
)

from cryptography.hazmat.primitives.asymmetric import ec

import politica_operativa_quality as quality


SCHEMA = "BVL-BQ-QUALITY-KEY-RATIFICATION-v1"

PURPOSE = "HISTORICAL_QUALITY_KEY_RATIFICATION"


def exigir(condicion, mensaje):

    if not condicion:

        raise ValueError(mensaje)


def sha(datos):

    return hashlib.sha256(datos).hexdigest()


def commit_limpio(repo):

    repo = Path(repo).resolve(strict=True)

    commit = subprocess.check_output(
        [
            "git",
            "rev-parse",
            "HEAD",
        ],
        cwd=repo,
        text=True,
    ).strip()

    estado = subprocess.check_output(
        [
            "git",
            "status",
            "--porcelain",
            "--untracked-files=no",
        ],
        cwd=repo,
        text=True,
    )

    exigir(
        not estado.strip(),
        "Repositorio operativo alterado",
    )

    # Valida formato de commit y alcance fijo.
    quality.alcance_politica(commit)

    return commit


def alcance_ratificacion(
    commit,
    politica_sha256,
):

    import re

    exigir(
        re.fullmatch(
            r"[a-f0-9]{64}",
            politica_sha256,
        ) is not None,
        "Huella de politica incompatible",
    )

    return {
        **quality.alcance_politica(commit),
        "quality_key_sha256":
            quality.QUALITY_KEY_SHA256_ACREDITADO,
        "kms_key_version":
            quality.QUALITY_KMS_REFERENCE,
        "signature_algorithm":
            quality.QUALITY_KMS_ALGORITHM,
        "operating_policy_sha256":
            politica_sha256,
        "independent_staging_authorization_required":
            True,
        "automatic_release": False,
        "executor_can_release": False,
        "final_execution_authorized": False,
    }


def construir_solicitud(
    commit,
    raw_policy,
    not_before_utc,
    expires_at_utc,
):

    inicio = quality.utc(not_before_utc)

    fin = quality.utc(expires_at_utc)

    exigir(
        inicio < fin,
        "Vigencia de ratificacion incompatible",
    )

    return {
        "schema_version": SCHEMA,
        "purpose": PURPOSE,
        "scope": alcance_ratificacion(
            commit,
            sha(raw_policy),
        ),
        "not_before_utc": not_before_utc,
        "expires_at_utc": expires_at_utc,
    }


def verificar_ratificacion(
    *,
    repo,
    raw_ratification,
    signature_ratification,
    raw_policy,
    signature_policy,
    public_key,
):

    commit = commit_limpio(repo)

    now = datetime.now(timezone.utc)

    # El operador no puede elegir el ancla
    # de confianza mediante argumentos.
    huella = quality.QUALITY_KEY_SHA256_ACREDITADO

    exigir(
        sha(public_key) == huella,
        "Clave Quality no acreditada",
    )

    publica = serialization.load_pem_public_key(
        public_key
    )

    exigir(
        isinstance(
            publica,
            ec.EllipticCurvePublicKey,
        )
        and isinstance(
            publica.curve,
            ec.SECP256R1,
        ),
        "Algoritmo Quality incompatible",
    )

    # Firma independiente de ratificacion,
    # sobre los bytes originales del documento.
    publica.verify(
        signature_ratification,
        raw_ratification,
        ec.ECDSA(hashes.SHA256()),
    )

    documento = json.loads(
        raw_ratification.decode("utf-8"),
        object_pairs_hook=quality.sin_duplicados,
    )

    exigir(
        set(documento) == {
            "schema_version",
            "purpose",
            "scope",
            "not_before_utc",
            "expires_at_utc",
        },
        "Estructura de ratificacion incompatible",
    )

    exigir(
        documento["schema_version"] == SCHEMA
        and documento["purpose"] == PURPOSE,
        "Proposito de ratificacion incompatible",
    )

    esperado = alcance_ratificacion(
        commit,
        sha(raw_policy),
    )

    exigir(
        json.dumps(
            documento["scope"],
            sort_keys=True,
        )
        == json.dumps(
            esperado,
            sort_keys=True,
        ),
        "Ratificacion de otro alcance o commit",
    )

    inicio = quality.utc(
        documento["not_before_utc"]
    )

    fin = quality.utc(
        documento["expires_at_utc"]
    )

    exigir(
        inicio <= now < fin,
        "Ratificacion fuera de vigencia",
    )

    # Reutilizar verificador de politica existente
    # sin modificar la constante global ratificada.
    politica = quality._validar(
        raw_policy,
        signature_policy,
        public_key,
        huella_confiable=huella,
        commit=commit,
        now=now,
    )

    exigir(
        quality.utc(
            politica["expires_at_utc"]
        ) <= fin,
        "Politica excede vigencia de ratificacion",
    )

    exigir(
        commit_limpio(repo) == commit,
        "Commit modificado durante ratificacion",
    )

    return {
        "schema_version":
            "BVL-BQ-QUALITY-RATIFICATION-EVIDENCE-v1",
        "status":
            "QUALITY_RATIFICATION_VERIFIED",
        "executor_commit": commit,
        "quality_key_sha256": huella,
        "kms_key_version":
            quality.QUALITY_KMS_REFERENCE,
        "ratification_sha256":
            sha(raw_ratification),
        "ratification_signature_sha256":
            sha(signature_ratification),
        "policy_sha256":
            politica["policy_sha256"],
        "policy_signature_sha256":
            sha(signature_policy),
        "ratification_expires_at_utc":
            documento["expires_at_utc"],
        "policy_expires_at_utc":
            politica["expires_at_utc"],
        "ratification_signature_verified": True,
        "policy_signature_verified": True,
        "staging_authorization_verified": False,
        "execution_authorized": False,
        "publication_authorized": False,
        "release_authorized": False,
        "automatic_release": False,
        "automatic_retries": 0,
    }


def validar_politica_ratificada(
    *,
    repo,
    politica_path,
    politica_signature_path,
    politica_key_path,
    ratification_path,
    ratification_signature_path,
    commit,
):

    raw_policy = Path(politica_path).read_bytes()

    signature_policy = Path(
        politica_signature_path
    ).read_bytes()

    public_key = Path(
        politica_key_path
    ).read_bytes()

    raw_ratification = Path(
        ratification_path
    ).read_bytes()

    signature_ratification = Path(
        ratification_signature_path
    ).read_bytes()

    evidencia = verificar_ratificacion(
        repo=repo,
        raw_ratification=raw_ratification,
        signature_ratification=signature_ratification,
        raw_policy=raw_policy,
        signature_policy=signature_policy,
        public_key=public_key,
    )

    exigir(
        evidencia["executor_commit"] == commit,
        "Commit de ratificacion incompatible",
    )

    politica = quality._validar(
        raw_policy,
        signature_policy,
        public_key,
        huella_confiable=(
            quality.QUALITY_KEY_SHA256_ACREDITADO
        ),
        commit=commit,
        now=datetime.now(timezone.utc),
    )

    exigir(
        politica["policy_sha256"]
        == evidencia["policy_sha256"]
        and politica["quality_key_sha256"]
        == evidencia["quality_key_sha256"],
        "Politica o clave sustituida",
    )

    exigir(
        datetime.now(timezone.utc)
        < quality.utc(
            evidencia["ratification_expires_at_utc"]
        ),
        "Ratificacion expirada",
    )

    return {
        **politica,
        "ratification_sha256":
            evidencia["ratification_sha256"],
        "ratification_signature_sha256":
            evidencia["ratification_signature_sha256"],
        "policy_signature_sha256":
            evidencia["policy_signature_sha256"],
        "ratification_signature_verified": True,
        "ratification_expires_at_utc":
            evidencia["ratification_expires_at_utc"],
        "execution_authorized": False,
    }
