"""Verificador candidato de autorizacion RECOVERY_READ_ONLY.

No obtiene credenciales, no firma documentos y no ejecuta GCP.
"""

import hashlib
import json
import re

from datetime import datetime, timezone
from pathlib import Path

import politica_operativa_quality as quality

from control_ejecucion_historica import (
    PROJECT,
    REGION,
    ACCOUNT,
    expected_scope,
    validate_authorization,
    canonical,
    digest,
    require,
    unique,
    pin,
    utc,
)

from recuperacion_historica_supervisada import (
    cargar_contrato_recuperacion,
    CONTRATO_SHA256,
)

from puente_transferencia_reserva import LOCK

from identidad_recovery_auditora import RECOVERY_ACCOUNT

from ratificacion_quality_externa import (
    alcance_ratificacion,
    SCHEMA as RATIFICATION_SCHEMA,
    PURPOSE as RATIFICATION_PURPOSE,
)


CONTRATO_AUTH_SHA256 = (
    "a7a6b74198b2818aad73a58d9dceed8186fe1f236b9d5130e598d52c67874c7a"
)

RUTA_CONTRATO = Path(
    "docs/bigquery/operacion_historica/"
    "contrato_recuperacion/"
    "autorizacion_recuperacion_candidata_v2.json"
)

SCHEMA = (
    "BVL-BQ-RECOVERY-AUTHORIZATION-CANDIDATE-v2"
)

PURPOSE = "RECOVERY_READ_ONLY"

# No habilitar hasta ratificacion independiente.
RECOVERY_CONTRACT_RATIFIED = False


def sha(datos):

    return hashlib.sha256(datos).hexdigest()


def constante_invalida(valor):

    raise ValueError("Constante JSON invalida: " + valor)


def leer(raw):

    documento = json.loads(
        raw,
        object_pairs_hook=unique,
        parse_constant=constante_invalida,
    )

    require(
        isinstance(documento, dict),
        "Documento JSON incompatible",
    )

    return documento


def cargar_contrato(repo):

    cargar_contrato_recuperacion(repo)

    raw = (
        Path(repo) / RUTA_CONTRATO
    ).read_bytes()

    require(
        sha(raw) == CONTRATO_AUTH_SHA256,
        "Contrato RECOVERY alterado",
    )

    contrato = leer(raw)

    require(
        contrato["schema_version"] == SCHEMA
        and contrato["purpose"] == PURPOSE
        and contrato["status"]
        == "CANDIDATO_NO_RATIFICADO",
        "Contrato RECOVERY incompatible",
    )

    require(
        contrato["execution_authorized"] is False
        and contrato["publication_authorized"] is False
        and contrato["automatic_release"] is False
        and contrato["executor_can_release"] is False
        and contrato["automatic_retries"] == 0,
        "Guardas RECOVERY alteradas",
    )

    return contrato


def intervalo(documento):

    inicio = utc(
        documento["not_before_utc"]
    )

    fin = utc(
        documento["expires_at_utc"]
    )

    require(
        inicio < fin,
        "Intervalo de vigencia invalido",
    )

    return inicio, fin


def instante_historico(
    autorizacion_original,
    politica_original,
    now,
):

    require(
        now.tzinfo is not None,
        "Instante sin zona horaria",
    )

    inicio_auth, fin_auth = intervalo(
        autorizacion_original
    )

    inicio_policy, fin_policy = intervalo(
        politica_original
    )

    inicio = max(
        inicio_auth,
        inicio_policy,
    )

    fin = min(
        fin_auth,
        fin_policy,
    )

    require(
        inicio < fin and inicio <= now,
        "Documentos originales sin vigencia comun",
    )

    # Solo comprueba que existio un intervalo valido.
    # No demuestra que un job se ejecutara entonces.
    return inicio


def verificar_vigencia_recovery(
    documento,
    now,
):

    inicio, fin = intervalo(documento)

    require(
        now.tzinfo is not None
        and inicio <= now < fin,
        "Autorizacion RECOVERY fuera de vigencia",
    )


def construir_scope(
    repo,
    scope_original,
    recovery_commit,
    raw_staging,
    raw_policy,
    token,
    journal_inventory_sha256,
    original_ratification_sha256,
):

    contrato = cargar_contrato(repo)

    require(
        scope_original["project"] == PROJECT
        and scope_original["region"] == REGION
        and scope_original["service_account"] == ACCOUNT,
        "Alcance original incompatible",
    )

    for commit in (
        scope_original["executor_commit"],
        recovery_commit,
    ):

        require(
            isinstance(commit, str)
            and re.fullmatch(
                r"[a-f0-9]{40}", commit
            ) is not None,
            "Commit incompatible",
        )

    require(
        token["uri"] == LOCK,
        "Reserva incompatible",
    )

    require(
        isinstance(token["generation"], str)
        and re.fullmatch(
            r"[1-9][0-9]*",
            token["generation"],
        ) is not None,
        "Generacion de reserva incompatible",
    )

    pin(token["sha256"])
    pin(journal_inventory_sha256)
    pin(scope_original["snapshot_sha256"])

    scope = {
        "project": PROJECT,
        "region": REGION,
        "service_account": ACCOUNT,
        "batch_id": scope_original["batch_id"],
        "run_id": scope_original["run_id"],
        "attempt_id": scope_original["attempt_id"],
        "original_executor_commit":
            scope_original["executor_commit"],
        "recovery_executor_commit":
            recovery_commit,
        "original_execution_scope_sha256":
            digest(scope_original),
        "original_staging_authorization_sha256":
            sha(raw_staging),
        "original_policy_sha256":
            sha(raw_policy),
        "snapshot_sha256":
            scope_original["snapshot_sha256"],
        "lock_uri": LOCK,
        "lock_generation": token["generation"],
        "lock_sha256": token["sha256"],
        "journal_inventory_sha256":
            journal_inventory_sha256,
        "recovery_contract_sha256":
            CONTRATO_SHA256,
        "recovery_service_account":
            RECOVERY_ACCOUNT,
        "recovery_authorization_contract_sha256":
            CONTRATO_AUTH_SHA256,
        "original_quality_ratification_sha256":
            pin(original_ratification_sha256),
    }

    require(
        set(scope)
        == set(contrato["required_scope_fields"]),
        "Scope RECOVERY incompleto",
    )

    return scope


def validar_documento_recovery(
    documento,
    scope_esperado,
    now,
):

    require(
        set(documento) == {
            "schema_version",
            "purpose",
            "scope",
            "not_before_utc",
            "expires_at_utc",
        },
        "Campos RECOVERY incompatibles",
    )

    require(
        documento["schema_version"] == SCHEMA
        and documento["purpose"] == PURPOSE,
        "Proposito RECOVERY incompatible",
    )

    require(
        canonical(documento["scope"])
        == canonical(scope_esperado),
        "Scope RECOVERY distinto",
    )

    verificar_vigencia_recovery(
        documento,
        now,
    )


def verificar_autorizacion(
    repo,
    *,
    snapshot,
    recovery_commit,
    raw_staging,
    firma_staging,
    raw_policy,
    firma_policy,
    raw_recovery,
    firma_recovery,
    raw_ratification,
    firma_ratification,
    pem_quality,
    token,
    journal_inventory_sha256,
):

    from verificar_firma_quality import (
        verificar_firma_ecdsa,
    )

    cargar_contrato(repo)

    from ratificacion_quality_externa import (
        commit_limpio,
    )

    require(
        commit_limpio(repo) == recovery_commit,
        "Commit RECOVERY no corresponde a HEAD",
    )

    clave_confiable = (
        quality.QUALITY_KEY_SHA256_ACREDITADO
    )

    require(
        sha(pem_quality) == clave_confiable,
        "Clave Quality incompatible",
    )

    now = datetime.now(timezone.utc)

    # Verificar firmas de los bytes originales.
    verificar_firma_ecdsa(
        raw_staging,
        firma_staging,
        pem_quality,
    )

    verificar_firma_ecdsa(
        raw_policy,
        firma_policy,
        pem_quality,
    )

    verificar_firma_ecdsa(
        raw_recovery,
        firma_recovery,
        pem_quality,
    )

    staging = leer(raw_staging)
    politica = leer(raw_policy)
    recovery = leer(raw_recovery)

    verificar_firma_ecdsa(
        raw_ratification,
        firma_ratification,
        pem_quality,
    )

    ratification = leer(raw_ratification)

    require(
        set(ratification) == {
            "schema_version",
            "purpose",
            "scope",
            "not_before_utc",
            "expires_at_utc",
        },
        "Ratificacion original incompatible",
    )

    require(
        ratification["schema_version"]
        == RATIFICATION_SCHEMA
        and ratification["purpose"]
        == RATIFICATION_PURPOSE,
        "Proposito de ratificacion incompatible",
    )

    original = staging["scope"]

    require(
        canonical(ratification["scope"])
        == canonical(
            alcance_ratificacion(
                original["executor_commit"],
                sha(raw_policy),
            )
        ),
        "Ratificacion original de otro alcance",
    )

    scope_original = expected_scope(
        snapshot,
        original["executor_commit"],
        original["batch_id"],
        original["run_id"],
        original["attempt_id"],
    )

    require(
        canonical(scope_original)
        == canonical(original),
        "Alcance STAGING original alterado",
    )

    inicio_staging, fin_staging = intervalo(
        staging
    )

    inicio_policy, fin_policy = intervalo(
        politica
    )

    inicio_rat, fin_rat = intervalo(
        ratification
    )

    instante = max(
        inicio_staging,
        inicio_policy,
        inicio_rat,
    )

    fin_historico = min(
        fin_staging,
        fin_policy,
        fin_rat,
    )

    require(
        instante < fin_historico
        and instante <= now,
        "Documentos originales sin vigencia comun",
    )

    require(
        fin_policy <= fin_rat,
        "Politica fuera de vigencia ratificada",
    )

    # Reutilizar validadores originales sin cambiar
    # las guardas de ejecucion STAGING vigente.
    evidencia_policy = quality._validar(
        raw_policy,
        firma_policy,
        pem_quality,
        huella_confiable=clave_confiable,
        commit=original["executor_commit"],
        now=instante,
    )

    evidencia_staging = validate_authorization(
        raw_staging,
        firma_staging,
        pem_quality,
        clave_confiable,
        scope_original,
        "STAGING",
        instante,
    )

    require(
        all(
            scope_original.get(k) == v
            for k, v in
            evidencia_policy["scope"].items()
            if k in scope_original
        ),
        "Politica y STAGING originales incompatibles",
    )

    scope_recovery = construir_scope(
        repo,
        scope_original,
        recovery_commit,
        raw_staging,
        raw_policy,
        token,
        journal_inventory_sha256,
        sha(raw_ratification),
    )

    validar_documento_recovery(
        recovery,
        scope_recovery,
        now,
    )

    return {
        "status":
            "RECOVERY_SIGNATURES_VERIFIED_CANDIDATE",
        "purpose": PURPOSE,
        "scope": scope_recovery,
        "original_scope": scope_original,
        "recovery_scope_sha256":
            digest(scope_recovery),
        "recovery_authorization_sha256":
            sha(raw_recovery),
        "original_staging_authorization_sha256":
            evidencia_staging["authorization_sha256"],
        "original_policy_sha256":
            evidencia_policy["policy_sha256"],
        "original_signatures_verified": True,
        "original_ratification_verified": True,
        "original_ratification_sha256":
            sha(raw_ratification),
        "historical_validity_start":
            instante.isoformat(),
        "historical_validity_end":
            fin_historico.isoformat(),
        "recovery_service_account":
            RECOVERY_ACCOUNT,
        "dynamic_recovery_signature_verified":
            True,
        "historical_validity_overlap_verified": True,
        "historical_execution_time_verified": False,
        "recovery_signature_verified": True,
        "recovery_expires_at_utc":
            recovery["expires_at_utc"],
        "remote_lock_verified": False,
        "remote_jobs_verified": False,
        "execution_authorized": False,
        "publication_authorized": False,
        "release_authorized": False,
        "automatic_retries": 0,
    }
