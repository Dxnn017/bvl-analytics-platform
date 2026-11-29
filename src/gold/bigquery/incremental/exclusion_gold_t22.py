"""Persistencia supervisada de exclusion Gold."""

import hashlib
from datetime import datetime, timezone

from seguridad_operativa_t22 import (
    canonico,
    preparar_exclusion,
)


def _crear_exclusivo(cliente, uri, documento):
    bucket, objeto = uri.removeprefix("gs://").split("/", 1)

    raw = canonico(documento)

    blob = cliente.bucket(bucket).blob(objeto)

    blob.upload_from_string(
        raw,
        content_type="application/json",
        if_generation_match=0,
        retry=None,
        timeout=60,
    )

    generation = int(blob.generation)

    if generation <= 0:
        raise RuntimeError("Generation invalida")

    ref = {
        "uri": uri,
        "generation": str(generation),
        "sha256": hashlib.sha256(raw).hexdigest(),
        "size_bytes": len(raw),
    }

    verificar_exclusion(cliente, ref, documento)

    return ref


def verificar_exclusion(cliente, ref, documento):
    bucket, objeto = ref["uri"].removeprefix("gs://").split("/", 1)

    generation = int(ref["generation"])

    blob = cliente.bucket(bucket).blob(objeto)

    raw = blob.download_as_bytes(
        if_generation_match=generation,
        retry=None,
        timeout=60,
    )

    if (
        raw != canonico(documento)
        or hashlib.sha256(raw).hexdigest() != ref["sha256"]
        or len(raw) != ref["size_bytes"]
    ):
        raise PermissionError("Exclusion incompatible")

    return True


def _adquirir_exclusion_supervisada(
    cliente, contexto, autorizacion_sha256,
    *, verificar_autorizacion_operativa,
    claim_authorization_sha256=None
):
    plan = preparar_exclusion(contexto)

    if (
        len(autorizacion_sha256) != 64
        or any(c not in "0123456789abcdef"
               for c in autorizacion_sha256)
    ):
        raise ValueError("Hash invalido")

    if (
        not isinstance(claim_authorization_sha256, str)
        or len(claim_authorization_sha256) != 64
        or any(c not in "0123456789abcdef"
               for c in claim_authorization_sha256)
    ):
        raise PermissionError("Autorizacion claim requerida")

    documento = {
        "schema_version": "BVL-GOLD-LOCK-CANDIDATE-v1",
        "run_id": contexto["run_id"],
        "attempt_id": contexto["attempt_id"],
        "batch_id": contexto["batch_id"],
        "authorization_sha256": autorizacion_sha256,
        "claim_authorization_sha256":
            claim_authorization_sha256,
        "created_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
    }

    referencias = {}

    raiz_audit = (
        "gs://bvl26-control-7f3a9c/audit/gold/"
        f"run_id={contexto['run_id']}/"
        f"attempt_id={contexto['attempt_id']}/exclusion"
    )

    def autorizar():
        verificar_autorizacion_operativa(
            contexto, autorizacion_sha256, plan
        )

    def registrar(etapa):
        autorizar()

        evidencia = {
            "schema_version": "BVL-GOLD-EXCLUSION-EVIDENCE-v1",
            "run_id": contexto["run_id"],
            "attempt_id": contexto["attempt_id"],
            "batch_id": contexto["batch_id"],
            "authorization_sha256": autorizacion_sha256,
            "stage": etapa,
            "references": dict(referencias),
            "active_lock_uri": plan["active_lock_uri"],
            "persistent_claim_uri": plan["persistent_claim_uri"],
            "automatic_retry": False,
            "automatic_release": False,
            "execution_authorized": False,
        }

        return _crear_exclusivo(
            cliente,
            f"{raiz_audit}/{etapa}.json",
            evidencia,
        )

    evidencias = {}

    try:
        autorizar()

        evidencias["intent"] = registrar(
            "EXCLUSION_INTENT"
        )

        autorizar()

        referencias["lock"] = _crear_exclusivo(
            cliente,
            plan["active_lock_uri"],
            documento,
        )

        evidencias["lock"] = registrar(
            "LOCK_VERIFIED"
        )

        claim = {
            **documento,
            "schema_version": "BVL-GOLD-CLAIM-CANDIDATE-v1",
            "lock": referencias["lock"],
        }

        autorizar()

        referencias["claim"] = _crear_exclusivo(
            cliente,
            plan["persistent_claim_uri"],
            claim,
        )

        verificar_exclusion(
            cliente, referencias["lock"], documento
        )

        verificar_exclusion(
            cliente, referencias["claim"], claim
        )

        evidencias["claim"] = registrar(
            "CLAIM_VERIFIED"
        )

        autorizar()

    except Exception:
        recuperacion_persistida = False

        if evidencias:
            try:
                evidencias["recovery"] = registrar(
                    "BLOCK_AND_RECOVER"
                )
                recuperacion_persistida = True
            except Exception:
                pass

        return {
            "status": "BLOCK_AND_RECOVER",
            "references": referencias,
            "evidence_references": evidencias,
            "recovery_evidence_persisted": recuperacion_persistida,
            "automatic_retry": False,
            "automatic_release": False,
            "execution_authorized": False,
        }

    return {
        "status": "EXCLUSION_VERIFIED_CANDIDATE",
        "references": referencias,
        "evidence_references": evidencias,
        "lock_document": documento,
        "claim_document": claim,
        "automatic_release": False,
        "execution_authorized": False,
    }


def adquirir_productivo(*args, **kwargs):
    raise PermissionError(
        "PENDING_RATIFIED_GOLD_EXCLUSION"
    )
