"""Liberacion Gold independiente, firmada y condicionada."""

import argparse
import hashlib
import json
import re

from datetime import datetime, timezone
from pathlib import Path

from autorizacion_bigquery_t21 import validar_firma
from ejecutor_exclusion_t22 import fecha_utc
from ejecutor_bigquery_operativo_t22 import commit_actual
from seguridad_operativa_t22 import preparar_exclusion
from resultado_final_t22 import rutas_resultado, CONTEOS
from persistencia_final_operativa_t22 import crear_exclusivo

PROJECT = "bvl-analytics-2026"
REGION = "southamerica-west1"

IDENTITY = (
    "sa-bvl-release@bvl-analytics-2026.iam.gserviceaccount.com"
)

BQ_IDENTITY = (
    "sa-bvl-bigquery@bvl-analytics-2026.iam.gserviceaccount.com"
)

BUCKET = "bvl26-control-7f3a9c"

STAGES = (
    "exclusion", "bigquery", "transferir",
    "registro", "etiquetas", "reconciliar", "persistir",
)


def exigir(condicion, mensaje):
    if not condicion:
        raise PermissionError(mensaje)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def canonico(doc):
    return json.dumps(
        doc, sort_keys=True, separators=(",", ":"),
        ensure_ascii=False, allow_nan=False,
    ).encode("utf-8")


def validar_contexto(doc, esperado):
    for campo in ("run_id", "attempt_id", "batch_id"):
        exigir(
            doc[campo] == esperado[campo],
            "Contexto incompatible: " + campo,
        )


def verificar_autorizacion(raw, firma, pem, commit):
    doc = validar_firma(raw, firma, pem)

    exigir(
        doc["schema_version"]
        == "BVL-T22-GOLD-LOCK-RELEASE-v1"
        and doc["project"] == PROJECT
        and doc["region"] == REGION
        and doc["service_account"] == IDENTITY
        and doc["executor_commit"] == commit,
        "Contrato o identidad incompatible",
    )

    exigir(
        doc["release_authorized"] is True
        and doc["reconciliation_verified"] is True
        and doc["claim_delete_allowed"] is False
        and doc["automatic_retry"] is False
        and doc["automatic_release"] is False,
        "Liberacion no autorizada",
    )

    for campo in (
        "run_id", "attempt_id", "batch_id", "authorization_id"
    ):
        exigir(
            isinstance(doc[campo], str)
            and re.fullmatch(
                r"[A-Za-z0-9][A-Za-z0-9_-]{0,255}",
                doc[campo],
            ) is not None,
            "Identificador incompatible: " + campo,
        )

    exigir(
        fecha_utc(doc["not_before_utc"])
        <= datetime.now(timezone.utc)
        < fecha_utc(doc["expires_at_utc"]),
        "Autorizacion fuera de vigencia",
    )

    return doc


def objeto(cliente, uri):
    prefijo = f"gs://{BUCKET}/"

    exigir(
        uri.startswith(prefijo),
        "Bucket no autorizado",
    )

    nombre = uri[len(prefijo):]

    exigir(
        bool(nombre) and ".." not in nombre.split("/"),
        "Objeto incompatible",
    )

    return cliente.bucket(BUCKET).blob(nombre)


def leer(cliente, ref, uri):
    exigir(ref["uri"] == uri, "URI incompatible")

    gen = int(ref["generation"])

    exigir(gen > 0, "Generation invalida")

    blob = objeto(cliente, uri)

    # Sin fijar una version historica: exige el objeto vigente.
    raw = blob.download_as_bytes(
        if_generation_match=gen,
        retry=None,
        timeout=60,
    )

    exigir(
        sha(raw) == ref["sha256"]
        and len(raw) == ref["size_bytes"],
        "Contenido o huella incompatible",
    )

    return raw


def verificar_evidencias(cliente, doc, pem):
    plan = preparar_exclusion(doc)

    lock_uri = plan["active_lock_uri"]
    claim_uri = plan["persistent_claim_uri"]

    resultado_uri = rutas_resultado(doc)["final_uri"]

    lock = json.loads(leer(
        cliente, doc["active_lock"], lock_uri
    ))

    claim = json.loads(leer(
        cliente, doc["persistent_claim"], claim_uri
    ))

    validar_contexto(lock, doc)
    validar_contexto(claim, doc)

    exigir(
        lock["schema_version"]
        == "BVL-GOLD-LOCK-CANDIDATE-v1"
        and claim["schema_version"]
        == "BVL-GOLD-CLAIM-CANDIDATE-v1"
        and claim["lock"] == doc["active_lock"]
        and claim["authorization_sha256"]
        == lock["authorization_sha256"]
        and claim["claim_authorization_sha256"]
        == lock["claim_authorization_sha256"],
        "Reserva y claim no vinculados",
    )

    raw = leer(
        cliente, doc["official_result"], resultado_uri
    )

    firma = leer(
        cliente,
        doc["official_result_signature"],
        resultado_uri + ".sig",
    )

    resultado = validar_firma(raw, firma, pem)

    validar_contexto(resultado, doc)

    exigir(
        resultado["schema_version"]
        == "BVL-T22-GOLD-FINAL-RESULT-v1"
        and resultado["project"] == PROJECT
        and resultado["region"] == REGION
        and resultado["service_account"] == BQ_IDENTITY
        and resultado["executor_commit"] == doc["executor_commit"]
        and resultado["result_uri"] == resultado_uri
        and resultado["status"] == "PUBLISHED"
        and resultado["publication_authorized"] is True
        and resultado["quality_verified"] is True
        and resultado["bigquery_committed"] is True
        and resultado["reconciliation_verified"] is True
        and resultado["visible_as_production"] is True
        and resultado["automatic_release"] is False
        and resultado["counts"] == CONTEOS
        and resultado["total_gold_rows"] == 110255
        and resultado["insertions"] == 56
        and resultado["updates"] == 0
        and resultado["deletions"] == 0,
        "Resultado oficial incompatible",
    )

    base = (
        f"gs://{BUCKET}/audit/gold/"
        f"run_id={doc['run_id']}/"
        f"attempt_id={doc['attempt_id']}"
    )

    # Quality firma las referencias de las evidencias terminales.
    terminal = json.loads(leer(
        cliente,
        doc["terminal_jobs_evidence"],
        base + "/release/terminal_jobs.json",
    ))

    validar_contexto(terminal, doc)

    exigir(
        terminal["executor_commit"] == doc["executor_commit"]
        and terminal["all_jobs_terminal"] is True
        and terminal["no_active_operations"] is True
        and terminal["dataproc_terminal"] is True
        and terminal["bigquery_terminal"] is True
        and set(terminal["jobs"]) == set(STAGES),
        "Operaciones pendientes o evidencia incompleta",
    )

    for etapa in STAGES:
        evidencia = terminal["jobs"][etapa]

        exigir(
            evidencia["terminal"] is True
            and evidencia["successful"] is True,
            "Job no finalizado: " + etapa,
        )

        prefijo = base + "/remote_jobs/" + etapa

        stage_claim = json.loads(leer(
            cliente,
            evidencia["claim"],
            prefijo + "/claim.json",
        ))

        receipt = json.loads(leer(
            cliente,
            evidencia["receipt"],
            prefijo + "/receipt.json",
        ))

        validar_contexto(stage_claim, doc)

        exigir(
            stage_claim["stage"] == etapa
            and stage_claim["executor_commit"]
            == doc["executor_commit"]
            and receipt["stage"] == etapa
            and receipt["input_sha256"]
            == stage_claim["input_sha256"],
            "Evidencia de etapa incompatible",
        )

        if etapa == "persistir":
            r = receipt["result"]

            exigir(
                r["status"] == "SIGNED_FINAL_RESULT_PERSISTED"
                and r["result"] == doc["official_result"]
                and r["signature"]
                == doc["official_result_signature"],
                "Persistencia oficial no acreditada",
            )

    return {
        "lock_uri": lock_uri,
        "claim_uri": claim_uri,
        "audit_base": base + "/release",
    }


def liberar(cliente, raw, firma, pem, commit, guardia):
    doc = verificar_autorizacion(raw, firma, pem, commit)

    guardia()

    plan = verificar_evidencias(cliente, doc, pem)

    evidencia = {
        "schema_version": "BVL-T22-GOLD-LOCK-RELEASE-EVIDENCE-v1",
        "run_id": doc["run_id"],
        "attempt_id": doc["attempt_id"],
        "batch_id": doc["batch_id"],
        "executor_commit": commit,
        "authorization_sha256": sha(raw),
        "active_lock": doc["active_lock"],
        "persistent_claim": doc["persistent_claim"],
        "official_result": doc["official_result"],
        "automatic_release": False,
        "automatic_retry": False,
    }

    intento = crear_exclusivo(
        cliente,
        plan["audit_base"] + "/release_intent.json",
        canonico({
            **evidencia,
            "status": "RELEASE_INTENT",
        }),
        "application/json",
    )

    # Revalidacion inmediatamente anterior a la eliminacion.
    verificar_autorizacion(raw, firma, pem, commit)
    verificar_evidencias(cliente, doc, pem)
    guardia()

    blob = objeto(cliente, plan["lock_uri"])

    # UNICA operacion delete de este ejecutor.
    # Nunca elimina el claim ni otros objetos.
    blob.delete(
        if_generation_match=int(
            doc["active_lock"]["generation"]
        ),
        retry=None,
        timeout=60,
    )

    from google.api_core.exceptions import NotFound

    try:
        blob.reload(retry=None, timeout=60)
    except NotFound:
        pass
    else:
        raise RuntimeError(
            "BLOCK_AND_RECOVER: lock presente tras liberacion"
        )

    leer(
        cliente,
        doc["persistent_claim"],
        plan["claim_uri"],
    )

    recibo = crear_exclusivo(
        cliente,
        plan["audit_base"] + "/release_receipt.json",
        canonico({
            **evidencia,
            "status": "GOLD_LOCK_RELEASED_CLAIM_PRESERVED",
            "release_intent": intento,
            "claim_preserved": True,
            "lock_absence_verified": True,
        }),
        "application/json",
    )

    return {
        "status": "GOLD_LOCK_RELEASED_CLAIM_PRESERVED",
        "receipt": recibo,
        "claim_preserved": True,
        "automatic_retry": False,
    }


def verificar_identidad():
    from urllib.request import Request, build_opener, ProxyHandler

    opener = build_opener(ProxyHandler({}))

    def metadata(ruta):
        req = Request(
            "http://169.254.169.254/computeMetadata/v1/" + ruta,
            headers={"Metadata-Flavor": "Google"},
        )

        with opener.open(req, timeout=5) as respuesta:
            exigir(
                respuesta.headers.get("Metadata-Flavor")
                == "Google",
                "Metadata incompatible",
            )
            return respuesta.read().decode().strip()

    exigir(
        metadata("project/project-id") == PROJECT
        and metadata(
            "instance/service-accounts/default/email"
        ) == IDENTITY,
        "Identidad Release incompatible",
    )


def main():
    parser = argparse.ArgumentParser()

    for campo in ("autorizacion", "firma", "pem"):
        parser.add_argument("--" + campo, required=True)

    parser.add_argument("--liberar", action="store_true")

    args = parser.parse_args()

    raw = Path(args.autorizacion).read_bytes()
    firma = Path(args.firma).read_bytes()
    pem = Path(args.pem).read_bytes()

    commit = commit_actual()

    verificar_autorizacion(raw, firma, pem, commit)

    if not args.liberar:
        print(json.dumps({
            "status": "RELEASE_SIGNATURE_VERIFIED",
            "cloud_writes": False,
        }))
        return

    verificar_identidad()

    from google.auth.compute_engine import Credentials
    from google.auth.transport.requests import Request
    from google.cloud import storage

    credenciales = Credentials(
        scopes=[
            "https://www.googleapis.com/auth/cloud-platform"
        ]
    )

    credenciales.refresh(Request())

    exigir(
        credenciales.service_account_email == IDENTITY,
        "Credencial Release incompatible",
    )

    cliente = storage.Client(
        project=PROJECT,
        credentials=credenciales,
    )

    resultado = liberar(
        cliente, raw, firma, pem, commit,
        verificar_identidad,
    )

    print(json.dumps(resultado, indent=2))


if __name__ == "__main__":
    main()
