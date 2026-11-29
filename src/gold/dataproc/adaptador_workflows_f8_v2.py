"""Adaptador contractual candidato Gold Dataproc Fase 8.

No autoriza ejecuciones, publicaciones ni operaciones cloud.
"""

import hashlib
import json
import re

from datetime import date
from pathlib import Path


CONTRACT_SHA256 = (
    "e38ca6efe4ee4a091fb83e6e065aa642a"
    "3bca261a3b1fcee2a3e7daaccd80ede"
)

CONTRACT_PATH = (
    "docs/bigquery/integracion_workflows_f8/"
    "contrato_central_v2/contrato_orquestacion_f8_v2.json"
)

CONTEXT_FIELDS = {
    "event_id",
    "run_id",
    "attempt_id",
    "dataset",
    "ingestion_date",
    "quality_context_ref",
}


def exigir(condicion, mensaje):
    if not condicion:
        raise ValueError(mensaje)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def pares_unicos(pares):
    resultado = {}

    for clave, valor in pares:
        exigir(
            clave not in resultado,
            "Campo JSON duplicado",
        )
        resultado[clave] = valor

    return resultado


def cargar_contrato_v2(repo):
    raw = (Path(repo) / CONTRACT_PATH).read_bytes()

    exigir(
        sha(raw) == CONTRACT_SHA256,
        "Contrato V2 alterado",
    )

    contrato = json.loads(
        raw,
        object_pairs_hook=pares_unicos,
    )

    exigir(
        contrato["schema_version"]
        == "BVL-F8-ORQUESTACION-CANDIDATO-v2",
        "Contrato incompatible",
    )

    exigir(
        set(contrato["required_context"])
        == CONTEXT_FIELDS,
        "Contexto contractual incompatible",
    )

    exigir(
        contrato["execution_authorized"] is False
        and contrato["publication_authorized"] is False
        and contrato["release_candidates"]["ratified"] is False
        and contrato["automatic_retries"] == 0,
        "Guardas contractuales incompatibles",
    )

    return contrato


def validar_contexto_v2(contexto, contrato):
    exigir(
        isinstance(contexto, dict)
        and set(contexto) == CONTEXT_FIELDS,
        "Contexto V2 incompleto o inesperado",
    )

    for campo in ("event_id", "run_id", "attempt_id"):
        valor = contexto[campo]

        exigir(
            isinstance(valor, str)
            and re.fullmatch(
                r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}",
                valor,
            ) is not None,
            "Identificador incompatible: " + campo,
        )

    exigir(
        contexto["dataset"]
        == contrato["initial_scope"]["dataset"],
        "Dataset fuera del alcance",
    )

    fecha = contexto["ingestion_date"]

    exigir(
        isinstance(fecha, str)
        and re.fullmatch(r"\d{4}-\d{2}-\d{2}", fecha),
        "Fecha incompatible",
    )

    date.fromisoformat(fecha)

    ref = contexto["quality_context_ref"]

    exigir(
        isinstance(ref, dict)
        and set(ref) == {"uri", "generation", "sha256"},
        "Referencia Quality incompleta",
    )

    exigir(
        isinstance(ref["uri"], str)
        and re.fullmatch(
            r"gs://bvl26-control-7f3a9c/[A-Za-z0-9_./=-]+",
            ref["uri"],
        )
        and all(
            parte not in ("", ".", "..")
            for parte in ref["uri"].split("/", 3)[3].split("/")
        ),
        "URI Quality incompatible",
    )

    exigir(
        isinstance(ref["generation"], str)
        and re.fullmatch(r"[1-9][0-9]*", ref["generation"]),
        "Generation incompatible",
    )

    exigir(
        isinstance(ref["sha256"], str)
        and re.fullmatch(r"[a-f0-9]{64}", ref["sha256"]),
        "SHA-256 incompatible",
    )

    return json.loads(json.dumps(contexto))


def preparar_contexto_candidato(repo, contexto):
    contrato = cargar_contrato_v2(repo)
    contexto = validar_contexto_v2(contexto, contrato)

    return {
        "schema_version": "BVL-F8-GOLD-DATAPROC-CANDIDATE-v2",
        "context": contexto,
        "contract_sha256": CONTRACT_SHA256,
        "stage": "GOLD_DATAPROC",
        "status": "CONTEXTO_VALIDADO_NO_AUTORIZADO",
        "affected_products": [],
        "evidence_refs": [],
        "quality_reference_verified": False,
        "quality_authorization_verified": False,
        "silver_receipt_verified": False,
        "official_source_verified": False,
        "execution_authorized": False,
        "publication_authorized": False,
        "cloud_execution_authorized": False,
        "automatic_retries": 0,
    }


def ejecutar_productivo(*args, **kwargs):
    raise PermissionError(
        "GOLD_DATAPROC_F8_NO_AUTORIZADO"
    )
