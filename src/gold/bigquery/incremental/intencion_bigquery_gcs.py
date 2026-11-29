"""Intenciones persistentes BigQuery con recuperacion fail-closed."""

import hashlib
import json
import re

from google.api_core.exceptions import NotFound, PreconditionFailed

BUCKET = "bvl26-control-7f3a9c"


def canonico(documento):
    return json.dumps(
        documento,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def ruta_intencion(run_id, attempt_id, job_id):
    for valor in (run_id, attempt_id, job_id):
        if not isinstance(valor, str) or not re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9_-]{0,255}", valor
        ):
            raise ValueError("Identificador incompatible")

    return (
        f"audit/gold/run_id={run_id}/"
        f"attempt_id={attempt_id}/"
        f"bigquery/intents/{job_id}.json"
    )


def leer_intencion(cliente, ruta):
    bucket = cliente.bucket(BUCKET)
    blob = bucket.blob(ruta)

    try:
        blob.reload(retry=None)
    except NotFound:
        return None

    gen = int(blob.generation)
    raw = blob.download_as_bytes(
        if_generation_match=gen,
        retry=None,
    )

    return {
        "uri": f"gs://{BUCKET}/{ruta}",
        "generation": str(gen),
        "sha256": hashlib.sha256(raw).hexdigest(),
        "size_bytes": len(raw),
        "raw": raw,
    }


def registrar_intencion(cliente, documento):
    ruta = ruta_intencion(
        documento["run_id"],
        documento["attempt_id"],
        documento["job_id"],
    )

    raw = canonico(documento)
    blob = cliente.bucket(BUCKET).blob(ruta)

    try:
        blob.upload_from_string(
            raw,
            content_type="application/json",
            if_generation_match=0,
            retry=None,
        )
    except PreconditionFailed as exc:
        raise RuntimeError(
            "INTENCION_EXISTENTE: BLOCK_AND_RECOVER"
        ) from exc

    ref = leer_intencion(cliente, ruta)

    if (
        ref is None
        or ref["raw"] != raw
        or ref["generation"] != str(blob.generation)
    ):
        raise RuntimeError(
            "INTENCION_NO_CONFIRMADA: BLOCK_AND_RECOVER"
        )

    return {
        k: v for k, v in ref.items()
        if k != "raw"
    }


def verificar_intencion(cliente, documento):
    ruta = ruta_intencion(
        documento["run_id"],
        documento["attempt_id"],
        documento["job_id"],
    )

    ref = leer_intencion(cliente, ruta)

    if ref is None:
        return None

    if ref["raw"] != canonico(documento):
        raise RuntimeError("INTENCION_INCOMPATIBLE")

    return {
        k: v for k, v in ref.items()
        if k != "raw"
    }


def decidir_recuperacion(job, intencion):
    if job is None:
        if intencion is not None:
            raise RuntimeError(
                "JOB_INCIERTO: BLOCK_AND_RECOVER"
            )
        return "NOT_SUBMITTED"

    if intencion is None:
        raise RuntimeError("JOB_SIN_INTENCION")

    estado = job.to_api_repr()["status"]

    if estado.get("errorResult") or estado.get("errors"):
        raise RuntimeError("JOB_FAILED")

    if estado["state"] not in (
        "PENDING", "RUNNING", "DONE"
    ):
        raise RuntimeError("ESTADO_DESCONOCIDO")

    return estado["state"]
