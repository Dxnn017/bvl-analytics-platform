"""Primitivas supervisadas de publicacion Gold T22."""

import hashlib
import re

from intencion_bigquery_gcs import canonico
from versionado_publicacion_t22 import (
    PROJECT,
    VERSION_HISTORICA,
    versiones_esperadas,
    verificar_etiquetas,
)

BUCKET = "bvl26-control-7f3a9c"


def _escribir_evidencia_candidata(
    cliente, parametros, documento
):
    run = parametros["run_id"]
    attempt = parametros["attempt_id"]

    for valor in (run, attempt):
        if not re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}",
            valor,
        ):
            raise ValueError("Identificador incompatible")

    informe = documento["report"]

    if informe["run_id"] != run:
        raise ValueError("Run incompatible")

    if informe["attempt_id"] != attempt:
        raise ValueError("Attempt incompatible")

    for campo in (
        "bigquery_committed",
        "visible_as_production",
        "publication_authorized",
        "ml_execution_allowed",
    ):
        if informe[campo] is not False:
            raise PermissionError("Publicacion prematura")

    if documento["report_sha256"] != hashlib.sha256(
        canonico(informe)
    ).hexdigest():
        raise ValueError("Huella del informe incompatible")

    objeto = (
        f"audit/gold/run_id={run}/"
        f"attempt_id={attempt}/"
        "resultado_reconciliacion_candidato.json"
    )

    raw = canonico(documento)

    bucket = cliente.bucket(BUCKET)
    blob = bucket.blob(objeto)

    blob.upload_from_string(
        raw,
        content_type="application/json",
        if_generation_match=0,
        retry=None,
        timeout=60,
    )

    generation = int(blob.generation)

    fijado = bucket.blob(
        objeto, generation=generation
    )

    observado = fijado.download_as_bytes(
        if_generation_match=generation,
        retry=None,
        timeout=60,
    )

    if observado != raw:
        raise RuntimeError("Evidencia persistida incompatible")

    return {
        "uri": f"gs://{BUCKET}/{objeto}",
        "generation": str(generation),
        "sha256": hashlib.sha256(raw).hexdigest(),
        "size_bytes": len(raw),
    }


def _actualizar_etiqueta_supervisada(
    cliente, parametros, verificar_autorizacion
):
    esperado = versiones_esperadas(parametros)

    tablas = {}

    for producto in esperado:
        tabla = cliente.get_table(
            f"{PROJECT}.gold_analytics.{producto}",
            retry=None,
            timeout=60,
        )

        vigente = (tabla.labels or {}).get("version_gold")

        permitidas = {VERSION_HISTORICA}

        if producto == "mercado_valor_diario":
            permitidas.add(esperado[producto])

        if vigente not in permitidas:
            raise RuntimeError("Version concurrente incompatible")

        tablas[producto] = tabla

    producto = "mercado_valor_diario"
    tabla = tablas[producto]

    verificar_autorizacion(parametros, tabla)

    if tabla.labels["version_gold"] != esperado[producto]:
        if not tabla.etag:
            raise RuntimeError("ETag requerido")

        tabla.labels = {
            **tabla.labels,
            "version_gold": esperado[producto],
        }

        cliente.update_table(
            tabla,
            ["labels"],
            retry=None,
            timeout=60,
        )

    return verificar_etiquetas(cliente, parametros)


def publicar_productivo(*args, **kwargs):
    raise PermissionError(
        "PENDING_SIGNED_PUBLICATION_AUTHORIZATION"
    )
