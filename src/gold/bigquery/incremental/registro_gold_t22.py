"""Validacion y escritura condicionada del registro Gold."""

import hashlib
from copy import deepcopy

from intencion_bigquery_gcs import canonico

from versionado_publicacion_t22 import (
    VERSION_HISTORICA,
    versiones_esperadas,
)

BUCKET = "bvl26-control-7f3a9c"
OBJETO = "version_registry/gold/current.json"


def validar_transicion(anterior, nuevo, parametros):
    esperado = versiones_esperadas(parametros)

    for documento in (anterior, nuevo):
        if documento["schema_version"] != (
            "BVL-GOLD-INTERNAL-REGISTRY-v1"
        ):
            raise ValueError("Esquema incompatible")

        if documento["status"] != "GOLD_CURRENT_INTERNAL":
            raise ValueError("Estado incompatible")

        if documento["project_id"] != "bvl-analytics-2026":
            raise ValueError("Proyecto incompatible")

        if documento["quality_approved"] is not True:
            raise ValueError("Quality requerido")

        if set(documento["products"]) != set(esperado):
            raise ValueError("Productos incompatibles")

    if anterior["version_id"] != VERSION_HISTORICA:
        raise ValueError("Base historica incompatible")

    if nuevo["previous_version_id"] != anterior["version_id"]:
        raise ValueError("Continuidad incompatible")

    if nuevo["version_id"] != esperado["mercado_valor_diario"]:
        raise ValueError("Nueva version incompatible")

    for campo in ("run_id", "attempt_id", "batch_id"):
        if nuevo[campo] != parametros[campo]:
            raise ValueError("Contexto incompatible")

    if nuevo["blocked_products"] != anterior["blocked_products"]:
        raise ValueError("Productos bloqueados alterados")

    conteos = {
        "mercado_valor_diario": 83186,
        "actividad_sab_diaria": 21911,
        "empresa_trimestre": 5158,
    }

    for producto, version in esperado.items():
        actual = nuevo["products"][producto]

        if actual["version_id"] != version:
            raise ValueError("Version incompatible")

        if actual["records_count"] != conteos[producto]:
            raise ValueError("Conteo incompatible")

        if producto != "mercado_valor_diario":
            if actual != anterior["products"][producto]:
                raise ValueError("Producto no afectado alterado")

    return deepcopy(nuevo)


def _persistir_registro_supervisado(
    cliente,
    anterior,
    nuevo,
    parametros,
    generation,
    sha256_anterior,
    verificar_autorizacion,
):
    if type(generation) is not int or generation <= 0:
        raise ValueError("Generacion CAS requerida")

    validar_transicion(anterior, nuevo, parametros)

    bucket = cliente.bucket(BUCKET)

    vigente = bucket.blob(
        OBJETO, generation=generation
    )

    raw_anterior = vigente.download_as_bytes(
        if_generation_match=generation,
        retry=None,
        timeout=60,
    )

    import json

    if hashlib.sha256(raw_anterior).hexdigest() != sha256_anterior:
        raise ValueError("Huella anterior incompatible")

    if json.loads(raw_anterior) != anterior:
        raise ValueError("Registro anterior incompatible")

    verificar_autorizacion(
        parametros, anterior, nuevo, generation
    )

    raw = canonico(nuevo)

    destino = bucket.blob(OBJETO)

    destino.upload_from_string(
        raw,
        content_type="application/json",
        if_generation_match=generation,
        retry=None,
        timeout=60,
    )

    nueva_generacion = int(destino.generation)

    fijado = bucket.blob(
        OBJETO, generation=nueva_generacion
    )

    observado = fijado.download_as_bytes(
        if_generation_match=nueva_generacion,
        retry=None,
        timeout=60,
    )

    if observado != raw:
        raise RuntimeError("Registro persistido incompatible")

    return {
        "uri": f"gs://{BUCKET}/{OBJETO}",
        "generation": str(nueva_generacion),
        "sha256": hashlib.sha256(raw).hexdigest(),
        "size_bytes": len(raw),
    }


def publicar_registro(*args, **kwargs):
    raise PermissionError(
        "PENDING_SIGNED_GOLD_PUBLICATION"
    )
