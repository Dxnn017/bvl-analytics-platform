"""Manifest candidato de publicacion fisica Gold T22."""

import re

from versionado_publicacion_t22 import VERSION_HISTORICA

from transferencia_fisica_t22 import (
    BUCKET,
    PRODUCTO,
)


def construir_manifest(plan, referencias, parametros):
    version = parametros["mercado_new_version"]

    if parametros["mercado_previous_version"] != VERSION_HISTORICA:
        raise ValueError("Version anterior incompatible")

    if not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}", version
    ):
        raise ValueError("Version incompatible")

    if version == VERSION_HISTORICA:
        raise ValueError("Version historica no modificable")

    if plan["version_id"] != version:
        raise ValueError("Version incompatible")

    if plan["product"] != PRODUCTO:
        raise ValueError("Producto incompatible")

    prefijo = (
        f"gs://{BUCKET}/versions/"
        f"{PRODUCTO}/version={version}/"
    )

    if plan["version_prefix"] != prefijo:
        raise ValueError("Prefijo incompatible")

    if len(plan["files"]) != 101:
        raise ValueError("Plan incompleto")

    if len(referencias) != 101:
        raise ValueError("Transferencia incompleta")

    esperadas = {
        f["uri"]: f for f in plan["files"]
    }

    observadas = {
        f["uri"]: f for f in referencias
    }

    if len(esperadas) != 101 or len(observadas) != 101:
        raise ValueError("Referencias duplicadas")

    if set(esperadas) != set(observadas):
        raise ValueError("Inventario incompatible")

    for uri, referencia in observadas.items():
        esperado = esperadas[uri]

        if not uri.startswith(prefijo):
            raise ValueError("URI incompatible")

        for campo in (
            "sha256",
            "size_bytes",
            "records_count",
        ):
            if referencia[campo] != esperado[campo]:
                raise ValueError("Referencia incompatible")

        if not re.fullmatch(
            r"[0-9a-f]{64}", referencia["sha256"]
        ):
            raise ValueError("SHA256 incompatible")

        generacion = referencia["generation"]

        if not isinstance(generacion, str):
            raise ValueError("Generacion incompatible")

        if not re.fullmatch(r"[1-9][0-9]*", generacion):
            raise ValueError("Generacion incompatible")

    total = sum(
        f["records_count"] for f in referencias
    )

    bytes_total = sum(
        f["size_bytes"] for f in referencias
    )

    if total != 83186:
        raise ValueError("Conteo incompatible")

    if bytes_total != plan["bytes_total"]:
        raise ValueError("Bytes incompatibles")

    return {
        "schema_version": "BVL-GOLD-PHYSICAL-CANDIDATE-v1",
        "status": "PHYSICAL_MANIFEST_CANDIDATE",
        "project_id": "bvl-analytics-2026",
        "product": PRODUCTO,
        "run_id": parametros["run_id"],
        "attempt_id": parametros["attempt_id"],
        "batch_id": parametros["batch_id"],
        "previous_version_id": VERSION_HISTORICA,
        "version_id": version,
        "version_prefix": prefijo,
        "records_count": total,
        "files_count": len(referencias),
        "bytes_total": bytes_total,
        "files": [
            observadas[uri] for uri in sorted(observadas)
        ],
        "preserved_versions": {
            "actividad_sab_diaria": VERSION_HISTORICA,
            "empresa_trimestre": VERSION_HISTORICA,
        },
        "quality_verified": False,
        "publication_authorized": False,
        "bigquery_committed": False,
        "visible_as_production": False,
        "ml_execution_allowed": False,
    }


def publicar_manifest(*args, **kwargs):
    raise PermissionError(
        "PENDING_SIGNED_MANIFEST_AUTHORIZATION"
    )
