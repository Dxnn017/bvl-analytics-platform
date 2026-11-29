"""Preparacion del registro definitivo Gold T22."""

import re
import copy
from datetime import datetime, timezone

from versionado_publicacion_t22 import VERSION_HISTORICA

PRODUCTO = "mercado_valor_diario"
PRODUCTOS = {
    PRODUCTO,
    "actividad_sab_diaria",
    "empresa_trimestre",
}

CONTROL = "gs://bvl26-control-7f3a9c/"
GOLD = "gs://bvl26-gold-7f3a9c/"


def exigir(condicion, mensaje):
    if not condicion:
        raise ValueError(mensaje)


def validar_referencia(ref):
    exigir(isinstance(ref, dict), "Referencia invalida")

    exigir(
        isinstance(ref.get("uri"), str)
        and ref["uri"].startswith(CONTROL),
        "URI de control invalida",
    )

    exigir(
        re.fullmatch(
            r"[1-9][0-9]*",
            str(ref.get("generation", "")),
        ) is not None,
        "Generation invalida",
    )

    exigir(
        re.fullmatch(
            r"[a-f0-9]{64}",
            ref.get("sha256", ""),
        ) is not None,
        "SHA256 invalido",
    )

    exigir(
        type(ref.get("size_bytes")) is int
        and ref["size_bytes"] > 0,
        "Tamano invalido",
    )

    return copy.deepcopy(ref)


def preparar_registro_definitivo(
    anterior,
    parametros,
    manifest,
    manifest_ref,
    manifest_signature,
    release_ref,
    release_signature,
):
    exigir(
        anterior["schema_version"]
        == "BVL-GOLD-INTERNAL-REGISTRY-v1",
        "Registro incompatible",
    )

    exigir(
        anterior["project_id"] == "bvl-analytics-2026"
        and anterior["status"] == "GOLD_CURRENT_INTERNAL"
        and anterior["quality_approved"] is True,
        "Registro anterior invalido",
    )

    exigir(
        anterior["version_id"] == VERSION_HISTORICA,
        "Version anterior incompatible",
    )

    exigir(
        set(anterior["products"]) == PRODUCTOS,
        "Productos incompatibles",
    )

    exigir(
        parametros["mercado_previous_version"]
        == VERSION_HISTORICA,
        "Version previa incompatible",
    )

    version = parametros["mercado_new_version"]

    exigir(
        isinstance(version, str)
        and re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,62}", version)
        and version != VERSION_HISTORICA,
        "Nueva version incompatible",
    )

    for campo in ("run_id", "attempt_id", "batch_id"):
        exigir(
            manifest[campo] == parametros[campo],
            "Vinculacion incompatible: " + campo,
        )

    exigir(
        manifest["version_id"] == version,
        "Version manifest incompatible",
    )

    exigir(
        manifest["records_count"] == 83186
        and manifest["files_count"] == 101
        and manifest["bytes_total"] == 7653088,
        "Inventario fisico incompatible",
    )

    prefix = f"{GOLD}versions/{PRODUCTO}/version={version}/"

    exigir(
        manifest["version_prefix"].rstrip("/")
        == prefix.rstrip("/"),
        "Ruta fisica incompatible",
    )

    refs = [
        validar_referencia(ref)
        for ref in (
            manifest_ref,
            manifest_signature,
            release_ref,
            release_signature,
        )
    ]

    exigir(
        len({ref["uri"] for ref in refs}) == 4,
        "Referencias duplicadas",
    )

    for ref in refs:
        exigir(
            version in ref["uri"].split("/")
            or f"version_id={version}" in ref["uri"].split("/")
            or f"version={version}" in ref["uri"].split("/"),
            "Referencia fuera de version",
        )

    for producto, cantidad in (
        ("actividad_sab_diaria", 21911),
        ("empresa_trimestre", 5158),
        (PRODUCTO, 83130),
    ):
        datos = anterior["products"][producto]

        exigir(
            datos["version_id"] == VERSION_HISTORICA
            and datos["records_count"] == cantidad,
            "Base historica incompatible",
        )

    nuevo = copy.deepcopy(anterior)

    nuevo.update({
        "previous_version_id": VERSION_HISTORICA,
        "version_id": version,
        "run_id": parametros["run_id"],
        "attempt_id": parametros["attempt_id"],
        "batch_id": parametros["batch_id"],
        "registered_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "release": refs[2],
        "release_signature": refs[3],
        "quality_approved": False,
        "bigquery_authorized": False,
        "events_authorized": False,
    })

    nuevo["products"][PRODUCTO].update({
        "version_id": version,
        "version_prefix": prefix,
        "records_count": 83186,
        "files_count": 101,
        "bytes_total": 7653088,
        "manifest": refs[0],
        "manifest_signature": refs[1],
    })

    for producto in PRODUCTOS - {PRODUCTO}:
        exigir(
            nuevo["products"][producto]
            == anterior["products"][producto],
            "Producto historico modificado",
        )

    exigir(
        sum(
            p["records_count"]
            for p in nuevo["products"].values()
        ) == 110255,
        "Total Gold incompatible",
    )

    return {
        "status": "FINAL_REGISTRY_CANDIDATE",
        "registry": nuevo,
        "signatures_verified": False,
        "quality_verified": False,
        "registry_updated": False,
        "bigquery_committed": False,
        "visible_as_production": False,
        "ml_execution_allowed": False,
    }


def publicar_definitivo(*args, **kwargs):
    raise PermissionError(
        "PENDING_SIGNED_RELEASE_AND_PUBLICATION_AUTHORIZATION"
    )
