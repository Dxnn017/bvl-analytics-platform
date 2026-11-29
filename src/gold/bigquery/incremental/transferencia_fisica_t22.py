"""Transferencia supervisada de version fisica Gold."""

import hashlib
import re
from pathlib import Path

import pyarrow.parquet as pq

BUCKET = "bvl26-gold-7f3a9c"
PRODUCTO = "mercado_valor_diario"


def huella(raw):
    return hashlib.sha256(raw).hexdigest()


def preparar_transferencia(carpeta, inventario, version):
    carpeta = Path(carpeta)

    if not isinstance(version, str) or not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}", version
    ):
        raise ValueError("Version incompatible")

    if inventario["product"] != PRODUCTO:
        raise ValueError("Producto incompatible")

    if inventario["records_count"] != 83186:
        raise ValueError("Conteo incompatible")

    archivos = inventario["files"]

    if len(archivos) != 101:
        raise ValueError("Inventario incompatible")

    prefijo = f"versions/{PRODUCTO}/version={version}/"

    plan = []
    rutas = set()
    total = 0
    bytes_total = 0

    for entrada in archivos:
        relativa = entrada["relative_path"]

        if not re.fullmatch(
            r"anio=[0-9]{4}/mes=(?:[1-9]|0[1-9]|1[0-2])/"
            r"[A-Za-z0-9_-]+\.parquet",
            relativa,
        ):
            raise ValueError("Ruta incompatible")

        if relativa in rutas:
            raise ValueError("Archivo duplicado")

        rutas.add(relativa)

        archivo = carpeta / relativa

        if not archivo.resolve().is_relative_to(
            carpeta.resolve()
        ):
            raise ValueError("Ruta fuera del origen")

        raw = archivo.read_bytes()

        if len(raw) != entrada["size_bytes"]:
            raise ValueError("Tamano incompatible")

        if huella(raw) != entrada["sha256"]:
            raise ValueError("SHA256 incompatible")

        filas = pq.ParquetFile(
            archivo
        ).metadata.num_rows

        if filas != entrada["records_count"]:
            raise ValueError("Conteo fisico incompatible")

        total += filas
        bytes_total += len(raw)

        plan.append({
            **entrada,
            "object_name": prefijo + relativa,
            "uri": (
                f"gs://{BUCKET}/{prefijo}{relativa}"
            ),
        })

    reales = {
        f.relative_to(carpeta).as_posix()
        for f in carpeta.rglob("*.parquet")
    }

    if reales != rutas:
        raise ValueError("Inventario incompleto")

    if total != 83186:
        raise ValueError("Total incompatible")

    if bytes_total != inventario["bytes_total"]:
        raise ValueError("Bytes totales incompatibles")

    return {
        "product": PRODUCTO,
        "version_id": version,
        "version_prefix": f"gs://{BUCKET}/{prefijo}",
        "records_count": total,
        "files_count": len(plan),
        "bytes_total": bytes_total,
        "files": plan,
        "publication_authorized": False,
    }


def _transferir_archivo_supervisado(
    cliente,
    carpeta,
    entrada,
    verificar_autorizacion,
):
    raw = (
        Path(carpeta) / entrada["relative_path"]
    ).read_bytes()

    if len(raw) != entrada["size_bytes"]:
        raise ValueError("Tamano incompatible")

    if huella(raw) != entrada["sha256"]:
        raise ValueError("SHA256 incompatible")

    verificar_autorizacion(entrada)

    bucket = cliente.bucket(BUCKET)

    destino = bucket.blob(entrada["object_name"])

    destino.upload_from_string(
        raw,
        content_type="application/octet-stream",
        if_generation_match=0,
        retry=None,
        timeout=60,
    )

    generation = int(destino.generation)

    fijado = bucket.blob(
        entrada["object_name"],
        generation=generation,
    )

    observado = fijado.download_as_bytes(
        if_generation_match=generation,
        retry=None,
        timeout=60,
    )

    if observado != raw:
        raise RuntimeError("Transferencia incompatible")

    return {
        "uri": entrada["uri"],
        "generation": str(generation),
        "sha256": huella(observado),
        "size_bytes": len(observado),
        "records_count": entrada["records_count"],
    }


def publicar_productivo(*args, **kwargs):
    raise PermissionError(
        "PENDING_SIGNED_PHYSICAL_PUBLICATION"
    )
