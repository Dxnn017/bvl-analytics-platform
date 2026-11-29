"""Materializacion local candidata de snapshots Silver.

No concede autorizacion Quality.
No escribe en GCS.
No publica Gold.
"""

import hashlib
import json
import re

from pathlib import Path, PurePosixPath

import pyarrow as pa
import pyarrow.parquet as pq

from flujo_silver_gold_v03 import leer_verificado

from vinculacion_criptografica_f8 import (
    validar_snapshot_fuente,
    leer_documento,
)

from reconstruir_particiones_hive import (
    reconstruir_particiones,
)


BUCKET = "gs://bvl26-silver-7f3a9c/versions/"

CAMPOS_REF = (
    "uri",
    "generation",
    "size_bytes",
    "sha256",
)


def exigir(condicion, mensaje):

    if not condicion:
        raise ValueError(mensaje)


def sha(datos):

    return hashlib.sha256(datos).hexdigest()


def referencia(archivo):

    return {
        campo: archivo[campo]
        for campo in CAMPOS_REF
    }


def escribir_exclusivo(ruta, datos):

    with ruta.open("xb") as f:
        f.write(datos)


def validar_inventario(snapshot, manifest):

    validar_snapshot_fuente(snapshot)

    exigir(
        manifest["version_id"]
        == snapshot["version_id"],
        "Version incompatible",
    )

    prefijo = manifest["version_prefix"]

    exigir(
        isinstance(prefijo, str)
        and prefijo.startswith(BUCKET)
        and prefijo.rstrip("/").endswith(
            "/version=" + snapshot["version_id"]
        ),
        "Prefijo Silver incompatible",
    )

    archivos = manifest["files"]

    exigir(
        isinstance(archivos, list)
        and bool(archivos)
        and manifest["files_count"] == len(archivos),
        "Inventario incompleto",
    )

    refs = [
        referencia(x)
        for x in archivos
    ]

    exigir(
        sorted(refs, key=lambda x: x["uri"])
        == sorted(
            snapshot["files"],
            key=lambda x: x["uri"],
        ),
        "Inventario distinto del snapshot",
    )

    exigir(
        len({x["uri"] for x in refs}) == len(refs),
        "Archivos duplicados",
    )

    total = 0

    for archivo in archivos:

        uri = archivo["uri"]

        exigir(
            uri.startswith(prefijo.rstrip("/") + "/")
            and uri.endswith(".parquet"),
            "Archivo fuera de la version",
        )

        relativo = uri[
            len(prefijo.rstrip("/")) + 1:
        ]

        exigir(
            all(
                parte not in ("", ".", "..")
                for parte in relativo.split("/")
            )
            and "\\" not in relativo
            and "#" not in relativo
            and "*" not in relativo,
            "Ruta de archivo incompatible",
        )

        filas = archivo["rows"]

        exigir(
            type(filas) is int
            and filas >= 0,
            "Conteo incompatible",
        )

        total += filas

    exigir(
        total == manifest["records_count"],
        "Total de filas incompatible",
    )

    return archivos


def materializar_snapshot(
    cliente,
    snapshot,
    producto_silver,
    tipos_esperados,
    claves,
    destino,
    *,
    max_bytes,
    max_rows,
):

    """Materializa bytes exactos y tablas Parquet locales.

    El resultado no acredita firmas, vigencia ni aprobacion.
    """

    validar_snapshot_fuente(snapshot)

    exigir(
        type(max_bytes) is int
        and max_bytes > 0
        and type(max_rows) is int
        and max_rows > 0,
        "Limites invalidos",
    )

    exigir(
        isinstance(tipos_esperados, dict)
        and bool(tipos_esperados)
        and isinstance(claves, (tuple, list))
        and bool(claves)
        and len(set(claves)) == len(claves)
        and set(claves).issubset(tipos_esperados),
        "Contrato fisico incompleto",
    )

    destino = Path(destino)

    exigir(
        destino.is_absolute()
        and not destino.exists()
        and destino.parent.is_dir(),
        "Destino local incompatible",
    )

    raw_manifest = leer_verificado(
        cliente,
        snapshot["manifest"],
    )

    manifest = leer_documento(raw_manifest)

    exigir(
        isinstance(manifest, dict)
        and manifest["product"] == producto_silver,
        "Producto Silver incompatible",
    )

    archivos = validar_inventario(
        snapshot, manifest
    )

    exigir(
        sum(x["size_bytes"] for x in archivos)
        <= max_bytes,
        "Limite de bytes excedido",
    )

    exigir(
        manifest["records_count"] <= max_rows,
        "Limite de filas excedido",
    )

    destino.mkdir(mode=0o700)

    originales = destino / "originales"
    normalizados = destino / "parquet"

    originales.mkdir(mode=0o700)
    normalizados.mkdir(mode=0o700)

    escribir_exclusivo(
        destino / "manifest.json",
        raw_manifest,
    )

    filas = 0
    identidades = set()
    evidencias = []

    esquema = None

    prefijo = manifest["version_prefix"]

    columnas_particion = manifest[
        "partition_columns"
    ]

    for indice, archivo in enumerate(
        archivos
    ):

        datos = leer_verificado(
            cliente,
            referencia(archivo),
        )

        nombre = f"part-{indice:06d}.parquet"

        original = originales / nombre

        escribir_exclusivo(
            original,
            datos,
        )

        tabla = pq.read_table(
            pa.BufferReader(datos),
            use_threads=False,
        )

        tabla = reconstruir_particiones(
            tabla,
            archivo["uri"],
            prefijo.rstrip("/") + "/",
            columnas_particion,
            tipos_esperados,
        )

        exigir(
            len(tabla.column_names)
            == len(set(tabla.column_names)),
            "Columnas duplicadas",
        )

        exigir(
            set(tabla.column_names)
            == set(tipos_esperados),
            "Columnas fisicas incompatibles",
        )

        for columna, tipo in tipos_esperados.items():

            exigir(
                str(tabla.schema.field(columna).type)
                == tipo,
                "Tipo incompatible: " + columna,
            )

        tabla = tabla.select(
            list(tipos_esperados)
        )

        if esquema is None:
            esquema = tabla.schema

        exigir(
            tabla.schema.equals(
                esquema,
                check_metadata=False,
            ),
            "Esquemas inconsistentes",
        )

        exigir(
            tabla.num_rows == archivo["rows"],
            "Filas fisicas incompatibles",
        )

        for registro in tabla.select(
            list(claves)
        ).to_pylist():

            identidad = tuple(
                registro[c]
                for c in claves
            )

            exigir(
                all(
                    valor is not None
                    for valor in identidad
                ),
                "Clave nula",
            )

            exigir(
                identidad not in identidades,
                "Clave global duplicada",
            )

            identidades.add(identidad)

        filas += tabla.num_rows

        exigir(
            filas <= max_rows,
            "Limite de filas excedido",
        )

        salida = normalizados / nombre

        with salida.open("xb") as f:

            pq.write_table(
                tabla,
                f,
                compression="snappy",
            )

        recuperada = pq.read_table(
            salida,
            use_threads=False,
        )

        exigir(
            recuperada.equals(tabla),
            "Round-trip Parquet incompatible",
        )

        evidencias.append({
            "source": referencia(archivo),
            "rows": tabla.num_rows,
            "original_path": str(original),
            "original_sha256":
                sha(original.read_bytes()),
            "normalized_path": str(salida),
            "normalized_sha256":
                sha(salida.read_bytes()),
            "normalized_size_bytes":
                salida.stat().st_size,
        })

    exigir(
        filas == manifest["records_count"],
        "Total fisico incompatible",
    )

    exigir(
        len(identidades) == filas,
        "Claves globales incompatibles",
    )

    resultado = {
        "schema_version":
            "BVL-F8-SILVER-PHYSICAL-CANDIDATE-v1",
        "product": producto_silver,
        "version_id": snapshot["version_id"],
        "manifest": snapshot["manifest"],
        "records_count": filas,
        "files_count": len(evidencias),
        "files": evidencias,
        "spark_parquet_path": str(normalizados),
        "physical_integrity_verified": True,
        "global_keys_verified": True,
        "quality_authorization_verified": False,
        "official_source_verified": False,
        "consumption_authorized": False,
        "execution_authorized": False,
        "publication_authorized": False,
    }

    escribir_exclusivo(
        destino / "materializacion.json",
        json.dumps(
            resultado,
            sort_keys=True,
            indent=2,
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8"),
    )

    return resultado


def ejecutar_productivo():

    raise PermissionError(
        "MATERIALIZACION_F8_NO_AUTORIZADA"
    )
