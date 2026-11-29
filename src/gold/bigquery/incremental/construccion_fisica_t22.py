"""Construccion fisica local Gold incremental T22."""

import hashlib
import json
import shutil
from pathlib import Path
from collections import defaultdict

import pyarrow as pa
import pyarrow.parquet as pq


CONTROL = {
    "operation",
    "delete_authorized",
    "batch_id",
    "payload_sha256",
    "run_id",
    "source_version",
}


def sha256(ruta):
    return hashlib.sha256(ruta.read_bytes()).hexdigest()


def construir_version(historico, delta, destino):
    historico = Path(historico)
    delta = Path(delta)
    destino = Path(destino)

    if destino.exists():
        raise FileExistsError(destino)

    archivos = sorted(historico.rglob("*.parquet"))

    if len(archivos) != 100:
        raise ValueError("Inventario historico incompatible")

    esquema = pq.ParquetFile(archivos[0]).schema_arrow

    claves = set()
    registros = 0

    for archivo in archivos:
        parquet = pq.ParquetFile(archivo)

        if not parquet.schema_arrow.equals(esquema):
            raise ValueError("Esquema historico incompatible")

        tabla = parquet.read(
            columns=["nemonico", "fecha", "fuente"]
        )

        for fila in tabla.to_pylist():
            clave = (fila["nemonico"], fila["fecha"])

            if not all(clave) or clave in claves:
                raise ValueError("Clave historica invalida")

            if fila["fuente"] is not None:
                raise ValueError("Fuente historica incompatible")

            claves.add(clave)
            registros += 1

    if registros != 83130:
        raise ValueError("Conteo historico incompatible")

    incremento = pq.ParquetFile(delta).read()

    if incremento.num_rows != 56:
        raise ValueError("Delta incompatible")

    esperadas = set(esquema.names) | {
        "anio", "mes"
    } | CONTROL

    if set(incremento.column_names) != esperadas:
        raise ValueError("Columnas incrementales incompatibles")

    particiones = defaultdict(list)

    for fila in incremento.to_pylist():
        clave = (fila["nemonico"], fila["fecha"])

        if not all(clave) or clave in claves:
            raise ValueError("Clave incremental invalida")

        if fila["operation"] != "UPSERT":
            raise ValueError("Operacion incompatible")

        if fila["delete_authorized"] is not False:
            raise ValueError("Eliminacion no permitida")

        if fila["fuente"] != "BVL":
            raise ValueError("Fuente incremental incompatible")

        fecha = fila["fecha"]

        if (fila["anio"], fila["mes"]) != (
            fecha.year, fecha.month
        ):
            raise ValueError("Particion incompatible")

        claves.add(clave)

        particiones[(fecha.year, fecha.month)].append({
            campo: fila[campo]
            for campo in esquema.names
        })

    if len(claves) != 83186:
        raise ValueError("Conteo final incompatible")

    destino.mkdir(parents=True, exist_ok=False)

    for archivo in archivos:
        copia = destino / archivo.relative_to(historico)

        copia.parent.mkdir(parents=True, exist_ok=True)

        shutil.copy2(archivo, copia)

        if sha256(archivo) != sha256(copia):
            raise RuntimeError("Historico alterado")

    for (anio, mes), filas in sorted(particiones.items()):
        carpeta = destino / f"anio={anio}" / f"mes={mes}"

        carpeta.mkdir(parents=True, exist_ok=True)

        archivo = carpeta / "part-incremental-t22.parquet"

        if archivo.exists():
            raise FileExistsError(archivo)

        tabla = pa.Table.from_pylist(
            filas, schema=esquema
        )

        pq.write_table(
            tabla, archivo, compression="snappy"
        )

        if not pq.ParquetFile(archivo).read().equals(tabla):
            raise RuntimeError("Roundtrip incompatible")

    inventario = []

    for archivo in sorted(destino.rglob("*.parquet")):
        inventario.append({
            "relative_path": str(
                archivo.relative_to(destino)
            ),
            "records_count": pq.ParquetFile(
                archivo
            ).metadata.num_rows,
            "size_bytes": archivo.stat().st_size,
            "sha256": sha256(archivo),
        })

    total = sum(
        f["records_count"] for f in inventario
    )

    if total != 83186:
        raise RuntimeError("Conteo fisico incompatible")

    return {
        "status": "GOLD_PHYSICAL_CANDIDATE_LOCAL",
        "product": "mercado_valor_diario",
        "historical_rows": 83130,
        "inserted_rows": 56,
        "records_count": total,
        "historical_files_preserved": len(archivos),
        "files_count": len(inventario),
        "bytes_total": sum(
            f["size_bytes"] for f in inventario
        ),
        "files": inventario,
        "quality_verified": False,
        "publication_authorized": False,
        "visible_as_production": False,
    }
