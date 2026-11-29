"""Lectura distribuida de Parquet acreditados."""

import hashlib
import io

BUCKETS = {
    "bvl26-silver-7f3a9c",
    "bvl26-gold-7f3a9c",
}

def exigir(condicion, mensaje):
    if not condicion:
        raise ValueError(mensaje)


def leer_particion(referencias):
    from google.cloud import storage
    import pyarrow.parquet as pq

    cliente = storage.Client(
        project="bvl-analytics-2026"
    )

    try:
        for ref in referencias:
            uri = ref["uri"]

            exigir(
                uri.startswith("gs://"),
                "URI incompatible",
            )

            bucket, objeto = uri[5:].split("/", 1)

            exigir(
                bucket in BUCKETS
                and objeto.startswith("versions/")
                and ".." not in objeto.split("/"),
                "Ruta no autorizada",
            )

            generacion = int(ref["generation"])

            blob = cliente.bucket(bucket).blob(
                objeto,
                generation=generacion,
            )

            contenido = blob.download_as_bytes(
                if_generation_match=generacion,
                retry=None,
            )

            exigir(
                len(contenido) == ref["size_bytes"],
                "Tamano incompatible",
            )

            exigir(
                hashlib.sha256(contenido).hexdigest()
                == ref["sha256"],
                "SHA256 incompatible",
            )

            tabla = pq.ParquetFile(
                io.BytesIO(contenido)
            ).read()

            esperado = ref.get(
                "rows", ref.get("records_count")
            )

            exigir(
                type(esperado) is int
                and tabla.num_rows == esperado,
                "Conteo incompatible",
            )

            particiones = {}

            for segmento in objeto.split("/")[:-1]:
                if "=" not in segmento:
                    continue

                clave, valor = segmento.split("=", 1)

                if clave in {"anio", "mes", "trimestre"}:
                    particiones[clave] = int(valor)

            for fila in tabla.to_pylist():
                for clave, valor in particiones.items():
                    exigir(
                        clave not in fila
                        or fila[clave] == valor,
                        "Particion incompatible",
                    )

                    fila[clave] = valor

                yield fila

    finally:
        cliente.close()


def cargar_snapshot(spark, referencias, esquema):
    exigir(bool(referencias), "Inventario vacio")

    uris = [ref["uri"] for ref in referencias]

    exigir(
        len(uris) == len(set(uris)),
        "Archivos duplicados",
    )

    campos = set(esquema.fieldNames())

    def validar_fila(fila):
        exigir(
            set(fila) == campos,
            "Esquema fisico incompatible",
        )
        return fila

    rdd = (
        spark.sparkContext
        .parallelize(
            referencias,
            min(len(referencias), 8),
        )
        .mapPartitions(leer_particion)
        .map(validar_fila)
    )

    return spark.createDataFrame(rdd, esquema)
