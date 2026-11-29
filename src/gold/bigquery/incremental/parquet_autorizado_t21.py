"""Lectura fisica del Parquet T21 por generacion exacta."""

import hashlib
import io
import re

import pyarrow.parquet as pq

BUCKET = "bvl26-gold-7f3a9c"


def obtener_parquet_verificado(cliente, parametros, referencia):
    for campo in ("run_id", "attempt_id", "batch_id"):
        if not re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}",
            parametros[campo],
        ):
            raise ValueError("Identificador incompatible")

    objeto = (
        "staging/incremental_fase8/"
        f"run_id={parametros['run_id']}/"
        f"attempt_id={parametros['attempt_id']}/"
        f"batch_id={parametros['batch_id']}/"
        "mercado_valor_diario.parquet"
    )

    if referencia["uri"] != f"gs://{BUCKET}/{objeto}":
        raise ValueError("Parquet fuera del alcance")

    if not re.fullmatch(
        r"[1-9][0-9]*", referencia["generation"]
    ):
        raise ValueError("Generation incompatible")

    if not re.fullmatch(
        r"[a-f0-9]{64}", referencia["sha256"]
    ):
        raise ValueError("SHA-256 incompatible")

    gen = int(referencia["generation"])

    blob = cliente.bucket(BUCKET).blob(
        objeto, generation=gen
    )

    raw = blob.download_as_bytes(
        if_generation_match=gen,
        retry=None,
        timeout=60,
    )

    if len(raw) != referencia["size_bytes"]:
        raise ValueError("Tamano incompatible")

    if hashlib.sha256(raw).hexdigest() != referencia["sha256"]:
        raise ValueError("Parquet alterado")

    parquet = pq.ParquetFile(io.BytesIO(raw))

    if parquet.metadata.num_rows != 56:
        raise ValueError("Conteo incompatible")

    if len(parquet.schema_arrow.names) != 47:
        raise ValueError("Columnas incompatibles")

    return io.BytesIO(raw)
