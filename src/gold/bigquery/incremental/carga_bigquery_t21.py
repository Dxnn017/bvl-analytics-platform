"""Carga incremental candidata con recuperacion persistente."""

from ejecutor_bigquery_t21 import (
    PROJECT,
    REGION,
    configuracion_carga,
    preparar_job_persistente,
)

from intencion_bigquery_gcs import registrar_intencion
from configuracion_job_t21 import verificar_job

DESTINATION = (
    PROJECT
    + ".gold_analytics_staging.mercado_valor_diario_delta"
)


def preparar_carga(parametros, referencia):
    uri = referencia["uri"]

    if not uri.startswith(
        "gs://bvl26-gold-7f3a9c/staging/incremental_fase8/"
    ):
        raise ValueError("Origen fuera del staging autorizado")

    if any(c in uri for c in ("*", "?", "#", "\n", "\r")):
        raise ValueError("URI incompatible")

    if not uri.endswith("/mercado_valor_diario.parquet"):
        raise ValueError("Archivo incompatible")

    if parametros["mercado_expected_rows"] != 56:
        raise ValueError("Conteo T21 incompatible")

    config = configuracion_carga()
    raw = config.to_api_repr()

    raw["load"]["sourceUris"] = [uri]

    raw["load"]["destinationTable"] = {
        "projectId": PROJECT,
        "datasetId": "gold_analytics_staging",
        "tableId": "mercado_valor_diario_delta",
    }

    return config, raw


def validar_resultado_carga(job):
    raw = job.to_api_repr()

    if raw["status"]["state"] != "DONE":
        raise RuntimeError("Carga no finalizada")

    if raw["status"].get("errorResult") or raw["status"].get("errors"):
        raise RuntimeError("Carga fallida")

    estadisticas = raw["statistics"]["load"]

    if int(estadisticas["outputRows"]) != 56:
        raise RuntimeError("Conteo cargado incompatible")

    if int(estadisticas.get("badRecords", 0)) != 0:
        raise RuntimeError("Registros invalidos")

    return {
        "status": "LOAD_VERIFIED",
        "loaded_rows": 56,
        "bigquery_committed": False,
        "visible_as_production": False,
    }


def presentar_o_recuperar_carga(
    storage_cliente,
    bigquery_cliente,
    parametros,
    referencia,
):
    config, raw = preparar_carga(
        parametros, referencia
    )

    estado = preparar_job_persistente(
        storage_cliente,
        bigquery_cliente,
        parametros,
        "load",
        raw,
    )

    if estado["status"] != "NOT_SUBMITTED":
        return estado

    # No presentar jobs hasta integrar la autorizacion
    # firmada, reserva activa y verificacion fisica.
    raise PermissionError(
        "LOAD_PENDING_OPERATIONAL_AUTHORIZATION"
    )


def preparar_carga_directa(parametros, referencia):
    import hashlib
    import re

    from intencion_bigquery_gcs import canonico

    config, raw = preparar_carga(
        parametros, referencia
    )

    for campo in ("run_id", "attempt_id", "batch_id"):
        if not re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}",
            parametros[campo],
        ):
            raise ValueError("Identificador incompatible")

    esperado = (
        "gs://bvl26-gold-7f3a9c/"
        "staging/incremental_fase8/"
        f"run_id={parametros['run_id']}/"
        f"attempt_id={parametros['attempt_id']}/"
        f"batch_id={parametros['batch_id']}/"
        "mercado_valor_diario.parquet"
    )

    if referencia["uri"] != esperado:
        raise ValueError("Origen fuera del alcance")

    if set(referencia) != {
        "uri", "generation", "sha256", "size_bytes"
    }:
        raise ValueError("Referencia fisica incompatible")

    if not re.fullmatch(
        r"[1-9][0-9]*", referencia["generation"]
    ):
        raise ValueError("Generation incompatible")

    if not re.fullmatch(
        r"[a-f0-9]{64}", referencia["sha256"]
    ):
        raise ValueError("SHA incompatible")

    if (
        type(referencia["size_bytes"]) is not int
        or referencia["size_bytes"] <= 0
    ):
        raise ValueError("Tamano incompatible")

    raw["load"].pop("sourceUris")

    huella = hashlib.sha256(
        canonico(referencia)
    ).hexdigest()

    labels = {
        "input_sha_a": huella[:32],
        "input_sha_b": huella[32:],
    }

    config.labels = labels
    raw["labels"] = labels

    return config, raw


def _presentar_carga_supervisada(
    storage_cliente,
    bigquery_cliente,
    parametros,
    referencia,
    verificar_autorizacion_operativa,
):
    from parquet_autorizado_t21 import (
        obtener_parquet_verificado,
    )
    from ejecutor_bigquery_t21 import recuperar_job

    config, raw = preparar_carga_directa(
        parametros, referencia
    )

    verificar_autorizacion_operativa(
        parametros, referencia, raw
    )

    estado = preparar_job_persistente(
        storage_cliente,
        bigquery_cliente,
        parametros,
        "load",
        raw,
    )

    jid = estado["job_id"]

    if estado["status"] == "DONE":
        job = recuperar_job(bigquery_cliente, jid)

        if job is None:
            raise RuntimeError("JOB_INCIERTO")

        from validadores_bigquery_t22 import verificar_job_final

        verificar_job_final(job, parametros, "load", raw)

        return {
            **validar_resultado_carga(job),
            "job_id": jid,
            "configuration_verified": True,
        }

    if estado["status"] in ("PENDING", "RUNNING"):
        return estado

    if estado["status"] != "NOT_SUBMITTED":
        raise RuntimeError("ESTADO_DESCONOCIDO")

    archivo = obtener_parquet_verificado(
        storage_cliente, parametros, referencia
    )

    verificar_autorizacion_operativa(
        parametros, referencia, raw
    )

    intencion = estado["intent"]

    intent_ref = registrar_intencion(
        storage_cliente, intencion
    )

    verificar_autorizacion_operativa(
        parametros, referencia, raw
    )

    try:
        job = bigquery_cliente.load_table_from_file(
            archivo,
            DESTINATION,
            job_id=jid,
            project=PROJECT,
            location=REGION,
            job_config=config,
            rewind=True,
            size=referencia["size_bytes"],
            num_retries=0,
            timeout=60,
        )
    except Exception as exc:
        raise RuntimeError(
            "LOAD_INCIERTO: BLOCK_AND_RECOVER"
        ) from exc

    resultado = verificar_job(
        job, intencion, raw
    )

    return {
        "status": resultado["state"],
        "job_id": jid,
        "intent_ref": intent_ref,
        "configuration_verified": True,
        "bigquery_committed": False,
        "visible_as_production": False,
    }
