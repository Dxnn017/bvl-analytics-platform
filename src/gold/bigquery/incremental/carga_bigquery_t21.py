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
