"""Entrada local del Workflow Gold T22."""

import re

from secuencia_bigquery_t22 import (
    _ejecutar_secuencia_supervisada,
)

ETAPAS = (
    "VERIFY_SILVER_PUBLICATION",
    "VERIFY_SIGNED_GOLD_AUTHORIZATION",
    "ACQUIRE_GOLD_LOCK_AND_CLAIM",
    "GOLD_DATAPROC",
    "GOLD_QUALITY",
    "VERIFY_BIGQUERY_AUTHORIZATION",
    "BIGQUERY_LOAD",
    "BIGQUERY_PRECHECK",
    "BIGQUERY_MERGE",
    "FINAL_RECONCILIATION",
    "GOLD_PUBLICATION",
    "VERIFY_VERSION_LABELS",
    "FINAL_RESULT",
)


def validar_entrada(evento):
    if not isinstance(evento, dict):
        raise ValueError("Entrada incompatible")

    for campo in ("run_id", "attempt_id"):
        valor = evento.get(campo)

        if not isinstance(valor, str) or not re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}",
            valor,
        ):
            raise ValueError("Identificador incompatible")

    if evento.get("silver_recibo") is None:
        raise ValueError("Recibo Silver requerido")

    run = evento["run_id"]

    return {
        "run_id": run,
        "attempt_id": evento["attempt_id"],
        "expected_result_uri": (
            "gs://bvl26-control-7f3a9c/"
            f"audit/gold/run_id={run}/resultado_run.json"
        ),
    }


def ejecutar_bigquery_local(
    evento,
    storage_cliente,
    bigquery_cliente,
    parametros,
    referencia,
    consultas,
    autorizar_carga,
    autorizar_consulta,
    maximum_bytes_billed,
):
    contexto = validar_entrada(evento)

    for campo in ("run_id", "attempt_id"):
        if contexto[campo] != parametros.get(campo):
            raise ValueError("Contexto incompatible")

    resultado = _ejecutar_secuencia_supervisada(
        storage_cliente,
        bigquery_cliente,
        parametros,
        referencia,
        consultas,
        autorizar_carga,
        autorizar_consulta,
        maximum_bytes_billed,
    )

    return {
        **resultado,
        **contexto,
        "bigquery_committed": False,
        "visible_as_production": False,
        "ml_execution_allowed": False,
    }


def ejecutar_workflow(evento):
    contexto = validar_entrada(evento)

    return {
        **contexto,
        "status": "EJECUCION_NO_AUTORIZADA",
        "quality_verified": False,
        "bigquery_committed": False,
        "reconciliation_verified": False,
        "visible_as_production": False,
        "ml_execution_allowed": False,
    }
