"""Validacion de resultados BigQuery T22."""

from configuracion_job_t21 import (
    construir_intencion,
    verificar_job,
)

from ejecutor_bigquery_t21 import job_id

from reconciliacion_t21 import (
    PREVIO,
    POSTERIOR,
    validar,
)


def verificar_job_final(
    job, parametros, operacion, configuracion
):
    intencion = construir_intencion(
        parametros,
        job_id(parametros, operacion),
        operacion,
        configuracion,
    )

    resultado = verificar_job(
        job, intencion, configuracion
    )

    if resultado["completed"] is not True:
        raise RuntimeError("JOB_NO_FINALIZADO")

    return resultado


def validar_consulta_final(
    job, parametros, operacion, configuracion
):
    esperados = {
        "precheck": PREVIO,
        "reconcile": POSTERIOR,
    }

    if operacion not in esperados:
        raise ValueError("Operacion incompatible")

    identidad = verificar_job_final(
        job, parametros, operacion, configuracion
    )

    filas = list(job.result(
        retry=None,
        job_retry=None,
        timeout=60,
    ))

    if len(filas) != 1:
        raise ValueError("Resultado ambiguo")

    observado = dict(filas[0])

    validar(observado, esperados[operacion])

    return {
        "verified": True,
        "job_id": identidad["job_id"],
        "operation": operacion,
        "metrics": observado,
    }


def validar_merge_final(
    job, parametros, configuracion
):
    identidad = verificar_job_final(
        job, parametros, "merge", configuracion
    )

    job.result(
        retry=None,
        job_retry=None,
        timeout=60,
    )

    raw = job.to_api_repr()

    if raw["statistics"]["query"].get(
        "statementType"
    ) != "SCRIPT":
        raise ValueError("MERGE transaccional incompatible")

    return {
        "verified": True,
        "job_id": identidad["job_id"],
        "script_completed": True,
        "commit_independently_verified": False,
    }


def consulta_commit_independiente():
    return """
SELECT
    product,
    batch_id,
    run_id,
    attempt_id,
    execution_scope_sha256,
    evidence_sha256
FROM `bvl-analytics-2026.gold_analytics_control.incremental_attempt_bindings_v3`
WHERE batch_id = @batch_id
"""


def consulta_grupo_transaccional():
    return """
SELECT
    batch_id,
    run_id,
    attempt_id,
    execution_scope_sha256,
    products_signature,
    status
FROM `bvl-analytics-2026.gold_analytics_control.incremental_groups_v3`
WHERE batch_id = @batch_id
"""


def validar_commit_independiente(
    parametros, ledger, versiones, bindings, grupos
):
    from versionado_publicacion_t22 import (
        validar_ledger,
        validar_versiones,
    )

    ledger_verificado = validar_ledger(
        parametros, ledger
    )

    versiones_verificadas = validar_versiones(
        parametros, versiones
    )

    contexto = {
        campo: parametros[campo]
        for campo in (
            "batch_id",
            "run_id",
            "attempt_id",
            "execution_scope_sha256",
        )
    }

    binding_esperado = {
        **contexto,
        "product": "mercado_valor_diario",
        "evidence_sha256": parametros[
            "mercado_evidence_sha256"
        ],
    }

    grupo_esperado = {
        **contexto,
        "products_signature": "mercado_valor_diario",
        "status": "COMPLETED",
    }

    bindings = list(bindings)
    grupos = list(grupos)

    if len(bindings) != 1:
        raise ValueError("Binding ausente o duplicado")

    if dict(bindings[0]) != binding_esperado:
        raise ValueError("Binding V3 incompatible")

    if len(grupos) != 1:
        raise ValueError("Grupo ausente o duplicado")

    if dict(grupos[0]) != grupo_esperado:
        raise ValueError("Grupo V3 incompatible")

    return {
        "status": "COMMIT_EVIDENCE_VALIDATED",
        "ledger": ledger_verificado,
        "versions": versiones_verificadas,
        "binding": binding_esperado,
        "group": grupo_esperado,
        "bigquery_committed": False,
        "visible_as_production": False,
        "ml_execution_allowed": False,
    }
