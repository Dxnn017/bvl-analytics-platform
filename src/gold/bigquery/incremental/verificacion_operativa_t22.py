"""Verificacion supervisada de evidencias transaccionales."""

from google.cloud import bigquery

from consulta_bigquery_t21 import (
    _presentar_consulta_supervisada,
)

from ejecutor_bigquery_t21 import recuperar_job

from validadores_bigquery_t22 import (
    consulta_commit_independiente,
    consulta_grupo_transaccional,
    validar_commit_independiente,
    verificar_job_final,
)

from versionado_publicacion_t22 import (
    consulta_ledger,
    consulta_versiones,
)


def consulta_evidencias():
    ledger = consulta_ledger().strip().rstrip(";")
    versiones = consulta_versiones().strip().rstrip(";")
    bindings = consulta_commit_independiente().strip().rstrip(";")
    grupos = consulta_grupo_transaccional().strip().rstrip(";")

    return f"""
SELECT
    ARRAY(SELECT AS STRUCT * FROM ({ledger})) AS ledger,
    ARRAY(SELECT AS STRUCT * FROM ({versiones})) AS versiones,
    ARRAY(SELECT AS STRUCT * FROM ({bindings})) AS bindings,
    ARRAY(SELECT AS STRUCT * FROM ({grupos})) AS grupos
"""


def preparar_configuracion_commit(parametros, maximum_bytes_billed):
    if type(maximum_bytes_billed) is not int:
        raise ValueError("Limite de facturacion invalido")

    if maximum_bytes_billed <= 0:
        raise ValueError("Limite de facturacion requerido")

    sql = consulta_evidencias()

    config = bigquery.QueryJobConfig(
        use_legacy_sql=False,
        use_query_cache=False,
        maximum_bytes_billed=maximum_bytes_billed,
        query_parameters=[
            bigquery.ScalarQueryParameter(
                "batch_id",
                "STRING",
                parametros["batch_id"],
            )
        ],
    )

    return sql, config


def verificar_commit_supervisado(
    storage_cliente,
    bigquery_cliente,
    parametros,
    verificar_autorizacion,
    maximum_bytes_billed,
):
    sql, config = preparar_configuracion_commit(
        parametros, maximum_bytes_billed
    )

    operacion = "verify_commit"

    resultado = _presentar_consulta_supervisada(
        storage_cliente,
        bigquery_cliente,
        parametros,
        operacion,
        sql,
        config,
        verificar_autorizacion,
    )

    if resultado["status"] != "DONE":
        return {
            "status": "BLOCK_AND_RECOVER",
            "stage": operacion,
            "automatic_retries": 0,
        }

    job = recuperar_job(
        bigquery_cliente,
        resultado["job_id"],
    )

    if job is None:
        raise RuntimeError("JOB_NO_RECUPERABLE")

    raw = config.to_api_repr()
    raw["query"]["query"] = sql

    verificar_job_final(
        job, parametros, operacion, raw
    )

    filas = list(job.result(
        retry=None,
        job_retry=None,
        timeout=60,
    ))

    if len(filas) != 1:
        raise RuntimeError("Evidencia ambigua")

    fila = filas[0]

    return validar_commit_independiente(
        parametros,
        fila["ledger"],
        fila["versiones"],
        fila["bindings"],
        fila["grupos"],
    )
