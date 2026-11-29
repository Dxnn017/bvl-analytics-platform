"""Secuencia supervisada BigQuery T22.

No constituye por si misma una autorizacion operativa.
"""

from carga_bigquery_t21 import (
    _presentar_carga_supervisada,
)

from consulta_bigquery_t21 import (
    _presentar_consulta_supervisada,
)

from ejecutor_bigquery_t21 import recuperar_job

from carga_bigquery_t21 import validar_resultado_carga


def _detener(etapa, estado):
    return {
        "status": "BLOCK_AND_RECOVER",
        "stage": etapa,
        "job_state": estado,
        "automatic_retries": 0,
        "bigquery_committed": False,
        "visible_as_production": False,
    }


def _ejecutar_secuencia_supervisada(
    storage_cliente,
    bigquery_cliente,
    parametros,
    referencia,
    consultas,
    autorizar_carga,
    autorizar_consulta,
    maximum_bytes_billed,
):
    if set(consultas) != {
        "precheck", "merge", "reconcile"
    }:
        raise ValueError("Secuencia SQL incompleta")

    carga = _presentar_carga_supervisada(
        storage_cliente,
        bigquery_cliente,
        parametros,
        referencia,
        autorizar_carga,
    )

    estado = carga["status"]

    if estado == "DONE":
        job = recuperar_job(
            bigquery_cliente, carga["job_id"]
        )

        if job is None:
            return _detener("load", "UNKNOWN")

        from carga_bigquery_t21 import preparar_carga_directa
        from validadores_bigquery_t22 import verificar_job_final

        _, raw_carga = preparar_carga_directa(
            parametros, referencia
        )

        verificar_job_final(
            job, parametros, "load", raw_carga
        )

        carga = {
            **validar_resultado_carga(job),
            "job_id": carga["job_id"],
            "configuration_verified": True,
        }

    if carga["status"] != "LOAD_VERIFIED":
        return _detener("load", carga["status"])

    if carga["loaded_rows"] != 56:
        raise RuntimeError("Carga incompatible")

    evidencias = {"load": carga}

    for etapa in ("precheck", "merge", "reconcile"):
        sql, config = consultas[etapa]

        resultado = _presentar_consulta_supervisada(
            storage_cliente,
            bigquery_cliente,
            parametros,
            etapa,
            sql,
            config,
            autorizar_consulta,
        )

        if resultado["status"] != "DONE":
            return _detener(
                etapa, resultado["status"]
            )

        job = recuperar_job(
            bigquery_cliente,
            resultado["job_id"],
        )

        if job is None:
            return _detener(etapa, "UNKNOWN")

        from validadores_bigquery_t22 import (
            validar_consulta_final,
            validar_merge_final,
        )

        raw = config.to_api_repr()
        raw["query"]["query"] = sql

        if etapa == "merge":
            evidencia = validar_merge_final(
                job, parametros, raw
            )
        else:
            evidencia = validar_consulta_final(
                job, parametros, etapa, raw
            )

        if not isinstance(evidencia, dict):
            raise RuntimeError("Evidencia incompatible")

        if evidencia.get("verified") is not True:
            raise RuntimeError(
                "Validacion fallida: " + etapa
            )

        evidencias[etapa] = evidencia

    from verificacion_operativa_t22 import (
        verificar_commit_supervisado,
    )

    commit = verificar_commit_supervisado(
        storage_cliente,
        bigquery_cliente,
        parametros,
        autorizar_consulta,
        maximum_bytes_billed,
    )

    if commit["status"] != "COMMIT_EVIDENCE_VALIDATED":
        return _detener(
            "verify_commit",
            commit["status"],
        )

    evidencias["commit"] = commit

    return {
        "status": "SEQUENCE_VALIDATED_CANDIDATE",
        "evidence": evidencias,
        "automatic_retries": 0,
        "bigquery_committed": False,
        "visible_as_production": False,
        "ml_execution_allowed": False,
    }


def ejecutar_productivo(*args, **kwargs):
    raise PermissionError(
        "PENDING_INDEPENDENT_OPERATIONAL_AUTHORIZATION"
    )
