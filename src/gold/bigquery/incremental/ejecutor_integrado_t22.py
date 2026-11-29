"""Integracion interna de seguridad y secuencia BigQuery."""

from entrada_workflow_t22 import validar_entrada

from seguridad_operativa_t22 import (
    verificar_seguridad_bigquery,
    preparar_exclusion,
)

from secuencia_bigquery_t22 import (
    _ejecutar_secuencia_supervisada,
)


def preparar_ejecucion(
    evento,
    parametros,
    autorizacion_raw,
    firma,
    pem,
    contexto,
):
    entrada = validar_entrada(evento)

    for campo in ("run_id", "attempt_id"):
        if not (
            entrada[campo]
            == parametros[campo]
            == contexto[campo]
        ):
            raise PermissionError(
                "Contexto incompatible: " + campo
            )

    if parametros["batch_id"] != contexto["batch_id"]:
        raise PermissionError("Batch incompatible")

    if evento.get("project_id") != "bvl-analytics-2026":
        raise PermissionError("Proyecto incompatible")

    if evento.get("region") != "southamerica-west1":
        raise PermissionError("Region incompatible")

    for campo in ("execution_scope_sha256",):
        if parametros[campo] != contexto[campo]:
            raise PermissionError("Alcance incompatible")

    if parametros["mercado_transfer_sha256"] != contexto["transfer_sha256"]:
        raise PermissionError("Transferencia incompatible")

    seguridad = verificar_seguridad_bigquery(
        autorizacion_raw,
        firma,
        pem,
        contexto,
    )

    if seguridad["status"] != (
        "SIGNED_SCOPE_VALIDATED_CANDIDATE"
    ):
        raise PermissionError("Seguridad incompatible")

    exclusion = preparar_exclusion(contexto)

    return {
        "status": "PENDING_OPERATIONAL_EXCLUSION",
        "run_id": entrada["run_id"],
        "attempt_id": entrada["attempt_id"],
        "batch_id": contexto["batch_id"],
        "authorization_sha256": seguridad[
            "authorization_sha256"
        ],
        "reservation_authorization_sha256":
            contexto["reservation_authorization_sha256"],
        "claim_authorization_sha256":
            contexto["claim_authorization_sha256"],
        "active_lock": contexto["active_lock"],
        "persistent_claim": contexto["persistent_claim"],
        "exclusion": exclusion,
        "bigquery_committed": False,
        "visible_as_production": False,
        "ml_execution_allowed": False,
    }


def ejecutar_bigquery_integrado(
    evento,
    parametros,
    autorizacion_raw,
    firma,
    pem,
    contexto,
):
    resultado = preparar_ejecucion(
        evento,
        parametros,
        autorizacion_raw,
        firma,
        pem,
        contexto,
    )

    # No ejecutar hasta verificar lock y claim reales,
    # identidad operativa y configuracion firmada.
    return resultado


from exclusion_gold_t22 import (
    verificar_exclusion,
)


def verificar_exclusion_integrada(
    cliente, preparacion, exclusion
):
    if preparacion["status"] != "PENDING_OPERATIONAL_EXCLUSION":
        raise PermissionError("Preparacion incompatible")

    if exclusion.get("status") != "EXCLUSION_VERIFIED_CANDIDATE":
        raise PermissionError("Exclusion no verificada")

    refs = exclusion["references"]
    lock = exclusion["lock_document"]
    claim = exclusion["claim_document"]

    plan = preparacion["exclusion"]

    for campo in (
        "run_id", "attempt_id", "batch_id",
        "claim_authorization_sha256",
    ):
        if not (
            lock[campo] == claim[campo] == preparacion[campo]
        ):
            raise PermissionError("Vinculacion incompatible")

    if not (
        lock["authorization_sha256"]
        == claim["authorization_sha256"]
        == preparacion["reservation_authorization_sha256"]
    ):
        raise PermissionError("Reserva no autorizada")

    if (
        refs["lock"] != preparacion["active_lock"]
        or refs["claim"] != preparacion["persistent_claim"]
    ):
        raise PermissionError("Referencias no autorizadas")

    if refs["lock"]["uri"] != plan["active_lock_uri"]:
        raise PermissionError("Ruta lock incompatible")

    if refs["claim"]["uri"] != plan["persistent_claim_uri"]:
        raise PermissionError("Ruta claim incompatible")

    if claim["lock"] != refs["lock"]:
        raise PermissionError("Claim no vinculado al lock")

    if verificar_exclusion(cliente, refs["lock"], lock) is not True:
        raise PermissionError("Lock no verificado")

    if verificar_exclusion(cliente, refs["claim"], claim) is not True:
        raise PermissionError("Claim no verificado")

    return {
        "status": "EXCLUSION_BOUND_CANDIDATE",
        "run_id": preparacion["run_id"],
        "attempt_id": preparacion["attempt_id"],
        "batch_id": preparacion["batch_id"],
        "references": refs,
        "execution_authorized": False,
        "bigquery_committed": False,
        "visible_as_production": False,
        "ml_execution_allowed": False,
    }


import hashlib
import copy

from seguridad_operativa_t22 import canonico

from carga_bigquery_t21 import preparar_carga_directa

OPERACIONES = {
    "load",
    "precheck",
    "merge",
    "reconcile",
    "verify_commit",
}


def huella(documento):
    return hashlib.sha256(canonico(documento)).hexdigest()


def construir_configuraciones(
    parametros, referencia, consultas, configuracion_commit
):
    if set(consultas) != {"precheck", "merge", "reconcile"}:
        raise PermissionError("Consultas incompletas")

    _, carga = preparar_carga_directa(
        parametros, referencia
    )

    configuraciones = {"load": carga}

    for operacion, (sql, config) in consultas.items():
        raw = copy.deepcopy(config.to_api_repr())
        raw["query"]["query"] = sql
        configuraciones[operacion] = raw

    configuraciones["verify_commit"] = copy.deepcopy(
        configuracion_commit
    )

    for operacion in OPERACIONES - {"load"}:
        consulta = configuraciones[operacion]["query"]

        if (
            consulta.get("useLegacySql") is not False
            or consulta.get("useQueryCache") is not False
            or int(consulta.get("maximumBytesBilled", 0)) <= 0
            or not consulta.get("query")
        ):
            raise PermissionError(
                "Configuracion incompatible: " + operacion
            )

    return configuraciones


def validar_configuraciones_firmadas(
    configuraciones, contexto
):
    if set(configuraciones) != OPERACIONES:
        raise PermissionError("Operaciones incompatibles")

    if huella(configuraciones) != contexto[
        "jobs_configuration_sha256"
    ]:
        raise PermissionError("Configuraciones alteradas")

    consultas = {
        operacion: configuraciones[operacion]["query"]["query"]
        for operacion in sorted(OPERACIONES - {"load"})
    }

    if huella(consultas) != contexto["sql_sha256"]:
        raise PermissionError("SQL alterado")

    return True


def construir_guardias_bigquery(
    cliente,
    evento,
    parametros,
    referencia,
    configuraciones,
    autorizacion_raw,
    firma,
    pem,
    contexto,
    exclusion,
):
    parametros = copy.deepcopy(parametros)
    referencia = copy.deepcopy(referencia)
    configuraciones = copy.deepcopy(configuraciones)
    contexto = copy.deepcopy(contexto)
    evento = copy.deepcopy(evento)
    exclusion = copy.deepcopy(exclusion)

    def verificar(p, operacion, raw):
        if p != parametros:
            raise PermissionError("Parametros alterados")

        if operacion not in OPERACIONES:
            raise PermissionError("Operacion no autorizada")

        if raw != configuraciones[operacion]:
            raise PermissionError("Configuracion alterada")

        for campo in (
            "run_id", "attempt_id", "batch_id",
            "execution_scope_sha256",
        ):
            if p[campo] != contexto[campo]:
                raise PermissionError("Contexto alterado")

        if p["mercado_transfer_sha256"] != contexto[
            "transfer_sha256"
        ]:
            raise PermissionError("Transferencia incompatible")

        preparacion = preparar_ejecucion(
            evento, p, autorizacion_raw,
            firma, pem, contexto
        )

        validar_configuraciones_firmadas(
            configuraciones, contexto
        )

        verificar_exclusion_integrada(
            cliente, preparacion, exclusion
        )

        # Mantener bloqueo hasta acreditar identidad real,
        # contrato ratificado y autorizacion operativa.
        raise PermissionError(
            "PENDING_OPERATIONAL_ACTIVATION"
        )

    def autorizar_carga(p, ref, raw):
        if ref != referencia:
            raise PermissionError("Referencia alterada")

        verificar(p, "load", raw)

    def autorizar_consulta(p, operacion, raw):
        verificar(p, operacion, raw)

    return autorizar_carga, autorizar_consulta


def invocar_bigquery_supervisado(
    storage_cliente,
    bigquery_cliente,
    evento,
    parametros,
    referencia,
    consultas,
    configuracion_commit,
    autorizacion_raw,
    firma,
    pem,
    contexto,
    exclusion,
    maximum_bytes_billed,
):
    try:
        preparacion = preparar_ejecucion(
            evento,
            parametros,
            autorizacion_raw,
            firma,
            pem,
            contexto,
        )

        from verificacion_operativa_t22 import (
            preparar_configuracion_commit,
        )

        sql_commit, config_commit = preparar_configuracion_commit(
            parametros, maximum_bytes_billed
        )

        raw_commit = config_commit.to_api_repr()
        raw_commit["query"]["query"] = sql_commit

        if configuracion_commit != raw_commit:
            raise PermissionError(
                "Configuracion de commit incompatible"
            )

        configuraciones = construir_configuraciones(
            parametros,
            referencia,
            consultas,
            configuracion_commit,
        )

        validar_configuraciones_firmadas(
            configuraciones,
            contexto,
        )

        verificar_exclusion_integrada(
            storage_cliente,
            preparacion,
            exclusion,
        )

        if (
            type(maximum_bytes_billed) is not int
            or maximum_bytes_billed <= 0
        ):
            raise PermissionError("Presupuesto incompatible")

        for op in OPERACIONES - {"load"}:
            limite = int(
                configuraciones[op]["query"][
                    "maximumBytesBilled"
                ]
            )

            if limite > maximum_bytes_billed:
                raise PermissionError(
                    "Limite excedido: " + op
                )

        autorizar_carga, autorizar_consulta = (
            construir_guardias_bigquery(
                storage_cliente,
                evento,
                parametros,
                referencia,
                configuraciones,
                autorizacion_raw,
                firma,
                pem,
                contexto,
                exclusion,
            )
        )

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

        if resultado["status"] != "SEQUENCE_VALIDATED_CANDIDATE":
            return {
                **resultado,
                "bigquery_committed": False,
                "visible_as_production": False,
                "ml_execution_allowed": False,
            }

        return {
            "status": "BIGQUERY_SEQUENCE_VALIDATED_CANDIDATE",
            "evidence": resultado["evidence"],
            "bigquery_committed": False,
            "visible_as_production": False,
            "ml_execution_allowed": False,
        }

    except Exception as exc:
        return {
            "status": "BLOCK_AND_RECOVER",
            "error_type": type(exc).__name__,
            "automatic_retries": 0,
            "automatic_release": False,
            "bigquery_committed": False,
            "visible_as_production": False,
            "ml_execution_allowed": False,
        }


from publicacion_definitiva_t22 import (
    preparar_registro_definitivo,
)

from resultado_final_t22 import (
    construir_resultado_candidato,
    rutas_resultado,
)

from registro_gold_t22 import (
    validar_transicion,
    _persistir_registro_supervisado,
)

from publicacion_gold_t22 import (
    _actualizar_etiqueta_supervisada,
    _escribir_evidencia_candidata,
)

from secuencia_publicacion_t22 import (
    _preparar_publicacion_supervisada,
)


def preparar_cierre_integrado(
    parametros,
    resultado_bigquery,
    anterior,
    manifest,
    manifest_ref,
    manifest_signature,
    release_ref,
    release_signature,
    conteos,
    controles,
    versiones,
    etiquetas,
):
    if resultado_bigquery.get("status") != (
        "BIGQUERY_SEQUENCE_VALIDATED_CANDIDATE"
    ):
        raise PermissionError("BigQuery no reconciliado")

    evidencias = resultado_bigquery["evidence"]

    if set(evidencias) != {
        "load", "precheck", "merge",
        "reconcile", "commit",
    }:
        raise PermissionError("Evidencias incompletas")

    if evidencias["commit"].get("status") != (
        "COMMIT_EVIDENCE_VALIDATED"
    ):
        raise PermissionError("Commit no verificado")

    registro = preparar_registro_definitivo(
        anterior,
        parametros,
        manifest,
        manifest_ref,
        manifest_signature,
        release_ref,
        release_signature,
    )

    resultado = construir_resultado_candidato(
        parametros,
        conteos,
        controles,
        versiones,
        etiquetas,
    )

    return {
        "status": "FINAL_CLOSURE_CANDIDATE",
        "run_id": parametros["run_id"],
        "attempt_id": parametros["attempt_id"],
        "batch_id": parametros["batch_id"],
        "registry_candidate": registro,
        "result_candidate": resultado,
        "result_paths": rutas_resultado(parametros),
        "required_pending_controls": [
            "VERIFY_SIGNED_PUBLICATION_AUTHORIZATION",
            "VERIFY_RUNTIME_IDENTITY",
            "VERIFY_SIGNED_MANIFEST_AND_RELEASE",
            "VERIFY_ACTIVE_LOCK_AND_CLAIM",
            "VERIFY_PHYSICAL_PUBLICATION",
            "VERIFY_REGISTRY_CAS",
            "VERIFY_BIGQUERY_LABELS",
            "PERSIST_SIGNED_FINAL_RESULT",
        ],
        "quality_verified": False,
        "bigquery_committed": False,
        "registry_updated": False,
        "visible_as_production": False,
        "ml_execution_allowed": False,
        "automatic_retries": 0,
        "automatic_release": False,
    }


def publicar_cierre_integrado(*args, **kwargs):
    raise PermissionError(
        "PENDING_VERIFIED_PUBLICATION_AUTHORIZATION"
    )
