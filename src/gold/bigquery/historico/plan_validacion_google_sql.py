"""Plan candidato para validacion GoogleSQL supervisada.

No obtiene credenciales.
No presenta consultas ni cargas.
No habilita confirmacion FINAL.
"""

import hashlib
import re

from pathlib import Path

from control_ejecucion_historica import (
    PROJECT,
    REGION,
    ACCOUNT,
    PRODUCTS,
    QUERY_LIMIT,
    ATTEMPT_LIMIT,
    digest,
    require,
    expected_scope,
    job_id,
)

from sesion_cloud_historica import (
    BATCH,
    cargar_materializacion,
    escribir_exclusivo,
)

from orquestador_historico_local import (
    cargar_contratos_exactos,
    planificar_staging,
)

from puente_transferencia_reserva import (
    plan_fuentes,
)

from consultas_cloud_historicas import (
    preparar_consultas,
)

from generar_confirmacion_historica_v2 import (
    generar_confirmacion,
)


SCHEMA = (
    "BVL-BQ-HISTORICAL-SQL-VALIDATION-CANDIDATE-v1"
)


def sha(datos):

    return hashlib.sha256(datos).hexdigest()


def parametros_sql(sql):

    return sorted(set(
        re.findall(
            r"(?<!@)@([A-Za-z_][A-Za-z0-9_]*)",
            sql,
        )
    ))


def verificar_final_bloqueado(sql):

    require(
        sql.lstrip().startswith("ASSERT FALSE"),
        "Guarda FINAL ausente",
    )

    require(
        sql.count("BEGIN TRANSACTION;") == 1,
        "Transaccion FINAL incompatible",
    )

    require(
        sql.count("COMMIT TRANSACTION;") == 1,
        "Confirmacion FINAL incompatible",
    )

    require(
        re.search(
            r"(?im)^\s*(DELETE\s+FROM|TRUNCATE\s+TABLE)",
            sql,
        ) is None,
        "Operacion destructiva no autorizada",
    )


def inventariar_sql(documento, ruta=()):

    """Extrae SQL de los planes reales sin ejecutarlos."""

    salida = []

    if isinstance(documento, dict):

        for clave, valor in sorted(
            documento.items()
        ):

            salida.extend(
                inventariar_sql(
                    valor,
                    (*ruta, str(clave)),
                )
            )

    elif isinstance(documento, (list, tuple)):

        for indice, valor in enumerate(documento):

            salida.extend(
                inventariar_sql(
                    valor,
                    (*ruta, str(indice)),
                )
            )

    elif isinstance(documento, str):

        if re.search(
            r"(?i)\b(SELECT|WITH|ASSERT)\b",
            documento,
        ):

            salida.append({
                "path": list(ruta),
                "sql": documento,
                "sql_sha256": sha(
                    documento.encode()
                ),
                "parameters":
                    parametros_sql(documento),
            })

    return salida


def construir_plan(
    repo,
    directorio,
    commit,
    run_id,
    attempt_id,
):

    _, snapshot, propuestos = (
        cargar_materializacion(
            directorio
        )
    )

    contratos = cargar_contratos_exactos(
        repo
    )

    scope = expected_scope(
        snapshot,
        commit,
        BATCH,
        run_id,
        attempt_id,
    )

    contexto = {
        "scope": scope,
        "scope_sha256": digest(scope),
        "source_files": plan_fuentes(snapshot),
        "execution_authorized": False,
    }

    # Generaciones sinteticas para reconstruir
    # el plan local, nunca como referencias reales.
    inventario = [
        {
            "uri": fila["uri"],
            "sha256": fila["sha256"],
            "size_bytes": fila["size_bytes"],
            "generation": str(i + 1),
        }
        for i, fila in enumerate(propuestos)
    ]

    staging = planificar_staging(
        contexto,
        contratos,
        inventario,
    )

    consultas = preparar_consultas(
        repo,
        contexto,
        staging,
    )

    require(
        set(consultas) == set(PRODUCTS),
        "Consultas multiproducto incompletas",
    )

    sql_consultas = {}

    for producto in PRODUCTS:

        planes = consultas[producto]

        require(
            len(planes) == 4,
            "Cuatro planes por producto requeridos",
        )

        encontrados = inventariar_sql(
            planes,
            (producto,),
        )

        require(
            bool(encontrados),
            "SQL de consultas no localizado",
        )

        for registro in encontrados:

            registro.update({
                "maximum_bytes_billed":
                    QUERY_LIMIT,
                "use_query_cache": False,
                "use_legacy_sql": False,
                "dry_run_requested": True,
                "execution_authorized": False,
            })

        sql_consultas[producto] = encontrados

    final = generar_confirmacion(
        contratos,
        BATCH,
    )

    verificar_final_bloqueado(final)

    parametros_final = parametros_sql(
        final
    )

    require(
        set(parametros_final) == {
            "batch_id",
            "run_id",
            "attempt_id",
            "gold_version",
            "snapshot_sha256",
            "transfer_sha256",
            "reconciliation_sha256",
            "authorization_sha256",
            "execution_scope_sha256",
        },
        "Parametros FINAL incompatibles",
    )

    return {
        "schema_version": SCHEMA,
        "status":
            "LOCAL_SQL_VALIDATION_PLAN_NOT_AUTHORIZED",
        "project": PROJECT,
        "region": REGION,
        "service_account": ACCOUNT,
        "scope": scope,
        "scope_sha256": digest(scope),
        "products": list(PRODUCTS),
        "historical_rows": 110199,
        "historical_source_files": 192,
        "transfer_files": len(propuestos),
        "generations_are_synthetic": True,
        "validation_queries": sql_consultas,
        "validation_query_plans": 12,
        "final": {
            "sql": final,
            "sql_sha256": sha(final.encode()),
            "parameters": parametros_final,
            "job_id": job_id(
                scope,
                "confirm_historical",
            ),
            "assert_false_retained": True,
            "execution_authorized": False,
        },
        "limits": {
            "maximum_query_bytes": QUERY_LIMIT,
            "maximum_attempt_bytes": ATTEMPT_LIMIT,
            "automatic_retries": 0,
        },
        "quality_approval_required": True,
        "independent_job_inventory_required": True,
        "real_dry_run_completed": False,
        "google_sql_engine_validated": False,
        "execution_authorized": False,
        "publication_authorized": False,
        "release_authorized": False,
    }


def persistir_plan(destino, plan):

    require(
        plan["execution_authorized"] is False
        and plan["publication_authorized"] is False,
        "Plan operativo no autorizado",
    )

    require(
        plan["final"]["assert_false_retained"]
        is True,
        "Guarda FINAL incompatible",
    )

    verificar_final_bloqueado(
        plan["final"]["sql"]
    )

    ruta = Path(destino)

    documento = {
        "report": plan,
        "report_sha256": digest(plan),
    }

    escribir_exclusivo(
        ruta,
        documento,
    )

    return {
        "path": str(ruta),
        "sha256": sha(ruta.read_bytes()),
        "size_bytes": ruta.stat().st_size,
        "execution_authorized": False,
    }


def ejecutar_cloud(*args, **kwargs):

    raise PermissionError(
        "GOOGLE_SQL_SUPERVISED_VALIDATION_NOT_AUTHORIZED"
    )
