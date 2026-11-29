"""Plan incremental vinculado, exclusivamente candidato local."""

import hashlib
import json

from pathlib import Path

from vinculacion_criptografica_f8 import (
    construir_salida,
    parametros_ledger,
    construir_alcance,
)

from generar_merge_multiproducto_f8 import PREFIJOS

from trazabilidad_carga_historica import (
    huella_documento,
    validar_sha,
)

from preparador_incremental import (
    cargar_contratos_incrementales,
)

from transferencia_incremental_local import validar_paquete

from motor_transaccional_local import (
    procesar_incremental_local,
)


def exigir(condicion, mensaje):
    if not condicion:
        raise ValueError(mensaje)


def verificar_alcance(repo, alcance):

    reconstruido = construir_alcance(
        repo,
        alcance["context"],
        alcance["batch_id"],
        alcance["executor_commit"],
        alcance["silver_sources"],
        alcance["gold_versions"],
    )

    exigir(
        huella_documento(reconstruido)
        == huella_documento(alcance),
        "Alcance incompatible o alterado",
    )


def construir_plan(repo, alcance, documento):

    verificar_alcance(repo, alcance)

    salida = construir_salida(
        alcance, documento
    )

    contratos = cargar_contratos_incrementales(repo)

    productos = salida["affected_products"]

    if not productos:

        return {
            "status": "LOCAL_NO_CHANGES",
            "workflow_output": salida,
            "sql": None,
            "parameters": {},
            "execution_authorized": False,
        }

    raiz = (
        Path(repo)
        / "docs/bigquery/integracion_workflows_f8"
        / "sql_multiproducto"
    )

    inventario = json.loads(
        (raiz / "inventario_multiproducto.json")
        .read_text()
    )

    escenarios = [
        x for x in inventario["scenarios"]
        if sorted(x["products"]) == productos
    ]

    exigir(
        len(escenarios) == 1,
        "Escenario SQL ambiguo o ausente",
    )

    escenario = escenarios[0]

    nombre = escenario["file"]

    exigir(
        Path(nombre).name == nombre,
        "Ruta SQL incompatible",
    )

    sql = (raiz / nombre).read_bytes()

    sha_sql = hashlib.sha256(sql).hexdigest()

    archivos = [
        x for x in inventario["files"]
        if x["file"] == nombre
    ]

    exigir(
        len(archivos) == 1
        and archivos[0]["sha256"] == sha_sql,
        "SQL candidato alterado",
    )

    exigir(
        sql.count(b"ASSERT FALSE") == 1,
        "Guarda SQL ausente",
    )

    parametros = {
        "batch_id": alcance["batch_id"],
        "run_id": alcance["context"]["run_id"],
        "attempt_id": alcance["context"]["attempt_id"],
        "execution_scope_sha256":
            huella_documento(alcance),
    }

    for producto in productos:

        registro = documento["report"]["products"][producto]

        ev = registro["batch_evidence"]

        parametros_ledger(alcance, ev)

        exigir(
            ev["product"] == producto,
            "Identidad de producto incompatible",
        )

        exigir(
            ev["gold_contract_sha256"]
            == contratos[producto]["sha256"],
            "Contrato Gold incompatible",
        )

        exigir(
            ev["records_count"]
            == registro["records_count"],
            "Conteo incompatible",
        )

        transfer = registro["transfer"]

        exigir(
            huella_documento(transfer["transfer"])
            == transfer["transfer_sha256"],
            "Evidencia de transferencia alterada",
        )

        campos = {
            "source_version": ev["source_version"],
            "previous_version":
                ev["previous_gold_version"],
            "new_version":
                ev["new_gold_version"],
            "source_manifest_sha256":
                ev["source_manifest_sha256"],
            "gold_contract_sha256":
                ev["gold_contract_sha256"],
            "payload_sha256":
                ev["payload_sha256"],
            "staging_content_sha256":
                ev["staging_content_sha256"],
            "evidence_sha256":
                registro["batch_evidence_sha256"],
            "transfer_sha256":
                transfer["transfer_sha256"],
            "expected_rows":
                ev["records_count"],
        }

        for campo, valor in campos.items():

            if campo.endswith("_sha256"):
                validar_sha(valor)

            parametros[
                PREFIJOS[producto] + "_" + campo
            ] = valor

    exigir(
        set(parametros) == set(escenario["parameters"]),
        "Parametros SQL incompatibles",
    )

    return {
        "status": "LOCAL_SQL_PLAN_NOT_AUTHORIZED",
        "workflow_output": salida,
        "sql": {
            "file": nombre,
            "sha256": sha_sql,
        },
        "parameters": parametros,
        "transaction_policy": "ALL_OR_NOTHING",
        "automatic_retries": 0,
        "quality_authorization_verified": False,
        "physical_transfer_verified": False,
        "historical_initialization_verified": False,
        "execution_authorized": False,
        "publication_authorized": False,
    }


def aplicar_producto_local(
    repo,
    db,
    producto,
    paquete,
    alcance,
    documento,
):

    verificar_alcance(repo, alcance)

    contrato = cargar_contratos_incrementales(
        repo
    )[producto]

    evidencia = validar_paquete(
        producto, paquete, contrato
    )

    salida = construir_salida(
        alcance, documento
    )

    exigir(
        producto in salida["affected_products"],
        "Producto sin cambios acreditados",
    )

    registro = documento["report"]["products"][producto]

    exigir(
        paquete["evidence_sha256"]
        == registro["batch_evidence_sha256"],
        "Paquete fuera del lote vinculado",
    )

    vinculacion = parametros_ledger(
        alcance, evidencia
    )

    return procesar_incremental_local(
        db,
        producto,
        paquete,
        contrato,
        **vinculacion,
    )


def ejecutar_productivo(*args, **kwargs):

    raise PermissionError(
        "PLAN_INCREMENTAL_NO_AUTORIZADO"
    )
