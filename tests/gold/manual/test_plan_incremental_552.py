from pathlib import Path
from copy import deepcopy

import json

from vinculacion_criptografica_f8 import (
    FUENTES,
    PRODUCTOS,
    construir_alcance,
    sha,
)

from plan_incremental_vinculado import (
    construir_plan,
    ejecutar_productivo,
)

from trazabilidad_carga_historica import (
    huella_documento,
)

repo = Path.cwd()

raiz = Path.home() / "VALIDACION_FASE8_551"

original = json.loads(
    (
        raiz
        / "multiproducto_iiecqt2w"
        / "lote_001"
        / "resultado_incremental.json"
    ).read_text()
)

assert huella_documento(original["report"]) == (
    original["report_sha256"]
)


def ref(nombre):

    datos = nombre.encode()

    return {
        "uri": "gs://synthetic-local/" + nombre,
        "generation": "1",
        "size_bytes": len(datos),
        "sha256": sha(datos),
    }


def snapshot(nombre):

    return {
        "version_id": "v01-silver-test",
        "manifest": ref(nombre + "/manifest"),
        "manifest_signature": ref(nombre + "/sig"),
        "quality_authorization": ref(nombre + "/auth"),
        "quality_signature": ref(nombre + "/authsig"),
        "files": [ref(nombre + "/data.parquet")],
    }


fuentes = {
    n: {
        "before": snapshot(n),
        "current": snapshot(n),
    }
    for n in FUENTES
}

informe = deepcopy(original["report"])

contexto = {
    "run_id": informe["run_id"],
    "attempt_id": "attempt-552-plan",
    "dataset": "smv/cotizaciones",
    "ingestion_date": "2026-11-28",
    "quality_authorization_ref": "SYNTHETIC_TEST_ONLY",
}

campos = (
    "previous_gold_version",
    "new_gold_version",
    "current_gold_version",
)

versiones = {
    p: {
        c: informe["products"][p]["versions"][c]
        for c in campos
    }
    for p in PRODUCTOS
}

alcance = construir_alcance(
    repo,
    contexto,
    informe["batch_id"],
    "d526c9ac37480b017c6b16dbedfe57f43eb4a9e4",
    fuentes,
    versiones,
)

# Fixture sintetico exclusivo para comprobar el plan.
# No modificar los Parquet ni informes originales.
# No representa una transferencia fisica acreditada.

for p, registro in informe["products"].items():

    dependencia = alcance["dependencies_sha256"][p]

    registro["versions"][
        "source_manifest_sha256"
    ] = dependencia

    ev = registro["batch_evidence"]

    if ev is not None:

        ev["source_manifest_sha256"] = dependencia

        registro["batch_evidence_sha256"] = (
            huella_documento(ev)
        )

documento = {
    "report": informe,
    "report_sha256": huella_documento(informe),
}

plan = construir_plan(
    repo, alcance, documento
)

assert plan["status"] == (
    "LOCAL_SQL_PLAN_NOT_AUTHORIZED"
)

assert plan["parameters"]["attempt_id"] == (
    contexto["attempt_id"]
)

assert plan["transaction_policy"] == "ALL_OR_NOTHING"

assert plan["sql"]["file"] == (
    "merge_sab_empresa_mercado_bloqueado.sql"
)

assert plan["execution_authorized"] is False

assert plan["physical_transfer_verified"] is False

print("PLAN_TRES_PRODUCTOS_PASS")

assert len(
    plan["workflow_output"]["resulting_versions"]
) == 3

print("VERSIONES_SALIDA_PASS")

alterado = deepcopy(documento)

alterado["report"]["run_id"] = "otro-run"

try:

    construir_plan(repo, alcance, alterado)

except ValueError:

    print("INFORME_ALTERADO_BLOQUEADO_PASS")

else:

    raise AssertionError("Informe alterado aceptado")

otro = deepcopy(alcance)

otro["execution_authorized"] = True

try:

    construir_plan(repo, otro, documento)

except ValueError:

    print("ALCANCE_ALTERADO_BLOQUEADO_PASS")

else:

    raise AssertionError("Alcance alterado aceptado")

try:

    ejecutar_productivo()

except PermissionError:

    print("EJECUCION_PRODUCTIVA_BLOQUEADA_PASS")

else:

    raise AssertionError("Guarda ausente")

print("CONTROLES_PLAN_LOCAL: 5/5")
print("TRANSFERENCIA_FISICA_VERIFICADA: False")
print("QUALITY_VERIFICADO: False")
print("BIGQUERY_EJECUTADO: False")
print("PLAN_INCREMENTAL_552_OK")
