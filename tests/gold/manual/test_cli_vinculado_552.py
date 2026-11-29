"""Prueba exclusiva de la nueva interfaz ejecutable."""

import json
import subprocess
import sys
import tempfile

from pathlib import Path

from vinculacion_criptografica_f8 import (
    FUENTES,
    PRODUCTOS,
    construir_alcance,
    sha,
)

from trazabilidad_carga_historica import (
    huella_documento,
)

repo = Path.cwd()

laboratorio = (
    Path.home() / "VALIDACION_FASE8_551"
)

raiz = Path(tempfile.mkdtemp(
    prefix="cli_vinculado_552_",
    dir=laboratorio,
))

cli = (
    repo / "src/gold/bigquery/incremental"
    / "operacion_incremental_candidata.py"
)

contexto = {
    "run_id": "run-cli-552",
    "attempt_id": "attempt-cli-552",
    "dataset": "smv/cotizaciones",
    "ingestion_date": "2026-11-28",
    "quality_authorization_ref":
        "SYNTHETIC_TEST_ONLY",
}


def ref(nombre):

    raw = nombre.encode()

    return {
        "uri": "gs://synthetic-local/" + nombre,
        "generation": "1",
        "size_bytes": len(raw),
        "sha256": sha(raw),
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

versiones = {
    p: {
        "previous_gold_version": "v01-gold-test",
        "current_gold_version": "v01-gold-test",
        "new_gold_version": "v02-gold-test",
    }
    for p in PRODUCTOS
}

alcance = construir_alcance(
    repo,
    contexto,
    "batch-cli-552",
    "d526c9ac37480b017c6b16dbedfe57f43eb4a9e4",
    fuentes,
    versiones,
)

informe = {
    "batch_id": alcance["batch_id"],
    "run_id": contexto["run_id"],
    "execution_authorized": False,
    "products": {
        p: {
            "records_count": 0,
            "versions": versiones[p],
        }
        for p in PRODUCTOS
    },
}

documento = {
    "report": informe,
    "report_sha256": huella_documento(informe),
}


def guardar(nombre, contenido):

    ruta = raiz / nombre

    ruta.write_text(json.dumps(
        contenido,
        sort_keys=True,
    ))

    return ruta


ruta_contexto = guardar(
    "contexto.json", contexto
)

ruta_alcance = guardar(
    "alcance.json", alcance
)

ruta_informe = guardar(
    "informe.json", documento
)

destino = raiz / "plan.json"


def ejecutar(context_path, output):

    return subprocess.run(
        [
            sys.executable,
            str(cli),
            "--mode",
            "plan-local-vinculado",
            "--repo",
            str(repo),
            "--context",
            str(context_path),
            "--scope",
            str(ruta_alcance),
            "--batch-report",
            str(ruta_informe),
            "--output",
            str(output),
        ],
        capture_output=True,
        text=True,
    )


resultado = ejecutar(
    ruta_contexto,
    destino,
)

assert resultado.returncode == 0, resultado.stderr

salida = json.loads(resultado.stdout)

assert salida["status"] == "LOCAL_NO_CHANGES"

assert salida["attempt_id"] == contexto["attempt_id"]

assert salida["execution_authorized"] is False

assert salida["publication_authorized"] is False

assert salida["cloud_execution_authorized"] is False

print("CLI_PLAN_LOCAL_EJECUTABLE_PASS")

persistido = json.loads(destino.read_bytes())

assert persistido["plan"]["sql"] is None

assert persistido["plan"]["parameters"] == {}

print("SIN_CAMBIOS_NO_GENERA_MERGE_PASS")

evidencia = salida["evidence_refs"][-1]

assert evidencia["sha256"] == sha(
    destino.read_bytes()
)

assert evidencia["size_bytes"] == (
    destino.stat().st_size
)

print("EVIDENCIA_PERSISTENTE_VERIFICABLE_PASS")

huella_original = sha(destino.read_bytes())

repetido = ejecutar(
    ruta_contexto,
    destino,
)

assert repetido.returncode != 0

assert sha(destino.read_bytes()) == huella_original

print("SOBRESCRITURA_EVIDENCIA_BLOQUEADA_PASS")

otro = guardar(
    "contexto_distinto.json",
    {
        **contexto,
        "attempt_id": "attempt-distinto",
    },
)

destino_invalido = raiz / "plan_invalido.json"

rechazado = ejecutar(
    otro,
    destino_invalido,
)

assert rechazado.returncode != 0

assert not destino_invalido.exists()

assert "Alcance de otro contexto" in rechazado.stderr

print("CONTEXTO_DISTINTO_BLOQUEADO_PASS")

print("DIRECTORIO_EVIDENCIA:", raiz)
print("CONTROLES_CLI: 5/5")
print("SPARK_EJECUTADO: False")
print("BIGQUERY_EJECUTADO: False")
print("GCP_EJECUTADO: False")
print("CLI_VINCULADO_552_OK")
