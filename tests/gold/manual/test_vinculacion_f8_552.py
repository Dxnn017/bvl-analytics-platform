from copy import deepcopy
from pathlib import Path

import vinculacion_criptografica_f8 as v

from trazabilidad_carga_historica import (
    huella_documento,
)

repo = Path.cwd()

contexto = {
    "run_id": "run-552",
    "attempt_id": "attempt-552",
    "dataset": "smv/cotizaciones",
    "ingestion_date": "2026-11-28",
    "quality_authorization_ref":
        "SYNTHETIC_TEST_ONLY",
}

commit = "d526c9ac37480b017c6b16dbedfe57f43eb4a9e4"

def referencia(nombre):

    contenido = nombre.encode()

    return {
        "uri": "gs://synthetic-local/" + nombre,
        "generation": "1",
        "size_bytes": len(contenido),
        "sha256": v.sha(contenido),
    }


def snapshot(nombre):

    return {
        "version_id": "v01-silver-test",
        "manifest": referencia(nombre + "/manifest"),
        "manifest_signature": referencia(nombre + "/sig"),
        "quality_authorization":
            referencia(nombre + "/auth"),
        "quality_signature":
            referencia(nombre + "/auth-sig"),
        "files": [
            referencia(nombre + "/part.parquet"),
        ],
    }


fuentes = {
    nombre: {
        "before": snapshot(nombre),
        "current": snapshot(nombre),
    }
    for nombre in v.FUENTES
}

versiones = {
    producto: {
        "previous_gold_version": "v01-gold-test",
        "current_gold_version": "v01-gold-test",
        "new_gold_version": "v02-gold-test",
    }
    for producto in v.PRODUCTOS
}

def alcance(f=fuentes, ver=versiones):

    return v.construir_alcance(
        repo,
        contexto,
        "batch-552",
        commit,
        f,
        ver,
    )


controles = []

def aprobar(nombre):
    controles.append(nombre)
    print(nombre, "PASS")


def rechazar(nombre, fn):

    try:
        fn()
    except (ValueError, PermissionError):
        aprobar(nombre)
    else:
        raise AssertionError(nombre)


a = alcance()

assert len(a["silver_sources"]) == 6
assert len(a["dependencies_sha256"]) == 3

aprobar("SEIS_FUENTES_TRES_DEPENDENCIAS")

assert huella_documento(a) == huella_documento(
    alcance()
)

aprobar("HUELLA_ALCANCE_DETERMINISTA")

incompletas = deepcopy(fuentes)

incompletas.pop("embig")

rechazar(
    "FUENTE_AUSENTE_BLOQUEADA",
    lambda: alcance(incompletas),
)

alteradas = deepcopy(fuentes)

alteradas["cotizaciones"]["current"]["files"][0][
    "generation"
] = "2"

rechazar(
    "MISMA_VERSION_CONTENIDO_DISTINTO",
    lambda: alcance(alteradas),
)

alteradas["cotizaciones"]["current"][
    "version_id"
] = "v02-silver-test"

b = alcance(alteradas)

assert huella_documento(a) != huella_documento(b)

assert (
    a["dependencies_sha256"]["mercado_valor_diario"]
    != b["dependencies_sha256"]["mercado_valor_diario"]
)

assert (
    a["dependencies_sha256"]["empresa_trimestre"]
    == b["dependencies_sha256"]["empresa_trimestre"]
)

aprobar("CAMBIO_DEPENDENCIA_SELECTIVA")

ref = referencia("manifest")

v.validar_bytes_referencia(ref, b"manifest")

aprobar("BYTES_REFERENCIA_VALIDOS")

rechazar(
    "BYTES_ALTERADOS_BLOQUEADOS",
    lambda: v.validar_bytes_referencia(
        ref, b"manifesX"
    ),
)

rechazar(
    "CLAVE_QUALITY_NO_ACREDITADA",
    lambda: v.verificar_firma_alcance(
        b"{}", b"", b"clave-falsa", a
    ),
)

producto = "mercado_valor_diario"

evidencia = {
    "product": producto,
    "batch_id": "batch-552",
    "run_id": "run-552",
    "previous_gold_version": "v01-gold-test",
    "new_gold_version": "v02-gold-test",
    "source_manifest_sha256":
        a["dependencies_sha256"][producto],
}

params = v.parametros_ledger(a, evidencia)

assert params["attempt_id"] == "attempt-552"

assert params["execution_scope_sha256"] == (
    huella_documento(a)
)

aprobar("PARAMETROS_LEDGER_VINCULADOS")

rechazar(
    "LEDGER_DEPENDENCIA_INCOMPATIBLE",
    lambda: v.parametros_ledger(
        a,
        {
            **evidencia,
            "source_manifest_sha256": "f" * 64,
        },
    ),
)

informe = {
    "batch_id": "batch-552",
    "run_id": "run-552",
    "execution_authorized": False,
    "products": {
        p: {
            "records_count": 0,
            "versions": versiones[p],
        }
        for p in v.PRODUCTOS
    },
}

documento = {
    "report": informe,
    "report_sha256": huella_documento(informe),
}

salida = v.construir_salida(a, documento)

assert salida["status"] == "LOCAL_NO_CHANGES"

assert salida["recovery"]["state"] == "NOT_SUBMITTED"

assert all(
    x["candidate_version"] == x["previous_version"]
    and x["resulting_official_version"] is None
    for x in salida["resulting_versions"].values()
)

aprobar("SIN_CAMBIOS_NO_AVANZA_VERSION")

rechazar(
    "INFORME_ALTERADO_BLOQUEADO",
    lambda: v.construir_salida(
        a,
        {
            **documento,
            "report_sha256": "f" * 64,
        },
    ),
)

rechazar(
    "PRODUCTIVO_BLOQUEADO",
    v.ejecutar_productivo,
)

assert len(controles) == 13

print("CONTROLES_VINCULACION: 13/13")
print("FIRMA_QUALITY_REAL_VERIFICADA: False")
print("FUENTES_OFICIALES_RECUPERADAS: False")
print("DOCUMENTOS_FIRMADOS: False")
print("GCP_EJECUTADO: False")
print("BIGQUERY_EJECUTADO: False")
print("VINCULACION_F8_552_OK")
