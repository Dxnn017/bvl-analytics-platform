"""Pruebas exclusivas del nuevo adaptador candidato."""

from pathlib import Path

import operacion_incremental_candidata as op


repo = Path.cwd()

contrato = op.cargar_contrato(repo)

contexto = {
    "run_id": "test-551-workflows",
    "attempt_id": "attempt-001",
    "dataset": "smv/cotizaciones",
    "ingestion_date": "2026-11-28",
    "quality_authorization_ref": "SYNTHETIC_TEST_ONLY",
}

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


resultado = op.prevalidar(
    repo,
    contexto,
    "STAGING_VALIDADO_NO_PUBLICADO",
)

for campo, valor in contexto.items():

    assert resultado[campo] == valor

aprobar("CONTEXTO_CENTRAL_CONSERVADO")

assert resultado["stage"] == "GOLD_DATAPROC"

assert resultado["status"] == "ESPERAR_QUALITY"

assert resultado["quality_authorization_verified"] is False

assert resultado["historical_initialization_verified"] is False

aprobar("REFERENCIA_NO_EQUIVALE_A_AUTORIZACION")

for campo in (
    "execution_authorized",
    "publication_authorized",
    "cloud_execution_authorized",
):

    assert resultado[campo] is False

aprobar("GUARDAS_SALIDA_CONSERVADAS")

rechazar(
    "DATASET_NO_AUTORIZADO",
    lambda: op.validar_contexto(
        {**contexto, "dataset": "smv/montos_sab"},
        contrato,
    ),
)

rechazar(
    "RUN_ID_INVALIDO",
    lambda: op.validar_contexto(
        {**contexto, "run_id": "../invalid"},
        contrato,
    ),
)

rechazar(
    "FECHA_INVALIDA",
    lambda: op.validar_contexto(
        {**contexto, "ingestion_date": "2026-02-30"},
        contrato,
    ),
)

rechazar(
    "AUTORIZACION_INYECTADA",
    lambda: op.validar_contexto(
        {**contexto, "execution_authorized": True},
        contrato,
    ),
)

rechazar(
    "RUTA_CLOUD_BLOQUEADA",
    lambda: op.ruta_local(
        "gs://bvl26-gold-7f3a9c/versions/",
        Path.home(),
    ),
)

rechazar(
    "MODO_PRODUCTIVO_BLOQUEADO",
    op.ejecutar_productivo,
)

assert len(controles) == 9

print("CONTROLES_ADAPTADOR_NUEVOS: 9/9")
print("PRUEBAS_CENTRALES_REPETIDAS: False")
print("SPARK_EJECUTADO: False")
print("GCP_EJECUTADO: False")
print("BIGQUERY_EJECUTADO: False")
print("OPERACION_INCREMENTAL_551_OK")
