import json
import sqlite3

from pathlib import Path

import pyarrow.parquet as pq

from preparador_incremental import (
    cargar_contratos_incrementales,
    normalizar_fila,
    preparar_batch_incremental,
)

from motor_transaccional_local import (
    inicializar_control_local,
    inicializar_snapshot_sintetico,
    procesar_incremental_local,
)

from trazabilidad_carga_historica import huella_documento


repo = Path.cwd()

evidencias = Path.home() / "VALIDACION_FASE8_551"

lote = evidencias / "multiproducto_iiecqt2w/lote_001"

producto = "mercado_valor_diario"

contrato = cargar_contratos_incrementales(repo)[producto]

documento = json.loads(
    (lote / "resultado_incremental.json").read_text()
)

assert huella_documento(documento["report"]) == (
    documento["report_sha256"]
)

registro = documento["report"]["products"][producto]

evidencia = registro["batch_evidence"]

columnas = [
    campo["name"]
    for campo in contrato["gold"]["columns"]
]

filas = pq.read_table(
    lote / f"{producto}.parquet"
).to_pylist()

payload = []

for fila in filas:

    _, normalizada = normalizar_fila(
        producto,
        {
            **{c: fila[c] for c in columnas},
            "operation": "UPSERT",
        },
        contrato,
    )

    payload.append(normalizada)

paquete = preparar_batch_incremental(
    producto,
    payload,
    contrato,
    batch_id=evidencia["batch_id"],
    run_id=evidencia["run_id"],
    source_version=evidencia["source_version"],
    previous_gold_version=evidencia["previous_gold_version"],
    new_gold_version=evidencia["new_gold_version"],
    current_gold_version=evidencia["previous_gold_version"],
    source_manifest_sha256=evidencia["source_manifest_sha256"],
    expected_rows=evidencia["records_count"],
    payload_sha256_declarado=evidencia["payload_sha256"],
)

assert paquete["evidence"] == evidencia

assert paquete["evidence_sha256"] == (
    registro["batch_evidence_sha256"]
)

# Reutilizar datos acreditados, sin modificar la evidencia original.
origen = (
    evidencias
    / "merge_integral_c6hx7zhi"
    / "merge_local.sqlite"
)

with sqlite3.connect(
    origen.as_uri() + "?mode=ro",
    uri=True,
) as anterior:

    filas_base = [
        json.loads(r[0])
        for r in anterior.execute(
            "SELECT payload FROM bq_datos WHERE product = ?",
            (producto,),
        )
    ]

db = sqlite3.connect(":memory:")

inicializar_control_local(db)

inicializar_snapshot_sintetico(
    db,
    producto,
    evidencia["previous_gold_version"],
    filas_base,
    contrato,
)

scope = huella_documento({
    "mode": "SYNTHETIC_LOCAL_TEST",
    "run_id": evidencia["run_id"],
    "batch_id": evidencia["batch_id"],
    "attempt_id": "attempt-552-001",
    "authorization_verified": False,
})

parametros = {
    "attempt_id": "attempt-552-001",
    "execution_scope_sha256": scope,
}


def procesar(**kwargs):

    return procesar_incremental_local(
        db,
        producto,
        paquete,
        contrato,
        **kwargs,
    )


def contar():

    return db.execute(
        "SELECT COUNT(*) FROM bq_attempt_bindings"
    ).fetchone()[0]


controles = []


def aprobar(nombre):

    controles.append(nombre)

    print(nombre, "PASS")


# Fallo nuevo: verificar rollback de la vinculacion.
try:

    procesar(
        **parametros,
        fallo_simulado="AFTER_AUDIT",
    )

except RuntimeError as exc:

    assert str(exc) == "FALLO_SIMULADO_AFTER_AUDIT"

else:

    raise AssertionError("No se activo el fallo")

assert contar() == 0

assert db.execute(
    "SELECT COUNT(*) FROM bq_batches"
).fetchone()[0] == 0

aprobar("ROLLBACK_VINCULACION_ATTEMPT")

resultado = procesar(**parametros)

assert resultado["report"]["result"] == "COMPLETED"

assert contar() == 1

assert db.execute(
    """
    SELECT attempt_id, execution_scope_sha256, evidence_sha256
    FROM bq_attempt_bindings
    """
).fetchone() == (
    parametros["attempt_id"],
    scope,
    paquete["evidence_sha256"],
)

aprobar("ATTEMPT_VINCULADO_ATOMICAMENTE")

replay = procesar(**parametros)

assert replay["result"] == "REPLAY_NOOP"

assert contar() == 1

aprobar("REPLAY_MISMO_ATTEMPT")


def rechazar(nombre, **kwargs):

    try:

        procesar(**kwargs)

    except ValueError:

        assert contar() == 1

        aprobar(nombre)

    else:

        raise AssertionError(nombre)


rechazar(
    "ATTEMPT_DISTINTO_BLOQUEADO",
    **{
        **parametros,
        "attempt_id": "attempt-552-002",
    },
)

rechazar(
    "ALCANCE_DISTINTO_BLOQUEADO",
    **{
        **parametros,
        "execution_scope_sha256": "f" * 64,
    },
)

rechazar(
    "REPLAY_SIN_VINCULACION_BLOQUEADO",
)

rechazar(
    "IDENTIDAD_INCOMPLETA_BLOQUEADA",
    attempt_id="attempt-552-001",
)

assert len(controles) == 7

db.close()

print("CONTROLES_ATTEMPT_LEDGER: 7/7")
print("QUALITY_FIRMA_VERIFICADA: False")
print("BIGQUERY_EJECUTADO: False")
print("GCP_EJECUTADO: False")
print("ATTEMPT_LEDGER_552_OK")
