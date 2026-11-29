"""Integracion del lote Parquet con el motor MERGE local.

No ejecuta Spark, BigQuery ni operaciones GCS.
Las transacciones SQLite son independientes por producto.
"""

import hashlib
import json
import sqlite3

from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from tempfile import mkdtemp

import pyarrow as pa
import pyarrow.parquet as pq

from preparador_incremental import (
    cargar_contratos_incrementales,
    preparar_batch_incremental,
    normalizar_fila,
)

from transferencia_incremental_local import (
    validar_paquete,
)

from trazabilidad_carga_historica import (
    huella_documento,
)

from motor_transaccional_local import (
    inicializar_control_local,
    inicializar_snapshot_sintetico,
    procesar_incremental_local,
    exigir_autorizacion_operativa,
    contenido_gold,
    clave_canonica,
)

from sesion_cloud_historica import (
    cargar_materializacion,
)


repo = Path.cwd()

base = Path.home() / "VALIDACION_FASE8_551"

lote = (
    base
    / "multiproducto_iiecqt2w"
    / "lote_001"
)

historico = (
    Path.home()
    / "VALIDACION_FASE7_550"
    / "bq_hist_20261128_067ad9ef_mRAMsN"
)

destino = Path(
    mkdtemp(
        prefix="merge_integral_",
        dir=base,
    )
)

contratos = cargar_contratos_incrementales(
    repo
)

raiz, snapshot, propuestos = (
    cargar_materializacion(historico)
)

documento = json.loads(
    (
        lote / "resultado_incremental.json"
    ).read_bytes()
)

informe = documento["report"]

assert documento["report_sha256"] == (
    "5545a178a235f773bd57bf4c16a00b751"
    "031bbfd1cfe5a4d6b9bb00d96a6983a"
)

assert huella_documento(informe) == (
    documento["report_sha256"]
)

assert informe["records_count"] == 6

assert informe["execution_authorized"] is False

assert set(informe["products"]) == set(
    contratos
)


def sha(datos):

    return hashlib.sha256(datos).hexdigest()


def adaptar_valor(valor):

    if isinstance(valor, (date, datetime)):

        return valor.isoformat()

    if isinstance(valor, Decimal):

        return format(valor, "f")

    return valor


def normalizar_gold(producto, fila):

    contrato = contratos[producto]

    datos = {
        campo["name"]: adaptar_valor(
            fila[campo["name"]]
        )
        for campo in contrato["gold"]["columns"]
    }

    _, normalizada = normalizar_fila(
        producto,
        {
            **datos,
            "operation": "UPSERT",
        },
        contrato,
    )

    return contenido_gold(
        normalizada,
        contrato,
    )


def obtener_muestra(producto):

    archivos = sorted(
        p
        for p in (
            raiz / "transferencia"
        ).rglob("*.parquet")
        if producto in p.parts
    )

    columnas = [
        c["name"]
        for c in contratos[producto][
            "gold"
        ]["columns"]
    ]

    filas = []

    for archivo in archivos:

        for batch in pq.ParquetFile(
            archivo
        ).iter_batches(
            batch_size=4,
            columns=columnas,
        ):

            filas.extend(batch.to_pylist())

            if len(filas) >= 4:

                break

        if len(filas) >= 4:

            break

    assert len(filas) >= 4

    filas = [
        normalizar_gold(producto, fila)
        for fila in filas[:4]
    ]

    claves = contratos[producto][
        "gold"
    ]["business_keys"]

    return sorted(
        filas,
        key=lambda f: tuple(
            f[c] for c in claves
        ),
    )


def reconstruir_paquete(producto):

    resultado = informe["products"][
        producto
    ]

    evidencia = resultado["batch_evidence"]

    contrato = contratos[producto]

    transferencia = resultado["transfer"]

    referencia = transferencia["transfer"]

    assert huella_documento(referencia) == (
        transferencia["transfer_sha256"]
    )

    assert huella_documento(evidencia) == (
        resultado["batch_evidence_sha256"]
    )

    assert referencia["relative_path"] == (
        producto + ".parquet"
    )

    assert referencia["roundtrip_verified"] is True

    assert referencia["cloud_write_authorized"] is False

    ruta = lote / referencia["relative_path"]

    datos = ruta.read_bytes()

    assert sha(datos) == referencia["sha256"]

    assert len(datos) == referencia["size_bytes"]

    tabla = pq.read_table(
        pa.BufferReader(datos)
    )

    assert tabla.num_rows == 2

    assert tabla.num_columns == len(
        contrato["staging_columns"]
    )

    filas = tabla.to_pylist()

    payload = []

    for fila in filas:

        assert fila["operation"] == "UPSERT"

        assert fila["delete_authorized"] is False

        for campo in (
            "batch_id",
            "run_id",
            "source_version",
            "payload_sha256",
        ):

            assert fila[campo] == evidencia[campo]

        gold = normalizar_gold(
            producto, fila
        )

        payload.append({
            **gold,
            "operation": "UPSERT",
        })

    paquete = preparar_batch_incremental(
        producto,
        payload,
        contrato,
        batch_id=evidencia["batch_id"],
        run_id=evidencia["run_id"],
        source_version=evidencia["source_version"],
        previous_gold_version=evidencia[
            "previous_gold_version"
        ],
        new_gold_version=evidencia[
            "new_gold_version"
        ],
        current_gold_version=evidencia[
            "previous_gold_version"
        ],
        source_manifest_sha256=evidencia[
            "source_manifest_sha256"
        ],
        expected_rows=evidencia["records_count"],
        payload_sha256_declarado=evidencia[
            "payload_sha256"
        ],
    )

    assert paquete["evidence"] == evidencia

    assert paquete["evidence_sha256"] == (
        resultado["batch_evidence_sha256"]
    )

    validar_paquete(
        producto,
        paquete,
        contrato,
    )

    return paquete


def estado_completo(db):

    return {
        tabla: db.execute(
            f"SELECT * FROM {tabla} ORDER BY 1, 2"
        ).fetchall()
        for tabla in (
            "bq_versiones",
            "bq_datos",
            "bq_batches",
            "bq_auditoria",
            "bq_version_history",
        )
    }


def estado_producto(db, producto):

    return {
        clave: json.loads(payload)
        for clave, payload in db.execute(
            """
            SELECT business_key, payload
            FROM bq_datos
            WHERE product = ?
            """,
            (producto,),
        )
    }


def version_actual(db, producto):

    return db.execute(
        """
        SELECT current_version
        FROM bq_versiones
        WHERE product = ?
        """,
        (producto,),
    ).fetchone()[0]


productos = tuple(sorted(contratos))

paquetes = {}

anteriores = {}

esperados = {}

campos_modificados = {
    "actividad_sab_diaria": "monto_compras",
    "empresa_trimestre": "roa_aproximado_pct",
    "mercado_valor_diario": "precio_cierre",
}

print("=== INTEGRIDAD Y RECONSTRUCCION ===")

for producto in productos:

    contrato = contratos[producto]

    paquete = reconstruir_paquete(
        producto
    )

    muestra = obtener_muestra(
        producto
    )

    # Replica el snapshot anterior de 551.3.A.
    # Las tres primeras claves ya existian.
    anterior = muestra[:3]

    inicial = {
        clave_canonica(f, contrato): f
        for f in anterior
    }

    delta = {
        clave_canonica(f, contrato):
            contenido_gold(f, contrato)
        for f in paquete["payload"]
    }

    assert len(inicial) == 3

    assert len(delta) == 2

    nuevas = set(delta) - set(inicial)

    existentes = set(delta) & set(inicial)

    assert nuevas == {
        clave_canonica(
            muestra[3],
            contrato,
        )
    }

    assert existentes == {
        clave_canonica(
            muestra[0],
            contrato,
        )
    }

    clave_actualizada = next(
        iter(existentes)
    )

    clave_insertada = next(
        iter(nuevas)
    )

    assert delta[clave_insertada] == muestra[3]

    modificadas = {
        c
        for c in inicial[clave_actualizada]
        if inicial[clave_actualizada][c]
        != delta[clave_actualizada][c]
    }

    assert modificadas == {
        campos_modificados[producto]
    }

    esperado = dict(inicial)

    esperado.update(delta)

    paquetes[producto] = paquete

    anteriores[producto] = anterior

    esperados[producto] = esperado

    print(
        producto,
        "PARQUET_SHA256: PASS",
        "EVIDENCIA: PASS",
        "SNAPSHOT: PASS",
        flush=True,
    )


ruta_db = destino / "merge_local.sqlite"

db = sqlite3.connect(ruta_db)

db.execute("PRAGMA foreign_keys = ON")

resultados = {}

rollbacks = 0

try:

    inicializar_control_local(db)

    for producto in productos:

        inicializar_snapshot_sintetico(
            db,
            producto,
            snapshot["version_id"],
            anteriores[producto],
            contratos[producto],
        )

    inicial = estado_completo(db)

    assert len(inicial["bq_datos"]) == 9

    print("=== ROLLBACK INTEGRADO ===")

    for producto in productos:

        for punto in (
            "AFTER_DATA",
            "AFTER_AUDIT",
            "AFTER_VERSION",
        ):

            antes = estado_completo(db)

            try:

                procesar_incremental_local(
                    db,
                    producto,
                    paquetes[producto],
                    contratos[producto],
                    fallo_simulado=punto,
                )

            except RuntimeError as error:

                assert (
                    "FALLO_SIMULADO_" + punto
                ) in str(error)

            else:

                raise AssertionError(
                    "Fallo simulado no ejecutado"
                )

            assert not db.in_transaction

            assert estado_completo(db) == antes

            rollbacks += 1

            print(
                producto,
                punto,
                "ROLLBACK: PASS",
            )

    assert estado_completo(db) == inicial

    print("=== APLICACION MERGE LOCAL ===")

    for producto in productos:

        paquete = paquetes[producto]

        resultado = procesar_incremental_local(
            db,
            producto,
            paquete,
            contratos[producto],
        )

        report = resultado["report"]

        assert report["result"] == "COMPLETED"

        assert report["inserted_rows"] == 1

        assert report["updated_rows"] == 1

        assert report["business_updates"] == 1

        assert report["technical_updates"] == 0

        assert report["deleted_rows"] == 0

        assert report["received_rows"] == 2

        assert huella_documento(report) == (
            resultado["report_sha256"]
        )

        assert estado_producto(
            db, producto
        ) == esperados[producto]

        assert version_actual(
            db, producto
        ) == paquete["evidence"][
            "new_gold_version"
        ]

        resultados[producto] = resultado

        print(
            producto,
            "INSERT: 1",
            "UPDATE: 1",
            "VERSION: PASS",
            "IGUALDAD: PASS",
        )

    final = estado_completo(db)

    assert len(final["bq_datos"]) == 12

    assert len(final["bq_batches"]) == 3

    assert len(final["bq_auditoria"]) == 3

    assert len(final["bq_version_history"]) == 6

    print("=== IDEMPOTENCIA ===")

    for producto in productos:

        replay = procesar_incremental_local(
            db,
            producto,
            paquetes[producto],
            contratos[producto],
        )

        assert replay["result"] == "REPLAY_NOOP"

        assert replay["applied_rows"] == 0

        assert estado_completo(db) == final

        print(producto, "REPLAY_NOOP: PASS")

finally:

    db.close()


print("=== RECUPERACION PERSISTENTE ===")

db = sqlite3.connect(ruta_db)

try:

    assert estado_completo(db) == final

    for producto in productos:

        replay = procesar_incremental_local(
            db,
            producto,
            paquetes[producto],
            contratos[producto],
        )

        assert replay["result"] == "REPLAY_NOOP"

        assert replay["applied_rows"] == 0

        assert estado_completo(db) == final

        print(
            producto,
            "REPLAY_TRAS_REAPERTURA: PASS",
        )

finally:

    db.close()


try:

    exigir_autorizacion_operativa()

except PermissionError:

    print("MERGE_PRODUCTIVO_BLOQUEADO: PASS")

else:

    raise AssertionError(
        "Guarda productiva ausente"
    )


reporte = {
    "status": "LOCAL_MERGE_INTEGRATION_VERIFIED",
    "source_report_sha256":
        documento["report_sha256"],
    "batch_id": informe["batch_id"],
    "products": resultados,
    "products_verified": 3,
    "initial_rows": 9,
    "final_rows": 12,
    "inserted_rows": 3,
    "updated_rows": 3,
    "deleted_rows": 0,
    "rollback_controls": rollbacks,
    "replay_controls": 6,
    "local_ledger_records": 3,
    "sqlite_sha256": sha(
        ruta_db.read_bytes()
    ),
    "transaction_scope": "PER_PRODUCT",
    "synthetic_changes": True,
    "cloud_execution_authorized": False,
    "production_write_authorized": False,
    "publication_authorized": False,
    "google_sql_engine_validated": False,
    "execution_authorized": False,
}

salida = {
    "report": reporte,
    "report_sha256":
        huella_documento(reporte),
}

with (
    destino / "resultado_merge_integral.json"
).open("x", encoding="utf-8") as archivo:

    json.dump(
        salida,
        archivo,
        sort_keys=True,
        indent=2,
        allow_nan=False,
    )

    archivo.write("\n")

print("PRODUCTOS_MERGE_LOCAL: 3/3")
print("PARQUET_REUTILIZADOS: 3/3")
print("FILAS_INICIALES: 9")
print("FILAS_FINALES: 12")
print("INSERTS_LOCALES: 3")
print("UPDATES_LOCALES: 3")
print("DELETES_LOCALES: 0")
print("ROLLBACKS_INTEGRADOS: 9/9")
print("REPLAYS_SIN_DUPLICIDAD: 6/6")
print("LEDGER_LOCAL: 3/3")
print("AUDITORIA_LOCAL: 3/3")
print("GUARDAS_PRODUCTIVAS: ACTIVAS")
print("SPARK_EJECUTADO: False")
print("GCP_EJECUTADO: False")
print("BIGQUERY_EJECUTADO: False")
print("EVIDENCIAS:", destino)
print("MERGE_MULTIPRODUCTO_551_OK")
