"""Validacion funcional del nuevo orquestador multiproducto.

Utiliza muestras historicas reales con modificaciones sinteticas.
No modifica fuentes oficiales ni ejecuta servicios cloud.
"""

import hashlib
import json
import os

from pathlib import Path
from tempfile import mkdtemp

import pyarrow.parquet as pq

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from preparador_incremental import (
    cargar_contratos_incrementales,
)

from orquestador_incremental_local import (
    preparar_lote_multiproducto,
)

from trazabilidad_carga_historica import (
    huella_documento,
)

from sesion_cloud_historica import (
    cargar_materializacion,
)


repo = Path.cwd()

evidencias = (
    Path.home()
    / "VALIDACION_FASE8_551"
)

destino = Path(
    mkdtemp(
        prefix="multiproducto_",
        dir=evidencias,
    )
)

materializacion = (
    Path.home()
    / "VALIDACION_FASE7_550"
    / "bq_hist_20261128_067ad9ef_mRAMsN"
)

raiz, snapshot, propuestos = (
    cargar_materializacion(
        materializacion
    )
)

contratos = cargar_contratos_incrementales(
    repo
)

productos = tuple(sorted(contratos))

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("BVL-Fase8-Multiproducto-551")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


def esquema_gold(contrato):

    campos = []

    for c in contrato["gold"]["columns"]:

        tipo = c["spark_type"]

        aliases = {
            "integer": "int",
            "long": "bigint",
        }

        tipo = aliases.get(tipo, tipo)

        datatype = T._parse_datatype_string(
            tipo
        )

        campos.append(
            T.StructField(
                c["name"],
                datatype,
                bool(c["nullable"]),
            )
        )

    return T.StructType(campos)


def sha_archivo(ruta):

    return hashlib.sha256(
        ruta.read_bytes()
    ).hexdigest()


def muestra_producto(producto):

    carpeta = raiz / "transferencia"

    archivos = sorted(
        p for p in carpeta.rglob("*.parquet")
        if producto in p.parts
    )

    assert archivos, (
        "Parquet no localizado: "
        + producto
    )

    contrato = contratos[producto]

    esquema = esquema_gold(
        contrato
    )

    columnas = esquema.fieldNames()

    filas = []

    for archivo in archivos:

        parquet = pq.ParquetFile(
            archivo
        )

        for lote in parquet.iter_batches(
            batch_size=4,
            columns=columnas,
        ):

            filas.extend(
                lote.to_pylist()
            )

            if len(filas) >= 4:

                break

        if len(filas) >= 4:

            break

    assert len(filas) >= 4

    # Restituye los tipos Spark originales
    # desde los Parquet preparados para BigQuery.

    datos = spark.createDataFrame(
        filas[:4],
        schema=esquema,
    )

    claves = contrato["gold"][
        "business_keys"
    ]

    assert datos.count() == 4

    assert (
        datos.select(*claves)
        .distinct()
        .count()
        == 4
    )

    return datos


def preparar_versiones():

    return {
        p: {
            "source_version":
                "v01-silver-test-551",
            "previous_gold_version":
                snapshot["version_id"],
            "new_gold_version":
                "v02-gold-test-551",
            "current_gold_version":
                snapshot["version_id"],
            "source_manifest_sha256":
                "a" * 64,
        }
        for p in productos
    }


def modificar_fila(
    datos,
    producto,
):

    contrato = contratos[producto]

    claves = contrato["gold"][
        "business_keys"
    ]

    seleccion = datos.orderBy(
        *claves
    ).first()

    filtro = F.lit(True)

    for clave in claves:

        filtro = filtro & (
            F.col(clave).eqNullSafe(
                F.lit(seleccion[clave])
            )
        )

    opciones = {
        "mercado_valor_diario":
            ["precio_cierre"],
        "actividad_sab_diaria":
            ["monto_compras"],
        "empresa_trimestre":
            ["roa_aproximado_pct",
             "roe_aproximado_pct",
             "endeudamiento_pct"],
    }

    campos = {
        c.name: c.dataType
        for c in datos.schema.fields
    }

    nombre = next(
        (
            c for c in opciones[producto]
            if c in campos
            and seleccion[c] is not None
        ),
        None,
    )

    if nombre is None:

        nombre = next(
            c.name
            for c in datos.schema.fields
            if c.name not in claves
            and isinstance(
                c.dataType,
                (
                    T.DoubleType,
                    T.FloatType,
                    T.DecimalType,
                ),
            )
            and seleccion[c.name] is not None
        )

    modificado = datos.withColumn(
        nombre,
        F.when(
            filtro,
            (
                F.col(nombre)
                + F.lit(1)
            ).cast(campos[nombre]),
        ).otherwise(
            F.col(nombre)
        ),
    )

    assert modificado.exceptAll(
        datos
    ).count() == 1

    return modificado, filtro, nombre


def rechazar(fn, mensaje):

    try:

        fn()

    except (ValueError, FileExistsError) as error:

        print(
            mensaje,
            "PASS:",
            str(error),
            flush=True,
        )

    else:

        raise AssertionError(
            mensaje
            + ": condicion invalida aceptada"
        )


try:

    print(
        "=== MUESTRAS HISTORICAS ===",
        flush=True,
    )

    originales = {
        p: muestra_producto(p)
        for p in productos
    }

    anteriores = {}
    vigentes = {}

    for producto in productos:

        datos = originales[producto]

        claves = contratos[
            producto
        ]["gold"]["business_keys"]

        modificado, filtro, nombre = (
            modificar_fila(
                datos, producto
            )
        )

        # La ultima clave de la muestra
        # representa una insercion.

        ultima = (
            datos.orderBy(
                *[
                    F.col(c).desc()
                    for c in claves
                ]
            ).first()
        )

        insertar = F.lit(True)

        for clave in claves:

            insertar = insertar & (
                F.col(clave).eqNullSafe(
                    F.lit(ultima[clave])
                )
            )

        anteriores[producto] = (
            datos.filter(~insertar)
        )

        vigentes[producto] = modificado

        assert (
            anteriores[producto].count()
            == 3
        )

        assert (
            vigentes[producto].count()
            == 4
        )

        print(
            producto,
            "ANTERIOR: 3",
            "CANDIDATO: 4",
            "CAMPO_MODIFICADO:",
            nombre,
            flush=True,
        )

    versiones = preparar_versiones()

    print(
        "=== LOTE INTEGRAL ===",
        flush=True,
    )

    lote = preparar_lote_multiproducto(
        repo,
        destino / "lote_001",
        anteriores,
        vigentes,
        versiones,
        batch_id="test_551_batch_001",
        run_id="test_551_run_001",
    )

    informe = lote["report"]

    assert (
        informe["status"]
        == "LOCAL_STAGING_READY"
    )

    assert informe["records_count"] == 6

    assert (
        informe["products_with_changes"]
        == 3
    )

    assert (
        lote["report_sha256"]
        == huella_documento(informe)
    )

    for producto in productos:

        resultado = informe[
            "products"
        ][producto]

        assert resultado["inserted_keys"] == 1

        assert resultado["modified_keys"] == 1

        assert resultado["deleted_keys"] == 0

        assert resultado["records_count"] == 2

        transferencia = resultado[
            "transfer"
        ]["transfer"]

        assert (
            transferencia["roundtrip_verified"]
            is True
        )

        ruta = (
            destino
            / "lote_001"
            / transferencia["relative_path"]
        )

        tabla = pq.read_table(ruta)

        assert tabla.num_rows == 2

        assert tabla.num_columns == len(
            contratos[producto][
                "staging_columns"
            ]
        )

        assert set(
            tabla.column("operation")
            .to_pylist()
        ) == {"UPSERT"}

        assert set(
            tabla.column("delete_authorized")
            .to_pylist()
        ) == {False}

        print(
            producto,
            "INSERT: 1",
            "UPDATE: 1",
            "DELETE: 0",
            "PARQUET: PASS",
            flush=True,
        )

    print(
        "LOTE_MULTIPRODUCTO: PASS",
        flush=True,
    )

    print(
        "=== AUSENCIA DE CAMBIOS ===",
        flush=True,
    )

    vacio = preparar_lote_multiproducto(
        repo,
        destino / "lote_sin_cambios",
        vigentes,
        vigentes,
        versiones,
        batch_id="test_551_batch_002",
        run_id="test_551_run_002",
    )["report"]

    assert (
        vacio["status"]
        == "LOCAL_NO_CHANGES"
    )

    assert vacio["records_count"] == 0

    assert (
        vacio["products_with_changes"]
        == 0
    )

    assert not list(
        (
            destino
            / "lote_sin_cambios"
        ).glob("*.parquet")
    )

    print(
        "LOTE_SIN_CAMBIOS: PASS",
        flush=True,
    )

    print(
        "=== DELETE NO AUTORIZADO ===",
        flush=True,
    )

    eliminados = dict(vigentes)

    producto = productos[0]

    eliminados[producto] = (
        anteriores[producto]
    )

    rechazar(
        lambda: preparar_lote_multiproducto(
            repo,
            destino / "lote_delete",
            vigentes,
            eliminados,
            versiones,
            batch_id="test_551_batch_003",
            run_id="test_551_run_003",
        ),
        "DELETE_BLOQUEADO",
    )

    assert not (
        destino / "lote_delete"
    ).exists()

    print(
        "=== CONTINUIDAD DE VERSION ===",
        flush=True,
    )

    incorrectas = preparar_versiones()

    incorrectas[producto][
        "current_gold_version"
    ] = "v99-gold-test-551"

    rechazar(
        lambda: preparar_lote_multiproducto(
            repo,
            destino / "lote_version_invalida",
            anteriores,
            vigentes,
            incorrectas,
            batch_id="test_551_batch_004",
            run_id="test_551_run_004",
        ),
        "VERSION_INCOMPATIBLE_BLOQUEADA",
    )

    assert not (
        destino / "lote_version_invalida"
    ).exists()

    print(
        "=== REPETICION DEL LOTE ===",
        flush=True,
    )

    carpeta = destino / "lote_001"

    antes = {
        p.name: sha_archivo(p)
        for p in carpeta.iterdir()
        if p.is_file()
    }

    rechazar(
        lambda: preparar_lote_multiproducto(
            repo,
            carpeta,
            anteriores,
            vigentes,
            versiones,
            batch_id="test_551_batch_001",
            run_id="test_551_run_001",
        ),
        "SOBRESCRITURA_BLOQUEADA",
    )

    despues = {
        p.name: sha_archivo(p)
        for p in carpeta.iterdir()
        if p.is_file()
    }

    assert antes == despues

    for flag in (
        "official_source_verified",
        "official_version_verified",
        "quality_authorization_verified",
        "version_advance_authorized",
        "production_write_authorized",
        "publication_authorized",
        "execution_authorized",
    ):

        assert informe[flag] is False

    print(
        "PRODUCTOS_INTEGRADOS: 3/3",
        flush=True,
    )

    print("INSERTS_CANDIDATOS: 3")
    print("UPDATES_CANDIDATOS: 3")
    print("DELETES_AUTORIZADOS: 0")
    print("REGISTROS_INCREMENTALES: 6")
    print("PARQUET_INCREMENTALES: 3")
    print("GUARDAS_PRODUCTIVAS: ACTIVAS")
    print("MERGE_REMOTO_EJECUTADO: False")
    print("HISTORICO_REPROCESADO: False")
    print("GCP_EJECUTADO: False")
    print("BIGQUERY_EJECUTADO: False")
    print("EVIDENCIAS:", destino)
    print("VALIDACION_MULTIPRODUCTO_551_OK")

finally:

    spark.stop()
