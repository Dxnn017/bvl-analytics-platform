"""Prueba nueva de alcances y despacho incremental.

Spark real para detectar cambios.
Mocks para procesadores y materializador.
No ejecuta servicios cloud.
"""

from datetime import date
from pathlib import Path
from unittest.mock import patch

from pyspark.sql import SparkSession

import puente_silver_gold_multiproducto as puente


spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("BVL-Puente-F8-551")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

controles = []


def aprobar(nombre):

    controles.append(nombre)

    print(nombre, "PASS", flush=True)


def rechazar(nombre, fn):

    try:
        fn()
    except (ValueError, PermissionError):
        aprobar(nombre)
    else:
        raise AssertionError(nombre)


try:

    f1 = date(2026, 9, 1)
    f2 = date(2026, 9, 2)

    cot = spark.createDataFrame(
        [("AAA", f1, 10.0)],
        "valor string, fecha_cotizacion date, precio double",
    )

    macro = spark.createDataFrame(
        [(f1, 3.5)],
        "fecha date, valor double",
    )

    referencia = spark.createDataFrame(
        [("AAA", "RUC1")],
        "nemonico_valor string, ruc string",
    )

    sab = spark.createDataFrame(
        [
            (f1, "SAB1", 10),
            (f1, "SAB2", 20),
            (f2, "SAB1", 30),
        ],
        "fecha_negociacion date, codigo_sab string, monto long",
    )

    empresa = spark.createDataFrame(
        [
            ("id1", "E1", 2026, 1, 100.0),
            ("id2", "E2", 2026, 1, 200.0),
        ],
        "id_registro string, rpj string, "
        "ejercicio int, trimestre_num int, monto double",
    )

    antes = {
        "cotizaciones": cot,
        "tipo_cambio": macro,
        "embig": macro,
        "puente_ruc_nemonico": referencia,
        "montos_sab": sab,
        "principales_cuentas": empresa,
    }

    vigentes = dict(antes)

    vigentes["cotizaciones"] = spark.createDataFrame(
        [("AAA", f1, 11.0)],
        cot.schema,
    )

    vigentes["montos_sab"] = spark.createDataFrame(
        [
            (f1, "SAB1", 15),
            (f1, "SAB2", 20),
            (f2, "SAB1", 30),
        ],
        sab.schema,
    )

    vigentes["principales_cuentas"] = spark.createDataFrame(
        [
            ("id1", "E3", 2026, 2, 110.0),
            ("id2", "E2", 2026, 1, 200.0),
        ],
        empresa.schema,
    )

    alcance = puente.detectar_alcances(
        antes,
        vigentes,
    )

    assert set(alcance["productos_afectados"]) == puente.PRODUCTOS

    aprobar("ALCANCE_MULTIPRODUCTO")

    assert {
        r.fecha for r in alcance["fechas_sab"].collect()
    } == {f1}

    aprobar("SAB_FECHAS_COMPLETAS")

    assert {
        tuple(r) for r in alcance["grupos_empresa"].collect()
    } == {
        ("E1", 2026, 1),
        ("E3", 2026, 2),
    }

    aprobar("EMPRESA_GRUPOS_ANTERIORES_Y_NUEVOS")

    bases = {
        p: spark.createDataFrame([(p,)], "producto string")
        for p in puente.PRODUCTOS
    }

    candidatos = {
        p: df.withColumnRenamed("producto", "candidato")
        for p, df in bases.items()
    }

    with (
        patch.object(
            puente,
            "actualizar_mercado_desde_silver",
            return_value={
                "gold_candidato": candidatos[puente.MERCADO],
                "publicacion_autorizada": False,
            },
        ) as mercado,
        patch.object(
            puente,
            "recalcular_actividad_sab",
            return_value=candidatos[puente.SAB],
        ) as sab_fn,
        patch.object(
            puente,
            "recalcular_empresa_trimestre",
            return_value=candidatos[puente.EMPRESA],
        ) as empresa_fn,
    ):

        resultado = puente.construir_candidatas_gold(
            antes,
            vigentes,
            bases,
            version_silver_sab="silver-test-551",
        )

        mercado.assert_called_once()

        sab_fn.assert_called_once()

        empresa_fn.assert_called_once()

        assert len(mercado.call_args.args) == 9

        assert sab_fn.call_args.kwargs == {
            "cobertura": None,
            "version_silver": "silver-test-551",
        }

        assert resultado["publicacion_autorizada"] is False

        for p in puente.PRODUCTOS:

            assert resultado["candidatos"][p] is candidatos[p]

        aprobar("DESPACHO_TRES_PROCESADORES")

        mercado.reset_mock()
        sab_fn.reset_mock()
        empresa_fn.reset_mock()

        sin_cambios = puente.construir_candidatas_gold(
            antes,
            antes,
            bases,
        )

        assert sin_cambios["productos_afectados"] == []

        mercado.assert_not_called()
        sab_fn.assert_not_called()
        empresa_fn.assert_not_called()

        aprobar("SIN_RECALCULO_INNECESARIO")

        solo_macro = dict(antes)

        solo_macro["tipo_cambio"] = spark.createDataFrame(
            [(f1, 3.6)],
            macro.schema,
        )

        parcial = puente.construir_candidatas_gold(
            antes,
            solo_macro,
            bases,
        )

        assert parcial["productos_afectados"] == [
            puente.MERCADO
        ]

        mercado.assert_called_once()
        sab_fn.assert_not_called()
        empresa_fn.assert_not_called()

        assert parcial["candidatos"][puente.SAB] is bases[puente.SAB]

        assert parcial["candidatos"][puente.EMPRESA] is bases[puente.EMPRESA]

        aprobar("RECALCULO_SELECTIVO_MACRO")

    incompletas = dict(antes)

    incompletas.pop("montos_sab")

    rechazar(
        "FUENTES_INCOMPLETAS_BLOQUEADAS",
        lambda: puente.detectar_alcances(incompletas, vigentes),
    )

    restringidas = dict(antes)

    restringidas["hechos_importancia"] = cot

    rechazar(
        "FUENTES_RESTRINGIDAS_BLOQUEADAS",
        lambda: puente.detectar_alcances(restringidas, restringidas),
    )

    rechazar(
        "ESQUEMA_INCOMPATIBLE_BLOQUEADO",
        lambda: puente.cambios_silver(cot, cot.drop("precio")),
    )

    rechazar(
        "CLAVES_DUPLICADAS_BLOQUEADAS",
        lambda: puente.validar_claves(
            sab.unionByName(sab),
            ["fecha_negociacion", "codigo_sab"],
        ),
    )

    with (
        patch(
            "preparador_incremental.cargar_contratos_incrementales",
            return_value={p: {} for p in puente.PRODUCTOS},
        ),
        patch(
            "adaptador_detector_gold.validar_snapshot"
        ) as validar,
        patch.object(
            puente,
            "construir_candidatas_gold",
            return_value=resultado,
        ),
        patch.object(
            puente,
            "preparar_lote_multiproducto",
            return_value={
                "report": {
                    "records_count": 6,
                    "execution_authorized": False,
                },
            },
        ) as preparar,
    ):

        versiones = {
            p: {"source_version": "silver-test-551"}
            for p in puente.PRODUCTOS
        }

        integrado = puente.preparar_desde_silver_local(
            Path.cwd(),
            Path("/tmp/bvl_551_mock"),
            antes,
            vigentes,
            bases,
            versiones,
            batch_id="test-551-silver",
            run_id="test-551-run",
        )

        assert validar.call_count == 3

        preparar.assert_called_once()

        assert preparar.call_args.args[2] is bases

        assert preparar.call_args.args[3] is resultado["candidatos"]

        assert integrado["execution_authorized"] is False

        assert integrado["quality_authorization_verified"] is False

        aprobar("CONEXION_ORQUESTADOR_MULTIPRODUCTO")

    rechazar(
        "OPERACION_PRODUCTIVA_BLOQUEADA",
        puente.exigir_operacion_productiva,
    )

    assert len(controles) == 12

    print("CONTROLES_NUEVOS: 12/12")
    print("PRODUCTOS_ENRUTADOS: 3/3")
    print("DETECCION_ALCANCES_SPARK: True")
    print("PROCESADORES_SIMULADOS: True")
    print("ORQUESTADOR_SIMULADO_EN_ESTA_PRUEBA: True")
    print("HISTORICO_REPROCESADO: False")
    print("GCP_EJECUTADO: False")
    print("BIGQUERY_EJECUTADO: False")
    print("PUENTE_SILVER_GOLD_551_OK")

finally:

    spark.stop()
