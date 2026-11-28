"""Prueba funcional local del puente Mercado.

El constructor Silver-Gold se sustituye por una
candidata sintetica controlada.

Detector, preparador y Parquet son los reales.
"""

import json
import sys
import unittest

from datetime import date
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from pyspark.sql import SparkSession
from pyspark.sql import types as T

import pyarrow.parquet as pq

import puente_mercado_demo as puente

from trazabilidad_carga_historica import (
    huella_documento,
)

from preparador_incremental import (
    cargar_contratos_incrementales,
)


PRODUCTO = "mercado_valor_diario"


class Tests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):

        cls.raiz = Path.cwd()

        cls.contrato = (
            cargar_contratos_incrementales(
                cls.raiz
            )[PRODUCTO]
        )

        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("BVL-Puente-Mercado-Demo")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.ansi.enabled", "true")
            .getOrCreate()
        )

        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):

        cls.spark.stop()

    def setUp(self):

        self.temporal = TemporaryDirectory(
            prefix="bvl-puente-demo-"
        )

        self.addCleanup(self.temporal.cleanup)

        self.destino = Path(
            self.temporal.name
        )

    @staticmethod
    def tipo_spark(tipo):

        tipos = {
            "string": T.StringType(),
            "boolean": T.BooleanType(),
            "date": T.DateType(),
            "double": T.DoubleType(),
            "int": T.IntegerType(),
            "integer": T.IntegerType(),
            "bigint": T.LongType(),
            "long": T.LongType(),
        }

        if tipo.startswith("decimal("):

            precision, escala = map(
                int,
                tipo[8:-1].split(",")
            )

            return T.DecimalType(
                precision, escala
            )

        return tipos[tipo]

    def fila(self, numero):

        resultado = {}

        for campo in self.contrato["gold"]["columns"]:

            nombre = campo["name"]
            tipo = campo["spark_type"]

            if tipo == "string":
                valor = "FIXTURE"

            elif tipo == "boolean":
                valor = True

            elif tipo == "date":
                valor = date(2026, 11, 26)

            elif tipo == "double":
                valor = 100.25

            elif tipo.startswith("decimal("):
                valor = Decimal("100.25")

            else:
                valor = 1

            resultado[nombre] = valor

        resultado.update({
            "nemonico": f"DEMO{numero}",
            "nemonico_original": f"DEMO{numero}",
            "anio": 2026,
            "mes": 11,
        })

        return resultado

    def dataframe(self, filas):

        esquema = T.StructType([
            T.StructField(
                campo["name"],
                self.tipo_spark(
                    campo["spark_type"]
                ),
                True,
            )
            for campo in self.contrato["gold"]["columns"]
        ])

        return self.spark.createDataFrame(
            filas,
            schema=esquema,
        )

    def ejecutar(
        self,
        anteriores,
        posteriores,
        afectadas,
        **cambios
    ):

        base = self.dataframe(anteriores)

        candidata = self.dataframe(posteriores)

        claves = self.dataframe(
            afectadas
        ).select(
            "nemonico", "fecha"
        ).distinct()

        argumentos = {
            "raiz": self.raiz,
            "destino": self.destino,
            "cot_antes": None,
            "cot_nuevas": None,
            "tc_antes": None,
            "tc_nuevo": None,
            "embig_antes": None,
            "embig_nuevo": None,
            "puente_antes": None,
            "puente_nuevo": None,
            "gold_base": base,
            "batch_id": "demo_batch_001",
            "run_id": "demo_run_001",
            "source_version": "silver-demo-v2",
            "previous_gold_version": "gold-demo-v1",
            "new_gold_version": "gold-demo-v2",
            "current_gold_version": "gold-demo-v1",
            "source_manifest_sha256": "a" * 64,
        }

        argumentos.update(cambios)

        with patch.object(
            puente,
            "actualizar_mercado_desde_silver",
            return_value={
                "gold_candidato": candidata,
                "claves_afectadas": claves,
                "publicacion_autorizada": False,
            },
        ) as constructor:

            resultado = (
                puente.preparar_mercado_demo(
                    **argumentos
                )
            )

            constructor.assert_called_once()

        return resultado

    def test_01_insert_update_parquet_json(self):

        fila1 = self.fila(1)
        fila2 = self.fila(2)
        fila3 = self.fila(3)

        modificada = {
            **fila2,
            "precio_cierre": 125.50,
        }

        resultado = self.ejecutar(
            [fila1, fila2],
            [fila1, modificada, fila3],
            [modificada, fila3],
        )

        reporte = resultado["report"]

        self.assertEqual(
            reporte["status"],
            "LOCAL_STAGING_READY",
        )

        self.assertEqual(
            reporte["metrics"]["rows_before"], 2
        )

        self.assertEqual(
            reporte["metrics"]["rows_after_candidate"], 3
        )

        self.assertEqual(
            reporte["metrics"]["inserted"], 1
        )

        self.assertEqual(
            reporte["metrics"]["updated"], 1
        )

        self.assertEqual(
            reporte["metrics"]["unchanged"], 1
        )

        self.assertEqual(
            reporte["metrics"]["deleted"], 0
        )

        directorio = (
            self.destino / "demo_batch_001"
        )

        tabla = pq.ParquetFile(
            directorio / (
                PRODUCTO + ".parquet"
            )
        ).read()

        self.assertEqual(tabla.num_rows, 2)
        self.assertEqual(tabla.num_columns, 47)

        filas = {
            fila["nemonico"]: fila
            for fila in tabla.to_pylist()
        }

        self.assertEqual(
            set(filas), {"DEMO2", "DEMO3"}
        )

        self.assertEqual(
            filas["DEMO2"]["precio_cierre"], 125.50
        )

        self.assertNotIn("DEMO1", filas)

        self.assertEqual(
            json.loads(
                (
                    directorio / "resultado_run.json"
                ).read_text()
            ),
            resultado,
        )

        self.assertEqual(
            resultado["report_sha256"],
            huella_documento(reporte),
        )

        self.assertFalse(
            reporte["bigquery_committed"]
        )

        self.assertFalse(
            reporte["visible_as_production"]
        )

        self.assertIsNone(
            reporte["applied_gold_version"]
        )

        print(
            "RESULTADO_DEMO:",
            json.dumps(
                reporte,
                ensure_ascii=False,
                sort_keys=True,
            ),
            flush=True,
        )

    def test_02_sin_cambios(self):

        fila = self.fila(1)

        resultado = self.ejecutar(
            [fila], [fila], []
        )

        reporte = resultado["report"]

        self.assertEqual(
            reporte["status"],
            "LOCAL_NO_CHANGES",
        )

        self.assertFalse(
            reporte["staging_created"]
        )

        self.assertFalse(
            reporte["version_advance_authorized"]
        )

        self.assertEqual(
            list(self.destino.rglob("*.parquet")),
            [],
        )

    def test_03_delete_bloqueado(self):

        fila1 = self.fila(1)
        fila2 = self.fila(2)

        with self.assertRaisesRegex(
            ValueError, "DELETE detectado"
        ):

            self.ejecutar(
                [fila1, fila2],
                [fila1],
                [fila2],
            )

        self.assertEqual(
            list(self.destino.iterdir()), []
        )

    def test_04_version_incompatible(self):

        fila = self.fila(1)

        with self.assertRaisesRegex(
            ValueError, "Continuidad Gold incompatible"
        ):

            self.ejecutar(
                [fila],
                [fila],
                [],
                current_gold_version="gold-demo-v0",
            )

    def test_05_no_sobrescribir_lote(self):

        fila1 = self.fila(1)
        fila2 = self.fila(2)

        directorio = (
            self.destino / "demo_batch_001"
        )

        directorio.mkdir()

        marcador = directorio / "existente.txt"

        marcador.write_text("CONSERVAR")

        with self.assertRaises(FileExistsError):

            self.ejecutar(
                [fila1],
                [fila1, fila2],
                [fila2],
            )

        self.assertEqual(
            marcador.read_text(), "CONSERVAR"
        )


if __name__ == "__main__":

    resultado = unittest.TextTestRunner(
        verbosity=2,
        stream=sys.stdout,
    ).run(
        unittest.defaultTestLoader
        .loadTestsFromTestCase(Tests)
    )

    assert resultado.wasSuccessful()
    assert resultado.testsRun == 5

    print("CONTROLES_PUENTE_DEMO: 5/5")
    print("DETECTOR_REAL_EJECUTADO: True")
    print("PREPARADOR_REAL_EJECUTADO: True")
    print("PARQUET_REAL_GENERADO: True")
    print("RESULTADO_RUN_JSON_VALIDADO: True")
    print("CONSTRUCTOR_SILVER_GOLD_SIMULADO: True")
    print("GCP_EJECUTADO: False")
    print("BIGQUERY_EJECUTADO: False")
