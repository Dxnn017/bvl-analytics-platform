"""Integracion local para 56 registros reales y snapshot Parquet REAL de F6.

Sin entorno real / sin 56 registros, la prueba se OMITE (nunca simula 83,130).
Configurar BVL_F8_SILVER_REAL_LOCAL con el directorio local de Parquet historicos,
y BVL_F8_CANDIDATE_56_JSON con el JSON original del correctivo aceptado.
NO usa GCP, no escribe Silver, no altera current.json.
"""
from decimal import Decimal
import json
import os
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
try:
    from pyspark.sql import SparkSession, functions as F
except ImportError:
    SparkSession = None


@unittest.skipUnless(SparkSession is not None, 'PySpark no disponible')
class IntegracionRealQuality(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        real = os.environ.get('BVL_F8_SILVER_REAL_LOCAL')
        raw = os.environ.get('BVL_F8_CANDIDATE_56_JSON')
        if not real or not Path(real).exists() or not raw or not Path(raw).is_file():
            raise unittest.SkipTest('Falta snapshot Parquet F6 o JSON BVL 56 real: no simular')
        cls.real = Path(real).resolve()
        cls.parquets = sorted(cls.real.rglob('*.parquet'))
        if not cls.parquets:
            raise unittest.SkipTest('No hay Parquet reales bajo BVL_F8_SILVER_REAL_LOCAL')
        cls.raw = Path(raw).read_bytes()
        cls.spark = (SparkSession.builder.master('local[2]')
                     .appName('f8-bvl-compat-historico-real')
                     .config('spark.sql.shuffle.partitions', '4')
                     .config('spark.ui.enabled', 'false')
                     .getOrCreate())
        from scripts.processing.cotizaciones_incremental_desde_bronze import (
            load_bronze, align_to_official_silver)
        cls.load_bronze = staticmethod(load_bronze)
        cls.align = staticmethod(align_to_official_silver)

    @classmethod
    def tearDownClass(cls):
        if hasattr(cls, 'spark'):
            cls.spark.stop()

    def test_full_reales_sin_alteracion_historica(self):
        original = (self.spark.read.option('basePath', 'file://' + str(self.real))
                    .parquet(*['file://' + str(x) for x in self.parquets]))
        original_schema = original.schema
        self.assertEqual(original.count(), 83130, 'Silver real distinto de F6 83,130')
        self.assertEqual(original.select('fecha_cotizacion','valor').distinct().count(), 83130)
        doc = json.loads(self.raw.decode('utf-8'))
        self.assertEqual(len(doc['Resultado']), 56)
        self.assertEqual(len({(x['FechaCotizacion'][:10], x['Valor'])
                              for x in doc['Resultado']}), 56)
        uri = 'gs://offline/bronze_fijado.json'
        incoming = self.load_bronze(self.spark, [uri], '2026-11-29',
                                    verified_documents=[(uri, self.raw)],
                                    dataset='bvl/cotizaciones')
        old, new = self.align(original, incoming, dataset='bvl/cotizaciones')
        self.assertEqual(new.count(), 56)
        self.assertEqual([(f.name, f.dataType.simpleString()) for f in old.schema],
                         [(f.name, f.dataType.simpleString()) for f in new.schema])
        self.assertEqual(new.filter(F.col('fecha_registro').isNull()).count(), 0)
        self.assertEqual(new.filter(F.col('fuente') != 'BVL').count(), 0)
        self.assertEqual(new.filter(F.col('moneda') == 'PEN').count(), 40)
        self.assertEqual(new.filter(F.col('moneda') == 'USD').count(), 16)
        self.assertEqual(new.filter((~F.col('descripcion_derivada')) |
                                    (~F.col('fecha_registro_derivada'))).count(), 0)
        # Simula el merge completo SOLO en memoria, sin crear archivos ni buckets.
        original_keys = original.select('fecha_cotizacion','valor')
        self.assertEqual(new.join(original_keys, ['fecha_cotizacion','valor'],
                                  'inner').count(), 0, 'Se detectaron cambios historicos')
        # Equivalencia numerica exacta de 56 registros contra el JSON aceptado.
        translated = {'Cierre_Anterior':'cierre_anterior',
                      'Cierre_Actual':'cierre_actual',
                      'Apertura_Actual':'apertura_actual',
                      'Maxima_Actual':'maxima_actual',
                      'Minima_Actual':'minima_actual',
                      'Promedio_Actual':'promedio_actual',
                      'Monto_Negociado':'monto_negociado'}
        got = {r.valor:r.asDict() for r in new.collect()}
        for source_row in doc['Resultado']:
            target = got[source_row['Valor']]
            for source_col, target_col in translated.items():
                self.assertEqual(Decimal(str(source_row[source_col])),
                                 Decimal(str(target[target_col])),
                                 f'No preservar cifra: {source_row["Valor"]}/{source_col}')
        # Inmutabilidad de todas las columnas historicas, no solo sus claves.
        self.assertEqual(old.select(*original.columns).exceptAll(original).count(), 0)
        self.assertEqual(original.exceptAll(old.select(*original.columns)).count(), 0)
        combined = old.unionByName(new)
        self.assertEqual(combined.count(), 83186)
        self.assertEqual(combined.select('fecha_cotizacion','valor').distinct().count(), 83186)
        # Snapshot de entrada original continua identico y con exactamente su schema.
        self.assertEqual(original.count(), 83130)
        self.assertEqual(original.schema, original_schema)
        print('F8_INTEGRACION_REAL_OK|83130+56=83186|0_duplicados|Silver_intacto')


if __name__ == '__main__':
    unittest.main()
