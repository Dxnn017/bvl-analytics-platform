"""Smoke test Spark opcional: sin GCP, no modifica Silver histórico."""
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
try:
    import pyspark
    from pyspark.sql import SparkSession
except ImportError:
    SparkSession = None


@unittest.skipUnless(SparkSession is not None, 'PySpark no disponible en este entorno')
class SparkAdapterBVL(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark=(SparkSession.builder.master('local[1]')
                   .appName('bvl-f8-correctivo-local-smoke')
                   .config('spark.ui.enabled','false')
                   .getOrCreate())
        from scripts.processing.cotizaciones_incremental_desde_bronze import load_bronze
        cls.load_bronze=staticmethod(load_bronze)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def make_doc(self, is_bvl):
        r={'FechaCotizacion':'27/11/2026','Valor':'TESTBVL',
           'Descripcion':'Valor BVL TESTBVL','FechaAnterior':'26/11/2026',
           'Cierre_Anterior':'10', 'Cierre_Actual':'11','Apertura_Actual':'10',
           'Maxima_Actual':'12','Minima_Actual':'9','Promedio_Actual':'10.5',
           'Monto_Negociado':100.0,'FechaRegistro':'29/11/2026 01:52:57 a.m.'}
        if is_bvl:r['Moneda']='US$'
        return json.dumps({'Resultado':[r]},ensure_ascii=False).encode('utf-8')

    def test_bvl_preserva_moneda_y_procedencia_en_silver(self):
        uri='gs://fake/bvl.json'
        df=self.load_bronze(self.spark,[uri],'2026-11-29',
                            verified_documents=[(uri,self.make_doc(True))],
                            dataset='bvl/cotizaciones')
        r=df.first()
        self.assertEqual(r.fuente,'BVL')
        self.assertEqual(r.moneda,'USD')
        self.assertTrue(r.descripcion_derivada)
        self.assertTrue(r.fecha_registro_derivada)
        self.assertEqual(r.valor,'TESTBVL')

    def test_smv_conserva_esquema_historico(self):
        uri='gs://fake/smv.json'
        df=self.load_bronze(self.spark,[uri],'2026-11-29',
                            verified_documents=[(uri,self.make_doc(False))],
                            dataset='smv/cotizaciones')
        r=df.first()
        self.assertEqual(r.fuente,'SMV')
        self.assertNotIn('moneda',df.columns)
        self.assertNotIn('descripcion_derivada',df.columns)

    def test_bvl_sin_moneda_falla_cerrado(self):
        uri='gs://fake/bvl.json'
        with self.assertRaisesRegex(RuntimeError,'moneda ausente'):
            self.load_bronze(self.spark,[uri],'2026-11-29',
                             verified_documents=[(uri,self.make_doc(False))],
                             dataset='bvl/cotizaciones')

if __name__=='__main__':unittest.main()
