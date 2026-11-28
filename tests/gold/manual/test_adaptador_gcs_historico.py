import sys
from pathlib import Path
import unittest
from unittest.mock import Mock
sys.path.insert(0,str(Path(__file__).resolve().parents[3]/'src/gold/bigquery/historico'))
from adaptador_gcs_historico import GCSHistoricoCandidato, exigir_autorizacion_operativa
from puente_transferencia_reserva import sha, PREFIX, LOCK

class Tests(unittest.TestCase):
    def setUp(self):
        self.client=Mock(); self.blob=self.client.bucket.return_value.blob.return_value
        self.blob.generation=123; self.blob.size=3; self.blob.download_as_bytes.return_value=b'abc'
        self.a=GCSHistoricoCandidato(self.client)
        self.ref={'uri':PREFIX+'batch_id=B/mercado_valor_diario/part-0.parquet','generation':'123','size_bytes':3,'sha256':sha(b'abc')}
    def test_read(self):
        self.assertEqual(self.a.leer_fijado(self.ref),b'abc')
        self.blob.download_as_bytes.assert_called_once_with(if_generation_match=123,checksum='crc32c',retry=None,timeout=60)
    def test_hash(self):
        with self.assertRaises(ValueError): self.a.leer_fijado(dict(self.ref,sha256='0'*64))
    def test_generation(self):
        with self.assertRaises(ValueError): self.a.verificar_vigente(dict(self.ref,generation='124'))
        self.blob.download_as_bytes.assert_not_called()
    def test_staging(self):
        with self.assertRaises(ValueError): self.a.leer_fijado(dict(self.ref,uri='gs://bvl26-gold-7f3a9c/staging/a'))
    def test_create(self):
        self.assertEqual(self.a.crear_transferencia(self.ref,b'abc','B')['generation'],'123')
        self.assertEqual(self.blob.upload_from_string.call_args.kwargs['if_generation_match'],0)
    def test_wrong_batch(self):
        with self.assertRaises(ValueError): self.a.crear_transferencia(self.ref,b'abc','X')
        self.blob.upload_from_string.assert_not_called()
    def test_conflict(self):
        self.blob.upload_from_string.side_effect=RuntimeError('412')
        with self.assertRaises(RuntimeError): self.a.crear_transferencia(self.ref,b'abc','B')
        self.assertEqual(self.blob.upload_from_string.call_count,1)
    def test_lock(self):
        def upload(data,**kwargs):
            self.blob.size=len(data); self.blob.download_as_bytes.return_value=data
        self.blob.upload_from_string.side_effect=upload
        t=self.a.adquirir('B','R','A','v1'); self.assertEqual(t['uri'],LOCK)
        self.assertEqual(self.blob.upload_from_string.call_args.kwargs['if_generation_match'],0)
        self.a.liberar(t,jobs_activos=False,estado_confirmado=True)
        self.blob.delete.assert_called_once_with(if_generation_match=123,retry=None,timeout=60)
    def test_active(self):
        with self.assertRaises(ValueError): self.a.liberar(dict(self.ref,uri=LOCK),jobs_activos=True,estado_confirmado=True)
        self.blob.delete.assert_not_called()
    def test_wrong_lock(self):
        with self.assertRaises(ValueError): self.a.liberar(self.ref,jobs_activos=False,estado_confirmado=True)
        self.blob.delete.assert_not_called()
    def test_duplicate(self):
        with self.assertRaises(ValueError): self.a.verificar_inventario([self.ref,self.ref])
    def test_block(self):
        with self.assertRaises(PermissionError): GCSHistoricoCandidato(object())
        with self.assertRaises(PermissionError): exigir_autorizacion_operativa()
if __name__=='__main__': unittest.main(verbosity=2)
