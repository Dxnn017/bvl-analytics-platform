import copy
import hashlib
import json
import sys
import unittest
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts' / 'processing'))
import f8_cotizaciones_resultado_gcs as mod

RUN = 'bvl-f8-20261128-demo-002'
ATTEMPT = 'intento-0001'
AUDIT, STAGE = mod.expected_paths(RUN, ATTEMPT)
CURRENT = ('gs://bvl26-silver-7f3a9c/versions/mercado_diario/cotizaciones/'
           'version=v01-publicada-de-prueba/')

class Blob:
    def __init__(self, db, name, generation=None):
        self.db, self.name, self.pinned = db, name, generation
        self.generation = generation
    def upload_from_string(self, raw, content_type=None, if_generation_match=None, retry=None):
        if if_generation_match != 0 or self.name in self.db:
            raise RuntimeError('NO_CREATE_ONLY')
        self.db[self.name] = (raw, 101)
        self.generation = 101
    def reload(self, retry=None):
        self.generation = self.db[self.name][1]
    def download_as_bytes(self, if_generation_match=None, retry=None):
        content, generation = self.db[self.name]
        if if_generation_match != generation or self.pinned != generation:
            raise RuntimeError('GEN_INVALIDA')
        return content
class Bucket:
    def __init__(self, db): self.db = db
    def blob(self, name, generation=None): return Blob(self.db, name, generation)
class Client:
    def __init__(self): self.db = {}
    def bucket(self, name):
        assert name == mod.CONTROL
        return Bucket(self.db)

def report(status='SIN_CAMBIOS'):
    r = {'run': RUN, 'estado': status, 'current': CURRENT,
         'silver_antes': 83130, 'sin_cambio': 1, 'nuevas': 0, 'corregidas': 0}
    if status == 'STAGING_VALIDADO_NO_PUBLICADO':
        r.update(stage=STAGE, particiones=[{'anio': 2026, 'mes': 11,
                 'staging': STAGE + '/anio=2026/mes=11', 'filas_staging': 1}])
    return r

class ResultadoGcsTest(unittest.TestCase):
    def test_sin_cambios(self):
        client = Client()
        receipt = mod.persist_result(client, run_id=RUN, attempt_id=ATTEMPT,
                 audit_prefix=AUDIT, stage_uri=STAGE, report=report())
        self.assertEqual(receipt['estado'], 'SIN_CAMBIOS')
        self.assertEqual(receipt['audit_generation'], '101')
        self.assertFalse(receipt['publicado'])
        content = next(iter(client.db.values()))[0]
        self.assertEqual(receipt['audit_sha256'], hashlib.sha256(content).hexdigest())
        self.assertEqual(json.loads(content)['reporte_incremental']['run'], RUN)
    def test_stage_candidato(self):
        result = mod.persist_result(Client(), run_id=RUN, attempt_id=ATTEMPT,
                 audit_prefix=AUDIT, stage_uri=STAGE, report=report('STAGING_VALIDADO_NO_PUBLICADO'))
        self.assertTrue(result['stage_uri'].endswith(f'attempt_id={ATTEMPT}/'))
    def test_bloqueado(self):
        result = mod.persist_result(Client(), run_id=RUN, attempt_id=ATTEMPT,
                 audit_prefix=AUDIT, stage_uri=STAGE, report=report('BLOQUEADO_CORRECCIONES'))
        self.assertEqual(result['estado'], 'BLOQUEADO_CORRECCIONES')
    def test_repeticion_no_sobrescribe(self):
        client = Client()
        kwargs = dict(run_id=RUN, attempt_id=ATTEMPT,
                      audit_prefix=AUDIT, stage_uri=STAGE, report=report())
        mod.persist_result(client, **kwargs)
        before = dict(client.db)
        with self.assertRaises(RuntimeError): mod.persist_result(client, **kwargs)
        self.assertEqual(client.db, before)
    def test_out_of_prefix_no_write(self):
        client = Client()
        with self.assertRaises(mod.ResultadoNoAcreditado):
            mod.persist_result(client, run_id=RUN, attempt_id=ATTEMPT,
                audit_prefix=AUDIT.replace('cotizaciones','finanzas'), stage_uri=STAGE, report=report())
        self.assertFalse(client.db)
    def test_wrong_stage_no_write(self):
        client = Client()
        with self.assertRaises(mod.ResultadoNoAcreditado):
            mod.persist_result(client, run_id=RUN, attempt_id=ATTEMPT,
                audit_prefix=AUDIT, stage_uri=STAGE + '/otro', report=report())
        self.assertFalse(client.db)
    def test_wrong_run_no_write(self):
        client = Client()
        with self.assertRaises(mod.ResultadoNoAcreditado):
            mod.persist_result(client, run_id=RUN+'-otro', attempt_id=ATTEMPT,
                audit_prefix=AUDIT, stage_uri=STAGE, report=report())
        self.assertFalse(client.db)
    def test_block_historic_run(self):
        with self.assertRaises(mod.ResultadoNoAcreditado):
            mod.expected_paths('bvl-bronze-inicial-20261125-001', ATTEMPT)
    def test_result_cannot_claim_publication(self):
        client = Client()
        r = report(); r['publicado'] = True
        with self.assertRaises(mod.ResultadoNoAcreditado):
            mod.persist_result(client, run_id=RUN, attempt_id=ATTEMPT,
                audit_prefix=AUDIT, stage_uri=STAGE, report=r)
        self.assertFalse(client.db)
    def test_invalid_status(self):
        with self.assertRaises(mod.ResultadoNoAcreditado):
            mod.serialize_result(RUN, ATTEMPT, AUDIT, STAGE, report('PUBLICADO'))
    def test_stage_mismatch(self):
        r = report('STAGING_VALIDADO_NO_PUBLICADO'); r['stage'] = STAGE+'-other'
        with self.assertRaises(mod.ResultadoNoAcreditado):
            mod.serialize_result(RUN, ATTEMPT, AUDIT, STAGE, r)
    def test_empty_partitions(self):
        r = report('STAGING_VALIDADO_NO_PUBLICADO'); r['particiones'] = []
        with self.assertRaises(mod.ResultadoNoAcreditado):
            mod.serialize_result(RUN, ATTEMPT, AUDIT, STAGE, r)
    def test_wrong_current(self):
        r = report(); r['current'] = 'gs://otro/current.json'
        with self.assertRaises(mod.ResultadoNoAcreditado):
            mod.serialize_result(RUN, ATTEMPT, AUDIT, STAGE, r)
    def test_nan_fails(self):
        r = report(); r['sin_cambio'] = float('nan')
        with self.assertRaises(mod.ResultadoNoAcreditado):
            mod.serialize_result(RUN, ATTEMPT, AUDIT, STAGE, r)
    def test_no_result_if_corrupt_gcs(self):
        client = Client()
        orig = Blob.download_as_bytes
        try:
            Blob.download_as_bytes = lambda self, **kw: b'CORRUPT'
            with self.assertRaises(mod.ResultadoNoAcreditado):
                mod.persist_result(client, run_id=RUN, attempt_id=ATTEMPT,
                    audit_prefix=AUDIT, stage_uri=STAGE, report=report())
        finally:
            Blob.download_as_bytes = orig
    def test_audit_is_one_object(self):
        client = Client()
        mod.persist_result(client, run_id=RUN, attempt_id=ATTEMPT,
            audit_prefix=AUDIT, stage_uri=STAGE, report=report())
        self.assertEqual(len(client.db), 1)
        self.assertTrue(next(iter(client.db)).endswith('/result.json'))

if __name__ == '__main__': unittest.main()
