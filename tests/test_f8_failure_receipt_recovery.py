"""Fallos postclaim: offline, sin GCP ni permisos. No borra ni reintenta."""
import hashlib
import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts.processing import f8_cotizaciones_resultado_gcs as receipts

RUN = 'bvl-cotizaciones-20261127-caaf78e014-20261129T070055Z'
ATTEMPT = 'bvl-f8-test-recovery-01'
AUDIT, STAGE = receipts.expected_paths(RUN, ATTEMPT)
CURRENT = ('gs://bvl26-silver-7f3a9c/versions/mercado_diario/cotizaciones/'
           'version=v01-bvl-bronze-inicial-20261125-001-cotizaciones-4cd3944afbbf413e/')


class FakeStorage:
    def __init__(self):
        self.content = {}
        self.calls = []

    def bucket(self, name):
        storage = self
        class Bucket:
            def blob(self, path, generation=None):
                class Blob:
                    def __init__(self):
                        self.generation = str(storage.content[path][1]) if path in storage.content else None
                    def upload_from_string(self, content, *, content_type, if_generation_match, retry):
                        storage.calls.append(('upload', path, if_generation_match, retry))
                        if path in storage.content or if_generation_match != 0 or retry is not None:
                            raise RuntimeError('YA_EXISTE_NO_OVERWRITE')
                        storage.content[path] = (content, 999)
                        self.generation = '999'
                    def reload(self, retry=None):
                        self.generation = (str(storage.content[path][1])
                                           if path in storage.content else None)
                    def download_as_bytes(self, *, if_generation_match, retry=None):
                        content, gen = storage.content[path]
                        assert str(gen) == str(if_generation_match)
                        return content
                return Blob()
        return Bucket()


class FailureRecovery(unittest.TestCase):
    def payload(self):
        return dict(run_id=RUN, attempt_id=ATTEMPT, audit_prefix=AUDIT,
                    stage_uri=STAGE, current=CURRENT, dataset='bvl/cotizaciones',
                    error=RuntimeError('UNRESOLVED_COLUMN fecha_registro'))

    def test_recibo_es_distinto_de_resultado_y_sin_liberacion(self):
        client = FakeStorage()
        receipt = receipts.persist_failure(client, **self.payload())
        self.assertEqual(receipt['estado'], 'FALLO')
        self.assertTrue(receipt['audit_uri'].endswith('/failure.json'))
        self.assertNotIn('/result.json', receipt['audit_uri'])
        self.assertEqual(len(client.calls), 1)
        self.assertEqual(client.calls[0][-2:], (0, None))
        self.assertTrue(receipt['requiere_conciliacion_quality'])
        self.assertTrue(all('active.json' not in path and 'claim.json' not in path
                            for path in client.content))
        raw = next(iter(client.content.values()))[0]
        obj = json.loads(raw)
        self.assertFalse(obj['publicado'])
        self.assertFalse(obj['cleanup_automatico'])
        self.assertEqual(obj['retries_automaticos'], 0)
        self.assertEqual(hashlib.sha256(raw).hexdigest(), receipt['audit_sha256'])

    def test_repeticion_no_sobrescribe_recibo(self):
        client = FakeStorage()
        receipts.persist_failure(client, **self.payload())
        before = dict(client.content)
        with self.assertRaisesRegex(RuntimeError, 'NO_OVERWRITE'):
            receipts.persist_failure(client, **self.payload())
        self.assertEqual(client.content, before)

    def test_no_acepta_prefijo_de_otro_intento(self):
        params = self.payload()
        params['audit_prefix'] = AUDIT.replace(ATTEMPT, 'attempt-distinto')
        with self.assertRaises(receipts.ResultadoNoAcreditado):
            receipts.serialize_failure(**params)


if __name__ == '__main__':
    unittest.main()
