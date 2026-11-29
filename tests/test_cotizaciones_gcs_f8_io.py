import hashlib
import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts' / 'processing'))
import cotizaciones_gcs_f8_io as io

RUN = 'bvl-f8-20261128-demo-001'
BR = f'gs://{io.BRONZE}/smv/cotizaciones/run_id={RUN}/cotizaciones.json'
MU = f'gs://{io.CONTROL}/manifests/bronze/smv/cotizaciones/run_id={RUN}/manifest.json'
CURRENT = f'gs://{io.SILVER}/versions/prueba/mercado_diario/cotizaciones'
STAGE = f'gs://{io.SILVER}/staging/f8/run_id={RUN}'


class FakeBlob:
    def __init__(self, name, data, generation='17'):
        self.name, self._data = name, data
        self.generation, self.size, self.crc32c = generation, len(data), 'abc'
    def reload(self, retry=None):
        return None
    def download_as_bytes(self, *, if_generation_match, retry=None):
        assert str(if_generation_match) == str(self.generation)
        return self._data


class FakeBucket:
    def __init__(self, blobs):
        self.blobs = blobs
    def blob(self, key, generation=None):
        return self.blobs[key]


class FakeClient:
    def __init__(self, data):
        self.blobs = {}
        for uri, (payload, gen) in data.items():
            bucket, name = io.split_uri(uri)
            self.blobs[(bucket, name)] = FakeBlob(name, payload, gen)
    def bucket(self, bucket):
        return FakeBucket({k: value for (b, k), value in self.blobs.items() if b == bucket})
    def list_blobs(self, bucket, prefix):
        return [v for (b, name), v in self.blobs.items() if b == bucket and name.startswith(prefix)]


def make_case():
    payload = b'{"Resultado": [{"FechaCotizacion": "28/11/2026"}]}'
    file_sha = hashlib.sha256(payload).hexdigest()
    manifest = {
        'run_id': RUN, 'dataset': 'smv/cotizaciones', 'status': 'BRONZE_COMPLETADO',
        'quality_approved': True, 'silver_consumption_allowed': True,
        'files': [{'uri': BR, 'generation': '17', 'size_bytes': len(payload), 'sha256': file_sha}]
    }
    raw = json.dumps(manifest, sort_keys=True).encode()
    manifest_sha = hashlib.sha256(raw).hexdigest()
    data = {BR: (payload, '17'), MU: (raw, '25')}
    kwargs = dict(run_id=RUN, bronze_inputs=[BR], bronze_manifest_uri=MU,
                  bronze_manifest_generation='25', bronze_manifest_sha256=manifest_sha,
                  silver_current=CURRENT, stage_root=STAGE)
    return FakeClient(data), kwargs


class TestIO(unittest.TestCase):
    def test_preflight_valido_sin_escrituras(self):
        client, kwargs = make_case()
        r = io.verify_context(client, **kwargs)
        self.assertEqual(r['estado'], 'ENTRADAS_GCS_VERIFICADAS_STAGING_NO_AUTORIZADO')
        self.assertEqual(r['archivos'], 1)
        self.assertFalse(r['publicacion'])
    def test_sha_manifest_no_coincide(self):
        client, kwargs = make_case()
        kwargs['bronze_manifest_sha256'] = '0' * 64
        with self.assertRaisesRegex(ValueError, 'SHA-256 no coincide'):
            io.verify_context(client, **kwargs)
    def test_generacion_manifest_no_coincide(self):
        client, kwargs = make_case()
        kwargs['bronze_manifest_generation'] = '26'
        with self.assertRaisesRegex(ValueError, 'Generacion actual cambio'):
            io.verify_context(client, **kwargs)
    def test_run_id_distinto(self):
        client, kwargs = make_case()
        kwargs['run_id'] = 'bvl-f8-otro-002'
        with self.assertRaises(ValueError):
            io.verify_context(client, **kwargs)
    def test_landing_no_es_bronze_oficial(self):
        client, kwargs = make_case()
        kwargs['bronze_inputs'] = [BR.replace('/smv/', '/landing/smv/')]
        with self.assertRaises(ValueError):
            io.verify_context(client, **kwargs)
    def test_staging_fuera_de_run(self):
        client, kwargs = make_case()
        kwargs['stage_root'] = f'gs://{io.SILVER}/staging/f8'
        with self.assertRaises(ValueError):
            io.verify_context(client, **kwargs)
    def test_inventario_extra(self):
        client, kwargs = make_case()
        kwargs['bronze_inputs'] = [BR, BR]
        with self.assertRaises(ValueError):
            io.verify_context(client, **kwargs)
    def test_json_duplicado_rechazado(self):
        with self.assertRaisesRegex(ValueError, 'Clave JSON duplicada'):
            io.strict_document(b'{"run_id":"a","run_id":"b"}')
    def test_fingerprint_detecta_cambio_generacion(self):
        client, _ = make_case()
        uri = f'gs://{io.BRONZE}/smv/cotizaciones/run_id={RUN}'
        a = io.fingerprint_prefix(client, uri)
        client.blobs[(io.BRONZE, BR.split('.json')[0].split(f'{io.BRONZE}/')[1] + '.json')].generation = '18'
        b = io.fingerprint_prefix(client, uri)
        self.assertNotEqual(a, b)
    def test_prefijo_no_existe(self):
        client, _ = make_case()
        self.assertFalse(io.exists_prefix(client, f'gs://{io.SILVER}/staging/f8/run_id={RUN}'))

if __name__ == '__main__':
    unittest.main()

# Caso adicional de seguridad F8: el histórico Bronze aprobado no equivale a
# autorización para consumirlo en un lote recurrente Silver.
class TestBronzeConsumptionGate(unittest.TestCase):
    def test_bronze_sin_permiso_explicito_no_pasa(self):
        client, kw = make_case()
        bucket, name = io.split_uri(kw['bronze_manifest_uri'])
        blob = client.blobs[(bucket, name)]
        record = json.loads(blob._data)
        record['silver_consumption_allowed'] = False
        blob._data = json.dumps(record, sort_keys=True).encode('utf-8')
        kw['bronze_manifest_sha256'] = hashlib.sha256(blob._data).hexdigest()
        with self.assertRaisesRegex(ValueError, 'no habilito consumo'):
            io.verify_context(client, **kw)
