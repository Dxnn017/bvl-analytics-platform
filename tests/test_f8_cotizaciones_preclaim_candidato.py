import copy
import hashlib
import json
import sys
import unittest
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts' / 'processing'))
import f8_cotizaciones_workflows_contrato as c
import f8_cotizaciones_preclaim_candidato as s
from test_f8_cotizaciones_workflows_contrato import case


def j(raw):
    return json.dumps(raw, sort_keys=True).encode('utf-8')


class Blob:
    def __init__(self, name, raw, generation):
        self.name, self.raw, self.generation = name, raw, int(generation)
    def reload(self, retry=None):
        pass
    def download_as_bytes(self, *, if_generation_match, retry=None):
        if int(if_generation_match) != self.generation:
            raise ValueError('Generacion inconsistente')
        return self.raw


class Bucket:
    def __init__(self, bucket, client):
        self.bucket, self.client = bucket, client
    def blob(self, name, generation=None):
        return self.client.data[(self.bucket, name)]
    def copy_blob(self, source, destination_bucket, new_name=None, **kwargs):
        if kwargs.get('if_generation_match') != 0:
            raise ValueError('Overwrite prohibido')
        if kwargs.get('source_generation') != source.generation or kwargs.get('if_source_generation_match') != source.generation:
            raise ValueError('Source unpinned')
        k = (destination_bucket.bucket, new_name)
        if k in self.client.data:
            raise ValueError('Destino ya existe')
        out = Blob(new_name, source.raw, 400)
        self.client.data[k] = out
        return out


class Client:
    def __init__(self):
        self.data = {}
    def add(self, uri, raw, generation):
        b, p = s.split_uri(uri)
        self.data[(b, p)] = Blob(p, raw, generation)
    def bucket(self, name):
        return Bucket(name, self)
    def list_blobs(self, bucket, *, prefix):
        for (b,p), blob in self.data.items():
            if b == bucket and p.startswith(prefix):
                blob.size = len(blob.raw)
                yield blob


def fixture():
    x = case()
    client = Client()
    x['silver']['manifest_uri'] = ('gs://bvl26-control-7f3a9c/manifests/silver/mercado_diario/'
                                  'cotizaciones/version_id=' + x['silver']['version'] + '/manifest.json')
    file_uri = x['silver']['version_uri'] + 'anio=2026/mes=11/part-00001.parquet'
    content = b'PAR1-FAKE-PARQUET-BYTES'
    manifest = {
        'schema_version':'BVL-SILVER-INTERNAL-MANIFEST-v1',
        'status':'SILVER_INTERNAL_PUBLISHED', 'quality_approved':True,
        'project_id':'bvl-analytics-2026', 'dataset':'smv/cotizaciones',
        'product':'mercado_diario/cotizaciones', 'run_id':'run-historico-001',
        'attempt_id':'attempt-historico-001','version_id':x['silver']['version'],
        'version_prefix':x['silver']['version_uri'], 'files_count':1,
        'records_count':2, 'bytes_total':len(content),
        'files': [{'uri': file_uri, 'generation': 101, 'sha256': hashlib.sha256(content).hexdigest(),
                   'size_bytes':len(content), 'rows':2}]}
    manraw = j(manifest)
    x['silver']['manifest_sha256'] = hashlib.sha256(manraw).hexdigest()
    registry = {
        'schema_version':'BVL-SILVER-INTERNAL-REGISTRY-v1',
        'status':'SILVER_CURRENT_INTERNAL','quality_approved':True,
        'project_id':'bvl-analytics-2026','dataset':'smv/cotizaciones',
        'product':'mercado_diario/cotizaciones',
        'run_id':'run-historico-001','attempt_id':'attempt-historico-001',
        'version_id':x['silver']['version'], 'version_prefix':x['silver']['version_uri'],
        'manifest_uri':x['silver']['manifest_uri'],
        'manifest_generation':str(x['silver']['manifest_generation']),
        'manifest_sha256':x['silver']['manifest_sha256'],
        'files_count':1,'records_count':2,'bytes_total':len(content)
    }
    regraw = j(registry)
    x['silver']['registry_sha256'] = hashlib.sha256(regraw).hexdigest()
    client.add(file_uri, content, 101)
    client.add(x['silver']['manifest_uri'], manraw, int(x['silver']['manifest_generation']))
    client.add(x['silver']['registry_uri'], regraw, int(x['silver']['registry_generation']))
    return client, x, file_uri


class Tests(unittest.TestCase):
    def test_no_verificador_quality_bloquea(self):
        cl,x,_=fixture()
        with self.assertRaises(s.PreclaimNoRatificado): s.verify_silver_and_quality(cl,x)
    def test_verificacion_simulada_crea_capacidad(self):
        cl,x,_=fixture()
        cert=s.verify_silver_and_quality(cl,x,quality_verifier=lambda *args:True)
        self.assertEqual(len(cert.inventory),1)
    def test_firma_rechazada_bloquea(self):
        cl,x,_=fixture()
        with self.assertRaises(s.PreclaimNoRatificado):s.verify_silver_and_quality(cl,x,quality_verifier=lambda *args:False)
    def test_sha_registro_erroneo(self):
        cl,x,_=fixture();x['silver']['registry_sha256']='0'*64
        with self.assertRaises(ValueError):s.verify_silver_and_quality(cl,x,quality_verifier=lambda *args:True)
    def test_sha_manifest_erroneo(self):
        cl,x,_=fixture();x['silver']['manifest_sha256']='0'*64
        with self.assertRaises(ValueError):s.verify_silver_and_quality(cl,x,quality_verifier=lambda *args:True)
    def test_parquet_alterado(self):
        cl,x,uri=fixture();b,p=s.split_uri(uri);cl.data[(b,p)].raw=b'ALTERADO'
        with self.assertRaises(ValueError):s.verify_silver_and_quality(cl,x,quality_verifier=lambda *args:True)
    def test_copia_pinned_create_only(self):
        cl,x,_=fixture();cert=s.verify_silver_and_quality(cl,x,quality_verifier=lambda *args:True)
        output=s.snapshot_silver_create_only(cl,cert)
        self.assertEqual(output,x['stage_uri']+'input_silver/')
        with self.assertRaises(ValueError):s.snapshot_silver_create_only(cl,cert)
    def test_copia_sin_capacidad(self):
        cl,_,_=fixture()
        with self.assertRaises(s.PreclaimNoRatificado):s.snapshot_silver_create_only(cl,object())
    def test_ruta_version_modificada_bloqueada(self):
        cl,x,_=fixture();x['silver']['version_uri']=x['stage_uri']
        with self.assertRaises(ValueError):s.verify_silver_and_quality(cl,x,quality_verifier=lambda *args:True)
    def test_referencia_manifest_distinta(self):
        cl,x,_=fixture();x['silver']['manifest_generation']=1795763394930693
        with self.assertRaises(ValueError):s.verify_silver_and_quality(cl,x,quality_verifier=lambda *args:True)

if __name__=='__main__':unittest.main()

from dataclasses import replace
class ExpirationAndReferenceTests(unittest.TestCase):
    def test_caducidad_impide_snapshot(self):
        cl, x, _ = fixture()
        cert = s.verify_silver_and_quality(cl, x, quality_verifier=lambda *args: True)
        cert = replace(cert, expires_at_utc='2000-01-01T00:00:00Z')
        with self.assertRaisesRegex(s.PreclaimNoRatificado, 'VENCIDA'):
            s.snapshot_silver_create_only(cl, cert, x)
    def test_registro_modificado_impide_escritura(self):
        cl, x, _ = fixture()
        cert = s.verify_silver_and_quality(cl, x, quality_verifier=lambda *args: True)
        b, name = s.split_uri(x['silver']['registry_uri'])
        cl.data[(b,name)].raw = b'{}'
        with self.assertRaisesRegex(ValueError, 'SHA-256'):
            s.snapshot_silver_create_only(cl, cert, x)
