import hashlib
import json
import sys
import unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'/'processing'))
import cotizaciones_gcs_f8_io as io
from test_cotizaciones_gcs_f8_io import make_case

class Tests(unittest.TestCase):
    def test_payloads_pin_entregados_sin_otra_lectura_por_spark(self):
        client, params = make_case()
        _, docs = io.verify_context(client, **params, return_payloads=True)
        self.assertEqual(len(docs),1)
        self.assertEqual(docs[0][0],params['bronze_inputs'][0])
        self.assertIn(b'Resultado',docs[0][1])
        bucket, name=io.split_uri(docs[0][0])
        client.blobs[(bucket,name)]._data=b'CAMBIO POST PREFLIGHT'
        self.assertNotIn(b'CAMBIO POST PREFLIGHT',docs[0][1])
    def test_archivo_pinned_rechaza_cambio_previo(self):
        client,p=make_case()
        bucket,name=io.split_uri(p['bronze_inputs'][0])
        client.blobs[(bucket,name)]._data=b'CAMBIO'
        with self.assertRaisesRegex(ValueError,'SHA-256'):
            io.verify_context(client, **p, return_payloads=True)
    def test_limite_por_archivo_antes_de_descarga(self):
        client,p=make_case()
        bucket,name=io.split_uri(p['bronze_manifest_uri'])
        manifest=json.loads(client.blobs[(bucket,name)]._data)
        manifest['files'][0]['size_bytes']=25*1024*1024+1
        raw=json.dumps(manifest,sort_keys=True).encode()
        client.blobs[(bucket,name)]._data=raw
        p['bronze_manifest_sha256']=hashlib.sha256(raw).hexdigest()
        with self.assertRaisesRegex(ValueError,'25 MiB'):
            io.verify_context(client, **p, return_payloads=True)
    def test_misma_respuesta_preflight_legado(self):
        client,p=make_case()
        r=io.verify_context(client, **p)
        self.assertIsInstance(r,dict)
        self.assertFalse(r['publicacion'])

if __name__=='__main__':unittest.main()
