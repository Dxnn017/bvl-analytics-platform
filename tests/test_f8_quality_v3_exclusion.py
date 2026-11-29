"""Pruebas V3 offline. Ningún test accede a GCP ni autoriza producción."""
from datetime import datetime
from pathlib import Path
import copy
import json
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts' / 'processing'))
from test_f8_quality_recurrent_firmado import fixture, signed, NOW
import f8_quality_verifier as quality
import f8_cotizaciones_workflows_contrato as workflow
from test_f8_quality_recurrent_firmado import FakeClient, FakeBucket, FakeBlob


class FaultyBlob(FakeBlob):
    def upload_from_string(self, raw, *, content_type, if_generation_match, retry):
        # Simula interrupción después de crear el active.json.
        if self.key[1].endswith('claim.json'):
            raise TimeoutError('Escritura claim no confirmada')
        super().upload_from_string(raw, content_type=content_type,
                                   if_generation_match=if_generation_match, retry=retry)


class FaultyBucket(FakeBucket):
    def blob(self, key, generation=None):
        return FaultyBlob(self.store, (self.name, key))


class FaultyClient(FakeClient):
    def bucket(self, name):
        return FaultyBucket(name, self.store)


class TestV3Exclusion(unittest.TestCase):
    def inputs(self):
        c, doc, key, pem, pin = fixture()
        raw, sig = signed(doc, key)
        return c, raw, sig, pem, pin

    def reserve(self, client, c, raw, sig, pem, pin):
        return quality.authorize_and_reserve(client, c, signed_raw=raw,
                                            signature=sig, pem=pem,
                                            trusted_sha=pin, now=NOW)

    def test_01_crea_active_y_claim_diferentes(self):
        c,raw,sig,pem,pin = self.inputs()
        client = FakeClient()
        x = self.reserve(client,c,raw,sig,pem,pin)
        self.assertEqual(len(client.store), 2)
        self.assertIn('/active.json', x['active_lock_uri'])
        self.assertIn('/claim.json', x['reservation_uri'])
        keys = [key[1] for key in client.store]
        self.assertTrue(any(k.endswith('/active.json') for k in keys))
        self.assertTrue(any(k.endswith('/claim.json') for k in keys))

    def test_02_mismo_run_otro_attempt_bloqueado(self):
        c,raw,sig,pem,pin = self.inputs()
        client = FakeClient()
        self.reserve(client,c,raw,sig,pem,pin)
        d = copy.deepcopy(c)
        d['attempt_id'] = 'attempt-0002'
        doc = json.loads(raw)
        doc['scope']['attempt_id'] = d['attempt_id']
        from cryptography.hazmat.primitives import serialization, hashes
        from cryptography.hazmat.primitives.asymmetric import ec
        # Firma temporal nueva sobre la autorización del segundo intento.
        key = ec.generate_private_key(ec.SECP256R1())
        public = key.public_key().public_bytes(serialization.Encoding.PEM,
                          serialization.PublicFormat.SubjectPublicKeyInfo)
        import hashlib
        second_raw, second_sig = signed(doc, key)
        with self.assertRaisesRegex(ValueError,'duplicada'):
            self.reserve(client,d,second_raw,second_sig,public,hashlib.sha256(public).hexdigest())
        self.assertEqual(len(client.store), 2)

    def test_03_mismo_attempt_repetido_bloqueado(self):
        c,raw,sig,pem,pin=self.inputs()
        client=FakeClient()
        self.reserve(client,c,raw,sig,pem,pin)
        with self.assertRaisesRegex(ValueError,'duplicada'):
            self.reserve(client,c,raw,sig,pem,pin)

    def test_04_firma_invalida_no_crea_lock(self):
        c,raw,sig,pem,pin=self.inputs()
        client=FakeClient()
        with self.assertRaises(ValueError):
            self.reserve(client,c,raw+b' ',sig,pem,pin)
        self.assertEqual(len(client.store),0)

    def test_05_expiracion_no_crea_lock(self):
        c,raw,sig,pem,pin=self.inputs()
        client=FakeClient()
        with self.assertRaisesRegex(ValueError,'vigencia'):
            quality.authorize_and_reserve(client,c,signed_raw=raw,signature=sig,pem=pem,
                 trusted_sha=pin,now=datetime(2026,11,29,2,0,tzinfo=NOW.tzinfo))
        self.assertEqual(len(client.store),0)

    def test_06_fallo_parcial_deja_active_sin_claim(self):
        c,raw,sig,pem,pin=self.inputs()
        client=FaultyClient()
        with self.assertRaises(TimeoutError):
            self.reserve(client,c,raw,sig,pem,pin)
        self.assertEqual(len(client.store),1)
        self.assertTrue(next(iter(client.store))[1].endswith('/active.json'))
        # El mismo intento sigue bloqueado; no se libera automáticamente.
        with self.assertRaisesRegex(ValueError,'duplicada'):
            self.reserve(client,c,raw,sig,pem,pin)

    def test_07_bindings_exactos_en_ambos_archivos(self):
        c,raw,sig,pem,pin=self.inputs()
        client=FakeClient()
        self.reserve(client,c,raw,sig,pem,pin)
        a,b=(json.loads(blob[1]) for blob in client.store.values())
        for item in (a,b):
            for k in ('authorization_id','authorization_sha256','event_id','run_id',
                      'attempt_id','release_commit','created_at_utc'):
                self.assertIn(k,item)
            self.assertEqual(item['run_id'],c['run_id'])
            self.assertEqual(item['attempt_id'],c['attempt_id'])

    def test_08_workflows_devuelve_exclusion_v3(self):
        c,raw,sig,pem,pin=self.inputs()
        plan=workflow.plan(c)
        self.assertEqual(plan['exclusion_contract'],'BVL-F8-EXCLUSION-CONTRACT-v3')
        self.assertTrue(plan['active_lock_v3_uri'].endswith('/active.json'))
        self.assertTrue(plan['persistent_claim_v3_uri'].endswith('/claim.json'))
        self.assertNotIn('reservation_v2_uri',plan)
        self.assertFalse(plan['ready_for_cloud'])
        self.assertFalse(plan['publication_allowed'])

    def test_09_firma_quality_legacy_no_desbloquea(self):
        c,raw,sig,pem,pin=self.inputs()
        with self.assertRaisesRegex(ValueError,'NO_RATIFICADO'):
            quality.verify_f8_recurrent_authorization(FakeClient(),c,b'{}',b'{}',b'{}')

    def test_10_lock_bloquea_reautorizacion_mismo_lote(self):
        c,raw,sig,pem,pin=self.inputs()
        client=FakeClient()
        self.reserve(client,c,raw,sig,pem,pin)
        doc=json.loads(raw)
        doc['authorization_id']='quality-f8-b0002'
        # Misma clave temporal: firmada y válida, pero no puede duplicar lote.
        from cryptography.hazmat.primitives.asymmetric import ec
        from cryptography.hazmat.primitives import hashes
        # Usar una nueva clave temporal acreditada para probar bloqueo por lote.
        key=ec.generate_private_key(ec.SECP256R1())
        from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
        pub=key.public_key().public_bytes(Encoding.PEM,PublicFormat.SubjectPublicKeyInfo)
        import hashlib
        doc['scope']['attempt_id']='attempt-0003'
        ctx=copy.deepcopy(c)
        ctx['attempt_id']='attempt-0003'
        raw2,sig2=signed(doc,key)
        with self.assertRaisesRegex(ValueError,'duplicada'):
            self.reserve(client,ctx,raw2,sig2,pub,hashlib.sha256(pub).hexdigest())

if __name__ == '__main__':
    unittest.main()
