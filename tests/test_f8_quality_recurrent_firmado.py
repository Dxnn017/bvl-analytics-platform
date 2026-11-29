"""Pruebas locales ECDSA P256 con claves temporales. No utiliza KMS ni GCP."""
import copy
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import sys
import unittest

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts' / 'processing'))
import f8_quality_verifier as v
import f8_cotizaciones_workflows_contrato as w
from test_f8_cotizaciones_workflows_contrato import case

NOW = datetime(2026, 11, 29, 0, 0, tzinfo=timezone.utc)


def fixture():
    c = case()
    c['event_id'] = 'evento-f8-0001'
    c['release'] = {'commit':'25c0f2f6a06490c31a8175fb14d64cc94cdb8d26',
                    'manifest_uri':f'gs://{w.CONTROL}/releases/f8/cotizaciones/release.json',
                    'generation':'101', 'sha256':'d'*64}
    base=(f'gs://{w.CONTROL}/authorizations/recurrent/silver/cotizaciones/'
          f'run_id={c["run_id"]}/attempt_id={c["attempt_id"]}/')
    c['quality_authorization']={
       'uri':base+'authorization.json', 'generation':'301','sha256':'a'*64,
       'signature_uri':base+'authorization.sig','signature_generation':'302',
       'signature_sha256':'b'*64}
    c['quality_context'] = {'uri':f'gs://{w.CONTROL}/events/approved/f8-evento-001.json',
                            'generation':'201','sha256':'f'*64}
    refs = lambda v: {'uri':v['uri'],'generation':v['generation'],'sha256':v['sha256']}
    scope = {
      'project':'bvl-analytics-2026','region':'southamerica-west1','dataset':'smv/cotizaciones',
      'service_account':w.SA,'event_id':c['event_id'],'run_id':c['run_id'],
      'attempt_id':c['attempt_id'],'ingestion_date':c['ingestion_date'],
      'release': copy.deepcopy(c['release']),
      'bronze_manifest':{'uri':c['bronze']['manifest_uri'], 'generation':c['bronze']['manifest_generation'], 'sha256':c['bronze']['manifest_sha256']},
      'silver_registry':{'uri':c['silver']['registry_uri'], 'generation':c['silver']['registry_generation'], 'sha256':c['silver']['registry_sha256']},
      'silver_manifest':{'uri':c['silver']['manifest_uri'], 'generation':c['silver']['manifest_generation'], 'sha256':c['silver']['manifest_sha256']},
      'silver_version':c['silver']['version'],'silver_version_uri':c['silver']['version_uri'],
      'stage_uri':c['stage_uri'],'audit_prefix':c['audit_prefix'],
      'automatic_retries':0, 'publication_allowed':False,
      'corrections_allowed':False,'delete_allowed':False
    }
    doc={'schema_version':v.SCHEMA,'purpose':'RECURRENT_PROCESSING','phase':'SILVER_STAGING',
         'authorization_id':'quality-f8-a0001',
         'not_before_utc':'2026-11-28T23:55:00Z',
         'expires_at_utc':'2026-11-29T00:20:00Z', 'scope':scope}
    k = ec.generate_private_key(ec.SECP256R1())
    pem = k.public_key().public_bytes(serialization.Encoding.PEM,
                                     serialization.PublicFormat.SubjectPublicKeyInfo)
    pin=hashlib.sha256(pem).hexdigest()
    return c,doc,k,pem,pin


def signed(doc, key):
    raw=json.dumps(doc, sort_keys=True, separators=(',',':'), allow_nan=False).encode()
    return raw, key.sign(raw, ec.ECDSA(hashes.SHA256()))


class FakeBlob:
    def __init__(self, store, key):
        self.store, self.key = store, key
        self.generation = store.get(key, (None,None))[0]
    def upload_from_string(self, raw, *, content_type, if_generation_match, retry):
        if self.key in self.store or if_generation_match != 0 or retry is not None:
            raise ValueError('Reserva duplicada o sin condicion')
        self.generation = 222
        self.store[self.key] = (222, raw)
    def reload(self, retry=None):
        self.generation=self.store[self.key][0]
    def download_as_bytes(self, *, if_generation_match, retry=None):
        gen, raw=self.store[self.key]
        if int(if_generation_match)!=gen:
            raise ValueError('Generación cambiada')
        return raw

class FakeBucket:
    def __init__(self, name, store):
        self.name,self.store=name,store
    def blob(self,key,generation=None):
        return FakeBlob(self.store,(self.name,key))

class FakeClient:
    def __init__(self):self.store={}
    def bucket(self,name):return FakeBucket(name,self.store)

class QualityCryptography(unittest.TestCase):
    def run_check(self, mutate=None):
        c,d,k,pem,pin=fixture()
        if mutate:mutate(c,d)
        raw,sig=signed(d,k)
        return v.verify_signed_claims(raw,sig,pem,c,trusted_pem_sha256=pin,now=NOW)
    def test_firma_y_alcance_aprobados_en_simulacion(self):
        self.assertEqual(self.run_check()['phase'], 'SILVER_STAGING')
    def test_firma_corrupta(self):
        c,d,k,pem,pin=fixture();raw,sig=signed(d,k)
        with self.assertRaisesRegex(ValueError,'Firma'):
            v.verify_signed_claims(raw+b' ',sig,pem,c,trusted_pem_sha256=pin,now=NOW)
    def test_clave_distinta(self):
        c,d,k,pem,pin=fixture();raw,sig=signed(d,k)
        with self.assertRaisesRegex(ValueError,'Huella'):
            v.verify_signed_claims(raw,sig,pem,c,trusted_pem_sha256='0'*64,now=NOW)
    def test_rechaza_campo_extra(self):
        with self.assertRaisesRegex(ValueError,'campos'):
            self.run_check(lambda c,d: d.update(extra='no'))
    def test_rechaza_scope_extra(self):
        with self.assertRaisesRegex(ValueError,'campos'):
            self.run_check(lambda c,d: d['scope'].update(delete_everything=True))
    def test_rechaza_otro_run(self):
        with self.assertRaisesRegex(ValueError,'run_id'):
            self.run_check(lambda c,d: d['scope'].update(run_id='otro-run-2026'))
    def test_rechaza_otra_fecha(self):
        with self.assertRaisesRegex(ValueError,'ingestion_date'):
            self.run_check(lambda c,d: d['scope'].update(ingestion_date='2026-11-27'))
    def test_rechaza_otro_recurso_silver(self):
        with self.assertRaisesRegex(ValueError,'referencia distinta'):
            self.run_check(lambda c,d: d['scope']['silver_registry'].update(sha256='1'*64))
    def test_rechaza_cambio_release(self):
        with self.assertRaisesRegex(ValueError,'Commit'):
            self.run_check(lambda c,d: d['scope']['release'].update(commit='0'*40))
    def test_rechaza_publicacion(self):
        with self.assertRaisesRegex(ValueError,'Prohibiciones'):
            self.run_check(lambda c,d: d['scope'].update(publication_allowed=True))
    def test_rechaza_reintento_automatico(self):
        with self.assertRaisesRegex(ValueError,'Prohibiciones'):
            self.run_check(lambda c,d: d['scope'].update(automatic_retries=1))
    def test_vencimiento(self):
        c,d,k,pem,pin=fixture();raw,sig=signed(d,k)
        with self.assertRaisesRegex(ValueError,'vigencia'):
            v.verify_signed_claims(raw,sig,pem,c,trusted_pem_sha256=pin,
                                   now=NOW+timedelta(hours=1))
    def test_duracion_mayor_1800(self):
        with self.assertRaisesRegex(ValueError,'vigencia'):
            self.run_check(lambda c,d: d.update(expires_at_utc='2026-11-29T01:00:00Z'))
    def test_firma_json_duplicado(self):
        c,d,k,pem,pin=fixture()
        raw,sig=signed(d,k)
        dup=raw.replace(b'"purpose":"RECURRENT_PROCESSING"',
                        b'"purpose":"RECURRENT_PROCESSING","purpose":"RECURRENT_PROCESSING"')
        sig=k.sign(dup,ec.ECDSA(hashes.SHA256()))
        with self.assertRaisesRegex(ValueError,'duplicada'):
            v.verify_signed_claims(dup,sig,pem,c,trusted_pem_sha256=pin,now=NOW)
    def test_reserva_create_only_e_impide_reuso(self):
        c,d,k,pem,pin=fixture();raw,sig=signed(d,k);cl=FakeClient()
        a=v.authorize_and_reserve(cl,c,signed_raw=raw,signature=sig,pem=pem,trusted_sha=pin,now=NOW)
        self.assertTrue(a['reservation_uri'].endswith('run_id='+c['run_id']+'/attempt_id='+c['attempt_id']+'/claim.json'))
        self.assertTrue(a['active_lock_uri'].endswith('run_id='+c['run_id']+'/active.json'))
        with self.assertRaisesRegex(ValueError,'duplicada'):
            v.authorize_and_reserve(cl,c,signed_raw=raw,signature=sig,pem=pem,trusted_sha=pin,now=NOW)
    def test_trust_de_quality_sigue_no_ratificado(self):
        # Sin acceso GCP: el guard de producción debe bloquear antes de KMS.
        c,_,_,_,_=fixture()
        with self.assertRaisesRegex(ValueError,'NO_RATIFICADO'):
            v.verify_f8_recurrent_authorization(FakeClient(),c,b'{}',b'{}',b'{}')
    def test_contexto_gcs_de_workflows_referencia_quality(self):
        c,_,_,_,_=fixture()
        p=w.plan(c)
        self.assertIn('--quality-signature-uri',p['job_args_candidate'])
        self.assertIn('--silver-manifest-sha256',p['job_args_candidate'])
        self.assertFalse(p['ready_for_cloud'])
    def test_quality_uri_fuera_intento(self):
        c,_,_,_,_=fixture()
        c['quality_authorization']['uri']+='-otro'
        with self.assertRaises(w.InvalidContext):w.validate(c)

if __name__ == '__main__':unittest.main()
