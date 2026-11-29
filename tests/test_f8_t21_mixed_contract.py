"""Pruebas nuevas, offline, sin IAM ni firma productiva KMS.

Ejecutar con PYTHONPATH=. python -m unittest ...
Opcional: BVL_T21_CANDIDATE_DIR carpeta con T21 extraido.
"""
import copy
import hashlib
import json
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/'scripts'/'processing'))
import f8_silver_mixed_contract as c
import f8_silver_provenance_v2 as provenance
import f8_cotizaciones_preclaim_candidato as preclaim


def ref(uri, raw=b'test'):
    return {'uri':uri, 'generation':'1001', 'sha256':hashlib.sha256(raw).hexdigest(),
            'size_bytes':len(raw)}


def fixture_published(*, gold=False):
    version = 'v02-silver-cotizaciones-mixto-quality-aprobado'
    prefix = ('gs://bvl26-silver-7f3a9c/versions/mercado_diario/cotizaciones/'
              'version='+version+'/')
    man_uri = ('gs://bvl26-control-7f3a9c/manifests/silver/mercado_diario/cotizaciones/'
               'version_id='+version+'/manifest.json')
    signature_uri = man_uri.replace('/manifest.json', '/manifest.sig')
    approval_uri = man_uri.replace('/manifest.json','/approval.json')
    approval_sig_uri = man_uri.replace('/manifest.json','/approval.sig')
    first = 'anio=2025/mes=11/smv.parquet'
    second = 'anio=2026/mes=11/bvl.parquet'
    bronze_uri = ('gs://bvl26-control-7f3a9c/manifests/bronze/bvl/cotizaciones/'
                  'run_id=bvl-cotizaciones-20261127-test/manifest.json')
    refs = {'source_registry':ref(c.HISTORICAL_REGISTRY),
            'source_manifest':ref('gs://bvl26-control-7f3a9c/manifests/silver/historico/manifest.json'),
            'bronze_manifest':ref(bronze_uri)}
    man = {
        'schema_version': c.MANIFEST_SCHEMA,
        'status': 'SILVER_INTERNAL_PUBLISHED',
        'quality_approved':True, 'publication_scope':'INTERNAL_SILVER_ONLY',
        'project_id':'bvl-analytics-2026','product':c.PRODUCT,'dataset':c.PRODUCT,
        'source_datasets':list(c.SOURCE_DATASETS),
        'rows_by_source':{'SMV':83130,'BVL':56},
        'run_id':'bvl-cotizaciones-20261127-test',
        'attempt_id':'silver-bvl-test',
        'version_id': version, 'version_prefix':prefix,
        'previous_version_id':c.HISTORICAL_VERSION,
        'records_count':83186, 'files_count':2,'bytes_total':42,
        'gold_consumption_allowed':gold,
        'files':[{'relative_path':first,'origin':'SMV','rows':83130,'size_bytes':20,
                  'uri':prefix+first,'generation':'303','sha256':'a'*64},
                 {'relative_path':second,'origin':'BVL','rows':56,'size_bytes':22,
                  'uri':prefix+second,'generation':'304','sha256':'b'*64}],
        **refs,
        'approval':ref(approval_uri),'approval_signature':ref(approval_sig_uri),
        'quality_report':{'sha256':'c'*64},
    }
    man_raw = json.dumps(man, sort_keys=True, separators=(',',':')).encode()
    reg = {k:man[k] for k in ('schema_version','status','quality_approved','publication_scope',
                               'project_id','product','dataset','source_datasets','rows_by_source',
                               'run_id','attempt_id','version_id','version_prefix',
                               'previous_version_id','records_count','files_count','bytes_total',
                               'gold_consumption_allowed')}
    reg['schema_version']=c.REGISTRY_SCHEMA
    reg['status']='SILVER_CURRENT_INTERNAL'
    reg.update(refs)
    reg.update(manifest_uri=man_uri,manifest_generation='404',
               manifest_sha256=hashlib.sha256(man_raw).hexdigest(),
               manifest_signature=ref(signature_uri))
    approval = {
        'schema_version':provenance.APPROVAL_SCHEMA,
        'status':'QUALITY_APPROVED_FOR_INTERNAL_SILVER','quality_approved':True,
        'project_id':reg['project_id'],'product':reg['product'],
        'run_id':reg['run_id'],'attempt_id':reg['attempt_id'],
        'version_id':reg['version_id'], 'destination_prefix':prefix,
        'source_datasets':list(c.SOURCE_DATASETS),
        'rows_by_source':{'SMV':83130,'BVL':56},
        'previous_version_id':c.HISTORICAL_VERSION,
        'gold_consumption_allowed':gold,
        'overwrite_allowed':False,'delete_allowed':False,
        'automatic_retry_allowed':False,
        'records_count':83186,'files_count':2,'bytes_total':42,
        'quality_report_sha256':'c'*64,**refs
    }
    approval_raw = json.dumps(approval,sort_keys=True,separators=(',',':')).encode()
    key = ec.generate_private_key(ec.SECP256R1())
    pem = key.public_key().public_bytes(serialization.Encoding.PEM,
                                         serialization.PublicFormat.SubjectPublicKeyInfo)
    signature = key.sign(man_raw, ec.ECDSA(hashes.SHA256()))
    ap_signature = key.sign(approval_raw, ec.ECDSA(hashes.SHA256()))
    store = {signature_uri:signature, approval_uri:approval_raw,
             approval_sig_uri:ap_signature}
    reg['manifest_signature']=ref(signature_uri, signature)
    man['approval']=ref(approval_uri, approval_raw)
    man['approval_signature']=ref(approval_sig_uri, ap_signature)
    # Se firmó el manifest ANTES de fijar referencias a aprobación. En el
    # mundo real esos objetos son finales antes de firmar. Refirmar el resultado.
    man_raw = json.dumps(man,sort_keys=True,separators=(',',':')).encode()
    signature = key.sign(man_raw,ec.ECDSA(hashes.SHA256()))
    store[signature_uri]=signature
    reg['manifest_signature']=ref(signature_uri,signature)
    reg['manifest_sha256']=hashlib.sha256(man_raw).hexdigest()
    context = {'silver':{'version':version,'version_uri':prefix,
                         'manifest_uri':man_uri,'manifest_generation':'404',
                         'manifest_sha256':reg['manifest_sha256']}}
    return reg,man,approval,key,pem,store,context


class T21ContractOffline(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        where=os.getenv('BVL_T21_CANDIDATE_DIR')
        cls.bundle=Path(where) if where else None
        cls.candidate=None
        if cls.bundle and (cls.bundle/'candidato_publicacion_silver.json').is_file():
            cls.candidate=c.strict_json((cls.bundle/'candidato_publicacion_silver.json').read_bytes())

    def test_t21_61_parquet_hashes_and_source_counts(self):
        if self.candidate is None:
            self.skipTest('Proporcionar BVL_T21_CANDIDATE_DIR para prueba real')
        out=c.validate_t21_candidate(self.candidate,bundle_root=self.bundle)
        self.assertEqual(out['records_count'],83186)
        self.assertEqual(out['parquet_by_source'],{'SMV':60,'BVL':1})
        self.assertFalse(out['quality_publication_signature_verified'])

    def test_t21_no_puede_autorizar_publicacion(self):
        if self.candidate is None:self.skipTest('T21 no montado')
        mutated=copy.deepcopy(self.candidate);mutated['publication_allowed']=True
        with self.assertRaises(c.MixedContractError):c.validate_t21_candidate(mutated)

    def test_t21_rechaza_fuente_suplanta_smv(self):
        if self.candidate is None:self.skipTest('T21 no montado')
        mutated=copy.deepcopy(self.candidate);mutated['files'][-1]['origin']='SMV'
        with self.assertRaises(c.MixedContractError):c.validate_t21_candidate(mutated)

    def test_t21_rechaza_parquet_alterado(self):
        if self.candidate is None:self.skipTest('T21 no montado')
        mutated=copy.deepcopy(self.candidate);mutated['files'][-1]['sha256']='0'*64
        with self.assertRaises(c.MixedContractError):
            c.validate_t21_candidate(mutated,bundle_root=self.bundle)

    def test_future_mixed_pair_is_consistent_not_authorized(self):
        reg,man,*_=fixture_published(gold=False)
        result=c.validate_published_mixed_pair(reg,man)
        self.assertTrue(result['mixed'])
        self.assertFalse(result['gold_consumption_allowed'])

    def test_future_mixed_pair_rejects_wrong_origin_totals(self):
        reg,man,*_=fixture_published()
        man['files'][1]['origin']='SMV'
        with self.assertRaises(c.MixedContractError):c.validate_published_mixed_pair(reg,man)

    def test_future_mixed_pair_rejects_false_smv_only_dataset(self):
        reg,man,*_=fixture_published()
        reg['dataset']=man['dataset']='smv/cotizaciones'
        with self.assertRaises(c.MixedContractError):c.validate_published_mixed_pair(reg,man)

    def test_future_mixed_pair_rejects_gold_flag_divergence(self):
        reg,man,*_=fixture_published()
        man['gold_consumption_allowed']=True
        with self.assertRaises(c.MixedContractError):c.validate_published_mixed_pair(reg,man)

    def test_signed_mixed_history_without_gold_permission(self):
        reg,man,approval,key,pem,store,context=fixture_published()
        def read(_client,uri,gen,sha,bucket):
            raw=store[uri]
            self.assertEqual(hashlib.sha256(raw).hexdigest(),sha)
            return raw
        with patch.object(provenance,'read_pinned',side_effect=read):
            result=provenance.verify_history(None,context,
                      json.dumps(reg).encode(),json.dumps(man,sort_keys=True,separators=(',',':')).encode(),
                      pem,trusted_sha=hashlib.sha256(pem).hexdigest())
            self.assertTrue(result['manifest_signature_verified'])
            self.assertFalse(result['gold_consumption_allowed'])
            with self.assertRaises(ValueError):
                provenance.require_gold_consumption(None,context,
                    json.dumps(reg).encode(),json.dumps(man,sort_keys=True,separators=(',',':')).encode(),
                    pem,trusted_sha=hashlib.sha256(pem).hexdigest())

    def test_signed_mixed_history_invalid_signature(self):
        reg,man,approval,key,pem,store,context=fixture_published()
        sig_uri=reg['manifest_signature']['uri']
        # Modificar firma y hash simultáneamente simula bytes fijados pero NO firma válida.
        store[sig_uri]=b'not-a-valid-signature'
        reg['manifest_signature']=ref(sig_uri,store[sig_uri])
        with patch.object(provenance,'read_pinned',side_effect=lambda _c,uri,*_:store[uri]):
            with self.assertRaises(Exception):
                provenance.verify_history(None,context,
                   json.dumps(reg).encode(),json.dumps(man,sort_keys=True,separators=(',',':')).encode(),
                   pem,trusted_sha=hashlib.sha256(pem).hexdigest())

    def test_legacy_registry_still_uses_smv_path(self):
        # Las versiones sin source_datasets siguen siendo históricas, nunca mixtas.
        reg,man,*_=fixture_published()
        del reg['source_datasets']; del man['source_datasets']
        with self.assertRaises(ValueError):
            provenance.verify_history(None,{'silver':{'version':'legacy'}},
                                      json.dumps(reg).encode(), json.dumps(man,sort_keys=True,separators=(',',':')).encode(),
                                      b'not-important',trusted_sha='0'*64)

    def test_signed_mixed_gold_explicitly_authorized(self):
        reg,man,approval,key,pem,store,context=fixture_published(gold=True)
        def read(_client,uri,gen,sha,bucket):
            raw=store[uri]
            self.assertEqual(hashlib.sha256(raw).hexdigest(),sha)
            return raw
        with patch.object(provenance,'read_pinned',side_effect=read):
            output=provenance.require_gold_consumption(
                None,context,json.dumps(reg).encode(),
                json.dumps(man,sort_keys=True,separators=(',',':')).encode(),
                pem,trusted_sha=hashlib.sha256(pem).hexdigest())
        self.assertTrue(output['gold_consumption_allowed'])

    def test_preclaim_mixed_requires_signed_provenance_receipt(self):
        reg,man,*_=fixture_published()
        reg_raw=json.dumps(reg).encode()
        man_raw=json.dumps(man).encode()
        context={'dataset':'bvl/cotizaciones',
                 'stage_uri':'gs://bvl26-silver-7f3a9c/staging/mercado_diario/cotizaciones/'
                             'run_id=bvl-cotizaciones-20261127-test/attempt_id=silver-bvl-test/',
                 'silver':{
                    'version':reg['version_id'], 'version_uri':reg['version_prefix'],
                    'registry_uri':c.HISTORICAL_REGISTRY,
                    'registry_generation':'500',
                    'registry_sha256':hashlib.sha256(reg_raw).hexdigest(),
                    'manifest_uri':reg['manifest_uri'],
                    'manifest_generation':reg['manifest_generation'],
                    'manifest_sha256':reg['manifest_sha256']}}
        files={e['uri']:b'X'*e['size_bytes'] for e in man['files']}
        objects={c.HISTORICAL_REGISTRY:reg_raw,reg['manifest_uri']:man_raw,**files}
        class FakeBlob:
            def __init__(self, uri, generation, size):
                self.name=uri.split('gs://bvl26-silver-7f3a9c/',1)[1]
                self.generation=generation;self.size=size
        class FakeClient:
            def list_blobs(self,bucket,prefix):
                return [FakeBlob(e['uri'],e['generation'],e['size_bytes'])
                        for e in man['files']]
        def read(_client,uri,gen,sha,bucket): return objects[uri]
        verified={'input_dataset':'bvl/cotizaciones',
                  'expires_at_utc':'2090-01-01T00:00:00Z',
                  'reservation_generation':'777',
                  'mixed_provenance_verified':True,
                  'silver_source_datasets':list(c.SOURCE_DATASETS)}
        with patch.object(preclaim,'validate_contract',side_effect=lambda ctx:ctx),\
             patch.object(preclaim,'read_pinned',side_effect=read):
            cert=preclaim.verify_silver_and_quality(FakeClient(),context,
                         quality_verifier=lambda *args:verified)
            self.assertEqual(cert.version_uri,reg['version_prefix'])
            bad=dict(verified,mixed_provenance_verified=False)
            with self.assertRaisesRegex(ValueError,'MIXTA_SIN_FIRMA'):
                preclaim.verify_silver_and_quality(FakeClient(),context,
                         quality_verifier=lambda *args:bad)

    def test_legacy_smv_signed_history_still_verified(self):
        version=c.HISTORICAL_VERSION
        prefix=c.HISTORICAL_PREFIX
        base=('gs://bvl26-control-7f3a9c/manifests/silver/'
              'mercado_diario/cotizaciones/version_id='+version+'/')
        man_uri=base+'manifest.json'
        apr_uri=base+'approval.json'
        aprsig_uri=base+'approval.sig'
        mansig_uri=base+'manifest.sig'
        key=ec.generate_private_key(ec.SECP256R1())
        pem=key.public_key().public_bytes(serialization.Encoding.PEM,
                                           serialization.PublicFormat.SubjectPublicKeyInfo)
        approval={
            'schema_version':provenance.APPROVAL_SCHEMA,
            'status':'QUALITY_APPROVED_FOR_INTERNAL_SILVER',
            'quality_approved':True,'project_id':'bvl-analytics-2026',
            'product':c.PRODUCT,'run_id':'historico-000001',
            'attempt_id':'attempt-historico-0001','version_id':version,
            'destination_prefix':prefix,'gold_consumption_allowed':False,
            'delete_allowed':False,'overwrite_allowed':False,
            'automatic_retry_allowed':False,
            'files_count':1,'records_count':2,'bytes_total':20,
            'quality_report_sha256':'e'*64}
        approval_raw=json.dumps(approval,sort_keys=True).encode()
        ap_signature=key.sign(approval_raw,ec.ECDSA(hashes.SHA256()))
        man={
            'schema_version':c.MANIFEST_SCHEMA,'status':'SILVER_INTERNAL_PUBLISHED',
            'quality_approved':True,'publication_scope':'INTERNAL_SILVER_ONLY',
            'project_id':'bvl-analytics-2026','dataset':'smv/cotizaciones',
            'product':c.PRODUCT,'run_id':'historico-000001',
            'attempt_id':'attempt-historico-0001','version_id':version,
            'version_prefix':prefix,'gold_consumption_allowed':False,
            'files_count':1,'records_count':2,'bytes_total':20,'files':[{'uri':prefix+'part-0.parquet'}],
            'approval':ref(apr_uri,approval_raw),
            'approval_signature':ref(aprsig_uri,ap_signature),
            'quality_report':{'sha256':'e'*64},
            'source_bronze':{'dataset':'smv/cotizaciones'}}
        man_raw=json.dumps(man,sort_keys=True).encode()
        msig=key.sign(man_raw,ec.ECDSA(hashes.SHA256()))
        reg={
            'schema_version':c.REGISTRY_SCHEMA,'status':'SILVER_CURRENT_INTERNAL',
            'quality_approved':True,'publication_scope':'INTERNAL_SILVER_ONLY',
            'project_id':'bvl-analytics-2026','dataset':'smv/cotizaciones',
            'product':c.PRODUCT,'run_id':'historico-000001',
            'attempt_id':'attempt-historico-0001','version_id':version,
            'version_prefix':prefix,'manifest_uri':man_uri,
            'manifest_generation':'405',
            'manifest_sha256':hashlib.sha256(man_raw).hexdigest(),
            'manifest_signature':ref(mansig_uri,msig),
            'gold_consumption_allowed':False,
            'files_count':1,'records_count':2,'bytes_total':20}
        context={'silver':{'version':version,'version_uri':prefix,
                           'manifest_uri':man_uri,'manifest_generation':'405',
                           'manifest_sha256':reg['manifest_sha256']}}
        store={mansig_uri:msig,apr_uri:approval_raw,aprsig_uri:ap_signature}
        def read(_client,uri,gen,sha,bucket):
            raw=store[uri]
            self.assertEqual(hashlib.sha256(raw).hexdigest(),sha)
            return raw
        with patch.object(provenance,'read_pinned',side_effect=read):
            verified=provenance.verify_history(None,context,json.dumps(reg).encode(),
                       man_raw,pem,trusted_sha=hashlib.sha256(pem).hexdigest())
        self.assertTrue(verified['historical_only'])
        self.assertFalse(verified['gold_consumption_allowed'])

    def test_duplicate_json_key_rejected(self):
        with self.assertRaises(c.MixedContractError):c.strict_json(b'{"a":1,"a":2}')


if __name__=='__main__': unittest.main()
