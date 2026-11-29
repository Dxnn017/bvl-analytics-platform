"""Última batería focalizada: scope BVL firmado y preclaim histórico. Sin GCP."""
from __future__ import annotations

from datetime import datetime, timezone
import copy
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
from zipfile import ZipFile

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'scripts' / 'processing'))
import f8_quality_verifier as quality
import f8_cotizaciones_preclaim_candidato as preclaim
import f8_cotizaciones_workflows_contrato as workflow
import empaquetar_pyfiles_f8 as packaging

RUN = 'bvl-cotizaciones-20261127-caaf78e014-20261129T070055Z'
NOW = datetime(2026, 11, 29, 0, 0, tzinfo=timezone.utc)


def context(dataset='bvl/cotizaciones'):
    ver='v01-bvl-bronze-inicial-20261125-001-cotizaciones-4cd3944afbbf413e'
    attempt='attempt-bvl-f8-01'
    return {'schema_version':workflow.SCHEMA,'run_id':RUN,'attempt_id':attempt,
            'event_id':'evento-f8-bvl-001','dataset':dataset,'ingestion_date':'2026-11-29',
            'release':{'commit':'003150b67e91082f9c4d2328bd241a98416dd491',
                       'manifest_uri':f'gs://{workflow.CONTROL}/releases/f8/cotizaciones/release.json',
                       'generation':'77','sha256':'a'*64},
            'bronze':{'input_uris':[f'gs://{workflow.BRONZE}/{dataset}/run_id={RUN}/lote.json'],
                      'manifest_uri':f'gs://{workflow.CONTROL}/manifests/bronze/{dataset}/run_id={RUN}/manifest.json',
                      'manifest_generation':'22','manifest_sha256':'b'*64},
            'silver':{'registry_uri':workflow.REGISTRY,'registry_generation':'33','registry_sha256':'c'*64,
                      'version':ver,'version_uri':f'gs://{workflow.SILVER}/versions/{workflow.PRODUCT}/version={ver}/',
                      'manifest_uri':f'gs://{workflow.SILVER}/versions/{workflow.PRODUCT}/version={ver}/manifest.json',
                      'manifest_generation':'44','manifest_sha256':'d'*64},
            'stage_uri':f'gs://{workflow.SILVER}/staging/{workflow.PRODUCT}/run_id={RUN}/attempt_id={attempt}/',
            'audit_prefix':f'gs://{workflow.CONTROL}/audit/silver/cotizaciones/run_id={RUN}/attempt_id={attempt}/'}


def sign(c, dataset=None):
    dataset = c['dataset'] if dataset is None else dataset
    scope = {key:None for key in quality.SCOPE}
    scope.update({'project':workflow.PROJECT,'region':workflow.REGION,'dataset':dataset,
                  'service_account':workflow.SA,'event_id':c['event_id'],'run_id':c['run_id'],
                  'attempt_id':c['attempt_id'],'ingestion_date':c['ingestion_date'],
                  'release':copy.deepcopy(c['release']),
                  'bronze_manifest':{'uri':c['bronze']['manifest_uri'],'generation':c['bronze']['manifest_generation'],
                                     'sha256':c['bronze']['manifest_sha256']},
                  'silver_registry':{'uri':c['silver']['registry_uri'],'generation':c['silver']['registry_generation'],
                                     'sha256':c['silver']['registry_sha256']},
                  'silver_manifest':{'uri':c['silver']['manifest_uri'],'generation':c['silver']['manifest_generation'],
                                     'sha256':c['silver']['manifest_sha256']},
                  'silver_version':c['silver']['version'],'silver_version_uri':c['silver']['version_uri'],
                  'stage_uri':c['stage_uri'],'audit_prefix':c['audit_prefix'],
                  'automatic_retries':0,'publication_allowed':False,
                  'corrections_allowed':False,'delete_allowed':False})
    doc={'schema_version':quality.SCHEMA,'purpose':'RECURRENT_PROCESSING','phase':'SILVER_STAGING',
         'authorization_id':'quality-f8-bvl-0001','not_before_utc':'2026-11-28T23:55:00Z',
         'expires_at_utc':'2026-11-29T00:20:00Z','scope':scope}
    key=ec.generate_private_key(ec.SECP256R1())
    pem=key.public_key().public_bytes(serialization.Encoding.PEM,
                                      serialization.PublicFormat.SubjectPublicKeyInfo)
    raw=json.dumps(doc,sort_keys=True,separators=(',',':'),allow_nan=False).encode()
    sig=key.sign(raw,ec.ECDSA(hashes.SHA256()))
    return raw,sig,pem,hashlib.sha256(pem).hexdigest()


def silver_objects(c, historical_source='smv/cotizaciones'):
    s=c['silver']; payload=b'PAR1local-test-not-real-parquet'
    uri=s['version_uri']+'part-0000.parquet'
    reg={'schema_version':'BVL-SILVER-INTERNAL-REGISTRY-v1',
         'status':'SILVER_CURRENT_INTERNAL','quality_approved':True,
         'project_id':workflow.PROJECT,'product':workflow.PRODUCT,'dataset':historical_source,
         'version_id':s['version'],'version_prefix':s['version_uri'],
         'manifest_uri':s['manifest_uri'],'manifest_generation':s['manifest_generation'],
         'manifest_sha256':s['manifest_sha256'], 'run_id':'historical-20261125',
         'attempt_id':'historical-attempt','records_count':1,'files_count':1,'bytes_total':len(payload)}
    man={'schema_version':'BVL-SILVER-INTERNAL-MANIFEST-v1',
         'status':'SILVER_INTERNAL_PUBLISHED','quality_approved':True,
         'product':workflow.PRODUCT,'dataset':historical_source,'run_id':reg['run_id'],
         'attempt_id':reg['attempt_id'],'version_id':s['version'],'version_prefix':s['version_uri'],
         'records_count':1,'files_count':1,'bytes_total':len(payload),
         'files':[{'uri':uri,'generation':'101','sha256':hashlib.sha256(payload).hexdigest(),
                   'size_bytes':len(payload),'rows':1}]}
    data={s['registry_uri']:json.dumps(reg).encode(),
          s['manifest_uri']:json.dumps(man).encode(),uri:payload}
    class Blob:
        name=uri[len(f'gs://{workflow.SILVER}/'):]
        generation=101
        size=len(payload)
    class Client:
        def list_blobs(self, bucket, prefix):
            assert bucket==workflow.SILVER
            assert Blob.name.startswith(prefix)
            return [Blob()]
    return Client(), data


class FinalQualityBVL(unittest.TestCase):
    def _check(self,c,signed_dataset=None):
        raw,sig,pem,trust=sign(c,signed_dataset)
        return quality.verify_signed_claims(raw,sig,pem,c,trusted_pem_sha256=trust,now=NOW)

    def test_bvl_scope_firmado_aceptado(self):
        c=context('bvl/cotizaciones')
        self.assertEqual(self._check(c)['scope']['dataset'],'bvl/cotizaciones')

    def test_no_admite_firma_smv_para_bronze_bvl(self):
        with self.assertRaisesRegex(quality.QualityF8Error,'dataset'):
            self._check(context('bvl/cotizaciones'),'smv/cotizaciones')

    def test_smvhistorico_scope_funciona(self):
        self.assertEqual(self._check(context('smv/cotizaciones'))['scope']['dataset'], 'smv/cotizaciones')

    def test_dataset_ajeno_es_rechazado(self):
        with self.assertRaisesRegex(quality.QualityF8Error,'Dataset recurrente'):
            self._check(context('otro/cotizaciones'))

    def _preclaim(self, c, verified_dataset, source='smv/cotizaciones'):
        client, objects = silver_objects(c, source)
        def reader(_client, uri, gen, sha, bucket):
            return objects[uri]
        result={'input_dataset':verified_dataset,'expires_at_utc':'2026-11-29T00:20:00Z',
                'reservation_generation':'555'}
        with patch.object(preclaim,'read_pinned',side_effect=reader):
            return preclaim.verify_silver_and_quality(
                client,c,quality_verifier=lambda context,rr,mr:result)

    def test_bvl_con_certificado_firmado_y_silver_smv(self):
        c=context()
        cert=self._preclaim(c,'bvl/cotizaciones')
        self.assertEqual(cert.version_uri,c['silver']['version_uri'])

    def test_preclaim_rechaza_recibo_smv_en_lote_bvl(self):
        with self.assertRaisesRegex(preclaim.PreclaimNoRatificado,'SIN_ALCANCE_FIRMADO'):
            self._preclaim(context(),'smv/cotizaciones')

    def test_preclaim_rechaza_falso_silver_historico_bvl(self):
        with self.assertRaisesRegex(ValueError,'Silver no oficial'):
            self._preclaim(context(),'bvl/cotizaciones',source='bvl/cotizaciones')

    def test_smvhistorico_preclaim_mantiene_compatibilidad(self):
        cert=self._preclaim(context('smv/cotizaciones'),'smv/cotizaciones')
        self.assertTrue(cert.inventory)

    def test_dependencias_incluyen_prevalidacion_y_sha(self):
        with tempfile.TemporaryDirectory() as td:
            output=Path(td)/'pyfiles.zip'
            r=packaging.package(output)
            self.assertTrue(r['prevalidation_included'])
            with ZipFile(output) as z:
                self.assertIn('prevalidar_cotizaciones_lote.py',z.namelist())
                self.assertIn('f8_quality_verifier.py',z.namelist())
                manifest=json.loads(z.read('PACKAGE_MANIFEST.json'))
                self.assertEqual(len(manifest['modules']),8)
                self.assertIn('f8_silver_mixed_contract.py',z.namelist())
                for item in manifest['modules']:
                    self.assertEqual(hashlib.sha256(z.read(item['module'])).hexdigest(),item['sha256'])

    def test_paquete_sin_trust_productivo(self):
        with tempfile.TemporaryDirectory() as td:
            output=Path(td)/'pyfiles.zip'
            packaging.package(output)
            with ZipFile(output) as z:
                self.assertFalse(any('trust' in n for n in z.namelist()))


if __name__=='__main__': unittest.main()
