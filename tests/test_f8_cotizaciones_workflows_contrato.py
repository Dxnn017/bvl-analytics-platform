import copy
import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts' / 'processing'))
import f8_cotizaciones_workflows_contrato as f8

RUN = 'bvl-f8-20261128-demo-002'
ATT = 'intento-0001'


def case():
    return {
        'schema_version': f8.SCHEMA,
        'run_id': RUN, 'attempt_id': ATT, 'dataset': f8.DATASET,
        'ingestion_date': '2026-11-28',
        'bronze': {
            'input_uris': [f'gs://{f8.BRONZE}/smv/cotizaciones/run_id={RUN}/ingestion_date=2026-11-28/nuevo.json'],
            'manifest_uri': f'gs://{f8.CONTROL}/manifests/bronze/smv/cotizaciones/run_id={RUN}/manifest.json',
            'manifest_generation': '1795680146777827', 'manifest_sha256': 'a'*64,
        },
        'silver': {
            'registry_uri': f8.REGISTRY, 'registry_generation': '1795763403412978',
            'registry_sha256': 'b'*64, 'version': 'v01-ejemplo-nuevo',
            'version_uri': f'gs://{f8.SILVER}/versions/{f8.PRODUCT}/version=v01-ejemplo-nuevo/',
            'manifest_uri': f'gs://{f8.SILVER}/versions/{f8.PRODUCT}/version=v01-ejemplo-nuevo/manifest.json',
            'manifest_generation': '1795763394930692', 'manifest_sha256': 'c'*64,
        },
        'stage_uri': f'gs://{f8.SILVER}/staging/{f8.PRODUCT}/run_id={RUN}/attempt_id={ATT}/',
        'audit_prefix': f'gs://{f8.CONTROL}/audit/silver/cotizaciones/run_id={RUN}/attempt_id={ATT}/'
    }

class CandidateContractTests(unittest.TestCase):
    def test_plan_is_not_authorization(self):
        res = f8.plan(case())
        self.assertFalse(res['ready_for_cloud'])
        self.assertFalse(res['publication_allowed'])
        self.assertTrue(res['quality_release_required'])
        self.assertIn('--attempt-id', res['job_args_candidate'])
        self.assertEqual(res['stage_uri'], case()['stage_uri'])
    def test_job_args_are_bound_to_run(self):
        a = f8.plan(case())['job_args_candidate']
        self.assertEqual(a[a.index('--run-id')+1], RUN)
        self.assertEqual(a[a.index('--current')+1], case()['silver']['version_uri'])
    def test_historic_run_refused(self):
        c = case(); c['run_id'] = 'bvl-bronze-inicial-20261125-001'
        with self.assertRaises(f8.InvalidContext): f8.plan(c)
    def test_different_manifest_run_refused(self):
        c = case(); c['bronze']['manifest_uri'] = c['bronze']['manifest_uri'].replace(RUN, 'otro-run-1234')
        with self.assertRaises(f8.InvalidContext): f8.plan(c)
    def test_landing_refused(self):
        c = case(); c['bronze']['input_uris'][0] = c['bronze']['input_uris'][0].replace('/smv/', '/landing/smv/')
        with self.assertRaises(f8.InvalidContext): f8.plan(c)
    def test_wrong_source_refused(self):
        c = case(); c['dataset'] = 'smv/hechos_importancia'
        with self.assertRaises(f8.InvalidContext): f8.plan(c)
    def test_wrong_stage_refused(self):
        c = case(); c['stage_uri'] = c['stage_uri'].replace(f'attempt_id={ATT}', 'attempt_id=diferente')
        with self.assertRaises(f8.InvalidContext): f8.plan(c)
    def test_wrong_audit_refused(self):
        c = case(); c['audit_prefix'] = c['audit_prefix'].replace('cotizaciones', 'finanzas')
        with self.assertRaises(f8.InvalidContext): f8.plan(c)
    def test_registry_wrong_refused(self):
        c = case(); c['silver']['registry_uri'] = c['silver']['registry_uri'].replace('silver', 'gold')
        with self.assertRaises(f8.InvalidContext): f8.plan(c)
    def test_version_not_official_refused(self):
        c = case(); c['silver']['version_uri'] = f'gs://{f8.SILVER}/staging/{f8.PRODUCT}/version=v01-ejemplo-nuevo/'
        with self.assertRaises(f8.InvalidContext): f8.plan(c)
    def test_missing_sha_refused(self):
        c = case(); c['silver']['registry_sha256'] = ''
        with self.assertRaises(f8.InvalidContext): f8.plan(c)
    def test_invalid_generation_refused(self):
        c = case(); c['bronze']['manifest_generation'] = 0
        with self.assertRaises(f8.InvalidContext): f8.plan(c)
    def test_duplicate_input_refused(self):
        c = case(); c['bronze']['input_uris'].append(c['bronze']['input_uris'][0])
        with self.assertRaises(f8.InvalidContext): f8.plan(c)
    def test_traversal_refused(self):
        c = case(); c['bronze']['input_uris'][0] = c['bronze']['input_uris'][0].replace('nuevo.json', '../nuevo.json')
        with self.assertRaises(f8.InvalidContext): f8.plan(c)
    def test_parse_no_changes(self):
        log = 'F8_RESULT|'+json.dumps({'run_id': RUN, 'estado':'SIN_CAMBIOS', 'publicado':False})
        self.assertEqual(f8.parse_local_result(RUN, log, 0)['codigo_propuesto'], 0)
    def test_parse_candidate(self):
        log = 'F8_RESULT|'+json.dumps({'run_id': RUN, 'estado':'STAGING_VALIDADO_NO_PUBLICADO', 'publicado':False})
        self.assertEqual(f8.parse_local_result(RUN, log, 0)['estado'], 'STAGING_VALIDADO_NO_PUBLICADO')
    def test_parse_blocked(self):
        log = 'F8_RESULT|'+json.dumps({'run_id': RUN, 'estado':'BLOQUEADO_CORRECCIONES', 'publicado':False})
        self.assertEqual(f8.parse_local_result(RUN, log, 1)['codigo_propuesto'], 20)
    def test_fail_without_marker(self):
        self.assertEqual(f8.parse_local_result(RUN, 'Traceback', 1)['estado'], 'FALLO')
    def test_fail_on_exit_inconsistent(self):
        log = 'F8_RESULT|'+json.dumps({'run_id': RUN, 'estado':'SIN_CAMBIOS', 'publicado':False})
        self.assertEqual(f8.parse_local_result(RUN, log, 1)['estado'], 'FALLO')
    def test_status_cannot_claim_publication(self):
        log = 'F8_RESULT|'+json.dumps({'run_id': RUN, 'estado':'SIN_CAMBIOS', 'publicado':True})
        with self.assertRaises(f8.InvalidContext): f8.parse_local_result(RUN, log, 0)

if __name__ == '__main__': unittest.main()
