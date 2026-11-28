"""Pruebas locales: no invoca GCP, no inicia Spark, no firma ni escribe GCS."""
import copy, contextlib, io, json, sys, unittest
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import patch
import test_contexto_cloud_propiedades as prev

class TransitionTests(unittest.TestCase):
    def run_sequence(self, states, *, snapshots=None):
        template = {
            'name': prev.NAME, 'uuid': prev.UUID, 'state': 'RUNNING',
            'environmentConfig': {'executionConfig': {'serviceAccount': prev.ACCOUNT}},
            'pysparkBatch': {'args': prev.ARGS},
            'runtimeConfig': {'version': '2.2.91', 'properties': prev.OBSERVED},
        }
        responses = snapshots if snapshots is not None else [{**copy.deepcopy(template), 'state': s} for s in states]
        self.calls=[]; self.logs=io.StringIO()
        credential=object(); calls=self.calls
        class Session:
            def __init__(self, credentials, max_refresh_attempts):
                assert credentials is credential and max_refresh_attempts==0
            def __enter__(self): return self
            def __exit__(self,*a): pass
            def get(self,url,timeout):
                assert url=='https://dataproc.googleapis.com/v1/'+template['name'] and timeout==15
                index=len(calls); calls.append(url)
                if index>=len(responses): raise AssertionError('Consulta adicional inesperada')
                return SimpleNamespace(raise_for_status=lambda:None,json=lambda: responses[index])
        names=('google','google.auth','google.auth.compute_engine','google.auth.transport','google.auth.transport.requests','autorizacion_correctiva_quality')
        mods={n:ModuleType(n) for n in names}
        for n,m in mods.items():
            if '.' in n:
                parent,child=n.rsplit('.',1); setattr(mods[parent],child,m)
        mods['google.auth.compute_engine'].Credentials=lambda **kw:credential
        mods['google.auth.transport.requests'].AuthorizedSession=Session
        auth=mods['autorizacion_correctiva_quality']; auth.PROYECTO=prev.PROJECT;auth.REGION=prev.REGION;auth.CUENTA=prev.ACCOUNT
        metadata=lambda field:{'project/project-id':prev.PROJECT,'instance/service-accounts/default/email':prev.ACCOUNT}[field]
        with patch.dict(sys.modules,mods), patch.object(prev.launcher,'metadata_google',metadata), patch.object(sys,'argv',['launcher.py',*template['pysparkBatch']['args']]), patch('time.sleep') as sleep, contextlib.redirect_stdout(self.logs):
            self.sleep=sleep
            return prev.launcher.verificar_contexto_cloud({'batch_id':prev.BATCH})
    def fixture(self,state='PENDING',**changes):
        return {'name':prev.NAME,'uuid':prev.UUID,'state':state,'environmentConfig':{'executionConfig':{'serviceAccount':prev.ACCOUNT}},'pysparkBatch':{'args':prev.ARGS},'runtimeConfig':{'version':'2.2.91','properties':prev.OBSERVED},**changes}
    def test_pending_running(self):
        self.run_sequence(['PENDING','RUNNING']); self.assertEqual(len(self.calls),2); self.sleep.assert_called_once_with(2)
        self.assertEqual([json.loads(l)['state'] for l in self.logs.getvalue().splitlines()],['PENDING','RUNNING'])
    def test_pending_persistent(self):
        with self.assertRaisesRegex(ValueError,'PENDING persistente'):self.run_sequence(['PENDING']*6)
        self.assertEqual(len(self.calls),6); self.assertEqual(self.sleep.call_count,5)
    def test_last_allowed_running(self):
        self.run_sequence(['PENDING']*5+['RUNNING']);self.assertEqual(len(self.calls),6)
    def test_terminal_states(self):
        for state in ['FAILED','CANCELLING','CANCELLED','SUCCEEDED','STATE_UNSPECIFIED',None,'UNKNOWN']:
            with self.subTest(state=state):
                with self.assertRaisesRegex(ValueError,'estado'):self.run_sequence([state])
                self.assertEqual(len(self.calls),1)
    def test_pending_then_failed(self):
        with self.assertRaisesRegex(ValueError,'FAILED'):self.run_sequence(['PENDING','FAILED'])
        self.assertEqual(len(self.calls),2)
    def test_wrong_name(self):
        with self.assertRaisesRegex(ValueError,'nombre'):self.run_sequence([],snapshots=[self.fixture(name='other')])
        self.assertEqual(len(self.calls),1)
    def test_wrong_account(self):
        with self.assertRaisesRegex(ValueError,'cuenta de servicio'):self.run_sequence([],snapshots=[self.fixture(environmentConfig={'executionConfig':{'serviceAccount':'otro@example.invalid'}})])
        self.assertEqual(len(self.calls),1)
    def test_uuid_missing_or_invalid(self):
        for uuid in [None,'',123,'not-uuid']:
            with self.subTest(uuid=uuid):
                with self.assertRaisesRegex(ValueError,'UUID ausente o invalido'):self.run_sequence([],snapshots=[self.fixture(uuid=uuid)])
                self.assertEqual(len(self.calls),1)
    def test_uuid_changed(self):
        with self.assertRaisesRegex(ValueError,'UUID cambio'):self.run_sequence([],snapshots=[self.fixture(),self.fixture('RUNNING',uuid='9ee15a3f-2f26-4fe8-ab4b-d5fb2cadfd30')])
    def test_name_changed(self):
        with self.assertRaisesRegex(ValueError,'nombre'):self.run_sequence([],snapshots=[self.fixture(),self.fixture('RUNNING',name='other')])
    def test_account_changed(self):
        with self.assertRaisesRegex(ValueError,'cuenta de servicio'):self.run_sequence([],snapshots=[self.fixture(),self.fixture('RUNNING',environmentConfig={})])
    def test_arguments_changed(self):
        with self.assertRaisesRegex(ValueError,'Argumentos'):self.run_sequence([],snapshots=[self.fixture(),self.fixture('RUNNING',pysparkBatch={'args':[]})])
    def test_property_conflict_after_pending(self):
        with self.assertRaisesRegex(ValueError,'Propiedad batch ambigua'):self.run_sequence([],snapshots=[self.fixture(),self.fixture('RUNNING',runtimeConfig={'properties':{**prev.OBSERVED,'spark.task.maxFailures':'2'}})])
    def test_property_missing_after_pending(self):
        p=dict(prev.OBSERVED);del p['spark:spark.task.maxFailures']
        with self.assertRaisesRegex(ValueError,'Propiedad batch ausente'):self.run_sequence([],snapshots=[self.fixture(),self.fixture('RUNNING',runtimeConfig={'properties':p})])
    def test_real_snapshot_replay(self):
        # Optional real historical snapshots supplied by Quality. Only state is
        # counterfactually changed; actual terminal snapshot must be rejected.
        if not SNAPSHOTS: self.skipTest("Sin snapshots historicos completos en este entorno")
        for path in SNAPSHOTS:
            with self.subTest(path=str(path)):
                actual=json.loads(path.read_bytes())
                self.assertEqual(actual['state'],'FAILED')
                name=actual['name'];bid=name.rsplit('/',1)[-1]
                with patch.object(prev,'NAME',name),patch.object(prev,'BATCH',bid),patch.object(prev,'UUID',actual['uuid']),patch.object(prev,'ARGS',actual['pysparkBatch']['args']):
                    with self.assertRaisesRegex(ValueError,'FAILED'):self.run_sequence([],snapshots=[actual])
                    running={**actual,'state':'RUNNING'}
                    _,context=self.run_sequence([],snapshots=[{**actual,'state':'PENDING'},running]);self.assertEqual(context['batch_uuid'],actual['uuid'])

SNAPSHOTS=[]
if __name__=='__main__':
    SNAPSHOTS=[Path(p) for p in sys.argv[1:]]
    suite=unittest.defaultTestLoader.loadTestsFromTestCase(TransitionTests)
    result=unittest.TextTestRunner(verbosity=2).run(suite)
    print('REAL_SNAPSHOTS_REPLAYED:',len(SNAPSHOTS))
    sys.exit(0 if result.wasSuccessful() else 1)
