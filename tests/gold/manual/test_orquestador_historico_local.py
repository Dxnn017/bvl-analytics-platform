import hashlib, json, os, sys, unittest
from pathlib import Path
from zipfile import ZipFile
from datetime import datetime, timezone
from unittest.mock import Mock
from tempfile import TemporaryDirectory
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives import serialization, hashes
ROOT=Path(os.environ.get('BVL_REPO',Path.cwd()))
sys.path[:0]=[str(ROOT/'src/gold/bigquery/historico'),str(ROOT/'src/gold/incremental')]
import orquestador_historico_local as o
from adaptador_gold_oficial import cargar_paquete
from control_ejecucion_historica import expected_scope, canonical
from puente_transferencia_reserva import PREFIX

class Tests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        zp=Path(os.environ.get('BVL_OFFICIAL_ZIP',Path.home()/'ENTREGA_PIERO_FASE7_GOLD_OFICIAL.zip'))
        with ZipFile(zp) as z:
            key=z.read('quality/quality_public_kms.pem'); pin=json.loads(z.read('control/current_ref.json'))
        cb={p:(ROOT/'docs/bigquery'/f'{p}.json').read_bytes() for p in o.PRODUCTS}
        cls.snapshot=cargar_paquete(zp,'9fa1ed5dd22bca105b8bad6ca6f833b5ee81f07abd8067ee126fca38a7f5381d',cb,pin,key,'b19da9a7bc0c801463003ad009223e5f5421204d5f83396f998d1fc89505439f')
        cls.contracts=o.cargar_contratos_exactos(ROOT)
    def setUp(self):
        self.key=ec.generate_private_key(ec.SECP256R1())
        self.pem=self.key.public_key().public_bytes(serialization.Encoding.PEM,serialization.PublicFormat.SubjectPublicKeyInfo)
        self.pin=hashlib.sha256(self.pem).hexdigest(); self.now=datetime(2026,11,28,21,tzinfo=timezone.utc)
        self.scope=expected_scope(self.snapshot,'19252e83900540daf762fb9661499d4e00150217','hist_test','run_test','attempt_test')
        raw,sig=self.auth('STAGING')
        self.context=o.preparar_contexto(self.snapshot,self.scope['executor_commit'],'hist_test','run_test','attempt_test',raw,sig,self.pem,self.pin,self.now)
        self.inventory=[{'uri':PREFIX+'batch_id=hist_test/'+p+'/part-test.parquet','generation':'1','size_bytes':10,'sha256':'a'*64} for p in o.PRODUCTS]
        self.stage=o.planificar_staging(self.context,self.contracts,self.inventory)
        self.jobs={p:{'jobReference':{'projectId':o.PROJECT,'location':o.REGION,'jobId':self.stage['plans'][p]['load_job_id']},'configuration':self.stage['load_configs'][p],'status':{'state':'DONE'},'statistics':{'load':{'outputRows':str(o.ROWS[p])}}} for p in o.PRODUCTS}
        self.bill=[{'id':j['jobReference']['jobId'],'parent':None,'kind':'LOAD','done':True,'bytes_billed':0,'child_count':0} for j in self.jobs.values()]
        self.token={'uri':o.LOCK,'generation':'99'}
        self.rec={'status':'LOCAL_RECONCILIATION_CANDIDATE','scope_sha256':self.context['scope_sha256'],'transfer_inventory_sha256':self.stage['inventory_sha256'],'products':{p:{'rows':o.ROWS[p],'equal':True} for p in o.PRODUCTS},'execution_authorized':False}
    def auth(self,phase,e=None):
        raw=canonical({'schema_version':'BVL-BQ-HISTORICAL-AUTHORIZATION-v1','phase':phase,'scope':self.scope,'not_before_utc':'2026-11-28T20:00:00Z','expires_at_utc':'2026-11-28T22:00:00Z','stage_evidence':e})
        return raw,self.key.sign(raw,ec.ECDSA(hashes.SHA256()))
    def evidence(self):
        return o.evidencia_staging(self.context,self.stage,self.jobs,self.inventory,self.rec,self.token,self.bill)
    def final(self,raw,sig):
        return o.preparar_final(self.context,self.stage,self.jobs,self.inventory,self.rec,self.token,self.bill,raw,sig,self.pem,self.pin,self.now,self.contracts)
    def test_real_snapshot(self):
        self.assertEqual(len(self.context['source_files']),192); self.assertEqual(sum(o.ROWS.values()),110199)
    def test_configs(self):
        self.assertEqual(len(self.stage['plans']),3); self.assertTrue(all(x['load']['writeDisposition']=='WRITE_EMPTY' for x in self.stage['load_configs'].values()))
    def test_recover(self):
        m=Mock(); by_id={x['jobReference']['jobId']:x for x in self.jobs.values()}; m.get_job.side_effect=lambda id,**kw:Mock(to_api_repr=lambda:by_id[id]); self.assertEqual(o.recuperar_cargas_simuladas(m,self.stage),self.jobs)
    def test_invalid_load(self):
        self.jobs[o.PRODUCTS[0]]['statistics']['load']['outputRows']='0'
        with self.assertRaises(ValueError): self.evidence()
    def test_altered_transfer(self):
        self.inventory[0]['generation']='2'
        with self.assertRaises(ValueError): self.evidence()
    def test_missing_billing(self):
        self.bill.pop()
        with self.assertRaises(ValueError): self.evidence()
    def test_reconciliation(self):
        self.rec['products'][o.PRODUCTS[0]]['equal']=False
        with self.assertRaises(ValueError): self.evidence()
    def test_final(self):
        raw,sig=self.auth('FINAL',self.evidence()); result=self.final(raw,sig)
        self.assertTrue(result['sql'].startswith('ASSERT FALSE')); self.assertFalse(result['execution_authorized']); self.assertEqual(result['parameters']['gold_version'],self.snapshot['version_id']); self.assertEqual(result['sql'].count('EXCEPT DISTINCT'),6)
    def test_changed_lock(self):
        raw,sig=self.auth('FINAL',self.evidence()); self.token['generation']='100'
        with self.assertRaises(ValueError): self.final(raw,sig)
    def test_wrong_phase(self):
        raw,sig=self.auth('STAGING')
        with self.assertRaises(ValueError): self.final(raw,sig)
    def test_recovery(self):
        self.assertEqual(o.decidir_recuperacion(job_state='RUNNING',audit_state='ABSENT',lock_owned=True,jobs_active=True),'STOP_RETAIN_LOCK_REVIEW'); self.assertEqual(o.decidir_recuperacion(job_state='SUCCEEDED',audit_state='EXACT',lock_owned=True,jobs_active=False),'RECONCILE_THEN_REQUEST_RELEASE')
    def test_missing_physical_sources(self):
        with TemporaryDirectory() as temp:
            with self.assertRaises(ValueError): o.verificar_fuentes_locales(self.snapshot,temp)
    def test_altered_contract(self):
        import copy
        contracts=copy.deepcopy(self.contracts); contracts[o.PRODUCTS[0]]['columns'][0]['nullable']=not contracts[o.PRODUCTS[0]]['columns'][0]['nullable']
        with self.assertRaises(ValueError): o.planificar_staging(self.context,contracts,self.inventory)
    def test_transfer_mock(self):
        from puente_transferencia_reserva import sha
        with TemporaryDirectory() as tmp:
            root=Path(tmp); inventories={}; objects={}; generation=[0]; client=Mock()
            def bucket(name):
                b=Mock()
                def blob(path,generation=None):
                    k=(name,path); m=Mock()
                    def reload(**kwargs):
                        data,gen=objects[k]; m.generation=gen; m.size=len(data)
                    def upload(data,**kwargs):
                        if k in objects or kwargs['if_generation_match']!=0: raise RuntimeError('412')
                        counter=len(objects)+1; objects[k]=(data,counter); reload()
                    def download(**kwargs):
                        data,gen=objects[k]; assert kwargs['if_generation_match']==gen; m.generation=gen; return data
                    m.reload.side_effect=reload; m.upload_from_string.side_effect=upload; m.download_as_bytes.side_effect=download
                    if k in objects: reload()
                    return m
                b.blob.side_effect=blob; return b
            client.bucket.side_effect=bucket
            for p in o.PRODUCTS:
                f=root/p/'part-test.parquet'; f.parent.mkdir(); b=p.encode(); f.write_bytes(b)
                inventories[p]=[{'relative_path':f.relative_to(root).as_posix(),'size_bytes':len(b),'sha256':sha(b)}]
            result=o.transferir_simulado(client,self.context,root,inventories)
            self.assertEqual(len(result['inventory']),3); self.assertEqual(len(objects),4); self.assertFalse(result['distributed_reservation_verified'])
            with self.assertRaises(RuntimeError): o.transferir_simulado(client,self.context,root,inventories)
    def test_block(self):
        with self.assertRaises(PermissionError): o.exigir_autorizacion_operativa()

if __name__=='__main__': unittest.main(verbosity=2)
