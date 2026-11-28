import os,sys,json,unittest
from pathlib import Path
from zipfile import ZipFile
from unittest.mock import Mock
root=Path(os.environ.get('BVL_REPO',Path(__file__).resolve().parents[3]))
sys.path.insert(0,str(root/'src/gold/bigquery/historico'))
from ejecutor_historico_candidato import *
from control_ejecucion_historica import QUERY_LIMIT
class Tests(unittest.TestCase):
    def setUp(self):
        with ZipFile(os.environ['BVL_OFFICIAL_ZIP']) as z:
            self.c={p:json.loads(z.read('contratos_salida/'+p+'.json')) for p in PRODUCTS}
        self.s={'project':PROJECT,'region':REGION,'batch_id':'test','targets':[f'{PROJECT}.gold_analytics.{p}' for p in PRODUCTS],'staging':[f'{PROJECT}.gold_analytics_staging.{p}_hist_test' for p in PRODUCTS]}
        self.i=[dict(uri=PREFIX+'batch_id=test/'+p+'/part-0.parquet',size_bytes=10,sha256='a'*64,generation='1') for p in PRODUCTS]
    def test_plan(self):
        p=plans(self.s,self.c,self.i); self.assertEqual(sum(len(x['schema']) for x in p.values()),140); self.assertEqual(len({x['load_job_id'] for x in p.values()}),3)
    def test_duplicates(self):
        with self.assertRaises(ValueError): plans(self.s,self.c,self.i+self.i)
    def test_missing(self):
        with self.assertRaises(ValueError): plans(self.s,self.c,self.i[:-1])
    def test_bad_uri(self):
        self.i[0]['uri']=self.i[0]['uri'].replace('part-0','*')
        with self.assertRaises(ValueError): plans(self.s,self.c,self.i)
    def test_target(self):
        self.s['targets'][0]='other'
        with self.assertRaises(ValueError): plans(self.s,self.c,self.i)
    def test_sql(self):
        sql=candidate_sql(plans(self.s,self.c,self.i)); self.assertTrue(sql.startswith('ASSERT FALSE')); self.assertEqual(sql.count('INSERT INTO'),3); self.assertEqual(sql.count('EXCEPT DISTINCT'),6); self.assertTrue(sql.endswith('ROLLBACK TRANSACTION;\n'))
    def test_recover(self):
        m=Mock(); raw=dict(jobReference=dict(projectId=PROJECT,location=REGION,jobId='id'),configuration={'load':{'sourceUris':['x']}},status={'state':'DONE'}); m.get_job.return_value.to_api_repr.return_value=raw
        self.assertEqual(JobsCandidato(m).recuperar('id',{'load':{'sourceUris':['x']}}),raw)
        with self.assertRaises(ValueError): JobsCandidato(m).recuperar('id',{'load':{'sourceUris':['y']}})
        raw['status']['state']='RUNNING'
        with self.assertRaises(ValueError): JobsCandidato(m).recuperar('id',{'load':{'sourceUris':['x']}})
    def test_budget(self): self.assertEqual(query_config([])['maximumBytesBilled'],str(QUERY_LIMIT))
    def test_block(self):
        with self.assertRaises(PermissionError): JobsCandidato(object())
        with self.assertRaises(PermissionError): exigir_autorizacion_operativa()
if __name__=='__main__': unittest.main(verbosity=2)
