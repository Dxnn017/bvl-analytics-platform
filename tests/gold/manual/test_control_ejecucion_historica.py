import sys
from pathlib import Path
import unittest
from datetime import datetime, timezone
import hashlib
ROOT=Path(__file__).resolve().parents[3]
sys.path[:0]=[str(ROOT/'src/gold/bigquery/historico'),str(ROOT/'src/gold/incremental')]
from control_ejecucion_historica import *
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives import hashes, serialization

class Tests(unittest.TestCase):
    def setUp(self):
        self.key=ec.generate_private_key(ec.SECP256R1())
        self.pem=self.key.public_key().public_bytes(serialization.Encoding.PEM,serialization.PublicFormat.SubjectPublicKeyInfo)
        self.scope=expected_scope(dict(status='LOCAL_DOCUMENTARY_CANDIDATE',execution_authorized=False,products={p:{} for p in PRODUCTS},version_id='v01',release={'sha256':'a'*64}), 'b'*40,'batch','run','attempt')
        self.doc=dict(schema_version='BVL-BQ-HISTORICAL-AUTHORIZATION-v1',phase='STAGING',scope=self.scope.copy(),not_before_utc='2026-01-01T00:00:00Z',expires_at_utc='2026-12-01T00:00:00Z',stage_evidence=None)
    def check(self,phase='STAGING', evidence=None, keyhash=None):
        raw=canonical(self.doc)
        sig=self.key.sign(raw,ec.ECDSA(hashes.SHA256()))
        return validate_authorization(raw,sig,self.pem,keyhash or hashlib.sha256(self.pem).hexdigest(),self.scope,phase,datetime(2026,11,28,tzinfo=timezone.utc),stage_evidence=evidence)
    def test_valid(self): self.assertFalse(self.check()['execution_authorized'])
    def test_key(self):
        with self.assertRaises(ValueError): self.check(keyhash='0'*64)
    def test_scope(self):
        self.doc['scope']['max_query_bytes']=QUERY_LIMIT+1
        with self.assertRaises(ValueError): self.check()
    def test_expired(self):
        self.doc['expires_at_utc']='2026-02-01T00:00:00Z'
        with self.assertRaises(ValueError): self.check()
    def test_phase(self):
        with self.assertRaises(ValueError): self.check('FINAL')
    def test_final(self):
        e=dict(staging_authorization_sha256='1'*64,transfer_inventory_sha256='2'*64,reconciliation_sha256='3'*64,lock_generation='123')
        self.doc.update(phase='FINAL',stage_evidence=e.copy())
        self.assertFalse(self.check('FINAL',e)['execution_authorized'])
        e['lock_generation']='124'
        with self.assertRaises(ValueError): self.check('FINAL',e)
    def test_jobs(self):
        self.assertEqual(job_id(self.scope,'load'),job_id(self.scope,'load'))
        self.assertNotEqual(job_id(self.scope,'load'),job_id(self.scope,'merge'))
    def j(self,id='a',parent=None,kind='QUERY',done=True,b=100,n=0): return dict(id=id,parent=parent,kind=kind,done=done,bytes_billed=b,child_count=n)
    def test_accounting(self):
        self.assertEqual(billing_total([self.j(kind='SCRIPT',n=1,b=100),self.j('b','a')]),100)
    def test_missing_child(self):
        with self.assertRaises(ValueError): billing_total([self.j(kind='SCRIPT',n=1)])
    def test_duplicate(self):
        with self.assertRaises(ValueError): billing_total([self.j(),self.j()])
    def test_unresolved(self):
        with self.assertRaises(ValueError): billing_total([self.j(done=False)])
    def test_limits(self):
        with self.assertRaises(ValueError): billing_total([self.j(b=QUERY_LIMIT+1)])
        with self.assertRaises(ValueError): billing_total([self.j(str(i),b=QUERY_LIMIT) for i in range(52)])
        self.assertEqual(next_query_cap([self.j(str(i),b=QUERY_LIMIT) for i in range(51)]),20*1024**2)
    def test_block(self):
        with self.assertRaises(PermissionError): exigir_autorizacion_operativa()

if __name__=='__main__': unittest.main(verbosity=2)
