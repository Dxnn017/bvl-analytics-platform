"""Pruebas F8 offline: esquema Silver F6 real, firmas P-256 efímeras y reserva V2."""
import hashlib
import json
import sys
import unittest
from pathlib import Path
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts' / 'processing'))
from test_f8_cotizaciones_preclaim_candidato import fixture as silver_fixture, j
from test_f8_quality_recurrent_firmado import fixture as auth_fixture, signed, FakeClient, NOW
import f8_quality_verifier as quality
import f8_silver_provenance_v2 as provenance
import f8_cotizaciones_preclaim_candidato as preclaim
import f8_cotizaciones_workflows_contrato as workflows


def signed_ref(client, uri, data, generation):
    client.add(uri, data, generation)
    return {'uri':uri,'generation':str(generation),'sha256':hashlib.sha256(data).hexdigest(),
            'size_bytes':len(data)}


def signed_history_fixture():
    client, ctx, file_uri = silver_fixture()
    s=ctx['silver']
    rb,rp=preclaim.split_uri(s['registry_uri']);mb,mp=preclaim.split_uri(s['manifest_uri'])
    reg=json.loads(client.data[(rb,rp)].raw)
    man=json.loads(client.data[(mb,mp)].raw)
    key=ec.generate_private_key(ec.SECP256R1())
    pem=key.public_key().public_bytes(serialization.Encoding.PEM,
                                      serialization.PublicFormat.SubjectPublicKeyInfo)
    pin=hashlib.sha256(pem).hexdigest()
    base='gs://bvl26-control-7f3a9c/approvals/silver/mercado_diario/cotizaciones/run_id=run-historico-001/attempt_id=attempt-historico-001/'
    approval={
      'schema_version':'BVL-SILVER-PUBLICATION-APPROVAL-v1',
      'status':'QUALITY_APPROVED_FOR_INTERNAL_SILVER',
      'quality_approved':True,'project_id':'bvl-analytics-2026',
      'product':'mercado_diario/cotizaciones','run_id':reg['run_id'],
      'attempt_id':reg['attempt_id'],'version_id':reg['version_id'],
      'destination_prefix':reg['version_prefix'], 'files_count':1,
      'records_count':2,'bytes_total':reg['bytes_total'],
      'quality_report_sha256':'e'*64,'gold_consumption_allowed':False,
      'delete_allowed':False,'overwrite_allowed':False,'automatic_retry_allowed':False}
    ap_raw=j(approval)
    ap_sig=key.sign(ap_raw,ec.ECDSA(hashes.SHA256()))
    man.update({
      'publication_scope':'INTERNAL_SILVER_ONLY', 'gold_consumption_allowed':False,
      'quality_report':{'sha256':'e'*64},'source_bronze':{'dataset':'smv/cotizaciones'},
      'approval':signed_ref(client, base+'approval.json',ap_raw,13),
      'approval_signature':signed_ref(client,base+'approval.sig',ap_sig,14)})
    man_raw=j(man)
    man_sig=key.sign(man_raw,ec.ECDSA(hashes.SHA256()))
    reg.update({'publication_scope':'INTERNAL_SILVER_ONLY','gold_consumption_allowed':False,
                'manifest_sha256':hashlib.sha256(man_raw).hexdigest(),
                'manifest_signature':signed_ref(client,s['manifest_uri'][:-5]+'.sig',man_sig,15)})
    client.add(s['manifest_uri'], man_raw, int(s['manifest_generation']))
    reg_raw=j(reg)
    client.add(s['registry_uri'],reg_raw,int(s['registry_generation']))
    s['manifest_sha256']=hashlib.sha256(man_raw).hexdigest()
    s['registry_sha256']=hashlib.sha256(reg_raw).hexdigest()
    return client,ctx,reg_raw,man_raw,pem,pin,key,file_uri


class TestSilverV2(unittest.TestCase):
    def test_v2_manifest_and_approval_signed(self):
        cl,ctx,r,m,pem,pin,_,_=signed_history_fixture()
        report=provenance.verify_history(cl,ctx,r,m,pem,trusted_sha=pin)
        self.assertTrue(report['manifest_signature_verified'])
        self.assertTrue(report['approval_signature_verified'])
        self.assertFalse(report['gold_consumption_allowed'])
    def test_v2_manifest_alterado_rechazado(self):
        cl,ctx,r,m,pem,pin,_,_=signed_history_fixture()
        altered_doc=json.loads(m)
        altered_doc['records_count']=3
        altered=j(altered_doc)
        with self.assertRaises(ValueError):
            provenance.verify_history(cl,ctx,r,altered,pem,trusted_sha=pin)
    def test_v2_firma_manifest_alterada(self):
        cl,ctx,r,m,pem,pin,_,_=signed_history_fixture()
        reg=json.loads(r)
        uri=reg['manifest_signature']['uri'];b,p=preclaim.split_uri(uri)
        cl.data[(b,p)].raw=b'invalida'
        with self.assertRaises(ValueError):
            provenance.verify_history(cl,ctx,r,m,pem,trusted_sha=pin)
    def test_v2_aprobacion_scope_publicacion_rechazado(self):
        cl,ctx,r,m,pem,pin,key,_=signed_history_fixture()
        man=json.loads(m);uri=man['approval']['uri'];b,p=preclaim.split_uri(uri)
        approval=json.loads(cl.data[(b,p)].raw)
        approval['gold_consumption_allowed']=True
        new=j(approval)
        cl.data[(b,p)].raw=new
        # Ajustamos también el puntero y la firma: incluso firmado se rechaza semánticamente.
        man['approval']['sha256']=hashlib.sha256(new).hexdigest()
        man['approval']['size_bytes']=len(new)
        sig=key.sign(new,ec.ECDSA(hashes.SHA256()))
        siguri=man['approval_signature']['uri'];sb,sp=preclaim.split_uri(siguri)
        cl.data[(sb,sp)].raw=sig
        man['approval_signature']['sha256']=hashlib.sha256(sig).hexdigest()
        man['approval_signature']['size_bytes']=len(sig)
        newman=j(man)
        reg=json.loads(r);siguri=reg['manifest_signature']['uri'];b,p=preclaim.split_uri(siguri)
        msig=key.sign(newman,ec.ECDSA(hashes.SHA256()))
        cl.data[(b,p)].raw=msig
        reg['manifest_signature']['sha256']=hashlib.sha256(msig).hexdigest()
        reg['manifest_signature']['size_bytes']=len(msig)
        reg['manifest_sha256']=hashlib.sha256(newman).hexdigest()
        ctx['silver']['manifest_sha256']=reg['manifest_sha256']
        newreg=j(reg)
        with self.assertRaisesRegex(ValueError,'Aprobacion'):
            provenance.verify_history(cl,ctx,newreg,newman,pem,trusted_sha=pin)
    def test_v2_extra_parquet_rechazado(self):
        cl,ctx,_,_,_,_,_,file_uri=signed_history_fixture()
        cl.add(file_uri+'extra.parquet',b'EXTRA',999)
        with self.assertRaisesRegex(ValueError,'Inventario remoto'):
            preclaim.verify_silver_and_quality(cl,ctx,quality_verifier=lambda *args:True)
    def test_v2_reserva_dos_autorizaciones_mismo_intento_bloquea(self):
        c,doc,key,pem,pin=auth_fixture()
        raw,sig=signed(doc,key)
        client=FakeClient()
        first=quality.authorize_and_reserve(client,c,signed_raw=raw,signature=sig,
                                            pem=pem,trusted_sha=pin,now=NOW)
        self.assertTrue(first['reservation_uri'].endswith('/claim.json'))
        other=json.loads(raw)
        other['authorization_id']='quality-f8-b0002'
        raw2,sig2=signed(other,key)
        with self.assertRaises(ValueError):
            quality.authorize_and_reserve(client,c,signed_raw=raw2,signature=sig2,
                                          pem=pem,trusted_sha=pin,now=NOW)
    def test_v2_workflow_proporciona_ruta_reserva(self):
        c,_,_,_,_=auth_fixture()
        plan=workflows.plan(c)
        self.assertEqual(plan['persistent_claim_v3_uri'],
            'gs://bvl26-control-7f3a9c/locks/recurrent/silver/cotizaciones/'
            f'run_id={c["run_id"]}/attempt_id={c["attempt_id"]}/claim.json')
        self.assertEqual(plan['active_lock_v3_uri'],
            'gs://bvl26-control-7f3a9c/locks/recurrent/silver/cotizaciones/'
            f'run_id={c["run_id"]}/active.json')
        self.assertFalse(plan['ready_for_cloud'])
        self.assertIn('scripts/processing/f8_silver_provenance_v2.py',plan['py_files'])

if __name__=='__main__':unittest.main()
