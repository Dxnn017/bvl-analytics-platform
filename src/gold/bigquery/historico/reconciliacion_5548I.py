"""554.8.I: recuperacion exclusiva, sin jobs nuevos ni FINAL."""
import argparse, json, subprocess, time
from datetime import datetime, timezone, timedelta
from pathlib import Path
import continuidad_staging_5548 as anterior
import reconciliacion_5548G as g
from reconciliacion_5548G import COUNTS, FAILED
from control_ejecucion_historica import PROJECT, REGION, PRODUCTS, require, utc
from sesion_cloud_historica import sha, escribir_exclusivo
from ratificacion_quality_externa import commit_limpio
from orquestador_historico_local import planificar_staging
from cargas_historicas_rest import recuperar_carga, verificar_conteo

G='62c10a125d128674f85dc81c7d54ec0e4c7e47f7'
G_SHA='dbf64df1d374bfa15412520314660cf1bd2dda9d9c800e90a624442de8e5d937'
G_SIG='f8c3d947e5e95c7e6df44fe192e0aeccb0649d5a44ab2d9330f8e377e1155c98'

def documento(repo, raiz, q, inicio, fin):
    commit=commit_limpio(repo)
    parents=subprocess.check_output(['git','rev-list','--parents','-n','1',commit],cwd=repo,text=True).split()
    require(parents==[commit,G], 'Cadena G-I incompatible')
    journal=Path(raiz)/('operacion_'+anterior.ATTEMPT)
    raw=anterior.bytes_archivo(journal/'continuidad_5548G.json')
    sig=anterior.bytes_archivo(journal/'continuidad_5548G.sig')
    require(sha(raw)==G_SHA and sha(sig)==G_SIG,'Autorizacion G sustituida')
    doc=anterior.leer(raw)
    esperado=g.documento(repo,raiz,q,doc['not_before_utc'],doc['expires_at_utc'],commit_historico=G)
    key=anterior.bytes_archivo(Path(q)/'quality_public_kms.pem')
    anterior.validar_documento(raw,sig,key,esperado,utc(doc['not_before_utc']))
    require(utc(doc['not_before_utc'])<=datetime.now(timezone.utc),'Firma G futura')
    scope=dict(doc['scope']); pinned=dict(scope['original_journal_sha256'])
    expected={jid+'.intent.json' for jid in scope['load_job_ids'].values()}|{FAILED+'.query.intent.json'}
    for ps in scope['allowed_queries'].values():
        for plan in ps.values():
            jid=plan['job_id']; name=jid+'.query.intent.json'; expected.add(name)
            r=anterior.bytes_archivo(journal/name); x=anterior.leer(r)
            limit=x['maximum_bytes_billed']
            require(type(limit) is int and 0<limit<=scope['original_scope']['max_query_bytes'],'Limite incompatible')
            require(x=={'job_id':jid,'sql_sha256':plan['sql_sha256'],'scope_sha256':anterior.SCOPE_SHA,'maximum_bytes_billed':limit,'parameters':plan['parameters'],'continuity_authorization_sha256':G_SHA},'Intencion G incompatible: '+jid)
            pinned[name]=sha(r)
    require(len(expected)==16 and {x.name for x in journal.glob('*.intent.json')}==expected,'Inventario intenciones incompatible')
    pinned.update({'continuidad_5548G.json':G_SHA,'continuidad_5548G.sig':G_SIG})
    scope.update(continuation_executor_commit=commit,previous_reconciliation_commit=G,original_journal_sha256=pinned,max_new_query_jobs=0,remaining_new_loads=0,allowed_new_load_products=[],allow_final=False,allow_release=False,query_recovery_only=True,original_query_authorization_sha256=G_SHA)
    return {'schema_version':'BVL-BQ-STAGING-RECONCILIATION-5548I-v1','purpose':'RECOVER_EXISTING_JOBS_AND_COMPARE_ONLY','scope':scope,'not_before_utc':inicio,'expires_at_utc':fin}

class SesionRecuperacion(g.SesionReconciliacion):
    solo_recuperacion=True
    intenciones_autorizacion_sha256=G_SHA
    def documento_esperado(self,c):
        return documento(self.repo,self.raiz,self.q,c['not_before_utc'],c['expires_at_utc'])

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--modo',choices=('candidato','ejecutar'),required=True)
    for k in ('directorio','originales','continuidad'):
        p.add_argument('--'+k,type=Path,required=True)
    p.add_argument('--firma',type=Path)
    a=p.parse_args(); repo=Path.cwd()
    journal=a.directorio/('operacion_'+anterior.ATTEMPT)
    if a.modo=='candidato':
        now=datetime.now(timezone.utc).replace(microsecond=0); fin=min(now+timedelta(minutes=60),anterior.RECOVERY_END)
        require(fin>now+timedelta(minutes=5),'Recovery sin vigencia suficiente; renovar oficialmente')
        doc=documento(repo,a.directorio,a.originales,anterior.fecha(now),anterior.fecha(fin))
        escribir_exclusivo(a.continuidad,doc)
        print(json.dumps({'status':'UNSIGNED_RECONCILIATION_CANDIDATE','sha256':sha(a.continuidad.read_bytes()),'commit':doc['scope']['continuation_executor_commit'],'expires_at_utc':doc['expires_at_utc'],'execution_authorized':False},indent=2));return
    require(a.firma is not None,'Firma requerida')
    import google.auth
    from google.auth import impersonated_credentials
    from google.auth.transport.requests import Request
    from conciliacion_cloud_integral import ConciliacionCloudIntegral
    creds,_=google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platform','openid','https://www.googleapis.com/auth/userinfo.email'])
    s=SesionRecuperacion(repo,a.directorio,a.originales,a.continuidad,a.firma,creds)
    recovery=impersonated_credentials.Credentials(source_credentials=creds,target_principal='sa-bvl-recovery@bvl-analytics-2026.iam.gserviceaccount.com',target_scopes=['https://www.googleapis.com/auth/cloud-platform'],lifetime=900)
    recovery.refresh(Request());require(recovery.valid,'Recovery no disponible')
    for name,raw in [('continuidad_5548I.json',s._raw_cont),('continuidad_5548I.sig',s._sig_cont)]:
        path=journal/name
        if path.exists():require(anterior.bytes_archivo(path)==raw,'Continuidad G persistente incompatible')
        else:
            import os
            with path.open('xb') as f:f.write(raw);f.flush();os.fsync(f.fileno())
    s.renovar_credenciales()
    transfer=anterior.leer(anterior.bytes_archivo(journal/'transferencia_completa.json'))
    inv=s.verificar_transferencia(transfer);staging=planificar_staging(s.contexto,s.contratos,inv)
    for producto in PRODUCTS:
        plan=staging['plans'][producto];jid=plan['load_job_id'];cfg=staging['load_configs'][producto]
        job=s.bq.get_job(jid,project=PROJECT,location=REGION,retry=None,timeout=60)
        raw=recuperar_carga(s,job,jid,cfg);verificar_conteo(raw,COUNTS[producto],cfg,inv)
        print('LOAD_RECOVERED_ONLY',producto,COUNTS[producto],flush=True)
    print(json.dumps(s.fallo_acreditado()[0]),flush=True)
    while True:
        s.renovar_credenciales();resultado=ConciliacionCloudIntegral(s).ejecutar()
        if resultado['status']!='WAITING_QUERY':break
        print(json.dumps(resultado,default=str),flush=True);time.sleep(5)
    require(resultado['status']=='STAGING_RECONCILIATION_PENDING_QUALITY' and resultado['final_authorized'] is False,'Conciliacion no disponible')
    counts={p:int(resultado['cargas'][p]['statistics']['load']['outputRows']) for p in PRODUCTS};require(counts==COUNTS,'Conteos incompatibles')
    s.verificar_reserva(resultado['transferencia']['lock'])
    from final_bloqueado_5548 import preparar_final_bloqueado
    preparar_final_bloqueado(s,resultado)
    print(json.dumps({'status':resultado['status'],'counts':counts,'total':sum(counts.values()),'lock_retained':True,'new_loads':0,'new_query_jobs':0,'final_authorized':False,'independent_job_inventory_verified':False},indent=2))

if __name__=='__main__':main()
