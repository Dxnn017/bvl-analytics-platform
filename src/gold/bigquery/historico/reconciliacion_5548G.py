"""Continuidad exclusiva de conciliacion 554.8.G. No presenta cargas ni FINAL."""
import argparse
import json
import re
import subprocess
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
from copy import deepcopy

import continuidad_staging_5548 as anterior
from consultas_cloud_historicas import preparar_consultas
from cargas_historicas_rest import obtener_rest, recuperar_carga, verificar_conteo
from control_ejecucion_historica import PROJECT, REGION, PRODUCTS, require, digest, canonical, job_id, utc, billing_total
from sesion_cloud_historica import sha, escribir_exclusivo
from ratificacion_quality_externa import commit_limpio
from orquestador_historico_local import planificar_staging

E = 'a4d1c476ade2a7b5327c2703e74aab4a0804b4b3'
E_SHA = '96e7acf18739c1880efc1d8bcbfe429633875a2eaac6e558f69d1dbee2a59e2c'
E_SIG = '87628a4798bc269f1c4a47b460c330968e6c3a1c8f960b908f5fccf775fab541'
FAILED = 'bvl_hist_036127d1052f62b6cc671aefa208e670bd53bdabeb867fc1671912c3a43248a1'
FAILED_SQL = '1ed5400341c867f803c2e660fea5eeded00cac17ab483a92b3033a25d3c7e7b6'
FAILED_INTENT = {'job_id': FAILED, 'maximum_bytes_billed': 104857600, 'scope_sha256': anterior.SCOPE_SHA, 'sql_sha256': FAILED_SQL}
COUNTS = {'actividad_sab_diaria':21911, 'empresa_trimestre':5158, 'mercado_valor_diario':83130}
SCHEMA = 'BVL-BQ-STAGING-RECONCILIATION-5548G-v1'


def parametros(sql, tipo, rows):
    # Los SQL versionados usan parametros nombrados; no interpolar valores en SQL.
    body = '\n'.join(x for x in sql.splitlines() if not x.lstrip().startswith('--'))
    names = set(re.findall(r'(?<!@)@([A-Za-z_][A-Za-z0-9_]*)', body))
    require(names == ({'expected_rows'} if tipo == 'calidad' else set()), 'Contrato de parametros SQL inesperado')
    require(type(rows) is int and rows > 0, 'Conteo invalido')
    return [{'name':'expected_rows','parameterType':{'type':'INT64'},'parameterValue':{'value':str(rows)}}] if names else []


def verificar_parametros(config, esperado):
    observado = deepcopy(config.get('queryParameters', []))
    require(isinstance(observado,list), 'Parametros REST incompatibles')
    for p in observado:
        if p.get('parameterType',{}).get('type') == 'INTEGER':
            p['parameterType']['type']='INT64'
    require(observado == esperado, 'Parametros BigQuery incompatibles')
    if esperado:
        require(config.get('parameterMode') == 'NAMED', 'Modo de parametros no NAMED')
    else:
        require(config.get('parameterMode') in (None,'NAMED'), 'Modo de parametros incompatible')


def planes(repo, contexto, staging):
    result = preparar_consultas(repo, contexto, staging)
    for p in PRODUCTS:
        require(staging['plans'][p]['rows'] == COUNTS[p], 'Conteo manifest incompatible')
        for tipo, plan in result[p].items():
            plan['parameters'] = parametros(plan['sql'], tipo, COUNTS[p])
            if p == 'actividad_sab_diaria' and tipo == 'calidad':
                require(plan['job_id'] == FAILED and plan['sql_sha256'] == FAILED_SQL, 'Query original distinta')
                plan['job_id'] = job_id(contexto['scope'], 'query_actividad_sab_diaria_calidad_5548G')
    require(len({v['job_id'] for ps in result.values() for v in ps.values()})==12, 'IDs query duplicados')
    return result


def resumen_planes(ps):
    return {p:{k:{n:v[n] for n in ('job_id','sql_sha256','table','parameters')} for k,v in x.items()} for p,x in ps.items()}


def documento(repo, raiz, q, inicio, fin, commit_historico=None):
    commit = commit_historico or commit_limpio(repo)
    parents = subprocess.check_output(['git','rev-list','--parents','-n','1',commit],cwd=repo,text=True).split()
    require(parents == [commit,E], 'Cadena correctivo incompatible')
    base = anterior.alcance(repo,raiz,q,commit_historico=E)
    journal = Path(raiz)/('operacion_'+anterior.ATTEMPT)
    prevraw=anterior.bytes_archivo(journal/'continuidad_5548E.json')
    prevsig=anterior.bytes_archivo(journal/'continuidad_5548E.sig')
    require(sha(prevraw)==E_SHA and sha(prevsig)==E_SIG,'Continuidad E sustituida')
    prev=anterior.leer(prevraw)
    prev_expected={'schema_version':anterior.SCHEMA,'purpose':'CONTINUE_EXISTING_STAGING_ONLY','scope':base,'not_before_utc':prev['not_before_utc'],'expires_at_utc':prev['expires_at_utc']}
    key=anterior.bytes_archivo(Path(q)/'quality_public_kms.pem')
    anterior.validar_documento(prevraw,prevsig,key,prev_expected,utc(prev['not_before_utc']))
    require(utc(prev['not_before_utc'])<=datetime.now(timezone.utc),'Continuidad previa futura')
    _,_,_,_,contexto,contratos,_=anterior.original(repo,raiz,q)
    t=anterior.leer(anterior.bytes_archivo(journal/'transferencia_completa.json'))
    staging=planificar_staging(contexto,contratos,t['inventory'])
    pinned=dict(base['original_journal_sha256'])
    for p in PRODUCTS:
        jid=staging['plans'][p]['load_job_id']; name=jid+'.intent.json'
        raw=anterior.bytes_archivo(journal/name)
        require(anterior.leer(raw)=={'job_id':jid,'scope_sha256':anterior.SCOPE_SHA,'inventory_sha256':anterior.INVENTORY_SHA,'configuration':staging['load_configs'][p]},'Intencion carga incompatible')
        pinned[name]=sha(raw)
    name=FAILED+'.query.intent.json'; raw=anterior.bytes_archivo(journal/name)
    require(anterior.leer(raw)==FAILED_INTENT,'Intencion fallida incompatible')
    pinned.update({name:sha(raw),'continuidad_5548E.json':E_SHA,'continuidad_5548E.sig':E_SIG})
    ps=resumen_planes(planes(repo,contexto,staging))
    scope={**base,'continuation_executor_commit':commit,'previous_reconciliation_commit':E,
           'original_journal_sha256':pinned,'allowed_new_load_products':[], 'remaining_new_loads':0,
           'failed_query_intent':FAILED_INTENT,'allowed_queries':ps,'max_new_query_jobs':12,
           'failed_billing_policy':'ACTUAL_OR_FULL_ORIGINAL_CAP','allow_final':False,'allow_release':False}
    return {'schema_version':SCHEMA,'purpose':'RECONCILIATION_ONLY_NO_LOADS','scope':scope,'not_before_utc':inicio,'expires_at_utc':fin}


class SesionReconciliacion(anterior.SesionContinuidad):
    def documento_esperado(self,c):
        return documento(self.repo,self.raiz,self.q,c['not_before_utc'],c['expires_at_utc'])

    def cargar_producto(self,*args,**kwargs):
        raise PermissionError('NO_NEW_LOADS')

    def cargar_productos(self,*args,**kwargs):
        raise PermissionError('NO_NEW_LOADS')

    def planes_reconciliacion(self,staging):
        ps=planes(self.repo,self.contexto,staging)
        require(resumen_planes(ps)==self._expected['scope']['allowed_queries'],'Consultas fuera de firma')
        return ps

    def fallo_acreditado(self):
        self.revalidar()
        raw=obtener_rest(self._credenciales,FAILED)
        self.revalidar()
        require(raw['jobReference']=={'projectId':PROJECT,'location':REGION,'jobId':FAILED},'Identidad fallo incompatible')
        status=raw['status']; err=status['errorResult']
        require(status['state']=='DONE' and err['reason']=='invalidQuery' and err['message']=="Query parameter 'expected_rows' not found at [55:3]",'Fallo previo distinto')
        require(status.get('errors')==[err],'Errores adicionales no autorizados')
        config=raw['configuration']['query']
        require(sha(config['query'].encode())==FAILED_SQL and config.get('useLegacySql') is False and config.get('useQueryCache') is False and int(config['maximumBytesBilled'])==FAILED_INTENT['maximum_bytes_billed'],'Config fallo distinta')
        require(not config.get('queryParameters'),'Fallo original con parametros inesperados')
        stats=raw['statistics']; require(not stats.get('parentJobId') and int(stats.get('numChildJobs',0))==0,'Fallo compuesto')
        billed=stats.get('query',{}).get('totalBytesBilled'); upper=billed is None
        amount=FAILED_INTENT['maximum_bytes_billed'] if upper else int(billed)
        require(0<=amount<=FAILED_INTENT['maximum_bytes_billed'],'Facturacion fallo fuera de limite')
        reg={'id':FAILED,'parent':None,'kind':'QUERY','done':True,'bytes_billed':amount,'child_count':0}
        billing_total([reg])
        return {'job_id':FAILED,'status':'FAILED_INVALID_QUERY','metadata_sha256':digest(raw),'error':err,'billing_is_upper_bound':upper,'accounted_bytes':amount},reg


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
        expected={jid+'.intent.json' for jid in doc['scope']['load_job_ids'].values()}|{FAILED+'.query.intent.json'}
        require({x.name for x in journal.glob('*.intent.json')}==expected,'Intenciones adicionales: detener')
        escribir_exclusivo(a.continuidad,doc)
        print(json.dumps({'status':'UNSIGNED_RECONCILIATION_CANDIDATE','sha256':sha(a.continuidad.read_bytes()),'commit':doc['scope']['continuation_executor_commit'],'expires_at_utc':doc['expires_at_utc'],'execution_authorized':False},indent=2));return
    require(a.firma is not None,'Firma requerida')
    import google.auth
    from google.auth import impersonated_credentials
    from google.auth.transport.requests import Request
    from conciliacion_cloud_integral import ConciliacionCloudIntegral
    creds,_=google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platform','openid','https://www.googleapis.com/auth/userinfo.email'])
    s=SesionReconciliacion(repo,a.directorio,a.originales,a.continuidad,a.firma,creds)
    recovery=impersonated_credentials.Credentials(source_credentials=creds,target_principal='sa-bvl-recovery@bvl-analytics-2026.iam.gserviceaccount.com',target_scopes=['https://www.googleapis.com/auth/cloud-platform'],lifetime=900)
    recovery.refresh(Request());require(recovery.valid,'Recovery no disponible')
    for name,raw in [('continuidad_5548G.json',s._raw_cont),('continuidad_5548G.sig',s._sig_cont)]:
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
    print(json.dumps({'status':resultado['status'],'counts':counts,'total':sum(counts.values()),'lock_retained':True,'new_loads':0,'final_authorized':False,'independent_job_inventory_verified':False},indent=2))

if __name__=='__main__':main()
