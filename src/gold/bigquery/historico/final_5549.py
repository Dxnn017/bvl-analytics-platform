"""FINAL 554.9.B: candidato local, una presentacion firmada, verificacion sin SQL, liberacion separada.
No ejecutar FINAL ni liberar sin firma Quality independiente y permisos temporales.
"""
import argparse
import hashlib
import json
import os
import re
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

PROJECT = 'bvl-analytics-2026'
REGION = 'southamerica-west1'
EXECUTOR = 'sa-bvl-bigquery@' + PROJECT + '.iam.gserviceaccount.com'
RECOVERY = 'sa-bvl-recovery@' + PROJECT + '.iam.gserviceaccount.com'
BASE = '75c2065e48d8cdccba126053ddfef2f1e8f88538'
BATCH = 'bq_hist_20261128_067ad9ef'
ATTEMPT = 'attempt_5546_20261129T045253Z'
KEY_SHA = 'b19da9a7bc0c801463003ad009223e5f5421204d5f83396f998d1fc89505439f'
INV_SHA = '2df02746a60c0aadf644fb4f63467271508f12b0d038b4520ac8f22b02dde563'
REC_SHA = '3bd72b445449b4fba40ed7a049896aefea951bb4508ec9596cd559adc5772cb0'
PLAN_SHA = 'ef5c034b2e11fe25786bc23da7e398535d5c4b6594b6a44ca99bf31658ea0f9b'
SCOPE_SHA = '874006788e7131d8f27a752a84148d03177e843c5c817a69ba94c46c1d873f43'
I_SHA = 'f8a4999855cd468451a943d4b8bcd3acd85fde226498960cf259d0aa619975c4'
I_SIG = '472bd2686f4beb6310c91153a83df89b8a8cc3581ebbba885700d9696f0fb2c7'
COUNTS = {'actividad_sab_diaria':21911, 'empresa_trimestre':5158, 'mercado_valor_diario':83130}
LOCK = {'uri':'gs://bvl26-control-7f3a9c/locks/bigquery/gold_analytics.lock','generation':'1795928778892506','size_bytes':252,'sha256':'92611f65d019f6cff8cb77cb6313afaee757ece6361f96c0b6f3becb0f733438'}
STAGE = {'lock_generation':LOCK['generation'],'reconciliation_sha256':'55e29dfec6fef3e49c7a3911e9bc99fdf21351ac6039c68e0add73136431c1fb','staging_authorization_sha256':'d9347cd2a91a62d9e3bf993c6ca03d26462bf91deeeef74f4eee04f9ee62a8d9','transfer_inventory_sha256':'0ca9c0814b8afe6dec369cddd4c711f72b654e999e4afcd99099c0d08d8169d7'}
DOC = Path('docs/bigquery/operacion_historica/final_5549')
SQL_PATH = DOC/'final_transaccional_5549.sql'
SQL_SHA = '7bb87987189a459056573b7d8782f95c557f642658ae4565612b38c3b496fff5'
LEDGER = PROJECT+'.gold_analytics_control.'
CONTROL = ('product_versions_v2','version_history_v2','historical_batches_v2','incremental_batches_v2')
CONTROL_SCHEMA = {
 'product_versions_v2': [('product','STRING'),('current_version','STRING'),('updated_at','TIMESTAMP')],
 'version_history_v2': [('product','STRING'),('version','STRING'),('applied_at','TIMESTAMP')],
 'historical_batches_v2': [(x,'STRING') for x in ('batch_id','run_id','attempt_id','gold_version','snapshot_sha256','transfer_sha256','reconciliation_sha256','authorization_sha256','execution_scope_sha256','status')]+[('total_rows','INT64'),('total_products','INT64'),('finished_at','TIMESTAMP')],
 'incremental_batches_v2': [(x,'STRING') for x in ('product','batch_id','run_id','source_version','previous_version','new_version','source_manifest_sha256','gold_contract_sha256','payload_sha256','staging_content_sha256','evidence_sha256','transfer_sha256','status')]+[(x,'INT64') for x in ('received_rows','inserted_rows','updated_rows','business_updates','technical_updates','unchanged_rows','deleted_rows')]+[('finished_at','TIMESTAMP')]
}
CONTROL_CLUSTER = {'product_versions_v2':['product'],'version_history_v2':['product','version'],'historical_batches_v2':['batch_id'],'incremental_batches_v2':['product','batch_id']}
HIST_BILL = 232783872
MAX_ATTEMPT = 5*1024**3
STMT_CAP = 64*1024**2
# Este valor incluye la rama de excepcion; no hay bucles ni SQL dinamico.
MAX_STATEMENTS = 52
SCRIPT_CAP = STMT_CAP*MAX_STATEMENTS
PRECONDITIONS = ['Quality acredita ausencia de cambios en STAGING desde la conciliacion; conserva evidencia de Audit Logs y exclusividad de escritor hasta liberacion.', 'Quality ratifica DDL existente y bloqueo de escritores concurrentes incluidos Storage Write API, cargas, DML y cambios de esquema.', 'Quality acredita facturacion on-demand y aplicabilidad del limite por sentencia; si no, no firmar.', 'Quality acredita IAM temporal de ejecutor y auditor para toda la vigencia; no autoriza DDL, cargas, transferencias, reservas ni liberacion.', 'Quality aprueba exactamente el SQL, el ejecutor y los parametros vinculados, sin ejecucion manual.']
SCHEMA = 'BVL-BQ-HISTORICAL-FINAL-5549-v2'


def require(ok, msg):
    if not ok: raise ValueError(msg)


def sha(raw): return hashlib.sha256(raw).hexdigest()
def canon(doc): return json.dumps(doc,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()
def digest(doc): return sha(canon(doc))
def unique(pairs):
    out={}
    for k,v in pairs:
        require(k not in out, 'JSON duplicado: '+k); out[k]=v
    return out

def read_json(raw):
    def invalid(x): raise ValueError('Constante JSON invalida: '+x)
    return json.loads(raw,object_pairs_hook=unique,parse_constant=invalid)

def raw_file(path, expected=None):
    p=Path(path); require(p.is_file() and not p.is_symlink(),'Archivo no regular: '+str(p)); b=p.read_bytes()
    if expected is not None: require(sha(b)==expected,'Hash incompatible: '+str(p))
    return b

def exclusive(path,doc):
    p=Path(path)
    with p.open('xb') as f: f.write(canon(doc)); f.flush(); os.fsync(f.fileno())
    fd=os.open(str(p.parent),os.O_RDONLY|os.O_DIRECTORY)
    try: os.fsync(fd)
    finally: os.close(fd)

def now(): return datetime.now(timezone.utc)
def fmt(dt): return dt.replace(microsecond=0).isoformat().replace('+00:00','Z')
def instant(s):
    d=datetime.fromisoformat(s.replace('Z','+00:00')); require(d.tzinfo is not None,'Fecha sin zona'); return d.astimezone(timezone.utc)
def millis(dt): return int(dt.timestamp()*1000)
def signed(raw,sig,key):
    require(sha(key)==KEY_SHA,'Clave Quality no acreditada')
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    pub=serialization.load_pem_public_key(key)
    require(isinstance(pub,ec.EllipticCurvePublicKey) and isinstance(pub.curve,ec.SECP256R1),'Clave no P-256')
    pub.verify(sig,raw,ec.ECDSA(hashes.SHA256()))

def git_commit(repo):
    def git(*a): return subprocess.check_output(['git',*a],cwd=repo,text=True).strip()
    c=git('rev-parse','HEAD'); require(re.fullmatch('[a-f0-9]{40}',c) is not None,'HEAD invalido')
    require(not git('status','--porcelain','--untracked-files=no'),'Cambios rastreados pendientes')
    initial='0ccea4605a73f6490cd081619c6807e04f209070'
    correction='3262ad9a8de8b4d32ae11c84f77680e97965d7f9'
    require(git('rev-list','--parents','-n','1',initial).split()==[initial,BASE],'Genealogia FINAL inicial distinta')
    require(git('rev-list','--parents','-n','1',correction).split()==[correction,initial],'Genealogia correctivo distinta')
    require(git('rev-list','--parents','-n','1',c).split()==[c,correction],'FINAL debe ser hijo directo del correctivo acreditado')
    return c

def identity(raw,jid):
    require(raw['jobReference']=={'projectId':PROJECT,'location':REGION,'jobId':jid},'Identidad job distinta')
    require(raw.get('user_email')==EXECUTOR and raw.get('principal_subject')=='serviceAccount:'+EXECUTOR,'Principal job incompatible')

def done(raw):
    s=raw['status']; require(s['state']=='DONE' and not s.get('errorResult') and not s.get('errors'),'Job no confirmado exitoso')

def validate_evidence(c,b,i):
    require(c['status']=='STAGING_RECONCILIATION_PENDING_QUALITY' and c['final_authorized'] is False and c['scope_sha256']==SCOPE_SHA and digest(c['scope'])==SCOPE_SHA,'Conciliacion alterada')
    require(c['stage_evidence']==b['stage_evidence']==i['stage_evidence']==STAGE,'Stage evidence incompatible')
    require(c['transferencia']['lock']==LOCK and c['transferencia']['inventory_sha256']==STAGE['transfer_inventory_sha256'],'Reserva/inventario incompatible')
    require(digest(sorted(c['transferencia']['inventory'],key=lambda r:r['uri']))==STAGE['transfer_inventory_sha256'],'Inventario transferencia alterado')
    require(b['status']=='LOCAL_FINAL_PLAN_BLOCKED' and b['final_authorized'] is False and b['release_authorized'] is False and b['rows']==COUNTS and b['reconciliation_document_sha256']==REC_SHA,'Plan anterior distinto')
    require(c['continuation_executor_commit']==b['continuation_executor_commit']==BASE and c['continuity_authorization_sha256']==I_SHA and c['continuity_signature_sha256']==I_SIG,'Continuidad distinta')
    require(c['new_query_jobs']==c['new_load_jobs']==0 and c['bytes_billed']==HIST_BILL,'Conciliacion no exclusiva')
    require(i['project']==PROJECT and i['region']==REGION and i['batch_id']==BATCH and i['recovery_identity']==RECOVERY and i['reconciliation_sha256']==REC_SHA and i['lock_generation']==LOCK['generation'],'Auditoria fuera de alcance')
    require(i['independent_job_inventory_verified'] is True and i['final_authorized'] is False and i['release_authorized'] is False and i['expected_jobs']==i['verified_jobs']==16 and i['missing_jobs']==i['additional_jobs']==[],'Auditoria no aprobada')
    require(i['successful_loads']==3 and i['successful_queries']==12 and i['historical_failed_queries']==1 and i['total_rows']==110199 and i['bytes_billed_accounted']==i['declared_upper_bound']==HIST_BILL,'Totales auditoria incompatibles')
    jobs={x['job_id']:x for x in i['jobs']}; hist={x['id']:x for x in c['facturacion']}
    require(len(jobs)==len(i['jobs'])==len(hist)==16 and set(jobs)==set(hist),'Inventario incompleto')
    load_ids={c['staging']['plans'][p]['load_job_id']:p for p in COUNTS}; require(len(load_ids)==3 and len(c['query_jobs'])==12,'Plan jobs distinto')
    failures=0
    for jid,j in jobs.items():
        raw=j['metadata']; identity(raw,jid); require(raw['status']['state']=='DONE','Job pendiente')
        bill=j['bytes_billed_accounted']; require(type(bill) is int and bill==hist[jid]['bytes_billed'] and 0<=bill<=100*1024**2,'Facturacion distinta')
        if jid in load_ids:
            p=load_ids[jid]; done(raw); require(raw['configuration']['jobType']=='LOAD' and bill==0 and int(raw['statistics']['load']['outputRows'])==COUNTS[p] and int(raw['statistics']['load']['badRecords'])==0,'Carga distinta')
        elif jid in c['query_jobs']:
            done(raw); require(raw['configuration']['jobType']=='QUERY' and raw['statistics']['query']['statementType']=='SELECT' and int(raw['statistics']['query']['totalBytesBilled'])==bill and sha(raw['configuration']['query']['query'].encode())==c['query_jobs'][jid]['sql_sha256'],'Consulta distinta')
        else:
            failures+=1; require(jid==c['failed_query_preserved']['job_id'] and raw['status']['errorResult']['reason']=='invalidQuery' and bill==100*1024**2,'Fallo historico distinto')
    require(failures==1 and sum(x['bytes_billed_accounted'] for x in jobs.values())==HIST_BILL,'Contabilidad incompatible')
    for p,n in COUNTS.items():
        x=c['complementarios'][p]['igualdad']; require(x['igualdad_aprobada'] is True and x['filas_origen']==x['filas_destino']==x['filas_iguales']==n,'Igualdad no aprobada')
        require(all(x[k]==0 for k in ('filas_adicionales','filas_faltantes','filas_modificadas','claves_invalidas_origen','claves_invalidas_destino','claves_duplicadas_origen','claves_duplicadas_destino')),'Diferencias staging')
        require(c['resultados'][p]['calidad']['controles_aprobados'] is True,'Calidad no aprobada')
    return jobs


def make_sql(blocked):
    guard="ASSERT FALSE AS\n  'EJECUCION HISTORICA NO AUTORIZADA';\n"
    require(blocked.startswith(guard) and blocked.count(guard)==1,'Guarda antigua distinta')
    start=blocked.index('  ASSERT (\n    SELECT COUNT(*) <= 1'); end=blocked.index('  ELSE\n',start)+len('  ELSE\n')
    s=blocked[:start]+blocked[end:]; tail='  END IF;\n\n  COMMIT TRANSACTION;'
    require(s.count(tail)==1,'Estructura final distinta')
    s=s.replace(tail,'  COMMIT TRANSACTION;',1).removeprefix(guard)
    s='-- FINAL 554.9.B: solo mediante ejecutor y autorizacion Quality firmada.\n'+s.lstrip('\n')
    require(s.count(';')==MAX_STATEMENTS and not re.search(r'\b(DELETE|TRUNCATE|UPDATE|MERGE|CREATE|DROP|ALTER|EXECUTE IMMEDIATE|LOOP|WHILE|FOR)\b',s,re.I),'SQL fuera del alcance')
    require(s.count('INSERT INTO ')==10 and s.count('BEGIN TRANSACTION;')==s.count('COMMIT TRANSACTION;')==s.count('ROLLBACK TRANSACTION;')==1,'Transaccion inesperada')
    require(HIST_BILL+SCRIPT_CAP<=MAX_ATTEMPT,'Presupuesto excedido')
    return s


class Evidence:
    def __init__(self,a):
        self.a=a; self.repo=Path.cwd(); self.root=a.directorio.resolve(strict=True); self.journal=self.root/('operacion_'+ATTEMPT)
        self.commit=git_commit(self.repo)
        self.c=read_json(raw_file(self.journal/'conciliacion_integral.json',REC_SHA)); self.b=read_json(raw_file(self.journal/'plan_final_bloqueado_5548.json',PLAN_SHA)); self.i=read_json(raw_file(a.inventario,INV_SHA))
        self.jobs=validate_evidence(self.c,self.b,self.i)
        self.key=raw_file(a.originales/'quality_public_kms.pem',KEY_SHA)
        signed(raw_file(self.journal/'continuidad_5548I.json',I_SHA),raw_file(self.journal/'continuidad_5548I.sig',I_SIG),self.key)
        self.snapshot=read_json(raw_file(self.root/'snapshot_gold_reconstruido.json'))
        require(digest(self.snapshot)==self.c['scope']['snapshot_sha256'],'Snapshot modificado')
        from generar_confirmacion_historica_v2 import cargar_contratos, generar_confirmacion
        require(generar_confirmacion(cargar_contratos(self.repo),BATCH)==self.b['sql'],'Generador/contratos distintos')
        self.sql=raw_file(self.repo/SQL_PATH,SQL_SHA).decode(); require(self.sql==make_sql(self.b['sql']),'SQL no derivado del plan acreditado')
        self.plan=self.c['staging']['plans']; self.scope_original=self.c['scope']
        self.jid='bvl_hist_'+digest({'operation':'FINAL_5549','batch':BATCH,'lock':LOCK,'sql_sha256':SQL_SHA})
        self.scope={'project':PROJECT,'region':REGION,'executor':EXECUTOR,'auditor':RECOVERY,'executor_commit':self.commit,'original_scope_sha256':SCOPE_SHA,'batch_id':BATCH,'run_id':self.scope_original['run_id'],'attempt_id':ATTEMPT,'gold_version':self.scope_original['gold_version'],'snapshot_sha256':self.scope_original['snapshot_sha256'],'gold_release_sha256':self.scope_original['release_sha256'],'independent_inventory_sha256':INV_SHA,'reconciliation_document_sha256':REC_SHA,'blocked_plan_sha256':PLAN_SHA,'sql_sha256':SQL_SHA,'lock':LOCK,'stage_evidence':STAGE,'job_id':self.jid,'counts':COUNTS,'historical_bytes_accounted':HIST_BILL,'statement_byte_budget':STMT_CAP,'max_statements':MAX_STATEMENTS,'script_byte_budget':SCRIPT_CAP,'max_attempt_bytes':MAX_ATTEMPT,'token_lifetime_seconds':900,'max_new_final_parent_jobs':1,'max_new_loads':0,'max_new_staging_queries':0,'automatic_retries':0,'allow_transfer':False,'allow_reserve':False,'allow_ddl':False,'allow_release':False,'quality_preconditions':PRECONDITIONS}
    def document(self,start,end): return {'schema_version':SCHEMA,'purpose':'FINAL_ONE_TRANSACTION_AND_READONLY_VERIFICATION','scope':self.scope,'not_before_utc':start,'expires_at_utc':end}
    def params(self,auth_sha):
        return dict(batch_id=BATCH,run_id=self.scope['run_id'],attempt_id=ATTEMPT,gold_version=self.scope['gold_version'],snapshot_sha256=self.scope['snapshot_sha256'],transfer_sha256=STAGE['transfer_inventory_sha256'],reconciliation_sha256=STAGE['reconciliation_sha256'],authorization_sha256=auth_sha,execution_scope_sha256=digest(self.scope))
    def config(self,auth_sha):
        return {'query':self.sql,'useLegacySql':False,'useQueryCache':False,'priority':'INTERACTIVE','maximumBytesBilled':str(SCRIPT_CAP),'scriptOptions':{'statementByteBudget':str(STMT_CAP)},'parameterMode':'NAMED','queryParameters':[{'name':k,'parameterType':{'type':'STRING'},'parameterValue':{'value':v}} for k,v in sorted(self.params(auth_sha).items())]}


class Gate:
    def __init__(self,e,path,sig,*,historical=False):
        self.e=e; self.path=path; self.sig=sig; self.raw=raw_file(path); self.signature=raw_file(sig); self.doc=read_json(self.raw); self.hash=sha(self.raw)
        require(self.doc==e.document(self.doc['not_before_utc'],self.doc['expires_at_utc']),'Autorizacion FINAL de otro alcance')
        self.start=instant(self.doc['not_before_utc']); self.end=instant(self.doc['expires_at_utc']); require(self.start<self.end and self.end-self.start<=timedelta(minutes=120),'Ventana FINAL invalida')
        signed(self.raw,self.signature,e.key); require(self.start<=now(),'Firma futura')
        if not historical: self.check()
    def check(self):
        require(self.start<=now()<self.end,'Autorizacion FINAL vencida; solo nueva recuperacion firmada')
        require(raw_file(self.path)==self.raw and raw_file(self.sig)==self.signature and git_commit(self.e.repo)==self.e.commit,'Autorizacion o commit sustituido')


class FinalJobGetForbidden(PermissionError):
    pass


class Cloud:
    def __init__(self,e,guard,*,executor=False,release_operator=None):
        self.e=e; self.guard=guard; self.credentials={}; guard()
        import google.auth
        from google.auth import impersonated_credentials
        from google.cloud import bigquery,storage
        from identidad_operativa import validar_identidad_fuente
        base,_=google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platform','openid','https://www.googleapis.com/auth/userinfo.email'])
        if release_operator is None: validar_identidad_fuente(base)
        else: validate_release_operator(base,release_operator)
        self.source_credentials=base; guard()
        for sa in [RECOVERY]+([EXECUTOR] if executor else []):
            self.credentials[sa]=impersonated_credentials.Credentials(source_credentials=base,target_principal=sa,target_scopes=['https://www.googleapis.com/auth/cloud-platform'],lifetime=900)
        self.bq=bigquery.Client(project=PROJECT,location=REGION,credentials=self.credentials[RECOVERY]); self.storage=storage.Client(project=PROJECT,credentials=self.credentials[RECOVERY])
        self.base='https://bigquery.googleapis.com/bigquery/v2/projects/'+PROJECT+'/jobs'
    def refresh(self,sa=RECOVERY):
        from google.auth.transport.requests import Request
        self.guard(); c=self.credentials[sa]; expiry=c.expiry
        if expiry is not None and expiry.tzinfo is None: expiry=expiry.replace(tzinfo=timezone.utc)
        if not c.valid or expiry is None or expiry<=now()+timedelta(seconds=120): c.refresh(Request())
        require(c.valid and c.service_account_email==sa,'Identidad no vigente'); self.guard(); return c
    def request(self,method,url,sa=RECOVERY,allow404=False,**kwargs):
        from google.auth.transport.requests import AuthorizedSession
        c=self.refresh(sa)
        with AuthorizedSession(c,max_refresh_attempts=0) as h: r=h.request(method,url,timeout=60,allow_redirects=False,**kwargs)
        self.guard()
        if allow404 and method=='GET' and r.status_code==403:
            raise FinalJobGetForbidden('GET previo FINAL HTTP 403')
        if allow404 and r.status_code==404: return None
        require(r.status_code==200,method+' HTTP '+str(r.status_code)+' '+r.text[:1500]); return r.json()
    def get_job(self,jid,missing=False):
        return self.request('GET',self.base+'/'+jid,params={'location':REGION},allow404=missing)
    def list_jobs(self,parent=None):
        params={'projection':'full','maxResults':1000,'minCreationTime':str(millis(instant(self.e.i['audit_start_utc']))),'maxCreationTime':str(millis(now()))}
        if parent: params['parentJobId']=parent
        else: params['allUsers']='true'
        out=[]; tokens=set()
        while True:
            r=self.request('GET',self.base,params=params); out.extend(r.get('jobs',[])); tok=r.get('nextPageToken')
            if not tok: break
            require(tok not in tokens,'Paginacion repetida'); tokens.add(tok); params['pageToken']=tok
        return out
    def inventory(self,include_final):
        expected=set(self.e.jobs)|({self.e.jid} if include_final else set()); seen=set()
        for j in self.list_jobs():
            email=j.get('user_email',j.get('userEmail')); require(isinstance(email,str) and email,'Listado redacted/no acreditado')
            if email!=EXECUTOR: continue
            if j.get('statistics',{}).get('parentJobId'): continue
            ref=j['jobReference']; require(ref.get('projectId')==PROJECT and ref.get('location')==REGION,'Job fuera de region')
            jid=ref['jobId']; require(jid not in seen,'Job repetido'); seen.add(jid)
            require(j.get('state',j.get('status',{}).get('state'))=='DONE','Job activo/no confirmado: '+jid)
        require(seen==expected,'Inventario de padres distinto: faltantes='+str(sorted(expected-seen))+' extras='+str(sorted(seen-expected)))
        return sorted(seen)
    def pin_gcs(self,ref):
        self.refresh(); bucket,obj=ref['uri'][5:].split('/',1); blob=self.storage.bucket(bucket).blob(obj)
        blob.reload(retry=None,timeout=60); require(str(blob.generation)==ref['generation'] and blob.size==ref['size_bytes'],'Generacion/tamano GCS distinto: '+obj)
        b=blob.download_as_bytes(if_generation_match=int(ref['generation']),checksum='crc32c',retry=None,timeout=60)
        require(len(b)==ref['size_bytes'] and sha(b)==ref['sha256'],'Bytes GCS distintos: '+obj); self.guard(); return b
    def lock_current(self):
        s=self.e.scope_original
        expected=canon({'batch_id':BATCH,'run_id':s['run_id'],'attempt_id':ATTEMPT,'version':s['gold_version'],'service_account':EXECUTOR})
        require(self.pin_gcs(LOCK)==expected,'Reserva ajena')
        refs=[x['current_registry'] for x in self.e.snapshot['origenes_candidatos'].values()]; require(len(refs)==3 and all(r==refs[0] for r in refs),'Current incompatible'); self.pin_gcs(refs[0])
    def table(self,name):
        self.refresh(); t=self.bq.get_table(name,retry=None,timeout=60); self.guard()
        require(t.full_table_id.replace(':','.')==name and t.table_type=='TABLE' and t.location==REGION and t.etag and t.modified is not None and t.streaming_buffer is None,'Tabla incompatible: '+name)
        require(not t.require_partition_filter,'SQL completo requiere tabla sin filtro obligatorio: '+name)
        return t
    def control_table(self,name):
        from igualdad_cloud_historica import normalizar_tipo
        t=self.table(LEDGER+name)
        require([(f.name,normalizar_tipo(f.field_type),f.mode) for f in t.schema]==[(k,v,'REQUIRED') for k,v in CONTROL_SCHEMA[name]],'Contrato ledger distinto: '+name)
        require(list(t.clustering_fields or [])==CONTROL_CLUSTER[name],'Clustering ledger distinto: '+name)
        if name in ('historical_batches_v2','incremental_batches_v2'):
            part=t.time_partitioning; require(part is not None and part.type_=='DAY' and part.field=='finished_at','Particion ledger distinta: '+name)
        else: require(t.time_partitioning is None and t.range_partitioning is None,'Particion ledger inesperada: '+name)
        return t
    def read_rows(self,table,max_rows):
        self.refresh(); it=self.bq.list_rows(table,page_size=1000,max_results=max_rows+1,retry=None,timeout=60); pages=iter(it.pages); count=0
        while True:
            self.refresh()
            try: page=next(pages)
            except StopIteration: break
            for row in page:
                count+=1; require(count<=max_rows,'Exceso de filas: '+table.table_id); yield dict(row.items())
        require(it.total_rows==count,'Lectura incompleta: '+table.table_id)
        self.guard()
    def preflight(self):
        from igualdad_cloud_historica import layout_tabla
        self.lock_current(); self.inventory(False)
        audit_end=instant(self.e.i['audit_end_utc']); tags={}
        for p,n in COUNTS.items():
            plan=self.e.plan[p]; st=self.table(plan['staging']); dest=self.table(plan['target']); layout_tabla(p,st,plan); layout_tabla(p,dest,plan)
            require(st.num_rows==n and dest.num_rows==0 and st.modified<=audit_end,'STAGING cambiado o destino no vacio: '+p)
            tags[plan['staging']]=st.etag
        for name in CONTROL:
            t=self.control_table(name); require(t.num_rows==0,'Ledger no vacio: '+name)
        self.lock_current(); self.inventory(False); return tags


def validate_final_job(e,g,raw):
    identity(raw,e.jid); done(raw)
    q=raw['configuration']['query']; exp=e.config(g.hash)
    for k,v in exp.items():
        if k=='queryParameters': require(sorted(q[k],key=lambda x:x['name'])==v,'Parametros FINAL distintos')
        elif k=='scriptOptions': require(all(q[k].get(n)==x for n,x in v.items()),'Presupuesto script distinto')
        else: require(q.get(k)==v,'Configuracion FINAL distinta: '+k)
    require(not raw['configuration'].get('dryRun',False) and raw['configuration']['jobType']=='QUERY','Tipo FINAL distinto')
    s=raw['statistics']; require(s['query']['statementType']=='SCRIPT' and not s.get('parentJobId'),'FINAL no es script padre')
    require(millis(g.start)<=int(s['creationTime'])<millis(g.end),'Job presentado fuera de vigencia')
    require(int(s['endTime'])<=millis(g.end),'FINAL termino fuera de vigencia; revision Quality')


def audit_final(e,g,cloud):
    raw=cloud.get_job(e.jid); validate_final_job(e,g,raw)
    listed=cloud.list_jobs(e.jid); ids=[j['jobReference']['jobId'] for j in listed]
    require(len(set(ids))==len(ids)==int(raw['statistics']['numChildJobs']) and 0<len(ids)<=MAX_STATEMENTS,'Inventario hijos incompleto')
    children=[]; total=0; commits=[]; inserts=[]; tx=set()
    for jid in ids:
        j=cloud.get_job(jid); identity(j,jid); done(j); s=j['statistics']; require(s.get('parentJobId')==e.jid and not int(s.get('numChildJobs',0)),'Hijo ajeno/compuesto')
        q=s.get('query',{}); kind=q.get('statementType'); require(kind not in ('ROLLBACK_TRANSACTION','DELETE','UPDATE','MERGE','TRUNCATE_TABLE'),'Sentencia inesperada')
        bill=int(q['totalBytesBilled']) if 'totalBytesBilled' in q else STMT_CAP
        require(0<=bill<=STMT_CAP,'Limite hijo excedido'); total+=bill
        tid=s.get('transactionInfo',{}).get('transactionId')
        if kind=='COMMIT_TRANSACTION': commits.append(tid)
        if kind=='INSERT': inserts.append(tid)
        if tid: tx.add(tid)
        children.append({'job_id':jid,'bytes_billed_accounted':bill,'upper_bound': 'totalBytesBilled' not in q,'metadata':j})
    require(len(commits)==1 and commits[0] and len(tx)==1 and len(inserts)==10 and all(t==commits[0] for t in inserts),'COMMIT/INSERT/transactionId no acreditados')
    require(total<=SCRIPT_CAP and HIST_BILL+total<=MAX_ATTEMPT,'Presupuesto acumulado excedido')
    cloud.inventory(True)
    return raw,children,total,commits[0]


def execute(e,g,cloud):
    marker=e.journal/'final_5549.intent.json'; cfg=e.config(g.hash); intent={'job_id':e.jid,'authorization_sha256':g.hash,'scope_sha256':digest(e.scope),'configuration':{'query':cfg}}
    try:
        old=cloud.get_job(e.jid,missing=True)
    except FinalJobGetForbidden:
        require(not marker.exists(),'GET 403 con intencion previa: no reenviar')
        cloud.inventory(False)
        g.check()
        print('FINAL_GET403_INVENTARIO_ESTRICTO_OK',flush=True)
        old=None
    if old is not None:
        require(marker.is_file() and read_json(raw_file(marker))==intent,'Job FINAL existente sin intencion exacta; detener')
        print('FINAL_EXISTENTE_NO_REENVIAR',e.jid,old['status']['state']); return
    require(not marker.exists(),'Presentacion incierta: no reenviar aunque GET devuelva 404')
    tags=cloud.preflight()
    # Comprobar etags de staging otra vez antes de presentar. La firma acredita exclusividad de escritor.
    for name,etag in tags.items(): require(cloud.table(name).etag==etag,'STAGING modificado antes de FINAL')
    cloud.lock_current(); g.check(); require(g.end-now()>timedelta(minutes=15),'Ventana insuficiente para presentar FINAL')
    exclusive(marker,intent); g.check()
    # Un solo POST. Cualquier respuesta incierta requiere recuperar el mismo ID; no retry.
    payload={'jobReference':{'projectId':PROJECT,'location':REGION,'jobId':e.jid},'configuration':{'query':cfg,'dryRun':False}}
    result=cloud.request('POST',cloud.base,sa=EXECUTOR,json=payload)
    require(result['jobReference']==payload['jobReference'],'Respuesta de presentacion distinta')
    print('FINAL_SUBMITTED_NO_RETRY',e.jid,flush=True)


def verify(e,g,cloud,out):
    from igualdad_cloud_historica import layout_tabla, comparar_registros, leer_parquet_local
    from sesion_cloud_historica import cargar_materializacion
    require(not out.exists(),'Evidencia posterior ya existe; conservar original')
    marker=read_json(raw_file(e.journal/'final_5549.intent.json'))
    require(marker=={'job_id':e.jid,'authorization_sha256':g.hash,'scope_sha256':digest(e.scope),'configuration':{'query':e.config(g.hash)}},'Intencion FINAL incompatible')
    cloud.lock_current()
    # Solo espera estado del job existente; no emite ninguna consulta SQL.
    import time
    while True:
        state=cloud.get_job(e.jid)['status']['state']
        if state=='DONE': break
        require(state in ('PENDING','RUNNING'),'Estado FINAL inesperado')
        print('FINAL_PENDING',e.jid,state,flush=True); g.check(); time.sleep(5)
    raw,children,total,tx=audit_final(e,g,cloud)
    root,snap,props=cargar_materializacion(e.root); require(snap==e.snapshot,'Snapshot local distinto')
    reports={}; tags={}; version=e.scope['gold_version']
    for p,n in COUNTS.items():
        plan=e.plan[p]; table=cloud.table(plan['target']); layout_tabla(p,table,plan); require(table.num_rows==n,'Conteo FINAL incompatible')
        report=comparar_registros(p,plan['schema'],leer_parquet_local(root,p,props,plan['schema']),cloud.read_rows(table,n))
        require(report['igualdad_aprobada'] is True and report['filas_iguales']==n,'Igualdad FINAL rechazada: '+p)
        require(cloud.table(plan['target']).etag==table.etag,'FINAL cambio durante lectura'); tags[plan['target']]=table.etag; reports[p]=report
        print('FINAL_IGUALDAD_OK',p,n,flush=True)
    ledgers={}
    for name,n in [('product_versions_v2',3),('version_history_v2',3),('historical_batches_v2',1),('incremental_batches_v2',0)]:
        t=cloud.control_table(name); rows=list(cloud.read_rows(t,n)); require(len(rows)==n,'Ledger filas distintas: '+name); require(cloud.table(LEDGER+name).etag==t.etag,'Ledger modificado durante lectura'); tags[LEDGER+name]=t.etag; ledgers[name]=rows
    require({(r['product'],r['current_version']) for r in ledgers['product_versions_v2']}=={(p,version) for p in COUNTS},'Versiones FINAL distintas')
    require({(r['product'],r['version']) for r in ledgers['version_history_v2']}=={(p,version) for p in COUNTS},'Historial FINAL distinto')
    rec=ledgers['historical_batches_v2'][0]; require(all(rec[k]==v for k,v in e.params(g.hash).items()) and rec['status']=='COMPLETED' and rec['total_rows']==110199 and rec['total_products']==3,'Auditoria FINAL distinta')
    for name,etag in tags.items(): require(cloud.table(name).etag==etag,'Tabla cambio despues de lectura')
    cloud.lock_current(); parents=cloud.inventory(True); g.check()
    # Convertir timestamps del ledger a ISO sin alterar los datos comparados.
    for rows in ledgers.values():
        for row in rows:
            for k,v in row.items():
                if isinstance(v,datetime): row[k]=v.isoformat()
    doc={'status':'FINAL_VERIFIED_PENDING_QUALITY_RELEASE','project':PROJECT,'region':REGION,'batch_id':BATCH,'executor_commit':e.commit,'final_authorization_sha256':g.hash,'final_job_id':e.jid,'sql_sha256':SQL_SHA,'independent_inventory_sha256':INV_SHA,'transaction_id':tx,'parent_job':raw,'child_jobs':children,'parent_inventory':parents,'rows':reports,'total_rows':110199,'ledgers':ledgers,'table_etags':tags,'historical_bytes_accounted':HIST_BILL,'final_bytes_accounted':total,'total_bytes_accounted':HIST_BILL+total,'lock':LOCK,'release_authorized':False,'verified_at_utc':fmt(now())}
    exclusive(out,doc); print('FINAL_VERIFICADO',sha(out.read_bytes()),flush=True)


def validate_release_operator(credentials,expected):
    import requests
    from google.oauth2.credentials import Credentials
    from google.auth.transport.requests import Request
    require(isinstance(credentials,Credentials),'Se requiere ADC OAuth de operador independiente')
    credentials.refresh(Request()); require(credentials.valid and bool(credentials.token),'Credencial liberadora invalida')
    with requests.Session() as h:
        r=h.get('https://openidconnect.googleapis.com/v1/userinfo',headers={'Authorization':'Bearer '+credentials.token},timeout=30,allow_redirects=False)
    require(r.status_code==200,'No se pudo acreditar operador liberador')
    info=r.json(); require(info.get('email')==expected and info.get('email_verified') is True and bool(info.get('sub')),'Operador liberador distinto')


def release_candidate(e,g,report_path,start,end,releaser,operator):
    require(re.fullmatch(r'sa-[a-z0-9-]+@bvl-analytics-2026\.iam\.gserviceaccount\.com',releaser) is not None and releaser not in (EXECUTOR,RECOVERY,'sa-bvl-quality@'+PROJECT+'.iam.gserviceaccount.com'),'Se requiere identidad liberadora separada, aprobada por Lizeth')
    from identidad_operativa import OPERADOR_ACREDITADO
    require(isinstance(operator,str) and re.fullmatch(r'[^\s@]+@[^\s@]+',operator) and operator.lower()!=OPERADOR_ACREDITADO.lower(),'Operador independiente obligatorio')
    b=raw_file(report_path); r=read_json(b)
    require(r['status']=='FINAL_VERIFIED_PENDING_QUALITY_RELEASE' and r['release_authorized'] is False and r['total_rows']==110199 and r['executor_commit']==e.commit and r['final_job_id']==e.jid and r['final_authorization_sha256']==g.hash and r['sql_sha256']==SQL_SHA and r['independent_inventory_sha256']==INV_SHA and r['lock']==LOCK,'Evidencia de liberacion incompatible')
    require(r['parent_inventory']==sorted(set(e.jobs)|{e.jid}) and set(r['rows'])==set(COUNTS) and all(r['rows'][p]['igualdad_aprobada'] is True and r['rows'][p]['filas_iguales']==n for p,n in COUNTS.items()),'FINAL no verificado')
    require(instant(r['verified_at_utc'])<=now() and g.start<=instant(r['verified_at_utc'])<g.end,'Verificacion fuera de vigencia')
    return {'schema_version':'BVL-BQ-HISTORICAL-RELEASE-5549-v1','purpose':'RELEASE_EXACT_LOCK_AFTER_INDEPENDENT_FINAL_VERIFICATION','scope':{'project':PROJECT,'region':REGION,'executor_commit':e.commit,'final_authorization_sha256':g.hash,'final_report_sha256':sha(b),'final_job_id':e.jid,'transaction_id':r['transaction_id'],'independent_inventory_sha256':INV_SHA,'lock':LOCK,'release_service_account':releaser,'release_operator':operator,'max_deletes':1,'allow_new_jobs':False,'allow_other_deletes':False,'quality_preconditions':['Quality reviso independientemente COMMIT, hijos, ledger, igualdad y facturacion; no hay jobs activos ni escritores concurrentes.','Revocar escritura del ejecutor antes de liberar. Mantener identidad liberadora separada y permiso temporal sobre el objeto exacto.']},'not_before_utc':start,'expires_at_utc':end}


def release(e,g,a):
    require(a.resultado and a.liberacion and a.firma_liberacion,'Se requiere informe y autorizacion de liberacion firmada')
    raw=raw_file(a.liberacion); sig=raw_file(a.firma_liberacion); doc=read_json(raw); scope=doc['scope']; releaser=scope['release_service_account']; operator=scope['release_operator']
    require(doc==release_candidate(e,g,a.resultado,doc['not_before_utc'],doc['expires_at_utc'],releaser,operator),'Alcance liberacion distinto')
    signed(raw,sig,e.key); start=instant(doc['not_before_utc']); end=instant(doc['expires_at_utc']); require(start<end and end-start<=timedelta(minutes=30),'Vigencia liberacion incompatible')
    def gate():
        require(start<=now()<end,'Liberacion fuera de vigencia')
        require(raw_file(a.liberacion)==raw and raw_file(a.firma_liberacion)==sig and raw_file(g.path)==g.raw and raw_file(g.sig)==g.signature and sha(raw_file(a.resultado))==scope['final_report_sha256'] and git_commit(e.repo)==e.commit,'Evidencia de liberacion sustituida')
    gate(); cloud=Cloud(e,gate,release_operator=operator); cloud.lock_current()
    parent,children,bill,tx=audit_final(e,g,cloud); report=read_json(raw_file(a.resultado))
    require(tx==scope['transaction_id']==report['transaction_id'] and bill==report['final_bytes_accounted'] and {x['job_id'] for x in children}=={x['job_id'] for x in report['child_jobs']},'Auditoria posterior distinta')
    expected=set(e.scope_original['targets'])|{LEDGER+x for x in CONTROL}
    require(set(report['table_etags'])==expected,'Inventario de tablas posterior incompleto')
    for name,etag in report['table_etags'].items(): require(cloud.table(name).etag==etag,'Tabla modificada despues de verificar FINAL')
    cloud.inventory(True); cloud.lock_current(); gate()
    # Credencial de una identidad independiente, nunca la de ejecucion ni Recovery.
    from google.auth import impersonated_credentials
    from google.auth.transport.requests import Request
    from google.cloud import storage
    from google.api_core.exceptions import NotFound
    creds=impersonated_credentials.Credentials(source_credentials=cloud.source_credentials,target_principal=releaser,target_scopes=['https://www.googleapis.com/auth/cloud-platform'],lifetime=900)
    creds.refresh(Request()); require(creds.valid and creds.service_account_email==releaser,'Identidad liberadora incompatible'); gate()
    client=storage.Client(project=PROJECT,credentials=creds); bucket,obj=LOCK['uri'][5:].split('/',1); blob=client.bucket(bucket).blob(obj)
    blob.reload(retry=None,timeout=60); require(str(blob.generation)==LOCK['generation'] and blob.size==LOCK['size_bytes'],'Reserva vigente distinta')
    data=blob.download_as_bytes(if_generation_match=int(LOCK['generation']),checksum='crc32c',retry=None,timeout=60); require(sha(data)==LOCK['sha256'] and len(data)==LOCK['size_bytes'],'Reserva alterada')
    marker=e.journal/'release_5549.intent.json'; require(not marker.exists(),'Liberacion previa/incierta; no repetir')
    exclusive(marker,{'lock':LOCK,'final_report_sha256':scope['final_report_sha256'],'authorization_sha256':sha(raw),'release_service_account':releaser})
    gate(); blob.delete(if_generation_match=int(LOCK['generation']),retry=None,timeout=60)
    # El DELETE fue aceptado; nunca tocar una eventual reserva nueva.
    gate(); absent=False; new_generation=None
    try:
        check=client.bucket(bucket).blob(obj); check.reload(retry=None,timeout=60); new_generation=str(check.generation); require(new_generation!=LOCK['generation'],'Reserva original aun presente')
    except NotFound: absent=True
    out=e.journal/'release_5549.result.json'; exclusive(out,{'status':'ORIGINAL_LOCK_GENERATION_RELEASED','lock':LOCK,'authorization_sha256':sha(raw),'final_report_sha256':scope['final_report_sha256'],'released_by':releaser,'operator':operator,'live_object_absent':absent,'new_generation_untouched':new_generation,'released_at_utc':fmt(now())})
    print('RESERVA_ORIGINAL_LIBERADA',sha(out.read_bytes()),flush=True)


def main():
    p=argparse.ArgumentParser(description=__doc__); p.add_argument('--modo',choices=('candidato','ejecutar','verificar','candidato-liberacion','liberar'),required=True)
    for k in ('directorio','originales','inventario','autorizacion'): p.add_argument('--'+k,type=Path,required=True)
    p.add_argument('--firma',type=Path); p.add_argument('--resultado',type=Path); p.add_argument('--liberacion',type=Path); p.add_argument('--liberador'); p.add_argument('--operador-liberacion'); p.add_argument('--firma-liberacion',type=Path); p.add_argument('--minutos',type=int,default=120)
    a=p.parse_args(); e=Evidence(a)
    if a.modo=='candidato':
        require(15<a.minutos<=120,'Ventana FINAL invalida'); t=now(); doc=e.document(fmt(t),fmt(t+timedelta(minutes=a.minutos))); exclusive(a.autorizacion,doc)
        print(json.dumps({'status':'UNSIGNED_FINAL_CANDIDATE','commit':e.commit,'authorization_sha256':sha(a.autorizacion.read_bytes()),'sql_sha256':SQL_SHA,'job_id':e.jid,'expires_at_utc':doc['expires_at_utc'],'execution_authorized':False,'release_authorized':False},indent=2)); return
    require(a.firma is not None,'Firma Quality FINAL requerida'); g=Gate(e,a.autorizacion,a.firma,historical=a.modo in ('candidato-liberacion','liberar'))
    if a.modo=='liberar': release(e,g,a); return
    if a.modo=='candidato-liberacion':
        require(a.resultado and a.liberacion and a.liberador and a.operador_liberacion,'Se requiere informe verificado, salida e identidad separada'); t=now(); doc=release_candidate(e,g,a.resultado,fmt(t),fmt(t+timedelta(minutes=30)),a.liberador,a.operador_liberacion); exclusive(a.liberacion,doc); print('UNSIGNED_RELEASE_CANDIDATE',sha(a.liberacion.read_bytes())); return
    cloud=Cloud(e,g.check,executor=a.modo=='ejecutar')
    if a.modo=='ejecutar': execute(e,g,cloud)
    else: require(a.resultado is not None,'Ruta de evidencia FINAL requerida'); verify(e,g,cloud,a.resultado)

if __name__=='__main__': main()
