"""Genera cerrar_fase8_002_bloque4.py a partir de cerrar_fase8_002_recuperacion.py (Lizeth).

    python ops/cierre_gold_bloque4/generar_cierre_bloque4.py <ruta a cerrar_fase8_002_recuperacion.py>

El script resultante lo ejecuta Lizeth (firma KMS de Quality, su cuenta y sus archivos locales).
Reemplazos exactos, cada uno verificado una sola vez:

1. Adapter v2 para las etapas nuevas (transferir, registro, etiquetas, reconciliar, persistir).
   El adapter/bootstrap 002 se conservan como ADAPTER_002/BOOT_002 para verificar lo historico
   (scope, archivos locales, entrada firmada y job de bigquery).
2. Reanuda despues de la recuperacion BigQuery 02: no ejecuta la etapa bigquery. Exige los 5 jobs
   DONE, el recibo de recuperacion 02 y el recibo estandar remote_jobs/bigquery/receipt.json.
3. Conteos posteriores al MERGE (83186) y staging de 56 filas.
4. Tolera lo que la recuperacion dejo: jobs bvl-f8-002-bigquery-recuperacion-*, la ejecucion fallida
   original de bigquery, la carpeta cierre_productivo/recovery/ y la evidencia remote_jobs/bigquery/.
   Las firmas historicas de bigquery se verifican sin exigir vigencia (no se reutilizan para ejecutar).
Todo lo demas (SQL, firmas, IAM, conteos de reconciliacion 110255, publicacion, liberacion y ML) queda igual.
"""
import hashlib
import sys
from pathlib import Path

AQUI = Path(__file__).resolve().parent
ORIGEN_SHA = None  # se informa; Lizeth compara con su copia
BOOT_002_SHA = 'ad1274de72707e4bca7b93525f90ef99cfb182b6b4669be6f5e92d2fd9a7f760'
BOOT_V2_SHA = 'a3130919ac2ac3f1cf6d5f28e9e1d36c6ebf6c00e7b6d0546b55bf3025405f57'
ADAPTER_002_SHA = 'd19e9bebffd6db10c1ac9c7b1f5a632794dfcc999c6ccf564fc188aae636987e'
ADAPTER_V2_SHA = '6651769ade73a3c4c9aefd23dcc0ceddc96f90a299da52d6158b307e6e4d3f7a'

BOOT_A = ("BOOT=BOOT_ORIGINAL.replace('doc = validar_firma(raw, sig, pem)\\n','doc = validar_firma(raw, sig, pem)\\n'+"
          "\"exigir(doc['bootstrap_sha256']==sha(sys.orig_argv[sys.orig_argv.index('-c')+1].encode()), 'Bootstrap no autorizado')\\n\"+"
          "\"ADAPTER = \"+repr(ADAPTER)+\"\\nexigir(doc['adapter_source_sha256']==sha(ADAPTER.encode()), 'Suplemento no autorizado')\\n\",1)")
BOOT_B = ("BOOT=BOOT.replace('    proceso = subprocess.run(\\n',\"    comando = [sys.executable, '-c', ADAPTER, "
          "str(doc['inventory_bytes']), json.dumps(doc['source_hashes']), *comando[1:]]\\n    proceso = subprocess.run(\\n\",1)")


def sha(b):
    return hashlib.sha256(b).hexdigest()


def construir_boot(boot_original, adapter):
    ns = {'BOOT_ORIGINAL': boot_original, 'ADAPTER': adapter}
    exec(BOOT_A + '\n' + BOOT_B, ns)
    return ns['BOOT']


def generar(origen: str) -> str:
    t = origen
    lineas = t.split('\n')
    a_idx = [i for i, l in enumerate(lineas) if l.startswith('ADAPTER = ')]
    b_idx = [i for i, l in enumerate(lineas) if l.startswith('BOOT_ORIGINAL = ')]
    assert len(a_idx) == len(b_idx) == 1
    ns = {}
    exec(lineas[a_idx[0]] + '\n' + lineas[b_idx[0]], ns)
    adapter_002, boot_original = ns['ADAPTER'], ns['BOOT_ORIGINAL']
    adapter_v2 = (AQUI / 'adapter.py').read_text(encoding='utf-8')
    assert sha(adapter_002.encode()) == ADAPTER_002_SHA, 'Adapter del script distinto del 002'
    assert sha(adapter_v2.encode()) == ADAPTER_V2_SHA, 'Adapter v2 distinto'
    assert sha(construir_boot(boot_original, adapter_002).encode()) == BOOT_002_SHA, 'BOOT 002 no reproduce'
    assert sha(construir_boot(boot_original, adapter_v2).encode()) == BOOT_V2_SHA, 'BOOT v2 no reproduce'

    def rep(viejo, nuevo):
        nonlocal t
        assert t.count(viejo) == 1, ('reemplazo no unico', t.count(viejo), viejo[:90])
        t = t.replace(viejo, nuevo)

    # 1. Adapter v2 y conservacion del 002.
    rep(lineas[a_idx[0]] + '\n', lineas[a_idx[0]] + '\nADAPTER_002 = ADAPTER\nADAPTER = ' + repr(adapter_v2) + '\n')
    rep("'physical_inventory_sha256':sha(enc(INV)),'supplement_sha256':sha(ADAPTER.encode())}",
        "'physical_inventory_sha256':sha(enc(INV)),'supplement_sha256':sha(ADAPTER_002.encode())}")
    # BOOT_002 se construye en una funcion de modulo: main() nunca asigna ADAPTER (evita UnboundLocalError).
    rep(BOOT_B + '\n', BOOT_B + '\n        BOOT_002=construir_boot_002()\n'
        f"        need(sha(BOOT_002.encode())=='{BOOT_002_SHA}' and sha(BOOT.encode())=='{BOOT_V2_SHA}','Bootstrap 002/v2 distinto')\n")
    rep("def runjob(stage,jid,workflow=True):\n", DIAGNOSTICO + "\ndef runjob(stage,jid,workflow=True):\n")
    rep("def runjob(stage,jid,workflow=True):\n",
        "def construir_boot_002():\n    ADAPTER=ADAPTER_002\n    " + BOOT_A + "\n    " + BOOT_B + "\n    return BOOT\n\n"
        "def runjob(stage,jid,workflow=True):\n")
    rep("(OUT/'adapter.py').read_bytes()==ADAPTER.encode() and (OUT/'bootstrap.py').read_bytes()==BOOT.encode()",
        "(OUT/'adapter.py').read_bytes()==ADAPTER_002.encode() and (OUT/'bootstrap.py').read_bytes()==BOOT_002.encode()")
    rep("'source_hashes':SOURCE_HASHES,'adapter_source_sha256':sha(ADAPTER.encode()),'bootstrap_sha256':sha(BOOT.encode())}\n        need({k:v for k,v in doc.items()",
        "'source_hashes':SOURCE_HASHES,'adapter_source_sha256':sha(ADAPTER_002.encode()),'bootstrap_sha256':sha(BOOT_002.encode())}\n        need({k:v for k,v in doc.items()")
    rep("c['args']==['-c',BOOT,'bigquery']", "c['args']==['-c',BOOT_002,'bigquery']")
    # Quality firmada (gold_quality.json) se emitio con el suplemento y bootstrap 002: datos/context/configs dependen de ella.
    rep("'supplement_sha256':sha(ADAPTER.encode()),'bootstrap_sha256':sha(BOOT.encode()),'source_hashes':SOURCE_HASHES}\n        datos=",
        "'supplement_sha256':sha(ADAPTER_002.encode()),'bootstrap_sha256':sha(BOOT_002.encode()),'source_hashes':SOURCE_HASHES}\n        datos=")
    rep("log('Suplemento firmado:',sha(ADAPTER.encode()),",
        "log('Suplemento historico 002:',sha(ADAPTER_002.encode()),'| suplemento v2 etapas nuevas:',sha(ADAPTER.encode()),")
    # Diagnostico detallado (ruta JSON, historico, observado) sin relajar ninguna comparacion.
    rep("need(enc(json.loads((OUT/'preflight.json').read_text()))==enc({'params':p,'context':context,'configs':configs}),'Configuracion BigQuery previa diferente')",
        "_h=json.loads((OUT/'preflight.json').read_text());_a={'params':p,'context':context,'configs':configs}\n"
        "        exigir_igual(enc(_h)==enc(_a),_h,_a,'Configuracion BigQuery previa diferente','preflight')")
    rep("need(json.loads((OUT/'scope.json').read_text())==scope and json.loads((OUT/'inventory.json').read_text())==INV,'Candidato o alcance previo diferente')",
        "_hs=json.loads((OUT/'scope.json').read_text());_hi=json.loads((OUT/'inventory.json').read_text())\n"
        "        exigir_igual(_hs==scope,_hs,scope,'Candidato o alcance previo diferente','scope')\n"
        "        exigir_igual(_hi==INV,_hi,INV,'Candidato o alcance previo diferente','inventory')")
    rep("qr,qs,q=prior_signed('gold_quality');need(q==quality,'Quality distinta')",
        "qr,qs,q=prior_signed('gold_quality');exigir_igual(q==quality,q,quality,'Quality distinta','gold_quality')")

    # 3. Conteos posteriores al MERGE.
    rep("need(x.num_rows==n-(56 if t=='mercado_valor_diario' else 0) and x.labels.get('version_gold')==OLD,'BigQuery base distinta '+t)",
        "need(x.num_rows==n and x.labels.get('version_gold')==OLD,'BigQuery post-MERGE distinta '+t)")
    rep("num_rows==0,'Staging BigQuery no vacio')", "num_rows==56,'Staging BigQuery distinto de 56')")

    # 2. Jobs BigQuery: los 5 terminados por la recuperacion 02 (no se presenta ninguno).
    rep("try:bq.get_job(ids.job_id(p,op));raise RuntimeError('Job previo detectado '+op)\n            except NotFound:pass",
        "j=bq.get_job(ids.job_id(p,op));need(j.state=='DONE' and not j.error_result,'Job BigQuery no terminal tras recuperacion 02: '+op)")

    # 4. Lo que dejo la recuperacion.
    rep("need({n for n in names if n.startswith('bvl-f8-002-')}=={'bvl-f8-002-bigquery'},'Jobs posteriores o faltantes')",
        "need({n for n in names if n.startswith('bvl-f8-002-') and not n.startswith('bvl-f8-002-bigquery-recuperacion-')}=={'bvl-f8-002-bigquery'},'Jobs posteriores o faltantes')")
    rep("need(not wx.get('executions') and not wx.get('nextPageToken'),'Workflow ya ejecutado')",
        WF_HIST.strip('\n').replace('\n', '\n        '))
    # Evidencia legitima del checkpoint: lo que runjob('bigquery') guardo antes de fallar (s25tq).
    rep("'bigquery_job.json','bigquery_create_submission.json','bigquery_create_operation.json'}",
        "'bigquery_job.json','bigquery_create_submission.json','bigquery_create_operation.json',"
        "'bigquery_workflow_intent.json','bigquery_workflow_submission.json','bigquery_workflow_terminal.json'}")
    rep("        for st in ('bigquery','transferir','registro','etiquetas','reconciliar','persistir'):\n            need(not glist(AUDIT+'remote_jobs/'+st+'/'),'Evidencia remota de etapa '+st)",
        "        for st in ('transferir','registro','etiquetas','reconciliar','persistir'):\n            need(not glist(AUDIT+'remote_jobs/'+st+'/'),'Evidencia remota de etapa '+st)")
    rep("==expected_bqa,'Autorizacion BigQuery distinta');verify_window(bqa)", "==expected_bqa,'Autorizacion BigQuery distinta')")
    rep("==expected_doc,'Entrada firmada distinta');verify_window(doc)", "==expected_doc,'Entrada firmada distinta')")
    rep("{x.name.rsplit('/',1)[-1] for x in glist(AUTH)}", "{x.name.rsplit('/',1)[-1] for x in glist(AUTH) if '/recovery/' not in x.name}")
    rep("int(j.get('executionCount',0))==0 and int(j['template'].get('taskCount',1))==1,",
        "int(j.get('executionCount',0))==1 and str((j.get('latestCreatedExecution') or {}).get('name','')).rsplit('/',1)[-1]=='bvl-f8-002-bigquery-s25tq'"
        " and (j.get('latestCreatedExecution') or {}).get('completionStatus')=='EXECUTION_FAILED' and int(j['template'].get('taskCount',1))==1,")
    rep("need(not ex.get('executions') and not ex.get('nextPageToken'),'BigQuery ya ejecutado')",
        "need(len(ex.get('executions',[]))==1 and not ex.get('nextPageToken') and ex['executions'][0]['name'].rsplit('/',1)[-1]=='bvl-f8-002-bigquery-s25tq'"
        " and int(ex['executions'][0].get('failedCount',0))==1 and int(ex['executions'][0].get('succeededCount',0))==0,'Ejecucion BigQuery original inesperada')")
    rep("        verify_window(doc);verify_window(bqa)\n        runjob('bigquery',jid)\n",
        "        # BigQuery cerrado por la recuperacion 02 (RECONCILE y VERIFY_COMMIT); no se ejecuta de nuevo.\n"
        "        rec02,rec02raw=obj(AUDIT+'recoveries/bigquery/02/receipt.json');rec02d=json.loads(rec02raw)\n"
        "        need(rec02d['schema_version']=='BVL-F8-BIGQUERY-RECOVERY-RECEIPT-v2' and rec02d['load_reused'] and rec02d['merge_reused'] and rec02d['result']['status']=='SEQUENCE_VALIDATED_CANDIDATE','Recuperacion 02 no acreditada')\n")
    rep("CERRAR_F8')", "CERRAR_F8_BLOQUE4')")

    # 5. Renovacion controlada de los 16 permisos operativos previos (PREVIOUS_EXPIRY vencido).
    #    Mismo alcance exacto; solo cambia el timestamp. Vencimiento explicito, confirmacion escrita,
    #    evidencia en ROOT/renovacion_bloque4/ y retiro al final con revoke() (usa GRANTS).
    rep("        EXPIRY=PREVIOUS_EXPIRY; TERMINAL={}\n"
        "        need(datetime.now(timezone.utc)<datetime.fromisoformat(EXPIRY.replace('Z','+00:00')),'Permisos anteriores vencidos; no renovar implicitamente')\n"
        "        for tag,row in PREVIOUS_GRANTS.items():\n"
        "            need(policy_has(row),'Permiso previo no vigente: '+tag)\n"
        "            GRANTS.append(row)\n",
        "        NUEVO=os.environ.get('BVL_F8_RENOVAR_HASTA','').strip()\n"
        "        need(re.fullmatch(r'\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}Z',NUEVO) is not None,'Defina BVL_F8_RENOVAR_HASTA (UTC, YYYY-MM-DDTHH:MM:SSZ)')\n"
        "        ahora=datetime.now(timezone.utc);nuevo_dt=datetime.fromisoformat(NUEVO.replace('Z','+00:00'))\n"
        "        need(ahora+timedelta(minutes=30)<=nuevo_dt<=ahora+timedelta(hours=8),'Vencimiento renovado fuera de 30 min a 8 h')\n"
        "        EXPIRY=NUEVO; TERMINAL={}\n"
        "        REN=(_SIM_DIR if SIM else ROOT/'renovacion_bloque4');REN.mkdir(exist_ok=True)\n"
        "        confirm(f'Se renovaran {len(PREVIOUS_GRANTS)} permisos operativos con el mismo alcance (vencian {PREVIOUS_EXPIRY}) hasta {NUEVO}.','RENOVAR_PERMISOS')\n"
        "        for tag,row in sorted(PREVIOUS_GRANTS.items()):\n"
        "            viejo=row['condition'];nueva=viejo.replace(\"timestamp('\"+PREVIOUS_EXPIRY+\"')\",\"timestamp('\"+NUEVO+\"')\")\n"
        "            need(nueva!=viejo and nueva.count(NUEVO)==1 and nueva.replace(NUEVO,PREVIOUS_EXPIRY)==viejo,'Condicion IAM no renovable: '+tag)\n"
        "            nrow={**row,'condition':nueva}\n"
        "            (REN/('iam_intent_'+tag+'.json')).write_bytes(enc(nrow))\n"
        "            if SIM:\n"
        "                log('[SIMULACION] renovaria',tag,NUEVO);GRANTS.append(nrow);continue\n"
        "            base_cmd={'project':['projects'],'bucket':['storage','buckets'],'account':['iam','service-accounts']}[row['kind']]\n"
        "            if policy_has(row):gc(*base_cmd,'remove-iam-policy-binding',row['resource'],'--member=serviceAccount:'+row['sa'],'--role='+row['role'],'--condition='+viejo)\n"
        "            if not policy_has(nrow):gc(*base_cmd,'add-iam-policy-binding',row['resource'],'--member=serviceAccount:'+row['sa'],'--role='+row['role'],'--condition='+nueva)\n"
        "            need(policy_has(nrow),'Permiso renovado no aplicado: '+tag)\n"
        "            (REN/('iam_applied_'+tag+'.json')).write_bytes(enc(nrow))\n"
        "            GRANTS.append(nrow);log('PERMISO_RENOVADO',tag,NUEVO)\n")
    # 6. IAM de Cloud Run Jobs por REST (getIamPolicy/setIamPolicy, politica v3), sin gcloud --condition.
    rep("def runjob(stage,jid,workflow=True):\n", RUN_IAM + "\ndef runjob(stage,jid,workflow=True):\n")
    rep("gc('run','jobs','add-iam-policy-binding',jid,'--region='+R,'--member=serviceAccount:'+ORCH,'--role=roles/run.invoker','--condition='+rc)",
        "run_iam(jid,'add','serviceAccount:'+ORCH,'roles/run.invoker',rc)")
    rep("for role_ in ('roles/run.invoker',):gc('run','jobs','remove-iam-policy-binding',jid,'--region='+R,'--member=serviceAccount:'+ORCH,'--role='+role_,'--condition='+rc)",
        "run_iam(jid,'remove','serviceAccount:'+ORCH,'roles/run.invoker',rc)")

    # 4. Recibos de la recuperacion 02 fijados por generacion y SHA-256 acreditados.
    rep("        rec02,rec02raw=obj(AUDIT+'recoveries/bigquery/02/receipt.json');rec02d=json.loads(rec02raw)\n",
        "        rec02,rec02raw=obj(AUDIT+'recoveries/bigquery/02/receipt.json');rec02d=json.loads(rec02raw)\n"
        f"        need(rec02['generation']=='{REC02_GEN}' and rec02['sha256']=='{REC02_SHA}','Recibo recuperacion 02 distinto del acreditado')\n"
        "        std02,_=obj(AUDIT+'remote_jobs/bigquery/receipt.json')\n"
        f"        need(std02['generation']=='{STD02_GEN}' and std02['sha256']=='{STD02_SHA}','Recibo estandar BigQuery distinto del acreditado')\n"
        "        need(not blob(client(),AUDIT+'recoveries/bigquery/02/error.json').exists(retry=None),'Recuperacion 02 con error')\n"
        f"        need(obj(AUDIT+'remote_jobs/bigquery/claim.json')[0]['generation']=='{CLAIM_GEN}','Claim original alterado')\n")

    # 3. Confirmaciones independientes antes de firmar y de ejecutar cada batch ML.
    rep("    ml_auth('procesar');r,res,p,rep=execute('procesar');",
        "    confirm('Se FIRMARA con KMS Quality la autorizacion ML de PROCESAMIENTO (etapa ml, sin escritura final).','FIRMAR_ML_PROCESAR')\n"
        "    ml_auth('procesar')\n"
        "    confirm('Se EJECUTARA el batch ML de PROCESAMIENTO en Dataproc Serverless (consume credito).','EJECUTAR_ML_PROCESAR')\n"
        "    r,res,p,rep=execute('procesar');")
    rep("cp={'attempt_id':attempts['procesar'],'result':r,'reporte':p,'predicciones':fp};ml_auth('publicar',cp)",
        "cp={'attempt_id':attempts['procesar'],'result':r,'reporte':p,'predicciones':fp}\n"
        "    confirm('Se FIRMARA con KMS Quality la autorizacion ML de PUBLICACION del checkpoint '+attempts['procesar']+' (escritura final).','FIRMAR_ML_PUBLICAR')\n"
        "    ml_auth('publicar',cp)")
    rep("    rr,published,pp,preport=execute('publicar');",
        "    confirm('Se EJECUTARA el batch ML de PUBLICACION (MERGE final en gold_analytics.ml_*).','EJECUTAR_ML_PUBLICAR')\n"
        "    rr,published,pp,preport=execute('publicar');")

    # 7. Retiro verificado de los permisos de la recuperacion 02 antes del revoke final.
    rep("def runjob(stage,jid,workflow=True):\n", RETIRO_REC02 + "\ndef runjob(stage,jid,workflow=True):\n")
    rep("        no_active();revoke();save('CIERRE_FASE8.json'", "        no_active();retirar_recovery02();revoke();save('CIERRE_FASE8.json'")
    # 8. Modo simulacion (BVL_F8_SIMULAR=1): ensayo integral con evidencias reales, sin escrituras.
    rep("if __name__=='__main__':\n    try: main()\n    except Exception as e:\n",
        SIM_BLOCK + "if __name__=='__main__':\n    try: main()\n"
        "    except SimulacionTerminada as s:\n"
        "        log('SIMULACION_OK_SIN_CAMBIOS | arranque, preflight, renovacion simulada y verificaciones completas | detenida antes de:',str(s));sys.exit(0)\n"
        "    except Exception as e:\n")
    rep("        if OUT.exists():\n            try:save('error_'", "        if OUT.exists() and not SIM:\n            try:save('error_'")
    compile(t, 'cerrar_fase8_002_bloque4.py', 'exec')
    return t


DIAGNOSTICO = r'''def diferencias(a,b,ruta='$',out=None,limite=500):
    out=[] if out is None else out
    if len(out)>=limite:return out
    if isinstance(a,dict) and isinstance(b,dict):
        for k in sorted(set(a)|set(b),key=str):
            if k not in a:out.append((ruta+'.'+str(k),'<ausente>',b[k]))
            elif k not in b:out.append((ruta+'.'+str(k),a[k],'<ausente>'))
            else:diferencias(a[k],b[k],ruta+'.'+str(k),out,limite)
    elif isinstance(a,(list,tuple)) and isinstance(b,(list,tuple)):
        if len(a)!=len(b):out.append((ruta+'.length',len(a),len(b)))
        for i,(x,y) in enumerate(zip(a,b)):diferencias(x,y,ruta+'['+str(i)+']',out,limite)
    elif a!=b or type(a)!=type(b):out.append((ruta,a,b))
    return out

def exigir_igual(ok,historico,observado,mensaje,nombre):
    """Misma comparacion que antes (ok); si falla deja el detalle por ruta JSON y detiene igual."""
    if ok:return
    difs=diferencias(json.loads(json.dumps(historico,default=str)),json.loads(json.dumps(observado,default=str)))
    d=(_SIM_DIR if SIM else ROOT/'diagnostico_bloque4');d.mkdir(parents=True,exist_ok=True)
    f=d/(nombre+'_diferencias.json');f.write_bytes(enc([{'ruta':r,'historico':h,'observado':o} for r,h,o in difs]))
    for r,h,o in difs[:60]:log('DIFERENCIA',nombre,r,'| historico:',json.dumps(h,default=str)[:400],'| observado:',json.dumps(o,default=str)[:400])
    log('DIFERENCIAS_TOTALES',nombre,len(difs),'| detalle:',f)
    need(False,mensaje)
'''

SIM_BLOCK = r'''class SimulacionTerminada(Exception):
    pass
SIM=os.environ.get('BVL_F8_SIMULAR','')=='1'
if SIM:
    import tempfile as _sim_tmp
    _SIM_DIR=Path(_sim_tmp.mkdtemp(prefix='bvl_f8_simulacion_'))
    _gc_real,_api_real=gc,api
    _MUT={'add-iam-policy-binding','remove-iam-policy-binding','set-iam-policy','asymmetric-sign','execute','deploy','create','delete','update','cancel','cp','rm','mv','submit'}
    def gc(*a):
        s=[str(x) for x in a]
        if any(t in _MUT for t in s):raise SimulacionTerminada('gcloud '+' '.join(s)[:300])
        return _gc_real(*a)
    def api(method,url,**kw):
        if method!='GET':raise SimulacionTerminada(method+' '+url)
        return _api_real(method,url,**kw)
    def create(cl,u,raw,ctype='application/json'):raise SimulacionTerminada('crear '+u)
    def save(n,d):
        raw=d if isinstance(d,bytes) else enc(d);(_SIM_DIR/n).write_bytes(raw);return _SIM_DIR/n
    def confirm(text,word):log('[SIMULACION] se pediria '+word+' | '+text)
    log('MODO SIMULACION: sin escrituras GCS, IAM, KMS ni ejecuciones; evidencia local en',_SIM_DIR)
'''


# Ejecucion historica unica del workflow Gold (bigquery, 29/11 23:05): SUCCEEDED con BLOCK_AND_RECOVER
# porque el job s25tq fallo. Se valida contra los tres archivos del checkpoint y contra la API.
WF_HIST = r'''
wi=json.loads((OUT/'bigquery_workflow_intent.json').read_text());ws=json.loads((OUT/'bigquery_workflow_submission.json').read_text());wt=json.loads((OUT/'bigquery_workflow_terminal.json').read_text())
need(wi=={'workflow':WF,'stage':'bigquery','job':'bvl-f8-002-bigquery'},'Intencion workflow BigQuery distinta')
arg={'run_id':run,'attempt_id':att,'stage':'bigquery'}
need(ws.get('name') and ws.get('name')==wt.get('name') and ws['name'].rsplit('/executions/',1)[0].endswith('/workflows/'+WF),'Envio workflow BigQuery distinto')
need(json.loads(ws.get('argument') or json.dumps(arg))==arg and json.loads(wt.get('argument') or '{}')==arg,'Argumento workflow BigQuery distinto')
need(wt.get('state')=='SUCCEEDED' and json.loads(wt.get('result') or '{}').get('status')=='BLOCK_AND_RECOVER','Terminal workflow BigQuery distinto')
xs=wx.get('executions',[]);need(len(xs)==1 and not wx.get('nextPageToken') and xs[0].get('name')==wt['name'] and xs[0].get('state')=='SUCCEEDED','Workflow con ejecuciones distintas de la historica')
'''

REC02_GEN, REC02_SHA ='1796002251032265', 'fec8dbe44c3e64e11e69131a4c813ffda7e4b36be89a96b46b79dc00fa605e44'
STD02_GEN, STD02_SHA = '1796002251432973', '44eebf057f348a1de6e8dc3abfef822c95b99d71a24654ba5498d4cf5ca0a66d'
CLAIM_GEN = '1795993531436124'

RUN_IAM = r'''def run_iam(jid,accion,member,role,condition):
    """IAM de Cloud Run Job por REST v2 con politica version 3 (condiciones temporales) y verificacion."""
    need(accion in ('add','remove') and condition.startswith('^@^title=') and '@expression=' in condition,'IAM Cloud Run invalido')
    title,expr=condition[len('^@^title='):].split('@expression=',1)
    need(member=='serviceAccount:'+ORCH and role=='roles/run.invoker' and title.startswith('F8Close002'),'IAM Cloud Run fuera de alcance')
    m=re.fullmatch(r"request\.time < timestamp\('([^']+)'\)",expr);need(m is not None,'Condicion IAM Cloud Run no temporal')
    if accion=='add':need(datetime.now(timezone.utc)<datetime.fromisoformat(m.group(1).replace('Z','+00:00')),'Condicion IAM Cloud Run vencida')
    url=RH+'/'+JROOT+'/'+jid;cond={'title':title,'expression':expr}
    def leer():return api('GET',url+':getIamPolicy',params={'options.requestedPolicyVersion':3})
    def es(b):return b.get('role')==role and b.get('condition')==cond
    pol=leer();binds=[dict(b) for b in pol.get('bindings',[])]
    if accion=='add':
        if not any(es(b) and member in b.get('members',[]) for b in binds):binds.append({'role':role,'members':[member],'condition':cond})
    else:
        nuevos=[]
        for b in binds:
            if es(b):
                ms=[x for x in b.get('members',[]) if x!=member]
                if ms:nuevos.append({**b,'members':ms})
            else:nuevos.append(b)
        binds=nuevos
    politica={'version':3,'bindings':binds}
    if pol.get('etag'):politica['etag']=pol['etag']
    api('POST',url+':setIamPolicy',json={'policy':politica})
    despues=leer();presente=any(es(b) and member in b.get('members',[]) for b in despues.get('bindings',[]))
    need(presente==(accion=='add'),'Politica IAM Cloud Run no verificada: '+jid+' '+accion)
    otros=lambda p:sorted(json.dumps(b,sort_keys=True) for b in p.get('bindings',[]) if not es(b))
    need(otros(despues)==otros(pol),'setIamPolicy altero otros bindings: '+jid)
    log('IAM_CLOUD_RUN',accion,jid,title)
    return despues
'''

RETIRO_REC02 = r'''def retirar_recovery02():
    """Retira y verifica los permisos temporales concedidos para la recuperacion BigQuery 02."""
    patron=re.compile(r'(?i)(recovery|recuperacion|rec)[_-]?0?2')
    fuentes=[('project',P,['projects']),('bucket','gs://bvl26-control-7f3a9c',['storage','buckets']),('bucket','gs://bvl26-gold-7f3a9c',['storage','buckets'])]
    def encontrados():
        out=[]
        for kind,res,base in fuentes:
            pol=json.loads(gc(*base,'get-iam-policy',res,'--format=json'))
            for b in pol.get('bindings',[]):
                t=(b.get('condition') or {}).get('title','')
                for mbr in b.get('members',[]):
                    if mbr=='serviceAccount:'+BQSA and patron.search(t):out.append((kind,res,base,mbr,b['role'],b['condition']))
        return out
    lista=encontrados()
    if not lista:
        confirm('No se encontraron bindings Recovery02 de sa-bvl-bigquery (titulo con recovery/recuperacion 02). Verifique manualmente.','SIN_PERMISOS_RECOVERY02')
        return []
    for x in lista:log('PERMISO_RECOVERY02',x[1],x[4],x[5].get('title'))
    confirm(f'Se retiraran {len(lista)} permisos Recovery02 de sa-bvl-bigquery.','RETIRAR_RECOVERY02')
    for kind,res,base,mbr,ro,cond in lista:
        gc(*base,'remove-iam-policy-binding',res,'--member='+mbr,'--role='+ro,'--condition=^@^title='+cond['title']+'@expression='+cond['expression'])
    need(not encontrados(),'Permisos Recovery02 no retirados')
    save('recovery02_permisos_retirados.json',[{'recurso':x[1],'rol':x[4],'condicion':x[5]} for x in lista])
    log('PERMISOS_RECOVERY02_RETIRADOS',len(lista));return lista
'''


def main():
    origen = Path(sys.argv[1]).read_bytes()
    texto = generar(origen.decode('utf-8'))
    salida = AQUI / 'cerrar_fase8_002_bloque4.py'
    salida.write_bytes(texto.encode('utf-8'))
    print('origen  ', sha(origen))
    print('generado', sha(texto.encode('utf-8')), salida)


if __name__ == '__main__':
    main()
