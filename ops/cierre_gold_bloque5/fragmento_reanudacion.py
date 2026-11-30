# ===== REANUDACION BLOQUE 5: desde persistir, reutilizando las etapas completadas =====
# Fragmento insertado por generar_reanudacion.py en lugar del main() del Bloque 4. No es ejecutable solo:
# usa los helpers, constantes y finish_ml() del Bloque 4 (verbatim). No repite LOAD, MERGE, transferir,
# registro, etiquetas ni reconciliar; no borra ni modifica claims; no reutiliza autorizaciones vencidas.
RUN5='bvl-cotizaciones-20261127-caaf78e014-20261129T070055Z';ATT5='gold-t22-20261129T220000Z';BATCH5='bvl-gold-t21-20261129-002'
NEW5='v02-gold-t21-20261129'
REN4_EXPIRY='2026-11-30T06:00:00Z'
BOOT_V2_SHA='a3130919ac2ac3f1cf6d5f28e9e1d36c6ebf6c00e7b6d0546b55bf3025405f57'
ADAPTER_V2_SHA='6651769ade73a3c4c9aefd23dcc0ceddc96f90a299da52d6158b307e6e4d3f7a'
ESTADOS={'transferir':'PHYSICAL_PUBLICATION_CANDIDATE','registro':'REGISTRY_CAS_VERIFIED','etiquetas':'BIGQUERY_LABELS_VERIFIED','reconciliar':'FINAL_READONLY_REVIEW_READY'}
# Objetos reutilizados, fijados por generacion y SHA-256 (lectura del 2026-11-30). Cualquier cambio detiene.
PINS={
 'AUDIT/remote_jobs/exclusion/claim.json':('1795989834961292','e712f94a1dbf764792da1bd85e7455e804de85f890ca45be878fee449f5ac74f'),
 'AUDIT/remote_jobs/exclusion/receipt.json':('1795989836674394','b579d7842c4b4c4bbb8ca809f75045648ab678a03688c4f9c4a69fa5b118e370'),
 'AUDIT/remote_jobs/bigquery/claim.json':('1795993531436124','43cc7a051b317eebe6dded3969151c4290dbd56ede951534ccecddb98f215289'),
 'AUDIT/remote_jobs/bigquery/receipt.json':('1796002251432973','44eebf057f348a1de6e8dc3abfef822c95b99d71a24654ba5498d4cf5ca0a66d'),
 'AUDIT/remote_jobs/transferir/claim.json':('1796006445633067','d45d55d153f7965c1cdb9284fc1761bb8320c7f124339f6137f07134f0dcceac'),
 'AUDIT/remote_jobs/transferir/receipt.json':('1796006473629712','6f9d502ee7d6c03be75208692df18d91192fd4f50083fa3694001a7de9ebab4f'),
 'AUDIT/remote_jobs/registro/claim.json':('1796006697531035','9fdd01711004e3a393ed163c06253cde62bbe01dabaa74a92634a7877ce9a337'),
 'AUDIT/remote_jobs/registro/receipt.json':('1796006702530915','e7eccfc291cb37d8a6653ede5c929ebfff0d1bb812b4d7c773e608a1fc66cd79'),
 'AUDIT/remote_jobs/etiquetas/claim.json':('1796006809339972','22bd806726a6f99a58cc92d7d4b76a93b658a71f5688748ece7ea69ccf65033d'),
 'AUDIT/remote_jobs/etiquetas/receipt.json':('1796006811834529','1e5e3132116a14c6828ca29a27e310b8c0d1a9b65abb3ae3f156930a1a654484'),
 'AUDIT/remote_jobs/reconciliar/claim.json':('1796006918737611','57a19ebe8c24bad259ffddd8e91b5d5e10cbb729726ea08ffe0274d25b1ce1ad'),
 'AUDIT/remote_jobs/reconciliar/receipt.json':('1796009258430726','f51ddec272c256f7f0c22d43615ccdbe75c0b30980e4cd2acca7e2cc8b9fc029'),
 'AUDIT/remote_jobs/reconciliar/recoveries/01/claim.json':('1796009252534232','74ebc86ef420ecbbf0375f8d9a9ea57b791a29ab8091d76785c25150bd4644b4'),
 'AUDIT/remote_jobs/reconciliar/recoveries/01/receipt.json':('1796009258032912','15ec14b1e04ebcd9f74fab520d68b8e4d160bba5717631c74f54836485e51b90'),
 'AUDIT/recoveries/bigquery/02/receipt.json':('1796002251032265','fec8dbe44c3e64e11e69131a4c813ffda7e4b36be89a96b46b79dc00fa605e44'),
 'AUTH/recovery/reconciliar-03/recovery_authorization.json':('1796008652079644','3cae9598ec4ae2a662ed4440aac52d4b306ccf69fcfadb38e60c6feeed725c30'),
 'AUTH/recovery/reconciliar-03/recovery_authorization.sig':('1796008654073795','397e7026c21dd8c51495e96c60112a3c8a6656a55e0b2eff1f64cc32eb4dc112'),
 'AUTH/recovery/bigquery-02/bigquery_authorization_renovada.json':('1796001932057587','4c5ec7f108efd5daf9ff02d21d98721c58d3003564361162be07418e96571fb6'),
 'AUTH/recovery/bigquery-02/bigquery_authorization_renovada.sig':('1796001935534885','bbb3204c5ca84288a9f634b2e71883678fc9bc56eaa5a16cff25ec86fd9987d6'),
 'AUTH/registry_reference.json':('1796006844316217','51b0d53c6f405a4d341446b7330163f15164ea6597f135b1d9415a9563a8249a'),
 'C/version_registry/gold/current.json':('1796006702007816','9c42c3f8e29d49c5d84612e3fab69cf113a579e957d11dfe3f0503d53ebd993a'),
 'AUTH/transferir_input.json':('1796006371169660','8297fec96913409b0488008d178c935a3eea8614d09febc90cb94ecabc62c336'),
 'AUTH/transferir_input.sig':('1796006371499558','3a904e34713c0e59f6e7df2d83d441d7bda6f3cb374162e76933d093a218f157'),
 'AUTH/registro_input.json':('1796006626947216','7ca695d1f507c6a593cb8d2f191869305b7dfd1a505c1141c94f826c5168ca61'),
 'AUTH/registro_input.sig':('1796006627191278','d47b31f9311b2282d6f28fb814d8816cf4cf22fa42027014fa4d3a4d8cfd03cc'),
 'AUTH/etiquetas_input.json':('1796006739350328','b52c9b543d6bda6345d56540ae445e777f619d07590d8d469943d845d0a65faf'),
 'AUTH/etiquetas_input.sig':('1796006739601407','defab9ed9052e2c2e6dac528cceb83359d98b85d4476d74564861db017c967db'),
 'AUTH/reconciliar_input.json':('1796006847408477','7ff5ad4db010871897dafb07b982a9c58d7b362ed2c7a0bc5c566c16b6a26ceb'),
 'AUTH/reconciliar_input.sig':('1796006847669534','323ef00776a036d50032561a076edc136472e03172a21204fbd46479afd40455'),
}
# Las 25 autorizaciones del cierre productivo ya emitidas (fuera de recovery/), y las previas de recovery/.
AUTH_25={n+s for n in ('transferir','registro','etiquetas') for s in ('_authorization.json','_authorization.sig','_datos.json','_input.json','_input.sig')}|{
    'bigquery_authorization.json','bigquery_authorization.sig','bigquery_datos.json','bigquery_input.json','bigquery_input.sig',
    'gold_quality.json','gold_quality.sig','reconciliar_input.json','reconciliar_input.sig','registry_reference.json'}
RECOVERY_PREVIAS={'recovery/bigquery-01/recovery_authorization.json','recovery/bigquery-01/recovery_authorization.sig',
    'recovery/bigquery-02/bigquery_authorization_renovada.json','recovery/bigquery-02/bigquery_authorization_renovada.sig',
    'recovery/bigquery-02/recovery_authorization.json','recovery/bigquery-02/recovery_authorization.sig',
    'recovery/reconciliar-03/recovery_authorization.json','recovery/reconciliar-03/recovery_authorization.sig'}
OPAUTH_DIR='recovery/persistir-04/';OPAUTH='bigquery_authorization_renovada'
NUEVOS_PERSISTIR={'persistir_input.json','persistir_input.sig','official_result.json','official_result.sig',OPAUTH_DIR+OPAUTH+'.json',OPAUTH_DIR+OPAUTH+'.sig'}
NUEVOS_LIBERAR={'release_authorization.json','release_authorization.sig'}
EJECUCIONES_WF={'bad7733f-9d1d-455e-af4f-7eea920f6382','04a01141-37ee-40ee-8d4f-e4300e71d271','9ecb1407-bea3-46ae-aa72-d9f2d6a28200',
    '200d6303-f4aa-4831-9502-707e2b2bcce6','b73aae20-9e33-4cc8-a677-109af63fa6a8'}
JOBS_PREVIOS={'bvl-f8-002-'+s for s in ('bigquery','transferir','registro','etiquetas','reconciliar')}
# Inventario de los 16 permisos del Bloque 4 (vencidos 06:00Z): se renuevan solo los necesarios para lo que falta.
RENOVAR={'BQControlRead':'persistir: lee entradas firmadas, registro, lock/claim y PEM (sa-bvl-bigquery)',
    'BQAudit':'persistir: crea claim/receipt de la etapa y resultado_run.json(.sig) (sa-bvl-bigquery)',
    'BQDataRead':'persistir: verifica los 101 Parquet de la version Gold publicada (sa-bvl-bigquery)',
    'BQRead':'persistir: lee metadatos, conteos y etiquetas de las tablas Gold (sa-bvl-bigquery)',
    'BQSubmit':'persistir: recupera los 5 jobs BigQuery propios y el resultado de verify_commit (sa-bvl-bigquery)',
    'OrchOperationsRead':'workflow bvl-gold-t22-cierre-002: consulta la ejecucion del job persistir (sa-bvl-orchestrator)',
    'RelControlRead':'liberar: lee autorizacion de liberacion, resultado oficial, evidencias y PEM (sa-bvl-release)',
    'RelAudit':'liberar: crea release_intent.json y release_receipt.json (sa-bvl-release)',
    'ReleaseLock':'liberar: elimina unicamente locks/.../active.json; el claim se conserva (sa-bvl-release)'}
NO_RENOVAR={'GoldControlRead':'transferir/registro completados (sa-bvl-gold)','GoldAudit':'transferir/registro completados (sa-bvl-gold)',
    'GoldCAS':'registro completado (sa-bvl-gold)','GoldVersionCreate':'transferir completado (sa-bvl-gold)',
    'GoldDataRead':'transferir completado (sa-bvl-gold)','BQWrite':'MERGE completado; persistir no escribe en BigQuery',
    'BQLabel':'etiquetas completadas'}
DETENER=os.environ.get('BVL_F8_DETENER_EN','').strip()

def ruta_pin(clave):
    base,resto=clave.split('/',1)
    return {'AUDIT':AUDIT,'AUTH':AUTH,'C':C}[base]+resto
def fijado(clave):
    r,raw=obj(ruta_pin(clave));g,h=PINS[clave]
    need(r['generation']==g and r['sha256']==h,'Objeto reutilizado alterado: '+clave);return r,raw
def nombres(prefijo):
    b,n=prefijo[5:].split('/',1);return {x.name[len(n):] for x in glist(prefijo)}
def existe(u):return blob(client(),u).exists(retry=None)

def construir_boot_v2():
    BOOT_A_B_INSERTADOS
    return BOOT

def renovacion_previa():
    """Filas IAM reales aplicadas por el Bloque 4 (renovacion_bloque4/): 16 permisos con vencimiento 06:00Z."""
    d=ROOT/'renovacion_bloque4';need(d.is_dir() and not d.is_symlink(),'No existe renovacion_bloque4: no se conoce el alcance IAM previo')
    intents={f.name[len('iam_intent_'):-5]:json.loads(f.read_text()) for f in d.glob('iam_intent_*.json')}
    applied={f.name[len('iam_applied_'):-5]:json.loads(f.read_text()) for f in d.glob('iam_applied_*.json')}
    need(set(intents)==set(RENOVAR)|set(NO_RENOVAR) and intents==applied,'Renovacion Bloque 4 incompleta o distinta')
    for tag,row in intents.items():
        need(set(row)=={'kind','resource','sa','role','condition'} and row['kind'] in ('project','bucket','account'),'Formato IAM previo incompatible: '+tag)
        m=re.fullmatch(r"\^@\^title=F8Close002"+tag+r"@expression=.*request\.time < timestamp\('([^']+)'\)",row['condition'])
        need(m is not None and m.group(1)==REN4_EXPIRY,'Vencimiento previo distinto de '+REN4_EXPIRY+': '+tag)
    return intents

def renovada(row):
    nueva=row['condition'].replace("timestamp('"+REN4_EXPIRY+"')","timestamp('"+EXPIRY+"')")
    need(nueva!=row['condition'] and nueva.count(EXPIRY)==1 and nueva.replace(EXPIRY,REN4_EXPIRY)==row['condition'],'Condicion IAM no renovable')
    return {**row,'condition':nueva}

def politica(row):
    cmds={'project':['projects','get-iam-policy',row['resource']],'bucket':['storage','buckets','get-iam-policy',row['resource']],'account':['iam','service-accounts','get-iam-policy',row['resource']]}
    return json.loads(gc(*cmds[row['kind']],'--format=json'))
def mismos_titulo(row):
    """Condiciones vigentes en la politica con el mismo rol, miembro y titulo F8Close002<tag>, con cualquier vencimiento."""
    titulo=row['condition'][len('^@^title='):].split('@expression=',1)[0]
    return [b['condition'] for b in politica(row).get('bindings',[]) if b.get('role')==row['role'] and 'serviceAccount:'+row['sa'] in b.get('members',[]) and (b.get('condition') or {}).get('title')==titulo]
def quitar(row,cond):
    base={'project':['projects'],'bucket':['storage','buckets'],'account':['iam','service-accounts']}[row['kind']]
    gc(*base,'remove-iam-policy-binding',row['resource'],'--member=serviceAccount:'+row['sa'],'--role='+row['role'],'--condition=^@^title='+cond['title']+'@expression='+cond['expression'])
def vencimiento(expr):
    m=re.findall(r"request\.time < timestamp\('([^']+)'\)",expr);need(len(m)>=1,'Condicion sin vencimiento');return min(m)

_PERMISOS={}
def url_rol(role):
    """IAM REST v1 (solo lectura): predefinidos roles/<id>; personalizados projects/<P>/roles/<id>. Sin --project."""
    need(re.fullmatch(r'roles/[A-Za-z0-9_.]+',role) is not None or re.fullmatch(r'projects/'+P+r'/roles/[A-Za-z0-9_.]+',role) is not None,'Rol no reconocido: '+role)
    return 'https://iam.googleapis.com/v1/'+role
def permisos_rol(role):
    if role not in _PERMISOS:
        d=api('GET',url_rol(role));need(d.get('name')==role and not d.get('deleted'),'Rol no disponible '+role)
        _PERMISOS[role]=set(d.get('includedPermissions',[]))
    return _PERMISOS[role]
def cubre(row,uri):
    """True si la condicion del binding alcanza el objeto (resource.name == / startsWith) en su bucket."""
    b,n=uri[5:].split('/',1);v=f'projects/_/buckets/{b}/objects/{n}'
    if row['kind']=='bucket' and row['resource']!='gs://'+b:return False
    expr=row['condition'].split('@expression=',1)[1]
    eq=re.findall(r"resource\.name\s*==\s*['\"]([^'\"]+)['\"]",expr);sw=re.findall(r"resource\.name\.startsWith\(\s*['\"]([^'\"]+)['\"]\s*\)",expr)
    if not eq and not sw:return row['kind']=='bucket'
    return v in eq or any(v.startswith(s) for s in sw)
def accesos_requeridos(official):
    lec,cre,bor='storage.objects.get','storage.objects.create','storage.objects.delete'
    ROOTAUTH=AUTH.rsplit('cierre_productivo/',1)[0];claim_lock=LOCK.rsplit('/active.json',1)[0]+f'/run_id={RUN5}/attempt_id={ATT5}/claim.json'
    bq=[(lec,AUTH+n) for n in ('bigquery_datos.json','registry_reference.json','persistir_input.json','persistir_input.sig','official_result.json','official_result.sig',OPAUTH_DIR+OPAUTH+'.json',OPAUTH_DIR+OPAUTH+'.sig')]
    bq+=[(lec,ROOTAUTH+'quality.pem'),(lec,C+'version_registry/gold/current.json'),(lec,LOCK),(lec,claim_lock)]
    bq+=[(cre,AUDIT+'remote_jobs/persistir/claim.json'),(cre,AUDIT+'remote_jobs/persistir/receipt.json'),(cre,official),(cre,official+'.sig')]
    rl=[(lec,AUTH+'release_authorization.json'),(lec,AUTH+'release_authorization.sig'),(lec,ROOTAUTH+'quality.pem'),(lec,LOCK),(lec,claim_lock),
        (lec,official),(lec,official+'.sig'),(lec,AUDIT+'release/terminal_jobs.json'),(cre,AUDIT+'release/release_intent.json'),
        (cre,AUDIT+'release/release_receipt.json'),(bor,LOCK)]
    rl+=[(lec,AUDIT+'remote_jobs/'+s+'/'+f) for s in ('exclusion','bigquery','transferir','registro','etiquetas','reconciliar','persistir') for f in ('claim.json','receipt.json')]
    return {BQSA:bq,REL:rl}
def inventario_permisos(prev,official):
    """Inventario exacto (renovar / retirar) y verificacion de que lo renovado alcanza cada objeto que se usara."""
    filas=[]
    for tag in sorted(prev):
        row=prev[tag];acc='RENOVAR' if tag in RENOVAR else 'RETIRAR_VENCIDO'
        filas.append({'tag':tag,'accion':acc,'motivo':RENOVAR.get(tag) or NO_RENOVAR[tag],'kind':row['kind'],'resource':row['resource'],'sa':row['sa'],'role':row['role'],
                      'condicion_actual':row['condition'],'condicion_nueva':renovada(row)['condition'] if acc=='RENOVAR' else None})
    faltan=[]
    for sa,accs in accesos_requeridos(official).items():
        rows=[prev[t] for t in RENOVAR if prev[t]['sa']==sa]
        for perm,uri in accs:
            if not any(cubre(r,uri) and perm in permisos_rol(r['role']) for r in rows):faltan.append({'sa':sa,'permiso':perm,'objeto':uri})
    doc={'vencimiento_nuevo':EXPIRY,'renovar':sorted(RENOVAR),'retirar_vencidos':sorted(NO_RENOVAR),'filas':filas,'accesos_sin_cobertura':faltan}
    save('inventario_permisos.json',doc)
    for f in filas:log('PERMISO',f['accion'],f['tag'],f['sa'],f['role'],f['resource'])
    for f in faltan:log('SIN_COBERTURA',f['sa'],f['permiso'],f['objeto'])
    need(not faltan,'Los permisos renovados no alcanzan '+str(len(faltan))+' accesos requeridos: ver inventario_permisos.json (no se renovo nada)')
    return doc

def renovar(prev):
    REN=(_SIM_DIR if SIM else OUT/'renovacion');REN.mkdir(exist_ok=True)
    for tag in sorted(RENOVAR):
        row=prev[tag];nrow=renovada(row);(REN/('iam_intent_'+tag+'.json')).write_bytes(enc(nrow))
        if SIM:log('[SIMULACION] renovaria',tag,EXPIRY);GRANTS.append(nrow);continue
        titulo,expr=nrow['condition'][len('^@^title='):].split('@expression=',1)
        for cond in mismos_titulo(row):
            if cond!={'title':titulo,'expression':expr}:quitar(row,cond)
        if not policy_has(nrow):
            base={'project':['projects'],'bucket':['storage','buckets'],'account':['iam','service-accounts']}[row['kind']]
            gc(*base,'add-iam-policy-binding',row['resource'],'--member=serviceAccount:'+row['sa'],'--role='+row['role'],'--condition='+nrow['condition'])
        need(policy_has(nrow) and len(mismos_titulo(row))==1,'Permiso renovado no aplicado o duplicado: '+tag)
        (REN/('iam_applied_'+tag+'.json')).write_bytes(enc(nrow));GRANTS.append(nrow);log('PERMISO_RENOVADO',tag,EXPIRY)

def retirar_no_renovados(prev):
    """Retira los 7 bindings del Bloque 4 que ya no se usan; solo si estan vencidos."""
    hecho=[]
    for tag in sorted(NO_RENOVAR):
        row=prev[tag]
        if SIM:log('[SIMULACION] retiraria vencido',tag);continue
        for cond in mismos_titulo(row):
            need(datetime.fromisoformat(vencimiento(cond['expression']).replace('Z','+00:00'))<=datetime.now(timezone.utc),'Binding no vencido, no se retira: '+tag)
            quitar(row,cond);hecho.append({'tag':tag,'resource':row['resource'],'role':row['role'],'condition':cond})
        need(not mismos_titulo(row),'Binding no retirado: '+tag)
    if not SIM:save('permisos_vencidos_retirados.json',hecho)
    log('PERMISOS_NO_RENOVADOS_RETIRADOS',len(hecho))

def verificar_checkpoint(ids):
    """Solo lectura. Acredita las etapas completadas y clasifica persistir, liberar y ML (PENDIENTE / COMPLETA)."""
    est={}
    for clave in PINS:fijado(clave)
    for st in ('transferir','registro','etiquetas','reconciliar'):
        ir,raw=fijado('AUTH/'+st+'_input.json');isr,sig=fijado('AUTH/'+st+'_input.sig');KEY.verify(sig,raw,ec.ECDSA(hashes.SHA256()))
        cr,craw=fijado('AUDIT/remote_jobs/'+st+'/claim.json');rr,rraw=fijado('AUDIT/remote_jobs/'+st+'/receipt.json');c=json.loads(craw);r=json.loads(rraw)
        need(c['stage']==r['stage']==st and c['input_sha256']==r['input_sha256']==sha(raw) and c['executor_commit']==GOLD and all(c[k]==CTX[k] for k in CTX),'Etapa no vinculada: '+st)
        need(r['result']['status']==ESTADOS[st],'Etapa no acreditada: '+st)
        est[st]={'input':ir,'doc':json.loads(raw),'result':r['result'],'claim':cr,'receipt':rr}
    for st in ('exclusion','bigquery'):
        cr,craw=fijado('AUDIT/remote_jobs/'+st+'/claim.json');rr,rraw=fijado('AUDIT/remote_jobs/'+st+'/receipt.json');c=json.loads(craw);r=json.loads(rraw)
        need(c['stage']==r['stage']==st and c['input_sha256']==r['input_sha256'],'Etapa no vinculada: '+st);est[st]={'claim':cr,'receipt':rr,'result':r['result']}
    need(est['bigquery']['result']['status']=='SEQUENCE_VALIDATED_CANDIDATE','BigQuery no reconciliado')
    need(not existe(AUDIT+'recoveries/bigquery/02/error.json') and not existe(AUDIT+'remote_jobs/reconciliar/recoveries/01/error.json'),'Recuperacion con error')
    # Recovery 03: recibo de recuperacion = recibo estandar, autorizacion operativa bigquery-02 y claim original intactos.
    rec=json.loads(fijado('AUDIT/remote_jobs/reconciliar/recoveries/01/receipt.json')[1]);rauth=fijado('AUTH/recovery/bigquery-02/bigquery_authorization_renovada.json')
    need(rec['schema_version']=='BVL-F8-GOLD-STAGE-RECOVERY-RECEIPT-v1' and rec['stage']=='reconciliar' and rec['result']==est['reconciliar']['result'] and rec['original_input_sha256']==PINS['AUTH/reconciliar_input.json'][1] and rec['original_claim']['generation']==PINS['AUDIT/remote_jobs/reconciliar/claim.json'][0] and rec['operational_authorization']['sha256']==rauth[0]['sha256'],'Recibo Recovery 03 distinto')
    recon=est['reconciliar']['result'];rin=est['reconciliar']['doc']
    need(recon['total_rows']==110255 and recon['authorization_sha256']==rauth[0]['sha256'] and recon['physical_inventory_verified'] is True,'Reconciliacion incompleta')
    need(est['transferir']['result']['verified_files']==101,'Transferencia Gold no acreditada')
    # Registro vigente = el publicado por la etapa registro = el citado por reconciliar.
    regref=json.loads(fijado('AUTH/registry_reference.json')[1]);cur,curraw=fijado('C/version_registry/gold/current.json')
    need(regref==est['registro']['result']['registry']==recon['registry']==onlyref(cur) and rin['files']['registro']['sha256']==PINS['AUTH/registry_reference.json'][1],'Registro vigente distinto')
    reg=json.loads(curraw);need(reg['quality_approved'] is True and reg['products']['mercado_valor_diario']['version_id']==NEW5 and all(reg[k]==CTX[k] for k in CTX),'Registro Gold distinto')
    newprefix=GB+'versions/mercado_valor_diario/version='+NEW5+'/';need(len([x for x in glist(newprefix) if x.name.endswith('.parquet')])==101,'Version Gold nueva sin 101 Parquet')
    datos=json.loads(read(client(),rin['files']['datos']));p=datos['parametros'];need(p['mercado_new_version']==NEW5 and all(p[k]==CTX[k] for k in CTX),'Parametros distintos')
    bq=bqc()
    for t,n in COUNTS.items():
        x=bq.get_table(f'{P}.gold_analytics.{t}');need(x.num_rows==n and x.labels.get('version_gold')==(NEW5 if t=='mercado_valor_diario' else OLD),'BigQuery distinta '+t)
    for op in ('load','precheck','merge','reconcile','verify_commit'):
        j=bq.get_job(ids.job_id(p,op));need(j.state=='DONE' and not j.error_result,'Job BigQuery no terminal: '+op)
    # Autorizaciones emitidas: exactamente las 25 + las propias de esta reanudacion.
    aut=nombres(AUTH);no_rec={n for n in aut if not n.startswith('recovery/')};recs=aut-no_rec
    need(AUTH_25<=no_rec<=AUTH_25|NUEVOS_PERSISTIR|NUEVOS_LIBERAR and RECOVERY_PREVIAS<=recs<=RECOVERY_PREVIAS|NUEVOS_PERSISTIR,'Autorizaciones inesperadas: '+str(sorted((no_rec-AUTH_25)|(recs-RECOVERY_PREVIAS))))
    jobs={x['name'].rsplit('/',1)[-1]:x for x in api('GET',RH+'/'+JROOT).get('jobs',[])}
    f8={n for n in jobs if n.startswith('bvl-f8-002-') and '-recuperacion-' not in n}
    need(JOBS_PREVIOS<=f8<=JOBS_PREVIOS|{'bvl-f8-002-persistir','bvl-f8-002-liberar'},'Jobs inesperados: '+str(sorted(f8-JOBS_PREVIOS)))
    wx=api('GET',WH+'/'+WROOT+'bvl-gold-t22-cierre-002/executions').get('executions',[]);ids_wx={x['name'].rsplit('/',1)[-1]:x for x in wx}
    need(EJECUCIONES_WF<=set(ids_wx) and all(ids_wx[i]['state']=='SUCCEEDED' for i in EJECUCIONES_WF),'Ejecuciones del workflow distintas')
    extra=[ids_wx[i] for i in set(ids_wx)-EJECUCIONES_WF]
    official=AUDIT.rsplit('attempt_id=',1)[0]+'resultado_run.json';est['official']=official
    # persistir
    marcas=[existe(AUDIT+'remote_jobs/persistir/claim.json'),existe(AUDIT+'remote_jobs/persistir/receipt.json'),existe(official),'bvl-f8-002-persistir' in f8,bool(NUEVOS_PERSISTIR&aut),bool(extra)]
    if not any(marcas):est['persistir']='PENDIENTE'
    elif all(marcas) and NUEVOS_PERSISTIR<=aut and len(extra)==1 and extra[0]['state']=='SUCCEEDED' and json.loads(extra[0].get('argument') or '{}').get('stage')=='persistir':
        pin_,praw=obj(AUTH+'persistir_input.json');_,psig=obj(AUTH+'persistir_input.sig');KEY.verify(psig,praw,ec.ECDSA(hashes.SHA256()))
        cr,craw=obj(AUDIT+'remote_jobs/persistir/claim.json');rr,rraw=obj(AUDIT+'remote_jobs/persistir/receipt.json');c=json.loads(craw);r=json.loads(rraw)
        need(c['stage']==r['stage']=='persistir' and c['input_sha256']==r['input_sha256']==sha(praw) and r['result']['status']=='SIGNED_FINAL_RESULT_PERSISTED' and r['result']['result']['uri']==official,'Persistir no acreditado')
        est['persistir']='COMPLETA';est['persistir_evidencia']={'claim':cr,'receipt':rr,'result':r['result']}
    else:need(False,'Persistir parcial o incierto '+str(marcas)+': no reenviar; preparar recuperacion')
    # liberar
    lock=existe(LOCK);relobjs=nombres(AUDIT+'release/')
    if lock and not relobjs and 'bvl-f8-002-liberar' not in f8 and not NUEVOS_LIBERAR&aut:est['liberar']='PENDIENTE'
    elif not lock and est['persistir']=='COMPLETA' and {'terminal_jobs.json','release_intent.json','release_receipt.json'}<=relobjs and NUEVOS_LIBERAR<=aut:
        rr,rraw=obj(AUDIT+'release/release_receipt.json');need(json.loads(rraw)['status']=='GOLD_LOCK_RELEASED_CLAIM_PRESERVED','Recibo de liberacion distinto')
        est['liberar']='COMPLETA';est['release_receipt']=rr
    else:need(False,'Liberacion parcial o incierta: no reenviar; preparar recuperacion')
    need(est['persistir']=='COMPLETA' or est['liberar']=='PENDIENTE','Orden de etapas inconsistente')
    # ML: nada iniciado y tablas finales vacias.
    for pre in (C+'audit/ml/run_id='+RUN5+'/',C+'authorizations/ml/run_id='+RUN5+'/',C+'requests/recurrent/ml/run_id='+RUN5+'/'):need(not glist(pre),'ML ya iniciado: '+pre)
    for t in ('ml_predicciones_riesgo','ml_corridas_registro'):need(bq.get_table(f'{P}.gold_analytics.{t}').num_rows==0,'ML ya contiene datos; no duplicar')
    est.update(datos=datos,regref=regref,regfile=rin['files']['registro'],rin=rin)
    log('CHECKPOINT_VERIFICADO | persistir',est['persistir'],'| liberar',est['liberar'],'| ML PENDIENTE')
    return est

def autorizacion_operativa(est,desde,hasta):
    """Autorizacion BigQuery renovada para persistir: identica a la original salvo vigencia e identificador."""
    files=est['rin']['files'];orig=json.loads(read(client(),files['autorizacion']));KEY.verify(read(client(),files['firma']),read(client(),files['autorizacion']),ec.ECDSA(hashes.SHA256()))
    ren02=json.loads(fijado('AUTH/recovery/bigquery-02/bigquery_authorization_renovada.json')[1])
    nueva={**orig,'not_before_utc':desde,'expires_at_utc':hasta,'authorization_id':ATT5+'-bigquery-persistir-04'}
    for previa in (orig,ren02):need(set(previa)==set(nueva) and {k for k in nueva if nueva[k]!=previa[k]}<={'not_before_utc','expires_at_utc','authorization_id'},'Autorizacion renovada fuera de alcance')
    return nueva

def resultado_oficial(est,persist,auth_raw):
    """Resultado oficial que persistir validara: mismo informe de reconciliar (Recovery 03) con la autorizacion vigente."""
    informe={**est['reconciliar']['result'],'authorization_sha256':sha(auth_raw)}
    return {**persist.contexto(est['datos'],informe),'status':'PUBLISHED','publication_authorized':True,'quality_verified':True,'bigquery_committed':True,
            'reconciliation_verified':True,'visible_as_production':True,**validtimes(40),'supplement_sha256':sha(ADAPTER.encode())}

def terminal_previos(e,est):
    t={st:{'terminal':True,'successful':True,'claim':est[st]['claim'],'receipt':est[st]['receipt']} for st in ('exclusion','bigquery','transferir','registro','etiquetas','reconciliar')}
    need(est['exclusion']['receipt']==onlyref(e['exclusion_receipt']),'Recibo de exclusion distinto');return t

def detener(etapa,extra):
    no_active();revoke();save('REANUDACION_DETENIDA_'+etapa+'.json',{**CTX,'detenida_despues_de':etapa,**extra,'permisos_renovados_retirados':True})
    log('REANUDACION_DETENIDA_TRAS',etapa,'| siguiente ejecucion reanuda desde la etapa siguiente con nuevas autorizaciones')

def main():
    global KEY,CTX,AUTH,AUDIT,PEMREF,INV,EXPIRY,WF,TERMINAL,BOOT,SOURCE_HASHES,OUT
    need(DETENER in ('','persistir','liberar'),'BVL_F8_DETENER_EN admite persistir o liberar')
    e=json.loads((ROOT_STAGE/'REFERENCIAS_STAGING_GOLD.json').read_text());rel=json.loads((ROOT/'REFERENCIAS_RELEASES_F8.json').read_text())
    need(e['status']=='GOLD_STAGING_VERIFICADO_NO_PUBLICADO' and e['batch_id']==BATCH5,'Staging incorrecto')
    need(rel['gold_executor_commit']==GOLD and rel['gold_dataproc_commit']==DP and rel['ml_commit']==ML and {GOLD_IMAGE,DP_IMAGE}.issubset(set(rel['images'].values())),'Release distinto')
    pem=PEM.read_bytes();need(sha(pem)==KEY_SHA,'PEM distinto');KEY=serialization.load_pem_public_key(pem)
    CTX={k:e[k] for k in ('run_id','attempt_id','batch_id')};run=CTX['run_id'];att=CTX['attempt_id'];batch=CTX['batch_id']
    need(CTX=={'run_id':RUN5,'attempt_id':ATT5,'batch_id':BATCH5},'Contexto distinto del checkpoint 002')
    AUTH=C+f'authorizations/recurrent/gold/mercado_valor_diario/run_id={run}/attempt_id={att}/cierre_productivo/'
    AUDIT=C+f'audit/gold/run_id={run}/attempt_id={att}/';ROOTAUTH=AUTH.rsplit('cierre_productivo/',1)[0]
    plan=signedref(e['plan'],e['plan_signature'],KEY);binding=signedref(e['binding'],e['binding_signature'],KEY)
    need(plan['attempt_id']==att and plan['dataproc_batch_id']==batch and plan['run_id']==run and plan['active_lock']==e['lock'] and plan['persistent_claim']==e['claim'],'Plan/lock distinto')
    need(binding['gold_executor_commit']==GOLD and binding['gold_image']==GOLD_IMAGE and binding['dataproc_image']==DP_IMAGE,'Vinculacion de imagen distinta')
    claim=jsonref(e['claim']);need(claim['lock']==e['lock'],'Claim persistente distinto')
    exclusion=jsonref(e['exclusion_receipt'])['result'];need(exclusion['status']=='EXCLUSION_VERIFIED_CANDIDATE' and exclusion['references']['lock']==e['lock'] and exclusion['references']['claim']==e['claim'],'Exclusion distinta')
    no_active();dp=api('GET',DH+'/'+BROOT+'/'+batch);need(dp['state']=='SUCCEEDED' and dp['runtimeConfig']['containerImage']==DP_IMAGE,'Dataproc no acreditado')
    for ref in rel['ml_assets'].values():read(client(),ref)
    mlman=jsonref(rel['ml_assets']['MANIFIESTO_RELEASE_ML.json']);need(mlman['commit']==ML and mlman['modulos']==ML_MODULES,'Paquete ML distinto')
    for n,h in mlman['archivos'].items():need(rel['ml_assets'][n]['sha256']==h['sha256'],'Archivo ML distinto')
    PEMREF,praw=obj(ROOTAUTH+'quality.pem');need(praw==pem,'PEM cloud distinto')
    need(all((OUT/n).is_file() for n in ('scope.json','inventory.json','bigquery_input.json','gold_workflow_env.yaml')),'Checkpoint local 002 no disponible')
    prev=renovacion_previa()
    src=ROOT/'correccion_build_01/build_context';need(src.is_dir(),'Fuentes del build no disponibles')
    for n,h in SOURCES.items():need(sha((src/n).read_bytes())==h,'Fuente alterada '+n)
    for x in ['src/gold/bigquery/incremental','src/gold/bigquery/historico','src/gold/remote','src','']:
        sys.path.insert(0,str(src/x))
    import ejecutor_bigquery_t21 as ids
    import persistencia_final_operativa_t22 as persist
    need(sha(ADAPTER.encode())==ADAPTER_V2_SHA,'Adapter v2 distinto')
    BOOT=construir_boot_v2();need(sha(BOOT.encode())==BOOT_V2_SHA,'Bootstrap v2 distinto');compile(BOOT,'bootstrap_cierre','exec')
    est=verificar_checkpoint(ids);rin=est['rin']
    need(rin['service_account']==BQSA and rin['bootstrap_sha256']==BOOT_V2_SHA and rin['adapter_source_sha256']==ADAPTER_V2_SHA and rin['executor_commit']==GOLD,'Entrada reconciliar distinta')
    INV={'bytes_total':rin['inventory_bytes']};SOURCE_HASHES=rin['source_hashes']
    # Sesion de evidencia local propia: el checkpoint 002 y renovacion_bloque4 solo se leen.
    OUT=ROOT/'reanudacion_bloque5'/datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    if not SIM:OUT.mkdir(parents=True,exist_ok=False)
    NUEVO=os.environ.get('BVL_F8_RENOVAR_HASTA','').strip()
    need(re.fullmatch(r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z',NUEVO) is not None,'Defina BVL_F8_RENOVAR_HASTA (UTC, YYYY-MM-DDTHH:MM:SSZ)')
    ahora=datetime.now(timezone.utc);nuevo_dt=datetime.fromisoformat(NUEVO.replace('Z','+00:00'))
    need(ahora+timedelta(hours=2)<=nuevo_dt<=ahora+timedelta(hours=8),'Vencimiento renovado fuera de 2 h a 8 h (persistir, liberar y dos batches ML)')
    EXPIRY=NUEVO;TERMINAL=terminal_previos(e,est)
    inv=inventario_permisos(prev,est['official'])
    WF='bvl-gold-t22-cierre-002'
    expected_env={'GOLD_REMOTE_ENABLED':'true','GOLD_RUN_ID':run,'GOLD_ATTEMPT_ID':att,'GOLD_EXECUTOR_IMAGE':GOLD_IMAGE,'JOB_EXCLUSION':'bvl-gold-exclusion-'+att[-16:].lower(),**{'JOB_'+st.upper():'bvl-f8-002-'+st for st in ('bigquery','transferir','registro','etiquetas','reconciliar','persistir')}}
    observed=json.loads(gc('workflows','describe',WF,'--location='+R,'--format=json'))
    need(observed.get('userEnvVars')==expected_env and observed.get('state')=='ACTIVE' and observed.get('sourceContents','').strip()==WORKFLOW.strip(),'Workflow distinto')
    log('PREFLIGHT_REANUDACION_OK | etapas reutilizadas: exclusion, bigquery, transferir, registro, etiquetas, reconciliar (Recovery 03)')
    confirm(f'Se renovaran {len(RENOVAR)} permisos hasta {NUEVO} (mismo alcance) y se retiraran {len(NO_RENOVAR)} vencidos que ya no se usan. Ver inventario_permisos.json.','RENOVAR_PERMISOS')
    renovar(prev);retirar_no_renovados(prev)
    if est['persistir']=='PENDIENTE':
        hasta=utc(min(nuevo_dt,datetime.now(timezone.utc)+timedelta(minutes=90)));desde=utc(datetime.now(timezone.utc)-timedelta(seconds=5))
        opdoc=autorizacion_operativa(est,desde,hasta);final=resultado_oficial(est,persist,enc(opdoc))
        save('vista_previa_persistir.json',{'autorizacion_operativa':opdoc,'resultado_oficial':final})
        confirm(f'AUTORIZACION 1/4 PERSISTIR: se FIRMARA con KMS Quality la autorizacion operativa BigQuery renovada (vigencia {desde} a {hasta}), el resultado oficial Gold y la entrada de la etapa; luego se EJECUTARA persistir (crea resultado_run.json; sin escrituras BigQuery).','AUTORIZAR_PERSISTIR')
        ar,asig=signed(client(),AUTH+OPAUTH_DIR,OPAUTH,opdoc,KEY)
        fr,fs=signed(client(),AUTH,'official_result',final,KEY)
        files=est['rin']['files'];pres=stagejob('persistir',BQSA,{'datos':files['datos'],'autorizacion':ar,'firma':asig,'registro':est['regfile'],'resultado':fr,'resultado-firma':fs})
        need(pres['status']=='SIGNED_FINAL_RESULT_PERSISTED','Resultado Gold no persistido')
        orf,osf=pres['result'],pres['signature'];need(signedref(orf,osf,KEY)==final and orf['uri']==est['official'],'Resultado oficial no acreditado')
        log('GOLD_PUBLICADO_Y_BIGQUERY_RECONCILIADO_110255')
    else:
        ev=est['persistir_evidencia'];orf,osf=ev['result']['result'],ev['result']['signature'];final=signedref(orf,osf,KEY)
        TERMINAL['persistir']={'terminal':True,'successful':True,'claim':ev['claim'],'receipt':ev['receipt']};log('ETAPA persistir REUTILIZADA',orf['generation'])
    if DETENER=='persistir':return detener('persistir',{'official_result':orf,'official_result_signature':osf})
    if est['liberar']=='PENDIENTE':
        no_active();bq=bqc()
        for op in ('load','precheck','merge','reconcile','verify_commit'):
            j=bq.get_job(ids.job_id(est['datos']['parametros'],op));need(j.state=='DONE' and not j.error_result,'Job BQ no terminal')
        confirm('AUTORIZACION 2/4 LIBERAR: se FIRMARA con KMS Quality la liberacion de la reserva Gold y se EJECUTARA (elimina solo active.json; el claim se conserva).','AUTORIZAR_LIBERAR_RESERVA')
        terminal={**CTX,'executor_commit':GOLD,'all_jobs_terminal':True,'no_active_operations':True,'dataproc_terminal':True,'bigquery_terminal':True,'jobs':TERMINAL}
        tr=create(client(),AUDIT+'release/terminal_jobs.json',enc(terminal));release_auth={'schema_version':'BVL-T22-GOLD-LOCK-RELEASE-v1','project':P,'region':R,'service_account':REL,'executor_commit':GOLD,**CTX,'authorization_id':att+'-release',**validtimes(25),'official_result':orf,'official_result_signature':osf,'active_lock':e['lock'],'persistent_claim':e['claim'],'terminal_jobs_evidence':tr,'reconciliation_verified':True,'release_authorized':True,'claim_delete_allowed':False,'automatic_retry':False,'automatic_release':False}
        lr,ls=signed(client(),AUTH,'release_authorization',release_auth,KEY)
        rboot=RBOOT_INSERTADO
        rjid=cloud_job('liberar',REL,rboot,[json.dumps({'authorization.json':lr,'authorization.sig':ls,'quality.pem':PEMREF})]);runjob('liberar',rjid,False)
        need(not blob(client(),LOCK).exists(retry=None) and jsonref(e['claim'])==claim,'Liberacion no verificada');relr,relraw=obj(AUDIT+'release/release_receipt.json');need(json.loads(relraw)['status']=='GOLD_LOCK_RELEASED_CLAIM_PRESERVED','Recibo de liberacion distinto')
        log('RESERVA_GOLD_LIBERADA_CLAIM_CONSERVADO')
    else:
        relr=est['release_receipt'];need(jsonref(e['claim'])==claim,'Claim persistente alterado');log('ETAPA liberar REUTILIZADA',relr['generation'])
    if DETENER=='liberar':return detener('liberar',{'official_result':orf,'release_receipt':relr})
    # AUTORIZACIONES 3/4 y 4/4: finish_ml (Bloque 4, sin cambios) pide FIRMAR/EJECUTAR ML_PROCESAR y ML_PUBLICAR por separado.
    finish_ml(rel,mlman,final,orf,osf,dp,est['regref'],NEW5)
    no_active();retirar_recovery02();revoke();save('CIERRE_FASE8.json',{'status':'FASE_8_CERRADA_SUPERVISADA_OK','gold_result':orf,'gold_signature':osf,'gold_registry':est['regref'],'release_receipt':relr,'ml_result':ML_FINAL,'gold_total':110255,'gold_batch':batch,'workflow_gold':WF,'execution_mode':'SUPERVISADO','eventarc_automatic_activation':False,'reanudacion':'bloque5'})
    log('FASE_8_CERRADA_SUPERVISADA_OK',OUT/'CIERRE_FASE8.json')

