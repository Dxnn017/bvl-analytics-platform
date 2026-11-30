# ===== REANUDACION BLOQUE 6: solo ML, con la imagen runtime corregida =====
# Fragmento insertado por generar_reanudacion_ml.py en lugar del main() del Bloque 5. Gold, BigQuery, persistir y
# liberar se verifican COMPLETOS (verificar_checkpoint del Bloque 5) y no se ejecutan. finish_ml() es el del Bloque 4
# con dos cambios: la imagen ML_IMAGE en el batch y la imagen citada en la solicitud que firma Quality.
ML_IMAGE=f'{R}-docker.pkg.dev/{P}/bvl-dataproc-f8/gold-ml-runtime@sha256:470abdd576ccb0807a237bd487242d79ab496d17bbec9d54242b41755c62a106'
# Intento ML fallido (ModuleNotFoundError numpy en la imagen previa): solo dejo su solicitud y su autorizacion firmada.
# stagejob()/runjob() (Gold) no se ejecutan en el Bloque 6; sus globales quedan definidos y vacios.
INV=SOURCE_HASHES=WF=None;TERMINAL={}
ML_FALLIDO='ml-bvl-20261130T091046Z';ML_FALLIDO_BATCH='ml-iones-20261127-caaf78e014-20261129t070055z-20261130t091046z'

def ml_previo_ok():
    """El unico ML previo es el intento fallido antes de reclamar: sin audit/ml, modelo ni staging; batch FAILED por numpy."""
    au=C+'authorizations/ml/run_id='+RUN5+'/';sr=C+'requests/recurrent/ml/run_id='+RUN5+'/';ar=C+'audit/ml/run_id='+RUN5+'/'
    need(not glist(ar),'ML con evidencia de auditoria: no reanudar sin revision')
    need(nombres(au)<={f'attempt_id={ML_FALLIDO}/authorization.json',f'attempt_id={ML_FALLIDO}/authorization.sig'} and nombres(sr)<={f'attempt_id={ML_FALLIDO}/request.json'},'Autorizaciones o solicitudes ML inesperadas')
    need(not glist(GB+'ml/staging/run_id='+RUN5+'/') and not [x for x in glist(GB+'ml/modelos/') if RUN5 in x.name],'Modelo o staging ML previo: no repetir')
    b=api('GET',DH+'/'+BROOT+'/'+ML_FALLIDO_BATCH)
    need(b.get('state')=='FAILED' and "No module named 'numpy'" in b.get('stateMessage','') and b['runtimeConfig']['containerImage']==DP_IMAGE,'Batch ML fallido distinto del acreditado')

def imagen_ml_publicada():
    repo,dig=ML_IMAGE.split('/bvl-dataproc-f8/',1)[1].split('@')
    d=api('GET',f'https://artifactregistry.googleapis.com/v1/projects/{P}/locations/{R}/repositories/bvl-dataproc-f8/dockerImages/{repo}@{dig}')
    need(d.get('uri','').endswith(repo+'@'+dig),'Imagen ML corregida no publicada: '+ML_IMAGE)

def sesion_b5():
    """Unica sesion productiva del Bloque 5 (la que fallo en ML): de ahi salen los permisos temporales a retirar."""
    base=ROOT/'reanudacion_bloque5';elegida=os.environ.get('BVL_F8_SESION_B5','').strip()
    cands=[d for d in (base.iterdir() if base.is_dir() else []) if d.is_dir() and (d/'renovacion').is_dir()]
    if elegida:cands=[d for d in cands if d.name==elegida]
    need(len(cands)==1,'Defina BVL_F8_SESION_B5: sesiones Bloque 5 encontradas '+str([d.name for d in cands]))
    s=cands[0];filas=[]
    ren={f.name[len('iam_applied_'):-5] for f in (s/'renovacion').glob('iam_applied_*.json')}
    need(ren==set(RENOVAR),'Sesion Bloque 5 sin los 9 permisos renovados: '+str(sorted(ren)))
    for f in sorted((s/'renovacion').glob('iam_applied_*.json'))+sorted(s.glob('iam_applied_*.json')):
        row=json.loads(f.read_text());need(set(row)=={'kind','resource','sa','role','condition'} and row['condition'].startswith('^@^title=F8Close002'),'Fila IAM incompatible: '+f.name);filas.append(row)
    return s,filas

def retirar_sesion(filas):
    """Retira exactamente los bindings temporales que dejo la sesion fallida (los de proyecto ya fueron retirados con evidencia)."""
    hecho=[]
    for row in filas:
        if SIM:log('[SIMULACION] retiraria si existe',row['condition'].split('@expression=')[0][len('^@^title='):]);continue
        if policy_has(row):
            base={'project':['projects'],'bucket':['storage','buckets'],'account':['iam','service-accounts']}[row['kind']]
            gc(*base,'remove-iam-policy-binding',row['resource'],'--member=serviceAccount:'+row['sa'],'--role='+row['role'],'--condition='+row['condition']);hecho.append(row)
        need(not policy_has(row),'Permiso de la sesion fallida no retirado: '+row['condition'][:80])
    save('permisos_sesion_fallida_retirados.json',{'retirados':hecho,'revisados':len(filas)});log('PERMISOS_SESION_FALLIDA_RETIRADOS',len(hecho),'de',len(filas))

def main():
    global KEY,CTX,AUTH,AUDIT,PEMREF,EXPIRY,OUT
    e=json.loads((ROOT_STAGE/'REFERENCIAS_STAGING_GOLD.json').read_text());rel=json.loads((ROOT/'REFERENCIAS_RELEASES_F8.json').read_text())
    need(e['status']=='GOLD_STAGING_VERIFICADO_NO_PUBLICADO' and e['batch_id']==BATCH5,'Staging incorrecto')
    need(rel['gold_executor_commit']==GOLD and rel['gold_dataproc_commit']==DP and rel['ml_commit']==ML and {GOLD_IMAGE,DP_IMAGE}.issubset(set(rel['images'].values())),'Release distinto')
    pem=PEM.read_bytes();need(sha(pem)==KEY_SHA,'PEM distinto');KEY=serialization.load_pem_public_key(pem)
    CTX={k:e[k] for k in ('run_id','attempt_id','batch_id')};run=CTX['run_id'];att=CTX['attempt_id']
    need(CTX=={'run_id':RUN5,'attempt_id':ATT5,'batch_id':BATCH5},'Contexto distinto del checkpoint 002')
    AUTH=C+f'authorizations/recurrent/gold/mercado_valor_diario/run_id={run}/attempt_id={att}/cierre_productivo/'
    AUDIT=C+f'audit/gold/run_id={run}/attempt_id={att}/';ROOTAUTH=AUTH.rsplit('cierre_productivo/',1)[0]
    no_active();dp=api('GET',DH+'/'+BROOT+'/'+BATCH5);need(dp['state']=='SUCCEEDED' and dp['runtimeConfig']['containerImage']==DP_IMAGE,'Dataproc Gold no acreditado')
    for ref in rel['ml_assets'].values():read(client(),ref)
    mlman=jsonref(rel['ml_assets']['MANIFIESTO_RELEASE_ML.json']);need(mlman['commit']==ML and mlman['modulos']==ML_MODULES,'Paquete ML distinto')
    for n,h in mlman['archivos'].items():need(rel['ml_assets'][n]['sha256']==h['sha256'],'Archivo ML distinto')
    PEMREF,praw=obj(ROOTAUTH+'quality.pem');need(praw==pem,'PEM cloud distinto')
    src=ROOT/'correccion_build_01/build_context';need(src.is_dir(),'Fuentes del build no disponibles')
    for n,h in SOURCES.items():need(sha((src/n).read_bytes())==h,'Fuente alterada '+n)
    for x in ['src/gold/bigquery/incremental','src/gold/bigquery/historico','src/gold/remote','src','']:
        sys.path.insert(0,str(src/x))
    import ejecutor_bigquery_t21 as ids
    est=verificar_checkpoint(ids)
    need(est['persistir']=='COMPLETA' and est['liberar']=='COMPLETA','Gold no esta cerrado: este script solo reanuda ML')
    ev=est['persistir_evidencia'];orf,osf=ev['result']['result'],ev['result']['signature'];final=signedref(orf,osf,KEY)
    need(orf['uri']==est['official'] and final['status']=='PUBLISHED' and final['applied_gold_version']==NEW5 and final['total_gold_rows']==110255,'Resultado oficial Gold distinto')
    imagen_ml_publicada()
    sesion,filas=sesion_b5()
    NUEVO=os.environ.get('BVL_F8_RENOVAR_HASTA','').strip()
    need(re.fullmatch(r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z',NUEVO) is not None,'Defina BVL_F8_RENOVAR_HASTA (UTC, YYYY-MM-DDTHH:MM:SSZ)')
    ahora=datetime.now(timezone.utc);nuevo_dt=datetime.fromisoformat(NUEVO.replace('Z','+00:00'))
    need(ahora+timedelta(minutes=90)<=nuevo_dt<=ahora+timedelta(hours=6),'Vencimiento de permisos ML fuera de 90 min a 6 h')
    OUT=ROOT/'reanudacion_ml_bloque6'/ahora.strftime('%Y%m%dT%H%M%SZ')
    if not SIM:OUT.mkdir(parents=True,exist_ok=False)
    log('PREFLIGHT_ML_OK | Gold cerrado y reutilizado (persistir y liberar COMPLETAS) | imagen ML',ML_IMAGE,'| sesion B5',sesion.name)
    retirar_sesion(filas)
    EXPIRY=NUEVO
    # AUTORIZACIONES 3/4 y 4/4: finish_ml pide FIRMAR/EJECUTAR ML_PROCESAR y ML_PUBLICAR por separado (intentos nuevos).
    finish_ml(rel,mlman,final,orf,osf,dp,est['regref'],NEW5)
    no_active();retirar_recovery02();revoke();save('CIERRE_FASE8.json',{'status':'FASE_8_CERRADA_SUPERVISADA_OK','gold_result':orf,'gold_signature':osf,'gold_registry':est['regref'],'release_receipt':est['release_receipt'],'ml_result':ML_FINAL,'ml_runtime_image':ML_IMAGE,'gold_total':110255,'gold_batch':BATCH5,'execution_mode':'SUPERVISADO','eventarc_automatic_activation':False,'reanudacion':'bloque6_ml'})
    log('FASE_8_CERRADA_SUPERVISADA_OK',OUT/'CIERRE_FASE8.json')

