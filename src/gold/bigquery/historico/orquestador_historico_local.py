"""Coordinacion local del candidato historico. No ejecuta GCS/BQ reales.
Los planes y las evidencias simuladas NO autorizan ejecucion.
"""
import hashlib
import json
from pathlib import Path
from unittest.mock import Mock

from control_ejecucion_historica import (
    expected_scope, validate_authorization, digest, require, job_id, billing_total,
    next_query_cap, PRODUCTS, PROJECT, REGION, pin,
)
from puente_transferencia_reserva import plan_fuentes, LOCK, verificar_bytes, plan_transferencia
from ejecutor_historico_candidato import plans, JobsCandidato, ROWS

HASHES = {
    'mercado_valor_diario':'3e984da7684e08e3d2c825933cb4d7e02e8f6a1dbadcf367c5749093c380d340',
    'actividad_sab_diaria':'f6c520defe557a979306dfcd8da05b97be2ac30aeba8271be8adaa53edad0bbe',
    'empresa_trimestre':'6cfa9e3cf6ddb78d4ac8a7b97b4d35cb5b869185ab2ba7ccccb0ea6d5171e705',
}
CANONICAL_CONTRACTS = {
    'mercado_valor_diario':'448e9b12120e803d25f65768520efe8cfbc2fb0f3763c28cc908660f9443147d',
    'actividad_sab_diaria':'93b634abdd04266120da46fbbf8ad71e214e5aac5185ed8bc9b3823a866f70f6',
    'empresa_trimestre':'db1b81893c25a78c1d63bae590329a306734c22ee881b5c943bf9b7dd9a4c0c4',
}
SNAPSHOT = 'f308680381ab47131bcca8a42d77564e983b9e7d16eb3a17f564f66d8c8c2d4f'


def cargar_contratos_exactos(raiz):
    out = {}
    for p in PRODUCTS:
        b = (Path(raiz)/'docs/bigquery'/f'{p}.json').read_bytes()
        require(hashlib.sha256(b).hexdigest()==HASHES[p], 'Contrato local alterado: '+p)
        out[p] = json.loads(b)
    return out


def rutas_control(attempt):
    from control_ejecucion_historica import ident
    base = 'gs://bvl26-control-7f3a9c/'
    a = base+'authorizations/bigquery/historical/'+ident(attempt)+'/'
    e = base+'audit/bigquery/historical/'+attempt+'/'
    return {'current':base+'version_registry/gold/current.json','lock':LOCK,
            'staging_authorization':a+'staging/authorization.json','staging_signature':a+'staging/authorization.sig',
            'final_authorization':a+'final/authorization.json','final_signature':a+'final/authorization.sig',
            'transfer_inventory':e+'transfer_inventory.json','reconciliation':e+'reconciliation.json',
            'result':e+'execution_result.json'}


def preparar_contexto(snapshot, commit, batch, run, attempt, raw, signature, key, key_sha, now):
    require(digest(snapshot)==SNAPSHOT, 'Snapshot inicial distinto')
    fuentes = plan_fuentes(snapshot)
    scope = expected_scope(snapshot,commit,batch,run,attempt)
    auth = validate_authorization(raw,signature,key,key_sha,scope,'STAGING',now)
    return {'scope':scope,'scope_sha256':digest(scope),'source_files':fuentes,
            'staging_authorization_sha256':auth['authorization_sha256'],
            'control_paths_proposed':rutas_control(attempt),'execution_authorized':False}


def planificar_staging(contexto, contratos, inventario):
    scope=contexto['scope']
    require(digest(scope)==contexto['scope_sha256'], 'Scope alterado')
    require(contexto['execution_authorized'] is False, 'Solo candidato')
    require(len(contexto['source_files'])==192 and sum(x['records_count'] for x in contexto['source_files'])==110199,'Fuentes incompletas')
    require(set(contratos)==set(PRODUCTS) and all(digest(contratos[p])==CANONICAL_CONTRACTS[p] for p in PRODUCTS),'Contrato alterado')
    p=plans(scope,contratos,inventario)
    configs={}
    for producto,d in p.items():
        project,dataset,table=d['staging'].split('.')
        configs[producto]={'load':{
            'sourceUris':d['source_uris'],
            'destinationTable':{'projectId':project,'datasetId':dataset,'tableId':table},
            'sourceFormat':'PARQUET','writeDisposition':'WRITE_EMPTY',
            'createDisposition':'CREATE_IF_NEEDED','autodetect':False,
            'schema':{'fields':d['schema']},
            'maxBadRecords':0,'ignoreUnknownValues':False,
            'timePartitioning':{
                'type':'DAY',
                'field':d['partition'],
            },
            'clustering':{
                'fields':d['clustering'],
            },
        }}
    return {'scope_sha256':digest(scope),'plans':p,'load_configs':configs,
            'inventory_sha256':digest(sorted(inventario,key=lambda x:x['uri'])),
            'execution_authorized':False}


def recuperar_cargas_simuladas(cliente, staging):
    """Recupera, nunca envia. Jobs propios, estado terminal y conteo exacto."""
    require(isinstance(cliente,Mock),'Solo cliente simulado')
    jobs=JobsCandidato(cliente); salida={}
    for p in PRODUCTS:
        d=staging['plans'][p]
        raw=jobs.recuperar(d['load_job_id'],staging['load_configs'][p])
        require(int(raw['statistics']['load']['outputRows'])==ROWS[p],'Conteo de carga incompatible')
        salida[p]=raw
    return salida


def evidencia_staging(contexto, staging, cargas, inventario, conciliacion, token, facturacion):
    """Vincula evidencia candidata; no certifica la conciliacion remota ni el lock."""
    require(contexto['scope_sha256']==staging['scope_sha256']==digest(contexto['scope']),'Alcance incompatible')
    require(contexto['execution_authorized'] is False and staging['execution_authorized'] is False,'Solo candidato')
    require(set(cargas)==set(PRODUCTS),'Cargas incompletas')
    require(staging['inventory_sha256']==digest(sorted(inventario,key=lambda x:x['uri'])),'Transferencia alterada')
    require(token['uri']==LOCK and str(token['generation']).isdigit() and int(token['generation'])>0,'Reserva incompatible')
    require(type(conciliacion) is dict and conciliacion.get('scope_sha256')==contexto['scope_sha256'] and conciliacion.get('transfer_inventory_sha256')==staging['inventory_sha256'],'Conciliacion no vinculada')
    require(conciliacion.get('status')=='LOCAL_RECONCILIATION_CANDIDATE' and conciliacion.get('execution_authorized') is False,'Estado conciliacion incompatible')
    require(set(conciliacion.get('products',{}))==set(PRODUCTS),'Conciliacion incompleta')
    for p in PRODUCTS:
        require(conciliacion['products'][p]=={'rows':ROWS[p],'equal':True},'Conciliacion candidata incompatible')
        j=cargas[p]; d=staging['plans'][p]
        require(j['jobReference']=={'projectId':PROJECT,'location':REGION,'jobId':d['load_job_id']},'Job incompatible')
        require(j['status']['state']=='DONE' and not j['status'].get('errorResult'),'Job fallido')
        require(int(j['statistics']['load']['outputRows'])==ROWS[p],'Conteo incompatible')
        from cargas_historicas_rest import verificar_identidad_config, verificar_conteo
        config = staging['load_configs'][p]
        verificar_identidad_config(j, d['load_job_id'], config)
        verificar_conteo(j, ROWS[p], config, inventario)
    ids={x['id'] for x in facturacion if x['kind']=='LOAD'}
    require(ids=={staging['plans'][p]['load_job_id'] for p in PRODUCTS},'Inventario cargas incompatible')
    total=billing_total(facturacion)
    # Vincular inventario de jobs y evidencia en una sola huella de conciliacion.
    documento={'reconciliation':conciliacion,'loads':cargas,'billing':facturacion,'bytes_billed':total}
    return {'staging_authorization_sha256':contexto['staging_authorization_sha256'],
            'transfer_inventory_sha256':staging['inventory_sha256'],
            'reconciliation_sha256':digest(documento),'lock_generation':str(token['generation'])}


def preparar_final(contexto, staging, cargas, inventario, conciliacion, token, facturacion,
                   raw, signature, key, key_sha, now, contratos):
    scope=contexto['scope']
    require(digest(scope)==contexto['scope_sha256'],'Scope alterado')
    require(staging==planificar_staging(contexto,contratos,inventario),'Plan staging alterado')
    e=evidencia_staging(contexto,staging,cargas,inventario,conciliacion,token,facturacion)
    auth=validate_authorization(raw,signature,key,key_sha,scope,'FINAL',now,stage_evidence=e)
    # La importacion usa el generador real del paso 549.2.E en Debian.
    from generar_confirmacion_historica_v2 import generar_confirmacion
    sql=generar_confirmacion(contratos,scope['batch_id'])
    require(sql.startswith('ASSERT FALSE'),'Bloqueo SQL ausente')
    params={'batch_id':scope['batch_id'],'run_id':scope['run_id'],'attempt_id':scope['attempt_id'],
            'gold_version':scope['gold_version'],'snapshot_sha256':scope['snapshot_sha256'],
            'transfer_sha256':e['transfer_inventory_sha256'],'reconciliation_sha256':e['reconciliation_sha256'],
            'authorization_sha256':auth['authorization_sha256'],'execution_scope_sha256':digest(scope)}
    return {'status':'LOCAL_FINAL_PLAN_BLOCKED','sql':sql,'sql_sha256':hashlib.sha256(sql.encode()).hexdigest(),
            'parameters':params,'job_id':job_id(scope,'confirm_historical'),
            'maximum_bytes_billed':next_query_cap(facturacion),
            'stage_evidence':e,'execution_authorized':False}


def decidir_recuperacion(*, job_state, audit_state, lock_owned, jobs_active):
    """Decision conservadora; no libera ni reintenta automaticamente."""
    require(job_state in ('UNKNOWN','ABSENT','RUNNING','FAILED','SUCCEEDED'),'Estado job invalido')
    require(audit_state in ('UNKNOWN','ABSENT','EXACT','CONFLICT'),'Estado auditoria invalido')
    if lock_owned is not True or jobs_active is not False or job_state in ('UNKNOWN','RUNNING') or audit_state in ('UNKNOWN','CONFLICT'):
        return 'STOP_RETAIN_LOCK_REVIEW'
    if job_state=='SUCCEEDED' and audit_state=='EXACT':
        return 'RECONCILE_THEN_REQUEST_RELEASE'
    if job_state in ('FAILED','ABSENT') and audit_state=='ABSENT':
        return 'QUALITY_REVIEW_BEFORE_NEW_ATTEMPT'
    return 'STOP_RETAIN_LOCK_REVIEW'


def exigir_autorizacion_operativa(*args,**kwargs):
    raise PermissionError('Orquestacion local; ejecucion remota no habilitada')


def verificar_fuentes_locales(snapshot, raiz):
    """Verifica bytes locales, no su vigencia en GCS. Rutas relativas producto/particiones."""
    require(digest(snapshot)==SNAPSHOT, 'Snapshot inicial distinto')
    root=Path(raiz).resolve(strict=True)
    require(root.is_dir(), 'Raiz invalida')
    result={p:[] for p in PRODUCTS}
    for ref in plan_fuentes(snapshot):
        p=ref['product']
        prefix=f'gs://bvl26-gold-7f3a9c/versions/{p}/version={snapshot["version_id"]}/'
        path=root/p/ref['uri'][len(prefix):]
        require(path.is_file() and path.resolve()==path, 'Archivo local ausente o no canonico')
        verificar_bytes(ref,path.read_bytes(),ref['generation'])
        result[p].append(str(path))
    return result


def materializar_transferencia_local(spark, snapshot, raiz_repo, raiz_fuentes, destino, batch_id):
    """Solo lectura de copias locales y escritura local exclusiva; no autentica GCS.
    Requiere Spark local y los 192 Parquet oficiales ya descargados por Quality.
    No descarga ni publica objetos. Ante error conserva directorio para revision.
    """
    from tempfile import TemporaryDirectory
    from shutil import copyfileobj
    from preparador_carga_historica import cargar_contratos, preparar_lote_historico, esquema_dataframe
    from trazabilidad_carga_historica import inventariar_transferencia
    from control_ejecucion_historica import ident
    ident(batch_id)
    require(spark.sparkContext.master=='local' or spark.sparkContext.master.startswith('local['),'Spark no local')
    paths=verificar_fuentes_locales(snapshot,raiz_fuentes)
    root=Path(raiz_fuentes).resolve(strict=True)
    _,contratos=cargar_contratos(raiz_repo)
    require(all(contratos[p]['sha256']==HASHES[p] for p in PRODUCTS),'Contratos incompatibles')
    dfs={p:spark.read.option('basePath',str(root/p)).parquet(*paths[p]) for p in PRODUCTS}
    transfers,evidence=preparar_lote_historico(dfs,contratos)
    dest=Path(destino).resolve()
    require(dest!=root and root not in dest.parents and dest not in root.parents,'Destino dentro de fuentes')
    dest.mkdir(parents=False,exist_ok=False)
    with TemporaryDirectory(prefix='bvl_local_transfer_') as tmp:
        for p in PRODUCTS:
            folder=Path(tmp)/p
            transfers[p].write.mode('errorifexists').parquet(str(folder))
            out=dest/p; out.mkdir()
            files=sorted(folder.glob('*.parquet'))
            require(bool(files),'Sin Parquet de transferencia')
            for f in files:
                require(f.is_file() and not f.is_symlink(),'Archivo temporal invalido')
                with f.open('rb') as r,(out/f.name).open('xb') as w: copyfileobj(r,w)
    for p in PRODUCTS:
        expected=transfers[p]
        physical=spark.read.parquet(*[str(f) for f in sorted((dest/p).glob('*.parquet'))])
        require(esquema_dataframe(physical)==esquema_dataframe(expected),'Esquema fisico distinto')
        physical=physical.select(*expected.columns)
        require(physical.count()==ROWS[p],'Conteo fisico distinto')
        require(expected.exceptAll(physical).limit(1).count()==0 and physical.exceptAll(expected).limit(1).count()==0,'Roundtrip fisico distinto')
    verificar_fuentes_locales(snapshot,raiz_fuentes)
    inv={p:inventariar_transferencia(dest,p) for p in PRODUCTS}
    plan=plan_transferencia(dest,batch_id,inv)
    return {'status':'LOCAL_TRANSFER_PREPARED_NOT_AUTHORIZED','inventory_local':inv,
            'proposed_objects':plan,'historical_evidence':evidence,'execution_authorized':False,
            'remote_generations_verified':False,'immutable_transfer_verified':False}


class TransferenciaInterrumpida(RuntimeError):
    def __init__(self, token, refs):
        super().__init__('Transferencia interrumpida: conservar reserva y revisar objetos')
        self.token=token
        self.refs=refs


def transferir_simulado(cliente, contexto, raiz_transferencia, inventarios_locales):
    """Conecta el inventario fisico local al adaptador GCS, exclusivamente mock.
    No libera reserva, ni siquiera ante un error. No reintenta escrituras.
    """
    from adaptador_gcs_historico import GCSHistoricoCandidato
    gcs=GCSHistoricoCandidato(cliente)
    scope=contexto['scope']
    require(digest(scope)==contexto['scope_sha256'] and contexto['execution_authorized'] is False,'Scope incompatible')
    propuestas=plan_transferencia(raiz_transferencia,scope['batch_id'],inventarios_locales)
    root=Path(raiz_transferencia).resolve()
    token=gcs.adquirir(scope['batch_id'],scope['run_id'],scope['attempt_id'],scope['gold_version'])
    refs=[]
    try:
        for r in propuestas:
            path=root/r['relative_path']
            require(path.resolve()==path and path.is_file(),'Ruta local alterada')
            datos=path.read_bytes()
            ref={k:r[k] for k in ('uri','sha256','size_bytes')}
            refs.append(gcs.crear_transferencia(ref,datos,scope['batch_id']))
        gcs.verificar_inventario(refs)
        gcs.verificar_vigente(token)
    except Exception as exc:
        raise TransferenciaInterrumpida(token,refs) from exc
    return {'lock':token,'inventory':refs,'inventory_sha256':digest(sorted(refs,key=lambda x:x['uri'])),
            'execution_authorized':False,'distributed_reservation_verified':False}


def conciliar_staging_integral(
    contexto,
    staging,
    origenes,
    resultados,
    complementarios,
    contratos,
):
    """Ejecuta conciliacion local sobre resultados aportados.

    No acredita que los resultados procedan de BigQuery.
    No autoriza publicacion ni sustituye la verificacion cloud.
    """

    from adaptador_conciliacion_historica import (
        conciliar_historico_completo_local,
    )

    require(
        contexto['scope_sha256']
        == staging['scope_sha256']
        == digest(contexto['scope']),
        'Alcance incompatible'
    )

    require(
        contexto['execution_authorized'] is False
        and staging['execution_authorized'] is False,
        'Solo conciliacion candidata'
    )

    require(
        set(origenes)
        == set(resultados)
        == set(complementarios)
        == set(contratos)
        == set(PRODUCTS),
        'Conciliacion multiproducto incompleta'
    )

    for p in PRODUCTS:

        require(
            origenes[p]['version_id']
            == contexto['scope']['gold_version'],
            'Version de origen incompatible'
        )

        require(
            origenes[p]['records_count']
            == ROWS[p],
            'Conteo de origen incompatible'
        )

        require(
            origenes[p]['gold_contract_sha256']
            == HASHES[p]
            == contratos[p]['sha256'],
            'Contrato de conciliacion incompatible'
        )

    informe = conciliar_historico_completo_local(
        origenes,
        resultados,
        complementarios,
        contratos,
    )

    return {
        'status': 'LOCAL_FULL_RECONCILIATION_CANDIDATE',
        'scope_sha256': contexto['scope_sha256'],
        'transfer_inventory_sha256':
            staging['inventory_sha256'],
        'report': informe,
        'report_sha256': digest(informe),
        'execution_authorized': False,
        'remote_results_verified': False,
    }


def evaluar_recuperacion_integral(
    *,
    job_state,
    audit_state,
    lock_owned,
    jobs_active,
    facturacion,
    inventario_jobs_completo,
):
    """No libera reservas ni presenta nuevos jobs."""

    if inventario_jobs_completo is not True:
        return {
            'decision': 'STOP_RETAIN_LOCK_REVIEW',
            'reason': 'INCOMPLETE_JOB_INVENTORY',
            'automatic_retry': False,
            'automatic_release': False,
        }

    try:
        total = billing_total(facturacion)

    except (ValueError, TypeError, KeyError):

        return {
            'decision': 'STOP_RETAIN_LOCK_REVIEW',
            'reason': 'INVALID_BILLING_EVIDENCE',
            'automatic_retry': False,
            'automatic_release': False,
        }

    decision = decidir_recuperacion(
        job_state=job_state,
        audit_state=audit_state,
        lock_owned=lock_owned,
        jobs_active=jobs_active,
    )

    return {
        'decision': decision,
        'bytes_billed': total,
        'automatic_retry': False,
        'automatic_release': False,
        'execution_authorized': False,
    }


def evidencia_staging_integral(
    contexto,
    staging,
    cargas,
    inventario,
    token,
    facturacion,
    origenes,
    resultados,
    complementarios,
    contratos,
):
    """Genera evidencia local a partir del conciliador completo.

    No acredita procedencia remota ni autoriza operaciones.
    """

    conciliacion = conciliar_staging_integral(
        contexto,
        staging,
        origenes,
        resultados,
        complementarios,
        contratos,
    )

    require(
        conciliacion['report_sha256']
        == digest(conciliacion['report']),
        'Informe integral alterado'
    )

    require(
        conciliacion['execution_authorized'] is False
        and conciliacion['remote_results_verified'] is False,
        'Solo evidencia candidata'
    )

    # Reutilizar controles previos de cargas, inventario,
    # reserva y facturacion.
    resumen = {
        'status': 'LOCAL_RECONCILIATION_CANDIDATE',
        'scope_sha256': contexto['scope_sha256'],
        'transfer_inventory_sha256':
            staging['inventory_sha256'],
        'products': {
            p: {'rows': ROWS[p], 'equal': True}
            for p in PRODUCTS
        },
        'execution_authorized': False,
    }

    evidencia = evidencia_staging(
        contexto,
        staging,
        cargas,
        inventario,
        resumen,
        token,
        facturacion,
    )

    # La firma FINAL debe vincular el informe integral,
    # ademas de cargas, facturacion y alcance.
    evidencia['reconciliation_sha256'] = digest({
        'full_reconciliation': conciliacion,
        'loads': cargas,
        'billing': facturacion,
        'bytes_billed': billing_total(facturacion),
    })

    return evidencia


def preparar_final_integral(
    contexto,
    staging,
    cargas,
    inventario,
    token,
    facturacion,
    origenes,
    resultados,
    complementarios,
    contratos_conciliacion,
    contratos_gold,
    raw,
    signature,
    key,
    key_sha,
    now,
):
    """Entrada estricta candidata para la confirmacion final."""

    scope = contexto['scope']

    require(
        digest(scope) == contexto['scope_sha256'],
        'Alcance alterado'
    )

    require(
        staging == planificar_staging(
            contexto, contratos_gold, inventario
        ),
        'Plan staging alterado'
    )

    evidencia = evidencia_staging_integral(
        contexto,
        staging,
        cargas,
        inventario,
        token,
        facturacion,
        origenes,
        resultados,
        complementarios,
        contratos_conciliacion,
    )

    auth = validate_authorization(
        raw,
        signature,
        key,
        key_sha,
        scope,
        'FINAL',
        now,
        stage_evidence=evidencia,
    )

    from generar_confirmacion_historica_v2 import (
        generar_confirmacion,
    )

    sql = generar_confirmacion(
        contratos_gold,
        scope['batch_id'],
    )

    require(
        sql.startswith('ASSERT FALSE'),
        'Bloqueo SQL ausente'
    )

    parametros = {
        'batch_id': scope['batch_id'],
        'run_id': scope['run_id'],
        'attempt_id': scope['attempt_id'],
        'gold_version': scope['gold_version'],
        'snapshot_sha256': scope['snapshot_sha256'],
        'transfer_sha256':
            evidencia['transfer_inventory_sha256'],
        'reconciliation_sha256':
            evidencia['reconciliation_sha256'],
        'authorization_sha256':
            auth['authorization_sha256'],
        'execution_scope_sha256': digest(scope),
    }

    return {
        'status': 'LOCAL_FINAL_INTEGRAL_PLAN_BLOCKED',
        'sql': sql,
        'sql_sha256':
            hashlib.sha256(sql.encode()).hexdigest(),
        'parameters': parametros,
        'job_id': job_id(
            scope, 'confirm_historical'
        ),
        'maximum_bytes_billed':
            next_query_cap(facturacion),
        'stage_evidence': evidencia,
        'execution_authorized': False,
        'remote_results_verified': False,
    }
