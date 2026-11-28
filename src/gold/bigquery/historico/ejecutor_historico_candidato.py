"""Local historical job plans and simulated recovery. No authenticated execution."""
from unittest.mock import Mock
from control_ejecucion_historica import (
    PROJECT, REGION, PRODUCTS, require, ident, digest, job_id, next_query_cap,
)
from puente_transferencia_reserva import PREFIX
import re

ROWS = {'mercado_valor_diario':83130,'actividad_sab_diaria':21911,'empresa_trimestre':5158}
COLS = {'mercado_valor_diario':41,'actividad_sab_diaria':41,'empresa_trimestre':58}
KEYS = {'mercado_valor_diario':['nemonico','fecha'],'actividad_sab_diaria':['fecha','codigo_sab'],'empresa_trimestre':['id_registro']}
PART = {'mercado_valor_diario':'fecha','actividad_sab_diaria':'fecha','empresa_trimestre':'fecha_fin_trimestre'}
CLUSTER = {'mercado_valor_diario':['nemonico'],'actividad_sab_diaria':['codigo_sab'],'empresa_trimestre':['id_registro','rpj']}

def qname(s):
    require(type(s) is str and re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*',s), 'Invalid column')
    return '`'+s+'`'

def table(s):
    require(type(s) is str and re.fullmatch(r'bvl-analytics-2026\.gold_analytics(?:_staging|_control)?\.[A-Za-z_][A-Za-z0-9_]*',s), 'Invalid table')
    return '`'+s+'`'

def plans(scope, contracts, inventory):
    """Inventory must be the materialized transfer, not the original Gold files."""
    require(scope['project']==PROJECT and scope['region']==REGION, 'Scope mismatch')
    batch=ident(scope['batch_id'])
    require(set(contracts)==set(PRODUCTS), 'Contracts incomplete')
    require(scope['targets']==[f'{PROJECT}.gold_analytics.{p}' for p in PRODUCTS], 'Targets mismatch')
    require(scope['staging']==[f'{PROJECT}.gold_analytics_staging.{p}_hist_{batch}' for p in PRODUCTS], 'Staging mismatch')
    require(len(inventory)==len({r['uri'] for r in inventory}), 'Duplicate URI')
    result={}
    for p, target, staging in zip(PRODUCTS,scope['targets'],scope['staging']):
        c=contracts[p]; fields=c['columns']; names=[f['name'] for f in fields]
        require(c['product']==p and c['business_keys']==KEYS[p] and len(names)==len(set(names))==COLS[p], 'Contract mismatch')
        require(set(KEYS[p]+[PART[p]]+CLUSTER[p])<=set(names),'Missing keys/layout')
        schema=[]
        for f in fields:
            qname(f['name']); require(f['bigquery_type'] in {'STRING','DATE','FLOAT64','BOOL','INT64','NUMERIC'} and type(f['nullable']) is bool,'Invalid schema')
            schema.append({'name':f['name'],'type':f['bigquery_type'],'mode':'NULLABLE' if f['nullable'] else 'REQUIRED'})
        prefix=PREFIX+'batch_id='+batch+'/'+p+'/'
        files=[r for r in inventory if r['uri'].startswith(prefix)]
        require(bool(files),'Missing transfer files')
        for r in files:
            rel=r['uri'][len(prefix):]
            require(re.fullmatch(r'(?:[A-Za-z0-9_=.-]+/)*[A-Za-z0-9_=.-]+\.parquet',rel) and all(x not in ('.','..') for x in rel.split('/')), 'Invalid path')
            require(type(r['size_bytes']) is int and r['size_bytes']>0 and re.fullmatch(r'[0-9a-f]{64}',r['sha256']) and re.fullmatch(r'[1-9][0-9]*',r['generation']),'Invalid transfer reference')
        result[p]={'target':target,'staging':staging,'schema':schema,'source_uris':sorted(r['uri'] for r in files),'source_refs':sorted(files,key=lambda r:r['uri']),'load_job_id':job_id(scope,'load_'+p),'rows':ROWS[p],'partition':PART[p],'clustering':CLUSTER[p]}
    require(sum(len(v['source_uris']) for v in result.values())==len(inventory),'Unexpected transfer file')
    return result

def candidate_sql(plan):
    """Blocked SQL template: final tables must already exist; ledger v2 integration pending."""
    require(set(plan)==set(PRODUCTS),'Incomplete plan')
    sql=['ASSERT FALSE AS \'CANDIDATE_ONLY_NO_EXECUTION\';','BEGIN TRANSACTION;']
    for p in PRODUCTS:
        d=plan[p]; t=table(d['target']); s=table(d['staging']); n=ROWS[p]
        cols=', '.join(qname(f['name']) for f in d['schema'])
        keys=', '.join(qname(k) for k in KEYS[p]); invalid=' OR '.join(qname(k)+' IS NULL' for k in KEYS[p])
        sql += [f'ASSERT (SELECT COUNT(*) FROM {t}) = 0 AS \'Target not empty\';',f'ASSERT (SELECT COUNT(*) FROM {s}) = {n} AS \'Staging count mismatch\';',f'ASSERT (SELECT COUNT(*) FROM {s} WHERE {invalid}) = 0 AS \'Null keys\';',f'ASSERT (SELECT COUNT(*) FROM (SELECT {keys} FROM {s} GROUP BY {keys} HAVING COUNT(*) > 1)) = 0 AS \'Duplicate keys\';',f'INSERT INTO {t} ({cols}) SELECT {cols} FROM {s};',f'ASSERT (SELECT COUNT(*) FROM {t}) = {n} AS \'Target count mismatch\';',f'ASSERT NOT EXISTS (SELECT {cols} FROM {s} EXCEPT DISTINCT SELECT {cols} FROM {t}) AS \'Missing rows\';',f'ASSERT NOT EXISTS (SELECT {cols} FROM {t} EXCEPT DISTINCT SELECT {cols} FROM {s}) AS \'Unexpected rows\';']
    sql += ['-- TODO: bind approved v2 ledger and activation in this same transaction.','ROLLBACK TRANSACTION;']
    return '\n'.join(sql)+'\n'

class JobsCandidato:
    def __init__(self, client):
        if not isinstance(client,Mock): raise PermissionError('Real client blocked')
        self.client=client
    def recuperar(self, expected_id, expected_config):
        """Mock response in API representation; compare exact supplied config subset."""
        j=self.client.get_job(expected_id,project=PROJECT,location=REGION,retry=None,timeout=60)
        raw=j.to_api_repr(); ref=raw['jobReference']; conf=raw['configuration']
        require(ref=={'projectId':PROJECT,'location':REGION,'jobId':expected_id},'Job identity mismatch')
        for kind, fields in expected_config.items():
            require(kind in conf and all(conf[kind].get(k)==v for k,v in fields.items()),'Job config mismatch')
        require(raw['status']['state']=='DONE' and not raw['status'].get('errorResult'),'Job unresolved or failed')
        return raw

def query_config(jobs):
    return {'maximumBytesBilled':str(next_query_cap(jobs)),'useQueryCache':False,'useLegacySql':False}

def exigir_autorizacion_operativa(*args,**kwargs):
    raise PermissionError('Historical candidate only; no live executor')


def presentar_o_recuperar_carga(
    cliente_bq,
    cliente_gcs,
    contexto,
    contratos,
    inventario,
    token,
    producto,
    *,
    snapshot,
    authorization,
    signature,
    quality_key,
    trusted_key_sha256,
    now,
):
    """Integracion local mediante clientes simulados.

    Revalida autorizacion, reserva e inventario.
    No reintenta una presentacion incierta.
    No libera la reserva.
    """

    from copy import deepcopy
    from google.cloud import bigquery
    from google.api_core.exceptions import NotFound
    from adaptador_gcs_historico import GCSHistoricoCandidato
    from orquestador_historico_local import (
        preparar_contexto,
        planificar_staging,
    )
    from puente_transferencia_reserva import LOCK, canon

    require(
        isinstance(cliente_bq, Mock)
        and isinstance(cliente_gcs, Mock),
        'Clientes reales bloqueados'
    )

    require(producto in PRODUCTS, 'Producto incompatible')

    scope = contexto['scope']

    contexto_verificado = preparar_contexto(
        snapshot,
        scope['executor_commit'],
        scope['batch_id'],
        scope['run_id'],
        scope['attempt_id'],
        authorization,
        signature,
        quality_key,
        trusted_key_sha256,
        now,
    )

    require(
        contexto_verificado == contexto,
        'Autorizacion o contexto alterado'
    )

    staging = planificar_staging(
        contexto_verificado,
        contratos,
        inventario,
    )

    plan = staging['plans'][producto]

    config_esperada = staging['load_configs'][producto]

    gcs = GCSHistoricoCandidato(cliente_gcs)

    require(token['uri'] == LOCK, 'Reserva incompatible')

    cuerpo_esperado = canon({
        'batch_id': scope['batch_id'],
        'run_id': scope['run_id'],
        'attempt_id': scope['attempt_id'],
        'version': scope['gold_version'],
        'service_account': scope['service_account'],
    })

    def verificar_precondiciones():
        require(
            gcs.verificar_vigente(token) == cuerpo_esperado,
            'Reserva no pertenece al intento'
        )

        gcs.verificar_inventario(inventario)

    verificar_precondiciones()

    identificador_job = plan['load_job_id']

    try:

        cliente_bq.get_job(
            identificador_job,
            project=PROJECT,
            location=REGION,
            retry=None,
            timeout=60,
        )

        accion = 'RECOVERED'

    except NotFound:

        verificar_precondiciones()

        config_sdk = bigquery.LoadJobConfig.from_api_repr(
            deepcopy(config_esperada)
        )

        require(
            config_sdk.write_disposition == 'WRITE_EMPTY',
            'Disposicion incompatible'
        )

        require(
            config_sdk.source_format == 'PARQUET',
            'Formato incompatible'
        )

        try:

            cliente_bq.load_table_from_uri(
                plan['source_uris'],
                plan['staging'],
                job_id=identificador_job,
                project=PROJECT,
                location=REGION,
                job_config=config_sdk,
                retry=None,
                timeout=60,
            )

        except Exception as exc:

            raise RuntimeError(
                'Presentacion incierta o fallida: '
                'conservar reserva y recuperar job '
                + identificador_job
            ) from exc

        accion = 'SUBMITTED'

    raw = JobsCandidato(cliente_bq).recuperar(
        identificador_job,
        config_esperada,
    )

    require(
        int(raw['statistics']['load']['outputRows'])
        == ROWS[producto],
        'Conteo de carga incompatible'
    )

    verificar_precondiciones()

    return {
        'action': accion,
        'product': producto,
        'job_id': identificador_job,
        'job': raw,
        'execution_authorized': False,
        'remote_execution_verified': False,
    }
