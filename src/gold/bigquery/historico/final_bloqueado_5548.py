"""Preparacion FINAL local: conserva el SQL bloqueado y vincula la continuidad.
No genera autorizacion ejecutable ni llama a BigQuery.
"""
from control_ejecucion_historica import require, digest, PRODUCTS
from generar_confirmacion_historica_v2 import generar_confirmacion
from sesion_cloud_historica import sha, escribir_exclusivo


def preparar_final_bloqueado(sesion, conciliacion):
    sesion.revalidar()
    require(conciliacion['status'] == 'STAGING_RECONCILIATION_PENDING_QUALITY', 'Conciliacion pendiente')
    require(conciliacion['scope'] == sesion.scope and conciliacion['final_authorized'] is False, 'Scope FINAL incompatible')
    require(conciliacion['continuity_authorization_sha256'] == sha(sesion._raw_cont), 'Continuidad no vinculada')
    sql = generar_confirmacion(sesion.contratos, sesion.scope['batch_id'])
    require(sql.startswith('ASSERT FALSE'), 'Guarda FINAL ausente')
    e = conciliacion['stage_evidence']
    counts = {p:int(conciliacion['cargas'][p]['statistics']['load']['outputRows']) for p in PRODUCTS}
    require(counts == {'actividad_sab_diaria':21911,'empresa_trimestre':5158,'mercado_valor_diario':83130}, 'Conteos FINAL incompatibles')
    plan = {'status':'LOCAL_FINAL_PLAN_BLOCKED', 'original_scope_sha256':sesion.contexto['scope_sha256'],
        'continuation_executor_commit':sesion.commit, 'continuity_authorization_sha256':sha(sesion._raw_cont),
        'continuity_signature_sha256':sha(sesion._sig_cont), 'policy_sha256':sesion.policy_sha256,
        'reconciliation_document_sha256':digest(conciliacion), 'stage_evidence':e,
        'sql_blocked_sha256':sha(sql.encode()), 'sql':sql, 'rows':counts,
        'independent_job_inventory_required':True,
        'independent_final_authorization_required':True, 'execution_authorized':False,
        'final_authorized':False,'release_authorized':False}
    path=sesion.journal/'plan_final_bloqueado_5548.json'
    if path.exists():
        import json
        require(json.loads(path.read_bytes()) == plan, 'Plan FINAL persistente incompatible')
    else:
        escribir_exclusivo(path,plan)
    return plan
