"""Candidate authorization and billing controls. No cloud operations."""
import hashlib
import json
import re
from datetime import datetime, timezone

PROJECT = 'bvl-analytics-2026'
REGION = 'southamerica-west1'
ACCOUNT = 'sa-bvl-bigquery@bvl-analytics-2026.iam.gserviceaccount.com'
QUERY_LIMIT = 100 * 1024**2
ATTEMPT_LIMIT = 5 * 1024**3
PRODUCTS = ('actividad_sab_diaria', 'empresa_trimestre', 'mercado_valor_diario')


def require(ok, msg):
    if not ok:
        raise ValueError(msg)


def canonical(doc):
    return json.dumps(doc, sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False).encode()


def digest(doc):
    return hashlib.sha256(canonical(doc)).hexdigest()


def unique(pairs):
    out = {}
    for k, v in pairs:
        require(k not in out, 'Duplicate JSON key')
        out[k] = v
    return out


def ident(value):
    require(type(value) is str and re.fullmatch(r'[A-Za-z0-9_]{1,80}', value), 'Invalid ID')
    return value


def pin(value):
    require(type(value) is str and re.fullmatch(r'[0-9a-f]{64}', value), 'Invalid SHA256')
    return value


def expected_scope(snapshot, commit, batch, run, attempt):
    require(snapshot['status'] == 'LOCAL_DOCUMENTARY_CANDIDATE' and snapshot['execution_authorized'] is False, 'Invalid snapshot')
    require(set(snapshot['products']) == set(PRODUCTS), 'Invalid products')
    require(type(commit) is str and re.fullmatch(r'[0-9a-f]{40}', commit), 'Invalid commit')
    return dict(project=PROJECT, region=REGION, service_account=ACCOUNT,
                executor_commit=commit, batch_id=ident(batch), run_id=ident(run), attempt_id=ident(attempt),
                gold_version=snapshot['version_id'], snapshot_sha256=digest(snapshot),
                release_sha256=pin(snapshot['release']['sha256']),
                targets=[f'{PROJECT}.gold_analytics.{p}' for p in PRODUCTS],
                staging=[f'{PROJECT}.gold_analytics_staging.{p}_hist_{batch}' for p in PRODUCTS],
                max_query_bytes=QUERY_LIMIT, max_attempt_bytes=ATTEMPT_LIMIT,
                max_load_jobs=3, automatic_retries=0, final_truncate=False)


def utc(value):
    require(type(value) is str and value.endswith('Z'), 'UTC required')
    return datetime.fromisoformat(value[:-1]+'+00:00')


def validate_authorization(raw, signature, key, trusted_key_sha, scope, phase, now, *, stage_evidence=None):
    from verificar_firma_quality import verificar_firma_ecdsa
    require(hashlib.sha256(key).hexdigest() == pin(trusted_key_sha), 'Untrusted key')
    verificar_firma_ecdsa(raw, signature, key)
    doc = json.loads(raw, object_pairs_hook=unique)
    require(set(doc) == {'schema_version','phase','scope','not_before_utc','expires_at_utc','stage_evidence'}, 'Invalid fields')
    require(doc['schema_version']=='BVL-BQ-HISTORICAL-AUTHORIZATION-v1' and phase in ('STAGING','FINAL') and doc['phase']==phase, 'Invalid phase')
    require(canonical(doc['scope']) == canonical(scope), 'Scope mismatch')
    require(now.tzinfo is not None and utc(doc['not_before_utc']) <= now < utc(doc['expires_at_utc']), 'Expired or premature')
    if phase == 'FINAL':
        require(type(stage_evidence) is dict and set(stage_evidence)=={'staging_authorization_sha256','transfer_inventory_sha256','reconciliation_sha256','lock_generation'}, 'Missing stage evidence')
        for k in ('staging_authorization_sha256','transfer_inventory_sha256','reconciliation_sha256'):
            pin(stage_evidence[k])
        require(type(stage_evidence['lock_generation']) is str and re.fullmatch(r'[1-9][0-9]*',stage_evidence['lock_generation']), 'Invalid lock')
        require(canonical(doc['stage_evidence']) == canonical(stage_evidence), 'Stage evidence mismatch')
    else:
        require(stage_evidence is None and doc['stage_evidence'] is None, 'Unexpected stage evidence')
    return {'signature_validated_locally':True,'authorization_sha256':hashlib.sha256(raw).hexdigest(),'execution_authorized':False}


def job_id(scope, operation):
    return 'bvl_hist_'+digest({'scope':scope,'operation':ident(operation)})


def billing_total(jobs):
    """Leaf-only accounting, fail closed on unresolved or incomplete script children.
    Input must be an independently obtained complete job inventory; not a cloud reader.
    """
    by_id = {}
    for j in jobs:
        require(set(j)=={'id','parent','kind','done','bytes_billed','child_count'}, 'Invalid job record')
        require(j['id'] not in by_id and j['done'] is True, 'Duplicate or unresolved job')
        require(type(j['child_count']) is int and j['child_count']>=0, 'Invalid child count')
        require(j['kind'] in ('SCRIPT','QUERY','LOAD'), 'Unknown job type')
        by_id[j['id']]=j
    total=0
    for j in jobs:
        children=[c for c in jobs if c['parent']==j['id']]
        require(len(children)==j['child_count'], 'Incomplete child inventory')
        if j['parent'] is not None:
            require(j['parent'] in by_id and by_id[j['parent']]['kind']=='SCRIPT' and by_id[j['parent']]['parent'] is None, 'Invalid parent')
        if j['kind']=='SCRIPT':
            require(j['parent'] is None and bool(children), 'Unresolved script')
            continue
        require(not children and type(j['bytes_billed']) is int and j['bytes_billed']>=0, 'Unknown billing')
        require(j['bytes_billed'] <= QUERY_LIMIT if j['kind']=='QUERY' else j['bytes_billed']==0, 'Job limit exceeded')
        total+=j['bytes_billed']
    require(total<=ATTEMPT_LIMIT,'Attempt limit exceeded')
    return total


def next_query_cap(jobs):
    remaining=ATTEMPT_LIMIT-billing_total(jobs)
    require(remaining>0,'Budget exhausted')
    return min(QUERY_LIMIT,remaining)


def exigir_autorizacion_operativa(*args, **kwargs):
    raise PermissionError('Candidate only: remote authorization and operational executor pending')
