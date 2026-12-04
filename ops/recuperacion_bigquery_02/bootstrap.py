"""Recuperacion BigQuery 02 - Fase 8 (mercado_valor_diario, intento gold-t22-20261129T220000Z).

Se ejecuta como `python -c <este archivo>` en la imagen del ejecutor Gold f74812e (sa-bvl-bigquery).
Su SHA-256 debe coincidir con `bootstrap_sha256` de la autorizacion de recuperacion firmada por Quality.

Diferencias con recuperacion 01:
- Corrige el RecursionError: `Cliente.get_job` ya no espera. La espera es un sondeo con `reload()` y,
  como `reload()` vuelve a llamar a `Cliente.get_job`, ya no se forma el ciclo
  get_job -> wait -> result -> reload -> get_job.
- LOAD, PRECHECK y MERGE ya terminaron (DONE, sin error): se recuperan, nunca se reenvian.
  Solo se pueden presentar RECONCILE y VERIFY_COMMIT.
- Usa una autorizacion operativa BigQuery renovada: identica a la original salvo la vigencia y el
  authorization_id. Cualquier otro campo distinto la rechaza.
- Los conteos esperados son posteriores al MERGE (83186 en mercado).
"""
import copy
import hashlib
import json
import os
import sys
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path

P = 'bvl-analytics-2026'
R = 'southamerica-west1'
SA = 'sa-bvl-bigquery@' + P + '.iam.gserviceaccount.com'
GOLD = 'f74812e2f5ec626e6ada90990094d02645b7013a'
OLD = 'v01-gold-v3-20261128t175208z-067ad9ef'
PEM_SHA = 'b19da9a7bc0c801463003ad009223e5f5421204d5f83396f998d1fc89505439f'
OPS = ('load', 'precheck', 'merge', 'reconcile', 'verify_commit')
RECUPERADAS = ('load', 'precheck', 'merge')
NUEVAS = ('reconcile', 'verify_commit')
LOAD = 'bvl_t21_load_ef5f0a905203bcebee71ca21165696d46b44250c47d53eb6971b10bf5375b1cd'
COUNTS = {'mercado_valor_diario': 83186, 'actividad_sab_diaria': 21911, 'empresa_trimestre': 5158}
SECUENCIA = '02'
# Campos que la renovacion de la autorizacion operativa puede cambiar. Ningun otro.
RENOVABLES = {'not_before_utc', 'expires_at_utc', 'authorization_id'}
ESPERA_MAX_S = 900
SONDEO_S = 3


def need(ok, msg):
    if not ok:
        raise RuntimeError(msg)


def sha(b):
    return hashlib.sha256(b).hexdigest()


def enc(x):
    return (json.dumps(x, sort_keys=True, indent=2, ensure_ascii=False) + '\n').encode()


def now():
    return datetime.now(timezone.utc)


def date(x):
    return datetime.fromisoformat(x.replace('Z', '+00:00'))


def window(d):
    need(date(d['not_before_utc']) <= now() < date(d['expires_at_utc']), 'Autorizacion vencida o no vigente')


def verificar_renovacion(original, renovada):
    """La autorizacion renovada solo puede diferir de la original en vigencia e identificador."""
    need(set(original) == set(renovada), 'Renovacion con campos distintos')
    distintos = {k for k in original if original[k] != renovada[k]}
    need(distintos <= RENOVABLES, 'Renovacion altera campos vinculados: ' + ','.join(sorted(distintos - RENOVABLES)))
    need(renovada['authorization_id'] != original['authorization_id'], 'Renovacion sin identificador nuevo')
    need(date(renovada['expires_at_utc']) > date(original['expires_at_utc']), 'Renovacion no extiende vigencia')


def normalizar(raw, esperado):
    # Solo equivalencias de transporte conocidas (igual que recuperacion 01). No omitir diferencias desconocidas.
    import re
    c = copy.deepcopy(raw)
    tipo = 'query' if 'query' in esperado else 'load'
    if 'jobType' in c and 'jobType' not in esperado:
        need(c.pop('jobType') == tipo.upper(), 'Tipo remoto distinto')
    if 'dryRun' in c and 'dryRun' not in esperado:
        need(c.pop('dryRun') is False, 'dryRun distinto')
    sec = c[tipo]
    exp = esperado[tipo]
    defaults = ({'priority': 'INTERACTIVE', 'createDisposition': 'CREATE_IF_NEEDED'} if tipo == 'query' else
                {'sourceUris': [], 'allowJaggedRows': False, 'allowQuotedNewlines': False, 'skipLeadingRows': 0})
    for k, v in defaults.items():
        if k in sec and k not in exp and sec[k] == v:
            sec.pop(k)
    if tipo == 'query' and 'destinationTable' not in exp and 'destinationTable' in sec:
        d = sec['destinationTable']
        if (d.get('projectId') == P and re.fullmatch(r'_[A-Za-z0-9_]+', d.get('datasetId', ''))
                and re.fullmatch(r'anon[A-Za-z0-9_]+', d.get('tableId', ''))):
            sec.pop('destinationTable')
            if 'writeDisposition' not in exp and sec.get('writeDisposition') in ('WRITE_TRUNCATE', 'WRITE_EMPTY'):
                sec.pop('writeDisposition')
    return c


def exponer(job):
    """to_api_repr() de la libreria solo prepara el envio (sin status ni statistics).
    Se expone la vista remota viva del Job, sin exigir estado: no espera ni consulta nada."""
    ref = job._properties.get('jobReference') or {}
    need(ref.get('jobId') == job.job_id and ref.get('projectId') == P and ref.get('location') == R,
         'Identidad de Job remoto incompatible')
    job.to_api_repr = lambda j=job: copy.deepcopy(j._properties)
    return job


def completar(job):
    """Exige un Job terminado sin error y con metadatos remotos completos."""
    exponer(job)
    raw = job._properties
    for field in ('jobReference', 'configuration', 'status', 'statistics'):
        need(isinstance(raw.get(field), dict), 'Metadato remoto ausente: ' + field)
    st = raw['status']
    need(st.get('state') == 'DONE' and not st.get('errorResult') and not st.get('errors'),
         'Job remoto no exitoso: ' + job.job_id)
    return job


def esperar(job, espera_max=ESPERA_MAX_S, sondeo=SONDEO_S, dormir=time.sleep):
    """Sondeo sin recursion: reload() -> Cliente.get_job, que no espera."""
    limite = time.monotonic() + espera_max
    while job.state != 'DONE':
        need(time.monotonic() < limite, 'Job sin terminar dentro del plazo: ' + job.job_id)
        dormir(sondeo)
        job.reload(retry=None, timeout=60)
    return completar(job)


def crear_cliente(base, expected_ids, configs, vigente, espera=esperar):
    """Cliente BigQuery acotado: solo consulta los Jobs del intento y solo presenta RECONCILE/VERIFY_COMMIT."""
    permitidos = set(expected_ids.values())

    class Cliente(base):
        def load_table_from_file(self, *a, **kw):
            raise PermissionError('PROHIBIDA_REPETICION_LOAD')

        load_table_from_uri = load_table_from_dataframe = load_table_from_json = load_table_from_file

        def get_job(self, job_id, *a, **kw):
            j = super().get_job(job_id, *a, **kw)
            need(j.job_id in permitidos, 'Consulta de Job fuera de alcance')
            return exponer(j)

        def query(self, query, *a, **kw):
            vigente()
            jid = kw.get('job_id')
            op = next((k for k, v in expected_ids.items() if v == jid), None)
            need(op is not None, 'Job SQL no autorizado')
            if op not in NUEVAS:
                raise PermissionError('PROHIBIDA_REPETICION_' + op.upper())
            need(kw.get('job_config') is not None and query == configs[op]['query']['query'], 'SQL fuera de alcance')
            actual = copy.deepcopy(kw['job_config'].to_api_repr())
            actual['query']['query'] = query
            need(actual == configs[op], 'Configuracion SQL fuera de alcance: ' + op)
            from google.api_core.exceptions import NotFound
            try:
                base.get_job(self, jid, project=P, location=R, retry=None, timeout=60)
            except NotFound:
                pass
            else:
                raise RuntimeError('Job existente; no reenviar: ' + op)
            kw['job_retry'] = None
            kw['retry'] = None
            print('ENVIANDO_SQL_AUTORIZADO', op, jid, flush=True)
            return espera(super().query(query, *a, **kw))

    return Cliente


def install_verifier(cfg):
    original = cfg.verificar_job

    class Proxy:
        def __init__(self, raw):
            self.raw = raw

        def to_api_repr(self):
            return copy.deepcopy(self.raw)

    def verificar(job, intent, expected):
        raw = copy.deepcopy(job.to_api_repr())
        raw['configuration'] = normalizar(raw['configuration'], expected)
        return original(Proxy(raw), intent, expected)

    cfg.verificar_job = verificar
    for mod in tuple(sys.modules.values()):
        if mod is not None and vars(mod).get('verificar_job') is original:
            mod.verificar_job = verificar
    return verificar


def principal():
    from google.cloud import storage, bigquery
    from google.api_core.exceptions import NotFound
    from autorizacion_bigquery_t21 import validar_firma
    import ejecutor_bigquery_operativo_t22 as operative
    import ejecutor_bigquery_t21 as ids
    import configuracion_job_t21 as cfg
    import carga_bigquery_t21 as carga
    import validadores_bigquery_t22 as validators

    operative.verificar_identidad()
    need(operative.commit_actual() == GOLD, 'Release de contenedor distinto')
    gcs = storage.Client(project=P)

    def blob(u):
        need(u.startswith(('gs://bvl26-control-7f3a9c/', 'gs://bvl26-gold-7f3a9c/')), 'Bucket incompatible')
        b, n = u[5:].split('/', 1)
        return gcs.bucket(b).blob(n)

    def read(ref):
        b = blob(ref['uri'])
        g = int(ref['generation'])
        b.reload(retry=None, timeout=60)
        need(int(b.generation) == g, 'Generacion actual distinta: ' + ref['uri'])
        raw = b.download_as_bytes(if_generation_match=g, retry=None, timeout=60)
        need(sha(raw) == ref['sha256'] and len(raw) == ref['size_bytes'], 'Referencia distinta: ' + ref['uri'])
        return raw

    def read_contenido(ref):
        """Lectura fijada por contenido: uri + sha256/size (documento) o solo uri (firma, verificada por ECDSA)."""
        need(set(ref) <= {'uri', 'sha256', 'size_bytes'} and ref['uri'].startswith(
            'gs://bvl26-control-7f3a9c/authorizations/recurrent/gold/mercado_valor_diario/'), 'Referencia fuera de alcance')
        b = blob(ref['uri'])
        b.reload(retry=None, timeout=60)
        raw = b.download_as_bytes(if_generation_match=int(b.generation), retry=None, timeout=60)
        if 'sha256' in ref:
            need(sha(raw) == ref['sha256'] and len(raw) == ref['size_bytes'], 'Contenido distinto: ' + ref['uri'])
        return raw

    def create(u, doc):
        raw = enc(doc)
        b = blob(u)
        b.upload_from_string(raw, content_type='application/json', if_generation_match=0, retry=None, timeout=60)
        b.reload(retry=None, timeout=60)
        ref = {'uri': u, 'generation': str(int(b.generation)), 'sha256': sha(raw), 'size_bytes': len(raw)}
        need(read(ref) == raw, 'Escritura no verificada')
        return ref

    def envref(k):
        return json.loads(os.environ[k])

    # 1. Autorizacion de recuperacion 02 firmada por Quality.
    pem = read(envref('BVL_PEM_REF'))
    need(sha(pem) == PEM_SHA, 'Clave Quality distinta')
    rr = envref('BVL_RECOVERY_REF')
    sr = envref('BVL_RECOVERY_SIG_REF')
    doc = validar_firma(read(rr), read(sr), pem)
    window(doc)
    need(doc['schema_version'] == 'BVL-F8-BIGQUERY-RECOVERY-v2' and doc['recovery_sequence'] == SECUENCIA
         and doc['recovery_authorized'] is True and doc['repeat_load_allowed'] is False
         and doc['repeat_merge_allowed'] is False and doc['automatic_retries'] == 0
         and doc['claim_delete_allowed'] is False, 'Ratificacion de recuperacion incompatible')
    need(doc['recovered_operations'] == list(RECUPERADAS) and doc['allowed_new_operations'] == list(NUEVAS),
         'Operaciones de recuperacion distintas')
    need(doc['project'] == P and doc['region'] == R and doc['service_account'] == SA
         and doc['executor_commit'] == GOLD, 'Identidad de recuperacion distinta')
    need(doc['bootstrap_sha256'] == sha(sys.orig_argv[sys.orig_argv.index('-c') + 1].encode()),
         'Bootstrap de recuperacion no firmado')
    need(doc['expected_counts'] == COUNTS, 'Conteos autorizados distintos')
    for name, h in doc['source_hashes'].items():
        path = Path('/app') / name
        need(path.is_file() and sha(path.read_bytes()) == h, 'Fuente de release distinta: ' + name)

    # 2. Entrada historica (evidencia) y claim original, sin modificar.
    original_input = doc['original_input']
    stage = validar_firma(read(original_input), read(doc['original_input_signature']), pem)
    ctx = {k: doc[k] for k in ('run_id', 'attempt_id', 'batch_id')}
    need(stage['schema_version'] == 'BVL-T22-JOB-INPUT-v1' and stage['stage'] == 'bigquery'
         and stage['service_account'] == SA and stage['executor_commit'] == GOLD and stage['stage_authorized'] is True
         and all(stage[k] == v for k, v in ctx.items()), 'Entrada historica incompatible')
    need(set(stage['files']) == {'datos', 'autorizacion', 'firma', 'quality', 'quality-firma'},
         'Archivos originales distintos')
    claim_ref = doc['original_claim']
    claim = json.loads(read(claim_ref))
    need(claim == {'stage': 'bigquery', 'input_sha256': original_input['sha256'], 'executor_commit': GOLD, **ctx},
         'Claim original distinto')
    aud = f"gs://bvl26-control-7f3a9c/audit/gold/run_id={ctx['run_id']}/attempt_id={ctx['attempt_id']}/"
    need(claim_ref['uri'] == aud + 'remote_jobs/bigquery/claim.json', 'Claim fuera de alcance')

    # 3. Recuperacion 01 fallida queda fijada como evidencia; la 02 no debe haber empezado.
    previa = doc['previous_recovery']
    need(previa['claim']['uri'] == aud + 'recoveries/bigquery/01/claim.json'
         and previa['error']['uri'] == aud + 'recoveries/bigquery/01/error.json', 'Recuperacion previa fuera de alcance')
    read(previa['claim'])
    need(json.loads(read(previa['error']))['message'] == 'QUERY_INCIERTA: BLOCK_AND_RECOVER', 'Error previo distinto')
    prefix = aud + 'recoveries/bigquery/' + SECUENCIA + '/'
    need(not blob(aud + 'remote_jobs/bigquery/receipt.json').exists(retry=None), 'BigQuery ya tiene recibo')
    need(not blob(prefix + 'claim.json').exists(retry=None), 'Recuperacion ya iniciada')

    # 4. Datos, configuraciones y autorizacion operativa renovada.
    files = {k: read(r) for k, r in stage['files'].items()}
    datos = json.loads(files['datos'])
    p = datos['parametros']
    need(all(p[k] == v for k, v in ctx.items()), 'Parametros de otro intento')
    context, _, configs = operative.preparar(datos, GOLD)
    need(sha(enc(configs)) == doc['configs_sha256'] and sha(enc(context)) == doc['context_sha256'],
         'Configuraciones firmadas distintas')
    bqa_original = validar_firma(files['autorizacion'], files['firma'], pem)
    bqa_raw = read_contenido(doc['operational_authorization'])
    bqa_sig = read_contenido(doc['operational_authorization_signature'])
    bqa = validar_firma(bqa_raw, bqa_sig, pem)
    verificar_renovacion(bqa_original, bqa)
    window(bqa)
    need(all(bqa[k] == v for k, v in context.items()), 'Autorizacion operativa distinta')
    read(doc['active_lock'])
    read(doc['persistent_claim'])
    need(doc['active_lock'] == context['active_lock'] and doc['persistent_claim'] == context['persistent_claim'],
         'Reserva/claim fuera de alcance')
    expected_ids = {op: ids.job_id(p, op) for op in OPS}
    need(expected_ids == doc['job_ids'] and expected_ids['load'] == LOAD, 'IDs deterministas distintos')

    # 5. Estado remoto: LOAD/PRECHECK/MERGE terminados; RECONCILE/VERIFY_COMMIT sin presentar; conteos post-MERGE.
    install_verifier(cfg)
    base = bigquery.Client
    bq = base(project=P, location=R)
    for op in RECUPERADAS:
        completar(bq.get_job(expected_ids[op], project=P, location=R, retry=None, timeout=60))
    load = completar(bq.get_job(LOAD, project=P, location=R, retry=None, timeout=60))
    validators.verificar_job_final(load, p, 'load', configs['load'])
    need(carga.validar_resultado_carga(load)['loaded_rows'] == 56, 'LOAD anterior distinto')
    for op in NUEVAS:
        try:
            bq.get_job(expected_ids[op], project=P, location=R, retry=None, timeout=60)
        except NotFound:
            continue
        raise RuntimeError('Ya existe Job ' + op + '; requiere revision manual')
    for t, n in COUNTS.items():
        v = bq.get_table(P + '.gold_analytics.' + t, retry=None, timeout=60)
        need(v.num_rows == n and v.labels.get('version_gold') == OLD, 'Base Gold distinta: ' + t)
    need(bq.get_table(P + '.gold_analytics_staging.mercado_valor_diario_delta', retry=None, timeout=60).num_rows == 56,
         'Staging no coincide')

    def vigente():
        window(doc)
        window(bqa)

    Cliente = crear_cliente(base, expected_ids, configs, vigente)
    vigente()
    recovery_claim = create(prefix + 'claim.json', {
        'recovery_input': rr, 'original_claim': claim_ref, 'previous_recovery': previa, 'job_ids': expected_ids,
        'recovered_operations': list(RECUPERADAS), 'allowed_new_operations': list(NUEVAS),
        'executor_commit': GOLD, 'repeat_load_allowed': False, 'repeat_merge_allowed': False, **ctx})
    try:
        bigquery.Client = Cliente
        # Ejecutor original sin modificar: recupera LOAD/PRECHECK/MERGE y presenta RECONCILE/VERIFY_COMMIT.
        result = operative.ejecutar(datos, bqa_raw, bqa_sig, pem, files['quality'], files['quality-firma'])
        need(result['status'] == 'SEQUENCE_VALIDATED_CANDIDATE', 'Secuencia no completada: ' + json.dumps(result, default=str))
        need(all(result[k] == v for k, v in ctx.items()) and result['executor_commit'] == GOLD
             and result['operational_payload_sha256'] == context['operational_payload_sha256'], 'Resultado fuera de alcance')
        need(result['evidence']['load']['loaded_rows'] == 56 and result['evidence']['load']['job_id'] == LOAD,
             'LOAD recuperado distinto')
        for op, jid in expected_ids.items():
            j = completar(bq.get_job(jid, project=P, location=R, retry=None, timeout=60))
            cfg.verificar_job(j, cfg.construir_intencion(p, jid, op, configs[op]), configs[op])
        for t, n in COUNTS.items():
            v = bq.get_table(P + '.gold_analytics.' + t, retry=None, timeout=60)
            need(v.num_rows == n and v.labels.get('version_gold') == OLD, 'Conteo o etiqueta inesperado: ' + t)
        read(claim_ref)
        read(doc['active_lock'])
        read(doc['persistent_claim'])
        standard = {'stage': 'bigquery', 'input_sha256': original_input['sha256'], 'result': result,
                    'quality_review_required': True}
        evidence = {'schema_version': 'BVL-F8-BIGQUERY-RECOVERY-RECEIPT-v2', **ctx, 'recovery_input': rr,
                    'recovery_claim': recovery_claim, 'original_claim': claim_ref, 'original_input': original_input,
                    'previous_recovery': previa, 'operational_authorization': doc['operational_authorization'],
                    'load_reused': True, 'precheck_reused': True, 'merge_reused': True, 'job_ids': expected_ids,
                    'counts': COUNTS, 'standard_receipt_sha256': sha(enc(standard)), 'result': result}
        create(prefix + 'receipt.json', evidence)
        create(aud + 'remote_jobs/bigquery/receipt.json', standard)
        print('BIGQUERY_RECUPERADO_Y_RECONCILIADO', json.dumps({'status': result['status'], 'counts': COUNTS}), flush=True)
    except Exception as exc:
        traceback.print_exc()
        try:
            create(prefix + 'error.json', {'error_type': type(exc).__name__, 'message': str(exc),
                                           'traceback': traceback.format_exc(), 'recovery_claim': recovery_claim, **ctx})
        except Exception:
            traceback.print_exc()
        raise


if __name__ == '__main__':
    principal()
