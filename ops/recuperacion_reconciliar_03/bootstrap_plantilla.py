"""Recuperacion 03 de la etapa Gold `reconciliar` (Fase 8, intento gold-t22-20261129T220000Z).

Se ejecuta como `python -c <este archivo>` en la imagen f74812e con sa-bvl-bigquery. Su SHA-256 debe
coincidir con `bootstrap_sha256` de la autorizacion de recuperacion firmada por Quality.

Causa del fallo (bvl-f8-002-reconciliar-2hgkw): la entrada firmada entrego la autorizacion operativa
BigQuery original (vencida 00:39:31Z); verificar_autorizacion() lanzo PermissionError, el script imprimio
el motivo en stdout y el bootstrap lo descarto.

Esta recuperacion:
- conserva el claim original remote_jobs/reconciliar/claim.json (ligado a la entrada original);
- usa la autorizacion operativa renovada (01:30-09:30), identica a la original salvo vigencia/id;
- ejecuta reconciliar() en el mismo proceso con el adapter v2 y el inventario real (como el job original);
- es de solo lectura sobre BigQuery (recupera los 5 jobs existentes, no presenta consultas ni cargas);
- escribe recoveries/01/{claim,receipt,error}.json y el recibo estandar remote_jobs/reconciliar/receipt.json
  con el mismo formato que el bootstrap de etapas, ligado al input_sha256 del claim original.
"""
import copy
import hashlib
import json
import os
import sys
import traceback
from datetime import datetime, timezone
from pathlib import Path

P = 'bvl-analytics-2026'
R = 'southamerica-west1'
SA = 'sa-bvl-bigquery@' + P + '.iam.gserviceaccount.com'
GOLD = 'f74812e2f5ec626e6ada90990094d02645b7013a'
PEM_SHA = 'b19da9a7bc0c801463003ad009223e5f5421204d5f83396f998d1fc89505439f'
ADAPTER_V2_SHA = '6651769ade73a3c4c9aefd23dcc0ceddc96f90a299da52d6158b307e6e4d3f7a'
RENOVABLES = {'not_before_utc', 'expires_at_utc', 'authorization_id'}
TOTAL = 110255
ADAPTER = None  # lo reemplaza generar_bootstrap.py por el codigo exacto del adapter v2


def need(ok, msg):
    if not ok:
        raise RuntimeError(msg)


def sha(b):
    return hashlib.sha256(b).hexdigest()


def enc(x):
    return (json.dumps(x, sort_keys=True, indent=2, ensure_ascii=False) + '\n').encode()


def date(x):
    return datetime.fromisoformat(x.replace('Z', '+00:00'))


def window(d):
    need(date(d['not_before_utc']) <= datetime.now(timezone.utc) < date(d['expires_at_utc']),
         'Autorizacion vencida o no vigente')


def verificar_renovacion(original, renovada):
    need(set(original) == set(renovada), 'Renovacion con campos distintos')
    distintos = {k for k in original if original[k] != renovada[k]}
    need(distintos <= RENOVABLES, 'Renovacion altera campos vinculados: ' + ','.join(sorted(distintos - RENOVABLES)))
    need(renovada['authorization_id'] != original['authorization_id'], 'Renovacion sin identificador nuevo')


def claim_estandar(stage, input_sha256, ctx):
    """Mismo contenido que escribe el bootstrap de etapas (claim.json)."""
    return {'stage': stage, 'input_sha256': input_sha256, 'executor_commit': GOLD, **ctx}


def recibo_estandar(stage, input_sha256, resultado):
    """Mismos bytes que escribe el bootstrap de etapas (receipt.json)."""
    return json.dumps({'stage': stage, 'input_sha256': input_sha256, 'result': resultado,
                       'quality_review_required': True}, sort_keys=True).encode()


def principal():
    from google.cloud import storage
    from autorizacion_bigquery_t21 import validar_firma
    import ejecutor_bigquery_operativo_t22 as operativo

    operativo.verificar_identidad()
    need(operativo.commit_actual() == GOLD, 'Release de contenedor distinto')
    gcs = storage.Client(project=P)

    def blob(u):
        need(u.startswith('gs://bvl26-control-7f3a9c/'), 'Bucket incompatible')
        return gcs.bucket('bvl26-control-7f3a9c').blob(u[len('gs://bvl26-control-7f3a9c/'):])

    def read(ref):
        b = blob(ref['uri'])
        b.reload(retry=None, timeout=60)
        need(int(b.generation) == int(ref['generation']), 'Generacion actual distinta: ' + ref['uri'])
        raw = b.download_as_bytes(if_generation_match=int(ref['generation']), retry=None, timeout=60)
        need(sha(raw) == ref['sha256'] and len(raw) == ref['size_bytes'], 'Referencia distinta: ' + ref['uri'])
        return raw

    def read_contenido(ref):
        need(set(ref) <= {'uri', 'sha256', 'size_bytes'}, 'Referencia por contenido invalida')
        b = blob(ref['uri'])
        b.reload(retry=None, timeout=60)
        raw = b.download_as_bytes(if_generation_match=int(b.generation), retry=None, timeout=60)
        if 'sha256' in ref:
            need(sha(raw) == ref['sha256'] and len(raw) == ref['size_bytes'], 'Contenido distinto: ' + ref['uri'])
        return raw

    def create_raw(u, raw):
        b = blob(u)
        b.upload_from_string(raw, content_type='application/json', if_generation_match=0, retry=None, timeout=60)
        b.reload(retry=None, timeout=60)
        ref = {'uri': u, 'generation': str(int(b.generation)), 'sha256': sha(raw), 'size_bytes': len(raw)}
        need(read(ref) == raw, 'Escritura no verificada')
        return ref

    # 1. Autorizacion de recuperacion firmada por Quality.
    pem = read(json.loads(os.environ['BVL_PEM_REF']))
    need(sha(pem) == PEM_SHA, 'Clave Quality distinta')
    rr = json.loads(os.environ['BVL_RECOVERY_REF'])
    doc = validar_firma(read(rr), read(json.loads(os.environ['BVL_RECOVERY_SIG_REF'])), pem)
    window(doc)
    need(doc['schema_version'] == 'BVL-F8-GOLD-STAGE-RECOVERY-v1' and doc['stage'] == 'reconciliar'
         and doc['recovery_sequence'] == '03' and doc['recovery_authorized'] is True
         and doc['repeat_previous_stages_allowed'] is False and doc['claim_delete_allowed'] is False
         and doc['automatic_retries'] == 0 and doc['bigquery_writes_allowed'] is False,
         'Ratificacion de recuperacion incompatible')
    need(doc['project'] == P and doc['region'] == R and doc['service_account'] == SA and doc['executor_commit'] == GOLD,
         'Identidad de recuperacion distinta')
    need(doc['bootstrap_sha256'] == sha(sys.orig_argv[sys.orig_argv.index('-c') + 1].encode()), 'Bootstrap no firmado')
    need(sha(ADAPTER.encode()) == ADAPTER_V2_SHA == doc['adapter_source_sha256'], 'Adapter no autorizado')
    for name, h in doc['source_hashes'].items():
        path = Path('/app') / name
        need(path.is_file() and sha(path.read_bytes()) == h, 'Fuente de release distinta: ' + name)
    ctx = {k: doc[k] for k in ('run_id', 'attempt_id', 'batch_id')}

    # 2. Entrada original de reconciliar y su claim (evidencia; no se reutiliza su autorizacion vencida).
    entrada_raw = read(doc['original_input'])
    entrada = validar_firma(entrada_raw, read(doc['original_input_signature']), pem)
    need(entrada['schema_version'] == 'BVL-T22-JOB-INPUT-v1' and entrada['stage'] == 'reconciliar'
         and entrada['service_account'] == SA and entrada['executor_commit'] == GOLD
         and entrada['stage_authorized'] is True and all(entrada[k] == v for k, v in ctx.items()),
         'Entrada original incompatible')
    need(set(entrada['files']) == {'datos', 'autorizacion', 'firma', 'registro'}, 'Archivos originales distintos')
    need(entrada['adapter_source_sha256'] == ADAPTER_V2_SHA, 'Entrada original con otro adapter')
    input_sha = sha(entrada_raw)
    aud = f"gs://bvl26-control-7f3a9c/audit/gold/run_id={ctx['run_id']}/attempt_id={ctx['attempt_id']}/remote_jobs/reconciliar/"
    need(doc['original_claim']['uri'] == aud + 'claim.json', 'Claim fuera de alcance')
    need(json.loads(read(doc['original_claim'])) == claim_estandar('reconciliar', input_sha, ctx), 'Claim original distinto')
    need(not blob(aud + 'receipt.json').exists(retry=None), 'Reconciliar ya tiene recibo')
    prefix = aud + 'recoveries/01/'
    need(not blob(prefix + 'claim.json').exists(retry=None), 'Recuperacion ya iniciada')

    # 3. Etapas previas acreditadas (solo lectura).
    for etapa, estado in (('transferir', 'PHYSICAL_PUBLICATION_CANDIDATE'), ('registro', 'REGISTRY_CAS_VERIFIED'),
                          ('etiquetas', 'BIGQUERY_LABELS_VERIFIED')):
        r = json.loads(read(doc['previous_receipts'][etapa]))
        need(r['stage'] == etapa and r['result']['status'] == estado, 'Etapa previa no acreditada: ' + etapa)

    # 4. Autorizacion operativa renovada en lugar de la vencida.
    files = {k: read(v) for k, v in entrada['files'].items()}
    original = validar_firma(files['autorizacion'], files['firma'], pem)
    bqa_raw = read_contenido(doc['operational_authorization'])
    bqa_sig = read_contenido(doc['operational_authorization_signature'])
    verificar_renovacion(original, validar_firma(bqa_raw, bqa_sig, pem))
    window(validar_firma(bqa_raw, bqa_sig, pem))
    datos = json.loads(files['datos'])
    registro = json.loads(files['registro'])
    need(registro == doc['registry_reference'], 'Registro distinto del autorizado')

    window(doc)
    recovery_claim = create_raw(prefix + 'claim.json', enc({
        'stage': 'reconciliar', 'recovery_sequence': '03', 'recovery_input': rr, 'original_claim': doc['original_claim'],
        'original_input_sha256': input_sha, 'failed_execution': doc['failed_execution'],
        'operational_authorization': doc['operational_authorization'], 'executor_commit': GOLD, **ctx}))
    try:
        # Mismo entorno que el job original: adapter v2 e inventario real antes de importar el reconciliador.
        adapter = {'__name__': 'adapter_f8_v2'}
        exec(compile(ADAPTER, 'adapter_f8_v2', 'exec'), adapter)
        adapter['instalar']()
        adapter['aplicar_inventario'](int(entrada['inventory_bytes']), entrada['source_hashes'])
        import reconciliador_final_operativo_t22 as reconciliador
        resultado = reconciliador.reconciliar(datos, bqa_raw, bqa_sig, pem, registro)
        need(resultado.get('status') == 'FINAL_READONLY_REVIEW_READY' and resultado.get('total_rows') == TOTAL,
             'Reconciliacion incompleta: ' + json.dumps(resultado, default=str)[:2000])
        detalle = create_raw(prefix + 'receipt.json', enc({
            'schema_version': 'BVL-F8-GOLD-STAGE-RECOVERY-RECEIPT-v1', 'stage': 'reconciliar', **ctx,
            'recovery_input': rr, 'recovery_claim': recovery_claim, 'original_claim': doc['original_claim'],
            'original_input_sha256': input_sha, 'operational_authorization': doc['operational_authorization'],
            'result': resultado}))
        estandar = create_raw(aud + 'receipt.json', recibo_estandar('reconciliar', input_sha, resultado))
        print('RECONCILIAR_RECUPERADO', json.dumps({'status': resultado['status'], 'total_rows': resultado['total_rows'],
                                                    'detalle': detalle, 'estandar': estandar}), flush=True)
    except BaseException as exc:
        traceback.print_exc()
        try:
            create_raw(prefix + 'error.json', enc({'error_type': type(exc).__name__, 'message': str(exc),
                                                   'traceback': traceback.format_exc(), 'recovery_claim': recovery_claim, **ctx}))
        except Exception:
            traceback.print_exc()
        raise


if __name__ == '__main__':
    principal()
