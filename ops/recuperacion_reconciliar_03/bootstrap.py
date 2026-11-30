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
ADAPTER = '"""Suplemento de transporte F8 v2. No presenta otros jobs ni cambia SQL firmado.\n\nCambios frente a cierre_productivo_002/adapter.py (solo transporte):\n- get_job ya no espera: evita el ciclo get_job -> esperar -> result -> reload -> get_job (RecursionError).\n- La espera es un sondeo con reload() y plazo; reload() pasa por get_job, que ya no espera.\n- Los Jobs devueltos exponen la vista remota completa (status, statistics): corrige KeyError \'status\'.\nnormalizar() y aplicar_inventario() quedan identicos.\n"""\nimport copy, hashlib, inspect, json, re, runpy, sys, time, types\nfrom pathlib import Path\n\nESPERA_MAX_S = 900\nSONDEO_S = 3\n\n\ndef normalizar(raw, esperado, proyecto):\n    c=copy.deepcopy(raw)\n    tipo=\'query\' if \'query\' in esperado else \'load\'\n    if \'jobType\' in c and \'jobType\' not in esperado:\n        if c.pop(\'jobType\')!=tipo.upper(): raise ValueError(\'Tipo remoto diferente\')\n    if \'dryRun\' in c and \'dryRun\' not in esperado:\n        if c.pop(\'dryRun\') is not False: raise ValueError(\'dryRun incompatible\')\n    sec=c[tipo]; exp=esperado[tipo]\n    defaults=({\'priority\':\'INTERACTIVE\',\'createDisposition\':\'CREATE_IF_NEEDED\'} if tipo==\'query\' else\n              {\'sourceUris\':[], \'allowJaggedRows\':False,\'allowQuotedNewlines\':False,\'skipLeadingRows\':0})\n    for k,v in defaults.items():\n        if k in sec and k not in exp and sec[k]==v: sec.pop(k)\n    if tipo==\'query\' and \'destinationTable\' not in exp and \'destinationTable\' in sec:\n        d=sec[\'destinationTable\']\n        if d.get(\'projectId\')==proyecto and re.fullmatch(r\'_[A-Za-z0-9_]+\',d.get(\'datasetId\',\'\')) and re.fullmatch(r\'anon[A-Za-z0-9_]+\',d.get(\'tableId\',\'\')):\n            sec.pop(\'destinationTable\')\n            if \'writeDisposition\' not in exp and sec.get(\'writeDisposition\') in (\'WRITE_TRUNCATE\',\'WRITE_EMPTY\'): sec.pop(\'writeDisposition\')\n    # No normalizar campos desconocidos ni diferencias de parámetros/configuración firmada.\n    return c\n\n\ndef exponer(job):\n    # to_api_repr() de la libreria solo prepara el envio (sin status/statistics). Vista remota viva, sin esperar.\n    job.to_api_repr=lambda j=job: copy.deepcopy(j._properties)\n    return job\n\n\ndef esperar(job, consulta, espera_max=ESPERA_MAX_S, sondeo=SONDEO_S, dormir=time.sleep):\n    limite=time.monotonic()+espera_max\n    while getattr(job,\'state\',None)!=\'DONE\':\n        if time.monotonic()>=limite: raise RuntimeError(\'Job sin terminar dentro del plazo; conservar intencion\')\n        dormir(sondeo)\n        job.reload(retry=None,timeout=60)\n    if getattr(job,\'error_result\',None):\n        raise RuntimeError(\'Job no terminal o fallido; conservar intencion\')\n    return exponer(job)\n\n\ndef crear_cliente(base, espera=esperar):\n    class Cliente(base):\n        def query(self,*a,**kw):\n            if not kw.get(\'job_id\'): raise ValueError(\'Job sin identificador determinista\')\n            return espera(super().query(*a,**kw),True)\n        def load_table_from_file(self,*a,**kw):\n            if not kw.get(\'job_id\'): raise ValueError(\'Carga sin identificador determinista\')\n            return espera(super().load_table_from_file(*a,**kw),False)\n        def get_job(self,*a,**kw):\n            return exponer(super().get_job(*a,**kw))\n    return Cliente\n\n\ndef instalar():\n    from google.cloud import bigquery\n    import configuracion_job_t21 as cfg\n    original=cfg.verificar_job\n    class Proxy:\n        def __init__(self,raw): self.raw=raw\n        def to_api_repr(self): return self.raw\n    def verificar(job,intencion,configuracion):\n        props=getattr(job,\'_properties\',None)\n        raw=copy.deepcopy(props if isinstance(props,dict) else job.to_api_repr())\n        raw[\'configuration\']=normalizar(raw[\'configuration\'],configuracion,intencion[\'project\'])\n        return original(Proxy(raw),intencion,configuracion)\n    cfg.verificar_job=verificar\n    for mod in tuple(sys.modules.values()):\n        if mod is not None and vars(mod).get(\'verificar_job\') is original: mod.verificar_job=verificar\n    bigquery.Client=crear_cliente(bigquery.Client)\n\n\ndef aplicar_inventario(n, fuentes):\n    if type(n) is not int or n<=0: raise ValueError(\'Tamano no autorizado\')\n    base=Path(\'/app/src/gold/bigquery/incremental\')\n    modulos={}\n    for nombre,cantidad in [(\'publicacion_definitiva_t22\',2),(\'ejecutor_publicacion_operativo_t22\',1)]:\n        p=base/(nombre+\'.py\'); raw=p.read_bytes()\n        if hashlib.sha256(raw).hexdigest()!=fuentes[nombre+\'.py\']: raise ValueError(\'Fuente base distinta: \'+nombre)\n        src=raw.decode()\n        if src.count(\'7653088\')!=cantidad: raise ValueError(\'Constantes del release distintas\')\n        # Se conserva el chequeo exacto; se usa el tamaño del inventario real firmado por Quality.\n        mod=types.ModuleType(nombre); mod.__file__=str(p); sys.modules[nombre]=mod\n        exec(compile(src.replace(\'7653088\',str(n)),str(p),\'exec\'),mod.__dict__)\n        modulos[nombre]=mod\n    return modulos\n\n\ndef ejecutar():\n    # Este programa se invoca únicamente desde el bootstrap firmado por Quality.\n    n=int(sys.argv[1]); fuentes=json.loads(sys.argv[2]); ruta=sys.argv[3]; sys.argv=sys.argv[3:]\n    instalar()\n    modulos=aplicar_inventario(n,fuentes)\n    nombre=Path(ruta).stem\n    if nombre in modulos: modulos[nombre].main()\n    else: runpy.run_path(ruta,run_name=\'__main__\')\n\n\nif __name__==\'__main__\': ejecutar()\n'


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
