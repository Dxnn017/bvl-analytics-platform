"""Continuidad exclusiva de STAGING del intento 5546L. FINAL y liberacion bloqueados."""
import argparse
import json
import subprocess
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path

import politica_operativa_quality as quality
from ratificacion_quality_externa import construir_solicitud, commit_limpio
from verificar_firma_quality import verificar_firma_ecdsa
from control_ejecucion_historica import (PROJECT, REGION, ACCOUNT, PRODUCTS, digest,
    expected_scope, validate_authorization, require, utc, unique, canonical)
from sesion_cloud_historica import (SesionHistorica, GCSHistoricoReal, BATCH,
    cargar_materializacion, escribir_exclusivo, sha)
from identidad_operativa import validar_identidad_fuente, validar_alcance, SCOPES, TOKEN_LIFETIME
from orquestador_historico_local import preparar_contexto, cargar_contratos_exactos, planificar_staging
from cargas_historicas_rest import recuperar_carga, verificar_conteo, verificar_identidad_config

ORIGINAL = 'b4d7af8a484f67a8d15fc5e0a2fa4baff84977fe'
RUN = 'hist_5546_20261129T045253Z'
ATTEMPT = 'attempt_5546_20261129T045253Z'
SAB = 'actividad_sab_diaria'
SAB_JOB = 'bvl_hist_e2cc2663fecaed2617948602b6bef229c331c44398a5710c8bb0f22ce6ffc04f'
LOCK_GENERATION = '1795928778892506'
LOCK_SHA = '92611f65d019f6cff8cb77cb6313afaee757ece6361f96c0b6f3becb0f733438'
INVENTORY_SHA = '0ca9c0814b8afe6dec369cddd4c711f72b654e999e4afcd99099c0d08d8169d7'
SCOPE_SHA = '874006788e7131d8f27a752a84148d03177e843c5c817a69ba94c46c1d873f43'
RECOVERY_END = utc('2026-11-29T07:55:59Z')
SCHEMA = 'BVL-BQ-STAGING-CONTINUITY-5548-v2'
PREVIOUS = '7124f7f688629577504b0c9b75e13f68dccdf2bd'
EXPECTED = {
    'politica_candidata.json': 'dde449cdcfea380ceae20a222afc2f66c11cacbc733428d450256604d61cff73',
    'ratificacion_quality_candidata.json': '65bddf6f7dc542145ea372996424b31c9015d4be35c7675fc37cae32f5625e84',
    'autorizacion_staging_candidata.json': 'd9347cd2a91a62d9e3bf993c6ca03d26462bf91deeeef74f4eee04f9ee62a8d9',
}
DOC_NAMES = tuple(EXPECTED) + tuple(n.replace('.json', '.sig') for n in EXPECTED) + ('quality_public_kms.pem',)
JOURNAL_NAMES = ('reserva.json', 'intencion_reserva.json', 'transferencia_completa.json',
                 SAB_JOB + '.intent.json', 'diagnostico_sab_api.json') + tuple(
    f'{prefijo}_{i}.json' for i in range(9) for prefijo in ('intencion_transferencia', 'transferencia'))


def leer(raw):
    return json.loads(raw, object_pairs_hook=unique)


def bytes_archivo(path):
    require(path.is_file() and not path.is_symlink(), f'Archivo incompatible: {path.name}')
    return path.read_bytes()


def fecha(now):
    return now.isoformat(timespec='seconds').replace('+00:00', 'Z')


def original(repo, raiz, q):
    """Verifica las firmas historicas sin extender su vigencia operativa."""
    raw = {n: bytes_archivo(q / n) for n in DOC_NAMES}
    for n, h in EXPECTED.items():
        require(sha(raw[n]) == h, f'Original sustituido: {n}')
    key = raw['quality_public_kms.pem']
    require(sha(key) == quality.QUALITY_KEY_SHA256_ACREDITADO, 'Clave Quality incompatible')
    for n in EXPECTED:
        verificar_firma_ecdsa(raw[n], raw[n.replace('.json', '.sig')], key)
    p = leer(raw['politica_candidata.json'])
    r = leer(raw['ratificacion_quality_candidata.json'])
    a = leer(raw['autorizacion_staging_candidata.json'])
    require(r == construir_solicitud(ORIGINAL, raw['politica_candidata.json'],
                                     r['not_before_utc'], r['expires_at_utc']), 'Ratificacion original incompatible')
    inicio = max(utc(d['not_before_utc']) for d in (p, r, a))
    fin = min(utc(d['expires_at_utc']) for d in (p, r, a))
    require(inicio < fin and inicio <= datetime.now(timezone.utc), 'Vigencia historica incompatible')
    require(utc(p['expires_at_utc']) <= utc(r['expires_at_utc']), 'Politica excede ratificacion')
    evidencia = quality._validar(raw['politica_candidata.json'], raw['politica_candidata.sig'], key,
        huella_confiable=sha(key), commit=ORIGINAL, now=inicio)
    raiz, snapshot, propuestos = cargar_materializacion(raiz)
    scope = expected_scope(snapshot, ORIGINAL, BATCH, RUN, ATTEMPT)
    require(digest(scope) == SCOPE_SHA, 'Scope original incompatible')
    validar_alcance(snapshot, scope, ORIGINAL, BATCH, RUN, ATTEMPT)
    contexto = preparar_contexto(snapshot, ORIGINAL, BATCH, RUN, ATTEMPT,
        raw['autorizacion_staging_candidata.json'], raw['autorizacion_staging_candidata.sig'],
        key, sha(key), inicio)
    require(all(scope.get(k) == v for k, v in evidencia['scope'].items() if k in scope),
            'Politica original incompatible')
    contratos = cargar_contratos_exactos(repo)
    return raw, raiz, snapshot, propuestos, contexto, contratos, evidencia


def alcance(repo, raiz, q, anterior=False, *, commit_historico=None):
    require(commit_historico is None or (not anterior and commit_historico == 'a4d1c476ade2a7b5327c2703e74aab4a0804b4b3'), 'Commit historico no admitido')
    commit = PREVIOUS if anterior else (commit_historico or commit_limpio(repo))
    parents = subprocess.check_output(['git', 'rev-list', '--parents', '-n', '1', commit], cwd=repo, text=True).split()
    require(parents == [commit, ORIGINAL if anterior else PREVIOUS], 'Cadena de commits incompatible')
    raw, raiz, snapshot, propuestos, contexto, contratos, politica = original(repo, raiz, q)
    journal = raiz / ('operacion_' + ATTEMPT)
    docs = {n: bytes_archivo(journal / n) for n in JOURNAL_NAMES}
    reserva = leer(docs['reserva.json'])
    t = leer(docs['transferencia_completa.json'])
    require(reserva == {'generation': LOCK_GENERATION, 'sha256': LOCK_SHA,
                        'size_bytes': 252, 'uri': 'gs://bvl26-control-7f3a9c/locks/bigquery/gold_analytics.lock'}, 'Reserva incompatible')
    require(t['lock'] == reserva and t['scope_sha256'] == SCOPE_SHA and
            t['inventory_sha256'] == INVENTORY_SHA == digest(sorted(t['inventory'], key=lambda r: r['uri'])), 'Inventario incompatible')
    require(leer(docs['intencion_reserva.json']) == {'scope': contexto['scope'], 'scope_sha256': SCOPE_SHA}, 'Intencion reserva incompatible')
    require(len(t['inventory']) == 9 and len({x['uri'] for x in t['inventory']}) == 9, 'Inventario incompleto')
    require({x['uri']:(x['sha256'],x['size_bytes']) for x in t['inventory']} ==
            {x['uri']:(x['sha256'],x['size_bytes']) for x in propuestos}, 'Inventario distinto de transferencia propuesta')
    for i, ref in enumerate(t['inventory']):
        require(leer(docs[f'transferencia_{i}.json']) == ref and
            leer(docs[f'intencion_transferencia_{i}.json']) == {k:ref[k] for k in ('uri','sha256','size_bytes')}, 'Journal de transferencia incompatible')
    staging = planificar_staging(contexto, contratos, t['inventory'])
    ids = {p: staging['plans'][p]['load_job_id'] for p in PRODUCTS}
    require(ids[SAB] == SAB_JOB and len(set(ids.values())) == 3, 'Identificadores incompatibles')
    cfg = staging['load_configs'][SAB]
    require(leer(docs[SAB_JOB+'.intent.json']) == {'job_id': SAB_JOB, 'scope_sha256': SCOPE_SHA,
        'inventory_sha256': INVENTORY_SHA, 'configuration': cfg}, 'Intencion SAB incompatible')
    sab = leer(docs['diagnostico_sab_api.json'])
    verificar_identidad_config(sab, SAB_JOB, cfg)
    verificar_conteo(sab, 21911, cfg, t['inventory'])
    scope = {
        'original_executor_commit': ORIGINAL, 'continuation_executor_commit': commit,
        'original_scope': contexto['scope'], 'original_scope_sha256': SCOPE_SHA,
        'original_documents_sha256': {n:sha(b) for n,b in raw.items()},
        'original_journal_sha256': {n:sha(b) for n,b in docs.items()},
        'lock': reserva, 'transfer_inventory_sha256': INVENTORY_SHA,
        'completed_sab_job': {'id': SAB_JOB, 'rows': 21911, 'bad_records': 0,
                               'metadata_sha256': sha(docs['diagnostico_sab_api.json'])},
        'load_job_ids': ids, 'allowed_new_load_products': ['empresa_trimestre','mercado_valor_diario'],
        'max_load_jobs': 3, 'remaining_new_loads': 2, 'automatic_retries': 0,
        'allow_reconciliation': True, 'allow_transfer': False, 'allow_reserve': False,
        'allow_final': False, 'allow_release': False,
        'recovery_not_after_utc': fecha(RECOVERY_END),
    }
    if not anterior:
        prevraw = bytes_archivo(journal/'continuidad_5548.json')
        prevsig = bytes_archivo(journal/'continuidad_5548.sig')
        require(sha(prevraw) == '0a9fdc6827f8e458911d4fa8de11642e40f32923c765d94d1e48f8330be01586', 'Continuidad previa sustituida')
        prev = leer(prevraw)
        esperado = {'schema_version':'BVL-BQ-STAGING-CONTINUITY-5548-v1',
            'purpose':'CONTINUE_EXISTING_STAGING_ONLY','scope':alcance(repo,raiz,q,anterior=True),
            'not_before_utc':prev['not_before_utc'],'expires_at_utc':prev['expires_at_utc']}
        validar_documento(prevraw, prevsig, raw['quality_public_kms.pem'], esperado, utc(prev['not_before_utc']))
        require(utc(prev['not_before_utc']) <= datetime.now(timezone.utc), 'Continuidad previa futura')
        scope['previous_continuity_commit'] = PREVIOUS
        scope['original_journal_sha256'].update({'continuidad_5548.json':sha(prevraw),'continuidad_5548.sig':sha(prevsig)})
    return scope



def documento(repo, raiz, q, inicio, fin):
    return {'schema_version': SCHEMA, 'purpose': 'CONTINUE_EXISTING_STAGING_ONLY',
            'scope': alcance(repo, raiz, q), 'not_before_utc': inicio, 'expires_at_utc': fin}


def validar_documento(raw, firma, key, esperado, now):
    require(sha(key) == quality.QUALITY_KEY_SHA256_ACREDITADO, 'Clave Quality incompatible')
    verificar_firma_ecdsa(raw, firma, key)
    doc = leer(raw)
    require(canonical(doc) == canonical(esperado), 'Continuidad distinta del alcance exacto')
    inicio, fin = utc(doc['not_before_utc']), utc(doc['expires_at_utc'])
    require(inicio <= now < fin <= RECOVERY_END and fin-inicio <= timedelta(minutes=60), 'Continuidad fuera de vigencia')
    return doc


class SesionContinuidad(SesionHistorica):
    def __init__(self, repo, raiz, q, candidato, firma, source_credentials):
        self.repo = Path(repo).resolve(strict=True)
        self.q = Path(q).resolve(strict=True)
        self.candidato = Path(candidato).resolve(strict=True)
        self.firma_continuidad = Path(firma).resolve(strict=True)
        raw, self.raiz, self.snapshot, self.propuestos, self.contexto, self.contratos, self.politica = original(self.repo, raiz, self.q)
        self.scope = self.contexto['scope']
        self.commit = commit_limpio(self.repo)
        self.authorization = raw['autorizacion_staging_candidata.json']
        self.signature = raw['autorizacion_staging_candidata.sig']
        self.quality_key = raw['quality_public_kms.pem']
        self.policy_sha256 = sha(raw['politica_candidata.json'])
        self.trusted_quality_sha256 = sha(self.quality_key)
        self.ratification_sha256 = sha(raw['ratificacion_quality_candidata.json'])
        self.ratification_signature_sha256 = sha(raw['ratificacion_quality_candidata.sig'])
        self.policy_signature_sha256 = sha(raw['politica_candidata.sig'])
        self.journal = self.raiz / ('operacion_' + ATTEMPT)
        self._raw_cont = bytes_archivo(self.candidato)
        self._sig_cont = bytes_archivo(self.firma_continuidad)
        c = leer(self._raw_cont)
        self._expected = self.documento_esperado(c)
        self.revalidar()
        validar_identidad_fuente(source_credentials)
        from google.auth import impersonated_credentials
        from google.cloud import storage, bigquery
        self._credenciales = impersonated_credentials.Credentials(source_credentials=source_credentials,
            target_principal=ACCOUNT, target_scopes=list(SCOPES), lifetime=TOKEN_LIFETIME)
        require(self._credenciales.service_account_email == ACCOUNT, 'Cuenta impersonada incompatible')
        self.storage = storage.Client(project=PROJECT, credentials=self._credenciales)
        self.bq = bigquery.Client(project=PROJECT, location=REGION, credentials=self._credenciales)
        self.gcs = GCSHistoricoReal(self.storage, self)
        self.verificar_transferencia(leer(bytes_archivo(self.journal/'transferencia_completa.json')))

    def documento_esperado(self, c):
        return documento(self.repo, self.raiz, self.q, c['not_before_utc'], c['expires_at_utc'])

    def revalidar(self):
        require(commit_limpio(self.repo) == self.commit, 'Commit correctivo modificado')
        require(bytes_archivo(self.candidato) == self._raw_cont and bytes_archivo(self.firma_continuidad) == self._sig_cont,
                'Autorizacion continuidad sustituida')
        validar_documento(self._raw_cont, self._sig_cont, self.quality_key, self._expected, datetime.now(timezone.utc))
        scope = self._expected['scope']
        require(self.commit == scope['continuation_executor_commit'] and self.scope == scope['original_scope'] and
                digest(self.scope) == self.contexto['scope_sha256'] == SCOPE_SHA, 'Scope de continuidad alterado')
        require(sha(self.authorization) == self.contexto['staging_authorization_sha256'] == scope['original_documents_sha256']['autorizacion_staging_candidata.json'], 'Autorizacion original sustituida')
        require(sha(self.signature) == scope['original_documents_sha256']['autorizacion_staging_candidata.sig'], 'Firma original sustituida')
        require(self.policy_sha256 == scope['original_documents_sha256']['politica_candidata.json'], 'Politica sustituida')
        for nombre, esperado in scope['original_documents_sha256'].items():
            require(sha(bytes_archivo(self.q/nombre)) == esperado, 'Documento original alterado: '+nombre)
        for nombre, esperado in scope['original_journal_sha256'].items():
            require(sha(bytes_archivo(self.journal/nombre)) == esperado, 'Journal original alterado: '+nombre)

    def transferir_nuevo_intento(self):
        raise PermissionError('Continuidad no autoriza nueva reserva ni transferencia')

    def cargar_producto(self, producto):
        self.revalidar()
        require(producto in PRODUCTS, 'Producto incompatible')
        if producto != SAB:
            require(producto in self._expected['scope']['allowed_new_load_products'], 'Carga no autorizada')
            return super().cargar_producto(producto)
        t = leer(bytes_archivo(self.journal/'transferencia_completa.json'))
        inv = self.verificar_transferencia(t)
        staging = planificar_staging(self.contexto, self.contratos, inv)
        jid = staging['plans'][SAB]['load_job_id']
        require(jid == SAB_JOB and (self.journal/(jid+'.intent.json')).is_file(), 'Job SAB no vinculado')
        # Ausencia/404 es error, jamas presentacion de una nueva carga.
        job = self.bq.get_job(jid, project=PROJECT, location=REGION, retry=None, timeout=60)
        raw = recuperar_carga(self, job, jid, staging['load_configs'][SAB])
        verificar_conteo(raw, 21911, staging['load_configs'][SAB], inv)
        self.verificar_transferencia(t)
        return {'action':'RECOVERED','product':SAB,'job_id':jid,'status':'DONE','confirmed':True,
                'job':raw,'final_publication_authorized':False}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--modo', choices=('candidato','ejecutar'), required=True)
    for k in ('directorio','originales','continuidad'):
        p.add_argument('--'+k, type=Path, required=True)
    p.add_argument('--firma', type=Path)
    args = p.parse_args()
    repo = Path.cwd()
    if args.modo == 'candidato':
        now = datetime.now(timezone.utc).replace(microsecond=0)
        fin = min(now+timedelta(minutes=60), RECOVERY_END)
        require(fin > now+timedelta(minutes=5), 'Recovery sin ventana suficiente')
        doc = documento(repo, args.directorio, args.originales, fecha(now), fecha(fin))
        journal = args.directorio/('operacion_'+ATTEMPT)
        require({x.name for x in journal.glob('*.intent.json')} == {SAB_JOB+'.intent.json'}, 'Existen otras intenciones: revisar antes de firmar')
        escribir_exclusivo(args.continuidad, doc)
        print(json.dumps({'status':'UNSIGNED_CONTINUITY_CANDIDATE','commit':doc['scope']['continuation_executor_commit'],
            'sha256':sha(args.continuidad.read_bytes()),'not_before_utc':doc['not_before_utc'],
            'expires_at_utc':doc['expires_at_utc'],'execution_authorized':False},indent=2))
        return
    require(args.firma is not None, 'Firma Quality de continuidad requerida')
    import google.auth
    from google.auth import impersonated_credentials
    from google.auth.transport.requests import Request
    from conciliacion_cloud_integral import ConciliacionCloudIntegral
    creds, _ = google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platform','openid','https://www.googleapis.com/auth/userinfo.email'])
    sesion = SesionContinuidad(repo, args.directorio, args.originales, args.continuidad, args.firma, creds)
    recovery = impersonated_credentials.Credentials(source_credentials=creds,
        target_principal='sa-bvl-recovery@bvl-analytics-2026.iam.gserviceaccount.com',
        target_scopes=['https://www.googleapis.com/auth/cloud-platform'], lifetime=900)
    recovery.refresh(Request())
    require(recovery.valid, 'Recovery no disponible')
    # Conservar la firma nueva como evidencia separada, sin reemplazar las originales.
    for nombre, raw in [('continuidad_5548E.json', sesion._raw_cont), ('continuidad_5548E.sig',sesion._sig_cont)]:
        dest = sesion.journal/nombre
        if dest.exists():
            require(bytes_archivo(dest)==raw, 'Continuidad persistente incompatible')
        else:
            with dest.open('xb') as f:
                import os
                f.write(raw); f.flush(); os.fsync(f.fileno())
    while True:
        sesion.renovar_credenciales()
        cargas = sesion.cargar_productos()
        print(json.dumps({'status':'LOAD_PROGRESS','jobs':{k:{a:v[a] for a in ('action','job_id','status','confirmed')} for k,v in cargas.items()}},ensure_ascii=False),flush=True)
        if len(cargas)==3 and all(v['confirmed'] is True for v in cargas.values()):
            break
        time.sleep(5)  # Solo polling de jobs deterministas; nunca reenvio automatico.
    while True:
        sesion.renovar_credenciales()
        resultado = ConciliacionCloudIntegral(sesion).ejecutar()
        if resultado['status'] != 'WAITING_QUERY':
            break
        print(json.dumps(resultado,default=str),flush=True)
        time.sleep(5)
    require(resultado['status']=='STAGING_RECONCILIATION_PENDING_QUALITY' and resultado['final_authorized'] is False, 'Conciliacion no disponible')
    require(set(resultado['cargas'])==set(PRODUCTS), 'Cargas incompletas')
    conteos = {p:int(resultado['cargas'][p]['statistics']['load']['outputRows']) for p in PRODUCTS}
    require(conteos=={'actividad_sab_diaria':21911,'empresa_trimestre':5158,'mercado_valor_diario':83130},'Conteo final incompatible')
    sesion.verificar_reserva(resultado['transferencia']['lock'])
    from final_bloqueado_5548 import preparar_final_bloqueado
    preparar_final_bloqueado(sesion, resultado)
    print(json.dumps({'status':resultado['status'],'counts':conteos,'total':sum(conteos.values()),
        'lock_generation':LOCK_GENERATION,'lock_retained':True,'bytes_billed':resultado['bytes_billed'],
        'independent_job_inventory_verified':resultado['independent_job_inventory_verified'],
        'final_authorized':False},indent=2),flush=True)


if __name__ == '__main__':
    main()
