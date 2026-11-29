"""F8 Quality: verificación estricta offline y reserva GCS create-only.

El contrato recibido de Quality el 28/11/2026 es CANDIDATO_NO_RATIFICADO.
La función de producción NO permite ejecutar hasta que Quality distribuya una
referencia de confianza ratificada y firme el release. Sin rutas de bypass CLI.
"""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re

from cotizaciones_gcs_f8_io import read_pinned, strict_document, split_uri, CONTROL

SCHEMA = 'BVL-F8-QUALITY-AUTHORIZATION-v1'
KMS_PEM_SHA256 = 'b19da9a7bc0c801463003ad009223e5f5421204d5f83396f998d1fc89505439f'
KEY_VERSION = ('projects/bvl-analytics-2026/locations/southamerica-west1/'
               'keyRings/bvl-bronze-release-329c/cryptoKeys/quality-approved-signer/'
               'cryptoKeyVersions/1')
RUN_RE = re.compile(r'[A-Za-z0-9][A-Za-z0-9_-]{7,90}\Z')
SHA_RE = re.compile(r'[a-f0-9]{64}\Z')
UTC_RE = re.compile(r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z\Z')
TOP = {'schema_version','purpose','phase','authorization_id','not_before_utc','expires_at_utc','scope'}
SCOPE = {'project','region','dataset','service_account','event_id','run_id','attempt_id',
         'ingestion_date','release','bronze_manifest','silver_registry','silver_manifest',
         'silver_version','silver_version_uri','stage_uri','audit_prefix',
         'automatic_retries','publication_allowed','corrections_allowed','delete_allowed'}
REF = {'uri','generation','sha256'}
RELEASE = {'commit','manifest_uri','generation','sha256'}
AUTH_REF = {'uri','generation','sha256','signature_uri','signature_generation','signature_sha256'}
TRUST_FILENAME = 'f8_quality_trust_candidato.json'
ALLOWED_INPUT_DATASETS = frozenset(('smv/cotizaciones', 'bvl/cotizaciones'))


def load_quality_trust_pre_spark():
    """Lee el trust *antes* de crear SparkContext, sin APIs de archivos distribuidos de Spark.

    Con --files de Dataproc, el trust de Quality queda en el directorio de
    trabajo del driver. En pruebas locales también puede vivir junto al módulo.
    Rechaza rutas ausentes, enlaces simbólicos y dos copias distintas.
    La aprobación sigue siendo responsabilidad de Quality, no de esta función.
    """
    candidates = [Path.cwd() / TRUST_FILENAME, Path(__file__).resolve().with_name(TRUST_FILENAME)]
    paths = []
    for path in candidates:
        if path not in paths and (path.exists() or path.is_symlink()):
            need(not path.is_symlink() and path.is_file(), 'QUALITY_F8_TRUST_RUTA_NO_REGULAR')
            paths.append(path)
    need(bool(paths), 'QUALITY_F8_TRUST_NO_ACREDITADO')
    raw = paths[0].read_bytes()
    need(len(raw) <= 16 * 1024, 'QUALITY_F8_TRUST_EXCESIVO')
    for path in paths[1:]:
        need(path.read_bytes() == raw, 'QUALITY_F8_TRUST_COPIAS_DIVERGENTES')
    trust = strict_document(raw)
    need(type(trust) is dict, 'QUALITY_F8_TRUST_INVALIDO')
    need(trust.get('operationally_ratified') is True and
         trust.get('execution_authorized') is True,
         'QUALITY_F8_CONTRATO_CANDIDATO_NO_RATIFICADO')
    need(trust.get('public_key_pem_sha256') == KMS_PEM_SHA256 and
         trust.get('algorithm') == 'EC_SIGN_P256_SHA256' and
         trust.get('signature_encoding') == 'DER' and
         trust.get('signed_content') == 'EXACT_JSON_BYTES',
         'Quality trust distinto')
    need(trust.get('project') == 'bvl-analytics-2026' and
         trust.get('region') == 'southamerica-west1', 'Trust fuera de proyecto')
    return trust


def preflight_cloud_dependencies():
    """Comprueba dependencias al principio del driver; no instala nada ni hace IO GCP."""
    try:
        from google.cloud import kms, storage
        import cryptography
    except ImportError as exc:
        raise QualityF8Error('F8_DEPENDENCIA_CLOUD_AUSENTE: ' + str(exc)) from exc
    need(hasattr(kms, 'KeyManagementServiceClient') and
         hasattr(storage, 'Client') and hasattr(cryptography, '__version__'),
         'F8_DEPENDENCIA_CLOUD_INCOMPATIBLE')
    return True


class QualityF8Error(ValueError):
    pass


def need(ok, message):
    if not ok:
        raise QualityF8Error(message)


def obj(value, keys, label):
    need(type(value) is dict and set(value) == keys, f'{label}: campos desconocidos o ausentes')
    return value


def valid_hash(value):
    need(type(value) is str and SHA_RE.fullmatch(value) is not None, 'SHA no valido')
    return value


def valid_gen(value):
    need(type(value) in (str,int) and str(value).isascii() and str(value).isdecimal()
         and int(value) > 0, 'Generacion no valida')
    return str(value)


def pin_matches(want, actual, label):
    # En JSON los valores generation se pueden representar como int o string.
    obj(want, REF, label)
    obj(actual, REF, label + ' esperado')
    need(want['uri'] == actual['uri'] and valid_gen(want['generation']) == valid_gen(actual['generation'])
         and valid_hash(want['sha256']) == valid_hash(actual['sha256']), label + ': referencia distinta')


def time_utc(value):
    need(type(value) is str and UTC_RE.fullmatch(value) is not None, 'Timestamp UTC no canonico')
    try:
        return datetime.fromisoformat(value[:-1] + '+00:00')
    except ValueError as exc:
        raise QualityF8Error('Timestamp invalido') from exc


def verify_signed_claims(raw, signature, pem, context, *, trusted_pem_sha256=KMS_PEM_SHA256,
                         now=None):
    """Sin GCP ni efectos secundarios. En tests usa SHA PEM de clave efímera.

    Nunca se obtiene la clave pública de la autorización firmada por el solicitante.
    """
    from cryptography.hazmat.primitives import serialization, hashes
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.exceptions import InvalidSignature

    need(type(raw) is bytes and type(signature) is bytes and len(raw) <= 65536,
         'Autorizacion/firma ausente o excesiva')
    need(type(pem) is bytes and hashlib.sha256(pem).hexdigest() == trusted_pem_sha256,
         'Huella PEM no acreditada')
    public = serialization.load_pem_public_key(pem)
    need(isinstance(public, ec.EllipticCurvePublicKey) and
         isinstance(public.curve, ec.SECP256R1), 'No es clave P256')
    try:
        public.verify(signature, raw, ec.ECDSA(hashes.SHA256()))
    except InvalidSignature as exc:
        raise QualityF8Error('Firma ECDSA Quality invalida') from exc

    a = obj(strict_document(raw), TOP, 'autorizacion')
    need(a['schema_version'] == SCHEMA and a['purpose'] == 'RECURRENT_PROCESSING' and
         a['phase'] == 'SILVER_STAGING', 'Contrato o alcance Quality incorrecto')
    need(type(a['authorization_id']) is str and RUN_RE.fullmatch(a['authorization_id']) is not None,
         'authorization_id invalido')
    start, end = time_utc(a['not_before_utc']), time_utc(a['expires_at_utc'])
    moment = now if now is not None else datetime.now(timezone.utc)
    need(moment.tzinfo is not None and moment.utcoffset().total_seconds() == 0,
         'Tiempo de comprobacion no UTC')
    need(0 < (end-start).total_seconds() <= 1800 and start <= moment < end,
         'Autorizacion Quality fuera de vigencia')
    s = obj(a['scope'], SCOPE, 'scope')
    # El dataset del lote NUEVO debe aparecer en los bytes firmados; no es
    # la procedencia del Silver histórico (que sigue siendo SMV).
    input_dataset = context.get('dataset')
    need(type(input_dataset) is str and input_dataset in ALLOWED_INPUT_DATASETS,
         'Dataset recurrente fuera de alcance')
    for k, v in {
        'project':'bvl-analytics-2026','region':'southamerica-west1','dataset':input_dataset,
        'service_account':'sa-bvl-silver@bvl-analytics-2026.iam.gserviceaccount.com',
        'run_id':context.get('run_id'),'attempt_id':context.get('attempt_id'),
        'event_id':context.get('event_id'),'ingestion_date':context.get('ingestion_date'),
        'silver_version':context['silver']['version'],
        'silver_version_uri':context['silver']['version_uri'],
        'stage_uri':context['stage_uri'],'audit_prefix':context['audit_prefix'],
    }.items():
        need(type(s[k]) is str and type(v) is str and s[k] == v, 'Quality scope distinto: '+k)
    need(type(s['automatic_retries']) is int and s['automatic_retries'] == 0 and
         s['publication_allowed'] is False and s['corrections_allowed'] is False and
         s['delete_allowed'] is False, 'Prohibiciones Quality alteradas')
    release = obj(s['release'], RELEASE, 'release')
    expected_release = obj(context.get('release'), RELEASE, 'release contexto')
    need(type(release['commit']) is str and re.fullmatch('[0-9a-f]{40}',release['commit']) is not None
         and release['commit'] == expected_release['commit'], 'Commit release diferente')
    need(release['manifest_uri'] == expected_release['manifest_uri'] and
         valid_gen(release['generation']) == valid_gen(expected_release['generation']) and
         valid_hash(release['sha256']) == valid_hash(expected_release['sha256']),
         'Release no acreditado por referencias')
    for label, auth_key, ctx_key in [('Bronze','bronze_manifest','bronze'),
                                    ('Silver registry','silver_registry','silver'),
                                    ('Silver manifest','silver_manifest','silver')]:
        ref = (context[ctx_key] if ctx_key == 'silver' else context['bronze'])
        prefix = 'manifest_' if ctx_key == 'bronze' else ('registry_' if auth_key=='silver_registry' else 'manifest_')
        expected = {'uri':ref[prefix+'uri'],
                    'generation':ref[prefix+'generation'], 'sha256':ref[prefix+'sha256']}
        pin_matches(s[auth_key], expected, label)
    return a


def authorize_and_reserve(client, context, *, signed_raw, signature, pem, trusted_sha=KMS_PEM_SHA256,
                          now=None):
    """Valida autorización y crea lock por lote y claim por intento (V3).

    Pruebas locales usan cliente GCS simulado y PEM temporal; producción debe usar
    `verify_f8_recurrent_authorization`, que exige trust ratificado.
    """
    claims = verify_signed_claims(signed_raw, signature, pem, context,
                                   trusted_pem_sha256=trusted_sha, now=now)
    # V3: exclusión persistente por run_id ANTES de registrar el intento.
    # La adquisición no tiene retry ni compensación automática; cualquier fallo
    # intermedio deja el lote bloqueado para recuperación independiente Quality.
    auth_id = claims['authorization_id']
    run_id, attempt_id = context['run_id'], context['attempt_id']
    base = f'locks/recurrent/silver/cotizaciones/run_id={run_id}/'
    active = base + 'active.json'
    reservation = base + f'attempt_id={attempt_id}/claim.json'
    payload = {
        'schema_version': 'BVL-F8-EXCLUSION-CONTRACT-v3',
        'authorization_id': auth_id,
        'authorization_sha256': hashlib.sha256(signed_raw).hexdigest(),
        'event_id': context['event_id'],
        'run_id': run_id,
        'attempt_id': attempt_id,
        'release_commit': claims['scope']['release']['commit'],
        'created_at_utc': (now if now is not None else datetime.now(timezone.utc)).isoformat()
                          .replace('+00:00', 'Z'),
    }
    data = json.dumps(payload, ensure_ascii=True, sort_keys=True,
                      separators=(',', ':'), allow_nan=False).encode('utf-8')
    digest = hashlib.sha256(data).hexdigest()
    bucket = client.bucket(CONTROL)

    def create_and_verify(name):
        # El primer intento que llega adquiere la creación; no se hace GET+PUT.
        blob = bucket.blob(name)
        blob.upload_from_string(data, content_type='application/json',
                                if_generation_match=0, retry=None)
        generation = valid_gen(blob.generation)
        actual = read_pinned(client, f'gs://{CONTROL}/{name}', generation,
                             digest, CONTROL)
        need(actual == data, 'Reserva V3 no confirma bytes persistidos')
        return generation

    # Orden impuesto por exclusion_recurrente_v3.json:
    # ACQUIRE_ACTIVE_LOCK -> VERIFY_ACTIVE_LOCK -> CREATE_PERSISTENT_CLAIM
    # -> VERIFY_PERSISTENT_CLAIM -> REVALIDATE_AUTHORIZATION.
    active_gen = create_and_verify(active)
    claim_gen = create_and_verify(reservation)
    need(read_pinned(client, f'gs://{CONTROL}/{active}', active_gen, digest, CONTROL) == data,
         'Lock activo cambiado antes de procesar')
    verify_signed_claims(signed_raw, signature, pem, context,
                         trusted_pem_sha256=trusted_sha,
                         now=now if now is not None else datetime.now(timezone.utc))
    return {
        'authorization_id': auth_id,
        'input_dataset': claims['scope']['dataset'],
        'active_lock_uri': f'gs://{CONTROL}/{active}',
        'active_lock_generation': active_gen,
        'active_lock_sha256': digest,
        'reservation_uri': f'gs://{CONTROL}/{reservation}',
        'reservation_generation': claim_gen,
        'authorization_sha256': payload['authorization_sha256'],
        'expires_at_utc': claims['expires_at_utc'],
    }


def verify_f8_recurrent_authorization(client, context, registry_raw, manifest_raw, context_raw):
    """Única entrada productiva: falla sin trust Quality ratificado.

    Firma y reserva se comprueban en esta función, antes del snapshot Silver.
    El contenido oficial de current/manifest se valida por el preclaim.
    """
    # El trust del driver ya se validó en el preflight del entrypoint.
    # Repetirlo aquí evita ejecutar este verificador aislado sin el control.
    load_quality_trust_pre_spark()
    qa = obj(context.get('quality_authorization'), AUTH_REF, 'referencias autorizacion')
    run, attempt = context['run_id'], context['attempt_id']
    base = f'gs://{CONTROL}/authorizations/recurrent/silver/cotizaciones/run_id={run}/attempt_id={attempt}/'
    need(qa['uri'] == base+'authorization.json' and qa['signature_uri'] == base+'authorization.sig',
         'Quality authorization fuera de intento')
    signed_raw = read_pinned(client, qa['uri'], qa['generation'], qa['sha256'], CONTROL)
    signature = read_pinned(client, qa['signature_uri'], qa['signature_generation'],
                            qa['signature_sha256'], CONTROL)
    # La referencia pública viene del KMS fijado; nunca de datos del lote.
    from google.cloud import kms
    pub = kms.KeyManagementServiceClient().get_public_key(name=KEY_VERSION)
    need(pub.algorithm == kms.CryptoKeyVersion.CryptoKeyVersionAlgorithm.EC_SIGN_P256_SHA256,
         'Algoritmo KMS no P256')
    pem = pub.pem.encode('utf-8')
    # Release fijado por generación y SHA-256; lectura antes de consumir el claim.
    release = context['release']
    rb, _ = split_uri(release['manifest_uri'])
    need(rb == CONTROL, 'Release manifest fuera de Control')
    read_pinned(client, release['manifest_uri'], release['generation'],
                release['sha256'], CONTROL)
    # Las firmas históricas prueban procedencia; NO autorizan una ejecución F8.
    # Verificar ambas antes de crear la reserva create-only.
    from f8_silver_provenance_v2 import verify_history
    provenance = verify_history(client, context, registry_raw, manifest_raw,
                                pem, trusted_sha=KMS_PEM_SHA256)
    result = authorize_and_reserve(client, context, signed_raw=signed_raw,
                                   signature=signature, pem=pem,
                                   trusted_sha=KMS_PEM_SHA256)
    if provenance.get('mixed') is True:
        # Solo tras verificacion de manifest + aprobacion firmados; para que
        # preclaim no confunda la version mixta con la version SMV historica.
        result['mixed_provenance_verified'] = True
        result['silver_source_datasets'] = provenance['source_datasets']
    return result
