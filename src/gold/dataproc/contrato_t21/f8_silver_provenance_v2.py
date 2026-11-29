"""F8: evidencia Silver histórica, sin convertirla en autorización recurrente.

Las firmas se verifican sobre bytes exactos con PEM del KMS fijado por Quality.
El registro current.json no tiene firma independiente: lo vincula su hash y
su generacion autorizados en la autorizacion recurrente Quality.
"""
from __future__ import annotations
import hashlib
from cotizaciones_gcs_f8_io import CONTROL, SILVER, read_pinned, split_uri, strict_document, must

MANIFEST_SCHEMA = 'BVL-SILVER-INTERNAL-MANIFEST-v1'
REGISTRY_SCHEMA = 'BVL-SILVER-INTERNAL-REGISTRY-v1'
APPROVAL_SCHEMA = 'BVL-SILVER-PUBLICATION-APPROVAL-v1'


def verify_signature(raw, signature, public_pem, *, trusted_sha):
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.exceptions import InvalidSignature
    must(type(public_pem) is bytes and hashlib.sha256(public_pem).hexdigest() == trusted_sha,
         'PEM de Quality no coincide con huella acreditada')
    key = serialization.load_pem_public_key(public_pem)
    must(isinstance(key, ec.EllipticCurvePublicKey) and isinstance(key.curve, ec.SECP256R1),
         'Clave de firma Silver no P-256')
    try:
        key.verify(signature, raw, ec.ECDSA(hashes.SHA256()))
    except InvalidSignature as exc:
        raise ValueError('Firma histórica Silver inválida') from exc


def pinned_reference(client, reference, *, bucket=CONTROL, suffix=None):
    must(type(reference) is dict and {'uri','generation','sha256','size_bytes'} <= reference.keys(),
         'Referencia histórica sin atributos de integridad')
    uri = reference['uri']
    b, _ = split_uri(uri)
    must(b == bucket and (suffix is None or uri.endswith(suffix)), 'Referencia histórica fuera de Control')
    raw = read_pinned(client, uri, reference['generation'], reference['sha256'], bucket)
    must(type(reference['size_bytes']) is int and len(raw) == reference['size_bytes'],
         'Tamaño de referencia histórica distinto')
    return raw


def verify_history(client, context, registry_raw, manifest_raw, pem, *, trusted_sha):
    """Valida procedencia, firmas y aprobación de la VERSION YA PUBLICADA.

    Nunca concede permiso para crear staging o publicar: requiere además
    autorización recurrente Quality, y no convierte la aprobación F6 en F8.
    """
    reg = strict_document(registry_raw)
    man = strict_document(manifest_raw)
    if reg.get('source_datasets') is not None or man.get('source_datasets') is not None:
        return _verify_mixed_signed_history(
            client, context, registry_raw, manifest_raw, reg, man, pem,
            trusted_sha=trusted_sha)
    s = context['silver']
    must(reg.get('schema_version') == REGISTRY_SCHEMA and
         reg.get('status') == 'SILVER_CURRENT_INTERNAL' and
         reg.get('quality_approved') is True and
         reg.get('publication_scope') == 'INTERNAL_SILVER_ONLY',
         'Registro Silver no oficial')
    must(reg.get('version_id') == s['version'] and
         reg.get('version_prefix') == s['version_uri'] and
         reg.get('manifest_uri') == s['manifest_uri'] and
         str(reg.get('manifest_generation')) == str(s['manifest_generation']) and
         reg.get('manifest_sha256') == s['manifest_sha256'],
         'Registro Silver no vincula manifest/version vigente')
    must(reg.get('project_id') == 'bvl-analytics-2026' and
         reg.get('dataset') == 'smv/cotizaciones' and
         reg.get('product') == 'mercado_diario/cotizaciones' and
         reg.get('gold_consumption_allowed') is False,
         'Registro Silver: alcance fuera de Silver interno')
    must(man.get('schema_version') == MANIFEST_SCHEMA and
         man.get('status') == 'SILVER_INTERNAL_PUBLISHED' and
         man.get('quality_approved') is True and
         man.get('publication_scope') == 'INTERNAL_SILVER_ONLY',
         'Manifest Silver no publicado internamente')
    must(man.get('project_id') == reg['project_id'] and
         man.get('dataset') == reg['dataset'] and man.get('product') == reg['product'] and
         man.get('run_id') == reg['run_id'] and man.get('attempt_id') == reg['attempt_id'] and
         man.get('version_id') == reg['version_id'] and
         man.get('version_prefix') == reg['version_prefix'] and
         man.get('gold_consumption_allowed') is False,
         'Manifest Silver difiere del registro o permite Gold')
    for field in ('files_count','records_count','bytes_total'):
        must(type(reg.get(field)) is int and reg[field] > 0 and
             type(man.get(field)) is int and man[field] == reg[field],
             'Conteo Silver incoherente: ' + field)
    must(man.get('files_count') == len(man.get('files', [])), 'Inventario incompleto')
    must(type(man.get('approval')) is dict and type(man.get('approval_signature')) is dict and
         type(reg.get('manifest_signature')) is dict, 'Referencias de firmas históricas incompletas')
    # El manifest está firmado independientemente, con su referencia fijada por current.json.
    msig = pinned_reference(client, reg['manifest_signature'], suffix='/manifest.sig')
    verify_signature(manifest_raw, msig, pem, trusted_sha=trusted_sha)
    appr_raw = pinned_reference(client, man['approval'], suffix='/approval.json')
    asig = pinned_reference(client, man['approval_signature'], suffix='/approval.sig')
    verify_signature(appr_raw, asig, pem, trusted_sha=trusted_sha)
    approval = strict_document(appr_raw)
    must(approval.get('schema_version') == APPROVAL_SCHEMA and
         approval.get('status') == 'QUALITY_APPROVED_FOR_INTERNAL_SILVER' and
         approval.get('quality_approved') is True and
         approval.get('project_id') == reg['project_id'] and
         approval.get('product') == reg['product'] and
         approval.get('run_id') == reg['run_id'] and
         approval.get('attempt_id') == reg['attempt_id'] and
         approval.get('version_id') == reg['version_id'] and
         approval.get('destination_prefix') == reg['version_prefix'] and
         approval.get('gold_consumption_allowed') is False and
         approval.get('delete_allowed') is False and
         approval.get('overwrite_allowed') is False and
         approval.get('automatic_retry_allowed') is False,
         'Aprobacion histórica sin alcance Silver coherente')
    for field in ('files_count','records_count','bytes_total'):
        must(approval.get(field) == man[field], 'Aprobación histórica difiere en ' + field)
    must(type(man.get('quality_report')) is dict and
         approval.get('quality_report_sha256') == man['quality_report'].get('sha256'),
         'Reporte histórico Quality no vinculado')
    must(type(man.get('source_bronze')) is dict and
         man['source_bronze'].get('dataset') == 'smv/cotizaciones',
         'Origen Bronze histórico incoherente')
    # NO verificar vigencia actual de aprobación F6: era autorización de PUBLICACION
    # histórica, ya consumida. La vigencia actual corresponde solo a Quality F8.
    return {'version_id':reg['version_id'], 'files_count':reg['files_count'],
            'records_count':reg['records_count'], 'bytes_total':reg['bytes_total'],
            'manifest_signature_verified': True, 'approval_signature_verified': True,
            'historical_only': True, 'gold_consumption_allowed': False}



def _verify_mixed_signed_history(client, context, registry_raw, manifest_raw,
                                 reg, man, pem, *, trusted_sha):
    """Verifica una futura versión mixta *ya firmada* por Quality.

    T21 (CANDIDATO_LOCAL_VALIDADO_NO_PUBLICADO) NO cumple este contrato.
    Los campos nuevos de la aprobación deben ratificarse ANTES de firmarlos.
    """
    try:
        from f8_silver_mixed_contract import (validate_published_mixed_pair,
                                              HISTORICAL_VERSION)
    except ModuleNotFoundError:
        from scripts.processing.f8_silver_mixed_contract import (
            validate_published_mixed_pair, HISTORICAL_VERSION)
    summary = validate_published_mixed_pair(reg, man)
    s = context['silver']
    must(reg.get('version_id') == s['version'] and
         reg.get('version_prefix') == s['version_uri'] and
         reg.get('manifest_uri') == s['manifest_uri'] and
         str(reg.get('manifest_generation')) == str(s['manifest_generation']) and
         reg.get('manifest_sha256') == s['manifest_sha256'],
         'Version mixta no vinculada al contexto fijado')
    must(reg.get('project_id') == 'bvl-analytics-2026' and
         man.get('project_id') == reg['project_id'],
         'Proyecto mixto fuera de alcance')
    must(type(reg.get('manifest_signature')) is dict and
         type(man.get('approval')) is dict and type(man.get('approval_signature')) is dict,
         'Firmas mixtas ausentes')
    msig = pinned_reference(client, reg['manifest_signature'], suffix='/manifest.sig')
    verify_signature(manifest_raw, msig, pem, trusted_sha=trusted_sha)
    appr_raw = pinned_reference(client, man['approval'], suffix='/approval.json')
    asig = pinned_reference(client, man['approval_signature'], suffix='/approval.sig')
    verify_signature(appr_raw, asig, pem, trusted_sha=trusted_sha)
    approval = strict_document(appr_raw)
    must(approval.get('schema_version') == APPROVAL_SCHEMA and
         approval.get('status') == 'QUALITY_APPROVED_FOR_INTERNAL_SILVER' and
         approval.get('quality_approved') is True and
         approval.get('project_id') == reg['project_id'] and
         approval.get('product') == reg['product'] and
         approval.get('run_id') == reg['run_id'] and
         approval.get('attempt_id') == reg['attempt_id'] and
         approval.get('version_id') == reg['version_id'] and
         approval.get('destination_prefix') == reg['version_prefix'] and
         approval.get('source_datasets') == summary['source_datasets'] and
         approval.get('rows_by_source') == summary['rows_by_source'] and
         approval.get('previous_version_id') == HISTORICAL_VERSION and
         approval.get('gold_consumption_allowed') is summary['gold_consumption_allowed'] and
         approval.get('overwrite_allowed') is False and
         approval.get('delete_allowed') is False and
         approval.get('automatic_retry_allowed') is False,
         'Aprobacion mixta no ratifica procedencia y consumo')
    for k in ('source_registry','source_manifest','bronze_manifest'):
        must(approval.get(k) == man.get(k), 'Aprobación mixta sin linaje: '+k)
    for k in ('records_count','files_count','bytes_total'):
        must(approval.get(k) == man.get(k), 'Aprobacion mixta difiere: '+k)
    must(type(man.get('quality_report')) is dict and
         approval.get('quality_report_sha256') == man['quality_report'].get('sha256'),
         'Reporte Quality mixto no vinculado')
    return dict(summary, manifest_signature_verified=True,
                approval_signature_verified=True,
                historical_only=False,
                previous_version_id=HISTORICAL_VERSION)


def require_gold_consumption(client, context, registry_raw, manifest_raw, pem, *, trusted_sha):
    """Contrato de lectura Gold. Verifica firma antes de permitir consumir.

    Quality debe ratificar explicitamente gold_consumption_allowed=True en
    registro + manifest + aprobacion firmada. Nunca lee un candidato local.
    """
    summary = verify_history(client, context, registry_raw, manifest_raw,
                             pem, trusted_sha=trusted_sha)
    must(summary.get('mixed') is True and
         summary.get('gold_consumption_allowed') is True and
         summary.get('manifest_signature_verified') is True and
         summary.get('approval_signature_verified') is True,
         'Quality no ha autorizado consumo Gold de version mixta')
    return summary
