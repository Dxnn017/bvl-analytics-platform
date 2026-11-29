"""Guardas F8 para un lote recurrente. No publica ni autoriza por sí mismo.

No se puede crear un snapshot Silver sin un verificador Quality firmado
proporcionado por el release acreditado. Hasta ratificación del esquema real de
current.json / manifest firmado / autorización F8, el ejecutor debe FALLAR CERRADO.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
from typing import Callable

try:
    from cotizaciones_gcs_f8_io import (read_pinned, split_uri, strict_document,
                                       must, valid_generation, SILVER, CONTROL)
    from f8_cotizaciones_workflows_contrato import validate as validate_contract
except ModuleNotFoundError:
    from scripts.processing.cotizaciones_gcs_f8_io import (read_pinned, split_uri,
                                                           strict_document, must,
                                                           valid_generation, SILVER, CONTROL)
    from scripts.processing.f8_cotizaciones_workflows_contrato import validate as validate_contract


class PreclaimNoRatificado(ValueError):
    pass


@dataclass(frozen=True)
class _Certificacion:
    inventory: tuple
    version_uri: str
    stage_uri: str
    token: object
    expires_at_utc: str | None = None


_TOKEN = object()


def verify_silver_and_quality(client, context, *, quality_verifier: Callable | None = None):
    """Verifica bytes fijados e inventario; QUALITY siempre obligatoria.

    quality_verifier(context, registry_raw, manifest_raw) -> True solo cuando
    haya comprobado firma(s), vencimiento, release, run/attempt, uso único,
    pin de clave externo y alcance de autorización F8. No existe un verificador
    aprobado incluido en este candidato: inyectarlo solo tras ratificación.
    """
    c = validate_contract(context)
    if quality_verifier is None:
        raise PreclaimNoRatificado('QUALITY_F8_SIN_VERIFICADOR_FIRMADO_RATIFICADO')
    s = c['silver']
    reg_raw = read_pinned(client, s['registry_uri'], s['registry_generation'],
                          s['registry_sha256'], CONTROL)
    man_bucket, _ = split_uri(s['manifest_uri'])
    man_raw = read_pinned(client, s['manifest_uri'], s['manifest_generation'],
                          s['manifest_sha256'], man_bucket)
    registry = strict_document(reg_raw)
    manifest = strict_document(man_raw)
    must(type(registry) is dict and type(manifest) is dict, 'JSON de Silver invalido')
    # F6 preserva dataset SMV. Una version futura mixta usa identidad de
    # PRODUCTO y procedencia explicita en ambos documentos firmados.
    mixed = (registry.get('source_datasets') is not None or
             manifest.get('source_datasets') is not None)
    mixed_proof = None
    if mixed:
        try:
            from f8_silver_mixed_contract import validate_published_mixed_pair
        except ModuleNotFoundError:
            from scripts.processing.f8_silver_mixed_contract import validate_published_mixed_pair
        mixed_proof = validate_published_mixed_pair(registry, manifest)
    must(registry.get('schema_version') == 'BVL-SILVER-INTERNAL-REGISTRY-v1' and
         registry.get('status') == 'SILVER_CURRENT_INTERNAL' and
         registry.get('quality_approved') is True and
         registry.get('project_id') == 'bvl-analytics-2026' and
         registry.get('product') == 'mercado_diario/cotizaciones' and
         registry.get('dataset') == ('mercado_diario/cotizaciones' if mixed
                                      else 'smv/cotizaciones'),
         'Registro Silver no oficial')
    for k, expected in {
        'version_id': s['version'], 'version_prefix': s['version_uri'],
        'manifest_uri': s['manifest_uri'],
        'manifest_generation': str(s['manifest_generation']),
        'manifest_sha256': s['manifest_sha256'],
    }.items():
        actual = registry.get(k)
        if k == 'manifest_generation':
            actual = str(actual)
        must(actual == expected, 'Registro Silver no vincula referencia: ' + k)
    must(manifest.get('schema_version') == 'BVL-SILVER-INTERNAL-MANIFEST-v1' and
         manifest.get('status') == 'SILVER_INTERNAL_PUBLISHED' and
         manifest.get('quality_approved') is True and
         manifest.get('version_id') == s['version'] and
         manifest.get('version_prefix') == s['version_uri'] and
         manifest.get('product') == 'mercado_diario/cotizaciones' and
         manifest.get('dataset') == ('mercado_diario/cotizaciones' if mixed
                                      else 'smv/cotizaciones') and
         manifest.get('run_id') == registry.get('run_id') and
         manifest.get('attempt_id') == registry.get('attempt_id'),
         'Manifest Silver no coincide con registro oficial')
    for k in ('records_count', 'files_count', 'bytes_total'):
        must(type(registry.get(k)) is int and registry[k] > 0 and
             registry[k] == manifest.get(k), 'Totales Silver difieren: ' + k)
    files = manifest.get('files')
    must(isinstance(files, list) and 0 < len(files) <= 10000,
         'Inventario Silver ausente o fuera de alcance')
    expected_prefix = s['version_uri']
    seen = set()
    inventory = []
    total = 0
    rows_total = 0
    for item in files:
        must(type(item) is dict, 'Entrada inventario Silver invalida')
        uri = item.get('uri')
        bucket, name = split_uri(uri)
        must(bucket == SILVER and uri.startswith(expected_prefix) and
             name.endswith('.parquet'), 'Parquet fuera de version Silver')
        must(uri not in seen, 'Parquet Silver duplicado')
        seen.add(uri)
        size = item.get('size_bytes')
        must(type(size) is int and 0 < size <= 256 * 1024 * 1024,
             'Tamano Parquet Silver invalido')
        total += size
        rows = item.get('rows')
        must(type(rows) is int and rows > 0, 'Conteo Parquet inválido')
        rows_total += rows
        must(total <= 512 * 1024 * 1024, 'Inventario Silver supera limite candidato')
        generation = valid_generation(item.get('generation'))
        sha = item.get('sha256')
        # La lectura esta fijada por generacion y hash, no por nombre actual.
        raw = read_pinned(client, uri, generation, sha, SILVER)
        must(len(raw) == size, 'Tamano real del Parquet Silver distinto')
        inventory.append((uri, generation, sha, size))
    must(len(inventory) == manifest['files_count'] and total == manifest['bytes_total'] and
         rows_total == manifest['records_count'], 'Totales inventario Silver inconsistentes')
    # Lista remota EXACTA: rechaza objetos extra aun cuando los 60 esperados sean validos.
    prefix = s['version_uri'][len(f'gs://{SILVER}/'):]
    discovered = {}
    for blob in client.list_blobs(SILVER, prefix=prefix):
        uri = f'gs://{SILVER}/{blob.name}'
        must(uri not in discovered and blob.generation is not None and blob.size is not None,
             'Listado Silver con objeto duplicado o sin metadatos')
        discovered[uri] = (str(blob.generation), blob.size)
    must(discovered == {uri:(str(gen),size) for uri, gen, _sha, size in inventory},
         'Inventario remoto Silver incluye faltantes, extras o generaciones distintas')
    # Verificar inventario COMPLETO antes de reservar una autorización de uso único.
    result = quality_verifier(c, reg_raw, man_raw)
    if result is not True and not (type(result) is dict and type(result.get('expires_at_utc')) is str
                                   and type(result.get('reservation_generation')) is str):
        raise PreclaimNoRatificado('QUALITY_F8_FIRMA_AUTORIZACION_NO_ACREDITADA')
    # BVL es la entrada Bronze NUEVA; Silver vigente conserva origen SMV.
    # Para BVL no aceptar un mero True o recibo sin la identidad firmada
    # del dataset, que devuelve verify_f8_recurrent_authorization.
    if c['dataset'] == 'bvl/cotizaciones':
        if not (type(result) is dict and result.get('input_dataset') == c['dataset']
                and type(result.get('expires_at_utc')) is str
                and type(result.get('reservation_generation')) is str):
            raise PreclaimNoRatificado('QUALITY_F8_BVL_SIN_ALCANCE_FIRMADO')
    if mixed:
        # El verificador firmado confirma que la versión PUBLICADA es mixta,
        # además del alcance del lote nuevo; un True de pruebas no basta.
        if not (type(result) is dict and
                result.get('mixed_provenance_verified') is True and
                result.get('silver_source_datasets') == mixed_proof['source_datasets'] and
                type(result.get('reservation_generation')) is str and
                type(result.get('expires_at_utc')) is str):
            raise PreclaimNoRatificado('QUALITY_F8_VERSION_MIXTA_SIN_FIRMA_VERIFICADA')
    expiry = result.get('expires_at_utc') if type(result) is dict else None
    return _Certificacion(tuple(inventory), s['version_uri'], c['stage_uri'], _TOKEN, expiry)


def require_quality_fresh(client, certification, context=None):
    """Revalida plazo antes de cada escritura, y referencias si hay contexto.

    Las pruebas puras de versiones antiguas con quality_verifier=True no
    producen una capacidad productiva con plazo; solo se permiten en offline.
    """
    if not isinstance(certification, _Certificacion) or certification.token is not _TOKEN:
        raise PreclaimNoRatificado('SIN_CAPACIDAD_QUALITY')
    if certification.expires_at_utc is not None:
        deadline = datetime.fromisoformat(certification.expires_at_utc.replace('Z','+00:00'))
        if datetime.now(timezone.utc) >= deadline:
            raise PreclaimNoRatificado('QUALITY_F8_AUTORIZACION_VENCIDA_ANTES_DE_ESCRITURA')
    if context is not None:
        s = context['silver']
        read_pinned(client, s['registry_uri'], s['registry_generation'], s['registry_sha256'], CONTROL)
        man_bucket, _ = split_uri(s['manifest_uri'])
        read_pinned(client, s['manifest_uri'], s['manifest_generation'], s['manifest_sha256'], man_bucket)
        b = context['bronze']
        read_pinned(client, b['manifest_uri'], b['manifest_generation'], b['manifest_sha256'], CONTROL)


def snapshot_silver_create_only(client, certification, context=None):
    """Copia version fijada a staging de lectura de Spark, bajo intento unico.

    Operacion CON escritura en GCS: solo para ejecutar despues de Quality.
    No se llama durante pruebas offline ni modifica la version publicada.
    """
    if not isinstance(certification, _Certificacion) or certification.token is not _TOKEN:
        raise PreclaimNoRatificado('SIN_CAPACIDAD_QUALITY')
    src_prefix = certification.version_uri
    dest_prefix = certification.stage_uri.rstrip('/') + '/input_silver/'
    src_bucket = client.bucket(SILVER)
    dst_bucket = client.bucket(SILVER)
    for uri, source_gen, sha, size in certification.inventory:
        require_quality_fresh(client, certification, context)
        _, name = split_uri(uri)
        rel = uri[len(src_prefix):]
        must(rel and rel.endswith('.parquet') and '/..' not in rel,
             'Inventario con ruta relativa invalida')
        source_blob = src_bucket.blob(name, generation=source_gen)
        dest_name = dest_prefix[len(f'gs://{SILVER}/'):] + rel
        # Bloqueo simultaneo de la generacion fuente y del destino create-only.
        out = src_bucket.copy_blob(source_blob, dst_bucket, new_name=dest_name,
                                   source_generation=source_gen,
                                   if_source_generation_match=source_gen,
                                   if_generation_match=0, retry=None)
        must(str(valid_generation(out.generation)).isdigit(), 'Copia sin generacion')
        copied = read_pinned(client, f'gs://{SILVER}/{dest_name}', out.generation,
                             sha, SILVER)
        must(len(copied) == size, 'Snapshot Silver no identico')
    return dest_prefix
