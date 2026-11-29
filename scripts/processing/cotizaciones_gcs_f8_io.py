"""Adaptador de lecturas GCS para cotizaciones F8; NO autoriza ni publica Silver.

Este modulo no crea claims, IAM ni manifiestos oficiales. El procesador que lo use
solo produce staging candidato; la publicacion requiere puerta Quality separada.
"""
from __future__ import annotations

import hashlib
import json
import re

BRONZE = 'bvl26-bronze-7f3a9c'
CONTROL = 'bvl26-control-7f3a9c'
SILVER = 'bvl26-silver-7f3a9c'
HEX = re.compile(r'^[0-9a-f]{64}$')
RUN = re.compile(r'^[A-Za-z0-9][A-Za-z0-9._-]{7,127}$')


class EntradaF8Invalida(ValueError):
    pass


def must(ok, message):
    if not ok:
        raise EntradaF8Invalida(message)


def split_uri(uri):
    must(isinstance(uri, str) and uri.startswith('gs://'), 'URI GCS invalida')
    s = uri[5:]
    must('/' in s, 'Objeto GCS ausente')
    bucket, name = s.split('/', 1)
    must(bucket in {BRONZE, CONTROL, SILVER}, 'Bucket fuera de alcance')
    must(name and not name.startswith('/') and '\\' not in name and '?' not in name and '#' not in name,
         'Objeto GCS invalido')
    must(all(p not in ('', '.', '..') for p in name.split('/')), 'Objeto GCS no canonico')
    return bucket, name


def valid_run(run_id):
    must(isinstance(run_id, str) and RUN.fullmatch(run_id) is not None, 'run_id invalido')
    return run_id


def valid_generation(value):
    must(type(value) in (str, int) and str(value).isascii() and str(value).isdecimal()
         and int(value) > 0, 'Generacion invalida')
    return int(value)


def strict_pairs(pairs):
    obj = {}
    for key, value in pairs:
        must(key not in obj, 'Clave JSON duplicada')
        obj[key] = value
    return obj


def strict_document(raw):
    must(isinstance(raw, bytes), 'Manifest no binario')
    return json.loads(raw.decode('utf-8'), object_pairs_hook=strict_pairs,
                      parse_constant=lambda x: must(False, f'Constante JSON invalida: {x}'))


def read_pinned(client, uri, generation, expected_sha, allowed_bucket):
    bucket, name = split_uri(uri)
    must(bucket == allowed_bucket, 'Bucket manifest o entrada incorrecto')
    gen = valid_generation(generation)
    must(isinstance(expected_sha, str) and HEX.fullmatch(expected_sha) is not None,
         'SHA-256 invalido')
    latest = client.bucket(bucket).blob(name)
    latest.reload(retry=None)
    must(valid_generation(latest.generation) == gen, 'Generacion actual cambio')
    raw = client.bucket(bucket).blob(name, generation=gen).download_as_bytes(
        if_generation_match=gen, retry=None)
    must(hashlib.sha256(raw).hexdigest() == expected_sha, 'SHA-256 no coincide')
    latest.reload(retry=None)
    must(valid_generation(latest.generation) == gen, 'Generacion cambio despues de lectura')
    return raw


def verify_context(client, *, run_id, bronze_inputs, bronze_manifest_uri,
                   bronze_manifest_generation, bronze_manifest_sha256,
                   silver_current, stage_root, return_payloads=False):
    """Verifica 1 lote SMV o BVL cotizaciones, sin escrituras ni Spark.

    NOTA: Falta un mecanismo independiente de autorizacion/firma Quality F8.
    Este preflight NO lo reemplaza ni autoriza el job.
    """
    valid_run(run_id)
    must(isinstance(bronze_inputs, list) and 0 < len(bronze_inputs) <= 1000,
         'Cantidad de objetos Bronze invalida')
    mb, mk = split_uri(bronze_manifest_uri)
    must(mb == CONTROL, 'Bucket manifest incorrecto')
    matched = [d for d in ('smv/cotizaciones', 'bvl/cotizaciones')
               if mk == f'manifests/bronze/{d}/run_id={run_id}/manifest.json']
    must(len(matched) == 1, 'Ruta manifest Bronze inesperada')
    dataset = matched[0]
    prefix = f'{dataset}/run_id={run_id}/'
    for uri in bronze_inputs:
        b, name = split_uri(uri)
        must(b == BRONZE and name.startswith(prefix) and name.endswith('.json'),
             'Entrada no pertenece a Bronze publicado del lote')
    must(len(set(bronze_inputs)) == len(bronze_inputs), 'URI Bronze duplicada')
    current_b, current_n = split_uri(silver_current.rstrip('/'))
    stage_b, stage_n = split_uri(stage_root.rstrip('/'))
    must(current_b == SILVER and stage_b == SILVER, 'Silver o staging fuera del bucket')
    must(not current_n.startswith(('staging/', 'landing/')),
         'Silver vigente no puede ser staging')
    must(stage_n.startswith('staging/') and f'run_id={run_id}' in stage_n.split('/'),
         'Staging F8 debe ser aislado por run_id')
    must(not (silver_current.rstrip('/') == stage_root.rstrip('/') or
              silver_current.rstrip('/').startswith(stage_root.rstrip('/') + '/') or
              stage_root.rstrip('/').startswith(silver_current.rstrip('/') + '/')),
         'Silver y staging se solapan')
    raw = read_pinned(client, bronze_manifest_uri, bronze_manifest_generation,
                      bronze_manifest_sha256, CONTROL)
    manifest = strict_document(raw)
    must(isinstance(manifest, dict), 'Manifest no es objeto')
    must(manifest.get('run_id') == run_id and manifest.get('dataset') == dataset,
         'Identidad de manifest distinta')
    must(manifest.get('status') == 'BRONZE_COMPLETADO' and manifest.get('quality_approved') is True,
         'Bronze no esta cerrado y aprobado')
    must(manifest.get('silver_consumption_allowed') is True,
         'Quality Bronze no habilito consumo Silver')
    files = manifest.get('files')
    must(isinstance(files, list) and len(files) == len(bronze_inputs),
         'Inventario manifest distinto')
    listed = []
    payloads = []
    total_bytes = 0
    for item in files:
        must(isinstance(item, dict), 'Objeto manifest invalido')
        uri = item.get('uri')
        gen = item.get('generation')
        sha = item.get('sha256')
        size = item.get('size_bytes')
        must(type(size) is int and 0 < size <= 25 * 1024 * 1024,
             'Tamano Bronze F8 fuera de 25 MiB por archivo')
        total_bytes += size
        must(total_bytes <= 128 * 1024 * 1024,
             'Lote Bronze excede el maximo de 128 MiB para lectura fijada en driver')
        # La lectura fijada revisa generacion+SHA del objeto oficial, no landing.
        obj_raw = read_pinned(client, uri, gen, sha, BRONZE)
        must(len(obj_raw) == size, 'Tamano Bronze distinto')
        if dataset == 'bvl/cotizaciones':
            # El JSON debe demostrar procedencia BVL y NO reetiquetarse SMV.
            try:
                from scripts.ingestion.prevalidar_cotizaciones_lote import validate_bytes
            except ModuleNotFoundError:
                from prevalidar_cotizaciones_lote import validate_bytes
            check = validate_bytes(obj_raw, filename=uri.rsplit('/', 1)[-1])
            must(check['fuente'] == dataset, 'JSON Bronze no acredita origen BVL')
        listed.append(uri)
        if return_payloads:
            must(obj_raw[:1] in (b'{', b'['), 'Bronze JSON invalido')
            payloads.append((uri, obj_raw))
    must(set(listed) == set(bronze_inputs) and len(set(listed)) == len(listed),
         'Las entradas no coinciden con el manifest fijado')
    result = {'estado': 'ENTRADAS_GCS_VERIFICADAS_STAGING_NO_AUTORIZADO',
            'run_id': run_id, 'dataset': dataset,
            'bronze_input_uris': list(bronze_inputs),
            'bronze_manifest_uri': bronze_manifest_uri,
            'bronze_manifest_generation': str(bronze_manifest_generation),
            'bronze_manifest_sha256': bronze_manifest_sha256,
            'silver_current': silver_current.rstrip('/'),
            'stage_root': stage_root.rstrip('/'),
            'archivos': len(listed), 'publicacion': False}
    # Los bytes fijados no vuelven a descargarse con Spark: se transforman desde memoria.
    # Este limite operacional F8 es para lotes pequenos de cotizaciones; no para masivos.
    return (result, payloads) if return_payloads else result


def _object_names(client, uri):
    bucket, name = split_uri(uri.rstrip('/'))
    prefix = name + '/'
    return list(client.list_blobs(bucket, prefix=prefix))


def exists_prefix(client, uri):
    return bool(_object_names(client, uri))


def fingerprint_prefix(client, uri):
    blobs = _object_names(client, uri)
    if not blobs:
        return None
    parts = []
    for b in blobs:
        must(b.generation is not None and b.size is not None,
             'Objeto sin metadatos de integridad')
        parts.append('|'.join([b.name, str(b.generation), str(b.size), str(b.crc32c)]))
    return hashlib.sha256('\n'.join(sorted(parts)).encode('utf-8')).hexdigest()
