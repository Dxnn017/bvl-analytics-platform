"""T21: contrato candidato de procedencia mixta para mercado_diario/cotizaciones.

Solo lectura y validacion. NO firma, autoriza, publica, mueve current.json ni
crea permisos Gold. Quality debe ratificar el esquema publico final.
"""
from __future__ import annotations

import hashlib
import json
import re
from collections import Counter
from pathlib import Path

PRODUCT = 'mercado_diario/cotizaciones'
SOURCE_DATASETS = ('smv/cotizaciones', 'bvl/cotizaciones')
SOURCE_NAMES = ('SMV', 'BVL')
HISTORICAL_REGISTRY = ('gs://bvl26-control-7f3a9c/version_registry/silver/'
                       'mercado_diario/cotizaciones/current.json')
HISTORICAL_VERSION = 'v01-bvl-bronze-inicial-20261125-001-cotizaciones-4cd3944afbbf413e'
HISTORICAL_PREFIX = ('gs://bvl26-silver-7f3a9c/versions/mercado_diario/cotizaciones/'
                     'version=' + HISTORICAL_VERSION + '/')
CAN_STATUS = 'CANDIDATO_LOCAL_VALIDADO_NO_PUBLICADO'
REGISTRY_SCHEMA = 'BVL-SILVER-INTERNAL-REGISTRY-v1'
MANIFEST_SCHEMA = 'BVL-SILVER-INTERNAL-MANIFEST-v1'
HASH = re.compile(r'[0-9a-f]{64}\Z')
REL = re.compile(r'anio=(20\d\d)/mes=(\d{1,2})/([^/]+\.parquet)\Z')


class MixedContractError(ValueError):
    pass


def require(cond, message):
    if not cond:
        raise MixedContractError(message)


def strict_json(raw):
    def pairs(items):
        result = {}
        for k, v in items:
            require(k not in result, 'Clave JSON duplicada: ' + k)
            result[k] = v
        return result
    def no_constant(v):
        raise MixedContractError('NaN/Infinity no admitido: ' + v)
    return json.loads(raw, object_pairs_hook=pairs, parse_constant=no_constant)


def _reference(ref, *, prefix=None):
    require(type(ref) is dict and all(k in ref for k in ('uri','generation','sha256')),
            'Referencia sin uri/generation/sha256')
    require(type(ref['uri']) is str and (prefix is None or ref['uri'].startswith(prefix)),
            'URI de referencia fuera de alcance')
    require(str(ref['generation']).isdigit() and int(ref['generation']) > 0,
            'Generation invalida')
    require(type(ref['sha256']) is str and HASH.fullmatch(ref['sha256']) is not None,
            'SHA-256 invalido')
    if 'size_bytes' in ref:
        require(type(ref['size_bytes']) is int and ref['size_bytes'] > 0,
                'Tamano referencia invalido')


def _source_metadata(document):
    require(document.get('source_datasets') == list(SOURCE_DATASETS),
            'Procedencias mixtas incompletas o desordenadas')
    rows = document.get('rows_by_source')
    require(type(rows) is dict and set(rows) == set(SOURCE_NAMES),
            'Conteo por procedencia incompleto')
    require(all(type(rows[k]) is int and rows[k] > 0 for k in SOURCE_NAMES),
            'Conteos por procedencia invalidos')
    require(document.get('records_count') == sum(rows.values()),
            'Total distinto de suma por procedencia')
    return rows


def _inventory(files, *, allowed_total, rows_by_source, proposed=False):
    require(type(files) is list and 0 < len(files) <= 10000, 'Inventario ausente')
    seen = set()
    counts = Counter()
    rows = Counter()
    total_bytes = 0
    for entry in files:
        require(type(entry) is dict and type(entry.get('relative_path')) is str,
                'Parquet sin ruta relativa')
        rel = entry['relative_path']
        mat = REL.fullmatch(rel)
        require(mat is not None and 1 <= int(mat.group(2)) <= 12 and rel not in seen,
                'Ruta de Parquet duplicada o invalida')
        seen.add(rel)
        origin = entry.get('origin')
        require(origin in SOURCE_NAMES, 'Origen Parquet invalido')
        require(type(entry.get('rows')) is int and entry['rows'] > 0, 'Filas Parquet invalidas')
        require(type(entry.get('size_bytes')) is int and entry['size_bytes'] > 8,
                'Tamano Parquet invalido')
        require(type(entry.get('sha256')) is str and HASH.fullmatch(entry['sha256']),
                'SHA de Parquet invalido')
        _reference(entry.get('source'))
        src_uri = entry['source']['uri']
        if origin == 'SMV':
            require(src_uri.startswith(HISTORICAL_PREFIX) and
                    src_uri[len(HISTORICAL_PREFIX):] == rel, 'SMV historico fuera de la version')
        else:
            require('/staging/mercado_diario/cotizaciones/' in src_uri and
                    src_uri.endswith('/' + rel), 'BVL fuera de staging acreditable')
        counts[origin] += 1
        rows[origin] += entry['rows']
        total_bytes += entry['size_bytes']
    require(set(counts) == set(SOURCE_NAMES), 'Falta Parquet de alguna procedencia')
    require(dict(rows) == rows_by_source, 'Inventario distinto de conteo por fuente')
    require(sum(rows.values()) == allowed_total, 'Inventario distinto del total')
    return dict(counts), total_bytes


def validate_t21_candidate(candidate, *, bundle_root=None):
    """Valida el artefacto T21 adjunto; no sustituye aprobación firmada de Quality.

    bundle_root contiene la carpeta `parquet/` descargada de la entrega de Liz.
    La verificacion fisica comprueba bytes/sha, no equivalencia semantica con
    todas las fuentes GCS de origen (eso requiere la evidencia Quality).
    """
    require(type(candidate) is dict and candidate.get('status') == CAN_STATUS,
            'No es el candidato T21 no publicado')
    require(candidate.get('project_id') == 'bvl-analytics-2026' and
            candidate.get('product') == PRODUCT, 'Proyecto o producto incorrectos')
    require(type(candidate.get('run_id')) is str and candidate['run_id'].startswith('bvl-cotizaciones-'),
            'run_id BVL incorrecto')
    require(type(candidate.get('attempt_id')) is str and candidate['attempt_id'].startswith('silver-bvl-'),
            'attempt_id BVL incorrecto')
    require(candidate.get('publication_allowed') is False and
            candidate.get('gold_consumption_allowed') is False,
            'Candidato pretende autorizar publicacion o Gold')
    require(candidate.get('duplicates') == 0 and type(candidate['duplicates']) is int,
            'Candidato con duplicados')
    rows = _source_metadata(candidate)
    require(rows == {'SMV': 83130, 'BVL': 56} and candidate['records_count'] == 83186,
            'T21 no coincide con los conteos acreditados')
    require(candidate.get('files_count') == len(candidate.get('files', [])) == 61,
            'T21 no contiene 61 Parquet')
    require(candidate.get('partition_columns') == ['anio','mes'],
            'Particiones diferentes')
    required_schema = ('fecha_cotizacion: date32[day]', 'fecha_registro: date32[day]',
                       'fuente: string', 'moneda: string',
                       'descripcion_derivada: bool', 'fecha_registro_derivada: bool')
    require(type(candidate.get('physical_schema')) is str and
            all(field in candidate['physical_schema'].splitlines() for field in required_schema),
            'Esquema fisico sin fecha, moneda o trazabilidad')
    reg = candidate.get('source_registry')
    _reference(reg, prefix=HISTORICAL_REGISTRY)
    require(reg['uri'] == HISTORICAL_REGISTRY and type(reg.get('content')) is dict,
            'Sin registro historico anclado')
    old = reg['content']
    require(old.get('schema_version') == REGISTRY_SCHEMA and
            old.get('dataset') == 'smv/cotizaciones' and old.get('product') == PRODUCT and
            old.get('version_id') == HISTORICAL_VERSION and
            old.get('version_prefix') == HISTORICAL_PREFIX and
            old.get('records_count') == 83130 and old.get('files_count') == 60 and
            old.get('quality_approved') is True, 'Referencia historica SMV inconsistente')
    _reference(candidate.get('source_manifest'))
    require(candidate['source_manifest']['uri'] == old.get('manifest_uri') and
            str(candidate['source_manifest']['generation']) == str(old.get('manifest_generation')) and
            candidate['source_manifest']['sha256'] == old.get('manifest_sha256'),
            'Manifest SMV no coincide con registro historico')
    _reference(candidate.get('bronze_manifest'))
    require('/manifests/bronze/bvl/cotizaciones/run_id=' + candidate['run_id'] + '/' in
            candidate['bronze_manifest']['uri'], 'Manifest Bronze atribuido a otra fuente')
    for key in ('result','active_lock','persistent_claim'):
        _reference(candidate.get(key))
    require('/run_id='+candidate['run_id']+'/' in candidate['result']['uri'] and
            '/attempt_id='+candidate['attempt_id']+'/' in candidate['result']['uri'],
            'Result no vinculado al intento')
    require(candidate['active_lock']['uri'].endswith('/run_id='+candidate['run_id']+'/active.json') and
            candidate['persistent_claim']['uri'].endswith('/attempt_id='+candidate['attempt_id']+'/claim.json'),
            'Reserva/claim no corresponden al intento')
    counts, total_bytes = _inventory(candidate['files'], allowed_total=83186,
                                    rows_by_source=rows, proposed=True)
    require(counts == {'SMV': 60, 'BVL': 1}, 'T21 no contiene 60 SMV + 1 BVL')
    if bundle_root is not None:
        root = Path(bundle_root) / 'parquet'
        expected_paths = {e['relative_path'] for e in candidate['files']}
        actual_paths = {p.relative_to(root).as_posix() for p in root.rglob('*.parquet')}
        require(actual_paths == expected_paths, 'Inventario fisico difiere del candidato')
        for entry in candidate['files']:
            raw = (root / entry['relative_path']).read_bytes()
            require(len(raw) == entry['size_bytes'] and
                    hashlib.sha256(raw).hexdigest() == entry['sha256'] and
                    raw[:4] == raw[-4:] == b'PAR1',
                    'Parquet alterado: ' + entry['relative_path'])
    return {'status': 'CANDIDATO_VALIDADO_NO_PUBLICADO',
            'product': PRODUCT, 'source_datasets': list(SOURCE_DATASETS),
            'rows_by_source': rows, 'records_count':83186,
            'parquet_by_source': counts, 'files_count':61,
            'bytes_total': total_bytes, 'publication_allowed':False,
            'gold_consumption_allowed':False,
            'quality_publication_signature_verified': False}


def validate_published_mixed_pair(reg, man):
    """Contrato PROPUESTO para metadata publicada firmada por Quality.

    No confundir con T21 candidato: requiere registry/manifest oficiales y
    lineaje de ambos orígenes. Quality debe ratificar campos nuevos antes de
    emitir nuevas firmas; nunca modificar los JSON históricos firmados.
    """
    require(type(reg) is dict and type(man) is dict,
            'Registro y manifest no son objetos')
    require(reg.get('schema_version') == REGISTRY_SCHEMA and
            man.get('schema_version') == MANIFEST_SCHEMA and
            reg.get('status') == 'SILVER_CURRENT_INTERNAL' and
            man.get('status') == 'SILVER_INTERNAL_PUBLISHED' and
            reg.get('quality_approved') is True and man.get('quality_approved') is True and
            reg.get('publication_scope') == man.get('publication_scope') == 'INTERNAL_SILVER_ONLY',
            'Version mixta sin publicacion interna Quality')
    require(reg.get('dataset') == man.get('dataset') == PRODUCT and
            reg.get('product') == man.get('product') == PRODUCT,
            'Producto mixto mal atribuido como una sola fuente')
    rrows = _source_metadata(reg)
    mrows = _source_metadata(man)
    require(rrows == mrows, 'Procedencias registro/manifest distintas')
    for field in ('version_id', 'version_prefix', 'run_id', 'attempt_id',
                  'records_count', 'files_count','bytes_total','previous_version_id'):
        require(reg.get(field) == man.get(field), 'Registro/manifest difieren: '+field)
    require(reg.get('previous_version_id') == HISTORICAL_VERSION,
            'Cadena histórica de versión interrumpida')
    require(type(reg.get('version_id')) is str and
            reg['version_id'] != HISTORICAL_VERSION and
            type(reg.get('version_prefix')) is str and
            reg['version_prefix'].startswith('gs://bvl26-silver-7f3a9c/versions/'+PRODUCT+'/version='),
            'Version mixta no inmutable')
    require(reg.get('files_count') == len(man.get('files',[])) and
            type(reg.get('bytes_total')) is int and reg['bytes_total'] > 0,
            'Inventario mixto incompleto')
    counts = Counter()
    records = Counter()
    seen = set()
    total_bytes = 0
    for f in man['files']:
        require(type(f) is dict and f.get('origin') in SOURCE_NAMES and
                type(f.get('relative_path')) is str and REL.fullmatch(f['relative_path']) and
                type(f.get('uri')) is str and
                f['uri'] == reg['version_prefix'] + f['relative_path'] and
                f['uri'] not in seen, 'Particion mixta invalida o duplicada')
        seen.add(f['uri'])
        _reference(f)
        require(type(f.get('size_bytes')) is int and f['size_bytes'] > 0 and
                type(f.get('rows')) is int and f['rows'] > 0,
                'Datos de archivo sin conteos/integridad')
        counts[f['origin']] += 1
        records[f['origin']] += f['rows']
        total_bytes += f['size_bytes']
    require(dict(records) == rrows and total_bytes == reg['bytes_total'] and
            sum(counts.values()) == reg['files_count'],
            'Conteo o tamaños del manifiesto mixto incoherentes')
    for ref_key in ('source_registry','source_manifest','bronze_manifest'):
        require(ref_key in man and man.get(ref_key) == reg.get(ref_key),
                'Falta trazabilidad en registro y manifest: '+ref_key)
        _reference(man[ref_key])
    require(man['source_registry']['uri'] == HISTORICAL_REGISTRY and
            man['source_manifest']['uri'].startswith('gs://bvl26-control-7f3a9c/manifests/silver/') and
            '/manifests/bronze/bvl/cotizaciones/' in man['bronze_manifest']['uri'],
            'Cadena de origen SMV/BVL invalida')
    require(reg.get('gold_consumption_allowed') is man.get('gold_consumption_allowed'),
            'Consumo Gold no coincide entre registro/manifest')
    return {'mixed':True,'source_datasets':list(SOURCE_DATASETS),
            'rows_by_source':dict(rrows),'records_count':reg['records_count'],
            'files_count':reg['files_count'], 'gold_consumption_allowed':reg['gold_consumption_allowed'] is True}
