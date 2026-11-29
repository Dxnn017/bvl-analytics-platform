#!/usr/bin/env python3
"""Prevalidación local de JSON SMV/BVL cotizaciones; NO ingesta, NO modifica GCP.

Salida JSON legible por UI/backend. La autorización, run_id oficial, manifiesto y
la publicación corresponden al servicio de ingesta controlada, no a este script.
"""
import argparse
import hashlib
import json
from datetime import datetime
from collections import Counter
from decimal import Decimal, InvalidOperation
from pathlib import Path

EXPECTED = (
    'FechaCotizacion', 'Valor', 'Descripcion', 'FechaAnterior',
    'Cierre_Anterior', 'Cierre_Actual', 'Apertura_Actual',
    'Maxima_Actual', 'Minima_Actual', 'Promedio_Actual',
    'Monto_Negociado', 'FechaRegistro',
)
MAX_BYTES = 25 * 1024 * 1024


class InvalidBatch(ValueError):
    pass


def _unique_pairs(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise InvalidBatch(f'Clave JSON repetida: {key}')
        obj[key] = value
    return obj


def _reject_constant(value):
    raise InvalidBatch(f'Constante numerica no valida: {value}')


def _day(raw):
    if not isinstance(raw, str) or len(raw) < 10:
        raise InvalidBatch('FechaCotizacion invalida')
    try:
        return datetime.strptime(raw[:10], '%d/%m/%Y').date().isoformat()
    except ValueError as exc:
        raise InvalidBatch('FechaCotizacion invalida; esperado dd/MM/yyyy') from exc



BVL_SOURCE_URL = 'https://documents.bvl.com.pe/pubdif/boldia/stockq.htm'
BVL_MONEY = {'S/': 'PEN', 'US$': 'USD'}
BVL_NUMERIC = ('Cierre_Anterior', 'Cierre_Actual', 'Apertura_Actual',
               'Maxima_Actual', 'Minima_Actual', 'Promedio_Actual', 'Monto_Negociado')


def _decimal(row, key, index):
    value = row[key]
    if isinstance(value, bool) or value is None or not isinstance(value, (int, float, str)):
        raise InvalidBatch(f'Registro {index}: {key} no numerico')
    try:
        number = Decimal(str(value))
    except InvalidOperation as exc:
        raise InvalidBatch(f'Registro {index}: {key} no numerico') from exc
    if not number.is_finite() or number < 0:
        raise InvalidBatch(f'Registro {index}: {key} no finito/negativo')
    return number


def _bvl_metadata(document):
    meta = document.get('MetadatosFuente')
    if meta is None:
        # Fail closed: un documento con moneda BVL pero sin origen acreditable
        # no se debe etiquetar SMV por defecto.
        if any(isinstance(row, dict) and 'Moneda' in row
               for row in document.get('Resultado', [])):
            raise InvalidBatch('Moneda presente sin MetadatosFuente BVL')
        return None
    if not isinstance(meta, dict) or meta.get('origen_real') != 'BVL':
        raise InvalidBatch('MetadatosFuente desconocidos; prohibido atribuir a SMV')
    if meta.get('fuente') != BVL_SOURCE_URL:
        raise InvalidBatch('URL oficial BVL no coincide con la fuente ratificable')
    sha = meta.get('sha256_html_original')
    if not isinstance(sha, str) or len(sha) != 64 or any(c not in '0123456789abcdef' for c in sha):
        raise InvalidBatch('SHA-256 HTML original invalido')
    try:
        boletin = datetime.strptime(meta['fecha_boletin'], '%Y-%m-%d').date().isoformat()
    except (KeyError, ValueError, TypeError) as exc:
        raise InvalidBatch('Fecha boletin BVL invalida') from exc
    return boletin


def _check_bvl_row(row, index, bulletin):
    day = _day(row['FechaCotizacion'])
    if day != bulletin:
        raise InvalidBatch(f'Registro {index}: fecha cotizacion no coincide con boletin BVL')
    try:
        prev = datetime.strptime(row['FechaAnterior'][:10], '%d/%m/%Y').date().isoformat()
    except (TypeError, AttributeError, ValueError) as exc:
        raise InvalidBatch(f'Registro {index}: FechaAnterior invalida') from exc
    if prev > day:
        raise InvalidBatch(f'Registro {index}: FechaAnterior futura')
    if row.get('Moneda') not in BVL_MONEY:
        raise InvalidBatch(f'Registro {index}: Moneda no soportada')
    if row.get('Descripcion') != f"Valor BVL {row['Valor']}":
        raise InvalidBatch(f'Registro {index}: Descripcion derivada BVL no declarada')
    if not isinstance(row.get('FechaRegistro'), str) or not row['FechaRegistro'].strip():
        raise InvalidBatch(f'Registro {index}: FechaRegistro tecnica ausente')
    numbers = {c: _decimal(row, c, index) for c in BVL_NUMERIC}
    lo, hi = numbers['Minima_Actual'], numbers['Maxima_Actual']
    if lo > hi or any(not lo <= numbers[c] <= hi for c in
                     ('Apertura_Actual','Cierre_Actual','Promedio_Actual')):
        raise InvalidBatch(f"Registro {index}: precio fuera de rango min/max: {row['Valor']}")
    return BVL_MONEY[row['Moneda']]

def validate_bytes(payload, filename='lote.json'):
    if not payload:
        raise InvalidBatch('Archivo vacio')
    if len(payload) > MAX_BYTES:
        raise InvalidBatch(f'Archivo supera {MAX_BYTES} bytes')
    sha = hashlib.sha256(payload).hexdigest()
    try:
        doc = json.loads(payload.decode('utf-8-sig'),
                         object_pairs_hook=_unique_pairs,
                         parse_constant=_reject_constant)
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise InvalidBatch('Archivo no es JSON UTF-8 valido') from exc
    if not isinstance(doc, dict) or not isinstance(doc.get('Resultado'), list):
        raise InvalidBatch('La raiz JSON debe contener el arreglo Resultado')
    rows = doc['Resultado']
    bvl_bulletin = _bvl_metadata(doc)
    currencies = Counter()
    if not rows:
        raise InvalidBatch('Resultado vacio')
    seen = {}
    duplicate_exact = 0
    dates = []
    for index, row in enumerate(rows, 1):
        if not isinstance(row, dict):
            raise InvalidBatch(f'Registro {index}: se esperaba objeto')
        missing = [c for c in EXPECTED if c not in row]
        if missing:
            raise InvalidBatch(f'Registro {index}: faltan columnas {missing}')
        day = _day(row['FechaCotizacion'])
        val = row['Valor']
        if not isinstance(val, str) or not val.strip():
            raise InvalidBatch(f'Registro {index}: Valor vacio o invalido')
        if bvl_bulletin is not None:
            currencies[_check_bvl_row(row, index, bvl_bulletin)] += 1
        # Las claves deben coincidir con las de Silver: fecha_cotizacion + valor.
        key = (day, val.strip())
        # FechaRegistro y los demás campos son parte del contenido; no elegimos
        # entre versiones discrepantes de la misma clave de negocio.
        canonical_row = json.dumps(row, sort_keys=True, ensure_ascii=False,
                                   separators=(',', ':'), allow_nan=False)
        previous = seen.get(key)
        if previous is not None:
            if previous != canonical_row:
                raise InvalidBatch(
                    f'Registro {index}: conflicto de contenido para fecha+valor {key}'
                )
            duplicate_exact += 1
        else:
            seen[key] = canonical_row
        dates.append(day)
    source = 'bvl/cotizaciones' if bvl_bulletin is not None else 'smv/cotizaciones'
    return {
        'estado': 'PREVALIDADO_NO_INGESTADO',
        'fuente': source,
        'archivo': Path(filename).name,
        'sha256': sha,
        'preflight_id': f'{source.replace("/", "-")}-{sha[:16]}',
        'registros_recibidos': len(rows),
        'claves_unicas_en_lote': len(seen),
        'duplicados_identicos_en_lote': duplicate_exact,
        'fecha_min': min(dates),
        'fecha_max': max(dates),
        'clave_negocio': ['fecha_cotizacion', 'valor'],
        'monedas_bvl': dict(currencies) if bvl_bulletin is not None else None,
        'campos_derivados': ['Descripcion', 'FechaRegistro'] if bvl_bulletin is not None else [],
        'advertencia': 'No compara contra Silver publicado ni genera run_id oficial.',
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('archivo', type=Path)
    args = parser.parse_args()
    try:
        with args.archivo.open('rb') as handle:
            payload = handle.read(MAX_BYTES + 1)
        result = validate_bytes(payload, args.archivo.name)
        print(json.dumps(result, indent=2, ensure_ascii=False))
    except (OSError, InvalidBatch) as exc:
        print(json.dumps({'estado': 'RECHAZADO', 'motivo': str(exc)},
                         ensure_ascii=False))
        raise SystemExit(1)


if __name__ == '__main__':
    main()
