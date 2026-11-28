#!/usr/bin/env python3
"""Prevalidación local de JSON SMV cotizaciones; NO ingesta, NO modifica GCP.

Salida JSON legible por UI/backend. La autorización, run_id oficial, manifiesto y
la publicación corresponden al servicio de ingesta controlada, no a este script.
"""
import argparse
import hashlib
import json
from datetime import datetime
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
    return {
        'estado': 'PREVALIDADO_NO_INGESTADO',
        'fuente': 'smv/cotizaciones',
        'archivo': Path(filename).name,
        'sha256': sha,
        'preflight_id': f'smv-cotizaciones-{sha[:16]}',
        'registros_recibidos': len(rows),
        'claves_unicas_en_lote': len(seen),
        'duplicados_identicos_en_lote': duplicate_exact,
        'fecha_min': min(dates),
        'fecha_max': max(dates),
        'clave_negocio': ['fecha_cotizacion', 'valor'],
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
