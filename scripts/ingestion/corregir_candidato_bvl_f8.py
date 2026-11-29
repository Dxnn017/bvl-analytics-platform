#!/usr/bin/env python3
"""Correctivo offline de un candidato BVL ya transformado: NO relee HTML ni opera GCP.

Ejemplo:
 python3 scripts/ingestion/corregir_candidato_bvl_f8.py \
   --json-original ~/Descargas/BVL_LOTE_NUEVO/bvl-cotizaciones-.../cotizaciones_bvl_20261127.json \
   --manifest-original ~/Descargas/BVL_LOTE_NUEVO/bvl-cotizaciones-.../manifest_bronze_candidato.json \
   --salida ~/Descargas/BVL_F8_CORRECTIVO_GENERADO
"""
from __future__ import annotations

import argparse
from collections import Counter
from decimal import Decimal, InvalidOperation
import hashlib
import json
from pathlib import Path

QUARANTINE = frozenset({'AENZAC1', 'CRECAPC1', 'GLORIAI1', 'ETFPERUD'})
MONEDAS = {'S/': 'PEN', 'US$': 'USD'}
JSON_FILENAME = 'cotizaciones_bvl_20261127.json'


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def dump(data: object) -> bytes:
    return (json.dumps(data, ensure_ascii=False, indent=2,
                       allow_nan=False) + '\n').encode('utf-8')


def dec(row, field):
    try:
        value = Decimal(str(row[field]))
        if not value.is_finite():
            raise ValueError(field)
        return value
    except (KeyError, InvalidOperation, ValueError, TypeError) as exc:
        raise ValueError(f'{row.get("Valor")}: {field} invalido') from exc


def correct(json_original: bytes, manifest_original: bytes, script_hash: str):
    original = json.loads(json_original)
    manifest = json.loads(manifest_original)
    assert isinstance(original, dict) and isinstance(original.get('Resultado'), list)
    assert isinstance(manifest, dict) and manifest.get('source') == 'bvl'
    assert manifest.get('dataset') == 'bvl/cotizaciones'
    assert manifest.get('status') == 'CANDIDATO' and manifest.get('validation_approved') is False
    assert manifest.get('quality_ratified') is False and manifest.get('published_gcs_uri') is None
    assert len(manifest.get('files', [])) == 1
    obj = manifest['files'][0]
    assert sha(json_original) == obj['sha256'] and len(json_original) == obj['size_bytes'], 'JSON origen alterado'
    assert manifest.get('file_count') == 1 and manifest.get('run_id') == original['MetadatosFuente']['run_id_candidato']
    assert original['MetadatosFuente'].get('origen_real') == 'BVL'
    assert len(original['Resultado']) == 60, 'Este correctivo solo corresponde al lote acreditado de 60'
    kept, quarantined, invalid_other = [], [], []
    for row in original['Resultado']:
        lo, hi = dec(row, 'Minima_Actual'), dec(row, 'Maxima_Actual')
        av = dec(row, 'Promedio_Actual')
        if lo > hi or not lo <= av <= hi:
            if row['Valor'] in QUARANTINE:
                quarantined.append({'valor': row['Valor'], 'motivo': 'promedio_fuera_de_minimo_maximo',
                                    'minimo': str(lo), 'maximo': str(hi), 'promedio': str(av),
                                    'registro_original_intacto': row})
            else:
                invalid_other.append(row['Valor'])
        else:
            if row['Valor'] in QUARANTINE:
                raise ValueError(f'Valor {row["Valor"]} ya no reproduce la observacion Quality')
            kept.append(row)
    if invalid_other or {r['valor'] for r in quarantined} != QUARANTINE or len(quarantined) != 4 or len(kept) != 56:
        raise ValueError('La cuarentena no reproduce exactamente los cuatro hallazgos Quality')
    assert len({(r['FechaCotizacion'][:10], r['Valor']) for r in kept}) == 56
    counts = Counter(MONEDAS[r['Moneda']] for r in kept)
    assert counts == {'PEN': 40, 'USD': 16}, 'Moneda no coincide con lote inspeccionado'
    revised = {'Resultado': kept, 'MetadatosFuente': original['MetadatosFuente'],
               'CorrectivoQuality': {'estado': 'CANDIDATO_NO_RATIFICADO',
                  'run_id': manifest['run_id'], 'json_antes_sha256': sha(json_original),
                  'registros_cuarentena': 4, 'registro_original_conservado_en': 'cuarentena_4_valores.json',
                  'campos_derivados': ['Descripcion', 'FechaRegistro'],
                  'monedas_en_registros': dict(counts)}}
    raw = dump(revised)
    assert revised['MetadatosFuente'] == original['MetadatosFuente']
    fixed_manifest = json.loads(manifest_original)
    fixed_manifest['files'][0]['size_bytes'] = len(raw)
    fixed_manifest['files'][0]['sha256'] = sha(raw)
    fixed_manifest['files'][0]['record_count'] = len(kept)
    fixed_manifest['total_size_bytes'] = len(raw)
    fixed_manifest['transformacion']['correctivo_script'] = 'scripts/ingestion/corregir_candidato_bvl_f8.py'
    fixed_manifest['transformacion']['correctivo_script_sha256'] = script_hash
    fixed_manifest['transformacion']['json_original_sha256'] = sha(json_original)
    fixed_manifest['transformacion']['cuarentena'] = 'cuarentena_4_valores.json'
    fixed_manifest['transformacion']['reporte_correctivo'] = 'reporte_correctivo.json'
    fixed_manifest['monedas_activas'] = dict(counts)
    fixed_manifest['registros_cuarentena'] = 4
    fixed_manifest['nota'] = 'Correctivo candidato sin firma. NO autoriza GCS, current.json ni Dataproc.'
    quarantine_json = {'run_id': manifest['run_id'], 'status': 'CUARENTENA_NO_PUBLICAR',
                       'origen_real': 'BVL', 'registros': quarantined}
    report = {'run_id': manifest['run_id'], 'estado': 'CORRECTIVO_CANDIDATO_NO_APROBADO',
              'fuente': 'bvl/cotizaciones', 'origen_documento_inmutable_sha256':
              original['MetadatosFuente']['sha256_html_original'],
              'json_original_sha256': sha(json_original), 'json_corregido_sha256': sha(raw),
              'registros_originales': 60, 'registros_activos': len(kept),
              'registros_cuarentena': 4, 'registros_excluidos_previamente': 714,
              'exclusiones_previamente_acreditadas_no_reprocesadas': True,
              'monedas_activas': dict(counts), 'monedas_cuarentena':
              dict(Counter(MONEDAS[r['registro_original_intacto']['Moneda']] for r in quarantined)),
              'valores_cuarentena': sorted(QUARANTINE),
              'campos_derivados': ['Descripcion', 'FechaRegistro'],
              'silver_historico_contrastado': False, 'cloud_unauthorized': True,
              'calculo': 'Decimal(min,max,promedio), exclusivamente sobre los 60 registros ya transformados'}
    return {JSON_FILENAME: raw,
            'manifest_bronze_candidato.json': dump(fixed_manifest),
            'cuarentena_4_valores.json': dump(quarantine_json),
            'reporte_correctivo.json': dump(report)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--json-original', type=Path, required=True)
    parser.add_argument('--manifest-original', type=Path, required=True)
    parser.add_argument('--salida', type=Path, required=True)
    a = parser.parse_args()
    target = a.salida.expanduser()
    if target.exists():
        parser.error(f'La salida ya existe y no se puede sobrescribir: {target}')
    script_sha = sha(Path(__file__).read_bytes())
    results = correct(a.json_original.expanduser().read_bytes(),
                      a.manifest_original.expanduser().read_bytes(), script_sha)
    target.mkdir(parents=True, exist_ok=False)
    for filename, data in results.items():
        (target / filename).write_bytes(data)
    print('run_id:', json.loads(results['reporte_correctivo.json'])['run_id'])
    print('registros_activos: 56; cuarentena: 4; moneda: PEN=40, USD=16')
    print('sin cloud ni retransformación del HTML; salida:', target)


if __name__ == '__main__':
    main()
