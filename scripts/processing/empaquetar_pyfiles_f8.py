#!/usr/bin/env python3
"""Empaqueta dependencias Python F8 para revisión Quality, sin llamadas GCP.

No es release productivo, no contiene trust ratificado ni autoriza Dataproc.
Comprueba el inventario declarado en el contrato Workflows para evitar
olvidar la prevalidación BVL al reconstruir las dependencias del driver.
"""
from __future__ import annotations

import argparse
import ast
import hashlib
import json
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = ROOT / 'scripts/processing/f8_cotizaciones_workflows_contrato.py'
REQUIRED = frozenset({
    'scripts/ingestion/prevalidar_cotizaciones_lote.py',
    'scripts/processing/cotizaciones_gcs_f8_io.py',
    'scripts/processing/f8_cotizaciones_resultado_gcs.py',
    'scripts/processing/f8_cotizaciones_preclaim_candidato.py',
    'scripts/processing/f8_cotizaciones_workflows_contrato.py',
    'scripts/processing/f8_quality_verifier.py',
    'scripts/processing/f8_silver_provenance_v2.py',
    'scripts/processing/f8_silver_mixed_contract.py',
})


def from_workflow():
    tree = ast.parse(WORKFLOW.read_text(encoding='utf-8'))
    func = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == 'plan')
    for node in ast.walk(func):
        if not isinstance(node, ast.Dict):
            continue
        for key, value in zip(node.keys, node.values):
            if isinstance(key, ast.Constant) and key.value == 'py_files':
                files = ast.literal_eval(value)
                if not isinstance(files, list) or not all(type(f) is str for f in files):
                    raise ValueError('Inventario py_files no literal')
                return files
    raise ValueError('No se encontró py_files en Workflows')


def package(output: Path):
    declared = from_workflow()
    if len(set(declared)) != len(declared) or set(declared) != REQUIRED:
        raise ValueError('Inventario Workflows no coincide con dependencias F8 verificadas')
    contents = {}
    for rel in declared:
        path = ROOT / rel
        if not path.is_file() or path.is_symlink():
            raise FileNotFoundError(f'Dependencia F8 ausente o enlace: {rel}')
        name = path.name  # Dataproc driver importa estos módulos desde la raíz del zip
        if name in contents:
            raise ValueError(f'Módulo duplicado: {name}')
        contents[name] = path.read_bytes()
    if 'prevalidar_cotizaciones_lote.py' not in contents:
        raise ValueError('Falta prevalidación BVL/SMV en py-files')
    manifest = {
        'schema_version': 'BVL-F8-DATAPROC-PYFILES-CANDIDATO-v1',
        'estado': 'CANDIDATO_NO_AUTORIZA_EJECUCION',
        'publication_allowed': False,
        'modules': [
            {'module': name, 'source_path': next(f for f in declared if f.endswith('/'+name)),
             'size_bytes': len(raw), 'sha256': hashlib.sha256(raw).hexdigest()}
            for name, raw in sorted(contents.items())
        ],
    }
    data = json.dumps(manifest, sort_keys=True, indent=2, ensure_ascii=False).encode('utf-8') + b'\n'
    output = output.expanduser().resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    with ZipFile(output, 'w', compression=ZIP_DEFLATED) as z:
        for name, raw in sorted(contents.items()):
            info = ZipInfo(name, date_time=(2026, 11, 29, 0, 0, 0))
            info.compress_type = ZIP_DEFLATED
            info.external_attr = 0o100644 << 16
            z.writestr(info, raw)
        info = ZipInfo('PACKAGE_MANIFEST.json', date_time=(2026, 11, 29, 0, 0, 0))
        info.compress_type = ZIP_DEFLATED
        info.external_attr = 0o100644 << 16
        z.writestr(info, data)
    with ZipFile(output) as z:
        if z.testzip() is not None:
            raise ValueError('Fallo CRC de dependencias F8')
        for item in manifest['modules']:
            raw = z.read(item['module'])
            if hashlib.sha256(raw).hexdigest() != item['sha256']:
                raise ValueError('Hash de dependencia no coincide')
    return {'artifact': str(output), 'sha256': hashlib.sha256(output.read_bytes()).hexdigest(),
            'modules': len(contents), 'prevalidation_included': True}


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--output', type=Path, required=True)
    args = ap.parse_args()
    print(json.dumps(package(args.output), ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
