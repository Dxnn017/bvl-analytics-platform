#!/usr/bin/env python3
"""Construye artefactos F8 offline (sin GCP, trust ni autorizaciones).

Se ejecuta DESPUES del commit definitivo. Quality acredita las URI, generaciones
SHA de GCS y genera el manifest oficial del release por separado.
"""
from __future__ import annotations
import hashlib
import json
import subprocess
from pathlib import Path
from zipfile import ZipFile, ZIP_DEFLATED, ZipInfo

ROOT = Path(__file__).resolve().parents[1]
MAIN = ROOT / 'scripts/processing/cotizaciones_incremental_desde_bronze.py'
MODULES = [
    'cotizaciones_gcs_f8_io.py',
    'f8_cotizaciones_resultado_gcs.py',
    'f8_cotizaciones_preclaim_candidato.py',
    'f8_cotizaciones_workflows_contrato.py',
    'f8_quality_verifier.py',
    'f8_silver_provenance_v2.py',
]
OUT = Path.home() / 'Descargas/BVL_F8_RELEASE_LOCAL'


def sh(*args):
    return subprocess.check_output(args, cwd=ROOT, text=True).strip()


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def main():
    if sh('git','branch','--show-current') != 'pipeline-daniela':
        raise SystemExit('RAMA_INVALIDA')
    if sh('git','status','--porcelain'):
        raise SystemExit('REPOSITORIO_CON_CAMBIOS: realizar commit primero')
    archive = OUT.parent / 'BVL_F8_RELEASE_LOCAL.zip'
    if OUT.exists() or archive.exists():
        raise SystemExit('DESTINO_YA_EXISTE: conservar el release anterior y elegir otro destino')
    OUT.mkdir(parents=True)
    commit = sh('git','rev-parse','HEAD')
    main_bytes = MAIN.read_bytes()
    (OUT/MAIN.name).write_bytes(main_bytes)
    deps_zip = OUT / 'f8_cotizaciones_deps.zip'
    with ZipFile(deps_zip,'w',ZIP_DEFLATED) as z:
        for name in MODULES:
            raw=(ROOT/'scripts/processing'/name).read_bytes()
            info=ZipInfo(name, date_time=(1980,1,1,0,0,0))
            info.compress_type=ZIP_DEFLATED
            z.writestr(info,raw)
    for filename in ('requirements-f8-dataproc22.txt','Dockerfile.f8'):
        (OUT/filename).write_bytes((ROOT/'tools'/filename).read_bytes())
    manifest={
      'schema_version':'BVL-F8-LOCAL-RELEASE-ASSETS-v1',
      'status':'CANDIDATO_SIN_AUTORIZACION',
      'project':'bvl-analytics-2026',
      'region':'southamerica-west1',
      'source_commit':commit,
      'dataset':'smv/cotizaciones',
      'py_files_members':MODULES,
      'trust_quality_included':False,
      'publication_allowed':False,
      'assets':{x.name:{'sha256':sha(x.read_bytes()),'size_bytes':x.stat().st_size}
                for x in sorted(OUT.iterdir()) if x.is_file()},
    }
    (OUT/'release_assets_local.json').write_text(
      json.dumps(manifest,indent=2,sort_keys=True,ensure_ascii=False)+'\n',encoding='utf-8')
    with ZipFile(archive,'w',ZIP_DEFLATED) as z:
        for item in sorted(OUT.iterdir()):
            if item.is_file():
                z.write(item, item.name)
    print('RELEASE_LOCAL_CANDIDATO_OK')
    print('COMMIT:',commit)
    print('CARPETA:', OUT)
    print('PAQUETE:', archive)
    print('ENTRYPOINT_SHA256:',manifest['assets'][MAIN.name]['sha256'])
    print('PYFILES_SHA256:',manifest['assets'][deps_zip.name]['sha256'])
    print('SIN GCP / SIN TRUST RATIFICADO / SIN PUBLICACION')

if __name__=='__main__':
    main()
