"""Empaqueta en ml_web/ las predicciones ML locales (no publicadas) para la imagen de bvl-web.

    python ops/web/preparar_ml_web.py [--origen outputs/tmp/ml_gold_real]

Copia la corrida indicada en el manifiesto (SQLite de predicciones, evaluacion y copia de Gold usada)
y reescribe el manifiesto con rutas del contenedor (/app/ml_web/...). La web las muestra con la marca
"ML LOCAL · NO PUBLICADO" hasta que el job oficial (Dataproc + Quality) publique en gold_analytics.ml_*.
"""
import argparse
import json
import shutil
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[2]
DESTINO = RAIZ / 'ml_web'
CONTENEDOR = '/app/ml_web'


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--origen', default='outputs/tmp/ml_gold_real')
    a = ap.parse_args()
    origen = RAIZ / a.origen
    man = json.loads((origen / 'manifiesto.json').read_text(encoding='utf-8'))
    db, ev, gold = Path(man['db']), Path(man['evaluacion']), Path(man['gold_dir'])
    for p in (db, ev, gold):
        assert p.exists(), f'No existe {p}'
    if DESTINO.exists():
        shutil.rmtree(DESTINO)
    (DESTINO / 'gold').mkdir(parents=True)
    shutil.copy2(db, DESTINO / 'riesgo.sqlite')
    shutil.copy2(ev, DESTINO / 'evaluacion.json')
    for f in gold.iterdir():
        if f.is_file():
            shutil.copy2(f, DESTINO / 'gold' / f.name)
    man.update(db=f'{CONTENEDOR}/riesgo.sqlite', evaluacion=f'{CONTENEDOR}/evaluacion.json',
               gold_dir=f'{CONTENEDOR}/gold', modelo_uri=None, empaquetado_para='bvl-web (Cloud Run)')
    (DESTINO / 'manifiesto.json').write_text(json.dumps(man, indent=2, ensure_ascii=False) + '\n', encoding='utf-8')
    total = sum(f.stat().st_size for f in DESTINO.rglob('*') if f.is_file())
    print(f'ml_web listo: run_id {man["run_id"]} · modelo {man["modelo_version"]} · Gold {man["version_gold"]} · {total/1e6:.1f} MB')


if __name__ == '__main__':
    main()
