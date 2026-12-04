"""Simulacion de solo lectura del Bloque 6 (ML) contra el estado real de GCP.

    python ops/cierre_ml_bloque6/simular_ml_real.py --fuente <export f74812e>

Carga reanudar_fase8_002_ml.py en modo simulacion con credenciales de lectura (ADC) y ejecuta sus funciones:
verificar_checkpoint() (Gold cerrado + ml_previo_ok), imagen_ml_publicada() y la especificacion del batch ML.
Sin firmas, escrituras, IAM ni jobs. Escribe docs/evidencias/cierre_ml_bloque6/simulacion_ml_real.json.
"""
import argparse
import hashlib
import importlib.util
import json
import os
import sys
from pathlib import Path

AQUI = Path(__file__).resolve().parent
RAIZ = AQUI.parents[1]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--fuente', required=True)
    a = ap.parse_args()
    os.environ['BVL_F8_SIMULAR'] = '1'
    import google.auth
    from google.auth.transport.requests import Request
    cred, _ = google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platform'])
    spec = importlib.util.spec_from_file_location('b6', AQUI / 'reanudar_fase8_002_ml.py')
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)

    def gc_lectura(*args):
        if tuple(map(str, args)) == ('auth', 'print-access-token'):
            cred.refresh(Request())
            return cred.token
        raise RuntimeError('gcloud no permitido en la simulacion de lectura: ' + ' '.join(map(str, args)))
    m._gc_real = gc_lectura
    fuente = Path(a.fuente).resolve()
    for n, h in m.SOURCES.items():
        assert hashlib.sha256((fuente / n).read_bytes()).hexdigest() == h, 'Fuente distinta de f74812e: ' + n
    for x in ['src/gold/bigquery/incremental', 'src/gold/bigquery/historico', 'src/gold/remote', 'src', '']:
        sys.path.insert(0, str(fuente / x))
    import ejecutor_bigquery_t21 as ids

    m.CTX = {'run_id': m.RUN5, 'attempt_id': m.ATT5, 'batch_id': m.BATCH5}
    m.AUTH = m.C + f'authorizations/recurrent/gold/mercado_valor_diario/run_id={m.RUN5}/attempt_id={m.ATT5}/cierre_productivo/'
    m.AUDIT = m.C + f'audit/gold/run_id={m.RUN5}/attempt_id={m.ATT5}/'
    _, pem = m.obj(m.AUTH.rsplit('cierre_productivo/', 1)[0] + 'quality.pem')
    assert m.sha(pem) == m.KEY_SHA
    m.KEY = m.serialization.load_pem_public_key(pem)

    est = m.verificar_checkpoint(ids)
    assert est['persistir'] == 'COMPLETA' and est['liberar'] == 'COMPLETA', est
    ev = est['persistir_evidencia']
    final = m.signedref(ev['result']['result'], ev['result']['signature'], m.KEY)
    assert final['status'] == 'PUBLISHED' and final['applied_gold_version'] == m.NEW5 and final['total_gold_rows'] == 110255
    m.imagen_ml_publicada()
    src = (AQUI / 'reanudar_fase8_002_ml.py').read_text(encoding='utf-8')
    assert "'containerImage':ML_IMAGE,'properties':props" in src and "'imagen_runtime_ml':ML_IMAGE}" in src
    salida = {
        'script': 'ops/cierre_ml_bloque6/reanudar_fase8_002_ml.py',
        'script_sha256': m.sha((AQUI / 'reanudar_fase8_002_ml.py').read_bytes()),
        'resultado': 'GOLD_CERRADO_VERIFICADO_ML_REANUDABLE',
        'estado': {'persistir': est['persistir'], 'liberar': est['liberar'], 'ml': 'SOLO_INTENTO_FALLIDO_SIN_RECLAMAR'},
        'resultado_oficial_gold': {'ref': ev['result']['result'], 'status': final['status'], 'version': final['applied_gold_version'],
                                   'total_gold_rows': final['total_gold_rows']},
        'recibo_liberacion': est['release_receipt'],
        'ml_fallido': {'attempt_id': m.ML_FALLIDO, 'batch': m.ML_FALLIDO_BATCH, 'causa': "ModuleNotFoundError: No module named 'numpy'"},
        'imagen_ml_nueva': m.ML_IMAGE, 'imagen_previa': m.DP_IMAGE,
    }
    d = RAIZ / 'docs/evidencias/cierre_ml_bloque6'
    d.mkdir(parents=True, exist_ok=True)
    (d / 'simulacion_ml_real.json').write_text(json.dumps(salida, indent=2, ensure_ascii=False) + '\n', encoding='utf-8')
    print(json.dumps(salida['estado']))
    print('SIMULACION_ML_REAL_OK')


if __name__ == '__main__':
    main()
