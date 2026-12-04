"""Crea (no ejecuta) el Cloud Run Job de la recuperacion BigQuery 02, igual que recuperacion-01.

    python ops/recuperacion_bigquery_02/desplegar_job.py            # muestra el plan, no cambia nada
    python ops/recuperacion_bigquery_02/desplegar_job.py --aplicar  # crea el job

Requiere: autorizacion de recuperacion 02 y autorizacion operativa renovada ya firmadas y subidas por
Quality, y `iam.serviceAccounts.actAs` sobre sa-bvl-bigquery. Fija las referencias por generacion,
comprueba que la autorizacion firmada cita el SHA de este bootstrap y deja maxRetries=0.
La ejecucion se lanza aparte, solo cuando se coordine con Quality:
    gcloud run jobs execute bvl-f8-002-reconciliar-recuperacion-03 --region southamerica-west1 --wait
"""
import argparse
import hashlib
import json

from pathlib import Path

import requests
from google.cloud import storage

AQUI = Path(__file__).resolve().parent
P, R = 'bvl-analytics-2026', 'southamerica-west1'
JOB = 'bvl-f8-002-reconciliar-recuperacion-03'
IMAGEN = ('southamerica-west1-docker.pkg.dev/bvl-analytics-2026/bvl-dataproc-f8/gold-t22-executor'
          '@sha256:35a7f505d3b72639010fbb9f7785469d28c838079eadc5d27d428fc6978ed8fd')
SA = 'sa-bvl-bigquery@bvl-analytics-2026.iam.gserviceaccount.com'
RUN = 'bvl-cotizaciones-20261127-caaf78e014-20261129T070055Z'
ATT = 'gold-t22-20261129T220000Z'
AUTH = f'authorizations/recurrent/gold/mercado_valor_diario/run_id={RUN}/attempt_id={ATT}/'
REC = AUTH + 'cierre_productivo/recovery/reconciliar-03/'


def ref(bucket, nombre):
    b = bucket.blob(nombre)
    b.reload()
    raw = b.download_as_bytes(if_generation_match=b.generation)
    return {'uri': f'gs://{bucket.name}/{nombre}', 'generation': str(b.generation),
            'sha256': hashlib.sha256(raw).hexdigest(), 'size_bytes': len(raw)}, raw


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--aplicar', action='store_true')
    a = ap.parse_args()
    boot = (AQUI / 'bootstrap.py').read_text(encoding='utf-8')
    assert '\r' not in boot, 'bootstrap.py debe tener finales LF'
    control = storage.Client(project=P).bucket('bvl26-control-7f3a9c')
    rr, raw = ref(control, REC + 'recovery_authorization.json')
    sr, _ = ref(control, REC + 'recovery_authorization.sig')
    pem, _ = ref(control, AUTH + 'quality.pem')
    doc = json.loads(raw)
    assert doc['bootstrap_sha256'] == hashlib.sha256(boot.encode()).hexdigest(), 'La autorizacion no cita este bootstrap'
    env = {'BVL_RECOVERY_REF': rr, 'BVL_RECOVERY_SIG_REF': sr, 'BVL_PEM_REF': pem}
    cuerpo = {'template': {'taskCount': 1, 'parallelism': 1, 'template': {
        'serviceAccount': SA, 'maxRetries': 0, 'timeout': '1800s',
        'containers': [{'image': IMAGEN, 'command': ['python'], 'args': ['-c', boot],
                        'env': [{'name': k, 'value': json.dumps(v)} for k, v in env.items()],
                        'resources': {'limits': {'cpu': '1', 'memory': '1Gi'}}}]}},
        'labels': {'fase': 'f8', 'recuperacion': 'reconciliar-03'}}
    print(json.dumps({'job': JOB, 'imagen': IMAGEN, 'bootstrap_sha256': doc['bootstrap_sha256'],
                      'vigencia': [doc['not_before_utc'], doc['expires_at_utc']], **env}, indent=2))
    if not a.aplicar:
        print('PLAN (sin cambios). Usa --aplicar para crear el job.')
        return
    import google.auth
    from google.auth.transport.requests import Request
    cred, _ = google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platform'])
    cred.refresh(Request())
    token = cred.token
    r = requests.post(f'https://run.googleapis.com/v2/projects/{P}/locations/{R}/jobs?jobId={JOB}',
                      headers={'Authorization': 'Bearer ' + token}, json=cuerpo, timeout=60)
    print(r.status_code, r.text[:800])
    r.raise_for_status()


if __name__ == '__main__':
    main()
