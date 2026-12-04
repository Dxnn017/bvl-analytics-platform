"""Despliega la web BVL (React + backend.api) en Cloud Run: privada, sa-bvl-app, solo lectura.

    python ops/web/desplegar_web.py <imagen@sha256:...>            # plan, sin cambios
    python ops/web/desplegar_web.py <imagen@sha256:...> --aplicar  # crea o actualiza el servicio

Por defecto privada. Con --publico concede roles/run.invoker a allUsers (web abierta en internet, solo lectura).
Con --ml-oficial la web lee solo gold_analytics.ml_* (sin BVL_ML_LOCAL); exige antes una corrida ML PUBLICADA.
ENABLE_FINAL_GOLD_WRITE=false e ingesta deshabilitada; corre en Cloud Run 24/7, independiente de cualquier PC.
"""
import argparse
import json
import re
import time

import google.auth
import requests
from google.auth.transport.requests import Request

P, R = 'bvl-analytics-2026', 'southamerica-west1'
SERVICIO = 'bvl-web'
SA = 'sa-bvl-app@bvl-analytics-2026.iam.gserviceaccount.com'
BASE = f'https://run.googleapis.com/v2/projects/{P}/locations/{R}/services'
ENV = {'BVL_ENV': 'gcp', 'BVL_LECTURAS': 'bigquery', 'ENABLE_FINAL_GOLD_WRITE': 'false', 'BVL_PRECALENTAR': '1', 'BVL_CACHE_TTL': '21600', 'BVL_INGESTA_DESHABILITADA': '1', 'BVL_ML_LOCAL': '/app/ml_web'}


def ml_publicado():
    """Solo lectura: corridas PUBLICADO y filas en las tablas oficiales ML."""
    from google.cloud import bigquery
    bq = bigquery.Client(project=P)
    q = (f"SELECT (SELECT COUNT(*) FROM `{P}.gold_analytics.ml_corridas_registro` WHERE estado='PUBLICADO') AS corridas, "
         f"(SELECT COUNT(*) FROM `{P}.gold_analytics.ml_predicciones_riesgo`) AS predicciones")
    fila = dict(list(bq.query(q, job_config=bigquery.QueryJobConfig(maximum_bytes_billed=10**8)).result())[0])
    return fila


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('imagen')
    ap.add_argument('--aplicar', action='store_true')
    ap.add_argument('--publico', action='store_true', help='acceso sin autenticacion desde internet')
    ap.add_argument('--ml-oficial', action='store_true', help='sin predicciones locales: solo gold_analytics.ml_*')
    a = ap.parse_args()
    env = dict(ENV)
    if a.ml_oficial:
        env.pop('BVL_ML_LOCAL')
        fila = ml_publicado()
        print('ML oficial en BigQuery:', fila)
        assert fila['corridas'] >= 1 and fila['predicciones'] > 0, 'ML aun no publicado oficialmente: no se retira la evaluacion'
    assert re.fullmatch(r'southamerica-west1-docker\.pkg\.dev/bvl-analytics-2026/bvl-app-images/[a-z0-9-]+@sha256:[0-9a-f]{64}',
                        a.imagen), 'Use la imagen del registro del proyecto fijada por digest'
    cuerpo = {'ingress': 'INGRESS_TRAFFIC_ALL', 'labels': {'fase': 'f8', 'componente': 'web'},
              'template': {'serviceAccount': SA, 'maxInstanceRequestConcurrency': 40, 'timeout': '120s',
                           'scaling': {'minInstanceCount': 0, 'maxInstanceCount': 2},
                           'containers': [{'image': a.imagen, 'ports': [{'containerPort': 8080}],
                                           'env': [{'name': k, 'value': v} for k, v in env.items()],
                                           'resources': {'limits': {'cpu': '1', 'memory': '1Gi'}, 'startupCpuBoost': True}}]}}
    print(json.dumps({'servicio': SERVICIO, 'cuenta': SA, 'imagen': a.imagen, 'env': env, 'publico': a.publico}, indent=2))
    if not a.aplicar:
        print('PLAN (sin cambios). Use --aplicar.')
        return
    cred, _ = google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platform'])
    cred.refresh(Request())
    h = {'Authorization': 'Bearer ' + cred.token}
    existe = requests.get(f'{BASE}/{SERVICIO}', headers=h, timeout=60).status_code == 200
    r = (requests.patch(f'{BASE}/{SERVICIO}', headers=h, json=cuerpo, timeout=60) if existe
         else requests.post(f'{BASE}?serviceId={SERVICIO}', headers=h, json=cuerpo, timeout=60))
    print(r.status_code, r.text[:500])
    r.raise_for_status()
    op = r.json()['name']
    for _ in range(60):
        o = requests.get('https://run.googleapis.com/v2/' + op, headers=h, timeout=60).json()
        if o.get('done'):
            assert not o.get('error'), o.get('error')
            break
        time.sleep(5)
    s = requests.get(f'{BASE}/{SERVICIO}', headers=h, timeout=60).json()
    pol = requests.get(f'{BASE}/{SERVICIO}:getIamPolicy', headers=h, timeout=60).json()
    if a.publico:
        binds = [b for b in pol.get('bindings', []) if b.get('role') != 'roles/run.invoker'] + [
            {'role': 'roles/run.invoker', 'members': sorted({*next((b['members'] for b in pol.get('bindings', [])
                                                                    if b.get('role') == 'roles/run.invoker'), []), 'allUsers'})}]
        r = requests.post(f'{BASE}/{SERVICIO}:setIamPolicy', headers=h, timeout=60,
                          json={'policy': {'bindings': binds, **({'etag': pol['etag']} if pol.get('etag') else {})}})
        print('setIamPolicy', r.status_code, r.text[:300])
        r.raise_for_status()
        pol = requests.get(f'{BASE}/{SERVICIO}:getIamPolicy', headers=h, timeout=60).json()
    publico = any('allUsers' in b.get('members', []) for b in pol.get('bindings', []))
    assert publico == a.publico, 'Acceso publico distinto del solicitado'
    print('WEB_DESPLEGADA', s.get('uri'), '| revision', s.get('latestReadyRevision', '').rsplit('/', 1)[-1])


if __name__ == '__main__':
    main()
