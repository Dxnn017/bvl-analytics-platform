"""Despliega la web con pipeline automático en Cloud Run: cargar archivo → pipeline → web.

Por defecto actualiza bvl-web (mismo link público de siempre); --servicio bvl-pipeline mantiene el servicio aparte.

    python -m backend.pipeline_web empaquetar ops/pipeline_web/base
    docker build -f Dockerfile.pipeline -t <registro>/bvl-pipeline:<tag> . && docker push ...
    python ops/pipeline_web/desplegar.py <imagen@sha256:...>                      # plan, sin cambios
    python ops/pipeline_web/desplegar.py <imagen@sha256:...> --aplicar --publico --bucket <bucket>  # crea o actualiza

El contenedor corre el orquestador local (landing → Bronze → Silver → Quality → Gold → Spark MLlib) sobre
una copia empaquetada de Gold oficial (BigQuery, solo lectura); no escribe en BigQuery.
Una sola instancia (los lotes se procesan en /tmp) con CPU siempre asignada, para que el pipeline siga
corriendo después de responder la subida. Con --bucket el estado se guarda en GCS tras cada lote y se
restaura al arrancar (backend.persistencia); sin bucket, al escalar a cero vuelve al Gold base.
Rollback de bvl-web: redesplegar la imagen anterior con ops/web/desplegar_web.py (ver docs/evidencias).
"""
import argparse
import json
import re
import time

import google.auth
import requests
from google.auth.transport.requests import Request

P, R = 'bvl-analytics-2026', 'southamerica-west1'
SA = 'sa-bvl-app@bvl-analytics-2026.iam.gserviceaccount.com'
BASE = f'https://run.googleapis.com/v2/projects/{P}/locations/{R}/services'
ENV = {'BVL_PIPELINE_BASE': '/app/pipeline_base', 'BVL_LOCAL_ROOT': '/tmp/pipeline_web'}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('imagen')
    ap.add_argument('--aplicar', action='store_true')
    ap.add_argument('--publico', action='store_true', help='acceso sin autenticacion desde internet')
    ap.add_argument('--servicio', default='bvl-web', choices=['bvl-web', 'bvl-pipeline'])
    ap.add_argument('--bucket', help='bucket GCS para guardar los lotes (sa-bvl-app con objectAdmin)')
    ap.add_argument('--epoca', default='1', help='cambiarla archiva en GCS los lotes guardados y arranca limpio')
    a = ap.parse_args()
    assert re.fullmatch(r'southamerica-west1-docker\.pkg\.dev/bvl-analytics-2026/bvl-app-images/bvl-pipeline@sha256:[0-9a-f]{64}',
                        a.imagen), 'Use la imagen bvl-pipeline del registro del proyecto fijada por digest'
    SERVICIO = a.servicio
    env = dict(ENV, BVL_PIPELINE_EPOCA=a.epoca, BVL_DESPLIEGUE=time.strftime('%Y%m%dT%H%M%SZ', time.gmtime()),
               **({'BVL_PIPELINE_BUCKET': a.bucket} if a.bucket else {}))
    cuerpo = {'ingress': 'INGRESS_TRAFFIC_ALL', 'labels': {'componente': 'pipeline-web'},
              'template': {'serviceAccount': SA, 'maxInstanceRequestConcurrency': 20, 'timeout': '300s',
                           'sessionAffinity': True,
                           'scaling': {'minInstanceCount': 0, 'maxInstanceCount': 1},
                           'containers': [{'image': a.imagen, 'ports': [{'containerPort': 8080}],
                                           'env': [{'name': k, 'value': v} for k, v in env.items()],
                                           'startupProbe': {'tcpSocket': {'port': 8080}, 'periodSeconds': 5,
                                                            'failureThreshold': 24},
                                           'resources': {'limits': {'cpu': '2', 'memory': '4Gi'}, 'cpuIdle': False,
                                                         'startupCpuBoost': True}}]}}
    # Asistente (Gemini): la clave sale de GEMINI_API_KEY o de .env.local (ignorado por git); nunca se imprime.
    import os
    from pathlib import Path
    clave = os.getenv('GEMINI_API_KEY', '').strip()
    local = Path(__file__).resolve().parents[2] / '.env.local'
    if not clave and local.is_file():
        clave = next((l.split('=', 1)[1].strip() for l in local.read_text(encoding='utf-8').splitlines()
                      if l.startswith('GEMINI_API_KEY=')), '')
    if clave:
        cuerpo['template']['containers'][0]['env'].append({'name': 'GEMINI_API_KEY', 'value': clave})
    print(json.dumps({'servicio': SERVICIO, 'cuenta': SA, 'imagen': a.imagen, 'env': env, 'publico': a.publico,
                      'asistente_gemini': bool(clave)}, indent=2))
    if not a.aplicar:
        print('PLAN (sin cambios). Use --aplicar.')
        return
    cred, _ = google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platform'])
    cred.refresh(Request())
    h = {'Authorization': 'Bearer ' + cred.token}
    existe = requests.get(f'{BASE}/{SERVICIO}', headers=h, timeout=60).status_code == 200
    r = (requests.patch(f'{BASE}/{SERVICIO}', headers=h, json=cuerpo, timeout=60) if existe
         else requests.post(f'{BASE}?serviceId={SERVICIO}', headers=h, json=cuerpo, timeout=60))
    print(r.status_code, r.json().get("name", "") if r.ok else r.text[:300])   # sin volcar el spec (contiene la clave)
    r.raise_for_status()
    op = r.json()['name']
    for _ in range(90):
        o = requests.get('https://run.googleapis.com/v2/' + op, headers=h, timeout=60).json()
        if o.get('done'):
            assert not o.get('error'), o.get('error')
            break
        time.sleep(5)
    s = requests.get(f'{BASE}/{SERVICIO}', headers=h, timeout=60).json()
    pol = requests.get(f'{BASE}/{SERVICIO}:getIamPolicy', headers=h, timeout=60).json()
    if a.publico and not any('allUsers' in b.get('members', []) for b in pol.get('bindings', [])):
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
    print('PIPELINE_DESPLEGADO', s.get('uri'), '| revision', s.get('latestReadyRevision', '').rsplit('/', 1)[-1])


if __name__ == '__main__':
    main()
