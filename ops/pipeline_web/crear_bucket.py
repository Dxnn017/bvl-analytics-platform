"""Crea el bucket donde bvl-web guarda los lotes cargados (persistencia del pipeline web).

Lo ejecuta una PERSONA con su cuenta (ADC), no la app:
    python ops/pipeline_web/crear_bucket.py            # plan, sin cambios
    python ops/pipeline_web/crear_bucket.py --aplicar

Pasos:
1. Si tu cuenta no puede crear buckets, se asigna TEMPORALMENTE roles/storage.admin en el proyecto
   (requiere resourcemanager.projects.setIamPolicy).
2. Crea gs://bvl-analytics-2026-pipeline-web (southamerica-west1, acceso uniforme, sin acceso público,
   versionado con máximo 5 versiones antiguas).
3. Da a sa-bvl-app roles/storage.objectAdmin SOLO sobre ese bucket.
4. Retira el rol temporal del paso 1 (siempre, aunque algo falle).
Evidencia antes/después en docs/evidencias/web_unificada/.
"""
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

import google.auth
import requests
from google.auth.transport.requests import Request

P = 'bvl-analytics-2026'
B = 'bvl-analytics-2026-pipeline-web'
SA = 'serviceAccount:sa-bvl-app@bvl-analytics-2026.iam.gserviceaccount.com'
CRM = f'https://cloudresourcemanager.googleapis.com/v1/projects/{P}'
GCS = 'https://storage.googleapis.com/storage/v1'
EVID = Path(__file__).resolve().parents[2] / 'docs/evidencias/web_unificada'


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--aplicar', action='store_true')
    a = ap.parse_args()
    cred, _ = google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platform'])
    cred.refresh(Request())
    h = {'Authorization': 'Bearer ' + cred.token}
    yo = requests.get('https://www.googleapis.com/oauth2/v3/tokeninfo', params={'access_token': cred.token}, timeout=30).json().get('email')
    miembro = f'user:{yo}'
    existe = requests.get(f'{GCS}/b/{B}', headers=h, timeout=30).status_code == 200
    puede = 'storage.buckets.create' in requests.post(f'{CRM}:testIamPermissions', headers=h, timeout=30,
                                                      json={'permissions': ['storage.buckets.create']}).json().get('permissions', [])
    print(json.dumps(dict(cuenta=yo, bucket=B, existe=existe, puede_crear=puede, cuenta_app=SA), indent=2))
    if not a.aplicar:
        print('PLAN (sin cambios). Use --aplicar.')
        return
    EVID.mkdir(parents=True, exist_ok=True)
    sello = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    temporal = False
    try:
        if not existe and not puede:
            pol = requests.post(f'{CRM}:getIamPolicy', headers=h, timeout=30, json={'options': {'requestedPolicyVersion': 3}}).json()
            (EVID / f'iam_proyecto_antes_{sello}.json').write_text(json.dumps(pol, indent=2), encoding='utf-8')
            pol['bindings'].append({'role': 'roles/storage.admin', 'members': [miembro]})
            r = requests.post(f'{CRM}:setIamPolicy', headers=h, timeout=30, json={'policy': pol})
            r.raise_for_status()
            temporal = True
            print('rol temporal roles/storage.admin asignado a', yo)
            cred.refresh(Request())
            h = {'Authorization': 'Bearer ' + cred.token}
        if not existe:
            cuerpo = {'name': B, 'location': 'SOUTHAMERICA-WEST1', 'storageClass': 'STANDARD',
                      'iamConfiguration': {'uniformBucketLevelAccess': {'enabled': True}, 'publicAccessPrevention': 'enforced'},
                      'versioning': {'enabled': True}, 'labels': {'componente': 'pipeline-web'},
                      'lifecycle': {'rule': [{'action': {'type': 'Delete'}, 'condition': {'isLive': False, 'numNewerVersions': 5}}]}}
            for intento in range(6):          # la propagación del rol temporal puede tardar unos segundos
                r = requests.post(f'{GCS}/b?project={P}', headers=h, json=cuerpo, timeout=30)
                if r.status_code != 403:
                    break
                import time
                time.sleep(10)
            print('crear bucket', r.status_code)
            r.raise_for_status()
        pol = requests.get(f'{GCS}/b/{B}/iam', headers=h, timeout=30).json()
        if not any(b['role'] == 'roles/storage.objectAdmin' and SA in b['members'] for b in pol.get('bindings', [])):
            pol.setdefault('bindings', []).append({'role': 'roles/storage.objectAdmin', 'members': [SA]})
            r = requests.put(f'{GCS}/b/{B}/iam', headers=h, json=pol, timeout=30)
            print('acceso sa-bvl-app', r.status_code)
            r.raise_for_status()
        final = requests.get(f'{GCS}/b/{B}/iam', headers=h, timeout=30).json()
        (EVID / f'bucket_iam_{sello}.json').write_text(json.dumps(final, indent=2), encoding='utf-8')
        print('LISTO:', f'gs://{B}', '→ redesplegar con --bucket', B)
    finally:
        if temporal:
            pol = requests.post(f'{CRM}:getIamPolicy', headers=h, timeout=30, json={'options': {'requestedPolicyVersion': 3}}).json()
            for b in pol['bindings']:
                if b['role'] == 'roles/storage.admin' and 'condition' not in b:
                    b['members'] = [m for m in b['members'] if m != miembro]
            pol['bindings'] = [b for b in pol['bindings'] if b['members']]
            r = requests.post(f'{CRM}:setIamPolicy', headers=h, timeout=30, json={'policy': pol})
            print('rol temporal retirado', r.status_code)
            (EVID / f'iam_proyecto_despues_{sello}.json').write_text(json.dumps(pol, indent=2), encoding='utf-8')


if __name__ == '__main__':
    main()
