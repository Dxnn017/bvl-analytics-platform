"""Verifica (solo lectura) el cierre de la recuperacion BigQuery 02 y deja la evidencia para Quality.

    python ops/recuperacion_bigquery_02/verificar_cierre.py <execution_name>
"""
import hashlib
import json
import sys
from pathlib import Path

import google.auth
import requests
from google.auth.transport.requests import Request
from google.cloud import bigquery, storage

P, R = 'bvl-analytics-2026', 'southamerica-west1'
RUN = 'bvl-cotizaciones-20261127-caaf78e014-20261129T070055Z'
ATT = 'gold-t22-20261129T220000Z'
AUD = f'audit/gold/run_id={RUN}/attempt_id={ATT}/'
IDS = {
    'load': 'bvl_t21_load_ef5f0a905203bcebee71ca21165696d46b44250c47d53eb6971b10bf5375b1cd',
    'precheck': 'bvl_t21_precheck_c9c041fd0d6cc63dd2fb533f40eaf985c4800cef0942000e62d1a33330c0c035',
    'merge': 'bvl_t21_merge_38d2fbcb96b900a78b4b3df570f86d489969440642cb68186391a3d18e7ed58b',
    'reconcile': 'bvl_t21_reconcile_c0ab3a2669b7aa6896e7a035b88f3124c7a1b477c72c44f9431a060cadee8c00',
    'verify_commit': 'bvl_t21_verify_commit_94ea197dbf5bd148ce75ca082c51d993984a33853bc9086baaefd76483b017b2'}
COUNTS = {'mercado_valor_diario': 83186, 'actividad_sab_diaria': 21911, 'empresa_trimestre': 5158}
SALIDA = Path(__file__).resolve().parents[2] / 'docs/evidencias/recuperacion_bigquery_02/cierre'


def main():
    execution = sys.argv[1]
    cred, _ = google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platform'])
    cred.refresh(Request())
    ex = requests.get('https://run.googleapis.com/v2/' + execution,
                      headers={'Authorization': 'Bearer ' + cred.token}, timeout=60).json()
    SALIDA.mkdir(parents=True, exist_ok=True)
    c = storage.Client(project=P).bucket('bvl26-control-7f3a9c')
    recibos = {}
    for nombre, ruta in (('recuperacion_02', AUD + 'recoveries/bigquery/02/receipt.json'),
                         ('estandar', AUD + 'remote_jobs/bigquery/receipt.json'),
                         ('error_02', AUD + 'recoveries/bigquery/02/error.json'),
                         ('claim_02', AUD + 'recoveries/bigquery/02/claim.json'),
                         ('claim_original', AUD + 'remote_jobs/bigquery/claim.json')):
        b = c.blob(ruta)
        if not b.exists():
            recibos[nombre] = None
            continue
        b.reload()
        raw = b.download_as_bytes(if_generation_match=b.generation)
        recibos[nombre] = {'uri': f'gs://{c.name}/{ruta}', 'generation': str(b.generation),
                           'sha256': hashlib.sha256(raw).hexdigest(), 'size_bytes': len(raw)}
        (SALIDA / (nombre + '.json')).write_bytes(raw)
    bq = bigquery.Client(project=P, location=R)
    jobs = {}
    for op, jid in IDS.items():
        try:
            j = bq.get_job(jid)
            jobs[op] = {'job_id': jid, 'state': j.state, 'error': j.error_result,
                        'creado': j.created.isoformat(), 'terminado': j.ended and j.ended.isoformat(),
                        'cuenta': j.user_email}
        except Exception as e:
            jobs[op] = {'job_id': jid, 'error': type(e).__name__ + ': ' + str(e)[:200]}
    conteos = {}
    for t in COUNTS:
        v = bq.get_table(f'{P}.gold_analytics.{t}')
        conteos[t] = {'filas': v.num_rows, 'esperado': COUNTS[t], 'version_gold': v.labels.get('version_gold')}
    k = list(bq.query(f'SELECT COUNT(*) n, COUNT(DISTINCT TO_JSON_STRING(STRUCT(nemonico, fecha))) d '
                      f'FROM `{P}.gold_analytics.mercado_valor_diario`').result())[0]
    total = sum(x['filas'] for x in conteos.values())
    ok = (ex.get('succeededCount') == 1 and not ex.get('failedCount') and recibos['recuperacion_02'] and recibos['estandar']
          and not recibos['error_02'] and all(j.get('state') == 'DONE' and not j.get('error') for j in jobs.values())
          and all(x['filas'] == x['esperado'] for x in conteos.values()) and total == 110255 and k.n == k.d)
    ev = {'estado': 'BIGQUERY_RECUPERADO_Y_RECONCILIADO' if ok else 'REVISAR',
          'ejecucion': {'nombre': execution, 'inicio': ex.get('startTime'), 'fin': ex.get('completionTime'),
                        'exitosas': ex.get('succeededCount', 0), 'fallidas': ex.get('failedCount', 0)},
          'recibos': recibos, 'jobs': jobs, 'conteos': conteos, 'total': total,
          'mercado_claves': {'filas': k.n, 'distintas': k.d}}
    (SALIDA / 'evidencia_cierre.json').write_text(json.dumps(ev, indent=2, ensure_ascii=False) + '\n', encoding='utf-8')
    print(json.dumps(ev, indent=2, ensure_ascii=False))


if __name__ == '__main__':
    main()
