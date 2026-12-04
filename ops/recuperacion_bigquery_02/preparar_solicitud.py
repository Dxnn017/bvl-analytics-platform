"""Prepara (sin escribir en GCP) el alcance de la recuperacion BigQuery 02 para la firma de Quality.

    python ops/recuperacion_bigquery_02/preparar_solicitud.py --fuente <export LF de f74812e> \
        --desde 2026-11-30T15:00:00Z --hasta 2026-11-30T21:00:00Z

`--fuente` es `git -c core.autocrlf=false archive f74812e src docs/bigquery` extraido, con
`.bvl-release-commit`. Solo lee GCS/BigQuery con la cuenta local. Verifica firmas historicas con la
clave publica de Quality, recalcula configuraciones/contexto con el ejecutor original y comprueba el
estado remoto. Escribe en outputs/recuperacion_bigquery_02/ los dos documentos SIN FIRMAR:

- bigquery_authorization_renovada.json : copia exacta de la autorizacion operativa original, salvo
  vigencia y authorization_id.
- recovery_authorization.json : alcance de la recuperacion 02 (solo RECONCILE y VERIFY_COMMIT).

Quality debe firmar los bytes exactos de cada archivo (ECDSA P-256 / SHA-256, DER) y subirlos con su
.sig a RUTA_FIRMAS. No se reserializa nada.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

AQUI = Path(__file__).resolve().parent
RAIZ = AQUI.parents[1]
sys.path.insert(0, str(AQUI))
import bootstrap as B  # noqa: E402

RUN = 'bvl-cotizaciones-20261127-caaf78e014-20261129T070055Z'
ATT = 'gold-t22-20261129T220000Z'
AUTH = f'gs://bvl26-control-7f3a9c/authorizations/recurrent/gold/mercado_valor_diario/run_id={RUN}/attempt_id={ATT}/'
AUD = f'gs://bvl26-control-7f3a9c/audit/gold/run_id={RUN}/attempt_id={ATT}/'
RUTA_FIRMAS = AUTH + 'cierre_productivo/recovery/bigquery-02/'
REC01 = AUTH + 'cierre_productivo/recovery/bigquery-01/recovery_authorization.json'


def utc(s):
    d = datetime.fromisoformat(s.replace('Z', '+00:00'))
    if d.utcoffset() is None or d.utcoffset().total_seconds():
        raise SystemExit('Fecha no UTC: ' + s)
    return d.strftime('%Y-%m-%dT%H:%M:%SZ')


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--fuente', required=True)
    ap.add_argument('--desde', required=True)
    ap.add_argument('--hasta', required=True)
    a = ap.parse_args()
    desde, hasta = utc(a.desde), utc(a.hasta)
    if not desde < hasta:
        raise SystemExit('Vigencia invalida')
    fuente = Path(a.fuente).resolve()
    # Mismo PYTHONPATH que src/gold/remote/Dockerfile de f74812e.
    for d in reversed(('src/gold/remote', 'src/gold/bigquery/incremental', 'src/gold/bigquery/historico', 'src', '.')):
        sys.path.insert(0, str(fuente / d))

    from google.cloud import bigquery, storage
    from google.api_core.exceptions import NotFound
    from autorizacion_bigquery_t21 import validar_firma
    import ejecutor_bigquery_operativo_t22 as operative
    import ejecutor_bigquery_t21 as ids

    gcs = storage.Client(project=B.P)

    def blob(u):
        b, n = u[5:].split('/', 1)
        return gcs.bucket(b).blob(n)

    def ref_actual(u):
        b = blob(u)
        b.reload()
        raw = b.download_as_bytes(if_generation_match=b.generation)
        return {'uri': u, 'generation': str(b.generation), 'sha256': B.sha(raw), 'size_bytes': len(raw)}, raw

    def read(ref):
        b = blob(ref['uri'])
        raw = b.download_as_bytes(if_generation_match=int(ref['generation']))
        B.need(B.sha(raw) == ref['sha256'] and len(raw) == ref['size_bytes'], 'Referencia distinta: ' + ref['uri'])
        return raw

    # Codigo del ejecutor: commit y fuentes firmadas en la recuperacion 01.
    B.need(operative.commit_actual() == B.GOLD, 'Fuente no es f74812e')
    rec01_ref, rec01_raw = ref_actual(REC01)
    rec01 = json.loads(rec01_raw)
    pem = ref_actual(AUTH + 'quality.pem')[1]
    B.need(B.sha(pem) == B.PEM_SHA, 'Clave Quality distinta')
    sig01 = blob(REC01[:-5] + '.sig').download_as_bytes()
    B.need(validar_firma(rec01_raw, sig01, pem) == rec01, 'Firma de recuperacion 01 invalida')
    fuentes = {n: B.sha((fuente / n).read_bytes()) for n in rec01['source_hashes']}
    B.need(fuentes == rec01['source_hashes'], 'Fuentes distintas de las firmadas en recuperacion 01')

    # Entrada historica, autorizacion operativa original y configuraciones.
    stage = validar_firma(read(rec01['original_input']), read(rec01['original_input_signature']), pem)
    files = {k: read(r) for k, r in stage['files'].items()}
    datos = json.loads(files['datos'])
    p = datos['parametros']
    context, _, configs = operative.preparar(datos, B.GOLD)
    B.need(B.sha(B.enc(configs)) == rec01['configs_sha256'] and B.sha(B.enc(context)) == rec01['context_sha256'],
           'Configuraciones o contexto distintos de recuperacion 01')
    bqa_original = validar_firma(files['autorizacion'], files['firma'], pem)
    expected = {op: ids.job_id(p, op) for op in B.OPS}
    B.need(expected == rec01['job_ids'], 'IDs distintos')

    # Estado remoto.
    bq = bigquery.Client(project=B.P, location=B.R)
    jobs = {}
    for op in B.OPS:
        try:
            j = bq.get_job(expected[op])
        except NotFound:
            jobs[op] = None
            continue
        st = j._properties['status']
        jobs[op] = {'job_id': j.job_id, 'state': st['state'], 'error': st.get('errorResult'),
                    'creation_time': j.created.isoformat(), 'end_time': j.ended and j.ended.isoformat(),
                    'user_email': j.user_email,
                    'statement_type': j._properties.get('statistics', {}).get('query', {}).get('statementType')}
    for op in B.RECUPERADAS:
        B.need(jobs[op] and jobs[op]['state'] == 'DONE' and not jobs[op]['error'], 'Job no terminado: ' + op)
    for op in B.NUEVAS:
        B.need(jobs[op] is None, 'Ya existe ' + op)
    conteos = {}
    for t, n in B.COUNTS.items():
        v = bq.get_table(f'{B.P}.gold_analytics.{t}')
        conteos[t] = {'num_rows': v.num_rows, 'version_gold': v.labels.get('version_gold'),
                      'modified': v.modified.isoformat()}
        B.need(v.num_rows == n and v.labels.get('version_gold') == B.OLD, 'Conteo distinto: ' + t)
    staging = bq.get_table(f'{B.P}.gold_analytics_staging.mercado_valor_diario_delta').num_rows
    B.need(staging == 56, 'Staging distinto')
    claves = list(bq.query(
        f'SELECT COUNT(*) n, COUNT(DISTINCT TO_JSON_STRING(STRUCT(nemonico, fecha))) k '
        f'FROM `{B.P}.gold_analytics.mercado_valor_diario`').result())[0]
    B.need(claves.n == claves.k == 83186, 'Duplicados en mercado_valor_diario')
    for n in ('remote_jobs/bigquery/receipt.json', 'recoveries/bigquery/02/claim.json'):
        B.need(not blob(AUD + n).exists(), 'Ya existe ' + n)
    previa = {'claim': ref_actual(AUD + 'recoveries/bigquery/01/claim.json')[0],
              'error': ref_actual(AUD + 'recoveries/bigquery/01/error.json')[0]}

    # Documentos sin firmar.
    bqa = dict(bqa_original, authorization_id=bqa_original['authorization_id'] + '-recovery-02',
               not_before_utc=desde, expires_at_utc=hasta)
    B.verificar_renovacion(bqa_original, bqa)
    bqa_raw = B.enc(bqa)
    boot = (AQUI / 'bootstrap.py').read_bytes()
    B.need(b'\r' not in boot, 'bootstrap.py debe tener finales LF')
    doc = {
        'schema_version': 'BVL-F8-BIGQUERY-RECOVERY-v2', 'recovery_sequence': B.SECUENCIA,
        'recovery_authorized': True, 'repeat_load_allowed': False, 'repeat_merge_allowed': False,
        'claim_delete_allowed': False, 'automatic_retries': 0,
        'recovered_operations': list(B.RECUPERADAS), 'allowed_new_operations': list(B.NUEVAS),
        'run_id': RUN, 'attempt_id': ATT, 'batch_id': p['batch_id'],
        'project': B.P, 'region': B.R, 'service_account': B.SA, 'executor_commit': B.GOLD,
        'not_before_utc': desde, 'expires_at_utc': hasta,
        'bootstrap_sha256': B.sha(boot), 'source_hashes': fuentes,
        'configs_sha256': rec01['configs_sha256'], 'context_sha256': rec01['context_sha256'],
        'job_ids': expected, 'expected_counts': B.COUNTS,
        'original_claim': rec01['original_claim'], 'original_input': rec01['original_input'],
        'original_input_signature': rec01['original_input_signature'],
        'active_lock': rec01['active_lock'], 'persistent_claim': rec01['persistent_claim'],
        'previous_recovery': previa, 'previous_recovery_authorization': rec01_ref,
        'operational_authorization': {'uri': RUTA_FIRMAS + 'bigquery_authorization_renovada.json',
                                      'sha256': B.sha(bqa_raw), 'size_bytes': len(bqa_raw)},
        'operational_authorization_signature': {'uri': RUTA_FIRMAS + 'bigquery_authorization_renovada.sig'},
    }
    doc_raw = B.enc(doc)
    salida = RAIZ / 'outputs/recuperacion_bigquery_02'
    salida.mkdir(parents=True, exist_ok=True)
    (salida / 'bigquery_authorization_renovada.json').write_bytes(bqa_raw)
    (salida / 'recovery_authorization.json').write_bytes(doc_raw)
    evidencia = {'generado_utc': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'), 'jobs': jobs,
                 'conteos': conteos, 'staging_delta': staging, 'claves_mercado': {'filas': claves.n, 'distintas': claves.k},
                 'recuperacion_01': {'autorizacion': rec01_ref, **previa},
                 'firma_recuperacion_01_verificada': True, 'fuentes_coinciden_con_f74812e': True,
                 'configuraciones_y_contexto_coinciden': True,
                 'sha256': {'bootstrap.py': doc['bootstrap_sha256'], 'recovery_authorization.json': B.sha(doc_raw),
                            'bigquery_authorization_renovada.json': B.sha(bqa_raw)},
                 'ruta_firmas': RUTA_FIRMAS}
    (salida / 'evidencia_preflight.json').write_bytes(B.enc(evidencia))
    print(json.dumps(evidencia['sha256'], indent=2))
    print('PREFLIGHT_RECUPERACION_02_OK ->', salida)


if __name__ == '__main__':
    main()
