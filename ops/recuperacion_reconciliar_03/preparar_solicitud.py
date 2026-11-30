"""Prepara (solo lectura) la autorizacion de recuperacion 03 de `reconciliar` para la firma de Quality.

    python ops/recuperacion_reconciliar_03/preparar_solicitud.py --fuente <export LF f74812e> --desde ... --hasta ...

Verifica el checkpoint real (claim sin recibo, etapas previas acreditadas, 5 jobs BigQuery DONE, registro
vigente, autorizacion renovada) y escribe en docs/evidencias/recuperacion_reconciliar_03/ el documento
SIN FIRMAR `recovery_authorization.json` y `evidencia_preflight.json`.
"""
import argparse
import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

AQUI = Path(__file__).resolve().parent
RAIZ = AQUI.parents[1]
P, R = 'bvl-analytics-2026', 'southamerica-west1'
GOLD = 'f74812e2f5ec626e6ada90990094d02645b7013a'
SA = 'sa-bvl-bigquery@' + P + '.iam.gserviceaccount.com'
RUN = 'bvl-cotizaciones-20261127-caaf78e014-20261129T070055Z'
ATT = 'gold-t22-20261129T220000Z'
C = 'gs://bvl26-control-7f3a9c/'
AUTH = C + f'authorizations/recurrent/gold/mercado_valor_diario/run_id={RUN}/attempt_id={ATT}/'
CP = AUTH + 'cierre_productivo/'
RJ = C + f'audit/gold/run_id={RUN}/attempt_id={ATT}/remote_jobs/'
FUENTES = [
    'src/gold/bigquery/incremental/' + n + '.py' for n in (
        'autorizacion_bigquery_t21', 'carga_bigquery_t21', 'configuracion_job_t21', 'consulta_bigquery_t21',
        'ejecutor_bigquery_operativo_t22', 'ejecutor_bigquery_t21', 'ejecutor_integrado_t22', 'intencion_bigquery_gcs',
        'parquet_autorizado_t21', 'reconciliacion_t21', 'secuencia_bigquery_t22', 'validadores_bigquery_t22',
        'verificacion_operativa_t22', 'reconciliador_final_operativo_t22', 'publicacion_definitiva_t22',
        'ejecutor_publicacion_operativo_t22', 'seguridad_operativa_t22', 'vinculacion_criptografica_f8')]
IDS = ('load', 'precheck', 'merge', 'reconcile', 'verify_commit')


def utc(s):
    d = datetime.fromisoformat(s.replace('Z', '+00:00'))
    assert d.utcoffset() is not None and not d.utcoffset().total_seconds(), 'Fecha no UTC'
    return d.strftime('%Y-%m-%dT%H:%M:%SZ')


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--fuente', required=True)
    ap.add_argument('--desde', required=True)
    ap.add_argument('--hasta', required=True)
    a = ap.parse_args()
    desde, hasta = utc(a.desde), utc(a.hasta)
    assert desde < hasta <= '2026-11-30T06:00:00Z', 'La vigencia debe terminar antes de las 06:00 (permisos operativos)'
    fuente = Path(a.fuente).resolve()
    for d in reversed(('src/gold/remote', 'src/gold/bigquery/incremental', 'src/gold/bigquery/historico', 'src', '.')):
        sys.path.insert(0, str(fuente / d))
    from google.cloud import bigquery, storage
    from google.api_core.exceptions import NotFound
    from autorizacion_bigquery_t21 import validar_firma
    import ejecutor_bigquery_operativo_t22 as operativo
    import ejecutor_bigquery_t21 as ids
    sys.path.insert(0, str(AQUI))
    import generar_bootstrap

    st = storage.Client(project=P)

    def blob(u):
        b, n = u[5:].split('/', 1)
        return st.bucket(b).blob(n)

    def ref(u):
        b = blob(u)
        b.reload()
        raw = b.download_as_bytes(if_generation_match=b.generation)
        return {'uri': u, 'generation': str(b.generation), 'sha256': hashlib.sha256(raw).hexdigest(),
                'size_bytes': len(raw)}, raw

    def sha(b):
        return hashlib.sha256(b).hexdigest()

    assert operativo.commit_actual() == GOLD
    _, pem = ref(AUTH + 'quality.pem')
    entrada_ref, entrada_raw = ref(CP + 'reconciliar_input.json')
    entrada_sig_ref, entrada_sig = ref(CP + 'reconciliar_input.sig')
    entrada = validar_firma(entrada_raw, entrada_sig, pem)
    assert entrada['stage'] == 'reconciliar' and entrada['service_account'] == SA
    claim_ref, claim_raw = ref(RJ + 'reconciliar/claim.json')
    claim = json.loads(claim_raw)
    assert claim == {'stage': 'reconciliar', 'input_sha256': sha(entrada_raw), 'executor_commit': GOLD,
                     'run_id': RUN, 'attempt_id': ATT, 'batch_id': entrada['batch_id']}, 'Claim distinto'
    assert not blob(RJ + 'reconciliar/receipt.json').exists(), 'Reconciliar ya tiene recibo'
    assert not blob(RJ + 'reconciliar/recoveries/01/claim.json').exists(), 'Recuperacion ya iniciada'
    previos = {}
    for etapa, estado in (('transferir', 'PHYSICAL_PUBLICATION_CANDIDATE'), ('registro', 'REGISTRY_CAS_VERIFIED'),
                          ('etiquetas', 'BIGQUERY_LABELS_VERIFIED')):
        r, raw = ref(RJ + etapa + '/receipt.json')
        assert json.loads(raw)['result']['status'] == estado, etapa
        previos[etapa] = r
    files = {}
    for k, v in entrada['files'].items():
        b = blob(v['uri'])
        raw = b.download_as_bytes(if_generation_match=int(v['generation']))
        assert sha(raw) == v['sha256']
        files[k] = raw
    original = validar_firma(files['autorizacion'], files['firma'], pem)
    ren_ref, ren_raw = ref(CP + 'recovery/bigquery-02/bigquery_authorization_renovada.json')
    _, ren_sig = ref(CP + 'recovery/bigquery-02/bigquery_authorization_renovada.sig')
    renovada = validar_firma(ren_raw, ren_sig, pem)
    distintos = {k for k in original if original[k] != renovada[k]}
    assert set(original) == set(renovada) and distintos <= {'not_before_utc', 'expires_at_utc', 'authorization_id'}
    assert renovada['expires_at_utc'] >= hasta, 'La autorizacion renovada vence antes de la ventana'
    datos = json.loads(files['datos'])
    p = datos['parametros']
    contexto, _, _ = operativo.preparar(datos, GOLD)
    assert renovada['operational_payload_sha256'] == contexto['operational_payload_sha256']
    registro = json.loads(files['registro'])
    vigente_ref, _ = ref(registro['uri'])
    assert vigente_ref == registro, 'El registro vigente cambio desde la etapa registro'
    bq = bigquery.Client(project=P, location=R)
    jobs = {}
    for op in IDS:
        j = bq.get_job(ids.job_id(p, op))
        assert j.state == 'DONE' and not j.error_result, op
        jobs[op] = j.job_id
    conteos = {t: bq.get_table(f'{P}.gold_analytics.{t}').num_rows
               for t in ('mercado_valor_diario', 'actividad_sab_diaria', 'empresa_trimestre')}
    assert sum(conteos.values()) == 110255, conteos
    fuentes = {n: sha((fuente / n).read_bytes()) for n in FUENTES}
    boot = generar_bootstrap.generar().encode('utf-8')
    assert boot == (AQUI / 'bootstrap.py').read_bytes(), 'bootstrap.py desactualizado: ejecute generar_bootstrap.py'
    doc = {
        'schema_version': 'BVL-F8-GOLD-STAGE-RECOVERY-v1', 'stage': 'reconciliar', 'recovery_sequence': '03',
        'recovery_authorized': True, 'repeat_previous_stages_allowed': False, 'claim_delete_allowed': False,
        'automatic_retries': 0, 'bigquery_writes_allowed': False,
        'project': P, 'region': R, 'service_account': SA, 'executor_commit': GOLD,
        'run_id': RUN, 'attempt_id': ATT, 'batch_id': entrada['batch_id'],
        'not_before_utc': desde, 'expires_at_utc': hasta,
        'bootstrap_sha256': sha(boot), 'adapter_source_sha256': generar_bootstrap.ADAPTER_V2_SHA,
        'source_hashes': fuentes,
        'original_input': entrada_ref, 'original_input_signature': entrada_sig_ref, 'original_claim': claim_ref,
        'failed_execution': {'job': 'bvl-f8-002-reconciliar', 'execution': 'bvl-f8-002-reconciliar-2hgkw',
                             'workflow_execution': 'b73aae20-9e33-4cc8-a677-109af63fa6a8', 'exit_code': 2,
                             'causa': 'Autorizacion operativa BigQuery original vencida (00:39:31Z): '
                                      'verificar_autorizacion -> PermissionError'},
        'previous_receipts': previos, 'registry_reference': registro,
        'operational_authorization': {'uri': ren_ref['uri'], 'sha256': ren_ref['sha256'], 'size_bytes': ren_ref['size_bytes']},
        'operational_authorization_signature': {'uri': CP + 'recovery/bigquery-02/bigquery_authorization_renovada.sig'},
        'expected_total_rows': 110255,
    }
    raw = (json.dumps(doc, sort_keys=True, indent=2, ensure_ascii=False) + '\n').encode()
    salida = RAIZ / 'docs/evidencias/recuperacion_reconciliar_03'
    salida.mkdir(parents=True, exist_ok=True)
    (salida / 'recovery_authorization.json').write_bytes(raw)
    ev = {'generado_utc': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'), 'jobs_bigquery_done': jobs,
          'conteos': conteos, 'total': sum(conteos.values()), 'registro_vigente': vigente_ref,
          'claim_original': claim_ref, 'recibos_previos': previos,
          'causa_reproducida': 'verificar_autorizacion(original) -> PermissionError; con renovada -> OK',
          'sha256': {'bootstrap.py': sha(boot), 'recovery_authorization.json': sha(raw)},
          'ruta_firma': CP + 'recovery/reconciliar-03/'}
    (salida / 'evidencia_preflight.json').write_bytes((json.dumps(ev, indent=2, ensure_ascii=False) + '\n').encode())
    print(json.dumps(ev['sha256'], indent=2))
    print('PREFLIGHT_RECONCILIAR_03_OK')


if __name__ == '__main__':
    main()
