"""Simulacion de solo lectura del Bloque 5 contra el checkpoint real (GCS, BigQuery, Cloud Run, Workflows).

    python ops/cierre_gold_bloque5/simular_checkpoint_real.py --fuente <export f74812e>

Carga reanudar_fase8_002_persistir.py en modo simulacion con credenciales de lectura (ADC) y ejecuta sus
propias funciones: verificar_checkpoint(), autorizacion_operativa() y resultado_oficial(). No firma, no
crea objetos, no toca IAM ni ejecuta jobs: cualquier gcloud distinto del token se rechaza.
Lo que depende de archivos locales de Quality (PEM local, renovacion_bloque4, REFERENCIAS_*) lo cubre la
simulacion completa de Lizeth (BVL_F8_SIMULAR=1).
Escribe docs/evidencias/cierre_bloque5/simulacion_checkpoint_real.json.
"""
import argparse
import hashlib
import importlib.util
import json
import os
import sys
from datetime import datetime, timedelta, timezone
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

    spec = importlib.util.spec_from_file_location('b5', AQUI / 'reanudar_fase8_002_persistir.py')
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
    import persistencia_final_operativa_t22 as persist

    m.CTX = {'run_id': m.RUN5, 'attempt_id': m.ATT5, 'batch_id': m.BATCH5}
    m.AUTH = m.C + f'authorizations/recurrent/gold/mercado_valor_diario/run_id={m.RUN5}/attempt_id={m.ATT5}/cierre_productivo/'
    m.AUDIT = m.C + f'audit/gold/run_id={m.RUN5}/attempt_id={m.ATT5}/'
    pemref, pem = m.obj(m.AUTH.rsplit('cierre_productivo/', 1)[0] + 'quality.pem')
    assert m.sha(pem) == m.KEY_SHA, 'PEM de Quality distinto'
    m.KEY = m.serialization.load_pem_public_key(pem)
    assert m.sha(m.ADAPTER.encode()) == m.ADAPTER_V2_SHA and m.sha(m.construir_boot_v2().encode()) == m.BOOT_V2_SHA

    est = m.verificar_checkpoint(ids)
    ahora = datetime.now(timezone.utc)
    desde, hasta = m.utc(ahora - timedelta(seconds=5)), m.utc(ahora + timedelta(minutes=90))
    opdoc = m.autorizacion_operativa(est, desde, hasta)
    final = m.resultado_oficial(est, persist, m.enc(opdoc))
    rec = est['reconciliar']['result']
    informe_previsto = {**rec, 'authorization_sha256': m.sha(m.enc(opdoc))}
    assert final['reconciliation_sha256'] == m.sha(persist.canonico(informe_previsto))
    official = est['official']
    # Roles del inventario y de finish_ml, resueltos con permisos_rol() del script (IAM REST, solo lectura).
    personalizados = [f'projects/{m.P}/roles/' + n for n in ('bvlBqFinalWriter', 'bvlBqStagingWriter', 'bvlBqJobSubmitter',
                                                              'bvlBqLockReleaser', 'bvlBqFinalDataReader', 'bvlBqFinalJobReader',
                                                              'bvlBqFinalMetadataReader')]
    predefinidos = ['roles/storage.objectViewer', 'roles/storage.objectCreator', 'roles/storage.objectAdmin',
                    'roles/storage.objectUser', 'roles/storage.legacyObjectReader', 'roles/storage.legacyBucketReader',
                    'roles/bigquery.dataViewer', 'roles/bigquery.readSessionUser', 'roles/run.viewer', 'roles/run.invoker',
                    'roles/dataproc.worker', 'roles/iam.serviceAccountUser']
    clave = ('storage.objects.get', 'storage.objects.create', 'storage.objects.delete', 'storage.objects.list',
             'bigquery.tables.get', 'bigquery.jobs.create', 'bigquery.tables.updateData', 'run.executions.get')
    roles = {}
    for r in predefinidos + personalizados:
        try:
            perms = m.permisos_rol(r)
        except RuntimeError as e:  # 403 con la cuenta de lectura: lo verifica la simulacion de Quality
            roles[r] = {'leido': False, 'motivo': str(e)[:160]}
            continue
        roles[r] = {'leido': True, 'permisos': len(perms), 'relevantes': sorted(p for p in clave if p in perms)}
    for malo in ('roles/../x', 'projects/otro/roles/x', 'storage.objectViewer'):
        try:
            m.url_rol(malo)
            raise AssertionError('url_rol acepto ' + malo)
        except RuntimeError:
            pass
    accesos = {sa: [{'permiso': p, 'objeto': u} for p, u in v] for sa, v in m.accesos_requeridos(official).items()}
    ev = {
        'generado_utc': m.utc(ahora), 'script': 'ops/cierre_gold_bloque5/reanudar_fase8_002_persistir.py',
        'script_sha256': m.sha((AQUI / 'reanudar_fase8_002_persistir.py').read_bytes()),
        'resultado': 'CHECKPOINT_REAL_VERIFICADO',
        'estado': {'persistir': est['persistir'], 'liberar': est['liberar'], 'ml': 'PENDIENTE'},
        'objetos_fijados_verificados': {k: {'generation': g, 'sha256': h} for k, (g, h) in m.PINS.items()},
        'etapas_reutilizadas': {s: est[s]['result'].get('status') for s in
                                ('exclusion', 'bigquery', 'transferir', 'registro', 'etiquetas', 'reconciliar')},
        'registro_vigente': est['regref'],
        'resultado_oficial_destino': official,
        'vista_previa_sin_firma': {
            'autorizacion_operativa_persistir': {'ruta': m.AUTH + m.OPAUTH_DIR + m.OPAUTH + '.json', 'sha256': m.sha(m.enc(opdoc)),
                                                 'not_before_utc': desde, 'expires_at_utc': hasta,
                                                 'authorization_id': opdoc['authorization_id'],
                                                 'diferencias_con_original': sorted(k for k in opdoc if opdoc[k] != json.loads(
                                                     m.read(m.client(), est['rin']['files']['autorizacion']))[k])},
            'resultado_oficial': {k: final[k] for k in ('schema_version', 'status', 'result_uri', 'previous_gold_version',
                                                        'applied_gold_version', 'counts', 'total_gold_rows', 'insertions',
                                                        'updates', 'deletions', 'reconciliation_sha256',
                                                        'not_before_utc', 'expires_at_utc', 'supplement_sha256')},
        },
        'accesos_requeridos_a_cubrir': accesos,
        'roles_verificados_iam_rest': roles,
        'no_cubierto_aqui': ['PEM local y renovacion_bloque4 (filas IAM reales)', 'REFERENCIAS_STAGING_GOLD/RELEASES_F8',
                             'inventario y cobertura IAM (politicas de buckets)', 'workflow describe', 'Dataproc/no_active'],
    }
    salida = RAIZ / 'docs/evidencias/cierre_bloque5'
    salida.mkdir(parents=True, exist_ok=True)
    (salida / 'simulacion_checkpoint_real.json').write_text(json.dumps(ev, indent=2, ensure_ascii=False) + '\n', encoding='utf-8')
    print(json.dumps(ev['estado']), '| informe previsto =', final['reconciliation_sha256'])
    print('SIMULACION_CHECKPOINT_REAL_OK')


if __name__ == '__main__':
    main()
