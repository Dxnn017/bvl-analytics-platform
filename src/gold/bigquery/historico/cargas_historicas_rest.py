"""Comparacion exacta de cargas, con equivalencia limitada a tipos BigQuery."""
from copy import deepcopy
from control_ejecucion_historica import PROJECT, REGION, require

ALIASES = {'FLOAT64': 'FLOAT', 'INT64': 'INTEGER', 'BOOL': 'BOOLEAN'}


def normalizar_load(config):
    copia = deepcopy(config)
    def campos(items):
        for item in items:
            item['type'] = ALIASES.get(item['type'], item['type'])
            if 'fields' in item:
                campos(item['fields'])
    campos(copia['schema']['fields'])
    return copia


def comparar_load(esperado, observado):
    require(normalizar_load(esperado) == normalizar_load(observado),
            'Configuracion remota incompatible (aliases normalizados)')


def verificar_identidad_config(raw, jid, config):
    require(raw['jobReference'] == {'projectId': PROJECT, 'location': REGION,
                                   'jobId': jid}, 'Identidad de job incompatible')
    require('load' in raw['configuration'], 'Job no es carga')
    comparar_load(config['load'], raw['configuration']['load'])
    require(raw['status']['state'] in ('PENDING', 'RUNNING', 'DONE'), 'Estado inesperado')
    require(not raw['status'].get('errorResult') and not raw['status'].get('errors'),
            'Job fallido o con errores')


def verificar_conteo(raw, rows, config, inventory):
    require(raw['status']['state'] == 'DONE', 'Job no terminado')
    stats = raw['statistics']['load']
    uris = config['load']['sourceUris']
    refs = {x['uri']: x for x in inventory}
    require(int(stats['outputRows']) == rows, 'Conteo de carga incompatible')
    require(int(stats['badRecords']) == 0, 'Registros rechazados')
    require(int(stats['inputFiles']) == len(uris), 'Archivos de entrada incompatibles')
    require(int(stats['inputFileBytes']) == sum(refs[u]['size_bytes'] for u in uris),
            'Bytes de entrada incompatibles')


def obtener_rest(credenciales, jid):
    from google.auth.transport.requests import AuthorizedSession
    with AuthorizedSession(credenciales, max_refresh_attempts=0) as http:
        respuesta = http.get(
            f'https://bigquery.googleapis.com/bigquery/v2/projects/{PROJECT}/jobs/{jid}',
            params={'location': REGION}, timeout=60, allow_redirects=False)
        require(respuesta.status_code == 200, f'jobs.get REST HTTP {respuesta.status_code}')
        return respuesta.json()


def recuperar_carga(sesion, job, jid, config):
    sesion.revalidar()
    raw = obtener_rest(sesion._credenciales, jid)
    sesion.revalidar()
    verificar_identidad_config(raw, jid, config)
    if raw['status']['state'] == 'DONE':
        stats = raw.get('statistics', {}).get('load', {})
        require(all(stats.get(k) is not None for k in ('outputRows','badRecords','inputFiles','inputFileBytes')), 'Estadisticas REST incompletas')
    return raw


def metadata_job(sesion, jid):
    sesion.revalidar()
    raw = obtener_rest(sesion._credenciales, jid)
    sesion.revalidar()
    require(raw['jobReference'] == {'projectId':PROJECT,'location':REGION,'jobId':jid}, 'Identidad REST incompatible')
    require(raw['status']['state'] in ('PENDING','RUNNING','DONE'), 'Estado REST incompatible')
    require(not raw['status'].get('errorResult') and not raw['status'].get('errors'), 'Job con errores')
    return raw
