"""Controles focalizados; sin red, sin GCS y sin BigQuery real."""
from copy import deepcopy
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import Mock
import json
import pytest

import cargas_historicas_rest as carga
import continuidad_staging_5548 as continuidad
from control_ejecucion_historica import canonical, PROJECT, REGION


@pytest.fixture(autouse=True)
def sin_red(monkeypatch):
    import socket
    def prohibido(*a, **k):
        raise AssertionError('Red no permitida en pruebas focalizadas')
    monkeypatch.setattr(socket.socket, 'connect', prohibido)
    monkeypatch.setattr(socket, 'create_connection', prohibido)


@pytest.fixture
def config():
    return {'load': {'schema': {'fields': [
        {'name':'a','type':'FLOAT64','mode':'NULLABLE'},
        {'name':'b','type':'INT64','mode':'REQUIRED'},
        {'name':'c','type':'BOOL','mode':'REQUIRED'},
    ]}, 'writeDisposition':'WRITE_EMPTY','sourceUris':['gs://test/x'], 'sourceFormat':'PARQUET'}}


def remoto(config):
    return {'jobReference': {'projectId':PROJECT,'location':REGION,'jobId':'job'},
        'configuration':{'load':carga.normalizar_load(config['load'])},
        'status':{'state':'DONE'}, 'statistics':{'load':{'outputRows':'21911','badRecords':'0','inputFiles':'1','inputFileBytes':'10'}}}


def test_aliases(config):
    b = carga.normalizar_load(config['load'])
    assert b['schema']['fields'][0]['type'] == 'FLOAT'
    assert b['schema']['fields'][1]['type'] == 'INTEGER'
    assert b['schema']['fields'][2]['type'] == 'BOOLEAN'
    carga.comparar_load(config['load'], b)
    assert config['load']['schema']['fields'][0]['type'] == 'FLOAT64'


@pytest.mark.parametrize('mutacion', ['type','mode','name','order','uri','write','extra'])
def test_rechaza_otras_diferencias(config, mutacion):
    b = carga.normalizar_load(config['load'])
    if mutacion == 'type': b['schema']['fields'][0]['type'] = 'STRING'
    if mutacion == 'mode': b['schema']['fields'][1]['mode'] = 'NULLABLE'
    if mutacion == 'name': b['schema']['fields'][0]['name'] = 'x'
    if mutacion == 'order': b['schema']['fields'].reverse()
    if mutacion == 'uri': b['sourceUris'] = ['gs://test/y']
    if mutacion == 'write': b['writeDisposition'] = 'WRITE_TRUNCATE'
    if mutacion == 'extra': b['autodetect'] = True
    with pytest.raises(ValueError): carga.comparar_load(config['load'], b)


def test_fallback_rest(config, monkeypatch):
    r = remoto(config)
    sdk = deepcopy(r); sdk.pop('statistics')
    sesion = SimpleNamespace(revalidar=Mock(),_credenciales=object())
    rest = Mock(return_value=r)
    monkeypatch.setattr(carga,'obtener_rest',rest)
    assert carga.recuperar_carga(sesion, SimpleNamespace(to_api_repr=lambda:sdk), 'job', config) == r
    rest.assert_called_once_with(sesion._credenciales, 'job')
    carga.verificar_conteo(r,21911,config,[{'uri':'gs://test/x','size_bytes':10}])


def test_sdk_completo_no_rest(config, monkeypatch):
    r = remoto(config)
    rest = Mock(side_effect=AssertionError('REST innecesario'))
    monkeypatch.setattr(carga,'obtener_rest',rest)
    assert carga.recuperar_carga(SimpleNamespace(revalidar=Mock(),_credenciales=object()),
        SimpleNamespace(to_api_repr=lambda:r),'job',config) == r
    rest.assert_not_called()


@pytest.mark.parametrize('campo,valor',[('outputRows','21910'),('badRecords','1'),('inputFiles','2'),('inputFileBytes','11')])
def test_conteo_rechaza(config,campo,valor):
    r=remoto(config);r['statistics']['load'][campo]=valor
    with pytest.raises(ValueError):
        carga.verificar_conteo(r,21911,config,[{'uri':'gs://test/x','size_bytes':10}])


def test_rest_rechaza_job_distinto(config, monkeypatch):
    r=remoto(config); sdk=deepcopy(r);sdk.pop('statistics')
    r['jobReference']['jobId']='otro'
    monkeypatch.setattr(carga,'obtener_rest',Mock(return_value=r))
    with pytest.raises(ValueError):
        carga.recuperar_carga(SimpleNamespace(revalidar=Mock(),_credenciales=object()),
            SimpleNamespace(to_api_repr=lambda:sdk),'job',config)


def test_continuidad_firma_alcance(monkeypatch):
    from cryptography.hazmat.primitives import hashes,serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    key=ec.generate_private_key(ec.SECP256R1())
    pem=key.public_key().public_bytes(serialization.Encoding.PEM,serialization.PublicFormat.SubjectPublicKeyInfo)
    monkeypatch.setattr(continuidad.quality,'QUALITY_KEY_SHA256_ACREDITADO',continuidad.sha(pem))
    now=continuidad.RECOVERY_END-timedelta(hours=2)
    doc={'schema_version':continuidad.SCHEMA,'purpose':'CONTINUE_EXISTING_STAGING_ONLY',
        'scope':{'original_executor_commit':continuidad.ORIGINAL,'continuation_executor_commit':'a'*40,
            'lock':{'generation':continuidad.LOCK_GENERATION},'max_load_jobs':3,'remaining_new_loads':2,'allow_final':False},
        'not_before_utc':continuidad.fecha(now),'expires_at_utc':continuidad.fecha(now+timedelta(minutes=60))}
    def firmar(x):
        raw=canonical(x);return raw,key.sign(raw,ec.ECDSA(hashes.SHA256()))
    raw,sig=firmar(doc)
    assert continuidad.validar_documento(raw,sig,pem,doc,now)==doc
    for campo,valor in [('continuation_executor_commit','b'*40),('max_load_jobs',4),('remaining_new_loads',3),('allow_final',True)]:
        bad=deepcopy(doc);bad['scope'][campo]=valor
        with pytest.raises(ValueError): continuidad.validar_documento(*firmar(bad),pem,doc,now)
    with pytest.raises(ValueError): continuidad.validar_documento(raw,sig,pem,doc,now+timedelta(minutes=60))
    bad=deepcopy(doc);bad['expires_at_utc']=continuidad.fecha(now+timedelta(minutes=61))
    with pytest.raises(ValueError): continuidad.validar_documento(*firmar(bad),pem,bad,now)
    with pytest.raises(Exception): continuidad.validar_documento(canonical({**doc,'purpose':'FINAL'}),sig,pem,doc,now)


def test_no_reserva_nueva():
    s=continuidad.SesionContinuidad.__new__(continuidad.SesionContinuidad)
    with pytest.raises(PermissionError): s.transferir_nuevo_intento()


def test_sab_404_jamas_presenta(tmp_path,monkeypatch):
    from google.api_core.exceptions import NotFound
    s=continuidad.SesionContinuidad.__new__(continuidad.SesionContinuidad)
    s.revalidar=Mock();s.journal=tmp_path;s.contexto={};s.contratos={}
    s.verificar_transferencia=Mock(return_value=[])
    s.bq=Mock();s.bq.get_job.side_effect=NotFound('job ausente')
    (tmp_path/'transferencia_completa.json').write_text('{}')
    (tmp_path/(continuidad.SAB_JOB+'.intent.json')).write_text('{}')
    monkeypatch.setattr(continuidad,'planificar_staging',lambda *a:{'plans':{continuidad.SAB:{'load_job_id':continuidad.SAB_JOB}}})
    with pytest.raises(NotFound): s.cargar_producto(continuidad.SAB)
    s.bq.load_table_from_uri.assert_not_called()
