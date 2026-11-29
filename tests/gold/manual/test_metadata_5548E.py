from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import Mock
import pytest
import cargas_historicas_rest as carga
from test_continuidad_5548 import config, remoto, sin_red

@pytest.mark.parametrize('missing',['status','configuration','jobReference','statistics','all'])
def test_sdk_incompleto(config,monkeypatch,missing):
    r=remoto(config); sdk=deepcopy(r)
    if missing=='all': sdk={}
    else: sdk.pop(missing)
    rest=Mock(return_value=r);monkeypatch.setattr(carga,'obtener_rest',rest)
    s=SimpleNamespace(revalidar=Mock(),_credenciales=object())
    assert carga.recuperar_carga(s,SimpleNamespace(to_api_repr=lambda:sdk),'job',config)==r
    rest.assert_called_once_with(s._credenciales,'job')

@pytest.mark.parametrize('missing',['status','configuration','jobReference','statistics'])
def test_rest_incompleto(config,monkeypatch,missing):
    r=remoto(config);r.pop(missing)
    monkeypatch.setattr(carga,'obtener_rest',Mock(return_value=r))
    with pytest.raises((KeyError,ValueError)):
        carga.recuperar_carga(SimpleNamespace(revalidar=Mock(),_credenciales=object()),None,'job',config)
