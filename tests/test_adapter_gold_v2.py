"""Adapter de transporte Gold v2 (etapas transferir/registro/etiquetas/reconciliar/persistir), sin GCP."""
import importlib.util
import sys
import types
from pathlib import Path

import pytest
from google.cloud import bigquery

from tests.test_recuperacion_bigquery_02 import Servidor, cliente, P, R

RAIZ = Path(__file__).resolve().parents[1]
DIR = RAIZ / "ops/cierre_gold_bloque4"


def cargar(ruta, nombre):
    spec = importlib.util.spec_from_file_location(nombre, ruta)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


V1 = cargar(DIR / "base_cierre_productivo_002/adapter.py", "adapter_v1")
V2 = cargar(DIR / "adapter.py", "adapter_v2")
GEN = cargar(DIR / "generar_bootstrap.py", "generar_bootstrap")


@pytest.fixture
def instalado(monkeypatch):
    """Ejecuta instalar() de un adapter con un configuracion_job_t21 falso y restaura bigquery.Client."""
    vistos = []
    cfg = types.ModuleType("configuracion_job_t21")

    def verificar_job(job, intencion, configuracion):
        raw = job.to_api_repr()
        vistos.append(raw)
        return {"state": raw["status"]["state"]}  # el original lee status: KeyError si falta

    cfg.verificar_job = verificar_job
    monkeypatch.setitem(sys.modules, "configuracion_job_t21", cfg)
    monkeypatch.setattr(bigquery, "Client", bigquery.Client)

    def _instalar(modulo):
        modulo.instalar()
        return bigquery.Client, cfg, vistos
    return _instalar


def test_v1_reproduce_recursion(instalado):
    Cliente, _, _ = instalado(V1)
    srv = Servidor()
    srv.agregar("bvl_t22_persistir_x", sondeos=10 ** 9)
    with pytest.raises(RecursionError):
        cliente(Cliente, srv).get_job("bvl_t22_persistir_x", project=P, location=R)


def test_v1_reproduce_keyerror_status(instalado):
    Cliente, cfg, _ = instalado(V1)
    srv = Servidor()
    srv.agregar("j")
    job = bigquery.Client.__mro__[1].get_job(cliente(Cliente, srv), "j", project=P, location=R)
    with pytest.raises(KeyError, match="status"):
        cfg.verificar_job(job, {"project": P}, {"query": {"query": "x"}})


def test_v2_get_job_no_espera_ni_recursa(instalado):
    Cliente, _, _ = instalado(V2)
    srv = Servidor()
    srv.agregar("j", sondeos=10 ** 9)
    job = cliente(Cliente, srv).get_job("j", project=P, location=R)
    assert job.state == "RUNNING" and job.to_api_repr()["status"]["state"] == "RUNNING"


def test_v2_query_espera_por_sondeo():
    Cliente = V2.crear_cliente(bigquery.Client, espera=lambda j, c: V2.esperar(j, c, dormir=lambda s: None))
    srv = Servidor()
    srv.sondeos_nuevos = 4000
    job = cliente(Cliente, srv).query("SELECT 1", job_id="bvl_t22_etiquetas_x", project=P, location=R)
    assert job.state == "DONE" and srv.inserts == ["bvl_t22_etiquetas_x"]
    assert job.to_api_repr()["status"]["state"] == "DONE"


def test_v2_result_de_la_libreria_no_recursa(instalado):
    Cliente, _, _ = instalado(V2)
    srv = Servidor()
    srv.agregar("j", sondeos=40)
    job = cliente(Cliente, srv).get_job("j", project=P, location=R)
    assert [dict(f) for f in job.result(retry=None, job_retry=None, timeout=60)] == [{"x": "ok"}]


def test_v2_verificar_recibe_status(instalado):
    Cliente, cfg, vistos = instalado(V2)
    srv = Servidor()
    srv.agregar("j")
    job = bigquery.Client.__mro__[1].get_job(cliente(Cliente, srv), "j", project=P, location=R)
    assert cfg.verificar_job(job, {"project": P}, {"query": {"query": "x"}}) == {"state": "DONE"}


def test_v2_exige_job_id_determinista(instalado):
    Cliente, _, _ = instalado(V2)
    c = cliente(Cliente, Servidor())
    with pytest.raises(ValueError, match="determinista"):
        c.query("SELECT 1")
    with pytest.raises(ValueError, match="determinista"):
        c.load_table_from_file(None, "t")


def test_v2_job_fallido_y_plazo():
    srv = Servidor()
    srv.agregar("j", error={"reason": "x", "message": "x"})
    job = cliente(bigquery.Client, srv).get_job("j", project=P, location=R)
    with pytest.raises(RuntimeError, match="fallido"):
        V2.esperar(job, True)
    srv.agregar("k", sondeos=10 ** 9)
    job = cliente(bigquery.Client, srv).get_job("k", project=P, location=R)
    with pytest.raises(RuntimeError, match="plazo"):
        V2.esperar(job, True, espera_max=0, dormir=lambda s: None)


def test_normalizar_identico_a_v1():
    casos = [({"jobType": "QUERY", "query": {"query": "x", "priority": "INTERACTIVE"}}, {"query": {"query": "x"}}),
             ({"load": {"skipLeadingRows": 0, "x": 1}}, {"load": {"x": 1}})]
    for raw, esp in casos:
        assert V1.normalizar(raw, esp, P) == V2.normalizar(raw, esp, P)


def test_bootstrap_generado_solo_cambia_el_adapter():
    texto, adapter = GEN.generar()
    assert (DIR / "bootstrap.py").read_text(encoding="utf-8") == texto
    ns = {}
    exec([l for l in texto.split("\n") if l.startswith("ADAPTER = ")][0], ns)
    assert ns["ADAPTER"] == (DIR / "adapter.py").read_text(encoding="utf-8")
