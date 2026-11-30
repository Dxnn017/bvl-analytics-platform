"""Pruebas locales del bootstrap de recuperacion BigQuery 02 (sin GCP).

Usan la libreria real google-cloud-bigquery con un servidor BigQuery simulado a nivel de
`_connection.api_request`, de modo que result()/reload() recorren el mismo camino que en Cloud Run.
"""
import copy
import importlib.util

from pathlib import Path

import pytest
from google.api_core.exceptions import NotFound
from google.auth.credentials import AnonymousCredentials
from google.cloud import bigquery

RAIZ = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("bootstrap_rec02", RAIZ / "ops/recuperacion_bigquery_02/bootstrap.py")
B = importlib.util.module_from_spec(spec)
spec.loader.exec_module(B)

P, R = B.P, B.R
IDS = {op: f"bvl_t21_{op}_test" for op in B.OPS}
SQL = {op: f"SELECT '{op}' AS x" for op in ("precheck", "merge", "reconcile", "verify_commit")}
CONFIGS = {op: {"query": {"query": SQL[op], "useLegacySql": False, "useQueryCache": False,
                          "maximumBytesBilled": "1000"}} for op in SQL}


def job_config():
    return bigquery.QueryJobConfig(use_legacy_sql=False, use_query_cache=False, maximum_bytes_billed=1000)


class Servidor:
    """BigQuery simulado: cada GET de un Job consume un sondeo hasta llegar a DONE."""

    def __init__(self):
        self.jobs = {}
        self.inserts = []
        self.gets = 0

    def agregar(self, jid, sondeos=0, error=None, config=None):
        self.jobs[jid] = {"sondeos": sondeos, "error": error, "config": config or {"query": {"query": "x"}}}

    def recurso(self, jid):
        j = self.jobs[jid]
        hecho = j["sondeos"] <= 0
        st = {"state": "DONE" if hecho else "RUNNING"}
        if hecho and j["error"]:
            st["errorResult"] = j["error"]
        return {"jobReference": {"projectId": P, "location": R, "jobId": jid},
                "configuration": copy.deepcopy(j["config"]), "status": st,
                "statistics": {"query": {"statementType": "SELECT"}} if hecho else {}}

    def api_request(self, method, path, query_params=None, data=None, timeout=None, **_):
        partes = path.strip("/").split("/")
        if method == "POST" and partes[-1] == "jobs":
            jid = data["jobReference"]["jobId"]
            self.inserts.append(jid)
            self.agregar(jid, sondeos=self.sondeos_nuevos, config=data["configuration"])
            return self.recurso(jid)
        jid = partes[-1]
        if jid not in self.jobs:
            raise NotFound("job " + jid)
        if partes[-2] == "jobs":
            self.gets += 1
            self.jobs[jid]["sondeos"] -= 1
            return self.recurso(jid)
        if partes[-2] == "queries":
            hecho = self.jobs[jid]["sondeos"] <= 0
            return {"jobReference": {"projectId": P, "location": R, "jobId": jid}, "jobComplete": hecho,
                    "totalRows": "1", "schema": {"fields": [{"name": "x", "type": "STRING"}]},
                    "rows": [{"f": [{"v": "ok"}]}]}
        raise AssertionError((method, path))

    sondeos_nuevos = 3


def cliente(clase, srv):
    c = clase(project=P, location=R, credentials=AnonymousCredentials())
    c._connection.api_request = srv.api_request
    return c


def esperar_rapido(job):
    return B.esperar(job, dormir=lambda s: None)


def cliente_v3(srv, vigente=lambda: None, espera=esperar_rapido):
    return cliente(B.crear_cliente(bigquery.Client, IDS, CONFIGS, vigente, espera=espera), srv)


# ---------------------------------------------------------------- recuperacion 01: reproduce el fallo

def cliente_v1():
    """Copia fiel del envoltorio de recuperacion_bigquery_002_01/bootstrap.py (lineas 157-186)."""
    base = bigquery.Client

    class Cliente(base):
        def get_job(self, *a, **kw):
            j = super().get_job(*a, **kw)
            return wait(j, isinstance(j, bigquery.QueryJob))

    def wait(j, is_query):
        if j.state != 'DONE':
            args = {'retry': None, 'timeout': 240}
            if is_query:
                args['job_retry'] = None
            j.result(**args)
            j.reload(retry=None, timeout=60)
        return j

    return Cliente


def test_v1_reproduce_recursion_con_job_en_curso():
    srv = Servidor()
    srv.agregar(IDS["merge"], sondeos=10 ** 9, config=CONFIGS["merge"])
    c = cliente(cliente_v1(), srv)
    with pytest.raises(RecursionError):
        c.get_job(IDS["merge"], project=P, location=R, retry=None, timeout=60)


# ---------------------------------------------------------------- recuperacion 02

def test_v3_presenta_reconcile_y_espera_sin_recursion():
    srv = Servidor()
    c = cliente_v3(srv)
    job = c.query(SQL["reconcile"], job_config=job_config(), job_id=IDS["reconcile"], project=P, location=R)
    assert srv.inserts == [IDS["reconcile"]]
    assert job.state == "DONE"
    raw = job.to_api_repr()
    assert raw["status"]["state"] == "DONE" and "statistics" in raw
    assert srv.gets >= 3


def test_v3_job_largo_no_agota_la_pila():
    srv = Servidor()
    srv.sondeos_nuevos = 5000
    c = cliente_v3(srv)
    job = c.query(SQL["verify_commit"], job_config=job_config(), job_id=IDS["verify_commit"], project=P, location=R)
    assert job.state == "DONE" and srv.inserts == [IDS["verify_commit"]]


def test_v3_result_de_la_libreria_no_recursa():
    """El ejecutor original llama job.result(); su reload() pasa por Cliente.get_job, que ya no espera."""
    srv = Servidor()
    srv.agregar(IDS["reconcile"], sondeos=50, config=CONFIGS["reconcile"])
    c = cliente_v3(srv)
    job = c.get_job(IDS["reconcile"], project=P, location=R, retry=None, timeout=60)
    assert job.state == "RUNNING"
    filas = list(job.result(retry=None, job_retry=None, timeout=60))
    assert [dict(f) for f in filas] == [{"x": "ok"}]


def test_v3_get_job_expone_estado_remoto():
    srv = Servidor()
    srv.agregar(IDS["merge"], config=CONFIGS["merge"])
    job = cliente_v3(srv).get_job(IDS["merge"], project=P, location=R, retry=None, timeout=60)
    assert job.to_api_repr()["status"]["state"] == "DONE"


@pytest.mark.parametrize("op", ["precheck", "merge"])
def test_v3_prohibe_reenviar_precheck_y_merge(op):
    srv = Servidor()
    c = cliente_v3(srv)
    with pytest.raises(PermissionError, match="PROHIBIDA_REPETICION_" + op.upper()):
        c.query(SQL[op], job_config=job_config(), job_id=IDS[op], project=P, location=R)
    assert srv.inserts == []


@pytest.mark.parametrize("metodo", ["load_table_from_file", "load_table_from_uri",
                                    "load_table_from_dataframe", "load_table_from_json"])
def test_v3_prohibe_load(metodo):
    with pytest.raises(PermissionError, match="PROHIBIDA_REPETICION_LOAD"):
        getattr(cliente_v3(Servidor()), metodo)("x", "y")


def test_v3_rechaza_jobs_fuera_de_alcance():
    srv = Servidor()
    srv.agregar("otro_job")
    c = cliente_v3(srv)
    with pytest.raises(RuntimeError, match="fuera de alcance"):
        c.get_job("otro_job", project=P, location=R)
    with pytest.raises(RuntimeError, match="no autorizado"):
        c.query(SQL["reconcile"], job_config=job_config(), job_id="otro_job", project=P, location=R)
    assert srv.inserts == []


def test_v3_rechaza_sql_o_configuracion_distintos():
    srv = Servidor()
    c = cliente_v3(srv)
    with pytest.raises(RuntimeError, match="SQL fuera de alcance"):
        c.query("DELETE FROM t WHERE TRUE", job_config=job_config(), job_id=IDS["reconcile"], project=P, location=R)
    otra = bigquery.QueryJobConfig(use_legacy_sql=False, use_query_cache=False, maximum_bytes_billed=10 ** 12)
    with pytest.raises(RuntimeError, match="Configuracion SQL fuera de alcance"):
        c.query(SQL["reconcile"], job_config=otra, job_id=IDS["reconcile"], project=P, location=R)
    assert srv.inserts == []


def test_v3_no_reenvia_un_job_existente():
    srv = Servidor()
    srv.agregar(IDS["reconcile"], config=CONFIGS["reconcile"])
    c = cliente_v3(srv)
    with pytest.raises(RuntimeError, match="no reenviar"):
        c.query(SQL["reconcile"], job_config=job_config(), job_id=IDS["reconcile"], project=P, location=R)
    assert srv.inserts == []


def test_v3_verifica_vigencia_antes_de_enviar():
    srv = Servidor()

    def vencida():
        raise RuntimeError("Autorizacion vencida o no vigente")

    with pytest.raises(RuntimeError, match="vencida"):
        cliente_v3(srv, vigente=vencida).query(SQL["reconcile"], job_config=job_config(),
                                               job_id=IDS["reconcile"], project=P, location=R)
    assert srv.inserts == []


def test_v3_job_con_error_falla():
    srv = Servidor()
    srv.agregar(IDS["merge"], error={"reason": "invalidQuery", "message": "x"}, config=CONFIGS["merge"])
    job = cliente_v3(srv).get_job(IDS["merge"], project=P, location=R)
    with pytest.raises(RuntimeError, match="no exitoso"):
        B.completar(job)


def test_v3_espera_con_plazo():
    srv = Servidor()
    srv.sondeos_nuevos = 10 ** 9
    c = cliente_v3(srv, espera=lambda j: B.esperar(j, espera_max=0, dormir=lambda s: None))
    with pytest.raises(RuntimeError, match="dentro del plazo"):
        c.query(SQL["reconcile"], job_config=job_config(), job_id=IDS["reconcile"], project=P, location=R)
    assert srv.inserts == [IDS["reconcile"]]


# ---------------------------------------------------------------- autorizacion operativa renovada

BQA = {"authorization_id": "gold-t22-20261129T220000Z-bigquery", "not_before_utc": "2026-11-29T22:44:26Z",
       "expires_at_utc": "2026-11-30T00:39:31Z", "sql_sha256": "e92e", "execution_scope_sha256": "f2b6",
       "bigquery_authorized": True, "delete_authorized": False}


def renovada(**cambios):
    d = dict(BQA, authorization_id="gold-t22-20261129T220000Z-bigquery-recovery-02",
             not_before_utc="2026-11-30T15:00:00Z", expires_at_utc="2026-11-30T19:00:00Z")
    d.update(cambios)
    return d


def test_renovacion_valida():
    B.verificar_renovacion(BQA, renovada())


@pytest.mark.parametrize("campo,valor", [("sql_sha256", "otro"), ("delete_authorized", True),
                                         ("execution_scope_sha256", "otro")])
def test_renovacion_no_puede_cambiar_campos_vinculados(campo, valor):
    with pytest.raises(RuntimeError, match="altera campos vinculados"):
        B.verificar_renovacion(BQA, renovada(**{campo: valor}))


def test_renovacion_exige_id_nuevo_y_mas_vigencia():
    with pytest.raises(RuntimeError, match="identificador nuevo"):
        B.verificar_renovacion(BQA, renovada(authorization_id=BQA["authorization_id"]))
    with pytest.raises(RuntimeError, match="no extiende"):
        B.verificar_renovacion(BQA, renovada(expires_at_utc="2026-11-30T00:00:00Z"))


def test_renovacion_no_admite_campos_nuevos_ni_faltantes():
    with pytest.raises(RuntimeError, match="campos distintos"):
        B.verificar_renovacion(BQA, renovada(truncate_authorized=True))
    d = renovada()
    d.pop("sql_sha256")
    with pytest.raises(RuntimeError, match="campos distintos"):
        B.verificar_renovacion(BQA, d)


# ---------------------------------------------------------------- normalizacion (igual que recuperacion 01)

def test_normalizar_job_type():
    remoto = {"jobType": "QUERY", "query": {"query": "x", "priority": "INTERACTIVE"}}
    assert B.normalizar(remoto, {"query": {"query": "x"}}) == {"query": {"query": "x"}}
    with pytest.raises(RuntimeError, match="Tipo remoto"):
        B.normalizar({"jobType": "LOAD", "query": {}}, {"query": {}})


def test_importar_no_ejecuta_nada():
    assert B.SECUENCIA == "02" and callable(B.principal)
