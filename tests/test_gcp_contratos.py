"""Contratos GCP con clientes simulados: nunca se contacta Google Cloud."""
import json
import sqlite3
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pandas as pd
import pytest

from backend.config import cargar
from backend.consultas import ConsultasBigQuery
from backend.orquestacion import WorkflowsGCP
from scripts.integration import registro
from scripts.processing import riesgo, versiones_gold

ENTORNO = dict(BVL_ENV="gcp", BRONZE_LANDING_BUCKET="bucket-landing", INGESTION_WORKFLOW_NAME="wf-ingesta",
               BQ_MAX_BYTES_BILLED="12345")


class Resultado(list):
    def __init__(self, df):
        super().__init__(df.astype(object).where(df.notna(), None).to_dict("records"))
        self.schema = [SimpleNamespace(name=c) for c in df.columns]


class BigQuerySimulado:
    def __init__(self, mercado, mercado_antes):
        self.mercado, self.antes, self.llamadas = mercado, mercado_antes, []

    def query(self, sql, job_config=None, location=None):
        self.llamadas.append(SimpleNamespace(sql=sql, config=job_config, location=location,
                                             params={p.name: getattr(p, "value", getattr(p, "values", None))
                                                     for p in job_config.query_parameters}))
        if "MIN(fecha) AS fecha_min" in sql:
            df = pd.DataFrame([dict(fecha_min=self.mercado.fecha.min(), fecha_max=self.mercado.fecha.max())])
        elif "FOR SYSTEM_TIME AS OF" in sql:
            df = self.antes
        elif "actividad_sab_diaria" in sql:
            df = pd.DataFrame(columns=["fecha", "filas_sab", "sab_distintos", "filas_cobertura_completa",
                                       "filas_cobertura_parcial", "filas_cobertura_desconocida", "hhi_presente",
                                       "variantes_hhi", "hhi_candidato"])
        else:
            df = self.mercado
        return SimpleNamespace(result=lambda: Resultado(df))


def test_bigquery_indicadores_time_travel_y_max_bytes(tmp_path):
    from backend.servicios import ServicioBackend
    dias = pd.date_range("2024-06-03", "2024-06-28", freq="B")
    mercado = pd.DataFrame([dict(nemonico=n, fecha=d, precio_cierre=10 + i, retorno_diario_pct=0.5 * (-1) ** i,
                                 monto_negociado=100.0, moneda_referencia="PEN", fecha_ingesta=d)
                            for n in ("A", "B") for i, d in enumerate(dias)])
    antes = mercado[mercado.fecha < "2024-06-28"].copy()
    bq = BigQuerySimulado(mercado, antes)
    cfg = cargar(dict(ENTORNO, BVL_LOCAL_ROOT=str(tmp_path)))
    consultas = ConsultasBigQuery(cfg, bq)

    class AlmacenMemoria:
        """En gcp la referencia del antes vs. después es la recepción del lote en el landing."""
        def listar(self, prefijo):
            creado = (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()
            return [dict(uri=f"gs://b/{prefijo}x.json", nombre="x.json", creado=creado)] if "preflight_id=r1/" in prefijo else []

    srv = ServicioBackend(cfg, almacen=AlmacenMemoria(), workflows=object(), consultas=consultas, seguimiento=object())
    out = srv.indicadores_mercado(run_id="r1", dias=20, nemonicos="A,B")
    assert out["comparacion"]["modo"] == "time_travel" and out["comparacion"]["total_nuevas"] == 2
    assert sorted(out["comparacion"]["valores_cambiados"]) == ["A", "B"]
    assert all(c.config.maximum_bytes_billed == 12345 for c in bq.llamadas)
    assert all(c.location == "southamerica-west1" for c in bq.llamadas)
    viaje = next(c for c in bq.llamadas if "FOR SYSTEM_TIME" in c.sql)
    assert isinstance(viaje.params["referencia"], datetime) and viaje.params["nemonicos"] == ["A", "B"]
    assert "`bvl-analytics-2026.gold_analytics.mercado_valor_diario`" in viaje.sql and "SELECT *" not in viaje.sql


def test_workflows_gcp_argumento_y_estados():
    llamadas = {}

    class Cliente:
        def create_execution(self, parent, execution):
            llamadas.update(parent=parent, argumento=json.loads(execution.argument))
            return SimpleNamespace(name=f"{parent}/executions/abc")

        def get_execution(self, name):
            return SimpleNamespace(state=SimpleNamespace(name="FAILED"), result="", end_time=None,
                                   error=SimpleNamespace(payload="Quality: lote bloqueado", context=""))

    wf = WorkflowsGCP(cargar(ENTORNO), Cliente())
    nombre = wf.iniciar(dict(run_id="r1", attempt_id="1", landing_uri="gs://bucket-landing/x.json", sha256="0" * 64))
    assert llamadas["parent"] == "projects/bvl-analytics-2026/locations/southamerica-west1/workflows/wf-ingesta"
    assert "enable_final_gold_write" not in json.dumps(llamadas["argumento"]).lower()   # la App no autoriza
    estado = wf.estado(nombre)
    assert estado["estado"] == "FAILED" and "Quality" in estado["error"]


def test_riesgo_rutas_de_modelo_staging_y_run_id(monkeypatch):
    monkeypatch.delenv("ML_MODELS_URI", raising=False)
    base = ["--env", "gcp", "--version", "rf-v2", "--gold", "g1", "g2", "g3", "--run-id", "abc-123", "--attempt-id", "2"]
    a = riesgo.parse_args(base)
    assert a.model == "gs://bvl26-gold-7f3a9c/ml/modelos/rf-v2/abc-123_attempt_2"
    assert a.staging_dataset == "bvl-analytics-2026.ml_analytics_staging" and a.publicar_final is False
    with pytest.raises(SystemExit):
        riesgo.parse_args(base + ["--model", "gs://otro/sitio"])            # no se elige destino a mano
    with pytest.raises(SystemExit):
        riesgo.parse_args(base + ["--staging-dataset", "bvl-analytics-2026.gold_analytics"])
    monkeypatch.setenv("ENABLE_FINAL_GOLD_WRITE", "true")
    assert riesgo.parse_args(base + ["--load-model", "--model", "gs://m"]).publicar_final is True
    with pytest.raises(ValueError):
        riesgo.destino_modelo(SimpleNamespace(run_id="../x", attempt_id="1", models_root=None, env="gcp", version="v"))


def test_versiones_gold_contra_metadatos(tmp_path):
    class Cliente:
        def get_table(self, tabla):
            return SimpleNamespace(labels={"version_gold": "v7"} if "empresa" not in tabla else {})
    with pytest.raises(versiones_gold.VersionGoldError, match="etiqueta oficial"):
        versiones_gold.oficiales_gcp(Cliente(), "p", "gold_analytics")
    with pytest.raises(versiones_gold.VersionGoldError, match="no coinciden"):
        versiones_gold.verificar(["v7", "v7", "v6"], dict.fromkeys(versiones_gold.TABLAS, "v7"))
    assert versiones_gold.verificar(["V7"] * 3, dict.fromkeys(versiones_gold.TABLAS, "v7"))
    from scripts.ingestion.muestra import generate
    generate(tmp_path, 1)
    assert versiones_gold.oficiales_local(tmp_path) == dict.fromkeys(versiones_gold.TABLAS, "muestra1")


class _Escritor:
    def __init__(self, log):
        self.log, self.opts = log, {}

    def format(self, f):
        self.log.append(("format", f)); return self

    def option(self, k, v):
        self.opts[k] = v; return self

    def mode(self, m):
        self.log.append(("mode", m)); return self

    def save(self):
        self.log.append(("save", self.opts["table"]))


@pytest.mark.parametrize("final", [False, True])
def test_persist_gcp_staging_sin_borrado(monkeypatch, final):
    from google.cloud import bigquery
    log, consultas, cargas = [], [], []

    class Cliente:
        def __init__(self, project=None, location=None):
            pass

        def query(self, sql, job_config=None):
            consultas.append(sql)
            fila = SimpleNamespace(values=lambda: [None] * 20)
            return SimpleNamespace(result=lambda: [fila])

        def load_table_from_json(self, filas, tabla, job_config=None):
            cargas.append((tabla, job_config.write_disposition, filas))
            return SimpleNamespace(result=lambda: None)

        def delete_table(self, *a, **k):
            raise AssertionError("staging no debe borrarse")

    monkeypatch.setattr(bigquery, "Client", Cliente)
    preds = SimpleNamespace(write=_Escritor(log), columns=["nemonico", "fecha_corte", "horizonte_dias", "modelo_version",
                                                            "clase_predicha", "hash_features_entrada", *registro.VERS])
    args = SimpleNamespace(env="gcp", version="rf-v1", gold=["a", "b", "c"], attempt_id="3", publicar_final=final,
                           model="gs://bvl26-gold-7f3a9c/ml/modelos/rf-v1/r-1_attempt_3", project="bvl-analytics-2026",
                           gold_dataset="gold_analytics", staging_dataset="bvl-analytics-2026.ml_analytics_staging",
                           region="southamerica-west1")
    reporte = dict(modelo=dict(f1_alto=0.5, matriz=[]), baseline=dict(f1_alto=0.1, matriz=[]))
    registro.persist(preds, args, "r-1", reporte)
    assert ("mode", "errorifexists") in log
    assert ("save", "bvl-analytics-2026.ml_analytics_staging.ml_pred_r_1_a3") in log
    if final:
        assert "MERGE `bvl-analytics-2026.gold_analytics.ml_predicciones_riesgo`" in consultas[0]
        assert "BEGIN TRANSACTION" in consultas[0] and not cargas
    else:
        assert "MERGE" not in " ".join(consultas) and "INSERT" not in " ".join(consultas)
        tabla, disposicion, filas = cargas[0]
        assert tabla == "bvl-analytics-2026.ml_analytics_staging.ml_corridas_r_1_a3" and disposicion == "WRITE_EMPTY"


def test_registro_local_attempts_y_migracion(tmp_path):
    db = tmp_path / "ml.sqlite"
    with sqlite3.connect(db) as con:                         # contrato anterior: PK(run_id)
        con.execute(f"CREATE TABLE {registro.RUN} (run_id TEXT, fecha_ejecucion_utc TEXT, PRIMARY KEY(run_id))")
        con.execute(f"INSERT INTO {registro.RUN} VALUES ('viejo', '2026-01-01')")
    fila = dict(zip(registro.KEY, ["SIM0", "2024-05-02", 5, "v1"]), clase_predicha=0, hash_features_entrada="a",
                version_gold_mercado="1", version_gold_sab="1", version_gold_empresa="1")
    registro.local([fila], db, dict(run_id="r", attempt_id="1", estado="PROCESADO", fecha_ejecucion_utc="t1"))
    registro.local([fila], db, dict(run_id="r", attempt_id="2", estado="PUBLICADO", fecha_ejecucion_utc="t2"))
    with pytest.raises(sqlite3.IntegrityError):
        registro.local([fila], db, dict(run_id="r", attempt_id="2", estado="PUBLICADO", fecha_ejecucion_utc="t3"))
    with sqlite3.connect(db) as con:
        filas = con.execute(f"SELECT run_id, attempt_id, estado FROM {registro.RUN} ORDER BY run_id, attempt_id").fetchall()
    assert filas == [("r", "1", "PROCESADO"), ("r", "2", "PUBLICADO"), ("viejo", "1", None)]


def test_modo_solo_lectura_bigquery(tmp_path):
    from fastapi.testclient import TestClient
    from backend.api import crear_app
    from backend.servicios import ServicioBackend
    cfg = cargar(dict(BVL_ENV="local", BVL_LECTURAS="bigquery", BVL_LOCAL_ROOT=str(tmp_path)))
    assert cfg.lee_bigquery and not cfg.ingesta_habilitada
    srv = ServicioBackend(cfg, cliente_bigquery=object())
    assert isinstance(srv.consultas, ConsultasBigQuery)
    api = TestClient(crear_app(srv))
    assert api.get("/api/salud").json()["ingesta_habilitada"] is False
    r = api.post("/api/ingesta/cotizaciones-json", files={"archivo": ("a.json", b'{"Resultado": []}', "application/json")})
    assert r.status_code == 503 and "solo lectura" in r.json()["error"]
    assert not list(tmp_path.rglob("*.json"))                  # no se depositó nada
    with pytest.raises(Exception):
        cargar(dict(BVL_ENV="gcp", BVL_LECTURAS="local"))
