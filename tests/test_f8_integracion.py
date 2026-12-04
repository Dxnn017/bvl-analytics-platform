"""Integración con los contratos F8 (pipeline-daniela) y Gold incremental (analytics-piero), sin GCP.

GCS y BigQuery se simulan. Se verifica que la app: usa la prevalidación y el receptor oficiales,
escribe solo un objeto create-only en landing/<fuente>/, no inventa run_id, no llama a
bvl-incremental-f8 y solo declara PUBLICADO con la confirmación oficial de Gold + BigQuery.
"""
import hashlib
import json
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from backend.almacen import AlmacenGCS
from backend.api import crear_app
from backend.config import cargar
from backend.seguimiento_gcp import SeguimientoGCP
from backend.servicios import ServicioBackend

BRONZE, CONTROL = "bvl26-bronze-7f3a9c", "bvl26-control-7f3a9c"
RUN = "bvl-cotizaciones-20261201-abcdef1234-20261201T100000Z"


class PreconditionFailed(Exception):
    code = 412


class Blob:
    def __init__(self, gcs, bucket, name):
        self.gcs, self.bucket_name, self.name = gcs, bucket, name
        self.generation = gcs.objetos.get((bucket, name), (None, None))[1]
        self.time_created = SimpleNamespace(isoformat=lambda: "2026-12-01T10:00:00+00:00")

    def upload_from_string(self, data, content_type=None, if_generation_match=None, **_):
        if if_generation_match == 0 and (self.bucket_name, self.name) in self.gcs.objetos:
            raise PreconditionFailed("412")
        self.gcs.gen += 1
        self.gcs.objetos[(self.bucket_name, self.name)] = (data if isinstance(data, bytes) else data.encode(), self.gcs.gen)
        self.generation = self.gcs.gen

    def download_as_bytes(self, **_):
        return self.gcs.objetos[(self.bucket_name, self.name)][0]


class Bucket:
    def __init__(self, gcs, name):
        self.gcs, self.name = gcs, name

    def blob(self, name, generation=None):
        return Blob(self.gcs, self.name, name)

    def get_blob(self, name):
        return Blob(self.gcs, self.name, name) if (self.name, name) in self.gcs.objetos else None


class GCS:
    def __init__(self):
        self.objetos, self.gen = {}, 1000

    def bucket(self, name):
        return Bucket(self, name)

    def list_blobs(self, bucket, prefix=""):
        return [Blob(self, b, n) for (b, n) in sorted(self.objetos) if b == bucket and n.startswith(prefix)]

    def poner(self, uri, doc):
        b, n = uri[5:].split("/", 1)
        self.gen += 1
        self.objetos[(b, n)] = (json.dumps(doc).encode(), self.gen)


class BQ:
    def __init__(self, version="v02-gold-incremental"):
        self.version = version

    def get_table(self, ref):
        return SimpleNamespace(labels={"version_gold": self.version})


def smv(cierre=101.0):
    fila = dict(FechaCotizacion="01/12/2026 00:00:00", Valor="SIM0", Descripcion="Valor SIM0",
                FechaAnterior="30/11/2026 00:00:00", Cierre_Anterior=100.0, Cierre_Actual=cierre, Apertura_Actual=100.0,
                Maxima_Actual=102.0, Minima_Actual=99.0, Promedio_Actual=100.5, Monto_Negociado=2500.0,
                FechaRegistro="01/12/2026 18:00:00")
    return json.dumps({"Resultado": [fila]}).encode()


def entorno(**extra):
    e = dict(BVL_ENV="gcp", BRONZE_LANDING_BUCKET=BRONZE, GCP_PROJECT="bvl-analytics-2026",
             RUN_INDEX_URI_TEMPLATE=f"gs://{CONTROL}/app/indice/preflight_id={{preflight_id}}.json",
             GOLD_RESULT_URI_TEMPLATE=f"gs://{CONTROL}/audit/gold/run_id={{run_id}}/resultado_run.json")
    e.update(extra)
    return e


@pytest.fixture
def f8():
    gcs, bq = GCS(), BQ()
    llamadas = []
    cfg = cargar(entorno())
    wf = SimpleNamespace(iniciar=lambda arg: llamadas.append(arg) or "projects/p/locations/r/workflows/w/executions/1")

    class Consultas:
        backend = "bigquery"

        def corridas(self, **_):
            import pandas as pd
            return pd.DataFrame()

    srv = ServicioBackend(cfg, almacen=AlmacenGCS(BRONZE, cfg.proyecto, cliente=gcs), workflows=wf, consultas=Consultas(),
                          seguimiento=SeguimientoGCP(cfg, gcs, bq))
    return SimpleNamespace(gcs=gcs, bq=bq, srv=srv, api=TestClient(crear_app(srv)), llamadas=llamadas)


def enviar(api, contenido, nombre="cotizaciones.json"):
    return api.post("/api/ingesta/cotizaciones-json", files={"archivo": (nombre, contenido, "application/json")})


def test_carga_va_al_landing_oficial_sin_run_id(f8):
    contenido = smv()
    r = enviar(f8.api, contenido)
    assert r.status_code == 202
    c = r.json()
    sha = hashlib.sha256(contenido).hexdigest()
    pid = f"smv-cotizaciones-{sha[:16]}"
    assert c["estado"] == "RECIBIDO" and c["fase"] == "LANDING_RECIBIDO_PENDIENTE_BRONZE"
    assert c["run_id"] is None and c["seguimiento_id"] == c["preflight_id"] == pid
    assert c["landing_uri"] == f"gs://{BRONZE}/landing/smv/cotizaciones/preflight_id={pid}/cotizaciones_{sha}.json"
    assert list(f8.gcs.objetos) == [(BRONZE, f"landing/smv/cotizaciones/preflight_id={pid}/cotizaciones_{sha}.json")]
    assert f8.llamadas == []                                      # sin workflow configurado no se dispara nada
    otra = enviar(f8.api, contenido).json()                       # mismo archivo: idempotente (412 create-only)
    assert otra["repetido"] is True and otra["preflight_id"] == pid and len(f8.gcs.objetos) == 1


def test_lote_invalido_no_escribe_nada(f8):
    r = enviar(f8.api, b'{"Resultado": []}')
    assert r.status_code == 422 and r.json()["estado"] == "RECHAZADO" and "Resultado vacio" in r.json()["motivo"]
    assert f8.gcs.objetos == {}


def test_duplicados_identicos_se_aceptan_y_se_cuentan(f8):
    fila = json.loads(smv())["Resultado"][0]
    r = f8.api.post("/api/ingesta/validar", files={"archivo": ("x.json", json.dumps({"Resultado": [fila, fila]}).encode(), "application/json")})
    assert r.json()["valido"] is True and r.json()["duplicados"] == 1 and r.json()["claves_unicas"] == 1


def test_workflow_de_ingesta_controlada_recibe_la_referencia_del_landing(f8):
    f8.srv.cfg = cargar(entorno(INGESTION_WORKFLOW_NAME="bvl-ingesta-controlada"))
    c = enviar(f8.api, smv(103.0)).json()
    arg = f8.llamadas[0]
    assert "run_id" not in arg and arg["preflight_id"] == c["preflight_id"] and arg["gcs_uri"] == c["landing_uri"]
    assert arg["generation"] == c["generation"] and arg["schema_version"] == "BVL-APP-LANDING-REFERENCIA-v1"


def test_la_app_no_puede_invocar_bvl_incremental_f8(f8):
    f8.srv.cfg = cargar(entorno(INGESTION_WORKFLOW_NAME="bvl-incremental-f8"))
    r = enviar(f8.api, smv())
    assert r.status_code == 503 and "job_args" in r.json()["error"] and f8.gcs.objetos == {}


def _ciclo(f8, silver_estado, conteos=None, gold=None, failure=False):
    c = enviar(f8.api, smv()).json()
    f8.gcs.poner(f"gs://{CONTROL}/app/indice/preflight_id={c['preflight_id']}.json", {"run_id": RUN, "attempt_id": "silver-a1"})
    base = f"gs://{CONTROL}/audit/silver/cotizaciones/run_id={RUN}/attempt_id=silver-a1/"
    if failure:
        f8.gcs.poner(base + "failure.json", {"estado": "FALLO", "publicado": False, "error_summary": "esquema Silver"})
    else:
        f8.gcs.poner(base + "result.json", {"estado": silver_estado, "publicado": False,
                                            "publicacion_quality_pendiente": silver_estado == "STAGING_VALIDADO_NO_PUBLICADO",
                                            "reporte_incremental": dict(conteos or {}, current="gs://bvl26-silver-7f3a9c/versions/x/")})
    if gold:
        f8.gcs.poner(f"gs://{CONTROL}/audit/gold/run_id={RUN}/resultado_run.json", {"report": dict(gold, run_id=RUN)})
    return f8.api.get(f"/api/ingesta/estado/{c['preflight_id']}").json()


def test_recibido_hasta_que_la_orquestacion_asigna_run_id(f8):
    c = enviar(f8.api, smv()).json()
    e = f8.api.get(f"/api/ingesta/estado/{c['preflight_id']}").json()
    assert e["estado"] == "RECIBIDO" and e["run_id"] is None
    assert [x["etapa"] for x in e["etapas"]] == ["LANDING", "BRONZE"] and e["etapas"][1]["estado"] == "PENDIENTE"


def test_silver_staging_validado_es_procesado_no_publicado(f8):
    e = _ciclo(f8, "STAGING_VALIDADO_NO_PUBLICADO", dict(filas_lote=56, nuevas=50, corregidas=0, sin_cambio=6, repetidas_lote=0))
    assert e["estado"] == "PROCESADO" and e["run_id"] == RUN and e["silver"]["conteos"]["nuevas"] == 50
    assert e["silver"]["publicacion_quality_pendiente"] is True and e["gold"] is None


@pytest.mark.parametrize("estado_silver,esperado", [("SIN_CAMBIOS", "SIN_CAMBIOS"), ("BLOQUEADO_CORRECCIONES", "RECHAZADO")])
def test_estados_terminales_silver(f8, estado_silver, esperado):
    assert _ciclo(f8, estado_silver)["estado"] == esperado


def test_fallo_silver_con_motivo(f8):
    e = _ciclo(f8, None, failure=True)
    assert e["estado"] == "RECHAZADO" and e["motivo"] == "esquema Silver"


GOLD_OK = dict(status="PUBLISHED", attempt_id="gold-bvl-20261201T100000Z",
               metrics=dict(inserted=56, updated=0, unchanged=83130, deleted=0),
               previous_gold_version="v01-gold-v3", applied_gold_version="v02-gold-incremental",
               bigquery_committed=True, visible_as_production=True, quality_verified=True, reconciliation_verified=True)


def test_publicado_solo_con_confirmacion_y_version_vigente(f8):
    e = _ciclo(f8, "STAGING_VALIDADO_NO_PUBLICADO", dict(nuevas=56), gold=GOLD_OK)
    assert e["estado"] == "PUBLICADO" and e["gold"]["metrics"]["inserted"] == 56
    assert e["etapas"][-1] == dict(etapa="BIGQUERY", estado="OK", detalle="version_gold vigente v02-gold-incremental")


@pytest.mark.parametrize("cambio", [dict(visible_as_production=False), dict(bigquery_committed=False),
                                    dict(applied_gold_version="otra-version"), dict(reconciliation_verified=False),
                                    dict(status="LOCAL_STAGING_READY"), dict(bigquery_committed="true"),
                                    dict(visible_as_production=1)])
def test_no_publicado_sin_confirmacion_oficial(f8, cambio):
    e = _ciclo(f8, "STAGING_VALIDADO_NO_PUBLICADO", dict(nuevas=50), gold=dict(GOLD_OK, **cambio))
    assert e["estado"] == "PROCESADO" and e["gold"]["publicado_confirmado"] is False


def test_resultado_gold_de_otro_run_no_se_acepta(f8):
    c = enviar(f8.api, smv()).json()
    f8.gcs.poner(f"gs://{CONTROL}/app/indice/preflight_id={c['preflight_id']}.json", {"run_id": RUN})
    f8.gcs.poner(f"gs://{CONTROL}/audit/silver/cotizaciones/run_id={RUN}/attempt_id=s1/result.json",
                 {"estado": "STAGING_VALIDADO_NO_PUBLICADO", "reporte_incremental": {}})
    f8.gcs.poner(f"gs://{CONTROL}/audit/gold/run_id={RUN}/resultado_run.json", {"report": dict(GOLD_OK)})   # sin run_id
    assert f8.api.get(f"/api/ingesta/estado/{c['preflight_id']}").status_code == 400


def test_seguimiento_por_run_id_oficial(f8):
    f8.gcs.poner(f"gs://{CONTROL}/audit/silver/cotizaciones/run_id={RUN}/attempt_id=a1/result.json",
                 {"estado": "SIN_CAMBIOS", "publicado": False, "reporte_incremental": {"nuevas": 0}})
    e = f8.api.get(f"/api/ingesta/estado/{RUN}").json()
    assert e["estado"] == "SIN_CAMBIOS" and e["run_id"] == RUN and e["preflight_id"] is None


def test_preflight_inexistente_404(f8):
    assert f8.api.get("/api/ingesta/estado/smv-cotizaciones-0123456789abcdef").status_code == 404
