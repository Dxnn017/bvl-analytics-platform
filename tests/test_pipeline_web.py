"""Pipeline automático desde la web (BVL_WEB_PIPELINE=1): ejemplo, Gold con esquema completo y lecturas."""
from __future__ import annotations

import csv
import shutil
import json
from datetime import date
from pathlib import Path

import pandas as pd
import pytest
from fastapi.testclient import TestClient

from backend import orquestador_local
from backend.api import crear_app
from backend.config import RAIZ, cargar
from backend.pipeline_web import siguiente_sesion
from backend.servicios import ServicioBackend
from scripts.ingestion.muestra import generate
from scripts.integration.registro import local
from tests.conftest import predicciones


@pytest.fixture
def pipeline(tmp_path, monkeypatch):
    lote1 = tmp_path / "gold_base"
    generate(lote1, 1)
    (lote1 / "origen.json").write_text(json.dumps(dict(origen="bigquery")), encoding="utf-8")   # simula copia real
    db = tmp_path / "riesgo.sqlite"
    local([dict(r, run_id="run-inicial") for r in predicciones(lote1, "v1")], db,
          dict(run_id="run-inicial", tipo_ejecucion="local", modelo_version="v1", estado="PUBLICADO",
               fecha_ejecucion_utc="2026-11-27T00:00:00+00:00"))
    entorno = dict(BVL_ENV="local", BVL_LECTURAS="local", BVL_WEB_PIPELINE="1", BVL_LOCAL_ROOT=str(tmp_path / "plat"),
                   BVL_GOLD_BASE_DIR=str(lote1), ML_DB=str(db), ML_STAGING_DB=str(tmp_path / "stg.sqlite"),
                   LOCAL_WORKFLOW_AUTORUN="false", LOCAL_ML_ENABLED="false", ML_EVALUACION=str(tmp_path / "no.json"))
    for k, v in entorno.items():
        monkeypatch.setenv(k, v)
    monkeypatch.delenv("BVL_ML_LOCAL", raising=False)
    servicio = ServicioBackend(cargar())
    return dict(servicio=servicio, api=TestClient(crear_app(servicio)), raiz=tmp_path)


def test_siguiente_sesion_salta_fin_de_semana_y_feriados():
    assert siguiente_sesion(date(2025, 12, 31), date(2026, 12, 2)) == date(2026, 1, 2)     # 1 de enero feriado
    assert siguiente_sesion(date(2026, 1, 2), date(2026, 12, 2)) == date(2026, 1, 5)       # viernes → lunes
    assert siguiente_sesion(date(2026, 12, 1), date(2026, 12, 1)) is None                  # no genera fechas futuras


def test_ejemplo_se_procesa_y_la_web_lo_muestra(pipeline):
    api, srv = pipeline["api"], pipeline["servicio"]
    salud = api.get("/api/salud").json()
    assert salud["web_pipeline"] and salud["gold_real"] and salud["ingesta_habilitada"]
    est = api.get("/api/estado").json()
    assert est["backend"] == "pipeline_local" and est["sintetico"] is False

    r = api.get("/api/ingesta/ejemplo")
    assert r.status_code == 200
    fecha = r.headers["x-fecha-sesion"]
    v = api.post("/api/ingesta/validar", files={"archivo": ("e.json", r.content, "application/json")}).json()
    assert v["valido"], v["errores"]

    run_id = api.post("/api/ingesta/cotizaciones-json", files={"archivo": ("e.json", r.content, "application/json")}).json()["run_id"]
    orquestador_local.ejecutar(srv.manifiesto(run_id)["ejecucion"], srv.cfg)
    e = api.get(f"/api/ingesta/estado/{run_id}").json()
    assert e["estado"] == "PROCESADO", e
    gold = next(x for x in e["etapas"] if x["etapa"] == "GOLD")
    assert gold["nuevas"] == len(json.loads(r.content)["Resultado"]) and gold["corregidas"] == 0

    # La web (Mercado y vistas ML) lee el snapshot nuevo sin reiniciar el backend.
    m = api.get("/api/indicadores/mercado", params=dict(dias=10, run_id=run_id)).json()
    assert str(m["periodo"]["gold_max"])[:10] == fecha and m["comparacion"]["disponible"]
    assert api.get("/api/estado").json()["snapshot"] == run_id

    # Filas nuevas con derivados calculados y enteros sin ".0" (riesgo.py lee el CSV con FAILFAST).
    nuevo = pd.read_csv(pipeline["raiz"] / "plat/gold" / run_id / "mercado_valor_diario.csv", dtype=str)
    filas = nuevo[nuevo["fecha"] == fecha]
    assert len(filas) == gold["nuevas"] and not filas["retorno_diario_pct"].isna().any()
    with open(RAIZ / "config/diccionario_gold.csv", encoding="utf-8") as h:
        enteros = [r["columna"] for r in csv.DictReader(h) if r["producto"] == "mercado_valor_diario" and r["spark_type"] == "int"]
    for c in (c for c in enteros if c in nuevo):
        assert not nuevo[c].dropna().str.contains(r"\.").any(), c


def test_ejemplo_no_disponible_si_la_ingesta_esta_apagada(pipeline, monkeypatch):
    monkeypatch.setenv("BVL_INGESTA_DESHABILITADA", "1")
    api = TestClient(crear_app(ServicioBackend(cargar())))
    assert api.get("/api/ingesta/ejemplo").status_code == 503


# ------------------------------------------------------------------ cuarentena, depuración y persistencia

def test_valor_sin_ficha_queda_en_cuarentena_y_el_resto_entra(pipeline):
    api, srv = pipeline["api"], pipeline["servicio"]
    r = api.get("/api/ingesta/ejemplo")
    lote = json.loads(r.content)
    extra = dict(lote["Resultado"][0], Valor="NOEXISTE1", Descripcion="Valor sin ficha")
    lote["Resultado"].append(extra)
    cuerpo = json.dumps(lote).encode()
    run_id = api.post("/api/ingesta/cotizaciones-json", files={"archivo": ("e.json", cuerpo, "application/json")}).json()["run_id"]
    orquestador_local.ejecutar(srv.manifiesto(run_id)["ejecucion"], srv.cfg)
    e = api.get(f"/api/ingesta/estado/{run_id}").json()
    assert e["estado"] == "PROCESADO", e
    qa = next(x for x in e["etapas"] if x["etapa"] == "QUALITY")
    gold = next(x for x in e["etapas"] if x["etapa"] == "GOLD")
    assert qa["cuarentena"] == 1 and qa["valores_sin_ficha"] == ["NOEXISTE1"]
    assert gold["nuevas"] == len(lote["Resultado"]) - 1


class _Blob:
    def __init__(self, bucket, name):
        self.bucket, self.name, self.metadata = bucket, name, None

    def exists(self):
        return self.name in self.bucket.datos

    def reload(self):
        self.metadata = self.bucket.datos[self.name][1]

    def upload_from_string(self, datos, content_type=None):
        self.bucket.datos[self.name] = (bytes(datos), dict(self.metadata or {}))

    def download_as_bytes(self):
        return self.bucket.datos[self.name][0]

    def delete(self):
        del self.bucket.datos[self.name]


class _Bucket:
    def __init__(self):
        self.datos = {}

    def blob(self, name):
        return _Blob(self, name)

    def copy_blob(self, blob, _bucket, nombre):
        self.datos[nombre] = self.datos[blob.name]


def test_estado_se_guarda_en_gcs_y_se_restaura_tras_reinicio(pipeline, monkeypatch):
    from backend import persistencia
    bucket = _Bucket()
    monkeypatch.setenv("BVL_PIPELINE_BUCKET", "falso")
    monkeypatch.setenv("BVL_PIPELINE_BASE_ID", "base-1")
    monkeypatch.setattr(persistencia, "_blob", lambda n: bucket.blob(f"pipeline_web/{n}"))
    api, srv = pipeline["api"], pipeline["servicio"]
    raiz = Path(srv.cfg.raiz_local)
    for _ in range(2):        # dos lotes seguidos: el primer snapshot queda como "antes" del vigente
        r = api.get("/api/ingesta/ejemplo")
        run_id = api.post("/api/ingesta/cotizaciones-json", files={"archivo": ("e.json", r.content, "application/json")}).json()["run_id"]
        orquestador_local.ejecutar(srv.manifiesto(run_id)["ejecucion"], srv.cfg)
        assert api.get(f"/api/ingesta/estado/{run_id}").json()["estado"] == "PROCESADO"
    r = api.get("/api/ingesta/ejemplo")
    tercero = api.post("/api/ingesta/cotizaciones-json", files={"archivo": ("e.json", r.content, "application/json")}).json()["run_id"]
    orquestador_local.ejecutar(srv.manifiesto(tercero)["ejecucion"], srv.cfg)
    assert len([d for d in (raiz / "gold").iterdir() if d.is_dir()]) == 2          # vigente + anterior
    assert "pipeline_web/estado.tar.gz" in bucket.datos and not (raiz / persistencia.MARCA).exists()
    gold_max = api.get("/api/indicadores/mercado", params=dict(dias=5)).json()["periodo"]["gold_max"]

    # "Reinicio de la instancia": /tmp vacío → se restaura desde GCS y la web sigue mostrando el lote.
    shutil.rmtree(raiz)
    assert "restaurado" in persistencia.restaurar(raiz, "base-1")
    api2 = TestClient(crear_app(ServicioBackend(cargar())))
    assert api2.get("/api/indicadores/mercado", params=dict(dias=5)).json()["periodo"]["gold_max"] == gold_max
    assert api2.get(f"/api/ingesta/estado/{tercero}").json()["estado"] == "PROCESADO"

    # Base distinta (otro Gold/modelo): no se mezcla; el estado viejo queda archivado.
    assert "archivado" in persistencia.restaurar(raiz, "base-2")
    assert "pipeline_web/estado.tar.gz" not in bucket.datos and "pipeline_web/estado-base-1.tar.gz" in bucket.datos


def test_ejemplo_valido_aunque_gold_tenga_vacios(pipeline):
    """Gold real trae descripciones vacías y filas sin cierre: el ejemplo no debe llevar NaN (el contrato lo rechaza)."""
    base = pipeline["raiz"] / "gold_base" / "mercado_valor_diario.csv"
    m = pd.read_csv(base, dtype=str)
    m["descripcion"] = ""
    ultimo = m.sort_values("fecha").groupby("nemonico").tail(1).index
    m.loc[ultimo[:3], ["precio_cierre", "monto_negociado", "retorno_diario_pct"]] = ""
    m.to_csv(base, index=False)
    api = pipeline["api"]
    r = api.get("/api/ingesta/ejemplo")
    assert r.status_code == 200 and b"NaN" not in r.content
    v = api.post("/api/ingesta/validar", files={"archivo": ("e.json", r.content, "application/json")}).json()
    assert v["valido"], v["errores"]
