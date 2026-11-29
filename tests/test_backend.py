"""Backend en modo local: carga JSON SMV, rechazo, seguimiento por run_id y refresco tras la ingesta.

No contacta GCP: el workflow local se ejecuta en el mismo proceso y el job ML se reemplaza
por la publicación del registro (misma rutina que usa el pipeline).
"""
import json
from pathlib import Path

import pandas as pd
import pytest
from fastapi.testclient import TestClient

from backend import orquestador_local
from backend.api import crear_app
from backend.config import cargar
from backend.servicios import ServicioBackend
from scripts.ingestion.muestra import generate
from scripts.integration.registro import local
from tests.conftest import predicciones


def smv(filas):
    return json.dumps({"Resultado": [dict(
        FechaCotizacion=f"{fecha} 00:00:00", Valor=valor, Descripcion=f"Valor {valor}", FechaAnterior=f"{anterior} 00:00:00",
        Cierre_Anterior=ant, Cierre_Actual=cierre, Apertura_Actual=ant, Maxima_Actual=max(ant, cierre) * 1.01,
        Minima_Actual=min(ant, cierre) * 0.99, Promedio_Actual=(ant + cierre) / 2, Monto_Negociado=monto,
        FechaRegistro=f"{fecha} 18:00:00") for valor, fecha, anterior, ant, cierre, monto in filas]}).encode()


@pytest.fixture
def plataforma(tmp_path, monkeypatch):
    lote1 = tmp_path / "data/sample"
    generate(lote1, 1)
    db, staging = tmp_path / "outputs/riesgo.sqlite", tmp_path / "outputs/ml_staging.sqlite"
    local([dict(r, run_id="run-inicial") for r in predicciones(lote1, "v1")], db,
          dict(run_id="run-inicial", tipo_ejecucion="local", modelo_version="v1", estado="PUBLICADO",
               fecha_ejecucion_utc="2026-11-27T00:00:00+00:00"))
    entorno = dict(BVL_ENV="local", BVL_LOCAL_ROOT=str(tmp_path / "plataforma"), BVL_GOLD_BASE_DIR=str(lote1),
                   ML_DB=str(db), ML_STAGING_DB=str(staging), LOCAL_WORKFLOW_AUTORUN="false",
                   LOCAL_ML_ENABLED="false", ML_EVALUACION=str(tmp_path / "no-existe.json"))
    for k, v in entorno.items():
        monkeypatch.setenv(k, v)
    monkeypatch.delenv("BVL_BACKEND_URL", raising=False)
    monkeypatch.delenv("ENABLE_FINAL_GOLD_WRITE", raising=False)
    servicio = ServicioBackend(cargar())
    m = pd.read_csv(lote1 / "mercado_valor_diario.csv")
    ultimo = m[m["nemonico"] == "SIM0"].sort_values("fecha").iloc[-1]
    return dict(raiz=tmp_path, db=db, staging=staging, lote1=lote1, servicio=servicio,
                api=TestClient(crear_app(servicio)), max_fecha=m["fecha"].max(), ultimo_sim0=ultimo)


def enviar(api, contenido, nombre="cotizaciones.json"):
    return api.post("/api/ingesta/cotizaciones-json", files={"archivo": (nombre, contenido, "application/json")})


def procesar(p, run_id):
    man = p["servicio"].manifiesto(run_id)
    return orquestador_local.ejecutar(man["ejecucion"], p["servicio"].cfg)


def lote_valido(p):
    """Nuevo día (01/07/2024) para SIM0 y SIM1 + corrección del último cierre de SIM2."""
    m = pd.read_csv(p["lote1"] / "mercado_valor_diario.csv")
    sim2 = m[m["nemonico"] == "SIM2"].sort_values("fecha").iloc[-1]
    f2 = pd.Timestamp(sim2["fecha"]).strftime("%d/%m/%Y")
    return smv([("SIM0", "01/07/2024", "28/06/2024", 100.0, 103.5, 30000),
                ("SIM1", "01/07/2024", "28/06/2024", 100.0, 99.0, 20000),
                ("SIM2", f2, "01/01/2024", float(sim2["precio_anterior"]), float(sim2["precio_cierre"]) * 1.05, 15000)])


def test_carga_json_valido_y_seguimiento(plataforma):
    p = plataforma
    contenido = lote_valido(p)
    r = enviar(p["api"], contenido)
    assert r.status_code == 202, r.text
    cuerpo = r.json()
    run_id = cuerpo["run_id"]
    assert cuerpo["estado"] == "EN_PROCESO" and cuerpo["solicitado_utc"] and cuerpo["ejecucion"]
    landing = Path(cuerpo["landing_uri"])
    assert landing.read_bytes() == contenido and f"run_id={run_id}" in landing.as_posix()
    assert p["api"].get(f"/api/ingesta/estado/{run_id}").json()["estado"] == "EN_PROCESO"

    procesar(p, run_id)
    e = p["api"].get(f"/api/ingesta/estado/{run_id}").json()
    assert e["estado"] == "PROCESADO" and e["motivo"] is None
    assert [x["etapa"] for x in e["etapas"]][:4] == ["BRONZE", "SILVER", "QUALITY", "GOLD"]
    assert (p["raiz"] / "plataforma/bronze/smv/cotizaciones" / f"cotizaciones_{cuerpo['sha256']}.json").is_file()

    repetido = enviar(p["api"], contenido)                       # idempotente: mismo run_id
    assert repetido.status_code == 200 and repetido.json()["run_id"] == run_id and repetido.json()["repetido"]
    assert p["api"].get("/api/ingesta/estado/no-existe").status_code == 404


@pytest.mark.parametrize("contenido,nombre,fragmento", [
    (b'{"Datos": []}', "lote.json", "Resultado"),
    (b'{"Resultado": [', "lote.json", "JSON UTF-8"),
    (None, "lote.json", "conflicto de contenido"),          # misma fecha+valor con contenido distinto (contrato F8)
    (b'{"Resultado": []}', "lote.csv", ".json"),
])
def test_json_invalido_rechazado(plataforma, contenido, nombre, fragmento):
    p = plataforma
    if contenido is None:
        contenido = smv([("SIM0", "01/07/2024", "28/06/2024", 100.0, 101.0, 1),
                         ("SIM0", "01/07/2024", "28/06/2024", 100.0, 102.0, 1)])
    r = enviar(p["api"], contenido, nombre)
    assert r.status_code == 422
    cuerpo = r.json()
    assert cuerpo["estado"] == "RECHAZADO" and fragmento in cuerpo["motivo"] and cuerpo["landing_uri"] is None
    e = p["api"].get(f"/api/ingesta/estado/{cuerpo['run_id']}").json()
    assert e["estado"] == "RECHAZADO" and e["fase"] == "VALIDACION_ENTRADA"
    landing = p["raiz"] / "plataforma/landing/smv/cotizaciones/landing"
    assert not list(landing.glob("run_id=*"))                  # nada entra a Bronze


def test_quality_rechaza_valor_sin_ficha(plataforma):
    p = plataforma
    r = enviar(p["api"], smv([("NOEXISTE", "01/07/2024", "28/06/2024", 10.0, 11.0, 5)]))
    assert r.status_code == 202
    procesar(p, r.json()["run_id"])
    e = p["api"].get(f"/api/ingesta/estado/{r.json()['run_id']}").json()
    assert e["estado"] == "RECHAZADO" and e["fase"] == "QUALITY" and "NOEXISTE" in e["motivo"]
    assert not (p["raiz"] / "plataforma/gold/ACTUAL.json").exists()   # Gold vigente intacto


def test_refresco_de_indicadores_y_predicciones_tras_ingesta(plataforma):
    p = plataforma
    api = p["api"]
    antes = api.get("/api/indicadores/mercado", params=dict(dias=30)).json()
    assert antes["kpis"]["fecha"] == p["max_fecha"] and not antes["comparacion"]["disponible"]
    assert all(v["volatilidad_20d_pct"] is not None for v in antes["kpis"]["por_valor"])

    run_id = enviar(api, lote_valido(p)).json()["run_id"]
    procesar(p, run_id)
    despues = api.get("/api/indicadores/mercado", params=dict(dias=30, run_id=run_id)).json()
    assert despues["kpis"]["fecha"] == "2024-07-01"
    assert despues["kpis"]["valores_con_cotizacion"] == 2
    assert despues["kpis"]["valores_al_alza"] == 1 and despues["kpis"]["valores_a_la_baja"] == 1
    assert despues["kpis"]["mayor_alza"]["nemonico"] == "SIM0"
    assert abs(despues["kpis"]["mayor_alza"]["valor"] - 3.5) < 1e-9     # retorno de la fuente, no recalculado de Gold
    comp = despues["comparacion"]
    assert comp["disponible"] and comp["modo"] == "snapshots" and comp["run_id"] == run_id
    assert comp["valores_cambiados"] == ["SIM0", "SIM1", "SIM2"]
    assert (comp["total_nuevas"], comp["total_corregidas"], comp["total_retiradas"]) == (2, 1, 0)
    fila = next(v for v in comp["por_valor"] if v["nemonico"] == "SIM0")
    assert fila["ultima_fecha_despues"] == "2024-07-01" and fila["cierre_despues"] == 103.5

    # Job ML del workflow sin publicación final → staging → PROCESADO
    gold = json.loads((p["raiz"] / "plataforma/gold/ACTUAL.json").read_text())["dir"]
    filas = [dict(r, run_id=run_id) for r in predicciones(gold, "v1")]
    reporte = dict(corte="2024-04-30", clase_baseline=0.0,
                   modelo=dict(matriz=[[50, 5, 1], [6, 20, 4], [2, 3, 9]], f1_alto=0.6),
                   baseline=dict(matriz=[[56, 0, 0], [30, 0, 0], [14, 0, 0]], f1_alto=0.0))
    log = dict(run_id=run_id, attempt_id="1", tipo_ejecucion="local", modelo_version="v1",
               f1_clase_minoritaria=0.6, f1_baseline_minoritaria=0.0, metricas_json=json.dumps(reporte),
               fecha_ejecucion_utc="2026-11-28T10:00:00+00:00")
    local(filas, p["staging"], dict(log, estado="PROCESADO"))
    e = api.get(f"/api/ingesta/estado/{run_id}").json()
    assert e["estado"] == "PROCESADO" and {m["capa"] for m in e["ml"]} == {"staging"}
    staging = api.get("/api/ml/predicciones", params=dict(run_id=run_id)).json()
    assert staging["total"] > 0 and staging["publicadas"] is False and staging["capa"] == "staging"   # visibles, marcadas no publicadas
    assert api.get("/api/ml/predicciones", params=dict(modelo_version="v1")).json()["filas"][0]["run_id"] != run_id

    # Reintento con publicación final → PUBLICADO y la App ve las predicciones nuevas
    local(filas, p["db"], dict(log, attempt_id="2", estado="PUBLICADO", fecha_ejecucion_utc="2026-11-28T10:05:00+00:00"))
    e = api.get(f"/api/ingesta/estado/{run_id}").json()
    assert e["estado"] == "PUBLICADO" and e["fase"] == "ML_PUBLICADO_GOLD"
    pred = api.get("/api/ml/predicciones", params=dict(modelo_version="v1")).json()
    assert pred["filas"][0]["fecha_corte"] == "2024-07-01" and pred["fechas_corte"][0] == "2024-07-01"
    assert {f["run_id"] for f in pred["filas"]} == {run_id}
    por_run = api.get("/api/ml/predicciones", params=dict(run_id=run_id, nemonico="SIM0")).json()
    assert por_run["total"] > 0 and {f["nemonico"] for f in por_run["filas"]} == {"SIM0"}
    met = api.get("/api/ml/metricas", params=dict(run_id=run_id)).json()
    assert met["seleccionada"]["run_id"] == run_id and met["seleccionada"]["attempt_id"] == "2"
    alto = next(c for c in met["entrenamiento"]["modelo"] if c["clase"] == "ALTO")
    assert alto["soporte"] == 14 and abs(alto["recall"] - 9 / 14) < 1e-9
    assert next(c for c in met["entrenamiento"]["baseline"] if c["clase"] == "ALTO")["recall"] == 0
    assert met["seguimiento"]["alto"]["evaluados"] > 0
    assert api.get("/api/ml/predicciones", params=dict(run_id="mal id!")).status_code == 400


def test_configuracion_gcp_incompleta(plataforma, monkeypatch):
    monkeypatch.setenv("BVL_ENV", "gcp")
    monkeypatch.delenv("BRONZE_LANDING_BUCKET", raising=False)
    servicio = ServicioBackend(cargar(), almacen=object(), workflows=object(), consultas=object())
    r = TestClient(crear_app(servicio)).post("/api/ingesta/cotizaciones-json",
                                             files={"archivo": ("a.json", b"{}", "application/json")})
    assert r.status_code == 503 and "BRONZE_LANDING_BUCKET" in r.json()["error"]
