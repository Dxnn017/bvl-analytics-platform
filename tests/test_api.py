"""API de solo lectura que alimenta la web React: misma lógica, ambos orígenes, errores claros."""
import json
import socket
import threading
import time
import urllib.error
import urllib.request

import pandas as pd

from scripts.integration import api
from tests.conftest import predicciones, publicar
from tests.test_bigquery_adapter import cliente  # noqa: F401  (fixture con cliente BigQuery simulado)

BASE = {"version": "v1", "horizonte": "5"}


def test_endpoints_muestra_lote2(proyecto):
    publicar(proyecto["db"], predicciones(proyecto["lote2"], "v1"), "run02")
    srv = api.Servicio("sample")
    st, estado = api.responder(srv, "estado", {})
    assert st == 200 and estado["sintetico"] and estado["snapshot"].startswith("Lote 2") and estado["aviso"] is None
    assert estado["etiqueta"] == dict(horizonte=5, umbral_alto=2.5, umbral_medio=1.0, clases=["BAJO", "MEDIO", "ALTO"], provisional=True)
    st, r = api.responder(srv, "resumen", BASE)
    assert st == 200 and r["fecha"] == "2024-07-02" == r["fechas"][0] and r["evaluados"] == 4
    assert r["alto"] == sum(v["clase"] == "ALTO" for v in r["valores"])
    st, s = api.responder(srv, "serie", {**BASE, "nemonico": "SIM0", "desde": "2024-05-25", "hasta": "2024-07-02"})
    assert st == 200 and s["integridad"]["duplicados"] == 0
    fechas = [f["fecha"] for f in s["filas"]]
    assert len(fechas) == len(set(fechas)) and set(s["sin_cotizacion"]).isdisjoint(fechas)   # no se inventan días
    st, a = api.responder(srv, "alertas", BASE)
    pend = [f for f in a["filas"] if f["resultado"] == "Pendiente de evaluación"]
    assert st == 200 and pend and all(f["movimiento_max_pct"] is None for f in pend)
    assert a["metricas"]["pendientes"] == len(pend) == a["conteos"]["Pendiente de evaluación"]
    st, p = api.responder(srv, "posterior", {"nemonico": "SIM0", "corte": "2024-07-02"})
    assert st == 200 and {d["situacion"] for d in p["dias"]} == {"Aún sin dato"}
    st, c = api.responder(srv, "corridas", {})
    assert st == 200 and [x["run_id"] for x in c["corridas"]][:1] == ["run02"]


def test_snapshot_lote1_avisa_y_correccion_visible(proyecto):
    srv = api.Servicio("sample")
    _, r1 = api.responder(srv, "resumen", {**BASE, "fecha": "2024-05-30"})
    publicar(proyecto["db"], predicciones(proyecto["lote2"], "v1"), "run02")
    _, r2 = api.responder(srv, "resumen", {**BASE, "fecha": "2024-05-30"})
    score = lambda r: next(v["score_riesgo"] for v in r["valores"] if v["nemonico"] == "SIM0")
    assert score(r2) > score(r1)                                                   # corrección reflejada sin reiniciar
    publicar(proyecto["db"], predicciones(proyecto["lote2"], "v1"), "run03")
    assert api.responder(srv, "resumen", {**BASE, "fecha": "2024-05-30"})[1] == r2   # repetir el lote: mismo resultado
    _, e = api.responder(srv, "estado", {"snapshot": "Lote 1 · data/sample"})
    assert "antes que las predicciones" in e["aviso"]
    _, r = api.responder(srv, "resumen", {**BASE, "fecha": "2024-07-02", "snapshot": "Lote 1 · data/sample"})
    assert r["hhi"] is None


def test_errores_en_espanol(proyecto, tmp_path, monkeypatch):
    srv = api.Servicio("sample")
    st, b = api.responder(srv, "serie", {**BASE, "nemonico": "SIM0", "desde": "2024-07-01", "hasta": "2024-06-01"})
    assert st == 400 and "posterior a la final" in b["error"]
    st, b = api.responder(srv, "resumen", {**BASE, "fecha": "ayer"})
    assert st == 400 and "no es válida" in b["error"]
    st, b = api.responder(srv, "resumen", {"version": "v1"})
    assert st == 400 and "horizonte" in b["error"]
    monkeypatch.setenv("ML_DB", str(tmp_path / "falta.sqlite"))
    st, b = api.responder(srv, "estado", {})
    assert st == 503 and b["tipo"] == "muestra" and "Aún no se generó" in b["error"]


def test_bigquery_simulado_y_sin_fallback(cliente):  # noqa: F811
    srv = api.Servicio("bigquery", cliente_bigquery=cliente)
    st, e = api.responder(srv, "estado", {})
    assert st == 200 and e["backend"] == "bigquery" and not e["sintetico"]
    st, r = api.responder(srv, "resumen", BASE)
    assert st == 200 and r["evaluados"] == 4 and r["hhi"] == 5200.0
    n = len(cliente.llamadas)
    api.responder(srv, "resumen", BASE)
    assert len(cliente.llamadas) == n                                              # caché TTL
    srv.refrescar()
    cliente.fallo = "403 Access Denied"
    st, b = api.responder(srv, "resumen", BASE)
    assert st == 503 and b["tipo"] == "fuente" and "403 Access Denied" in b["error"]


def test_servidor_http_real(proyecto):
    import uvicorn
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        puerto = s.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(api.crear_app(api.Servicio("sample")), host="127.0.0.1", port=puerto, log_level="error"))
    hilo = threading.Thread(target=server.run, daemon=True)
    hilo.start()
    try:
        for _ in range(100):
            if server.started:
                break
            time.sleep(0.05)
        with urllib.request.urlopen(f"http://127.0.0.1:{puerto}/api/resumen?version=v1&horizonte=5") as r:
            assert r.status == 200 and json.load(r)["evaluados"] == 4
        try:
            urllib.request.urlopen(f"http://127.0.0.1:{puerto}/api/serie?version=v1&horizonte=5&nemonico=SIM0&desde=x")
            raise AssertionError("debió fallar")
        except urllib.error.HTTPError as exc:
            assert exc.code == 400 and "no es válida" in json.load(exc)["error"]
    finally:
        server.should_exit = True
        hilo.join(5)


def test_limpiar_no_convierte_faltantes_en_cero():
    df = pd.DataFrame({"fecha": [pd.Timestamp("2024-01-02"), pd.NaT], "x": [1.5, float("nan")], "n": pd.array([1, None], dtype="Int64")})
    assert api.limpiar(df) == [{"fecha": "2024-01-02", "x": 1.5, "n": 1}, {"fecha": None, "x": None, "n": None}]


def test_desempeno_diagnostico_e_impacto(proyecto):
    publicar(proyecto["db"], predicciones(proyecto["lote2"], "v1"), "run02")
    srv = api.Servicio("sample")
    st, d = api.responder(srv, "desempeno", BASE)
    assert st == 200
    m = d["metricas"]
    assert sum(map(sum, d["matriz"])) == m["evaluados"] and m["aciertos"] + m["falsas_alarmas"] + m["omisiones"] + d["tn"] == m["evaluados"]
    assert abs(d["tasa_base"] - m["soporte_alto"] / m["evaluados"]) < 1e-12                       # tasa desde conteos
    assert d["diagnostico"]["estado"] in {"util", "cautela", "debil", "insuficiente"} and d["diagnostico"]["acciones"]
    assert all(h["impacto"] for h in d["diagnostico"]["hallazgos"])
    for s in d["semanal"]:                                                                        # por semana, sin promediar
        assert s["precision"] is None or abs(s["precision"] - s["aciertos"] / s["alertas"]) < 1e-12
    assert sum(c["n"] for c in d["por_clase"]) == m["evaluados"]
    st, uno = api.responder(srv, "desempeno", {**BASE, "nemonico": "SIM1"})
    assert uno["diagnostico"]["estado"] == "insuficiente"                                         # muestra pequeña


def test_diagnostico_reglas():
    filas, dias = [], pd.date_range("2024-05-01", periods=80)
    for i in range(80):   # 20 ALTO reales; el modelo acierta 16 y da 4 falsas alarmas
        real = 2 if i < 20 else 0
        pred = 2 if i < 16 or 20 <= i < 24 else 0
        filas.append(dict(nemonico=f"N{i % 4}", fecha_corte=dias[i], clase_predicha=pred,
                          clase_observada=float(real), evaluable=True, resultado=None))
    ev = pd.DataFrame(filas)
    ev["resultado"] = [("Acierto" if p == 2 and o == 2 else "Falsa alarma" if p == 2 else "Movimiento alto sin alerta" if o == 2
                        else "Sin alerta ni movimiento alto") for p, o in zip(ev.clase_predicha, ev.clase_observada)]
    d = api.analizar_desempeno(ev)
    assert d["diagnostico"]["estado"] == "util" and round(d["lift"], 2) == 3.2
    assert api.analizar_desempeno(ev, dict(f1=0.99))["diagnostico"]["estado"] != "util"           # degradación frente al entrenamiento
    assert api.analizar_desempeno(ev.head(0))["diagnostico"]["estado"] == "insuficiente"
