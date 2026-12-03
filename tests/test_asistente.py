"""Asistente de interpretación: herramientas sobre datos reales de la web, límites y errores (Gemini simulado)."""
from __future__ import annotations

from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from backend import asistente as A
from tests.test_pipeline_web import pipeline  # noqa: F401  (fixture: Gold + base ML local)


class _Modelos:
    """Simula client.models.generate_content: llama a las herramientas como lo haría Gemini (AFC)."""

    def __init__(self, fallar_primero=False):
        self.llamadas, self.fallar_primero = [], fallar_primero

    def generate_content(self, model, contents, config):
        from google.genai import errors
        self.llamadas.append(model)
        if self.fallar_primero and len(self.llamadas) == 1:
            raise errors.ServerError(503, {"error": {"code": 503, "message": "saturado", "status": "UNAVAILABLE"}})
        tools = {f.__name__: f for f in config.tools}
        riesgo = tools["riesgo_del_dia"]()
        modelo = tools["desempeno_modelo"]()
        texto = f"Corte {riesgo['fecha']}: {riesgo['evaluados']} evaluados. Diagnóstico: {bool(modelo)}"
        assert "Etiqueta" in config.system_instruction and contents[-1].role == "user"
        return SimpleNamespace(text=texto)


@pytest.fixture
def api(pipeline, monkeypatch):  # noqa: F811
    monkeypatch.setenv("ASISTENTE_MAX_POR_IP", "2")
    app = pipeline["api"].app
    a = app.state.asistente()
    a._cliente = SimpleNamespace(models=_Modelos())
    return pipeline["api"], a


def test_responde_con_datos_de_la_web(api):
    cliente, a = api
    assert cliente.get("/api/asistente/estado").json()["disponible"] is True
    r = cliente.post("/api/asistente", json=dict(pregunta="¿Qué valores miro hoy?", vista="resumen",
                                                  historial=[dict(rol="usuario", texto="hola"), dict(rol="asistente", texto="hola")]))
    assert r.status_code == 200, r.json()
    d = r.json()
    assert "evaluados" in d["respuesta"] and set(d["herramientas"]) >= {"riesgo_del_dia", "desempeno_modelo"}


def test_herramientas_devuelven_datos_reales(api):
    _, a = api
    h = {f.__name__: f for f in a.herramientas}
    r = h["riesgo_del_dia"]()
    assert r["evaluados"] > 0 and len(r["top_score"]) <= 15
    nem = r["top_score"][0]["nemonico"]
    assert h["historial_valor"](nem, 5)["filas"]
    assert "metricas" in h["desempeno_modelo"]() and "conteos" in h["alertas_evaluadas"]()
    assert h["estado_plataforma"]()["gold"]["gold_max"] and "kpis" in h["mercado_resumen"](10)


def test_respaldo_si_el_modelo_principal_esta_saturado(api):
    cliente, a = api
    a._cliente = SimpleNamespace(models=_Modelos(fallar_primero=True))
    d = cliente.post("/api/asistente", json=dict(pregunta="hola", vista="mercado")).json()
    assert d["modelo"] == A.modelos()[1]


def test_validaciones_y_limite_por_ip(api):
    cliente, a = api
    assert cliente.post("/api/asistente", json=dict(pregunta="  ")).status_code == 400
    assert cliente.post("/api/asistente", json=dict(pregunta="x" * 2000)).status_code == 400
    a.limitador = A.Limitador(2, 600, 100)
    codigos = [cliente.post("/api/asistente", json=dict(pregunta="hola")).status_code for _ in range(3)]
    assert codigos == [200, 200, 429]


def test_sin_clave_no_disponible(pipeline, monkeypatch, tmp_path):  # noqa: F811
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.setattr(A, "RAIZ", tmp_path)
    from backend.api import crear_app
    from backend.config import cargar
    from backend.servicios import ServicioBackend
    c = TestClient(crear_app(ServicioBackend(cargar())))
    assert c.get("/api/asistente/estado").json()["disponible"] is False
    assert c.post("/api/asistente", json=dict(pregunta="hola")).status_code == 503


def test_buscar_valores_sugiere_nemonico_parecido(api):
    _, a = api
    h = {f.__name__: f for f in a.herramientas}
    nem = h["riesgo_del_dia"]()["top_score"][0]["nemonico"]
    r = h["buscar_valores"](nem + "X")
    assert nem in r["parecidos"] + r["coincidencias"]
