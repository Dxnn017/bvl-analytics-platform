"""Integración web React ↔ backend FastAPI: un solo servidor sirve la web y todas sus lecturas."""
import pandas as pd
from fastapi.testclient import TestClient

from backend import api as B
from scripts.integration import api as W
from tests.test_backend import plataforma  # noqa: F401 - fixture compartida


class _Vacia:
    """Fuente con Gold publicado pero sin corridas ML."""

    def catalogo_modelos(self):
        return pd.DataFrame(columns=["modelo_version", "horizonte_dias", "corte_min", "corte_max", "filas"])


class _Vistas:
    def __init__(self):
        self.refrescos = 0

    def estado(self, q):
        return dict(backend="bigquery", sintetico=False, ml_disponible=False, versiones=[], snapshot=q.get("snapshot"))

    def refrescar(self):
        self.refrescos += 1


def test_estado_sin_ml_no_bloquea_la_web(monkeypatch):
    srv = W.Servicio("sample")
    monkeypatch.setattr(srv, "fuente", lambda snapshot=None: (_Vacia(), dict(backend="bigquery", sintetico=False)))
    st, cuerpo = W.responder(srv, "estado", {})
    assert st == 200 and cuerpo["ml_disponible"] is False and cuerpo["versiones"] == []
    assert cuerpo["etiqueta"]["clases"] == ["BAJO", "MEDIO", "ALTO"] and "predicciones" in cuerpo["mensaje_ml"]


def test_backend_sirve_lecturas_de_la_web_y_la_spa(plataforma):
    vistas = _Vistas()
    api = TestClient(B.crear_app(plataforma["servicio"], vistas=vistas))
    r = api.get("/api/estado", params={"snapshot": "Lote 1"})
    assert r.status_code == 200 and r.json()["ml_disponible"] is False and r.json()["snapshot"] == "Lote 1"
    assert api.post("/api/refrescar").json() == {"ok": True} and vistas.refrescos == 1
    assert api.get("/api/salud").json()["ok"] is True
    noexiste = api.get("/api/no-existe")
    assert noexiste.status_code == 404 and noexiste.json()["tipo"] == "no_encontrado"
    assert api.get("/docs").status_code == 200                       # la documentación sigue accesible
    raiz = api.get("/", follow_redirects=False)
    if (B.DIST / "index.html").is_file():
        assert raiz.status_code == 200 and "<div id=\"root\">" in raiz.text
        assert api.get("/mercado").text == raiz.text                 # rutas de la SPA → index.html
    else:
        assert raiz.status_code in (302, 307) and raiz.headers["location"] == "/docs"
    assert "ErrorConfiguracion" not in api.get("/..%2F..%2Fbackend%2Fconfig.py").text   # sin salir de web/dist
