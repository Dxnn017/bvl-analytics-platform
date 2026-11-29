"""Cliente del backend para la App: HTTP (`BVL_BACKEND_URL`) o en proceso.

Ambos devuelven el mismo JSON que la API; la App no importa BigQuery, GCS ni Workflows.
"""
from __future__ import annotations

import os

from scripts.integration.api import limpiar


class ErrorBackend(Exception):
    def __init__(self, mensaje, status=500, cuerpo=None):
        super().__init__(mensaje)
        self.status, self.cuerpo = status, cuerpo or {}


class ClienteHTTP:
    modo = "http"

    def __init__(self, url: str, timeout: float = 60):
        import httpx
        self.url = url.rstrip("/")
        self.http = httpx.Client(base_url=self.url, timeout=timeout)

    def _r(self, metodo, ruta, permitidos=(), **kw):
        try:
            r = self.http.request(metodo, ruta, **kw)
        except Exception as exc:  # noqa: BLE001
            raise ErrorBackend(f"No se pudo contactar el backend en {self.url}: {exc}", 503) from exc
        cuerpo = r.json() if r.headers.get("content-type", "").startswith("application/json") else {}
        if r.status_code >= 400 and r.status_code not in permitidos:
            raise ErrorBackend(cuerpo.get("error") or f"HTTP {r.status_code}", r.status_code, cuerpo)
        return cuerpo

    @staticmethod
    def _p(**kw):
        return {k: v for k, v in kw.items() if v not in (None, "", [])}

    def salud(self):
        return self._r("GET", "/api/salud")

    def validar(self, contenido, nombre):
        return self._r("POST", "/api/ingesta/validar", files={"archivo": (nombre, contenido, "application/json")})

    def cargar(self, contenido, nombre):
        return self._r("POST", "/api/ingesta/cotizaciones-json", permitidos=(422,),
                       files={"archivo": (nombre, contenido, "application/json")})

    def estado(self, run_id):
        return self._r("GET", f"/api/ingesta/estado/{run_id}")

    def indicadores(self, desde=None, hasta=None, nemonicos=None, run_id=None, dias=90):
        return self._r("GET", "/api/indicadores/mercado", params=self._p(
            desde=desde, hasta=hasta, nemonicos=",".join(nemonicos) if nemonicos else None, run_id=run_id, dias=dias))

    def predicciones(self, nemonico=None, fecha_corte=None, run_id=None, modelo_version=None, limite=500):
        return self._r("GET", "/api/ml/predicciones", params=self._p(
            nemonico=nemonico, fecha_corte=fecha_corte, run_id=run_id, modelo_version=modelo_version, limite=limite))

    def metricas(self, run_id=None, modelo_version=None):
        return self._r("GET", "/api/ml/metricas", params=self._p(run_id=run_id, modelo_version=modelo_version))


class ClienteLocal:
    """Llama a los servicios en el mismo proceso con el mismo contrato de errores que la API."""
    modo = "en_proceso"

    def __init__(self, servicio=None):
        self._servicio = servicio

    @property
    def servicio(self):
        if self._servicio is None:
            from backend.servicios import ServicioBackend
            self._servicio = ServicioBackend()
        return self._servicio

    def _c(self, fn, *a, **kw):
        from backend import servicios as S
        from backend.config import ErrorConfiguracion
        from scripts.integration import lectura as L
        try:
            return limpiar(fn(*a, **kw))
        except S.ErrorParametro as exc:
            raise ErrorBackend(str(exc), 400) from exc
        except S.NoEncontrado as exc:
            raise ErrorBackend(str(exc), 404) from exc
        except (ErrorConfiguracion, L.ErrorFuente) as exc:
            raise ErrorBackend(str(exc), 503) from exc
        except S.ErrorOrquestacion as exc:
            raise ErrorBackend(str(exc), 502) from exc

    def salud(self):
        return self._c(lambda: dict(ok=True, **self.servicio.configuracion()))

    def validar(self, contenido, nombre):
        return self._c(lambda: self.servicio.validar(contenido, nombre))

    def cargar(self, contenido, nombre):
        return self._c(lambda: self.servicio.cargar_cotizaciones(contenido, nombre))

    def estado(self, run_id):
        return self._c(lambda: self.servicio.estado(run_id))

    def indicadores(self, desde=None, hasta=None, nemonicos=None, run_id=None, dias=90):
        return self._c(lambda: self.servicio.indicadores_mercado(desde, hasta, nemonicos, run_id, dias))

    def predicciones(self, nemonico=None, fecha_corte=None, run_id=None, modelo_version=None, limite=500):
        return self._c(lambda: self.servicio.predicciones(nemonico, fecha_corte, run_id, modelo_version, limite))

    def metricas(self, run_id=None, modelo_version=None):
        return self._c(lambda: self.servicio.metricas(run_id, modelo_version))


def crear(url: str | None = None):
    url = url if url is not None else os.getenv("BVL_BACKEND_URL")
    return ClienteHTTP(url) if url else ClienteLocal()
