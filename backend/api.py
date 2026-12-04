"""API FastAPI del backend BVL.

    python -m backend.api                         # web React en http://127.0.0.1:8080 · docs en /docs

Sirve la web React compilada (web/dist) y estos endpoints:
    GET  /api/salud
    GET  /api/{estado,resumen,serie,alertas,desempeno,empresas,...}   lecturas de la web React
    POST /api/ingesta/validar                  validación previa, no deposita nada
    POST /api/ingesta/cotizaciones-json        valida, deposita en landing, dispara el workflow
    GET  /api/ingesta/ejemplo                  JSON de prueba para la sesión siguiente (modo local)
    GET  /api/ingesta/estado/{run_id}          EN_PROCESO | RECHAZADO | PROCESADO | PUBLICADO
    GET  /api/indicadores/mercado              Gold mercado + SAB, antes vs. después de una ingesta
    GET  /api/analitica/{mercado|sab|empresas} analítica descriptiva Gold por periodo
    GET  /api/ml/predicciones                  ml_predicciones_riesgo (nemonico, fecha_corte, run_id)
    GET  /api/ml/metricas                      ml_corridas_registro + métricas por clase y baseline
Ningún endpoint escribe en Silver/Gold ni autoriza publicaciones.
En GCP se despliega con la cuenta sa-bvl-app y acceso autenticado (IAM); no se expone sin autenticación.
"""
from __future__ import annotations

import argparse
import os

from pathlib import Path

from fastapi import FastAPI, File, Query, Request, UploadFile
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles

from backend import servicios as S
from backend.config import ErrorConfiguracion
from scripts.integration import api as W
from scripts.integration import lectura as L
from scripts.integration.api import limpiar

DIST = Path(__file__).resolve().parents[1] / "web" / "dist"


def _json(cuerpo, status=200):
    return JSONResponse(limpiar(cuerpo), status_code=status, headers={"Cache-Control": "no-store"})


def crear_app(servicio: S.ServicioBackend | None = None, vistas: W.Servicio | None = None) -> FastAPI:
    app = FastAPI(title="BVL Analytics · Backend", version="1.0",
                  description="Ingesta JSON SMV, seguimiento por run_id, indicadores Gold y resultados ML.")
    estado = {"servicio": servicio}
    from fastapi.middleware.gzip import GZipMiddleware
    app.add_middleware(GZipMiddleware, minimum_size=2048)     # Mercado/Empresas pesan 1–2 MB sin comprimir

    def srv() -> S.ServicioBackend:
        if estado["servicio"] is None:
            estado["servicio"] = S.ServicioBackend()
        return estado["servicio"]

    errores = ((S.ErrorParametro, 400, "parametro"), (S.NoEncontrado, 404, "no_encontrado"),
               (ErrorConfiguracion, 503, "configuracion"), (L.MuestraNoGenerada, 503, "muestra"),
               (L.ErrorFuente, 503, "fuente"), (S.ErrorOrquestacion, 502, "workflow"), (S.ErrorOcupado, 409, "ocupado"))
    for tipo, codigo, etiqueta in errores:
        def manejador(request: Request, exc, codigo=codigo, etiqueta=etiqueta):
            return _json(dict(error=str(exc), tipo=etiqueta), codigo)
        app.add_exception_handler(tipo, manejador)

    async def leer(archivo: UploadFile) -> bytes:
        limite = srv().cfg.limite_bytes
        datos = await archivo.read(limite + 1)
        if len(datos) > limite:
            raise S.ErrorParametro(f"El límite por archivo es {limite // (1024 * 1024)} MiB.")
        return datos

    def nombre(archivo: UploadFile) -> str:
        n = (archivo.filename or "").replace("\\", "/").rsplit("/", 1)[-1]
        if not n or len(n) > 200:
            raise S.ErrorParametro("Nombre de archivo inválido.")
        return n

    lectura = {"servicio": vistas}

    def vistas_srv() -> W.Servicio:
        """Lecturas de la web React (riesgo, series, alertas, empresas) sobre la misma fuente del backend."""
        if lectura["servicio"] is None:
            cfg = srv().cfg
            if cfg.web_pipeline and not cfg.lee_bigquery:   # pipeline local de punta a punta (Gold + ML propios)
                from backend.pipeline_web import ServicioPipelineLocal
                lectura["servicio"] = ServicioPipelineLocal(cfg)
            elif cfg.ml_local:            # predicciones locales sobre Gold real hasta la publicación oficial
                from backend.ml_local import ServicioMLLocal
                lectura["servicio"] = ServicioMLLocal(cfg.ml_local)
            else:
                lectura["servicio"] = W.Servicio("bigquery" if cfg.lee_bigquery else "sample")
        return lectura["servicio"]

    @app.get("/api/salud")
    def salud():
        return _json(dict(ok=True, web=(DIST / "index.html").is_file(), **srv().configuracion()))

    def lectura_web(nombre):
        def endpoint(request: Request):
            try:
                s = vistas_srv()
            except L.ErrorFuente as exc:
                return _json(dict(error=str(exc), tipo="fuente"), 503)
            status, cuerpo = W.responder(s, nombre, dict(request.query_params))
            return JSONResponse(cuerpo, status_code=status, headers={"Cache-Control": "no-store"})
        endpoint.__name__ = f"web_{nombre}"
        return endpoint

    for n in W.RUTAS:
        app.add_api_route(f"/api/{n}", lectura_web(n), methods=["GET"], tags=["web (solo lectura)"])
    app.state.servicio, app.state.vistas = srv, vistas_srv

    @app.post("/api/refrescar", tags=["web (solo lectura)"])
    def refrescar():
        """Vacía la caché de lecturas; no reentrena, no predice, no escribe."""
        if lectura["servicio"] is not None:
            lectura["servicio"].refrescar()
        srv().__dict__.pop("_cache_analitica", None)
        return _json(dict(ok=True))

    @app.post("/api/ingesta/validar")
    async def validar(archivo: UploadFile = File(...)):
        return _json(srv().validar(await leer(archivo), nombre(archivo)))

    @app.post("/api/ingesta/cotizaciones-json")
    async def cargar(archivo: UploadFile = File(...)):
        datos = await leer(archivo)
        r = srv().cargar_cotizaciones(datos, nombre(archivo))
        if r["estado"] == S.RECHAZADO and not r.get("ejecucion"):
            return _json(r, 422)
        return _json(r, 200 if r.get("repetido") else 202)

    @app.get("/api/ingesta/ejemplo")
    def ejemplo_ingesta():
        """JSON SMV de prueba para la sesión siguiente a la última de Gold (solo modo local con ingesta)."""
        cfg = srv().cfg
        cfg.validar_ingesta()
        if cfg.es_gcp:
            raise S.ErrorParametro("El archivo de ejemplo solo existe en el modo local.")
        from backend.pipeline_web import ejemplo
        try:
            datos, info = ejemplo(cfg)
        except ValueError as exc:
            raise S.ErrorParametro(str(exc)) from exc
        from fastapi.responses import Response
        return Response(datos, media_type="application/json", headers={
            "Content-Disposition": 'attachment; filename="%s"' % info["nombre"], "Cache-Control": "no-store",
            "X-Fecha-Sesion": info["fecha"], "Access-Control-Expose-Headers": "X-Fecha-Sesion, Content-Disposition"})

    @app.get("/api/ingesta/estado/{run_id}")
    def estado_ingesta(run_id: str):
        return _json(srv().estado(run_id))

    @app.get("/api/indicadores/mercado")
    def indicadores(desde: str | None = None, hasta: str | None = None, nemonicos: str | None = None,
                    run_id: str | None = None, dias: int = Query(90, ge=1, le=3650), moneda: str | None = None):
        return _json(srv().indicadores_mercado(desde, hasta, nemonicos, run_id, dias, moneda))

    @app.get("/api/analitica/empresas/serie")
    def analitica_empresas_serie(empresas: str):
        """Evolución trimestral (ingresos, utilidad, ROE, margen, endeudamiento…) de hasta 4 empresas por RUC."""
        return _json(srv().serie_empresas(empresas))

    @app.get("/api/analitica/{tema}")
    def analitica(tema: str, desde: str | None = None, hasta: str | None = None):
        """Analítica descriptiva Gold: mercado (actividad, amplitud, distribución, riesgo-retorno),
        sab (concentración e intermediarios) o empresas (rentabilidad y endeudamiento)."""
        return _json(srv().analitica(tema, desde, hasta))

    @app.get("/api/ml/predicciones")
    def predicciones(nemonico: str | None = None, fecha_corte: str | None = None, run_id: str | None = None,
                     modelo_version: str | None = None, limite: int = Query(500, ge=1, le=5000)):
        return _json(srv().predicciones(nemonico, fecha_corte, run_id, modelo_version, limite))

    @app.get("/api/ml/metricas")
    def metricas(run_id: str | None = None, modelo_version: str | None = None):
        return _json(srv().metricas(run_id, modelo_version))

    # ------------------------------------------------------------ asistente de interpretación (Gemini)
    from backend.asistente import Asistente, ErrorAsistente
    asistente = {"a": None}

    def asis() -> Asistente:
        if asistente["a"] is None:
            asistente["a"] = Asistente(srv, vistas_srv, W.responder)
        return asistente["a"]
    app.state.asistente = asis

    @app.get("/api/asistente/estado")
    def asistente_estado():
        from backend.asistente import modelos
        return _json(dict(disponible=asis().disponible, modelo=modelos()[0]))

    @app.post("/api/asistente")
    async def asistente_preguntar(request: Request):
        try:
            cuerpo = await request.json()
        except ValueError:
            return _json(dict(error="Cuerpo JSON inválido.", tipo="parametro"), 400)
        ip = (request.headers.get("x-forwarded-for") or (request.client.host if request.client else "?")).split(",")[0].strip()
        try:
            from starlette.concurrency import run_in_threadpool
            r = await run_in_threadpool(asis().responder_pregunta, str(cuerpo.get("pregunta", "")),
                                        str(cuerpo.get("vista", "")), cuerpo.get("historial") or [],
                                        cuerpo.get("nav") or {}, ip)
        except ErrorAsistente as exc:
            return _json(dict(error=str(exc), tipo="asistente"), exc.codigo)
        return _json(r)

    # ------------------------------------------------------------ web React compilada (web/dist)
    if (DIST / "assets").is_dir():
        app.mount("/assets", StaticFiles(directory=DIST / "assets"), name="assets")

    @app.get("/{ruta:path}", include_in_schema=False)
    def web(ruta: str):
        if ruta.startswith("api/"):
            return _json(dict(error=f"No existe el endpoint /{ruta}.", tipo="no_encontrado"), 404)
        archivo = (DIST / ruta).resolve()
        if ruta and archivo.is_file() and DIST.resolve() in archivo.parents:
            return FileResponse(archivo)
        if (DIST / "index.html").is_file():
            return FileResponse(DIST / "index.html", headers={"Cache-Control": "no-cache"})
        return RedirectResponse("/docs")

    return app


app = crear_app()


@app.on_event("startup")
def _arranque():
    """Precarga al arrancar, tanto con `uvicorn backend.api:app` (Cloud Run) como con `python -m backend.api`."""
    if os.getenv("BVL_PRECALENTAR", "1") != "0":
        import threading
        threading.Thread(target=_precalentar, daemon=True).start()


def main():
    p = argparse.ArgumentParser(description="Backend BVL (FastAPI)")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=int(os.getenv("PORT", "8080")))
    a = p.parse_args()
    import threading
    import uvicorn
    print(f"BVL backend · BVL_ENV={os.getenv('BVL_ENV', 'local')} · web http://{a.host}:{a.port} · docs /docs")
    uvicorn.run(app, host=a.host, port=a.port, log_level="info")


def _precalentar():
    """Precarga en segundo plano lo que la web pide al abrir (Gold y ML oficiales), en paralelo."""
    from concurrent.futures import ThreadPoolExecutor
    try:
        s = app.state.servicio()
        if not s.cfg.lee_bigquery:
            return
        vistas = app.state.vistas()

        def ml():
            _, est = W.responder(vistas, "estado", {})
            v = est.get("version_defecto") or (est.get("versiones") or [None])[0]
            if not est.get("ml_disponible") or not v:
                return "sin ML"
            base = {"version": v, "horizonte": "5"}
            _, f = W.responder(vistas, "fechas", base)
            ultima = max(f.get("fechas") or [None], key=lambda x: x or "") if isinstance(f, dict) else None
            for n, q in (("nemonicos", base), ("resumen", {**base, "fecha": ultima} if ultima else base), ("alertas", base),
                         ("desempeno", base), ("corridas", {"n": "10"}), ("corridas", {"n": "5"})):
                W.responder(vistas, n, q)
            if ultima:
                W.responder(vistas, "empresas", {"fecha": ultima})
            s.metricas()
            return v

        with ThreadPoolExecutor(max_workers=2) as pool:
            gold, modelo = pool.submit(s.precalentar), pool.submit(ml)
            print(f"BVL backend · caché precargada: gold={gold.result()} ml={modelo.result()}", flush=True)
    except Exception as exc:  # noqa: BLE001
        print(f"BVL backend · precarga omitida: {exc}", flush=True)

if __name__ == "__main__":
    main()
