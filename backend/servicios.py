"""Servicios del backend reutilizables por FastAPI y por Streamlit (en proceso o vía HTTP).

Flujo de ingesta: validar → depositar el original en el landing autorizado (sin sobrescribir)
→ disparar el workflow con `run_id` → guardar el manifiesto de control.
Estados de seguimiento:
    EN_PROCESO  workflow en cola o ejecutándose
    RECHAZADO   validación de entrada, Quality o falla del workflow (con motivo)
    PROCESADO   workflow terminado: Bronze→Silver→Gold y ML en staging, sin publicación final
    PUBLICADO   la corrida ML del run_id figura en gold_analytics.ml_corridas_registro
El backend no publica ni autoriza publicaciones: solo lee esos resultados.
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import numpy as np
import pandas as pd

from backend import almacen as A
from backend import analitica as An
from backend import consultas as C
from backend import indicadores as I
from backend import orquestacion as O
from backend.config import RAIZ, Config, ErrorConfiguracion, cargar
from backend.validacion import validar_json
from scripts.integration import lectura as L
from scripts.processing.etiqueta import CLASES, HORIZON

EN_PROCESO, RECHAZADO, PROCESADO, PUBLICADO = "EN_PROCESO", "RECHAZADO", "PROCESADO", "PUBLICADO"


class NoEncontrado(LookupError):
    pass


class ErrorParametro(ValueError):
    pass


class ErrorOrquestacion(RuntimeError):
    pass


class ErrorOcupado(RuntimeError):
    """El pipeline de la web procesa otro lote (modo BVL_WEB_PIPELINE: uno a la vez)."""


def _ahora():
    return datetime.now(timezone.utc).isoformat()


# Sesiones mínimas de la ventana por defecto de Mercado (series, velas y volatilidad).
MIN_SESIONES = 60

def _fecha(v, nombre):
    if v in (None, ""):
        return None
    try:
        return pd.Timestamp(v).normalize()
    except (ValueError, TypeError) as exc:
        raise ErrorParametro(f"La fecha '{nombre}' no es válida: {v}. Usa AAAA-MM-DD.") from exc


def _run_id(run_id):
    if not run_id or not C.RUN_ID.match(str(run_id)):
        raise ErrorParametro("run_id inválido: usa letras, dígitos, '-' o '_' (máx. 64).")
    return str(run_id)


def _registros(df: pd.DataFrame) -> list[dict]:
    return [] if df is None or df.empty else df.astype(object).where(df.notna(), None).to_dict("records")


class ServicioBackend:
    def __init__(self, cfg: Config | None = None, almacen=None, workflows=None, consultas=None,
                 cliente_bigquery=None, seguimiento=None):
        self.cfg = cfg or cargar()
        if almacen is None:
            almacen = (A.AlmacenGCS(self.cfg.bronze_landing_bucket, self.cfg.proyecto) if self.cfg.es_gcp
                       else A.AlmacenLocal(Path(self.cfg.raiz_local) / "landing"))
        self.almacen = almacen
        self.workflows = workflows or O.crear(self.cfg)
        self.consultas = consultas or C.crear(self.cfg, cliente_bigquery)
        if seguimiento is None and self.cfg.es_gcp:
            from backend.seguimiento_gcp import SeguimientoGCP
            seguimiento = SeguimientoGCP(self.cfg, getattr(almacen, "_cliente", None), cliente_bigquery)
        self.seguimiento = seguimiento

    # ------------------------------------------------------------ rutas de control
    def _prefijo(self, fuente: str | None = None) -> str:
        """Prefijo del landing; con {fuente} (contrato F8) queda landing/smv/cotizaciones o landing/bvl/cotizaciones."""
        p = self.cfg.bronze_landing_prefix
        return p.format(fuente=fuente or "cotizaciones") if "{fuente}" in p else p

    def _pref(self, ruta):
        return f"{self._prefijo()}/{ruta}"

    def _ruta_manifiesto(self, run_id):
        return self._pref(f"_control/run_id={run_id}.json")

    def manifiesto(self, run_id) -> dict | None:
        return A.leer_json(self.almacen, self._ruta_manifiesto(_run_id(run_id)))

    def configuracion(self) -> dict:
        return self.cfg.publico()

    # ------------------------------------------------------------------ ingesta
    def validar(self, contenido: bytes, nombre: str) -> dict:
        return validar_json(contenido, nombre, self.cfg.limite_bytes)

    def cargar_cotizaciones(self, contenido: bytes, nombre: str) -> dict:
        self.cfg.validar_ingesta()
        informe = self.validar(contenido, nombre)
        if self.cfg.es_gcp:
            return self._cargar_gcp(contenido, nombre, informe)
        r = self._cargar_local(contenido, nombre, informe)
        return dict(r, seguimiento_id=r["run_id"])

    def _cargar_gcp(self, contenido: bytes, nombre: str, informe: dict) -> dict:
        """Contrato F8: prevalidación oficial + recibir_lote (landing create-only). Sin run_id oficial:
        lo asigna la orquestación aprobada por Quality al promover el lote a Bronze."""
        from scripts.ingestion.recibir_cotizaciones_landing import recibir_lote
        resumen = {k: v for k, v in informe.items() if k != "vista_previa"}
        creado = _ahora()
        base = dict(run_id=None, nombre_archivo=nombre, sha256=informe["sha256"], solicitado_utc=creado,
                    informe=resumen, env=self.cfg.env, ejecucion=None)
        if not informe["valido"]:
            return dict(base, seguimiento_id=None, preflight_id=None, estado=RECHAZADO, fase="PREVALIDACION_F8",
                        motivo="; ".join(informe["errores"]), landing_uri=None, repetido=False)
        pid, fuente = informe["preflight_id"], informe["fuente"]
        prefijo = self._prefijo(fuente)
        objeto = f"{prefijo}/preflight_id={pid}/cotizaciones_{informe['sha256']}.json"
        uri = f"gs://{self.cfg.bronze_landing_bucket}/{objeto}"
        repetido = False
        try:
            rec = recibir_lote(contenido, nombre, storage_client=self.almacen.cliente,
                               bucket_name=self.cfg.bronze_landing_bucket, object_name=objeto, allowed_prefix=prefijo)
            generacion = rec["generation"]
        except Exception as exc:  # noqa: BLE001
            if getattr(exc, "code", None) != 412 and type(exc).__name__ != "PreconditionFailed":
                raise
            repetido = True        # mismo contenido (mismo preflight_id/SHA): ya estaba en el landing
            generacion = self.almacen.generacion(objeto)
        ejecucion = None
        if self.cfg.workflow_nombre and not repetido:
            argumento = dict(schema_version="BVL-APP-LANDING-REFERENCIA-v1", preflight_id=pid, fuente=fuente,
                             gcs_uri=uri, generation=generacion, sha256=informe["sha256"], nombre_archivo=nombre,
                             registros_recibidos=informe["recibidos"], solicitado_utc=creado, origen="bvl-app")
            try:
                ejecucion = self.workflows.iniciar(argumento)
            except Exception as exc:  # noqa: BLE001
                raise ErrorOrquestacion(f"El lote quedó en el landing ({uri}) pero no se pudo iniciar el workflow: {exc}") from exc
        return dict(base, seguimiento_id=pid, preflight_id=pid, fuente=fuente, estado="RECIBIDO",
                    fase="LANDING_RECIBIDO_PENDIENTE_BRONZE", motivo=None, landing_uri=uri, generation=generacion,
                    ejecucion=ejecucion, repetido=repetido)

    def _cargar_local(self, contenido: bytes, nombre: str, informe: dict) -> dict:
        resumen = {k: v for k, v in informe.items() if k != "vista_previa"}
        creado = _ahora()
        if not informe["valido"]:
            run_id = uuid4().hex
            man = dict(run_id=run_id, estado=RECHAZADO, fase="VALIDACION_ENTRADA", motivo="; ".join(informe["errores"]),
                       nombre_archivo=nombre, sha256=informe["sha256"], solicitado_utc=creado, informe=resumen,
                       ejecucion=None, landing_uri=None, env=self.cfg.env)
            self.almacen.crear(self._ruta_manifiesto(run_id), json.dumps(man).encode())
            return dict(man, repetido=False)
        sha = informe["sha256"]
        indice_ruta = self._pref(f"_control/sha256={sha}.json")
        indice = A.leer_json(self.almacen, indice_ruta)
        if indice is None:
            run_id = uuid4().hex
            try:
                self.almacen.crear(indice_ruta, json.dumps(dict(run_id=run_id, creado=creado)).encode())
            except A.ObjetoExistente:                       # otra solicitud ganó la carrera
                indice = A.leer_json(self.almacen, indice_ruta)
        if indice is not None:
            run_id = indice["run_id"]
            previo = A.leer_json(self.almacen, self._ruta_manifiesto(run_id))
            if previo is not None:                         # mismo archivo: idempotente
                return dict(previo, estado=self.estado(run_id)["estado"], repetido=True)
        if self.cfg.web_pipeline and hasattr(self.workflows, "en_curso"):
            from backend import persistencia
            ocupado = self.workflows.en_curso() or ("guardando el lote anterior" if persistencia.ocupado(self.cfg.raiz_local) else None)
            if ocupado and ocupado != run_id:
                raise ErrorOcupado(f"Hay un lote en proceso (run_id {ocupado}). Espera a que termine (≈1–2 min) y vuelve a enviar.")
        ruta = self._pref(f"run_id={run_id}/cotizaciones_{sha}.json")
        try:
            landing = self.almacen.crear(ruta, contenido, metadatos=dict(run_id=run_id, sha256=sha, origen="bvl-app"))
        except A.ObjetoExistente:
            landing = self.almacen.uri(ruta)
        argumento = dict(run_id=run_id, attempt_id="1", landing_uri=landing, sha256=sha, nombre_archivo=nombre,
                         solicitado_utc=creado, origen="bvl-app")
        try:
            ejecucion = self.workflows.iniciar(argumento)
        except Exception as exc:   # noqa: BLE001 - se informa; el reintento reanuda con el mismo run_id
            raise ErrorOrquestacion(f"No se pudo iniciar el workflow de ingesta: {exc}") from exc
        man = dict(run_id=run_id, estado=EN_PROCESO, fase="WORKFLOW_INICIADO", motivo=None, nombre_archivo=nombre,
                   sha256=sha, solicitado_utc=creado, informe=resumen, ejecucion=ejecucion, landing_uri=landing,
                   attempt_id="1", env=self.cfg.env)
        self.almacen.crear(self._ruta_manifiesto(run_id), json.dumps(man).encode())
        return dict(man, repetido=False)

    def _landing_de(self, preflight_id: str):
        """Objeto del landing de una subida (gcp): landing/<fuente>/preflight_id=<id>/..."""
        fuente = "bvl/cotizaciones" if preflight_id.startswith("bvl-") else "smv/cotizaciones"
        objetos = self.almacen.listar(f"{self._prefijo(fuente)}/preflight_id={preflight_id}/")
        return objetos[0] if objetos else None

    def _ingesta_ref(self, seguimiento_id: str) -> dict | None:
        """Instante de referencia para el antes vs. después: manifiesto local o recepción en el landing (gcp)."""
        if not self.cfg.es_gcp:
            return self.manifiesto(seguimiento_id)
        landing = self._landing_de(_run_id(seguimiento_id))
        return dict(run_id=seguimiento_id, solicitado_utc=landing["creado"]) if landing else None

    def _estado_gcp(self, seguimiento_id: str) -> dict:
        from backend.seguimiento_gcp import PREFLIGHT
        landing = self._landing_de(seguimiento_id) if PREFLIGHT.match(seguimiento_id) else None
        if PREFLIGHT.match(seguimiento_id) and landing is None:
            raise NoEncontrado(f"No hay un lote recibido con preflight_id {seguimiento_id}.")
        try:
            r = self.seguimiento.estado(seguimiento_id, landing["uri"] if landing else None)
        except ValueError as exc:
            raise ErrorParametro(str(exc)) from exc
        corr = pd.DataFrame()
        if r.get("run_id"):
            try:
                corr = self.consultas.corridas(run_id=r["run_id"], n=10)
            except L.ErrorFuente:
                corr = pd.DataFrame()
        return dict(r, seguimiento_id=seguimiento_id, preflight_id=seguimiento_id if landing else None,
                    landing_uri=landing["uri"] if landing else None, nombre_archivo=landing["nombre"] if landing else None,
                    solicitado_utc=landing["creado"] if landing else None, ml=_registros(corr),
                    publicacion_final_habilitada=self.cfg.enable_final_gold_write, workflow=None, consultado_utc=_ahora())

    def estado(self, run_id: str) -> dict:
        if self.cfg.es_gcp:
            return self._estado_gcp(run_id)
        man = self.manifiesto(run_id)
        if man is None:
            raise NoEncontrado(f"No existe una solicitud con run_id {run_id}.")
        base = {k: man.get(k) for k in ("run_id", "nombre_archivo", "sha256", "solicitado_utc", "landing_uri",
                                         "ejecucion", "informe")}
        base["publicacion_final_habilitada"] = self.cfg.enable_final_gold_write
        base["seguimiento_id"] = man["run_id"]
        if man["estado"] == RECHAZADO and not man.get("ejecucion"):
            return dict(base, estado=RECHAZADO, fase=man["fase"], motivo=man["motivo"], workflow=None, ml=[],
                        etapas=[], consultado_utc=_ahora())
        try:
            wf = self.workflows.estado(man["ejecucion"])
        except Exception as exc:  # noqa: BLE001
            wf = dict(estado="UNAVAILABLE", paso=None, resultado=None, error=f"No se pudo consultar Workflows: {exc}")
        try:
            corr = self.consultas.corridas(run_id=run_id, n=10)
        except L.ErrorFuente as exc:
            corr, wf = pd.DataFrame(), dict(wf, error_ml=str(exc))
        gold = corr[corr["capa"] == "gold"] if len(corr) else corr
        staging = corr[corr["capa"] == "staging"] if len(corr) else corr
        res = wf.get("resultado") or {}
        motivo = None
        if len(gold):
            estado, fase = PUBLICADO, "ML_PUBLICADO_GOLD"
        elif wf["estado"] in ("FAILED", "CANCELLED") or res.get("estado") == RECHAZADO:
            estado, fase = RECHAZADO, res.get("fase") or wf.get("paso") or "WORKFLOW"
            motivo = res.get("motivo") or wf.get("error") or "El workflow terminó con error."
        elif wf["estado"] == "SUCCEEDED" or (len(staging) and wf["estado"] not in ("QUEUED", "ACTIVE")):
            # Procesado solo con el workflow terminado (sus etapas ya están): staging sin cierre = aún en proceso.
            estado, fase = PROCESADO, res.get("fase") or ("ML_STAGING" if len(staging) else "GOLD")
        elif wf["estado"] in ("QUEUED", "ACTIVE"):
            estado, fase = EN_PROCESO, wf.get("paso") or "WORKFLOW"
        else:
            estado, fase, motivo = EN_PROCESO, "DESCONOCIDO", wf.get("error")
        return dict(base, estado=estado, fase=fase, motivo=motivo, workflow=wf, etapas=res.get("etapas", []),
                    ml=_registros(corr), consultado_utc=_ahora())

    # -------------------------------------------------------------- indicadores
    @staticmethod
    def _filtrar_moneda(df, moneda):
        """SOLES | DOLARES | SIN_MONEDA (NULL en Gold). No convierte entre monedas."""
        if df is None or not moneda or df.empty:
            return df
        m = df["moneda_referencia"]
        return df[m.isna() | (m.astype("string").str.strip() == "")] if moneda == "SIN_MONEDA" else df[m == moneda]

    def indicadores_mercado(self, desde=None, hasta=None, nemonicos=None, run_id=None, dias=90, moneda=None) -> dict:
        """Con BigQuery se cachea 10 min por parámetros (Gold cambia solo al publicar; /api/refrescar lo vacía).
        En local no: el orquestador local publica snapshots en segundos y la demo debe verlos al instante."""
        if not self.cfg.lee_bigquery:
            return self._indicadores_mercado(desde, hasta, nemonicos, run_id, dias, moneda)
        from scripts.integration.api import limpiar     # se cachea ya serializable: evita reconvertir ~6 500 filas
        clave = ("indicadores", desde, hasta, str(nemonicos), run_id, int(dias), moneda)
        return self._cacheado(clave, lambda: limpiar(self._indicadores_mercado(desde, hasta, nemonicos, run_id, dias, moneda)))

    def anio_defecto(self) -> int | None:
        """Año con historia suficiente para la analítica: el del inicio de las últimas 60 sesiones Gold."""
        def calc():
            _, hi = self.consultas.rango_fechas()
            if hi is None or pd.isna(hi):
                return None
            ini = self.consultas.inicio_ultimas_sesiones(pd.Timestamp(hi), 60)
            return int((ini if ini is not None else pd.Timestamp(hi)).year)
        return self._cacheado(("anio_defecto",), calc)

    def precalentar(self) -> dict:
        """Deja en caché lo que la web pide al abrir (Mercado 90 días y la analítica del último año)."""
        hechos = {}
        try:
            self.indicadores_mercado(dias=90)
            self.indicadores_mercado(dias=1)      # rango que pide Analítica al abrir
            hechos["mercado"] = True
            anio = self.anio_defecto()
            for tema in ("mercado", "sab", "empresas"):
                self.analitica(tema, f"{anio}-01-01", f"{anio}-12-31")
                hechos[tema] = anio
        except Exception as exc:  # noqa: BLE001 - la precarga nunca debe tumbar el backend
            hechos["error"] = str(exc)[:200]
        return hechos

    def _indicadores_mercado(self, desde=None, hasta=None, nemonicos=None, run_id=None, dias=90, moneda=None) -> dict:
        if moneda and not (moneda.isascii() and moneda.replace("_", "").isalpha() and moneda.isupper() and len(moneda) <= 20):
            raise ErrorParametro("moneda inválida: usa el código de Gold (SOLES, DOLARES, PEN…) o SIN_MONEDA.")
        lo, hi = self.consultas.rango_fechas()
        if hi is None or pd.isna(hi):
            return dict(disponible=False, mensaje="Gold mercado_valor_diario no tiene filas.")
        hasta = _fecha(hasta, "hasta") or pd.Timestamp(hi)
        desde_pedido = _fecha(desde, "desde")
        desde = desde_pedido or max(pd.Timestamp(lo), hasta - pd.to_timedelta(int(dias), unit="D"))
        if desde_pedido is None:
            # Gold puede tener huecos largos (p. ej. histórico hasta 2025-12-31 y un lote nuevo en 2026-11-27):
            # sin rango explícito, la ventana cubre al menos MIN_SESIONES sesiones reales para que series y velas
            # tengan historia, en vez de quedarse con un solo día.
            inicio = self.consultas.inicio_ultimas_sesiones(hasta, MIN_SESIONES)
            if inicio is not None and inicio < desde:
                desde = inicio
        if desde > hasta:
            raise ErrorParametro("La fecha inicial es posterior a la final.")
        if isinstance(nemonicos, str):
            nemonicos = [n.strip() for n in nemonicos.split(",") if n.strip()]
        raw = self.consultas.mercado(desde - pd.to_timedelta(I.VENTANA_VOL, unit="D"), hasta, nemonicos or None)
        monedas = sorted(raw["moneda_referencia"].fillna("SIN_MONEDA").astype(str).replace("", "SIN_MONEDA").unique().tolist()) if len(raw) else []
        serie = I.serie_con_volatilidad(self._filtrar_moneda(raw, moneda), desde)
        sab = self.consultas.sab(desde, hasta)
        sab_out = []
        for fila in _registros(sab):
            cob = L.evaluar_cobertura(fila)
            sab_out.append(dict(fecha=fila["fecha"], sab_distintos=fila["sab_distintos"], estado_cobertura=cob["estado"],
                                hhi_validado=cob["hhi_observado"]))
        ingesta = self._ingesta_ref(run_id) if run_id else None
        if run_id and ingesta is None:
            raise NoEncontrado(f"No existe una solicitud con run_id {run_id}.")
        antes, info = self.consultas.mercado_antes(desde, hasta, nemonicos or None, ingesta)
        antes = self._filtrar_moneda(antes, moneda)
        comp = I.comparar(antes, serie.drop(columns="volatilidad_20d_pct")) if antes is not None \
            else dict(disponible=False, por_valor=[], cambios=[], valores_cambiados=[])
        if comp.get("disponible"):
            comp["sin_cambio"] = sum(1 for r in comp["por_valor"] if not r["cambio"])
        return dict(disponible=True, periodo=dict(desde=desde, hasta=hasta, gold_min=lo, gold_max=hi, anio_defecto=self.anio_defecto()),
                    moneda=moneda, monedas_disponibles=monedas,
                    fuente=self.consultas.backend, kpis=I.kpis(serie), serie=_registros(serie), sab=sab_out,
                    comparacion=dict(comp, **info), criterios=[
                        "Retorno = retorno_diario_pct de Gold; no se recalcula desde precios.",
                        "Sin promedios de porcentajes ni sumas de precios entre valores.",
                        "Volatilidad móvil = desv. estándar muestral del retorno en 20 días calendario.",
                        "HHI solo con cobertura SAB COMPLETA, trazable y único por fecha."])

    # --------------------------------------------------------------- analítica
    def _cacheado(self, clave, fn, ttl=None):
        """Las tablas Gold cambian solo con una publicación: se cachean 10 min por periodo."""
        cache = self.__dict__.setdefault("_cache_analitica", {})
        ttl = ttl or int(os.getenv("BVL_CACHE_TTL", "600"))
        if not self.cfg.lee_bigquery and hasattr(self.consultas, "gold_actual"):
            clave = (clave, str(self.consultas.gold_actual()))   # local: cada ingesta publica un snapshot nuevo
        hit = cache.get(clave)
        if hit and (datetime.now(timezone.utc) - hit[0]).total_seconds() < ttl:
            return hit[1]
        valor = fn()
        cache[clave] = (datetime.now(timezone.utc), valor)
        return valor

    def _periodo(self, desde, hasta):
        desde, hasta = _fecha(desde, "desde"), _fecha(hasta, "hasta")
        if desde is not None and hasta is not None and desde > hasta:
            raise ErrorParametro("La fecha inicial es posterior a la final.")
        if desde is None and hasta is None:
            return None, None
        lo, hi = self.consultas.rango_fechas()
        return desde or pd.Timestamp(lo), hasta or pd.Timestamp(hi)

    def _empresas_gold(self):
        return self._cacheado(("empresa_trimestre",), lambda: self.consultas.tabla_gold("empresa_trimestre", An.EMPRESA_COLS))

    def serie_empresas(self, empresas) -> dict:
        claves = [c.strip() for c in (empresas or "").split(",") if c.strip()] if isinstance(empresas, str) else list(empresas or [])
        if not claves:
            raise ErrorParametro("Indica al menos una empresa (RUC).")
        if len(claves) > 4:
            raise ErrorParametro("Compara como máximo 4 empresas a la vez.")
        return dict(An.serie_empresas(self._empresas_gold(), claves), fuente=self.consultas.backend)

    def analitica(self, tema: str, desde=None, hasta=None) -> dict:
        desde, hasta = self._periodo(desde, hasta)
        clave = (tema, str(desde), str(hasta))
        if tema == "mercado":
            fn = lambda: An.analitica_mercado(self.consultas.tabla_gold(L.MERCADO, An.MERCADO_COLS, desde, hasta))
        elif tema == "sab":
            fn = lambda: An.analitica_sab(self.consultas.tabla_gold(L.SAB, An.SAB_COLS, desde, hasta))
        elif tema == "empresas":
            fn = lambda: An.analitica_empresas(self._empresas_gold(), hasta)
        else:
            raise NoEncontrado(f"No existe la analítica '{tema}'. Usa mercado, sab o empresas.")
        out = self._cacheado(clave, fn)
        return dict(out, tema=tema, fuente=self.consultas.backend, periodo=dict(desde=desde, hasta=hasta))

    # ---------------------------------------------------------------------- ML
    def predicciones(self, nemonico=None, fecha_corte=None, run_id=None, modelo_version=None, limite=500) -> dict:
        if run_id:
            _run_id(run_id)
        df = self.consultas.predicciones(nemonico or None, _fecha(fecha_corte, "fecha_corte"), run_id or None,
                                         modelo_version or None, min(int(limite or 500), 5000))
        conteo = (df.groupby("etiqueta_riesgo")["nemonico"].nunique().reindex(CLASES).fillna(0).astype(int).to_dict()
                  if len(df) else {c: 0 for c in CLASES})
        publicadas = not len(df) or "capa" not in df or bool((df["capa"] == "gold").all())
        return dict(filas=_registros(df), conteo_por_clase=conteo, total=int(len(df)), publicadas=publicadas,
                    capa="gold" if publicadas else "staging",
                    fechas_corte=self.consultas.fechas_corte(modelo_version or None),
                    nota="Para filas sin cambios entre corridas se conserva el run_id original de la predicción.")

    def _reporte(self, fila: dict) -> dict | None:
        texto = fila.get("metricas_json")
        if isinstance(texto, str) and texto.strip():
            return json.loads(texto)
        if not self.cfg.lee_bigquery:   # corridas locales anteriores a metricas_json
            path = Path(os.getenv("ML_EVALUACION") or RAIZ / "outputs/performance/evaluacion.json")
            return json.loads(path.read_text(encoding="utf8")) if path.is_file() else None
        return None

    def metricas(self, run_id=None, modelo_version=None) -> dict:
        if run_id:
            _run_id(run_id)
        return self._cacheado(("metricas", run_id, modelo_version), lambda: self._metricas(run_id, modelo_version))

    def _metricas(self, run_id=None, modelo_version=None) -> dict:
        corr = self.consultas.corridas(run_id=run_id or None, version=modelo_version or None, n=20)
        if corr.empty:
            return dict(disponible=False, corridas=[], mensaje="No hay corridas ML registradas para el filtro.")
        corr = corr.sort_values("fecha_ejecucion_utc", ascending=False)
        sel = _registros(corr.head(1))[0]
        rep = self._reporte(sel)
        entrenamiento = None
        if rep:
            entrenamiento = dict(corte=rep.get("corte"), clase_baseline=rep.get("clase_baseline"),
                                 modelo=I.metricas_por_clase(rep["modelo"]["matriz"]),
                                 baseline=I.metricas_por_clase(rep["baseline"]["matriz"]),
                                 matriz_modelo=rep["modelo"]["matriz"], matriz_baseline=rep["baseline"]["matriz"])
        seguimiento = self._seguimiento(sel.get("modelo_version"), rep)
        return dict(disponible=True, corridas=_registros(corr), seleccionada=sel, entrenamiento=entrenamiento,
                    seguimiento=seguimiento)

    def _seguimiento(self, version, rep, cortes=60):
        """Evaluación posterior con la etiqueta del pipeline sobre los últimos cortes publicados."""
        if not version:
            return None
        try:
            fechas = self.consultas.fechas_corte(version, cortes)
            if not fechas:
                return None
            ev = self.consultas.fuente_lectura().alertas(version, HORIZON, min(fechas), max(fechas))
        except (L.ErrorFuente, ValueError) as exc:
            return dict(error=str(exc))
        e = ev[ev["evaluable"]] if len(ev) else ev
        out = dict(alto=L.metricas_alto(ev), desde=min(fechas), hasta=max(fechas))
        if len(e):
            real = e["clase_observada"].astype(int).to_numpy()
            pred = pd.to_numeric(e["clase_predicha"]).astype(int).to_numpy()
            m = np.zeros((3, 3), dtype=int)
            np.add.at(m, (real, pred), 1)
            out["modelo"] = I.metricas_por_clase(m)
            out["matriz_modelo"] = m.tolist()
            if rep and rep.get("clase_baseline") is not None:
                b = np.zeros((3, 3), dtype=int)
                np.add.at(b, (real, np.full_like(real, int(rep["clase_baseline"]))), 1)
                out["baseline"] = I.metricas_por_clase(b)
        return out


__all__ = ["ServicioBackend", "NoEncontrado", "ErrorParametro", "ErrorOrquestacion", "ErrorOcupado", "ErrorConfiguracion",
           "EN_PROCESO", "RECHAZADO", "PROCESADO", "PUBLICADO"]
