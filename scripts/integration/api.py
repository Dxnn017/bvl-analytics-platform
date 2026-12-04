"""API HTTP de solo lectura para la web React.

Expone los mismos métodos del adaptador (scripts/integration/lectura.py) como JSON.
Nunca entrena ni predice: solo consulta resultados publicados. Sirve además el
frontend compilado (web/dist) para abrir todo con un único comando:

    python -m scripts.integration.api            # http://127.0.0.1:8000
"""
from __future__ import annotations

import argparse
import math
import os
import time
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

import numpy as np
import pandas as pd

from scripts.integration import lectura as L
from scripts.processing.etiqueta import CLASES, HORIZON, UMBRAL_ALTO, UMBRAL_MEDIO

DIST = Path(__file__).resolve().parents[2] / "web" / "dist"
TTL_BIGQUERY = int(os.getenv("BVL_CACHE_TTL", "300"))   # Gold/ML oficiales cambian solo al publicar
VENTANA_ALERTAS = 60
MIN_CORTES = 30   # ventanas por defecto: al menos N cortes publicados (Gold tiene un hueco 2025-12-31 → 2026-11-27)


def _huecos_mercado(fechas, desde, hasta, minimo=10):
    """Tramos sin ninguna sesión publicada (cortes consecutivos a más de `minimo` días) que cruzan [desde, hasta]."""
    f = sorted(pd.Timestamp(x) for x in fechas)
    return [(a, b) for a, b in zip(f, f[1:]) if (b - a).days > minimo and b > pd.Timestamp(desde) and a < pd.Timestamp(hasta)]


def _desde_cortes(fechas, hasta, dias, n=MIN_CORTES):
    """Inicio por defecto: `dias` antes de `hasta`, ampliado hasta cubrir los últimos `n` cortes ≤ hasta."""
    base = pd.Timestamp(hasta) - timedelta(days=dias)
    previas = [pd.Timestamp(x) for x in fechas if pd.Timestamp(x) <= pd.Timestamp(hasta)]
    if previas:
        base = min(base, sorted(previas, reverse=True)[min(n, len(previas)) - 1])
    return base


class ErrorParametro(ValueError):
    """Parámetro de consulta inválido (respuesta 400)."""


# ------------------------------------------------------------------ serialización

def limpiar(obj):
    """Convierte pandas/numpy a JSON: fechas ISO, faltantes como null (nunca cero)."""
    if isinstance(obj, dict):
        return {str(k): limpiar(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [limpiar(v) for v in obj]
    if isinstance(obj, pd.DataFrame):
        return limpiar(obj.to_dict("records"))
    if obj is None or obj is pd.NaT or obj is pd.NA:
        return None
    if isinstance(obj, pd.Timestamp):
        return obj.date().isoformat() if obj == obj.normalize() else obj.isoformat()
    if isinstance(obj, date):
        return obj.isoformat()
    if isinstance(obj, (np.bool_, bool)):
        return bool(obj)
    if isinstance(obj, (np.integer,)):
        return int(obj)
    if isinstance(obj, Decimal):
        return str(obj) if obj.is_finite() else None
    if isinstance(obj, (np.floating, float)):
        return None if math.isnan(obj) or math.isinf(obj) else float(obj)
    return obj


def _fecha(q, k, defecto=None):
    v = q.get(k)
    if v in (None, ""):
        return defecto
    try:
        return pd.Timestamp(v).normalize()
    except (ValueError, TypeError) as exc:
        raise ErrorParametro(f"La fecha '{k}' no es válida: {v}. Usa AAAA-MM-DD.") from exc


def _req(q, k):
    v = q.get(k)
    if v in (None, ""):
        raise ErrorParametro(f"Falta el parámetro '{k}'.")
    return v


def _horizonte(q):
    try:
        return int(_req(q, "horizonte"))
    except ValueError as exc:
        raise ErrorParametro("El horizonte debe ser un número entero de días.") from exc


def _etiqueta(c):
    return None if c is None or pd.isna(c) else CLASES[int(c)]


# ------------------------------------------------------------------ servicio

class _Cache:
    """Caché TTL para BigQuery: evita repetir consultas idénticas al cambiar de vista."""

    def __init__(self, fuente, ttl):
        self.fuente, self.ttl, self.datos = fuente, ttl, {}

    def __getattr__(self, metodo):
        attr = getattr(self.fuente, metodo)
        if not callable(attr):
            return attr

        def llamada(*args):
            clave = (metodo, tuple(str(a) for a in args))
            hit = self.datos.get(clave)
            if hit and time.monotonic() - hit[0] < self.ttl:
                return hit[1]
            valor = attr(*args)
            self.datos[clave] = (time.monotonic(), valor)
            return valor
        return llamada


class Servicio:
    def __init__(self, backend: str | None = None, cliente_bigquery=None):
        self.backend = (backend or os.getenv("DATA_BACKEND", "sample")).strip().lower()
        if self.backend not in ("sample", "bigquery"):
            raise L.ErrorFuente(f"DATA_BACKEND='{self.backend}' no es válido. Usa 'sample' o 'bigquery'.")
        self._bq = _Cache(L.BigQueryFuente(client=cliente_bigquery), TTL_BIGQUERY) if self.backend == "bigquery" else None

    def refrescar(self):
        if self._bq is not None:
            self._bq.datos.clear()

    def fuente(self, snapshot: str | None = None):
        """(fuente, info). En la muestra, el snapshot Gold se elige por nombre."""
        if self._bq is not None:
            return self._bq, dict(backend="bigquery", sintetico=False, origen="BigQuery",
                                  detalle=f"{L.PROYECTO}.{L.DATASET} · {L.REGION} · ADC")
        base = L.MuestraLocal()
        snaps = L.snapshots_locales()
        if not snaps:
            raise L.MuestraNoGenerada("No se encontró ningún snapshot Gold local. Genera la muestra con: "
                                      "python -m scripts.ingestion.muestra --lote 1")
        cat = base.catalogo_modelos()
        corte_max = pd.to_datetime(cat["corte_max"]).max() if len(cat) else None
        nombres = [s["nombre"] for s in snaps]
        elegido = snapshot if snapshot in nombres else L.elegir_snapshot(snaps, corte_max)["nombre"]
        snap = snaps[nombres.index(elegido)]
        aviso = None
        if corte_max is not None and snap["fecha_max"] < corte_max:
            aviso = (f"El snapshot termina el {snap['fecha_max'].date().isoformat()}, antes que las predicciones "
                     f"({corte_max.date().isoformat()}). Los cortes posteriores no tendrán precio ni seguimiento.")
        info = dict(backend="sample", sintetico=True, origen=elegido.split(" · ")[0], detalle=f"base {base.db.name}",
                    snapshot=elegido, snapshots=[dict(nombre=s["nombre"], fecha_min=s["fecha_min"],
                                                      fecha_max=s["fecha_max"]) for s in snaps],
                    mercado_hasta=snap["fecha_max"], predicciones_hasta=corte_max, aviso=aviso)
        return L.MuestraLocal(gold_dir=snap["ruta"]), info

    # ------------------------------------------------------------- endpoints
    def estado(self, q):
        f, info = self.fuente(q.get("snapshot"))
        cat = f.catalogo_modelos()
        etiqueta = dict(horizonte=HORIZON, umbral_alto=UMBRAL_ALTO, umbral_medio=UMBRAL_MEDIO,
                        clases=list(CLASES), provisional=True)
        if cat.empty:
            # Gold puede estar publicado antes que la primera corrida ML: la web muestra el mercado igual.
            return dict(info, ml_disponible=False, catalogo=[], versiones=[], version_defecto=None,
                        ultima_publicacion_ml=None, etiqueta=etiqueta,
                        mensaje_ml="Aún no hay predicciones ML publicadas en gold_analytics.ml_predicciones_riesgo.")
        versiones = sorted(cat["modelo_version"].unique().tolist())
        try:
            corridas = f.ultimas_corridas(1)
            reciente = corridas["modelo_version"].dropna().iloc[0] if corridas["modelo_version"].notna().any() else None
        except L.ErrorFuente:
            reciente = None
        return dict(info, ml_disponible=True, ultima_publicacion_ml=corridas.iloc[0].get("fecha_ejecucion_utc") if reciente is not None and len(corridas) else None, catalogo=cat, versiones=versiones,
                    version_defecto=reciente if reciente in versiones else versiones[-1], etiqueta=etiqueta)

    def fechas(self, q):
        f, _ = self.fuente(q.get("snapshot"))
        return dict(fechas=f.fechas_disponibles(_req(q, "version"), _horizonte(q)))

    def nemonicos(self, q):
        f, _ = self.fuente(q.get("snapshot"))
        version, h = _req(q, "version"), _horizonte(q)
        lista = f.nemonicos(version, h)
        return dict(nemonicos=lista, destacado=self._destacado(f, version, h, lista))

    @staticmethod
    def _destacado(f, version, h, lista):
        """Valor con el que abre «Por valor»: en el último corte, el de mayor score entre los que cotizan con
        regularidad (frecuencia 20 d ≥ 0,5). Así no abre en un valor ilíquido solo por orden alfabético."""
        try:
            fechas = f.fechas_disponibles(version, h)
            if not fechas:
                return lista[0] if lista else None
            p = f.resumen_corte(version, h, pd.Timestamp(fechas[0]))["pred"]
            liquidos = p[pd.to_numeric(p["frecuencia_cotizacion_20d"], errors="coerce") >= 0.5]
            base = liquidos if len(liquidos) else p
            return str(base.sort_values("score_riesgo", ascending=False)["nemonico"].iloc[0]) if len(base) else (lista[0] if lista else None)
        except (L.ErrorFuente, KeyError, IndexError):
            return lista[0] if lista else None

    def resumen(self, q):
        f, _ = self.fuente(q.get("snapshot"))
        version, h = _req(q, "version"), _horizonte(q)
        fechas = f.fechas_disponibles(version, h)
        if not fechas:
            return dict(fechas=[], fecha=None)
        fecha = _fecha(q, "fecha", pd.Timestamp(fechas[0]))
        r = f.resumen_corte(version, h, fecha)
        p = r["pred"].assign(clase=lambda d: d["clase_predicha"].map(_etiqueta))
        desde = _desde_cortes(fechas, fecha, 45)
        conteo = f.conteo_por_corte(version, h, desde, fecha)
        return dict(fechas=fechas, fecha=fecha, evaluados=r["evaluados"], alto=r["alto"],
                    proporcion_alto=r["proporcion_alto"], hhi=r["hhi"], motivo_hhi=r["motivo_hhi"],
                    cobertura=r["cobertura"].get("estado"),
                    valores=p[["nemonico", "clase", "clase_predicha", "score_riesgo", "frecuencia_cotizacion_20d",
                               "volatilidad_20d_pct"]],
                    historial=conteo.rename(columns={"fecha_corte": "fecha"}), historial_desde=desde)

    def empresas(self, q):
        fuente, _ = self.fuente(q.get("snapshot"))
        fecha = _fecha(q,"fecha")
        if fecha is None:
            raise ErrorParametro("Selecciona la fecha del informe.")
        return dict(empresas=fuente.empresas(fecha), sab=fuente.intermediarios(fecha))

    def serie(self, q):
        f, _ = self.fuente(q.get("snapshot"))
        version, h, nem = _req(q, "version"), _horizonte(q), _req(q, "nemonico")
        fechas = f.fechas_disponibles(version, h)
        lo, hi = f.rango_mercado(nem)
        if lo is None:
            raise L.ErrorFuente(f"{nem} no tiene filas en mercado_valor_diario para el origen seleccionado.")
        tope = max(hi, pd.Timestamp(fechas[0])) if fechas else hi
        hasta = _fecha(q, "hasta", pd.Timestamp(fechas[0]) if fechas else hi)
        desde = _fecha(q, "desde", _desde_cortes(fechas, hasta, 75, 40) if fechas else hasta - timedelta(days=75))
        if desde > hasta:
            raise ErrorParametro("La fecha inicial es posterior a la final. Ajusta el intervalo.")
        s = f.serie_valor(nem, desde, hasta, version, h)
        s = s.assign(clase=s["clase_predicha"].map(_etiqueta))
        huecos = _huecos_mercado(fechas, desde, hasta)
        sin = [d for d in L.dias_sin_cotizacion(s, desde, hasta) if not any(a < d < z for a, z in huecos)]
        pr = s[s["con_prediccion"]]
        altos = pr[pr["clase_predicha"].eq(2)]
        completos = altos[altos["fecha"] + timedelta(days=HORIZON) <= hi]
        cand = completos if len(completos) else (altos if len(altos) else pr)
        cols = ["fecha", "precio_cierre", "retorno_diario_pct", "monto_negociado", "moneda_referencia", "clase",
                "clase_predicha", "score_riesgo", "frecuencia_cotizacion_20d", "volatilidad_20d_pct",
                "en_mercado", "con_prediccion"]
        return dict(nemonico=nem, desde=desde, hasta=hasta, rango=dict(min=lo, max=tope, mercado_max=hi),
                    filas=s[cols], sin_cotizacion=sin, huecos_mercado=[dict(desde=a, hasta=z) for a, z in huecos], monedas=s["moneda_referencia"].dropna().unique().tolist(),
                    foco=cand["fecha"].iloc[-1] if len(cand) else None, foco_completo=bool(len(completos)),
                    integridad=dict(filas=len(s), duplicados=int(s.duplicated(["nemonico", "fecha"]).sum()),
                                    con_prediccion=len(pr), sin_mercado=int((~s["en_mercado"]).sum())))

    def alertas(self, q):
        f, _ = self.fuente(q.get("snapshot"))
        version, h = _req(q, "version"), _horizonte(q)
        fechas = f.fechas_disponibles(version, h)
        if not fechas:
            return dict(filas=[], metricas=L.metricas_alto(pd.DataFrame(columns=["evaluable"])), fechas=[])
        hasta = _fecha(q, "hasta", pd.Timestamp(fechas[0]))
        # Por defecto, los últimos 60 días de cortes (con un año de predicciones reales, todo el historial pesa varios MB).
        desde = _fecha(q, "desde", max(pd.Timestamp(fechas[-1]), _desde_cortes(fechas, hasta, VENTANA_ALERTAS, 40)))
        if desde > hasta:
            raise ErrorParametro("La fecha inicial es posterior a la final. Ajusta el periodo.")
        nem = q.get("nemonico") or None
        ev = f.alertas(version, h, desde, hasta, None if nem in (None, "Todos") else nem)
        if not ev.empty:
            ev = ev.assign(clase=ev["clase_predicha"].map(_etiqueta),
                           clase_obs=ev["clase_observada"].map(_etiqueta)).sort_values(
                ["fecha_corte", "score_riesgo"], ascending=[False, False])
            ev.loc[~ev["evaluable"], ["movimiento_max_pct", "fecha_movimiento"]] = None
        cols = ["nemonico", "fecha_corte", "clase", "clase_predicha", "score_riesgo", "movimiento_max_pct",
                "fecha_movimiento", "retornos_observados", "horizonte_completo", "evaluable", "clase_obs", "resultado"]
        conteos = ev["resultado"].value_counts().to_dict() if len(ev) else {}
        return dict(fechas=fechas, desde=desde, hasta=hasta, nemonico=nem or "Todos",
                    filas=ev[cols] if len(ev) else [], metricas=L.metricas_alto(ev) if len(ev) else None,
                    conteos={r: int(conteos.get(r, 0)) for r in L.RESULTADOS})

    def desempeno(self, q):
        """Desempeño del modelo en el conjunto publicado, con diagnóstico e impacto en lenguaje simple."""
        f, _ = self.fuente(q.get("snapshot"))
        version, h = _req(q, "version"), _horizonte(q)
        fechas = f.fechas_disponibles(version, h)
        if not fechas:
            return dict(fechas=[], metricas=None)
        desde = _fecha(q, "desde", pd.Timestamp(fechas[-1]))
        hasta = _fecha(q, "hasta", pd.Timestamp(fechas[0]))
        if desde > hasta:
            raise ErrorParametro("La fecha inicial es posterior a la final. Ajusta el periodo.")
        nem = q.get("nemonico") or None
        ev = f.alertas(version, h, desde, hasta, None if nem in (None, "Todos") else nem)
        entreno = self._entrenamiento(f, version)
        return limpiar(dict(fechas=fechas, desde=desde, hasta=hasta, nemonico=nem or "Todos",
                            **analizar_desempeno(ev, entreno)))

    @staticmethod
    def _entrenamiento(f, version):
        try:
            corr = f.ultimas_corridas(10)
        except L.ErrorFuente:
            return None
        propias = corr[corr["modelo_version"] == version] if len(corr) else corr
        if propias.empty:
            return None
        ult = propias.iloc[0]
        ev = f.evaluacion_pipeline()
        return dict(f1=ult["f1_clase_minoritaria"], f1_baseline=ult["f1_baseline_minoritaria"],
                    precision=ev["modelo"]["precision_alto"] if ev else None,
                    recall=ev["modelo"]["recall_alto"] if ev else None, run_id=ult["run_id"])

    def posterior(self, q):
        f, _ = self.fuente(q.get("snapshot"))
        corte = _fecha(q, "corte")
        if corte is None:
            raise ErrorParametro("Falta el parámetro 'corte'.")
        r = f.retornos_posteriores(_req(q, "nemonico"), corte)
        return dict(corte=corte, dias=r[["dia", "fecha", "retorno_diario_pct", "situacion"]])

    def corridas(self, q):
        f, _ = self.fuente(q.get("snapshot"))
        n = int(q.get("n") or 10)
        return dict(corridas=f.ultimas_corridas(n), evaluacion=f.evaluacion_pipeline())


# Criterios de lectura del desempeño: de trabajo, visibles en la interfaz y pendientes de validación de negocio.
CRITERIOS = dict(min_soporte=20, min_evaluados=50, lift_util=2.0, precision_util=0.6, recall_util=0.5,
                 lift_cautela=1.3, caida_f1=0.15)


def _p(x):
    return f"{100 * x:.0f} %"


def _d(x, n=2):
    return f"{x:.{n}f}".replace(".", ",")


def analizar_desempeno(ev: pd.DataFrame, entreno: dict | None = None, c: dict = CRITERIOS) -> dict:
    """Métricas de ALTO sobre cortes evaluables + lectura para decidir. Todas las tasas salen de conteos."""
    if ev.empty or not ev["evaluable"].any():
        pend = int(len(ev))
        return dict(metricas=None, pendientes=pend, diagnostico=dict(
            estado="insuficiente", titulo="Aún no se puede evaluar",
            resumen="Todos los cortes del periodo están pendientes: todavía no pasaron los 5 días del horizonte.",
            hallazgos=[], acciones=["Amplía el periodo hacia fechas anteriores o espera a que se completen los horizontes."]),
            criterios=c)
    m = L.metricas_alto(ev)
    e = ev[ev["evaluable"]].copy()
    e["pred"] = pd.to_numeric(e["clase_predicha"], errors="coerce").astype(int)
    e["obs"] = e["clase_observada"].astype(int)
    n, tp, fp, fn = m["evaluados"], m["aciertos"], m["falsas_alarmas"], m["omisiones"]
    tn = n - tp - fp - fn
    base = m["soporte_alto"] / n if n else None
    lift = (m["precision_alto"] / base) if (m["precision_alto"] is not None and base) else None
    matriz = [[int(((e["obs"] == o) & (e["pred"] == p)).sum()) for p in range(3)] for o in range(3)]
    por_clase = []
    for p, nombre in enumerate(CLASES):
        sub = e[e["pred"] == p]
        por_clase.append(dict(clase=nombre, n=len(sub), **{f"obs_{k}": int((sub["obs"] == i).sum()) for i, k in enumerate(CLASES)},
                              tasa_alto=(sub["obs"] == 2).mean() if len(sub) else None,
                              acierto=(sub["obs"] == p).mean() if len(sub) else None))
    e["semana"] = e["fecha_corte"] - pd.to_timedelta(e["fecha_corte"].dt.weekday, "D")
    semanal = []
    for sem, g in e.groupby("semana"):
        a, s = int((g["pred"] == 2).sum()), int((g["obs"] == 2).sum())
        t = int(((g["pred"] == 2) & (g["obs"] == 2)).sum())
        semanal.append(dict(semana=sem, evaluados=len(g), alertas=a, soporte=s, aciertos=t,
                            precision=t / a if a else None, recall=t / s if s else None))

    hall, acc = [], []
    if m["precision_alto"] is not None:
        hall.append(dict(tipo="ok" if m["precision_alto"] >= c["precision_util"] else "warn", titulo="Cuando alerta, ¿acierta?",
                         texto=f"De cada 10 alertas ALTO, unas {round(m['precision_alto'] * 10)} terminaron en un movimiento diario de 2,5 % o más "
                               f"({tp} de {m['alertas_alto']}).",
                         impacto=f"Las {fp} falsas alarmas significan revisar valores que al final no se movieron fuerte: costo de tiempo y atención."))
    if m["recall_alto"] is not None:
        hall.append(dict(tipo="ok" if m["recall_alto"] >= c["recall_util"] else "warn", titulo="¿Detecta los movimientos fuertes?",
                         texto=f"Anticipó {tp} de {m['soporte_alto']} movimientos fuertes ({_p(m['recall_alto'])}).",
                         impacto=f"{fn} movimientos fuertes ocurrieron sin alerta: es el riesgo que el modelo no cubre y que hay que vigilar por otros medios."))
    if lift is not None:
        hall.append(dict(tipo="ok" if lift >= c["lift_util"] else "warn" if lift >= c["lift_cautela"] else "bad",
                         titulo="¿Mejora a elegir al azar?",
                         texto=f"Sin modelo, {_p(base)} de los cortes tuvieron un movimiento fuerte. Con una alerta ALTO, la tasa sube a "
                               f"{_p(m['precision_alto'])}: {_d(lift, 1)} veces más.",
                         impacto="Cuanto mayor es este factor (lift), más tiempo ahorra priorizar los valores en alerta frente a revisarlos todos."))
    deg = None
    if entreno and pd.notna(entreno.get("f1")) and m["f1_alto"] is not None and pd.notna(m["f1_alto"]):   # NA de SQLite ≠ None
        deg = entreno["f1"] - m["f1_alto"]
        if deg > c["caida_f1"]:
            hall.append(dict(tipo="bad", titulo="Posible degradación",
                             texto=f"El F1 del seguimiento ({_d(m['f1_alto'])}) está {_d(deg)} por debajo del registrado al entrenar ({_d(entreno['f1'])}).",
                             impacto="El comportamiento del mercado pudo cambiar desde el entrenamiento; las alertas recientes merecen más cautela."))
        else:
            hall.append(dict(tipo="ok", titulo="Estable frente al entrenamiento",
                             texto=f"F1 del seguimiento {_d(m['f1_alto'])} frente a {_d(entreno['f1'])} al entrenar.",
                             impacto="No hay señales de deterioro en este periodo y población."))

    pocos = m["soporte_alto"] < c["min_soporte"] or n < c["min_evaluados"]
    if pocos:
        estado, titulo = "insuficiente", "Muestra pequeña: conclusiones débiles"
        resumen = (f"Solo hay {n} cortes evaluables y {m['soporte_alto']} movimientos fuertes; unas pocas observaciones pueden "
                   "cambiar mucho las métricas.")
        acc += ["Amplía el periodo o incluye todos los valores antes de sacar conclusiones.",
                "Usa las alertas solo como referencia mientras crece la muestra."]
    elif (lift or 0) >= c["lift_util"] and (m["precision_alto"] or 0) >= c["precision_util"] and (m["recall_alto"] or 0) >= c["recall_util"] \
            and not (deg is not None and deg > c["caida_f1"]):
        estado, titulo = "util", "Útil para priorizar la revisión"
        resumen = "Las alertas ALTO concentran los movimientos fuertes mucho mejor que el azar y detectan la mayoría."
        acc += ["Revisa primero los valores con alerta ALTO en la fecha de corte.",
                f"Vigila igualmente el resto: {fn} movimientos fuertes llegaron sin alerta.",
                "Contrasta con información propia antes de cualquier decisión; el score no es una recomendación de inversión."]
    elif (lift or 0) >= c["lift_cautela"]:
        estado, titulo = "cautela", "Usar con cautela"
        resumen = "El modelo aporta algo frente al azar, pero falla con frecuencia o deja pasar muchos movimientos."
        acc += ["Usa las alertas como señal secundaria, junto con volatilidad y frecuencia de cotización.",
                "Comparte estos resultados con el equipo para revisar umbrales y variables del modelo."]
    else:
        estado, titulo = "debil", "No mejora claramente al azar"
        resumen = "En este periodo, una alerta ALTO no anticipa movimientos fuertes mejor que elegir valores al azar."
        acc += ["No uses las alertas para priorizar en este periodo.",
                "Solicita al equipo reentrenar o revisar las variables (la web no reentrena)."]
    return dict(metricas=m, pendientes=m["pendientes"], tasa_base=base, lift=lift, tn=tn, matriz=matriz,
                por_clase=por_clase, semanal=semanal, entrenamiento=entreno, criterios=c,
                diagnostico=dict(estado=estado, titulo=titulo, resumen=resumen, hallazgos=hall, acciones=acc))


RUTAS = ("empresas", "estado", "fechas", "nemonicos", "resumen", "serie", "alertas", "desempeno", "posterior", "corridas")


def responder(servicio: Servicio | None, nombre: str, q: dict) -> tuple[int, dict]:
    """Ejecuta un endpoint y devuelve (status, cuerpo JSON). Sin fallback silencioso entre orígenes."""
    try:
        if servicio is None:
            servicio = Servicio()
        return 200, limpiar(getattr(servicio, nombre)(q))
    except ErrorParametro as exc:
        return 400, dict(error=str(exc), tipo="parametro")
    except L.MuestraNoGenerada as exc:
        return 503, dict(error=str(exc), tipo="muestra")
    except L.ErrorFuente as exc:
        return 503, dict(error=str(exc), tipo="fuente")
    except Exception as exc:  # noqa: BLE001 - se informa al usuario con detalle
        return 500, dict(error=f"Error inesperado al leer los datos: {exc}", tipo="interno")


def crear_app(servicio: Servicio | None = None):
    from starlette.applications import Starlette
    from starlette.responses import FileResponse, JSONResponse, PlainTextResponse
    from starlette.routing import Mount, Route
    from starlette.staticfiles import StaticFiles

    estado = {"servicio": servicio}

    def obtener():
        if estado["servicio"] is None:
            estado["servicio"] = Servicio()
        return estado["servicio"]

    def handler(nombre):
        async def endpoint(request):
            try:
                srv = obtener()
            except L.ErrorFuente as exc:
                return JSONResponse(dict(error=str(exc), tipo="fuente"), status_code=503)
            status, cuerpo = responder(srv, nombre, dict(request.query_params))
            return JSONResponse(cuerpo, status_code=status, headers={"Cache-Control": "no-store"})
        return endpoint

    async def refrescar(request):
        if estado["servicio"] is not None:
            estado["servicio"].refrescar()
        return JSONResponse(dict(ok=True))

    from scripts.integration import cargas
    from starlette.concurrency import run_in_threadpool

    async def lotes(request):
        if request.method == "GET":
            return JSONResponse(dict(lotes=await run_in_threadpool(cargas.listar)))
        if request.headers.get("X-BVL-Local") != "1" or os.getenv("DATA_BACKEND", "sample").lower() != "sample":
            return JSONResponse(dict(error="La recepción está habilitada en la demo local."), status_code=403)
        if request.path_params.get("run_id"):
            try:
                lote = await run_in_threadpool(cargas.solicitar, request.path_params["run_id"])
                return JSONResponse(lote)
            except ValueError as exc:
                return JSONResponse(dict(error=str(exc)),status_code=409)
        nombre = request.query_params.get("nombre","")
        if not nombre or len(nombre)>200 or any(c in nombre for c in ("/", chr(92))):
            return JSONResponse(dict(error="Nombre de archivo inválido."),status_code=400)
        contenido = bytearray()
        async for bloque in request.stream():
            if len(contenido)+len(bloque)>cargas.LIMITE:
                return JSONResponse(dict(error="El límite por archivo es 16 MiB."),status_code=413)
            contenido.extend(bloque)
        lote = await run_in_threadpool(cargas.recibir, bytes(contenido), nombre)
        return JSONResponse(lote,status_code=200 if lote["repetido"] else 201)

    async def spa(request):
        index = DIST / "index.html"
        if index.is_file():
            return FileResponse(index)
        return PlainTextResponse("Frontend no compilado. Ejecuta: cd web && npm install && npm run build", 404)

    rutas = [Route(f"/api/{n}", handler(n)) for n in RUTAS] + [Route("/api/refrescar", refrescar, methods=["POST"])]
    rutas.extend([Route("/api/lotes", lotes, methods=["GET","POST"]),
                  Route("/api/lotes/{run_id}/solicitar", lotes, methods=["POST"])])
    if (DIST / "assets").is_dir():
        rutas.append(Mount("/assets", StaticFiles(directory=DIST / "assets"), name="assets"))
    rutas.append(Route("/{path:path}", spa))
    return Starlette(routes=rutas)


def main():
    p = argparse.ArgumentParser(description="API de solo lectura + web React")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8000)
    args = p.parse_args()
    import uvicorn
    print(f"BVL Riesgo · DATA_BACKEND={os.getenv('DATA_BACKEND', 'sample')} · http://{args.host}:{args.port}")
    uvicorn.run(crear_app(), host=args.host, port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
