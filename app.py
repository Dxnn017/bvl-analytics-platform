"""Terminal de riesgo BVL: resumen del mercado, análisis por valor y seguimiento de alertas.

La web solo lee resultados publicados por el pipeline PySpark MLlib (predicciones,
registro de corridas) y las tablas Gold. Abrir una vista o cambiar un filtro nunca
entrena ni predice.
"""
from __future__ import annotations

import html
import os
from datetime import timedelta

import altair as alt
import pandas as pd
import streamlit as st

from scripts.integration import lectura as L
from scripts.processing.etiqueta import CLASES, HORIZON, UMBRAL_ALTO, UMBRAL_MEDIO

VISTAS = ("Resumen del mercado", "Análisis por valor", "Seguimiento de alertas")
ICONO_VISTA = {"Resumen del mercado": "◧", "Análisis por valor": "◠", "Seguimiento de alertas": "◎"}

# Paleta validada (dataviz/validate_palette.js, modo oscuro, superficie #10151c, todos los pares).
# Siempre acompañada de glifo + texto: nunca solo color.
COLOR_CLASE = {"BAJO": "#4a90d9", "MEDIO": "#d28e05", "ALTO": "#eb5757"}
GLIFO_CLASE = {"BAJO": "●○○ BAJO", "MEDIO": "●●○ MEDIO", "ALTO": "●●● ALTO"}
FORMA_CLASE = {"BAJO": "circle", "MEDIO": "square", "ALTO": "triangle-up"}
COLOR_RES = {L.ACIERTO: "#4a90d9", L.FALSA: "#d28e05", L.OMISION: "#eb5757", L.NEGATIVO: "#5d6878",
             L.PENDIENTE: "#3a4452"}
GLIFO_RES = {L.ACIERTO: "✓ Acierto", L.FALSA: "✗ Falsa alarma", L.OMISION: "! Movimiento alto sin alerta",
             L.NEGATIVO: "· Sin alerta ni movimiento alto", L.PENDIENTE: "… Pendiente de evaluación"}
FORMA_RES = {L.ACIERTO: "circle", L.FALSA: "square", L.OMISION: "triangle-up", L.NEGATIVO: "circle"}

BG, PANEL, LINEA = "#0b0f14", "#10151c", "#1e2733"
TINTA, TINTA2, GRID, EJE = "#d7dee7", "#8b97a6", "#1a222c", "#2c3744"
PRECIO = "#7fb3ea"
MONO = "ui-monospace, 'JetBrains Mono', 'Cascadia Mono', Consolas, monospace"
SANS = "system-ui, -apple-system, 'Segoe UI', sans-serif"
MESES = ["ene", "feb", "mar", "abr", "may", "jun", "jul", "ago", "sep", "oct", "nov", "dic"]
DIAS = ["lun", "mar", "mié", "jue", "vie", "sáb", "dom"]
LOCALE = {
    "number": {"decimal": ",", "thousands": " ", "grouping": [3], "currency": ["", ""]},
    "time": {"dateTime": "%A, %e de %B de %Y, %X", "date": "%d/%m/%Y", "time": "%H:%M:%S",
             "periods": ["AM", "PM"],
             "days": ["domingo", "lunes", "martes", "miércoles", "jueves", "viernes", "sábado"],
             "shortDays": ["dom", "lun", "mar", "mié", "jue", "vie", "sáb"],
             "months": ["enero", "febrero", "marzo", "abril", "mayo", "junio", "julio", "agosto",
                        "septiembre", "octubre", "noviembre", "diciembre"],
             "shortMonths": MESES},
}

CSS = f"""
<style>
:root {{ --bg:{BG}; --panel:{PANEL}; --line:{LINEA}; --ink:{TINTA}; --ink2:{TINTA2};
        --accent:#4a90d9; --amber:#d28e05; --red:#eb5757; --mono:{MONO}; }}
.block-container {{ padding-top: 1rem; padding-bottom: 3rem; max-width: 1440px; }}
header[data-testid="stHeader"] {{ background: transparent; height: 0; }}
[data-testid="stSidebar"] {{ border-right: 1px solid var(--line); }}
[data-testid="stSidebar"] .block-container {{ padding-top: 1rem; }}
.tb {{ display:flex; align-items:center; gap:14px; flex-wrap:wrap; padding:10px 14px; margin-bottom:10px;
      background:linear-gradient(180deg,#121924,#0e131a); border:1px solid var(--line); border-radius:8px; }}
.tb .brand {{ font-family:var(--mono); font-weight:700; letter-spacing:.14em; font-size:.95rem; color:var(--ink); }}
.tb .brand b {{ color:var(--amber); }}
.tb .sub {{ color:var(--ink2); font-size:.78rem; }}
.tb .sp {{ flex:1; }}
.chip {{ font-family:var(--mono); font-size:.72rem; letter-spacing:.06em; padding:3px 8px; border-radius:4px;
        border:1px solid var(--line); color:var(--ink2); background:#0d1218; white-space:nowrap; }}
.chip.on {{ color:var(--ink); }}
.chip.synth {{ color:#f0b840; border-color:#5a4410; background:#1c160a; }}
.chip.live {{ color:#7fd1a8; border-color:#1f4a37; background:#0c1a14; }}
.tape {{ display:flex; gap:6px; overflow-x:auto; padding:2px 0 10px; scrollbar-width:thin; }}
.tk {{ font-family:var(--mono); font-size:.78rem; padding:4px 9px; border-radius:4px; background:var(--panel);
      border:1px solid var(--line); white-space:nowrap; color:var(--ink); }}
.tk i {{ font-style:normal; color:var(--ink2); margin-left:6px; }}
.tk .g {{ margin-left:6px; letter-spacing:-.05em; }}
.ptitle {{ font-family:var(--mono); font-size:.74rem; letter-spacing:.1em; text-transform:uppercase;
          color:var(--ink2); border-bottom:1px solid var(--line); padding-bottom:6px; margin:6px 0 8px; }}
.ptitle b {{ color:var(--ink); font-weight:600; }}
.ctx {{ font-size:.86rem; color:var(--ink2); padding:2px 0 8px; }}
.ctx b {{ color:var(--ink); font-family:var(--mono); font-weight:600; }}
.note {{ font-size:.78rem; color:var(--ink2); line-height:1.45; }}
.callout {{ border:1px solid var(--line); border-left:3px solid var(--amber); background:#14120c; padding:10px 14px;
           border-radius:6px; font-size:.86rem; color:var(--ink); margin:4px 0 12px; }}
.callout .k {{ font-family:var(--mono); color:#f0b840; font-size:.72rem; letter-spacing:.1em; display:block; margin-bottom:2px; }}
.disc {{ font-size:.74rem; color:var(--ink2); border:1px dashed var(--line); padding:8px 10px; border-radius:6px; }}
.legend {{ display:flex; gap:14px; flex-wrap:wrap; font-size:.78rem; color:var(--ink2); margin:0 0 6px; }}
.legend span {{ font-family:var(--mono); }}
.counts {{ display:flex; gap:8px; flex-wrap:wrap; margin:2px 0 10px; }}
.counts .c {{ font-family:var(--mono); font-size:.78rem; border:1px solid var(--line); border-radius:4px;
             padding:4px 9px; background:var(--panel); color:var(--ink); }}
div[data-testid="stMetric"] {{ background:var(--panel); border:1px solid var(--line); border-radius:8px;
                              padding:10px 14px 8px; }}
div[data-testid="stMetricLabel"] p {{ font-family:var(--mono); text-transform:uppercase; letter-spacing:.08em;
                                     font-size:.7rem !important; color:var(--ink2); }}
div[data-testid="stMetricValue"] {{ font-family:var(--mono); font-size:1.55rem; font-variant-numeric:tabular-nums; }}
div[data-testid="stMetricValue"] > div {{ white-space:normal; line-height:1.2; }}
div[data-testid="stSegmentedControl"] button p {{ font-family:var(--mono); font-size:.82rem; letter-spacing:.03em; }}
[data-testid="stDataFrame"] {{ border:1px solid var(--line); border-radius:6px; }}
[data-testid="stWidgetLabel"] p {{ font-family:var(--mono); font-size:.72rem !important; letter-spacing:.06em;
                                  text-transform:uppercase; color:var(--ink2); }}
</style>
"""


# ------------------------------------------------------------------ formato

def ffecha(d, larga=False):
    if d is None or pd.isna(d):
        return "—"
    d = pd.Timestamp(d)
    base = f"{d.day:02d} {MESES[d.month - 1]} {d.year}"
    return f"{DIAS[d.weekday()]} {base}" if larga else base


def fnum(x, dec=2, suf=""):
    if x is None or pd.isna(x):
        return "—"
    s = f"{float(x):,.{dec}f}".replace(",", " ").replace(".", ",")
    return f"{s}{suf}"


def fpct(x, dec=1):
    return "n/d" if x is None or pd.isna(x) else fnum(100 * x, dec, " %")


def etiqueta(clase):
    if clase is None or pd.isna(clase):
        return None
    return CLASES[int(clase)]


def esc(s):
    return html.escape(str(s))


# ------------------------------------------------------------- lecturas

@st.cache_resource(show_spinner=False)
def _bigquery():
    return L.BigQueryFuente()


@st.cache_data(ttl=300, show_spinner="Consultando BigQuery…")
def _bq(metodo, *args):
    return getattr(_bigquery(), metodo)(*args)


class Lector:
    """Envuelve la fuente. BigQuery se cachea 5 min; la muestra se lee en cada ejecución."""

    def __init__(self, fuente):
        self.fuente = fuente

    def __getattr__(self, metodo):
        if self.fuente.backend == "bigquery":
            return lambda *a: _bq(metodo, *a)
        return getattr(self.fuente, metodo)


def ir(vista, **estado):
    """Callback de navegación: corre antes del script, así puede fijar widgets."""
    st.session_state["vista"] = vista
    for k, v in estado.items():
        st.session_state[k] = v
    if "sg_foco" in estado:
        st.session_state["sg_det"] = tuple(estado["sg_foco"])


def elegir(contenedor, label, options, key, default, **kw):
    """Selectbox cuyo estado se sanea si las opciones cambian (otra versión, otro snapshot)."""
    options = list(options)
    if st.session_state.get(key) not in options:
        st.session_state[key] = default if default in options else (options[0] if options else None)
    return contenedor.selectbox(label, options, key=key, **kw)


def fecha_widget(contenedor, label, key, default, lo, hi):
    lo, hi = pd.Timestamp(lo).date(), pd.Timestamp(hi).date()
    v = st.session_state.get(key)
    if v is None or not (lo <= pd.Timestamp(v).date() <= hi):
        st.session_state[key] = min(max(pd.Timestamp(default).date(), lo), hi)
    else:
        st.session_state[key] = pd.Timestamp(v).date()
    return contenedor.date_input(label, key=key, min_value=lo, max_value=hi, format="DD/MM/YYYY")


# -------------------------------------------------------------- gráficos

def tema(ch):
    return (ch.configure(background="transparent", font=SANS, locale=LOCALE)
            .configure_view(stroke=None)
            .configure_axis(labelColor=TINTA2, titleColor=TINTA2, gridColor=GRID, domainColor=EJE,
                            tickColor=EJE, labelFont=MONO, titleFont=MONO, labelFontSize=11,
                            titleFontSize=11, titleFontWeight="normal", titlePadding=8)
            .configure_axisY(minExtent=64, maxExtent=64)
            .configure_legend(labelColor=TINTA, titleColor=TINTA2, labelFont=MONO, titleFont=MONO,
                              labelFontSize=11, titleFontSize=11, orient="top", direction="horizontal")
            .configure_title(color=TINTA, font=MONO, fontSize=12, anchor="start", fontWeight="normal",
                             subtitleColor=TINTA2, subtitleFont=SANS, subtitleFontSize=11))


def eje_x(desde, hasta, titulo=None, etiquetas=True):
    return alt.X("fecha:T", title=titulo,
                 scale=alt.Scale(domain=[pd.Timestamp(desde).isoformat(), pd.Timestamp(hasta).isoformat()]),
                 axis=alt.Axis(format="%d %b", labels=etiquetas, ticks=etiquetas, labelAngle=0, tickCount=8))


def hover_rule(base, x):
    sel = alt.selection_point(fields=["fecha"], nearest=True, on="pointerover", empty=False, clear="pointerout")
    pts = base.mark_point(size=120, opacity=0).encode(x=x).add_params(sel)
    rule = base.mark_rule(color="#5d6878", strokeWidth=1).encode(x=x).transform_filter(sel)
    return pts, rule


def tramos(df, desde, hasta, col):
    """Segmenta la línea donde hay días hábiles sin cotización: no se dibuja a través de ellos."""
    d = df[df[col].notna()].sort_values("fecha").copy()
    if d.empty:
        d["tramo"] = []
        return d
    habiles = pd.bdate_range(pd.Timestamp(desde), pd.Timestamp(hasta))
    presentes = set(d["fecha"])
    faltan = pd.Series([f for f in habiles if f not in presentes], dtype="datetime64[ns]")
    prev = d["fecha"].shift()
    corte = [bool(((faltan > a) & (faltan < b)).any()) if pd.notna(a) else False
             for a, b in zip(prev, d["fecha"])]
    d["tramo"] = pd.Series(corte, index=d.index).cumsum()
    return d


def grafico_precio(s, desde, hasta, moneda, sin_cot):
    d = tramos(s, desde, hasta, "precio_cierre")
    x = eje_x(desde, hasta, etiquetas=False)
    base = alt.Chart(d)
    tip = [alt.Tooltip("fecha:T", title="Fecha", format="%a %d %b %Y"),
           alt.Tooltip("precio_cierre:Q", title=f"Cierre ({moneda})", format=",.2f"),
           alt.Tooltip("retorno_diario_pct:Q", title="Retorno diario (%)", format="+.2f"),
           alt.Tooltip("monto_negociado:Q", title=f"Monto ({moneda})", format=",.0f")]
    linea = base.mark_line(color=PRECIO, strokeWidth=2, interpolate="linear").encode(
        x=x, y=alt.Y("precio_cierre:Q", title=f"Cierre ({moneda})", scale=alt.Scale(zero=False)),
        detail="tramo:N")
    puntos = base.mark_circle(color=PRECIO, size=16, opacity=.9).encode(x=x, y="precio_cierre:Q")
    pts, rule = hover_rule(base, x)
    capas = [linea, puntos, rule, pts.encode(y="precio_cierre:Q", tooltip=tip)]
    if len(sin_cot):
        g = pd.DataFrame({"fecha": sin_cot, "txt": "Día hábil sin cotización"})
        capas.insert(0, alt.Chart(g).mark_rule(color="#3a4452", strokeDash=[2, 3], strokeWidth=1).encode(
            x=x, tooltip=[alt.Tooltip("fecha:T", title="Sin cotización", format="%a %d %b %Y")]))
    return alt.layer(*capas).properties(height=250, title=alt.TitleParams(
        f"Precio de cierre · {moneda}", subtitle="Solo cierres observados. Las líneas punteadas marcan días hábiles sin cotización."))


def grafico_score(s, desde, hasta):
    d = tramos(s, desde, hasta, "score_riesgo")
    d["clase"] = d["clase_predicha"].map(etiqueta)
    d["glifo"] = d["clase"].map(GLIFO_CLASE)
    x = eje_x(desde, hasta)
    base = alt.Chart(d)
    linea = base.mark_line(color="#9aa6b5", strokeWidth=1.5).encode(
        x=x, y=alt.Y("score_riesgo:Q", title="Score [0–1]", scale=alt.Scale(domain=[0, 1])), detail="tramo:N")
    puntos = base.mark_point(filled=True, size=64, stroke=PANEL, strokeWidth=1.5).encode(
        x=x, y="score_riesgo:Q",
        color=alt.Color("clase:N", legend=None, scale=alt.Scale(domain=list(CLASES), range=[COLOR_CLASE[c] for c in CLASES])),
        shape=alt.Shape("clase:N", legend=None, scale=alt.Scale(domain=list(CLASES), range=[FORMA_CLASE[c] for c in CLASES])),
        tooltip=[alt.Tooltip("fecha:T", title="Corte", format="%a %d %b %Y"),
                 alt.Tooltip("glifo:N", title="Clase"), alt.Tooltip("score_riesgo:Q", title="Score", format=".3f")])
    pts, rule = hover_rule(base, x)
    return alt.layer(linea, rule, puntos, pts.encode(y="score_riesgo:Q")).properties(height=170, title=alt.TitleParams(
        "Score de riesgo del modelo · [0–1]",
        subtitle="Forma y color por clase predicha: ● BAJO  ■ MEDIO  ▲ ALTO. Indicador del modelo, no probabilidad de pérdida."))


def grafico_contexto(s, desde, hasta, moneda):
    x = eje_x(desde, hasta, etiquetas=False)
    m = s[s["monto_negociado"].notna()]
    monto = alt.Chart(m).mark_bar(color="#3d5a7a", width=3,
                                  cornerRadiusTopLeft=1, cornerRadiusTopRight=1).encode(
        x=x, y=alt.Y("monto_negociado:Q", title=f"Monto ({moneda})", axis=alt.Axis(format=",.0f", tickCount=3)),
        tooltip=[alt.Tooltip("fecha:T", title="Fecha", format="%a %d %b %Y"),
                 alt.Tooltip("monto_negociado:Q", title=f"Monto ({moneda})", format=",.0f")]
    ).properties(height=110)

    def linea(col, titulo, unidad, fmt, dominio=None, eje=True):
        d = tramos(s, desde, hasta, col)
        y = alt.Y(f"{col}:Q", title=unidad, scale=alt.Scale(domain=dominio) if dominio else alt.Scale(zero=False),
                  axis=alt.Axis(tickCount=3))
        b = alt.Chart(d)
        return alt.layer(
            b.mark_line(color="#9aa6b5", strokeWidth=1.5).encode(x=eje_x(desde, hasta, etiquetas=eje), y=y, detail="tramo:N"),
            b.mark_circle(color="#9aa6b5", size=18).encode(
                x=eje_x(desde, hasta, etiquetas=eje), y=y,
                tooltip=[alt.Tooltip("fecha:T", title="Corte", format="%a %d %b %Y"),
                         alt.Tooltip(f"{col}:Q", title=unidad, format=fmt)])
        ).properties(height=110)

    vol = linea("volatilidad_20d_pct", None, "Vol. 20d (%)", ".2f", eje=False)
    frec = linea("frecuencia_cotizacion_20d", None, "Frec. 20d", ".2f", [0, 1], eje=True)
    return monto, vol, frec


def grafico_alto_por_corte(conteo, corte):
    d = conteo.copy()
    d["fecha"] = d["fecha_corte"]
    d["sel"] = d["fecha"].eq(pd.Timestamp(corte))
    d["prop"] = d["alto"] / d["evaluados"]
    ch = alt.Chart(d).mark_bar(cornerRadiusTopLeft=2, cornerRadiusTopRight=2, width=alt.RelativeBandSize(0.72)).encode(
        x=alt.X("fecha:O", title=None, timeUnit="yearmonthdate",
                axis=alt.Axis(format="%d %b", labelAngle=0, labelOverlap=True)),
        y=alt.Y("alto:Q", title="Valores ALTO", axis=alt.Axis(tickMinStep=1, format="d")),
        color=alt.condition("datum.sel", alt.value(COLOR_CLASE["ALTO"]), alt.value("#34414f")),
        tooltip=[alt.Tooltip("fecha:T", title="Corte", format="%a %d %b %Y"),
                 alt.Tooltip("alto:Q", title="Clasificados ALTO"), alt.Tooltip("evaluados:Q", title="Evaluados"),
                 alt.Tooltip("prop:Q", title="ALTO ÷ evaluados", format=".0%")])
    return ch.properties(height=300)


def grafico_dispersion(ev, foco=None):
    d = ev[ev["evaluable"]].copy()
    d["glifo"] = d["resultado"].map(GLIFO_RES)
    d["clase"] = d["clase_predicha"].map(etiqueta)
    orden = [L.ACIERTO, L.FALSA, L.OMISION, L.NEGATIVO]
    base = alt.Chart(d)
    puntos = base.mark_point(filled=True, size=70, stroke=PANEL, strokeWidth=1.2, opacity=.95).encode(
        x=alt.X("score_riesgo:Q", title="Score del modelo en el corte", scale=alt.Scale(domain=[0, 1])),
        y=alt.Y("movimiento_max_pct:Q", title=f"Mayor |retorno| en {HORIZON} días (%)"),
        color=alt.Color("resultado:N", legend=None, scale=alt.Scale(domain=orden, range=[COLOR_RES[r] for r in orden])),
        shape=alt.Shape("resultado:N", legend=None, scale=alt.Scale(domain=orden, range=[FORMA_RES[r] for r in orden])),
        tooltip=[alt.Tooltip("nemonico:N", title="Nemónico"),
                 alt.Tooltip("fecha_corte:T", title="Corte", format="%a %d %b %Y"),
                 alt.Tooltip("clase:N", title="Clase predicha"),
                 alt.Tooltip("score_riesgo:Q", title="Score", format=".3f"),
                 alt.Tooltip("movimiento_max_pct:Q", title="Mayor |retorno| (%)", format=".2f"),
                 alt.Tooltip("glifo:N", title="Resultado")])
    umbral = pd.DataFrame({"y": [UMBRAL_ALTO, UMBRAL_MEDIO],
                           "t": [f"Umbral ALTO {fnum(UMBRAL_ALTO, 1)} % · provisional", f"MEDIO {fnum(UMBRAL_MEDIO, 0)} %"],
                           "c": [COLOR_CLASE["ALTO"], "#5d6878"]})
    reglas = alt.Chart(umbral).mark_rule(strokeDash=[5, 4], strokeWidth=1.2).encode(
        y="y:Q", color=alt.Color("c:N", scale=None))
    textos = alt.Chart(umbral).mark_text(align="right", dx=-2, dy=-7, font=MONO, fontSize=10).encode(
        x=alt.datum(1.0), y="y:Q", text="t:N", color=alt.Color("c:N", scale=None))
    capas = [reglas, puntos, textos]
    if foco is not None:
        f = d[(d["nemonico"] == foco[0]) & (d["fecha_corte"] == pd.Timestamp(foco[1]))]
        if len(f):
            capas.append(alt.Chart(f).mark_point(size=380, stroke=TINTA, strokeWidth=1.5, filled=False).encode(
                x="score_riesgo:Q", y="movimiento_max_pct:Q"))
    return alt.layer(*capas).properties(height=340)


def grafico_posterior(r, corte):
    d = r.copy()
    d["etq"] = [f"D+{k} · {DIAS[f.weekday()]} {f.day:02d}" for k, f in zip(d["dia"], d["fecha"])]
    d["abs"] = d["retorno_diario_pct"].abs()
    d["supera"] = d["abs"] >= UMBRAL_ALTO
    d["y0"] = 0.0
    orden = d["etq"].tolist()
    x = alt.X("etq:N", sort=orden, title=None, axis=alt.Axis(labelAngle=0, labelFont=MONO))
    obs = d[d["retorno_diario_pct"].notna()]
    falt = d[d["retorno_diario_pct"].isna()]
    lim = max(UMBRAL_ALTO * 1.6, float(obs["abs"].max() * 1.25) if len(obs) else 0)
    barras = alt.Chart(obs).mark_bar(width=alt.RelativeBandSize(0.55), cornerRadius=2).encode(
        x=x, y=alt.Y("retorno_diario_pct:Q", title="Retorno diario (%)", scale=alt.Scale(domain=[-lim, lim])),
        y2="y0:Q",
        color=alt.condition("datum.supera", alt.value(COLOR_CLASE["ALTO"]), alt.value("#5f7c9c")),
        tooltip=[alt.Tooltip("fecha:T", title="Fecha", format="%a %d %b %Y"),
                 alt.Tooltip("retorno_diario_pct:Q", title="Retorno (%)", format="+.2f")])
    valores = alt.layer(*[
        alt.Chart(obs[obs["retorno_diario_pct"] >= 0] if pos else obs[obs["retorno_diario_pct"] < 0])
        .mark_text(font=MONO, fontSize=11, color=TINTA, dy=-8 if pos else 12)
        .encode(x=x, y=alt.Y("retorno_diario_pct:Q"), text=alt.Text("retorno_diario_pct:Q", format="+.2f"))
        for pos in (True, False)])
    faltan = alt.Chart(falt).mark_text(font=MONO, fontSize=10, color=TINTA2).encode(
        x=x, y=alt.value(150), text="situacion:N")
    u = pd.DataFrame({"y": [UMBRAL_ALTO, -UMBRAL_ALTO]})
    umbral = alt.Chart(u).mark_rule(color=COLOR_CLASE["ALTO"], strokeDash=[5, 4], strokeWidth=1.2).encode(y="y:Q")
    cero = alt.Chart(pd.DataFrame({"y": [0]})).mark_rule(color=EJE).encode(y="y:Q")
    base_x = alt.Chart(d).mark_point(opacity=0).encode(x=x)
    return alt.layer(base_x, cero, umbral, barras, valores, faltan).properties(height=300)


def mostrar(ch, key=None):
    st.altair_chart(tema(ch), width="stretch", theme=None, key=key)


# ------------------------------------------------------------------ vistas

def barra_superior(fuente, origen, version, horizonte):
    if fuente.sintetico:
        estado = "<span class='chip synth'>▲ DATOS SINTÉTICOS · MUESTRA LOCAL</span>"
    else:
        estado = "<span class='chip live'>● BIGQUERY · bvl-analytics-2026.gold_analytics</span>"
    st.markdown(
        f"<div class='tb'><span class='brand'>BVL<b>/</b>RIESGO</span>"
        f"<span class='sub'>Terminal analítica · predicciones publicadas, sin reentrenar</span><span class='sp'></span>"
        f"{estado}<span class='chip'>ORIGEN {esc(origen)}</span>"
        f"<span class='chip on'>MODELO {esc(version)}</span><span class='chip on'>H = {int(horizonte)} DÍAS</span></div>",
        unsafe_allow_html=True)


def cinta(resumen):
    p = resumen["pred"]
    if p.empty:
        return
    items = []
    for _, r in p.head(24).iterrows():
        c = etiqueta(r["clase_predicha"])
        g = GLIFO_CLASE.get(c, "—").split(" ")[0] if c else "—"
        col = COLOR_CLASE.get(c, TINTA2)
        items.append(f"<span class='tk'>{esc(r['nemonico'])}<span class='g' style='color:{col}'>{g}</span>"
                     f"<i>{fnum(r['score_riesgo'], 2)}</i></span>")
    st.markdown(f"<div class='tape'>{''.join(items)}</div>", unsafe_allow_html=True)


def leyenda_clases():
    partes = [f"<span style='color:{COLOR_CLASE[c]}'>{GLIFO_CLASE[c]}</span>" for c in CLASES]
    st.markdown(f"<div class='legend'>Clase predicha: {' '.join(partes)}</div>", unsafe_allow_html=True)


def vista_resumen(lec, version, h):
    fechas = lec.fechas_disponibles(version, h)
    if not fechas:
        st.info("No hay cortes publicados para esta versión y horizonte.")
        return
    f1, f2 = st.columns([1, 3], vertical_alignment="bottom")
    corte = elegir(f1, "Fecha de corte", fechas, "rs_corte", fechas[0], format_func=ffecha)
    ultimo = " · último disponible" if corte == fechas[0] else f" · último disponible {ffecha(fechas[0])}"
    f2.markdown(f"<div class='ctx'>Consultando el corte <b>{ffecha(corte, True)}</b>{ultimo} · "
                f"{len(fechas)} cortes publicados</div>", unsafe_allow_html=True)
    r = lec.resumen_corte(version, h, corte)
    cinta(r)
    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Valores evaluados", r["evaluados"], help="Nemónicos con predicción publicada en el corte.")
    k2.metric("Clasificados ALTO", r["alto"], help="Conteo de valores con clase predicha ALTO en el corte.")
    k3.metric("Proporción ALTO", fpct(r["proporcion_alto"]),
              help="Valores ALTO ÷ valores evaluados en esta fecha (conteos del corte, no promedios).")
    hhi_txt = fnum(r["hhi"], 0) if r["hhi"] is not None else "Sin dato de cobertura suficiente"
    k4.metric("HHI del mercado · SAB", hhi_txt, help=r["motivo_hhi"])
    st.markdown(
        "<div class='note'>El <b>HHI</b> (Herfindahl‑Hirschman) mide cuán concentrada está la actividad entre las "
        "sociedades agentes de bolsa: suma de los cuadrados de sus participaciones (%). 10 000 indica que una sola SAB "
        f"concentra todo; valores bajos, actividad repartida. Estado: {esc(r['motivo_hhi'])}</div>",
        unsafe_allow_html=True)

    izq, der = st.columns([3, 2], gap="large")
    with izq:
        st.markdown("<div class='ptitle'><b>Valores por score de riesgo</b> · selecciona una fila para ver su detalle</div>",
                    unsafe_allow_html=True)
        leyenda_clases()
        p = r["pred"]
        if p.empty:
            st.info("El corte no tiene predicciones para esta versión y horizonte.")
            return
        tabla = pd.DataFrame({
            "Nemónico": p["nemonico"],
            "Clase": p["clase_predicha"].map(etiqueta).map(GLIFO_CLASE),
            "Score": p["score_riesgo"],
            "Frec. 20d": p["frecuencia_cotizacion_20d"],
            "Vol. 20d (%)": p["volatilidad_20d_pct"],
        })
        color = {GLIFO_CLASE[c]: f"color:{COLOR_CLASE[c]};font-weight:600" for c in CLASES}
        estilo = (tabla.style.map(lambda v: color.get(v, ""), subset=["Clase"])
                  .format({"Score": lambda v: fnum(v, 3), "Frec. 20d": lambda v: fnum(v, 2),
                           "Vol. 20d (%)": lambda v: fnum(v, 2)}, na_rep="—"))
        nems = p["nemonico"].tolist()

        def al_seleccionar():
            filas = st.session_state["rs_tabla"].selection.rows
            if filas:
                ir("Análisis por valor", av_nem=nems[filas[0]], av_hasta=pd.Timestamp(corte).date(),
                   sg_foco=(nems[filas[0]], pd.Timestamp(corte).date()))

        st.dataframe(estilo, hide_index=True, width="stretch", height=min(38 + 35 * len(tabla), 420),
                     key="rs_tabla", on_select=al_seleccionar, selection_mode="single-row", placeholder="—",
                     column_config={"Nemónico": st.column_config.TextColumn(width="small"),
                                    "Score": st.column_config.Column(help="Indicador del modelo en [0, 1]: "
                                                                     "esperanza de la clase ÷ 2. No es probabilidad de pérdida.")})
        altos = p.loc[p["clase_predicha"].eq(2), "nemonico"].tolist()
        a1, a2 = st.columns([2, 1], vertical_alignment="bottom")
        dest = elegir(a1, "Abrir detalle de", nems, "rs_destino", (altos or nems)[0],
                      format_func=lambda n: f"{n}  ·  {GLIFO_CLASE.get(etiqueta(p.set_index('nemonico').loc[n, 'clase_predicha']), '—')}")
        a2.button("Analizar valor →", type="primary", key="rs_ir", width="stretch", on_click=ir,
                  args=("Análisis por valor",),
                  kwargs=dict(av_nem=dest, av_hasta=pd.Timestamp(corte).date(),
                              sg_foco=(dest, pd.Timestamp(corte).date())))
    with der:
        desde = pd.Timestamp(corte) - timedelta(days=45)
        conteo = lec.conteo_por_corte(version, h, desde.date(), corte)
        st.markdown(f"<div class='ptitle'><b>Valores ALTO por corte</b> · {ffecha(desde)} → {ffecha(corte)}</div>",
                    unsafe_allow_html=True)
        if conteo.empty:
            st.info("Sin cortes previos en la ventana.")
        else:
            mostrar(grafico_alto_por_corte(conteo, corte), key="rs_hist")
            st.markdown("<div class='note'>Barra roja: corte consultado. Cada barra cuenta valores ALTO; el tooltip "
                        "muestra ALTO ÷ evaluados de esa misma fecha.</div>", unsafe_allow_html=True)


def vista_valor(lec, version, h):
    nems = lec.nemonicos(version, h)
    fechas = lec.fechas_disponibles(version, h)
    if not nems or not fechas:
        st.info("No hay valores con predicciones para esta versión y horizonte.")
        return
    f1, f2, f3, f4 = st.columns([1.2, 1, 1, 2.2], vertical_alignment="bottom")
    nem = elegir(f1, "Nemónico", nems, "av_nem", nems[0])
    lo, hi = lec.rango_mercado(nem)
    if lo is None:
        st.warning(f"{nem} no tiene filas en mercado_valor_diario para el origen seleccionado.")
        return
    hi_mercado = hi
    hi = max(hi, pd.Timestamp(fechas[0]))
    hasta = fecha_widget(f3, "Hasta", "av_hasta", fechas[0], lo, hi)
    desde = fecha_widget(f2, "Desde", "av_desde", pd.Timestamp(hasta) - timedelta(days=75), lo, hi)
    if desde > hasta:
        st.error("La fecha inicial es posterior a la final. Ajusta el intervalo.")
        return
    s = lec.serie_valor(nem, desde, hasta, version, h)
    if s.empty:
        st.info(f"Sin coincidencias para {nem} entre {ffecha(desde)} y {ffecha(hasta)}. Amplía el intervalo.")
        return
    monedas = s["moneda_referencia"].dropna().unique().tolist()
    moneda = monedas[0] if len(monedas) == 1 else ("moneda n/d" if not monedas else "MONEDAS MIXTAS")
    f4.markdown(f"<div class='ctx'><b>{esc(nem)}</b> · {ffecha(desde)} → {ffecha(hasta)} · unidad de precio y "
                f"monto <b>{esc(moneda)}</b> · modelo {esc(version)}, H={int(h)} d</div>", unsafe_allow_html=True)
    if len(monedas) > 1:
        st.warning(f"La serie mezcla monedas ({', '.join(monedas)}). No se comparan ni suman montos entre monedas; "
                   "acota el intervalo a una sola moneda.")
    sin_cot = L.dias_sin_cotizacion(s, desde, hasta)
    obs = s[s["en_mercado"] & s["precio_cierre"].notna()]
    pr = s[s["con_prediccion"]]
    ult = pr.iloc[-1] if len(pr) else None
    k = st.columns(5)
    k[0].metric(f"Último cierre · {moneda}", fnum(obs["precio_cierre"].iloc[-1], 2) if len(obs) else "—",
                help=f"Cierre del {ffecha(obs['fecha'].iloc[-1]) if len(obs) else '—'}.")
    c = etiqueta(ult["clase_predicha"]) if ult is not None else None
    k[1].metric("Clase · último corte", GLIFO_CLASE.get(c, "Sin predicción"),
                help=f"Corte {ffecha(ult['fecha']) if ult is not None else '—'}.")
    k[2].metric("Score · último corte", fnum(ult["score_riesgo"], 3) if ult is not None else "—")
    k[3].metric("Frecuencia 20 d", fnum(ult["frecuencia_cotizacion_20d"], 2) if ult is not None else "—",
                help="Cierres válidos en los últimos 20 días calendario ÷ 20, incluidos fines de semana.")
    k[4].metric("Días hábiles sin cotización", len(sin_cot), help="Lunes a viernes del intervalo sin cierre en el snapshot.")

    mostrar(grafico_precio(s, desde, hasta, moneda, sin_cot), key="av_precio")
    if len(pr):
        mostrar(grafico_score(s, desde, hasta), key="av_score")
    else:
        st.info("No hay predicciones publicadas en este intervalo; el score aparece desde el primer corte del modelo.")
    st.markdown("<div class='ptitle'><b>Contexto</b> · mismas fechas, escalas independientes</div>", unsafe_allow_html=True)
    monto, vol, frec = grafico_contexto(s, desde, hasta, moneda)
    for titulo, ch, key in ((f"Monto negociado · {moneda} · diario, sin agregar ni convertir", monto, "av_monto"),
                            ("Volatilidad 20 días · desviación estándar muestral del retorno diario (%)", vol, "av_vol"),
                            ("Frecuencia de cotización · cierres válidos en 20 días calendario ÷ 20", frec, "av_frec")):
        st.markdown(f"<div class='note' style='font-family:var(--mono);margin:6px 0 -6px'>{titulo}</div>",
                    unsafe_allow_html=True)
        mostrar(ch, key=key)
    st.markdown(
        "<div class='note'>La <b>frecuencia</b> cuenta cierres válidos en una ventana de <b>20 días calendario</b> y "
        "divide entre 20; como incluye fines de semana, un valor que cotiza todos los días hábiles ronda 0,70. "
        "Volatilidad, frecuencia y score provienen de ml_predicciones_riesgo; precio y monto de mercado_valor_diario. "
        "Los días sin cotización no se rellenan. Estos indicadores son <b>contexto</b> para interpretar la alerta: "
        "el modelo no tiene un método de explicación implementado, así que no se atribuye qué variable motivó "
        "una predicción individual.</div>", unsafe_allow_html=True)

    altos = pr[pr["clase_predicha"].eq(2)]
    completos = altos[altos["fecha"] + timedelta(days=HORIZON) <= pd.Timestamp(hi_mercado)]
    candidatos = completos if len(completos) else (altos if len(altos) else pr)
    foco = (nem, pd.Timestamp(candidatos["fecha"].iloc[-1]).date()) if len(candidatos) else None
    b1, b2 = st.columns([3, 1], vertical_alignment="center")
    if foco:
        tipo = "la última alerta ALTO con horizonte completo" if len(completos) else "el último corte"
        b1.markdown(f"<div class='ctx'>¿Qué ocurrió después de {tipo}, el <b>{ffecha(foco[1])}</b>? "
                    f"Revisa los {HORIZON} días calendario siguientes.</div>", unsafe_allow_html=True)
        b2.button("Ver seguimiento →", type="primary", key="av_ir", width="stretch", on_click=ir,
                  args=("Seguimiento de alertas",), kwargs=dict(sg_nem=nem, sg_foco=foco))
    with st.expander(f"Datos del cruce mercado × predicción · {len(s)} filas"):
        dup = int(s.duplicated(["nemonico", "fecha"]).sum())
        sin_m = int((~s["en_mercado"]).sum())
        st.markdown(f"<div class='note'>Clave (nemonico, fecha) ↔ (nemonico, fecha_corte), versión {esc(version)}, "
                    f"horizonte {int(h)} fijados antes del cruce · duplicados: <b>{dup}</b> · cortes con predicción: "
                    f"<b>{len(pr)}</b> · cortes sin fila de mercado en el origen: <b>{sin_m}</b></div>",
                    unsafe_allow_html=True)
        vista = s.assign(clase=s["clase_predicha"].map(etiqueta).map(GLIFO_CLASE))[
            ["fecha", "precio_cierre", "retorno_diario_pct", "monto_negociado", "moneda_referencia", "clase",
             "score_riesgo", "frecuencia_cotizacion_20d", "volatilidad_20d_pct"]].sort_values("fecha", ascending=False)
        st.dataframe(vista, hide_index=True, width="stretch", key="av_tabla", placeholder="—",
                     column_config={"fecha": st.column_config.DateColumn("Fecha", format="DD/MM/YYYY")})


def vista_alertas(lec, version, h, fuente):
    fechas = lec.fechas_disponibles(version, h)
    nems = lec.nemonicos(version, h)
    if not fechas:
        st.info("No hay cortes publicados para esta versión y horizonte.")
        return
    st.markdown(
        f"<div class='callout'><span class='k'>DEFINICIÓN DE LA ETIQUETA · UMBRAL PROVISIONAL</span>"
        f"Para cada corte se toma el mayor movimiento diario absoluto |retorno| observado en los <b>{HORIZON} días "
        f"calendario siguientes</b>. <b>ALTO</b> si alcanza <b>{fnum(UMBRAL_ALTO, 1)} % o más</b>; MEDIO entre "
        f"{fnum(UMBRAL_MEDIO, 0)} % y {fnum(UMBRAL_ALTO, 1)} %; BAJO por debajo de {fnum(UMBRAL_MEDIO, 0)} %. Es la misma "
        "regla del pipeline (scripts/processing/etiqueta.py) y está pendiente de validación de negocio. Los cortes sin "
        "horizonte completo o sin retornos observados quedan <b>pendientes</b> y no entran en las métricas.</div>",
        unsafe_allow_html=True)
    f1, f2, f3, f4 = st.columns([1, 1, 1.2, 1.6], vertical_alignment="bottom")
    desde = fecha_widget(f1, "Cortes desde", "sg_desde", fechas[-1], fechas[-1], fechas[0])
    hasta = fecha_widget(f2, "Cortes hasta", "sg_hasta", fechas[0], fechas[-1], fechas[0])
    nem = elegir(f3, "Nemónico", ["Todos", *nems], "sg_nem", "Todos")
    filtro = elegir(f4, "Mostrar en la tabla", ["Todos los cortes", "Solo alertas ALTO", "Solo movimientos altos",
                                                "Solo pendientes"], "sg_filtro", "Todos los cortes")
    if desde > hasta:
        st.error("La fecha inicial es posterior a la final. Ajusta el periodo.")
        return
    ev = lec.alertas(version, h, desde, hasta, None if nem == "Todos" else nem)
    if ev.empty:
        st.info("Sin predicciones en el periodo y población elegidos.")
        return
    m = L.metricas_alto(ev)
    k = st.columns(5)
    k[0].metric("Precisión ALTO", fpct(m["precision_alto"]), help="Aciertos ÷ alertas ALTO evaluables.")
    k[1].metric("Recall ALTO", fpct(m["recall_alto"]), help="Aciertos ÷ movimientos ALTO observados.")
    k[2].metric("F1 ALTO", fnum(m["f1_alto"], 3) if m["f1_alto"] is not None else "n/d")
    k[3].metric("Soporte ALTO", m["soporte_alto"], help="Cortes evaluables cuyo movimiento observado fue ALTO.")
    k[4].metric("Pendientes excluidos", m["pendientes"])
    poblacion = "todos los valores" if nem == "Todos" else nem
    periodo = f"{ffecha(m['desde'])} → {ffecha(m['hasta'])}" if m["evaluados"] else "sin cortes evaluables"
    st.markdown(f"<div class='note'>Seguimiento del <b>conjunto publicado</b> · periodo evaluado {periodo} · población: "
                f"{m['evaluados']} cortes evaluables de {m['valores']} {'valor' if m['valores'] == 1 else 'valores'} ({esc(poblacion)}) · "
                f"{m['pendientes']} cortes pendientes excluidos · tasa de alertas ALTO "
                f"{fpct(m['proporcion_alertas_alto'])} (alertas ÷ cortes evaluables).</div>", unsafe_allow_html=True)
    cuenta = ev["resultado"].value_counts()
    st.markdown("<div class='counts'>" + "".join(
        f"<span class='c' style='border-left:3px solid {COLOR_RES[r]}'>{GLIFO_RES[r]} · <b>{int(cuenta.get(r, 0))}</b></span>"
        for r in L.RESULTADOS) + "</div>", unsafe_allow_html=True)

    alertas = ev[ev["clase_predicha"].eq(2)].sort_values(["fecha_corte", "score_riesgo"], ascending=[False, False])
    opciones = [(n, pd.Timestamp(f).date()) for n, f in zip(alertas["nemonico"], alertas["fecha_corte"])]
    foco = st.session_state.get("sg_foco")
    foco = tuple(foco) if foco else None
    todas = [(n, pd.Timestamp(f).date()) for n, f in zip(ev["nemonico"], ev["fecha_corte"])]
    if foco and foco in todas and foco not in opciones:
        opciones = [foco, *opciones]
    evaluable = {(n, pd.Timestamp(f).date()): bool(e) for n, f, e in zip(ev["nemonico"], ev["fecha_corte"], ev["evaluable"])}
    defecto = foco if foco in opciones else next((o for o in opciones if evaluable.get(o)), opciones[0] if opciones else None)
    izq, der = st.columns([1.15, 1], gap="large")
    sel = None
    with der:
        st.markdown(f"<div class='ptitle'><b>Qué ocurrió después</b> · {HORIZON} días calendario tras el corte</div>",
                    unsafe_allow_html=True)
        if not opciones:
            st.info("No hay alertas ALTO en el periodo y población elegidos.")
        else:
            sel = elegir(st, "Alerta", opciones, "sg_det", defecto,
                         format_func=lambda o: f"{o[0]} · corte {ffecha(o[1])}" + ("" if evaluable.get(o) else " · pendiente"))
    with izq:
        st.markdown("<div class='ptitle'><b>Score vs. movimiento observado</b> · cortes evaluables</div>",
                    unsafe_allow_html=True)
        if m["evaluados"]:
            simbolo = {"circle": "●", "square": "■", "triangle-up": "▲"}
            st.markdown("<div class='legend'>" + "".join(
                f"<span><b style='color:{COLOR_RES[r]}'>{simbolo[FORMA_RES[r]]}</b> {r}</span>"
                for r in (L.ACIERTO, L.FALSA, L.OMISION, L.NEGATIVO)) + "<span>◯ alerta seleccionada</span></div>",
                unsafe_allow_html=True)
            mostrar(grafico_dispersion(ev, sel), key="sg_disp")
        else:
            st.info("Todos los cortes del periodo están pendientes de evaluación.")
    with der:
        if sel is not None:
            fila = ev[(ev["nemonico"] == sel[0]) & (ev["fecha_corte"] == pd.Timestamp(sel[1]))].iloc[0]
            c = etiqueta(fila["clase_predicha"])
            res = fila["resultado"]
            post = lec.retornos_posteriores(sel[0], sel[1])
            mostrar(grafico_posterior(post, sel[1]), key="sg_post")
            if res == L.PENDIENTE:
                motivo = ("el horizonte aún no está completo en el snapshot" if not fila["horizonte_completo"]
                          else "no hay retornos observados en la ventana")
                det = f"<b>{GLIFO_RES[res]}</b>: {motivo}."
            else:
                det = (f"Mayor |retorno| <b>{fnum(fila['movimiento_max_pct'], 2)} %</b> el {ffecha(fila['fecha_movimiento'])} "
                       f"→ clase observada <b>{GLIFO_CLASE[etiqueta(fila['clase_observada'])]}</b> · "
                       f"resultado <b style='color:{COLOR_RES[res]}'>{GLIFO_RES[res]}</b>.")
            st.markdown(f"<div class='note'>Predicción en el corte: <b style='color:{COLOR_CLASE[c]}'>{GLIFO_CLASE[c]}</b>, "
                        f"score {fnum(fila['score_riesgo'], 3)} · retornos observados: {int(fila['retornos_observados'] or 0)} de "
                        f"{HORIZON} días · {det}</div>", unsafe_allow_html=True)
            st.button("Ver precio y frecuencia del valor →", key="sg_ir", on_click=ir, args=("Análisis por valor",),
                      kwargs=dict(av_nem=sel[0], av_hasta=min(pd.Timestamp(sel[1]) + timedelta(days=HORIZON),
                                                              pd.Timestamp(fechas[0])).date(), sg_foco=sel))

    st.markdown("<div class='ptitle'><b>Alertas por valor y fecha</b></div>", unsafe_allow_html=True)
    t = ev.copy()
    if filtro == "Solo alertas ALTO":
        t = t[t["clase_predicha"].eq(2)]
    elif filtro == "Solo movimientos altos":
        t = t[t["clase_observada"].eq(2)]
    elif filtro == "Solo pendientes":
        t = t[t["resultado"] == L.PENDIENTE]
    t = t.sort_values(["fecha_corte", "score_riesgo"], ascending=[False, False])
    tabla = pd.DataFrame({
        "Nemónico": t["nemonico"], "Corte": t["fecha_corte"].dt.date,
        "Clase predicha": t["clase_predicha"].map(etiqueta).map(GLIFO_CLASE), "Score": t["score_riesgo"],
        f"Mayor |ret.| {HORIZON}d (%)": t["movimiento_max_pct"].where(t["evaluable"]),
        "Fecha del movimiento": t["fecha_movimiento"].where(t["evaluable"]).dt.date,
        "Retornos obs.": t["retornos_observados"],
        "Clase observada": t["clase_observada"].map(etiqueta).map(GLIFO_CLASE),
        "Resultado": t["resultado"].map(GLIFO_RES)})
    if tabla.empty:
        st.info("Ningún corte coincide con el filtro de la tabla.")
    else:
        cc = {GLIFO_CLASE[c]: f"color:{COLOR_CLASE[c]};font-weight:600" for c in CLASES}
        cr = {GLIFO_RES[r]: f"color:{COLOR_RES[r] if r not in (L.NEGATIVO, L.PENDIENTE) else TINTA2}" for r in L.RESULTADOS}
        estilo = (tabla.style.map(lambda v: cc.get(v, ""), subset=["Clase predicha", "Clase observada"])
                  .map(lambda v: cr.get(v, ""), subset=["Resultado"])
                  .format({"Score": lambda v: fnum(v, 3), f"Mayor |ret.| {HORIZON}d (%)": lambda v: fnum(v, 2),
                           "Corte": ffecha, "Fecha del movimiento": ffecha}, na_rep="—"))
        st.dataframe(estilo, hide_index=True, width="stretch", height=min(38 + 35 * len(tabla), 460), key="sg_tabla",
                     placeholder="—", column_config={"Retornos obs.": st.column_config.NumberColumn(width="small"),
                                                     "Score": st.column_config.Column(width="small")})

    st.markdown("<div class='ptitle'><b>Métricas del entrenamiento</b> · conjunto distinto del seguimiento anterior</div>",
                unsafe_allow_html=True)
    corridas = lec.ultimas_corridas(10)
    propia = corridas[corridas["modelo_version"] == version] if len(corridas) else corridas
    evaluacion = lec.evaluacion_pipeline()
    c1, c2 = st.columns([1, 1.4], gap="large")
    with c1:
        if propia.empty:
            st.info("No hay corridas registradas para esta versión del modelo.")
        else:
            ult = propia.iloc[0]
            filas = [("F1 ALTO", ult["f1_clase_minoritaria"], ult["f1_baseline_minoritaria"])]
            if evaluacion:
                mo, ba = evaluacion["modelo"], evaluacion["baseline"]
                filas = [("Precisión ALTO", mo["precision_alto"], ba["precision_alto"]),
                         ("Recall ALTO", mo["recall_alto"], ba["recall_alto"]),
                         ("F1 ALTO", mo["f1_alto"], ba["f1_alto"]),
                         ("Soporte ALTO", mo["soporte_alto"], ba["soporte_alto"])]
            df = pd.DataFrame([{"Métrica": n, "Modelo (RandomForest)": fnum(a, 0) if n.startswith("Soporte") else fnum(a, 3),
                                "Baseline (clase mayoritaria)": fnum(b, 0) if n.startswith("Soporte") else fnum(b, 3)}
                               for n, a, b in filas])
            st.dataframe(df, hide_index=True, width="stretch", key="sg_entreno")
            split = evaluacion.get("corte") if evaluacion else None
            fuente_txt = ("outputs/performance/evaluacion.json y ml_corridas_registro" if evaluacion
                          else "ml_corridas_registro (solo F1)")
            st.markdown(
                f"<div class='note'>Evaluación temporal registrada por el pipeline al entrenar: etiquetas de cortes "
                f"posteriores a --split {esc(split or 'del pipeline')}, con el snapshot de esa corrida. Corrida "
                f"{esc(str(ult['run_id'])[:8])} · {esc(str(ult['fecha_ejecucion_utc'])[:19])} UTC. Fuente: {fuente_txt}. "
                "El baseline asigna siempre la clase más frecuente del entrenamiento.</div>", unsafe_allow_html=True)
    with c2:
        st.markdown("<div class='note' style='margin-bottom:6px'><b>Últimas corridas</b> · registro de auditoría</div>",
                    unsafe_allow_html=True)
        if corridas.empty:
            st.info("Aún no hay corridas registradas.")
        else:
            cols = [c for c in ("fecha_ejecucion_utc", "modelo_version", "tipo_ejecucion", "fecha_corte_max",
                                "registros_evaluados", "registros_insertados", "registros_actualizados",
                                "cambios_clase_detectados", "estado") if c in corridas]
            corridas = corridas.assign(fecha_ejecucion_utc=corridas["fecha_ejecucion_utc"].astype(str).str[:19].str.replace("T", " "))
            st.dataframe(corridas[cols], hide_index=True, width="stretch", key="sg_corridas", placeholder="—",
                         column_config={"fecha_ejecucion_utc": "Ejecución (UTC)", "modelo_version": "Versión",
                                        "tipo_ejecucion": "Tipo", "fecha_corte_max": "Último corte",
                                        "registros_evaluados": "Evaluados", "registros_insertados": "Insertados",
                                        "registros_actualizados": "Actualizados",
                                        "cambios_clase_detectados": "Cambios de clase", "estado": "Estado"})


# ------------------------------------------------------------------- main

def preparar_fuente():
    """Devuelve (fuente, origen) o muestra un error concreto y devuelve (None, None)."""
    backend = os.getenv("DATA_BACKEND", "sample").strip().lower()
    sb = st.sidebar
    sb.markdown("<div class='ptitle'><b>Fuente de datos</b></div>", unsafe_allow_html=True)
    if backend == "bigquery":
        sb.markdown("<div class='note'>DATA_BACKEND=<b>bigquery</b><br>bvl-analytics-2026.gold_analytics · "
                    "southamerica-west1 · credenciales predeterminadas del entorno (ADC).</div>", unsafe_allow_html=True)
        try:
            return L.BigQueryFuente(), "BIGQUERY"
        except L.ErrorFuente as exc:
            st.error(str(exc))
            return None, None
    if backend != "sample":
        st.error(f"DATA_BACKEND='{backend}' no es válido. Usa 'sample' (muestra local) o 'bigquery'.")
        return None, None
    try:
        base = L.MuestraLocal()
        cat = base.catalogo_modelos()
    except L.ErrorFuente as exc:
        st.error(str(exc))
        return None, None
    snaps = L.snapshots_locales()
    if not snaps:
        st.error("No se encontró ningún snapshot Gold local. Genera la muestra con: "
                 "python -m scripts.ingestion.muestra --lote 1")
        return None, None
    corte_max = pd.to_datetime(cat["corte_max"]).max() if len(cat) else None
    nombres = [s["nombre"] for s in snaps]
    defecto = L.elegir_snapshot(snaps, corte_max)["nombre"]
    nombre = elegir(sb, "Snapshot Gold local", nombres, "snapshot", defecto,
                    help="Mercado y SAB para cruzar con las predicciones de la base SQLite del pipeline.")
    snap = snaps[nombres.index(nombre)]
    sb.markdown(f"<div class='note'>Mercado hasta <b>{ffecha(snap['fecha_max'])}</b> · predicciones hasta "
                f"<b>{ffecha(corte_max)}</b> · base {esc(base.db.name)}</div>", unsafe_allow_html=True)
    if corte_max is not None and snap["fecha_max"] < corte_max:
        sb.warning(f"Este snapshot termina antes que las predicciones ({ffecha(corte_max)}). Los cortes posteriores "
                   "no tendrán precio ni seguimiento. Elige un lote más reciente.")
    return L.MuestraLocal(gold_dir=snap["ruta"]), nombre.split(" · ")[0].upper()


def main():
    st.set_page_config(page_title="BVL · Riesgo", page_icon="◧", layout="wide", initial_sidebar_state="expanded")
    st.markdown(CSS, unsafe_allow_html=True)
    st.session_state.setdefault("vista", VISTAS[0])
    fuente, origen = preparar_fuente()
    if fuente is None:
        return
    lec = Lector(fuente)
    sb = st.sidebar
    try:
        cat = lec.catalogo_modelos()
    except L.ErrorFuente as exc:
        st.error(f"No se pudo leer el catálogo de modelos. {exc}")
        return
    if cat.empty:
        st.info("Aún no hay predicciones publicadas. Ejecuta el pipeline local para generar la muestra.")
        return
    versiones = sorted(cat["modelo_version"].unique().tolist())
    try:
        corridas = lec.ultimas_corridas(1)
        reciente = corridas["modelo_version"].dropna().iloc[0] if corridas["modelo_version"].notna().any() else None
    except L.ErrorFuente:
        reciente = None
    reciente = reciente if reciente in versiones else versiones[-1]
    if sb.button("↻ Actualizar datos", width="stretch", help="Vuelve a leer los resultados publicados. No reentrena."):
        st.cache_data.clear()
    sb.markdown("<div class='disc'>El <b>score</b> es un indicador del modelo en [0, 1]. No es una probabilidad de "
                "pérdida ni una recomendación de inversión. Las clases BAJO/MEDIO/ALTO se distinguen por glifo "
                "(●○○ ●●○ ●●●) además del color.</div>", unsafe_allow_html=True)
    if fuente.sintetico:
        sb.markdown("<div class='disc' style='margin-top:8px;color:#f0b840;border-color:#5a4410'>Estás viendo "
                    "<b>datos sintéticos</b> (nemónicos SIM*). No representan cotizaciones reales de la BVL.</div>",
                    unsafe_allow_html=True)

    marco = st.container()
    nav, cv, ch = st.columns([3.4, 1, 0.8], vertical_alignment="bottom")
    vista = nav.segmented_control("Vista", VISTAS, key="vista", required=True, label_visibility="collapsed",
                                  format_func=lambda v: f"{ICONO_VISTA[v]}  {v}")
    version = elegir(cv, "Versión del modelo", versiones, "version",
                     reciente if reciente in versiones else versiones[-1],
                     help="Se aplica a las tres vistas. Por defecto, la versión de la corrida más reciente.")
    horizontes = sorted(cat.loc[cat["modelo_version"] == version, "horizonte_dias"].astype(int).unique().tolist())
    h = elegir(ch, "Horizonte (días)", horizontes, "horizonte", HORIZON if HORIZON in horizontes else horizontes[0])
    with marco:
        barra_superior(fuente, origen, version, h)
    try:
        if vista == VISTAS[0]:
            vista_resumen(lec, version, h)
        elif vista == VISTAS[1]:
            vista_valor(lec, version, h)
        else:
            vista_alertas(lec, version, h, fuente)
    except L.ErrorFuente as exc:
        st.error(str(exc))


if __name__ == "__main__":
    main()
