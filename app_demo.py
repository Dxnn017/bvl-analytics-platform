"""App de la demo extremo a extremo: Usuario → App → Backend → Bronze → Silver → Gold → BigQuery → ML → App.

    python -m streamlit run app_demo.py

La App solo habla con el backend (`BVL_BACKEND_URL` o servicios en proceso). No escribe en
Silver/Gold ni tiene ningún control para autorizar publicaciones.
"""
from __future__ import annotations

import json

import altair as alt
import pandas as pd
import streamlit as st

from backend.cliente import ErrorBackend, crear
from backend.validacion import ejemplo_json

CLASES = ("BAJO", "MEDIO", "ALTO")
COLOR_CLASE = {"BAJO": "#4a90d9", "MEDIO": "#d28e05", "ALTO": "#eb5757"}
GLIFO = {"BAJO": "●○○ BAJO", "MEDIO": "●●○ MEDIO", "ALTO": "●●● ALTO"}
# Paleta categórica de referencia (modo oscuro), orden fijo; el color sigue al valor, no a su rango.
SERIES = ["#338ced", "#e76624", "#00a888", "#d28e05", "#e24d8b", "#0aac23", "#9887ef", "#eb6263"]
ESTADO_UI = {"EN_PROCESO": ("⏳", "info"), "PROCESADO": ("✔", "success"), "PUBLICADO": ("★", "success"),
             "RECHAZADO": ("✖", "error")}
TINTA, TINTA2, GRID = "#d7dee7", "#8a96a6", "#1a222d"


@st.cache_resource(show_spinner=False)
def cliente():
    return crear()


@st.cache_data(ttl=300, show_spinner="Consultando el backend…")
def leer(metodo: str, args: str):
    return getattr(cliente(), metodo)(**json.loads(args))


def consultar(metodo, **kw):
    try:
        return leer(metodo, json.dumps(kw, sort_keys=True, default=str))
    except ErrorBackend as exc:
        st.error(str(exc))
        return None


def tema(ch):
    return (ch.configure(background="transparent").configure_view(stroke=None)
            .configure_axis(labelColor=TINTA2, titleColor=TINTA2, gridColor=GRID, domainColor=GRID, tickColor=GRID)
            .configure_legend(labelColor=TINTA, titleColor=TINTA2, orient="top", direction="horizontal")
            .configure_title(color=TINTA, anchor="start", fontWeight="normal", fontSize=13))


def escala_valores(nemonicos):
    orden = sorted(nemonicos)
    return alt.Scale(domain=orden, range=[SERIES[i % len(SERIES)] for i in range(len(orden))])


def linea(df, y, titulo, unidad, escala):
    if df.empty:
        return None
    sel = alt.selection_point(fields=["fecha"], nearest=True, on="pointerover", empty=False, clear="pointerout")
    base = alt.Chart(df).encode(x=alt.X("fecha:T", title=None, axis=alt.Axis(format="%d %b", labelAngle=0)))
    lineas = base.mark_line(strokeWidth=2, interpolate="monotone").encode(
        y=alt.Y(f"{y}:Q", title=unidad, scale=alt.Scale(zero=False)),
        color=alt.Color("nemonico:N", title="Valor", scale=escala))
    puntos = base.mark_point(size=80, filled=True).encode(
        y=f"{y}:Q", color=alt.Color("nemonico:N", scale=escala, legend=None),
        opacity=alt.condition(sel, alt.value(1), alt.value(0)),
        tooltip=[alt.Tooltip("nemonico:N", title="Valor"), alt.Tooltip("fecha:T", title="Fecha", format="%d/%m/%Y"),
                 alt.Tooltip(f"{y}:Q", title=titulo, format=",.3f")]).add_params(sel)
    regla = base.mark_rule(color="#5d6878").encode().transform_filter(sel)
    return tema((lineas + puntos + regla).properties(height=240, title=titulo))


def fnum(x, dec=2, suf=""):
    if x is None or (isinstance(x, float) and pd.isna(x)):
        return "—"
    return f"{x:,.{dec}f}{suf}".replace(",", "X").replace(".", ",").replace("X", ".")


# ------------------------------------------------------------------ pestaña 1

def pestaña_carga(salud):
    st.subheader("Carga de cotizaciones SMV (JSON) y trazabilidad por run_id")
    habilitada = salud.get("ingesta_habilitada", True)
    if not habilitada:
        st.warning("Modo solo lectura BigQuery: puedes validar un JSON, pero el envío al flujo de ingesta está "
                   "desactivado hasta configurar el bucket de landing y el workflow en GCP.")
    st.caption("El archivo se valida, se deposita en el landing autorizado de Bronze y se dispara el workflow de "
               "ingesta. La App no escribe en Silver/Gold ni autoriza la publicación final.")
    c1, c2 = st.columns([3, 1])
    archivo = c1.file_uploader("Archivo JSON de cotizaciones SMV (lista `Resultado`)", type=["json"], key="up_json")
    c2.download_button("⬇ JSON de ejemplo", ejemplo_json(), file_name="cotizaciones_ejemplo.json",
                       mime="application/json", help="Contrato SMV mínimo para probar el flujo.")
    if archivo is not None:
        contenido = archivo.getvalue()
        try:
            informe = cliente().validar(contenido, archivo.name)
        except ErrorBackend as exc:
            st.error(str(exc))
            informe = None
        if informe:
            m = st.columns(4)
            m[0].metric("Registros", informe["recibidos"])
            m[1].metric("Valores", informe["valores"])
            m[2].metric("Rechazados", informe["rechazados"])
            m[3].metric("Periodo", f"{informe.get('fecha_min') or '—'} → {informe.get('fecha_max') or '—'}")
            if informe["valido"]:
                st.success("Validación previa superada. SHA-256 " + informe["sha256"][:16] + "…")
                st.dataframe(pd.DataFrame(informe.get("vista_previa") or []), hide_index=True, key="vista_previa")
            else:
                st.error("El archivo no cumple el contrato SMV:\n\n" + "\n".join(f"- {e}" for e in informe["errores"]))
            if st.button("Enviar al flujo de ingesta autorizado", type="primary", key="enviar", disabled=not habilitada,
                         help="Deposita el original y dispara el workflow. Un archivo inválido queda registrado como RECHAZADO."):
                try:
                    r = cliente().cargar(contenido, archivo.name)
                    st.session_state["run_actual"] = r["run_id"]
                    st.session_state["run_input"] = r["run_id"]
                    hist = st.session_state.setdefault("runs", [])
                    if r["run_id"] not in hist:
                        hist.insert(0, r["run_id"])
                    st.session_state["ultimo_envio"] = r
                except ErrorBackend as exc:
                    st.error(str(exc))
    envio = st.session_state.get("ultimo_envio")
    if envio:
        aviso = " (archivo ya recibido: se reutiliza su run_id)" if envio.get("repetido") else ""
        st.info(f"run_id **{envio['run_id']}** · estado inicial **{envio['estado']}** · "
                f"{envio['solicitado_utc']}{aviso}")

    st.divider()
    st.markdown("#### Seguimiento del lote")
    c1, c2 = st.columns([3, 1], vertical_alignment="bottom")
    st.session_state.setdefault("run_input", st.session_state.get("run_actual", ""))
    run_id = c1.text_input("run_id", key="run_input", placeholder="Pega un run_id o envía un archivo")
    actualizar = c2.button("↻ Actualizar estado", key="refrescar_estado", width="stretch")
    if not run_id:
        return
    try:
        e = cliente().estado(run_id.strip())
    except ErrorBackend as exc:
        st.error(str(exc))
        return
    previo = st.session_state.setdefault("estados", {}).get(run_id)
    if actualizar or (previo and previo != e["estado"]):
        leer.clear()           # nueva ingesta procesada: indicadores y predicciones se vuelven a leer
    st.session_state["estados"][run_id] = e["estado"]
    st.session_state["run_actual"] = run_id
    icono, tipo = ESTADO_UI.get(e["estado"], ("?", "info"))
    texto = f"{icono} **{e['estado']}** · fase {e.get('fase') or '—'}"
    if e.get("motivo"):
        texto += f"\n\nMotivo: {e['motivo']}"
    getattr(st, tipo)(texto)
    st.caption("PROCESADO = Bronze→Silver→Gold y ML en staging · PUBLICADO = corrida registrada en "
               "gold_analytics.ml_corridas_registro · publicación final habilitada en el workflow: "
               f"{'sí' if e.get('publicacion_final_habilitada') else 'no'} (no se controla desde la App).")
    if e.get("etapas"):
        st.dataframe(pd.DataFrame(e["etapas"]).astype(str), hide_index=True, key="etapas")
    if e.get("ml"):
        cols = [c for c in ("capa", "run_id", "attempt_id", "estado", "modelo_version", "registros_evaluados",
                            "registros_insertados", "registros_actualizados", "f1_clase_minoritaria",
                            "f1_baseline_minoritaria", "fecha_ejecucion_utc") if c in e["ml"][0]]
        st.dataframe(pd.DataFrame(e["ml"])[cols], hide_index=True, key="corridas_run")
    with st.expander("Detalle técnico (landing, ejecución del workflow)"):
        st.json({k: e.get(k) for k in ("run_id", "nombre_archivo", "sha256", "landing_uri", "ejecucion",
                                       "solicitado_utc", "workflow", "consultado_utc")})


# ------------------------------------------------------------------ pestaña 2

def pestaña_mercado():
    st.subheader("Valor de negocio BVL · Gold mercado_valor_diario y actividad_sab_diaria")
    c1, c2, c3 = st.columns([1, 2, 2])
    dias = c1.selectbox("Periodo", (30, 90, 180, 365), index=1, format_func=lambda d: f"Últimos {d} días", key="dias")
    runs = st.session_state.get("runs", [])
    run_cmp = c3.selectbox("Comparar con la ingesta", ["(última procesada)"] + runs, key="run_cmp",
                           help="Antes vs. después de la ingesta seleccionada.")
    run_cmp = None if run_cmp.startswith("(") else run_cmp
    data = consultar("indicadores", dias=dias, run_id=run_cmp)
    if not data:
        return
    if not data.get("disponible"):
        st.info(data.get("mensaje", "Sin datos Gold."))
        return
    serie = pd.DataFrame(data["serie"])
    if serie.empty:
        st.info("No hay cotizaciones Gold en el periodo seleccionado.")
        return
    serie["fecha"] = pd.to_datetime(serie["fecha"])
    comp = data["comparacion"]
    todos = sorted(serie["nemonico"].unique())
    defecto = [n for n in comp.get("valores_cambiados", []) if n in todos][:3] or todos[:3]
    elegidos = c2.multiselect("Valores", todos, default=defecto, max_selections=8, key="valores")
    k = data["kpis"]
    st.caption(f"Fuente: {data['fuente']} · periodo {data['periodo']['desde'][:10]} → {data['periodo']['hasta'][:10]} "
               f"· última fecha con cotización {(k['fecha'] or '—')[:10]}")
    m = st.columns(5)
    m[0].metric("Valores con cotización", k["valores_con_cotizacion"])
    m[1].metric("Al alza / a la baja", f"{k['valores_al_alza']} / {k['valores_a_la_baja']}")
    m[2].metric("Mayor alza", f"{k['mayor_alza']['nemonico']} {fnum(k['mayor_alza']['valor'], 2, ' %')}"
                if k.get("mayor_alza") else "—")
    m[3].metric("Mayor baja", f"{k['mayor_baja']['nemonico']} {fnum(k['mayor_baja']['valor'], 2, ' %')}"
                if k.get("mayor_baja") else "—")
    m[4].metric("Monto negociado del día", " · ".join(f"{x['moneda']} {fnum(x['monto'], 0)}" for x in k["monto_por_moneda"]) or "—")

    sel = serie[serie["nemonico"].isin(elegidos)]
    escala = escala_valores(elegidos)
    for col, titulo, unidad in (("precio_cierre", "Precio de cierre", "Precio"),
                                ("retorno_diario_pct", "Retorno diario Gold", "%"),
                                ("volatilidad_20d_pct", "Volatilidad móvil 20 días", "% (desv. est.)")):
        ch = linea(sel.dropna(subset=[col]), col, titulo, unidad, escala)
        if ch is not None:
            st.altair_chart(ch, width="stretch")
    with st.expander("Tabla de la serie (vista accesible)"):
        st.dataframe(sel, hide_index=True)

    st.markdown("#### Antes vs. después de la nueva ingesta")
    if not comp.get("disponible"):
        st.info(comp.get("detalle", "No hay una ingesta con la cual comparar."))
    else:
        st.caption(f"{comp.get('detalle', '')} · run_id {comp.get('run_id') or '—'}")
        t = st.columns(4)
        t[0].metric("Valores que cambiaron", len(comp["valores_cambiados"]))
        t[1].metric("Filas nuevas", comp["total_nuevas"])
        t[2].metric("Filas corregidas", comp["total_corregidas"])
        t[3].metric("Filas retiradas", comp["total_retiradas"])
        tabla = pd.DataFrame(comp["por_valor"])
        if len(tabla):
            tabla = tabla.sort_values(["cambio", "nemonico"], ascending=[False, True])
            tabla.insert(0, "Cambio", tabla.pop("cambio").map({True: "● cambió", False: ""}))
            st.dataframe(tabla.style.apply(lambda r: ["background-color: #2a2410" if r["Cambio"] else "" for _ in r],
                                           axis=1), hide_index=True, key="antes_despues")
        if comp["cambios"]:
            with st.expander("Filas modificadas por la ingesta"):
                st.dataframe(pd.DataFrame(comp["cambios"]), hide_index=True)

    st.markdown("#### Actividad SAB · concentración (HHI)")
    sab = pd.DataFrame(data["sab"])
    if sab.empty:
        st.caption("Sin filas SAB en el periodo.")
    else:
        sab["HHI"] = sab["hhi_validado"].map(lambda v: fnum(v, 0) if v is not None else "Sin dato de cobertura suficiente")
        st.dataframe(sab[["fecha", "sab_distintos", "estado_cobertura", "HHI"]].tail(30), hide_index=True)
    st.caption(" · ".join(data["criterios"]))


# ------------------------------------------------------------------ pestaña 3

def pestaña_ml():
    st.subheader("Predicciones Spark MLlib y evaluación")
    st.caption("Riesgo de movimiento a 5 días (mayor |retorno| diario: ALTO ≥ 2,5 %, umbral provisional). "
               "No es una recomendación de inversión.")
    met = consultar("metricas")
    versiones = sorted({c["modelo_version"] for c in (met or {}).get("corridas", []) if c.get("modelo_version")})
    c1, c2, c3, c4 = st.columns(4)
    version = c1.selectbox("Versión del modelo", versiones or ["(todas)"], key="ml_version")
    version = None if version == "(todas)" else version
    base = consultar("predicciones", modelo_version=version, limite=1)
    fechas = (base or {}).get("fechas_corte", [])
    fecha = c2.selectbox("Fecha de corte", fechas or ["(última)"], key="ml_fecha")
    fecha = None if fecha == "(última)" else fecha
    nemonico = c3.text_input("Nemónico", key="ml_nem").strip() or None
    run_id = c4.text_input("run_id", key="ml_run").strip() or None
    pred = consultar("predicciones", modelo_version=version, fecha_corte=None if run_id else fecha,
                     nemonico=nemonico, run_id=run_id)
    if not pred:
        return
    df = pd.DataFrame(pred["filas"])
    m = st.columns(4)
    m[0].metric("Emisores evaluados", int(df["nemonico"].nunique()) if len(df) else 0)
    for i, c in enumerate(CLASES, 1):
        m[i].metric(GLIFO[c], pred["conteo_por_clase"].get(c, 0))
    if len(df):
        probs = df.melt(id_vars=["nemonico", "fecha_corte", "etiqueta_riesgo"],
                        value_vars=[f"probabilidad_clase_{i}" for i in range(3)], var_name="clase", value_name="p")
        probs["clase"] = probs["clase"].map(lambda c: CLASES[int(c[-1])])
        if probs["p"].notna().any():
            ch = alt.Chart(probs.dropna(subset=["p"]).head(600)).mark_bar(cornerRadius=2, stroke="#0b0f14",
                                                                          strokeWidth=2).encode(
                y=alt.Y("nemonico:N", title=None, sort=alt.SortField("nemonico")),
                x=alt.X("sum(p):Q", title="Probabilidad", stack="normalize", axis=alt.Axis(format="%")),
                color=alt.Color("clase:N", title="Clase", sort=list(CLASES),
                                scale=alt.Scale(domain=list(CLASES), range=[COLOR_CLASE[c] for c in CLASES])),
                order=alt.Order("orden:Q"),
                tooltip=["nemonico", "clase", alt.Tooltip("p:Q", format=".1%"), "etiqueta_riesgo"]
            ).transform_calculate(orden="indexof(['BAJO','MEDIO','ALTO'], datum.clase)").properties(
                height=max(120, 22 * df["nemonico"].nunique()), title="Probabilidad por clase y emisor")
            st.altair_chart(tema(ch), width="stretch")
        vista = df.copy()
        vista["etiqueta_riesgo"] = vista["etiqueta_riesgo"].map(lambda c: GLIFO.get(c, c))
        st.dataframe(vista, hide_index=True, key="tabla_pred")
    st.caption(pred["nota"])

    st.markdown("#### Evaluación frente a la línea base (clase mayoritaria)")
    met = consultar("metricas", run_id=run_id, modelo_version=version)
    if not met or not met.get("disponible"):
        st.info((met or {}).get("mensaje", "Sin corridas registradas."))
        return
    ent = met.get("entrenamiento")
    if ent:
        filas = [dict(Clase=GLIFO[mo["clase"]], Soporte=mo["soporte"], **{"Precisión modelo": mo["precision"],
                      "Recall modelo": mo["recall"], "F1 modelo": mo["f1"], "F1 baseline": ba["f1"]})
                 for mo, ba in zip(ent["modelo"], ent["baseline"])]
        st.caption(f"Prueba temporal posterior al corte {ent.get('corte')} · ALTO es la clase minoritaria · "
                   f"baseline = clase {CLASES[int(ent['clase_baseline'])] if ent.get('clase_baseline') is not None else '—'}")
        t = pd.DataFrame(filas)
        st.dataframe(t, hide_index=True, key="metricas_clase",
                     column_config={c: st.column_config.NumberColumn(format="%.3f") for c in t.columns[2:]})
        f1 = pd.DataFrame([dict(clase=r["Clase"], serie=s, f1=r[k]) for r in filas
                           for s, k in (("Modelo", "F1 modelo"), ("Baseline", "F1 baseline"))])
        ch = alt.Chart(f1.fillna(0)).mark_bar(cornerRadiusEnd=4).encode(
            x=alt.X("clase:N", title=None, sort=[GLIFO[c] for c in CLASES]), xOffset="serie:N",
            y=alt.Y("f1:Q", title="F1", scale=alt.Scale(domain=[0, 1])),
            color=alt.Color("serie:N", title=None, scale=alt.Scale(domain=["Modelo", "Baseline"], range=SERIES[:2])),
            tooltip=["clase", "serie", alt.Tooltip("f1:Q", format=".3f")]).properties(height=220, title="F1 por clase")
        st.altair_chart(tema(ch), width="stretch")
    seg = met.get("seguimiento") or {}
    if seg.get("alto"):
        a = seg["alto"]
        st.markdown(f"**Seguimiento posterior** ({str(seg['desde'])[:10]} → {str(seg['hasta'])[:10]}, sin pendientes)")
        s = st.columns(4)
        s[0].metric("Precisión ALTO", fnum(a["precision_alto"], 3))
        s[1].metric("Recall ALTO", fnum(a["recall_alto"], 3))
        s[2].metric("F1 ALTO", fnum(a["f1_alto"], 3))
        s[3].metric("Pendientes excluidos", a["pendientes"])
    cols = [c for c in ("capa", "run_id", "attempt_id", "estado", "modelo_version", "f1_clase_minoritaria",
                        "f1_baseline_minoritaria", "registros_evaluados", "registros_insertados",
                        "registros_actualizados", "fecha_ejecucion_utc") if c in met["corridas"][0]]
    st.dataframe(pd.DataFrame(met["corridas"])[cols], hide_index=True, key="corridas")


def main():
    st.set_page_config(page_title="BVL · Demo integral", page_icon="◧", layout="wide")
    try:
        salud = cliente().salud()
    except ErrorBackend as exc:
        st.error(str(exc))
        return
    st.title("BVL Analytics · Demo integral")
    st.caption(f"Entorno **{salud['env']}** · lecturas **{salud.get('lecturas', salud['env'])}** · {salud['dataset_gold']} · landing {salud['landing']} · workflow "
               f"{salud['workflow']} · backend {cliente().modo}")
    if st.button("↻ Actualizar datos", key="refrescar_todo", help="Vuelve a consultar el backend. No reentrena."):
        leer.clear()
    t1, t2, t3 = st.tabs(["1 · Carga SMV y trazabilidad", "2 · Valor de negocio BVL", "3 · Predicciones ML"])
    with t1:
        pestaña_carga(salud)
    with t2:
        pestaña_mercado()
    with t3:
        pestaña_ml()


main()
