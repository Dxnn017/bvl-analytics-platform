import { useCallback, useEffect, useMemo, useState } from "react";
import { AnimatePresence, MotionConfig, motion } from "motion/react";
import { Activity, BarChart3, BellRing, BookOpen, Building2, Info, LayoutDashboard, Moon, PieChart, RefreshCw, Settings2, Sun, Upload, Workflow, X } from "lucide-react";
import { useApi } from "./api";
import { ffecha } from "./format";
import { TEMAS, TemaContext } from "./theme";
import { Aviso, Panel, Select, Skeleton } from "./components/ui";
import { Empresas } from "./views/Gold";
import { Carga, Seguimiento } from "./views/Lotes";
import Mercado from "./views/Mercado";
import Analitica from "./views/Analitica";
import Resumen from "./views/Resumen";
import Valor from "./views/Valor";
import Alertas from "./views/Alertas";
import Desempeno from "./views/Desempeno";
import Modelo from "./views/Modelo";
import Asistente from "./components/Asistente";

const VISTAS = [
  { id: "mercado", nombre: "Mercado", icono: BarChart3 },
  { id: "analitica", nombre: "Analítica", icono: PieChart },
  { id: "resumen", nombre: "Riesgo del día", icono: LayoutDashboard },
  { id: "valor", nombre: "Por valor", icono: Activity },
  { id: "empresas", nombre: "Empresas", icono: Building2 },
  { id: "alertas", nombre: "Predicciones", icono: BellRing },
  { id: "carga", nombre: "Cargar datos", icono: Upload },
  { id: "lotes", nombre: "Seguimiento", icono: Workflow },
];
// Vistas que dependen de una corrida ML publicada; las demás leen Gold o el backend de ingesta.
const VISTAS_ML = ["resumen", "valor", "alertas", "desempeno", "modelo"];

function SinML({ estado, ir }) {
  return (
    <Panel titulo="Predicciones ML pendientes" sub="ml_predicciones_riesgo">
      <div className="stack" data-testid="sin-ml">
        <p>{estado?.mensaje_ml ?? "Aún no hay predicciones ML publicadas."} Esta vista se llenará sola cuando el workflow ejecute el job de Spark MLlib
          (Dataproc Serverless) y Quality autorice su publicación.</p>
        <p className="dim">Mientras tanto, los indicadores de mercado ya leen Gold en BigQuery.</p>
        <div className="row"><button className="btn primary" onClick={() => ir("mercado")}>Ver el mercado →</button>
          <button className="btn" onClick={() => ir("lotes")}>Seguir una ingesta</button></div>
      </div>
    </Panel>
  );
}

// Tramo sin sesiones en la fuente Gold: limitación de cobertura documentada (no se rellena).
const HUECO_GOLD = ["2025-12-31", "2026-11-27"];

function AvisoGold() {
  return (
    <details className="market-details source-details" data-testid="aviso-gold">
      <summary>Cobertura de los datos <span>Intervalo sin sesiones registradas</span></summary>
      <Info size={14} aria-hidden="true" />
      <span><b>Datos Gold publicados oficialmente</b> · v02-gold-t21-20261129 · 110 255 registros</span>
      <span className="franja-sep" aria-hidden="true">|</span>
      <span title="Limitación de cobertura de la fuente: el tramo no se rellena ni se interpola.">
        Sin sesiones entre el {ffecha(HUECO_GOLD[0])} y el {ffecha(HUECO_GOLD[1])} (no se rellena)</span>
    </details>
  );
}

function AvisoMLLocal({ m }) {
  const md = m.metricas?.modelo;
  return (
    <Aviso tipo="info" titulo="ML oficial pendiente · se muestran predicciones de evaluación del Random Forest (no oficiales)">
      <span data-testid="aviso-ml-local">Modelo <b>{m.modelo_version}</b> (run_id {m.run_id}) Random Forest entrenado con Spark MLlib sobre Gold real
        {" "}<b>{m.version_gold}</b> hasta el {ffecha(m.split)} y evaluado después de esa fecha
        {md && <>: precisión ALTO {Math.round(md.precision_alto * 100)} %, recall {Math.round(md.recall_alto * 100)} %, F1 {md.f1_alto.toFixed(2).replace(".", ",")} (baseline 0)</>}.
        {" "}Se muestran solo como evaluación y no escriben en BigQuery; se reemplazarán por las predicciones oficiales
        {" "}(<b>gold_analytics.ml_predicciones_riesgo</b>) cuando Quality certifique su publicación.
        {m.features_excluidas?.length > 0 && <> Variables sin datos excluidas: {m.features_excluidas.join(", ")}.</>}</span>
    </Aviso>
  );
}

const PASOS = [
  { vista: "mercado", t: "Mira el mercado", d: "KPIs, precios y volatilidad Gold" },
  { vista: "resumen", t: "Elige una fecha", d: "¿Cómo estaba el riesgo?" },
  { vista: "resumen", t: "Identifica un valor en alerta", d: "Clase ALTO y mayor score" },
  { vista: "valor", t: "Explora su evolución", d: "Precio, score y frecuencia" },
  { vista: "alertas", t: "Comprueba qué pasó", d: "Los 5 días siguientes" },
  { vista: "desempeno", t: "Decide cuánto confiar", d: "Aciertos, errores e impacto" },
];

const GLOSARIO = [
  ["Nemónico", "Código con el que se negocia un valor en la BVL (en la demo local, SIM0…SIM8 sintéticos)."],
  ["run_id", "Identificador de una ingesta: acompaña al lote desde la carga por Bronze, Silver, Gold y ML hasta la web."],
  ["Retorno diario", "Variación porcentual del cierre frente al cierre anterior del mismo valor, tal como la calcula Gold."],
  ["Fecha de corte", "Día con la información disponible para la predicción. El modelo mira los 5 días calendario siguientes."],
  ["Riesgo", "Qué tan fuerte podría moverse el precio en un solo día (al alza o a la baja) en los próximos 5 días. No indica ganancia ni pérdida."],
  ["Clase BAJO / MEDIO / ALTO", "Lo que el modelo anticipa para el mayor movimiento diario de los próximos 5 días: < 1 %, entre 1 % y 2,5 %, o ≥ 2,5 % (umbral provisional). Ejemplo con un precio de 100: BAJO, menos de 1 por día; MEDIO, entre 1 y 2,50; ALTO, 2,50 o más."],
  ["Score de riesgo", "Indicador del modelo entre 0 y 1 (esperanza de la clase ÷ 2). Más alto = más riesgo esperado. No es una probabilidad de pérdida."],
  ["HHI", "Índice Herfindahl‑Hirschman: concentración de la actividad entre sociedades agentes de bolsa (SAB). 10 000 = una sola SAB concentra todo."],
  ["Frecuencia 20 d", "Cierres válidos en los últimos 20 días calendario ÷ 20. Un valor que cotiza todos los días hábiles ronda 0,70."],
  ["Volatilidad 20 d", "Desviación estándar de los retornos diarios en los últimos 20 días calendario."],
  ["Acierto", "El modelo dijo ALTO y sí hubo un movimiento de 2,5 % o más."],
  ["Falsa alarma", "El modelo dijo ALTO pero el movimiento no llegó al umbral."],
  ["Movimiento alto sin alerta", "Hubo un movimiento fuerte que el modelo no anticipó."],
  ["Pendiente de evaluación", "Aún no pasaron los 5 días o no hubo cotizaciones; no cuenta en las métricas."],
  ["Precisión", "De las alertas ALTO, qué parte acertó."],
  ["Recall", "De los movimientos fuertes, qué parte fue anticipada."],
  ["F1", "Resumen único de precisión y recall (0 a 1)."],
  ["Lift", "Cuántas veces más frecuente es un movimiento fuerte tras una alerta que en general (tasa base)."],
];

function Logo() {
  return (
    <div className="brand-logo">
      <svg width="19" height="19" viewBox="0 0 32 32"><path d="M4 23l7-8 6 5 10-12" fill="none" stroke="#fff" strokeWidth="3.4" strokeLinecap="round" strokeLinejoin="round" /><circle cx="27" cy="8" r="3.4" fill="#fde68a" /></svg>
    </div>
  );
}

function Cajon({ abierto, onCerrar, titulo, children }) {
  return (
    <AnimatePresence>
      {abierto && (
        <>
          <motion.div className="scrim" initial={{ opacity: 0 }} animate={{ opacity: 1 }} exit={{ opacity: 0 }} onClick={onCerrar} />
          <motion.aside className="drawer stack" initial={{ x: 440 }} animate={{ x: 0 }} exit={{ x: 440 }}
            transition={{ type: "spring", stiffness: 320, damping: 34 }} aria-label={titulo}>
            <div className="row"><h3 className="ptitle" style={{ margin: 0 }}>{titulo}</h3><div className="spacer" />
              <button className="icon-btn" onClick={onCerrar} aria-label="Cerrar"><X size={16} /></button></div>
            {children}
          </motion.aside>
        </>
      )}
    </AnimatePresence>
  );
}

function Guia({ vista, ir, visitadas }) {
  const actual = PASOS.findIndex((p) => p.vista === vista);
  return (
    <nav className="guia" aria-label="Guía de la demo">
      {PASOS.map((p, i) => {
        const activo = p.vista === vista;
        const hecho = !activo && visitadas.has(p.vista) && i < actual;
        return (
          <motion.button key={i} className={`paso ${activo ? "activo" : ""} ${hecho ? "hecho" : ""}`} onClick={() => ir(p.vista)}
            initial={{ opacity: 0, y: 8 }} animate={{ opacity: 1, y: 0 }} transition={{ delay: i * 0.05 }}>
            <span className="num">{hecho ? "✓" : i + 1}</span>
            <span><b>{p.t}</b><small>{p.d}</small></span>
          </motion.button>
        );
      })}
    </nav>
  );
}

export default function App() {
  const [snapshot, setSnapshot] = useState(null);
  const [version, setVersion] = useState(null);
  const [horizonte, setHorizonte] = useState(null);
  const inicial = (typeof window !== "undefined" && new URLSearchParams(window.location.search).get("vista")) || "mercado";
  const [vista, setVista] = useState(() => ([...VISTAS.map((v) => v.id), "desempeno", "modelo"].includes(inicial) ? inicial : "mercado"));
  const [visitadas, setVisitadas] = useState(() => new Set([inicial]));
  // Enlaces directos: ?vista=lotes&lote=<id> abre el seguimiento de ese lote; ?vista=mercado&run_id=<id> su antes/después.
  const [nav, setNav] = useState(() => {
    if (typeof window === "undefined") return {};
    const q = new URLSearchParams(window.location.search), n = {};
    if (q.get("lote")) n.lote = q.get("lote");
    if (q.get("run_id")) n.run_id = q.get("run_id");
    return n;
  });
  const [cajon, setCajon] = useState(null);
  const [rev, setRev] = useState(0);
  const [refrescando, setRefrescando] = useState(false);
  const [tema, setTema] = useState(() => (typeof localStorage !== "undefined" && localStorage.getItem("bvl-tema")) || "oscuro");
  const [guia, setGuia] = useState(() => (typeof localStorage !== "undefined" ? localStorage.getItem("bvl-guia") === "si" : false));

  useEffect(() => {
    document.documentElement.dataset.theme = tema;
    try { localStorage.setItem("bvl-tema", tema); } catch { /* sin almacenamiento */ }
  }, [tema]);
  useEffect(() => { try { localStorage.setItem("bvl-guia", guia ? "si" : "no"); } catch { /* */ } }, [guia]);

  const { data: salud } = useApi("salud", {}, { version: rev });
  const { data: estado, error } = useApi("estado", { snapshot }, { version: rev });
  const ml = !!estado && estado.ml_disponible !== false && (estado.versiones?.length ?? 0) > 0;
  useEffect(() => {
    if (!ml) return;
    setVersion((v) => (v && estado.versiones.includes(v) ? v : estado.version_defecto));
  }, [estado, ml]);
  const horizontes = useMemo(() => (ml && version
    ? [...new Set(estado.catalogo.filter((c) => c.modelo_version === version).map((c) => c.horizonte_dias))].sort((a, b) => a - b)
    : []), [estado, version, ml]);
  useEffect(() => {
    if (horizontes.length) setHorizonte((h) => (horizontes.includes(h) ? h : (horizontes.includes(estado.etiqueta.horizonte) ? estado.etiqueta.horizonte : horizontes[0])));
  }, [horizontes, estado]);

  const ir = useCallback((destino, extra = {}) => {
    setNav((n) => ({ ...n, ...extra }));
    setVista(destino);
    setVisitadas((s) => new Set([...s, destino]));
    window.scrollTo({ top: 0, behavior: "smooth" });
  }, []);

  const refrescar = async () => {
    setRefrescando(true);
    try { await fetch("/api/refrescar", { method: "POST" }); } catch { /* la recarga mostrará el error */ }
    setRev((r) => r + 1);
    setTimeout(() => setRefrescando(false), 600);
  };

  const base = useMemo(() => ({ snapshot: snapshot ?? estado?.snapshot, version, horizonte }), [snapshot, estado, version, horizonte]);
  const necesitaML = VISTAS_ML.includes(vista);
  const listo = ml && version && horizonte;
  const props = { base, rev, ir, nav, setNav, etiqueta: estado?.etiqueta };
  const bigquery = salud?.lecturas ? salud.lecturas === "bigquery" : estado?.backend === "bigquery";
  const pipeline = !!salud?.web_pipeline;
  const sintetico = pipeline ? !salud.gold_real : salud?.lecturas ? salud.lecturas !== "bigquery" : !!estado?.sintetico;

  return (
    <MotionConfig reducedMotion="user"><TemaContext.Provider value={TEMAS[tema]}>
      <div className="app">
        <motion.header className="topbar" initial={{ opacity: 0, y: -12 }} animate={{ opacity: 1, y: 0 }} transition={{ duration: 0.5 }}>
          <div className="brand"><Logo /><div>BVL<b>/</b>RIESGO<small>Bolsa de Valores de Lima</small></div></div>
          <div className="spacer" />
          {pipeline && <span className="chip live" data-testid="chip-pipeline" title={estado?.detalle ?? "Gold y ML publicados por el pipeline local"}><span className="dot" />PIPELINE AUTOMÁTICO{salud.gold_real ? " · GOLD REAL" : ""}</span>}
          {sintetico
            ? <span className="chip synth" data-testid="chip-sintetico" title="Nemónicos SIM*: no son cotizaciones reales"><span className="dot" />DATOS SINTÉTICOS</span>
            : bigquery && <span className="chip live" data-testid="chip-bigquery" title={salud?.dataset_gold}><span className="dot" />BIGQUERY</span>}
          {estado && !ml && <span className="chip" data-testid="chip-sin-ml" title={estado.mensaje_ml}>ML PENDIENTE</span>}
          {estado?.backend === "ml_local" && <span className="chip synth" data-testid="chip-ml-local" title={estado.detalle}><span className="dot" />ML PENDIENTE · EVALUACIÓN RF</span>}
          <button className="icon-btn" onClick={() => setCajon("glosario")}><BookOpen size={15} /> Glosario</button>
          <button className="icon-btn" onClick={() => setCajon("fuente")}><Settings2 size={15} /> Configuración</button>
          <button className="icon-btn" onClick={() => setTema((t) => (t === "oscuro" ? "claro" : "oscuro"))} aria-label={`Cambiar a tema ${tema === "oscuro" ? "claro" : "oscuro"}`} data-testid="tema">
            <motion.span key={tema} initial={{ rotate: -90, opacity: 0 }} animate={{ rotate: 0, opacity: 1 }} style={{ display: "inline-flex" }}>
              {tema === "oscuro" ? <Sun size={15} /> : <Moon size={15} />}</motion.span>
          </button>
        </motion.header>

        <Cajon abierto={cajon === "glosario"} onCerrar={() => setCajon(null)} titulo="Glosario">
          <div className="note">Términos de la web explicados en lenguaje simple.</div>
          <dl className="gloss">{GLOSARIO.map(([t, d]) => <div key={t}><dt>{t}</dt><dd>{d}</dd></div>)}</dl>
        </Cajon>
        <Cajon abierto={cajon === "fuente"} onCerrar={() => setCajon(null)} titulo="Modelo y fuente de datos">
          {salud && <div className="note">Backend <b>BVL_ENV={salud.env}</b> · lecturas <b>{salud.lecturas}</b> · {salud.dataset_gold}<br />
            Ingesta {salud.ingesta_habilitada ? <>habilitada → <b>{salud.workflow}</b></> : <b>deshabilitada (solo lectura)</b>}</div>}
          {ml && version && (
            <>
              <Select label="Versión del modelo" value={version} onChange={setVersion} options={estado.versiones} style={{ minWidth: 160 }} testid="version" />
              <Select label="Horizonte" value={horizonte} onChange={setHorizonte} options={horizontes} format={(h) => `${h} días`} style={{ minWidth: 110 }} testid="horizonte" />
            </>
          )}
          {estado?.backend === "pipeline_local" ? (
            <div className="note">Pipeline local de punta a punta: cada archivo cargado pasa por landing → Bronze → Silver → Quality → Gold → ML y queda publicado aquí.<br />{estado.detalle}</div>
          ) : estado?.backend === "sample" && estado.snapshots ? (
            <>
              <div className="note">DATA_BACKEND=<b>sample</b> · SQLite del pipeline + snapshot Gold CSV. Sin credenciales.</div>
              <Select label="Snapshot Gold local" value={snapshot ?? estado.snapshot} onChange={(s) => { setSnapshot(s); setNav({}); }}
                options={estado.snapshots.map((s) => s.nombre)} testid="snapshot"
                format={(n) => { const s = estado.snapshots.find((x) => x.nombre === n); return `${n} · hasta ${ffecha(s.fecha_max)}`; }} />
              <div className="note">Mercado hasta <b>{ffecha(estado.mercado_hasta)}</b> · predicciones hasta <b>{ffecha(estado.predicciones_hasta)}</b> · {estado.detalle}</div>
              {estado.aviso && <Aviso tipo="warn" titulo="Snapshot incoherente">{estado.aviso} Elige un lote más reciente.</Aviso>}
            </>
          ) : estado && <div className="note">DATA_BACKEND=<b>bigquery</b><br />{estado.detalle}. Consultas parametrizadas; caché de 5 minutos.</div>}
          <button className="btn" onClick={refrescar} disabled={refrescando} style={{ width: "100%", justifyContent: "center" }}>
            <motion.span animate={refrescando ? { rotate: 360 } : { rotate: 0 }} transition={refrescando ? { repeat: Infinity, duration: 0.9, ease: "linear" } : {}} style={{ display: "inline-flex" }}>
              <RefreshCw size={15} /></motion.span> Actualizar datos
          </button>
          <div className="disc">Vuelve a leer los resultados publicados. <b>No reentrena ni predice.</b></div>
          <div className="disc">El <b>score</b> es un indicador del modelo, no una probabilidad de pérdida ni una recomendación de inversión.</div>
          {estado?.sintetico && <div className="disc" style={{ color: "var(--warn)", borderColor: "var(--warn-line)" }}>Estás viendo <b>datos sintéticos</b> (SIM*). No representan cotizaciones reales de la BVL.</div>}
        </Cajon>

        <div className="workspace"><aside className="side-nav">
          <nav className="tabs" role="tablist" aria-label="Vistas">
            {VISTAS.filter((v) => salud?.ingesta_habilitada !== false || !["carga", "lotes"].includes(v.id)).map((v) => {
              const Icono = v.icono;
              return (
                <button key={v.id} role="tab" aria-selected={vista === v.id || (v.id === "alertas" && ["desempeno", "modelo"].includes(vista))} className="tab" onClick={() => ir(v.id)}>
                  {vista === v.id && <motion.span layoutId="pill" className="pill" transition={{ type: "spring", stiffness: 420, damping: 34 }} />}
                  <Icono size={15} /> {v.nombre}
                </button>
              );
            })}
          </nav>
          <div className="spacer" />
          <button className="linkbtn" onClick={() => setGuia((g) => !g)}>{guia ? "Ocultar guía" : "Mostrar guía de pasos"}</button>
        </aside><div className="workspace-content">
        <AnimatePresence>{guia && <motion.div initial={{ opacity: 0, height: 0 }} animate={{ opacity: 1, height: "auto" }} exit={{ opacity: 0, height: 0 }}>
          <Guia vista={vista} ir={ir} visitadas={visitadas} /></motion.div>}</AnimatePresence>

        {bigquery && <AvisoGold />}
        {estado?.aviso && necesitaML && <div style={{ margin: "10px 0" }}><Aviso tipo="warn" titulo="Snapshot incoherente">{estado.aviso}</Aviso></div>}
        {necesitaML && error && <div style={{ marginTop: 16 }}><Aviso error={error} /></div>}
        {necesitaML && !error && !estado && <div className="grid g-kpi" style={{ marginTop: 16 }}>{[0, 1, 2, 3].map((i) => <Skeleton key={i} h={96} />)}</div>}
        {necesitaML && estado && !ml && <div style={{ marginTop: 14 }}><SinML estado={estado} ir={ir} /></div>}
        {necesitaML && estado?.ml_local && <div style={{ marginTop: 14 }}><AvisoMLLocal m={estado.ml_local} /></div>}

        {(listo || !necesitaML) && (
          <AnimatePresence mode="wait">
            <motion.main key={vista} initial={{ opacity: 0, y: 6 }} animate={{ opacity: 1, y: 0 }}
              exit={{ opacity: 0 }} transition={{ duration: 0.18, ease: [0.22, 1, 0.36, 1] }} style={{ marginTop: 14 }}>
              {vista === "mercado" && <Mercado rev={rev} nav={nav} setNav={setNav} />}
              {vista === "analitica" && <Analitica rev={rev} />}
              {vista === "carga" && <Carga ir={ir} salud={salud} />}
              {vista === "lotes" && <Seguimiento nav={nav} setNav={setNav} ir={ir} onPublicado={() => setRev((r) => r + 1)} />}
              {vista === "empresas" && <Empresas {...props} ml={ml} />}
              {["alertas","desempeno","modelo"].includes(vista) && <nav className="row subnav" aria-label="Análisis predictivo">
                <button className="btn" aria-pressed={vista==="alertas"} onClick={()=>ir("alertas")}>{vista==="alertas" && "● "}Alertas por valor</button>
                <button className="btn" aria-pressed={vista==="desempeno"} onClick={()=>ir("desempeno")}>{vista==="desempeno" && "● "}Desempeño del modelo</button>
                <button className="btn" aria-pressed={vista==="modelo"} onClick={()=>ir("modelo")} data-testid="ver-modelo">{vista==="modelo" && "● "}Cómo funciona el modelo</button>
              </nav>}
              {vista === "resumen" && <Resumen {...props} />}
              {vista === "valor" && <Valor {...props} />}
              {vista === "alertas" && <Alertas {...props} />}
              {vista === "desempeno" && <Desempeno {...props} />}
              {vista === "modelo" && <Modelo ir={ir} mlLocal={estado?.ml_local} />}
            </motion.main>
          </AnimatePresence>
        )}

        </div></div>
        <Asistente vista={vista} nav={nav} />
        <footer className="pie">
          <span>El score es un indicador del modelo, no una probabilidad de pérdida ni una recomendación de inversión.</span>
          {estado?.ultima_publicacion_ml && <span>Última corrida ML: {String(estado.ultima_publicacion_ml).slice(0,19).replace("T"," ")} UTC</span>}
          <span className="mono">PySpark MLlib · RandomForest · {bigquery ? "BigQuery gold_analytics" : "muestra local"}</span>
        </footer>
      </div>
    </TemaContext.Provider></MotionConfig>
  );
}
