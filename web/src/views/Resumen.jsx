import { ContextoMercado } from "./Gold";

import { useMemo, useState } from "react";
import { motion, useReducedMotion } from "motion/react";
import { ArrowRight, ArrowUpDown, LayoutDashboard } from "lucide-react";
import { useApi } from "../api";
import { CLASE, ffecha, fnum, fpct } from "../format";
import { Aviso, ClaseBadge, EscalaRiesgo, Intro, Lectura, Panel, Select, Skeleton, Termino } from "../components/ui";

const COLS = [
  { k: "nemonico", t: "Nemónico" },
  { k: "clase_predicha", t: "Clase" },
  { k: "score_riesgo", t: "Score", num: true },
  { k: "frecuencia_cotizacion_20d", t: "Frec. 20d", num: true },
  { k: "volatilidad_20d_pct", t: "Vol. 20d (%)", num: true },
];

const prop = (d) => (d.evaluados ? d.alto / d.evaluados : 0);
const HUECO_DIAS = 10;

// Proporción de valores en riesgo alto por corte: comparable aunque cambie cuántos valores cotizan cada día.
function HistorialAlto({ datos, fecha, onFecha }) {
  const [explorada, explorar] = useState(null);
  const reducir = useReducedMotion();
  const dia = datos.find(d => d.fecha === explorada) ?? datos.find(d => d.fecha === fecha) ?? datos.at(-1);
  if (!dia) return null;
  const tope = Math.max(0.05, ...datos.map(prop));
  const escala = Math.ceil(tope * 10) / 10;                          // eje redondo: 50 %, 60 %…
  const tot = datos.reduce((a, d) => a + d.evaluados, 0);
  const media = tot ? datos.reduce((a, d) => a + d.alto, 0) / tot : null;
  return <div className="historia" onMouseLeave={() => explorar(null)}>
    <div className="historia-dato"><strong>{fpct(prop(dia))}</strong>
      <span>en riesgo alto · {dia.alto} de {dia.evaluados} valores<br/><b>{ffecha(dia.fecha)}</b>
        {media != null && <> · media del periodo {fpct(media)}</>}</span></div>
    <div className="historia-plot">
      <div className="historia-eje"><span>{fpct(escala)}</span><span>{fpct(escala / 2)}</span><span>0 %</span></div>
      <div className="historia-barras">
        {media != null && <div className="historia-media" style={{ bottom: (media / escala * 100) + "%" }} aria-hidden="true"><span>media</span></div>}
        {datos.map((d, i) => {
          const salto = i > 0 && (new Date(d.fecha) - new Date(datos[i - 1].fecha)) / 864e5 > HUECO_DIAS;
          return [salto && <div key={d.fecha + "-hueco"} className="historia-hueco" title={`Sin sesiones en Gold entre ${ffecha(datos[i - 1].fecha)} y ${ffecha(d.fecha)}`}><span>hueco</span></div>,
            <button key={d.fecha} className={d.fecha===dia.fecha ? "activa" : ""} aria-label={`${ffecha(d.fecha)}: ${fpct(prop(d))} en riesgo alto (${d.alto} de ${d.evaluados})`} aria-pressed={d.fecha===fecha}
              onMouseEnter={()=>explorar(d.fecha)} onFocus={()=>explorar(d.fecha)} onBlur={()=>explorar(null)} onClick={()=>onFecha(d.fecha)}>
              <motion.span initial={reducir ? false : {scaleY:0}} animate={{scaleY:1}}
                transition={{duration:reducir ? 0 : .45, delay:reducir ? 0 : Math.min(i*.012,.28), ease:[.22,1,.36,1]}}
                style={{height:(prop(d)/escala*100)+"%", opacity:d.alto===0 ? 0 : 1}}/>
            </button>];
        })}
      </div>
    </div>
    <div className="historia-fechas"><span>{ffecha(datos[0].fecha)}</span><span>{ffecha(datos.at(-1).fecha)}</span></div>
  </div>;
}

export default function Resumen({ base, rev, ir, nav, setNav, etiqueta }) {
  const [seccion, elegirSeccion] = useState("Alertas");
  const fecha = nav.corteResumen ?? null;
  const { data, error, cargando } = useApi("resumen", { ...base, fecha }, { version: rev });
  const [orden, setOrden] = useState({ k: "score_riesgo", asc: false });
  const valores = useMemo(() => {
    if (!data?.valores) return [];
    const v = [...data.valores];
    v.sort((a, b) => {
      const x = a[orden.k], y = b[orden.k];
      if (x === y) return a.nemonico.localeCompare(b.nemonico);
      if (x === null) return 1;
      if (y === null) return -1;
      return (x < y ? -1 : 1) * (orden.asc ? 1 : -1);
    });
    return v;
  }, [data, orden]);

  if (error) return <Aviso error={error} />;
  if (!data) return <div className="stack"><Skeleton h={40} /><div className="grid g-kpi">{[0, 1, 2, 3].map((i) => <Skeleton key={i} h={100} />)}</div><Skeleton h={380} /></div>;
  if (!data.fechas.length) return <Aviso tipo="info" titulo="Sin cortes">No hay cortes publicados para esta versión y horizonte.</Aviso>;

  const corte = data.fecha;
  const setFecha = (f) => setNav((n) => ({ ...n, corteResumen: f }));
  const abrir = (nemonico) => ir("valor", { nemonico, hasta: corte, desde: null, foco: null });
  const altos = data.valores.filter((v) => v.clase === "ALTO");
  const candidatas = (altos.length ? altos : data.valores).filter(v => Number.isFinite(v.score_riesgo));
  const prioritaria = [...candidatas].sort((a,b) => b.score_riesgo-a.score_riesgo || a.nemonico.localeCompare(b.nemonico))[0];
  const destino = prioritaria?.nemonico;
  const anterior = data.historial.filter(d => d.fecha < corte).sort((a,b) => b.fecha.localeCompare(a.fecha))[0];
  const totH = data.historial.reduce((a, d) => a + d.evaluados, 0);
  const habitual = totH ? data.historial.reduce((a, d) => a + d.alto, 0) / totH : null;
  const comp = habitual == null || data.proporcion_alto == null ? null
    : data.proporcion_alto > habitual * 1.15 ? "por encima de" : data.proporcion_alto < habitual * 0.85 ? "por debajo de" : "en línea con";
  const top = [...data.valores].sort((a, b) => (b.score_riesgo ?? -1) - (a.score_riesgo ?? -1))[0];
  const nivelHhi = data.hhi == null ? null : data.hhi >= 2500 ? ["alta", "pocas SAB concentran la negociación; la actividad depende de pocos intermediarios"]
    : data.hhi >= 1500 ? ["moderada", "la negociación se reparte entre algunas SAB principales"] : ["baja", "la negociación está repartida entre muchas SAB"];
  const puntos = [
    { tipo: data.alto ? "warn" : "ok", texto: <>{data.alto} de {data.evaluados} valores ({fpct(data.proporcion_alto, 0)}) están en <b>ALTO</b>{comp && <>: {comp} lo habitual en las últimas semanas ({fpct(habitual, 0)})</>}.</> },
    top && { tipo: "info", texto: <>Mayor score del corte: <b>{top.nemonico}</b> ({fnum(top.score_riesgo, 2)}, {top.clase}). {CLASE[top.clase]?.texto}.</> },
    nivelHhi ? { tipo: nivelHhi[0] === "alta" ? "warn" : "ok", texto: <>Concentración SAB <b>{nivelHhi[0]}</b> (HHI {fnum(data.hhi, 0)}): {nivelHhi[1]}.</> }
      : { tipo: "info", texto: <>HHI sin dato de cobertura suficiente: no se puede afirmar qué tan concentrada estuvo la negociación ese día.</> },
  ];

  return (
    <div className="stack">
      <Intro icono={LayoutDashboard} pregunta="Mercado del día"
        respuesta="Elige una fecha de corte y mira cuántos valores el modelo marcó en riesgo ALTO, qué tan concentrada estuvo la negociación y cuál conviene revisar primero."
        como={["Elige una fecha y explora alertas, precios o la clasificación de valores."]} />
      <div className="row" style={{ alignItems: "flex-end" }}>
        <Select label="Fecha de corte" value={corte} onChange={setFecha} options={data.fechas} format={(f) => ffecha(f)} style={{ minWidth: 190 }} testid="corte" />
        <div className="ctx" style={{ paddingBottom: 9 }} data-testid="consulta">
          Consultando el corte <b>{ffecha(corte, { larga: true })}</b>
          {corte === data.fechas[0] ? " · último disponible" : ` · último disponible ${ffecha(data.fechas[0])}`} · {data.fechas.length} cortes publicados
        </div>
        <div className="spacer" />
        {cargando && <span className="chip">ACTUALIZANDO…</span>}
      </div>



      <div className="enfoque-cabecera">
        <div><h2>{data.alto === 1 ? "Un valor requiere seguimiento" : <>{data.alto} valores en <Termino def={`${CLASE.ALTO.def} No indica ganancia ni pérdida.`}>riesgo alto</Termino></>}</h2>
        <p>{anterior ? <>En el corte del {ffecha(anterior.fecha)} hubo {anterior.alto} de {anterior.evaluados} valores en alerta; en este corte, {data.alto} de {data.evaluados}.</> : <>Se evaluaron {data.evaluados} valores en este corte.</>} {destino && (altos.length ? <>Empieza por <strong>{destino}</strong>: tiene la señal de riesgo más alta entre las alertas.</> : <>Para seguir el mercado, compara el precio de <strong>{destino}</strong> con sus cierres recientes.</>)}</p></div>
        {destino && <button className="btn primary" onClick={()=>abrir(destino)} data-testid="analizar">Explorar {destino} <ArrowRight size={16}/></button>}
      </div>
      <EscalaRiesgo umbralMedio={etiqueta?.umbral_medio} umbralAlto={etiqueta?.umbral_alto} horizonte={etiqueta?.horizonte} />
      <div className="selector-grafico" role="group" aria-label="Explorar mercado">{["Alertas","Precios","Clasificación"].map(s=><button key={s} aria-pressed={seccion===s} onClick={()=>elegirSeccion(s)}>{s}</button>)}</div>
      {seccion==="Clasificación" && (
        <Panel titulo="Valores por score de riesgo" sub="clic en una fila para ver su detalle">
          <div className="legend">Clase predicha: {Object.entries(CLASE).map(([k, c]) => <span key={k} style={{ color: c.color }}>{c.glifo} {k}</span>)}</div>
          <div className="tablewrap">
            <table className="t" data-testid="tabla-resumen">
              <thead><tr>{COLS.map((c) => (
                <th key={c.k} className={`sortable ${c.num ? "num" : ""}`} onClick={() => setOrden((o) => ({ k: c.k, asc: o.k === c.k ? !o.asc : false }))}
                  aria-sort={orden.k === c.k ? (orden.asc ? "ascending" : "descending") : "none"}>
                  {c.t} <ArrowUpDown size={11} style={{ opacity: orden.k === c.k ? 1 : 0.35, verticalAlign: -1 }} />
                </th>))}</tr></thead>
              <tbody>
                {valores.map((v, i) => (
                  <motion.tr key={v.nemonico} layout className="click" onClick={() => abrir(v.nemonico)}
                    initial={{ opacity: 0, x: -10 }} animate={{ opacity: 1, x: 0 }} transition={{ delay: 0.03 * i, duration: 0.35 }}>
                    <td><button className="symbol-link" onClick={(e) => { e.stopPropagation(); abrir(v.nemonico); }}>{v.nemonico}</button></td>
                    <td><ClaseBadge clase={v.clase} mini /></td>
                    <td className="num mono">
                      <span className="scorebar"><motion.i initial={{ width: 0 }} animate={{ width: `${(v.score_riesgo ?? 0) * 100}%` }}
                        transition={{ delay: 0.15 + 0.03 * i, duration: 0.7, ease: [0.22, 1, 0.36, 1] }} style={{ background: CLASE[v.clase]?.color ?? "var(--ink2)" }} /></span>
                      {fnum(v.score_riesgo, 3)}
                    </td>
                    <td className="num mono">{fnum(v.frecuencia_cotizacion_20d, 2)}</td>
                    <td className="num mono">{fnum(v.volatilidad_20d_pct, 2)}</td>
                  </motion.tr>
                ))}
              </tbody>
            </table>
          </div>
          <div className="note" style={{ marginTop: 10 }}>Score: indicador del modelo en [0, 1] (esperanza de la clase ÷ 2). No es probabilidad de pérdida.</div>
        </Panel>
      )}
      {seccion==="Alertas" && <Panel titulo="Alertas a lo largo del tiempo" sub="% de valores evaluados en riesgo alto por corte · selecciona una barra para consultar ese día">
        <HistorialAlto datos={data.historial} fecha={corte} onFecha={setFecha}/>
      </Panel>}
      {seccion==="Precios" && <ContextoMercado base={base} rev={rev} corte={corte} valores={valores}/>}
      <details className="interpretacion">
        <summary>Interpretar los indicadores de este corte</summary>
      <p data-testid="kpi-hhi">Concentración de intermediarios (HHI): {data.hhi == null ? "Cobertura insuficiente" : fnum(data.hhi,0)}</p>
      <Lectura testid="lectura-resumen" puntos={puntos} decision={altos.length
        ? <><b>Para decidir:</b> prioriza la revisión de {altos.map((v) => <button key={v.nemonico} className="btn" style={{ height: 30 }} onClick={() => abrir(v.nemonico)}>{v.nemonico} <ArrowRight size={13} /></button>)}</>
        : <><b>Para decidir:</b> ningún valor en ALTO en este corte; no hay prioridades urgentes de revisión.</>} />
      </details>
    </div>
  );
}
