import { useT } from "../theme";
import { useMemo, useState } from "react";
import { AnimatePresence, motion, useReducedMotion } from "motion/react";
import { Activity, ArrowRight, ChevronDown, ShieldCheck } from "lucide-react";
import {
  Area, Bar, CartesianGrid, ComposedChart, Line, ReferenceArea, ReferenceLine, ResponsiveContainer, Tooltip, XAxis, YAxis,
} from "recharts";
import { useApi } from "../api";
import { CLASE, ffecha, fnum, fsigno, ts } from "../format";
import { Aviso, ClaseBadge, Contador, DateField, Forma, Intro, Kpi, Lectura, Panel, Select, Skeleton, TooltipCaja } from "../components/ui";

const ANCHO_Y = 64;
const SYNC = { syncId: "valor", syncMethod: "value" };

const DIA = 86400000;
const ANCHO_HUECO = 6 * DIA;   // un tramo sin sesiones en Gold ocupa 6 días en el eje, no meses

// Escala de tiempo con los huecos de Gold comprimidos: c(real) → eje, d(eje) → real.
export function escalaHuecos(huecos = []) {
  const hs = huecos.map((h) => [ts(h.desde), ts(h.hasta)]).filter(([a, b]) => b - a > ANCHO_HUECO).sort((x, y) => x[0] - y[0]);
  const c = (t) => {
    let off = 0;
    for (const [a, b] of hs) {
      if (t >= b) off += b - a - ANCHO_HUECO;
      else if (t > a) return t - off - (t - a) + ((t - a) / (b - a)) * ANCHO_HUECO;
    }
    return t - off;
  };
  const d = (x) => {
    let off = 0;
    for (const [a, b] of hs) {
      const ca = a - off;
      if (x <= ca) break;
      if (x < ca + ANCHO_HUECO) return a + ((x - ca) / ANCHO_HUECO) * (b - a);
      off += b - a - ANCHO_HUECO;
    }
    return x + off;
  };
  return { c, d, hs };
}

function ticksSemanales(desde, hasta, esc) {
  const out = [];
  let t = ts(desde);
  while (new Date(t).getUTCDay() !== 1) t += DIA;
  for (; t <= ts(hasta); t += 7 * DIA) if (!esc.hs.some(([a, b]) => t > a - 3 * DIA && t < b + 3 * DIA)) out.push(esc.c(t));
  for (const [a, b] of esc.hs) out.push(esc.c(a), esc.c(b));   // bordes del hueco siempre rotulados
  return [...new Set(out)].sort((x, y) => x - y);
}

function ejeX(T, desde, hasta, esc, etiquetas = true) {
  return (
    <XAxis dataKey="t" type="number" scale="time" domain={[esc.c(ts(desde)), esc.c(ts(hasta))]} ticks={ticksSemanales(desde, hasta, esc)}
      tickFormatter={(t) => ffecha(esc.d(t), { corta: true })} tick={etiquetas} height={etiquetas ? 24 : 4}
      tickLine={false} axisLine={{ stroke: T.axis }} allowDataOverflow />
  );
}

const cursorDe = (T) => ({ stroke: T.muted, strokeWidth: 1, strokeDasharray: "3 3" });

function GraficoBase({ titulo, sub, alto, children, data }) {
  return (
    <div>
      <p className="chart-title">{titulo}</p>
      {sub && <p className="chart-sub">{sub}</p>}
      <ResponsiveContainer width="100%" height={alto}>
        <ComposedChart data={data} margin={{ top: 6, right: 14, left: 0, bottom: 0 }} {...SYNC}>{children}</ComposedChart>
      </ResponsiveContainer>
    </div>
  );
}

function PuntoClase(props) {
  const c = CLASE[props.payload?.clase];
  if (!c || props.payload?.score_riesgo == null) return null;
  return <Forma {...props} forma={c.forma} color={c.color} size={4.5} />;
}

const lecturas = {
  Precio: ["precio_cierre", "El precio de cierre", "Revisa si el mismo cambio se repite en días cercanos."],
  Riesgo: ["score_riesgo", "La señal de riesgo", "Abre el seguimiento para comprobar cómo resultaron las alertas anteriores."],
  Monto: ["monto_negociado", "El monto negociado", "Compara esas fechas en Precio para ver si también cambió el cierre."],
  Volatilidad: ["volatilidad_20d_pct", "La variación habitual de los retornos diarios", "Revisa el gráfico de precio para identificar los días con saltos grandes."],
  Frecuencia: ["frecuencia_cotizacion_20d", "Los días con cotización en la ventana de 20 días", "Comprueba cuántos días separan los dos últimos precios antes de interpretar el cambio."]
};

function lecturaDelGrafico(indicador, data) {
  const [campo, nombre, sugerencia] = lecturas[indicador];
  const monetario = indicador === "Precio" || indicador === "Monto";
  if (monetario && data.monedas.length !== 1) return "Selecciona un periodo con una sola moneda para comparar los importes.";
  const ultimas = data.filas.filter(f => Number.isFinite(f[campo])).slice(-2);
  if (ultimas.length < 2) return "Amplía el periodo para comparar al menos dos observaciones.";
  const [a,b] = ultimas;
  const mostrar = valor => indicador === "Frecuencia" ? String(Math.round(valor * 20))
    : fnum(valor, indicador === "Riesgo" ? 3 : 2) + (monetario ? " " + data.monedas[0] : indicador === "Volatilidad" ? " %" : "");
  const antes = mostrar(a[campo]), ahora = mostrar(b[campo]);
  const observacion = antes === ahora ? `En los dos cortes, ${nombre.toLowerCase()}: ${ahora}.`
    : `${nombre}: ${antes} → ${ahora}.`;
  return `${ffecha(a.fecha, {corta:true})} – ${ffecha(b.fecha, {corta:true})}. ${observacion} ${sugerencia}`;
}

export default function Valor({ base, rev, ir, nav, setNav }) {
  const T = useT();
  const { data: lista } = useApi("nemonicos", base, { version: rev });
  const nemonico = nav.nemonico ?? lista?.destacado ?? lista?.nemonicos?.[0];
  const { data, error, cargando } = useApi("serie", { ...base, nemonico, desde: nav.desde, hasta: nav.hasta },
    { activo: !!nemonico, version: rev });
  const [indicador, cambiarIndicador] = useState("Precio");
  const reducir = useReducedMotion();
  const [crudo, setCrudo] = useState(false);
  const esc = useMemo(() => escalaHuecos(data?.huecos_mercado ?? []), [data]);

  const graf = useMemo(() => {
    if (!data) return null;
    const filas = data.filas.map((r) => ({ ...r, tr: ts(r.fecha), t: esc.c(ts(r.fecha)) }));
    // Días hábiles sin cierre del valor + un corte por cada tramo sin sesiones en Gold (la línea no cruza el hueco).
    const huecos = [...data.sin_cotizacion.map((f) => ({ tr: ts(f), t: esc.c(ts(f)), hueco: true })),
      ...esc.hs.map(([a, b]) => ({ tr: (a + b) / 2, t: esc.c((a + b) / 2), hueco: true, gold: true }))];
    const todo = [...filas, ...huecos].sort((a, b) => a.t - b.t);
    const pr = filas.filter((r) => r.con_prediccion);
    const obs = filas.filter((r) => r.en_mercado && r.precio_cierre != null);
    return { todo, pr, obs, ult: pr.at(-1), ultObs: obs.at(-1) };
  }, [data, esc]);

  const { data: des } = useApi("desempeno", base, { version: rev });

  if (lista && !lista.nemonicos.length) return <Aviso tipo="info" titulo="Sin valores">No hay valores con predicciones para esta versión y horizonte.</Aviso>;

  const set = (k) => (v) => setNav((n) => ({ ...n, [k]: v }));
  const moneda = !data ? "" : data.monedas.length === 1 ? data.monedas[0] : data.monedas.length ? "MONEDAS MIXTAS" : "moneda n/d";
  const desde = nav.desde ?? data?.desde, hasta = nav.hasta ?? data?.hasta;
  const puntos = [];
  if (graf && graf.ult) {
    const prev = graf.pr.at(-2);
    const delta = prev ? graf.ult.score_riesgo - prev.score_riesgo : null;
    puntos.push({ tipo: graf.ult.clase === "ALTO" ? "warn" : "ok", texto: <>Último corte ({ffecha(graf.ult.fecha)}): clase <b>{graf.ult.clase}</b>, score {fnum(graf.ult.score_riesgo, 2)}
      {delta != null && <> ({delta >= 0 ? "sube" : "baja"} {fnum(Math.abs(delta), 2)} frente al corte anterior)</>}. {CLASE[graf.ult.clase]?.texto}.</> });
    const pc = des?.por_clase?.find((c) => c.clase === graf.ult.clase);
    if (pc?.n) puntos.push({ tipo: "info", texto: <>Confianza histórica: cuando el modelo dijo <b>{pc.clase}</b>, hubo un movimiento de 2,5 % o más en <b>{Math.round((pc.tasa_alto ?? 0) * 100)} %</b> de los casos ({pc.n} cortes evaluados, todos los valores).</> });
    const f = graf.ult.frecuencia_cotizacion_20d;
    if (f != null) puntos.push(f < 0.5
      ? { tipo: "warn", texto: <>Frecuencia de cotización baja ({fnum(f, 2)}): cotiza pocos días; el precio puede ser menos representativo y la liquidez menor.</> }
      : { tipo: "ok", texto: <>Cotiza con regularidad (frecuencia {fnum(f, 2)}); {data.sin_cotizacion.length} días hábiles sin cotización en el intervalo.</> });
    const v0 = graf.pr.find((r) => r.volatilidad_20d_pct != null)?.volatilidad_20d_pct, v1 = graf.ult.volatilidad_20d_pct;
    if (v0 && v1) puntos.push({ tipo: v1 > v0 * 1.3 ? "warn" : "info", texto: <>Volatilidad 20 d: {fnum(v0, 2)} % → {fnum(v1, 2)} %{v1 > v0 * 1.3 ? ", al alza: los movimientos diarios se están ampliando" : ""}.</> });
  }

  return (
    <div className="stack">
      <Intro icono={Activity} pregunta="¿Cómo evolucionó este valor?"
        respuesta="Elige un nemónico y un intervalo. Cambia de indicador para explorar la misma ventana de fechas."
        como={["Selecciona Precio, Riesgo, Monto, Volatilidad o Frecuencia. Recorre el gráfico para leer un día concreto.", "Los espacios sin cotización indican que no hay precio observado."]} />
      <div className="row" style={{ alignItems: "flex-end" }}>
        {lista && <Select label="Nemónico" value={nemonico} onChange={(v) => setNav((n) => ({ ...n, nemonico: v, foco: null }))} options={lista.nemonicos} style={{ minWidth: 150 }} testid="nemonico" />}
        <DateField label="Desde" value={desde} onChange={set("desde")} min={data?.rango.min} max={data?.rango.max} testid="desde" />
        <DateField label="Hasta" value={hasta} onChange={set("hasta")} min={data?.rango.min} max={data?.rango.max} testid="hasta" />
        {data && <div className="ctx" style={{ paddingBottom: 9 }}><b>{data.nemonico}</b> · {ffecha(data.desde)} → {ffecha(data.hasta)} · unidad de precio y monto <b>{moneda}</b></div>}
        <div className="spacer" />{cargando && <span className="chip">ACTUALIZANDO…</span>}
      </div>

      {error && <Aviso error={error} />}
      {!data && !error && <><div className="grid g-kpi">{[0, 1, 2, 3, 4].map((i) => <Skeleton key={i} h={100} />)}</div><Skeleton h={520} /></>}
      {data && data.monedas.length > 1 && <Aviso tipo="warn" titulo="Monedas mixtas">La serie mezcla {data.monedas.join(", ")}. No se comparan ni suman montos entre monedas; acota el intervalo.</Aviso>}
      {data && !data.filas.length && <Aviso tipo="info" titulo="Sin coincidencias">Sin filas para {data.nemonico} en el intervalo. Amplía las fechas.</Aviso>}

      {data && graf && data.filas.length > 0 && !error && (
        <>
          <Panel titulo={nemonico} sub="Evolución durante el periodo seleccionado">
            <div className="selector-grafico" role="group" aria-label="Indicador del gráfico">
              {["Precio","Riesgo","Monto","Volatilidad","Frecuencia"].map(i=><button key={i} aria-pressed={indicador===i} onClick={()=>cambiarIndicador(i)}>{i}</button>)}
            </div>
            <motion.div key={indicador} className="lienzo" initial={reducir ? false : {opacity:0,y:8}} animate={{opacity:1,y:0}} transition={{duration:.25}}>
              {indicador==="Precio" && <GraficoBase data={graf.todo} alto={300} titulo={`Precio de cierre · ${moneda}`} sub="Solo cierres observados. Líneas punteadas: días hábiles sin cotización del valor. Franja «hueco»: tramo sin sesiones en Gold, comprimido en el eje; la línea no lo cruza.">
              <defs><linearGradient id="relleno-precio" x1="0" x2="0" y1="0" y2="1"><stop offset="0%" stopColor={T.price} stopOpacity={.38}/><stop offset="100%" stopColor={T.price} stopOpacity={.02}/></linearGradient></defs>
              <CartesianGrid stroke={T.grid} vertical={false} />
              {ejeX(T, data.desde, data.hasta, esc)}
              <YAxis width={ANCHO_Y} domain={["auto", "auto"]} tickFormatter={(v) => fnum(v, Math.abs(v) < 10 ? 2 : 0)} tickLine={false} axisLine={false} />
              {data.sin_cotizacion.map((f) => <ReferenceLine key={f} x={esc.c(ts(f))} stroke={T.gap} strokeDasharray="2 4" />)}
              {esc.hs.map(([a, b]) => <ReferenceArea key={a} x1={esc.c(a)} x2={esc.c(b)} fill={T.gap} fillOpacity={0.35} stroke="none" ifOverflow="hidden"
                label={{ value: "hueco", position: "insideTop", fill: T.muted, fontSize: 10 }} />)}
              <Tooltip cursor={cursorDe(T)} content={({ active, payload }) => {
                const p = payload?.[0]?.payload;
                if (!active || !p) return null;
                if (p.hueco) return <TooltipCaja titulo={p.gold ? "Tramo sin sesiones en Gold" : ffecha(p.tr, { larga: true })} filas={[["Estado", p.gold ? "Gold sin datos (no se rellena)" : "Sin cotización"]]} />;
                return <TooltipCaja titulo={ffecha(p.tr, { larga: true })} filas={[
                  [`Cierre (${moneda})`, fnum(p.precio_cierre, 2)], ["Retorno diario", `${fsigno(p.retorno_diario_pct)} %`],
                  [`Monto (${moneda})`, fnum(p.monto_negociado, 0)], p.clase && ["Clase predicha", `${CLASE[p.clase].glifo} ${p.clase}`]]} />;
              }} />
              <Area fill="url(#relleno-precio)" baseValue="dataMin" dataKey="precio_cierre" stroke={T.price} strokeWidth={3} dot={{ r: 2.6, fill: T.price, strokeWidth: 0 }}
                activeDot={{ r: 5, stroke: T.surface, strokeWidth: 2 }} connectNulls={false} isAnimationActive={!reducir} animationDuration={900} type="linear" />
            </GraficoBase>}
              {indicador==="Riesgo" && <GraficoBase data={graf.todo} alto={300} titulo="Score de riesgo del modelo · [0–1]" sub="● BAJO  ■ MEDIO  ▲ ALTO. Indicador del modelo, no probabilidad de pérdida.">
              <CartesianGrid stroke={T.grid} vertical={false} />
              {ejeX(T, data.desde, data.hasta, esc)}
              <YAxis width={ANCHO_Y} domain={[0, 1]} ticks={[0, 0.5, 1]} tickFormatter={(v) => fnum(v, 1)} tickLine={false} axisLine={false} />
              <Tooltip cursor={cursorDe(T)} content={({ active, payload }) => {
                const p = payload?.[0]?.payload;
                if (!active || !p || p.score_riesgo == null) return null;
                return <TooltipCaja titulo={`Corte ${ffecha(p.tr, { larga: true })}`} filas={[["Clase", `${CLASE[p.clase]?.glifo} ${p.clase}`], ["Score", fnum(p.score_riesgo, 3)]]} />;
              }} />
              <Line dataKey="score_riesgo" stroke={T.line2} strokeWidth={1.6} dot={<PuntoClase />} activeDot={{ r: 6 }} connectNulls={false} isAnimationActive={!reducir} animationDuration={1000} />
            </GraficoBase>}
              {indicador==="Monto" && <GraficoBase data={graf.todo} alto={300} titulo={`Monto negociado · ${moneda} · diario, sin agregar ni convertir`}>
              <CartesianGrid stroke={T.grid} vertical={false} />
              {ejeX(T, data.desde, data.hasta, esc)}
              <YAxis width={ANCHO_Y} tickFormatter={(v) => fnum(v, 0)} tickLine={false} axisLine={false} tickCount={3} />
              <Tooltip cursor={cursorDe(T)} content={({ active, payload }) => active && payload?.[0]?.payload?.monto_negociado != null
                ? <TooltipCaja titulo={ffecha(payload[0].payload.tr, { larga: true })} filas={[[`Monto (${moneda})`, fnum(payload[0].payload.monto_negociado, 0)]]} /> : null} />
              <Bar dataKey="monto_negociado" fill={T.monto} maxBarSize={6} radius={[2, 2, 0, 0]} isAnimationActive={!reducir} animationDuration={800} />
            </GraficoBase>}
              {indicador==="Volatilidad" && <GraficoBase data={graf.todo} alto={300} titulo="Volatilidad 20 días · desviación estándar muestral del retorno diario (%)">
              <CartesianGrid stroke={T.grid} vertical={false} />
              {ejeX(T, data.desde, data.hasta, esc)}
              <YAxis width={ANCHO_Y} tickFormatter={(v) => fnum(v, 1)} tickLine={false} axisLine={false} tickCount={3} />
              <Tooltip cursor={cursorDe(T)} content={({ active, payload }) => active && payload?.[0]?.payload?.volatilidad_20d_pct != null
                ? <TooltipCaja titulo={`Corte ${ffecha(payload[0].payload.tr, { larga: true })}`} filas={[["Volatilidad 20d", `${fnum(payload[0].payload.volatilidad_20d_pct, 2)} %`]]} /> : null} />
              <Line dataKey="volatilidad_20d_pct" stroke={T.vol} strokeWidth={1.6} dot={false} connectNulls={false} isAnimationActive={!reducir} animationDuration={900} />
            </GraficoBase>}
              {indicador==="Frecuencia" && <GraficoBase data={graf.todo} alto={300} titulo="Frecuencia de cotización · cierres válidos en 20 días calendario ÷ 20">
              <CartesianGrid stroke={T.grid} vertical={false} />
              {ejeX(T, data.desde, data.hasta, esc)}
              <YAxis width={ANCHO_Y} domain={[0, 1]} ticks={[0, 0.5, 1]} tickFormatter={(v) => fnum(v, 1)} tickLine={false} axisLine={false} />
              <Tooltip cursor={cursorDe(T)} content={({ active, payload }) => active && payload?.[0]?.payload?.frecuencia_cotizacion_20d != null
                ? <TooltipCaja titulo={`Corte ${ffecha(payload[0].payload.tr, { larga: true })}`} filas={[["Frecuencia 20d", fnum(payload[0].payload.frecuencia_cotizacion_20d, 2)]]} /> : null} />
              <Line dataKey="frecuencia_cotizacion_20d" stroke={T.freq} strokeWidth={1.6} dot={false} connectNulls={false} isAnimationActive={!reducir} animationDuration={900} />
            </GraficoBase>}
            </motion.div>
            <p className="nota-grafico" aria-live="polite">{lecturaDelGrafico(indicador, data)}</p>
            {indicador==="Riesgo" && !graf.pr.length && <Aviso tipo="info" titulo="Sin predicciones">Elige un periodo con cortes publicados.</Aviso>}
          </Panel>
          <details className="detalle-vista"><summary>Indicadores del periodo e interpretación</summary><div className="stack">
          <div className="grid g-kpi">
            <Kpi i={0} label={`Último cierre · ${moneda}`} pie={graf.ultObs ? `Cierre del ${ffecha(graf.ultObs.fecha)}` : null}><Contador valor={graf.ultObs?.precio_cierre} dec={2} /></Kpi>
            <Kpi i={1} label="Clase · último corte" color={CLASE[graf.ult?.clase]?.color} pie={graf.ult ? `Corte ${ffecha(graf.ult.fecha)}` : null}>
              <span style={{ fontSize: 20 }}><ClaseBadge clase={graf.ult?.clase} /></span></Kpi>
            <Kpi i={2} label="Score · último corte"><Contador valor={graf.ult?.score_riesgo} dec={3} /></Kpi>
            <Kpi i={3} label="Frecuencia 20 d" ayuda="Cierres válidos en los últimos 20 días calendario ÷ 20, incluidos fines de semana."><Contador valor={graf.ult?.frecuencia_cotizacion_20d} dec={2} /></Kpi>
            <Kpi i={4} label="Días hábiles sin cotización" color={T.muted} pie="lun–vie sin cierre en el snapshot"><Contador valor={data.sin_cotizacion.length} /></Kpi>
          </div>

          {puntos.length > 0 && <Lectura testid="lectura-valor" puntos={puntos} decision={data.foco && (
            <><b>Para decidir:</b> comprueba si la alerta del {ffecha(data.foco)} se cumplió antes de darle peso a la actual.
              <button className="btn" style={{ height: 30 }} onClick={() => ir("alertas", { nemAlertas: data.nemonico, foco: [data.nemonico, data.foco] })}>Ver qué pasó <ArrowRight size={13} /></button></>)} />}
          </div></details>
          {data.foco && (
            <motion.div className="panel row" initial={{ opacity: 0, y: 12 }} animate={{ opacity: 1, y: 0 }} transition={{ delay: 0.2 }}>
              <div className="ctx">¿Qué ocurrió después de {data.foco_completo ? "la última alerta ALTO con horizonte completo" : "el último corte"}, el <b>{ffecha(data.foco)}</b>? Revisa los 5 días calendario siguientes.</div>
              <div className="spacer" />
              <button className="btn primary" data-testid="ver-seguimiento" onClick={() => ir("alertas", { nemAlertas: data.nemonico, foco: [data.nemonico, data.foco] })}>
                Ver seguimiento <ArrowRight size={15} /></button>
            </motion.div>
          )}

          <div className="panel">
            <button className="btn ghost" onClick={() => setCrudo((c) => !c)} style={{ width: "100%", justifyContent: "space-between", border: 0 }}>
              <span className="row" style={{ gap: 8 }}><ShieldCheck size={16} color={T.freq} /> Datos del cruce mercado × predicción · {data.integridad.filas} filas</span>
              <motion.span animate={{ rotate: crudo ? 180 : 0 }} style={{ display: "inline-flex" }}><ChevronDown size={16} /></motion.span>
            </button>
            <AnimatePresence initial={false}>
              {crudo && (
                <motion.div initial={{ height: 0, opacity: 0 }} animate={{ height: "auto", opacity: 1 }} exit={{ height: 0, opacity: 0 }} style={{ overflow: "hidden" }}>
                  <div className="note" style={{ margin: "10px 0" }}>Versión y horizonte fijados antes del cruce (nemonico, fecha_corte) ↔ (nemonico, fecha) · duplicados: <b>{data.integridad.duplicados}</b> · cortes con predicción: <b>{data.integridad.con_prediccion}</b> · cortes sin fila de mercado: <b>{data.integridad.sin_mercado}</b></div>
                  <div className="tablewrap" style={{ maxHeight: 360 }}>
                    <table className="t"><thead><tr><th>Fecha</th><th className="num">Cierre</th><th className="num">Retorno %</th><th className="num">Monto</th><th>Clase</th><th className="num">Score</th><th className="num">Frec. 20d</th><th className="num">Vol. 20d</th></tr></thead>
                      <tbody>{[...data.filas].reverse().map((r) => (
                        <tr key={r.fecha}><td className="mono">{ffecha(r.fecha)}</td><td className="num mono">{fnum(r.precio_cierre, 2)}</td>
                          <td className="num mono">{fsigno(r.retorno_diario_pct)}</td><td className="num mono">{fnum(r.monto_negociado, 0)}</td>
                          <td>{r.clase ? <ClaseBadge clase={r.clase} mini /> : <span className="dim">—</span>}</td><td className="num mono">{fnum(r.score_riesgo, 3)}</td>
                          <td className="num mono">{fnum(r.frecuencia_cotizacion_20d, 2)}</td><td className="num mono">{fnum(r.volatilidad_20d_pct, 2)}</td></tr>))}
                      </tbody></table>
                  </div>
                </motion.div>
              )}
            </AnimatePresence>
          </div>
        </>
      )}
    </div>
  );
}

