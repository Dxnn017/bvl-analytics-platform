import { useMemo, useState } from "react";
import { motion } from "motion/react";
import { BarChart3, Building2, Landmark, LineChart as IconoLinea, ShieldAlert } from "lucide-react";
import {
  Bar, BarChart, CartesianGrid, Cell, ComposedChart, Legend, Line, ReferenceLine, ResponsiveContainer,
  Scatter, ScatterChart, Tooltip, XAxis, YAxis, ZAxis,
} from "recharts";
import { useApi } from "../api";
import { CLASE, fcorto, ffecha, fmes, fnum, fpct, fsigno, ts } from "../format";
import { useT } from "../theme";
import { Aviso, Intro, Kpi, Lectura, Panel, Select, Skeleton, TooltipCaja } from "../components/ui";

// Analítica descriptiva de Gold (GET /api/analitica/{mercado|sab|empresas}). Todos los cálculos
// viven en backend/analitica.py; aquí solo se grafican. Una medida por gráfico (sin doble eje).

const SECCIONES = [
  { id: "mercado", nombre: "Mercado", icono: BarChart3, guia: "¿Qué tan activa estuvo la bolsa? Cuántos valores se negociaron, si dominaron las subidas o las bajadas y cuánto dinero se movió." },
  { id: "riesgo", nombre: "Riesgo y retornos", icono: ShieldAlert, guia: "¿Cuánto se mueve un precio en un día? Es la misma escala BAJO / MEDIO / ALTO que usa el modelo para sus alertas." },
  { id: "sab", nombre: "Intermediarios (SAB)", icono: Landmark, guia: "¿Quién intermedia las operaciones? Las Sociedades Agentes de Bolsa compran y venden por cuenta de los inversionistas." },
  { id: "empresas", nombre: "Empresas", icono: Building2, guia: "¿Cómo están las empresas que cotizan? Rentabilidad y deuda según sus informes financieros trimestrales a la SMV." },
];
const mediana = (xs) => { const s = xs.filter((x) => x != null).sort((a, b) => a - b); return s.length ? s[Math.floor((s.length - 1) / 2)] : null; };
const maxPor = (xs, k) => xs.filter((x) => x[k] != null).reduce((a, b) => (b[k] > (a?.[k] ?? -Infinity) ? b : a), null);
const minPor = (xs, k) => xs.filter((x) => x[k] != null).reduce((a, b) => (b[k] < (a?.[k] ?? Infinity) ? b : a), null);
const MONEDAS = { SOLES: "Soles", DOLARES: "Dólares", SIN_MONEDA: "Sin moneda informada" };
const eje = (T) => ({ tickLine: false, axisLine: { stroke: T.axis }, tick: { fill: T.ink2, fontSize: 11 } });
const ejeY = (T, fmt, ancho = 68) => ({ tickLine: false, axisLine: false, width: ancho, tick: { fill: T.ink2, fontSize: 11 }, tickFormatter: fmt });
const cursor = (T) => ({ fill: T.cursorFill });

// Cada gráfico: título-pregunta, gráfico de alto fijo centrado en la caja y, abajo, "Lo que muestra" calculado con los datos.
function Tarjeta({ titulo, sub, children, derecha, alto, delay = 0, lee }) {
  return (
    <Panel titulo={titulo} sub={sub} derecha={derecha} delay={delay}>
      <div className="cuerpo-graf"><div style={{ height: alto }}>{children}</div></div>
      {lee && <p className="lee"><b>Lo que muestra:</b> {lee}</p>}
    </Panel>
  );
}

// Proporción en una sola barra horizontal con etiquetas (reemplaza un gráfico de una sola barra).
function BarraProporcion({ partes, testid }) {
  const total = partes.reduce((a, p) => a + p.n, 0) || 1;
  return <div className="proporcion" data-testid={testid}>
    <div className="proporcion-barra">
      {partes.map((p) => <span key={p.nombre} title={`${p.nombre}: ${fnum(p.n, 0)} (${fpct(p.n / total)})`} style={{ flexGrow: p.n, background: p.color }} />)}
    </div>
    <div className="proporcion-leyenda">
      {partes.map((p) => <div key={p.nombre}><span className="dot" style={{ background: p.color }} /><b>{fpct(p.n / total)}</b><span>{p.nombre}</span><small>{fnum(p.n, 0)} cotizaciones</small></div>)}
    </div>
  </div>;
}

function Leyenda({ items }) {
  return <div className="row" style={{ gap: 14, fontSize: 12, color: "var(--ink2)", marginBottom: 6 }}>
    {items.map(([nombre, color]) => <span key={nombre} className="row" style={{ gap: 6 }}>
      <span style={{ width: 10, height: 10, borderRadius: 3, background: color, display: "inline-block" }} />{nombre}</span>)}
  </div>;
}

function Tabla({ cols, filas, testid }) {
  return <div className="tablewrap"><table className="t" data-testid={testid}>
    <thead><tr>{cols.map(([t]) => <th key={t}>{t}</th>)}</tr></thead>
    <tbody>{filas.map((f, i) => <tr key={i}>{cols.map(([t, fn, mono]) => <td key={t} className={mono ? "mono" : ""}>{fn(f)}</td>)}</tr>)}</tbody>
  </table></div>;
}

// ------------------------------------------------------------------ Mercado

function Mercado({ d }) {
  const T = useT();
  const [preferida, setMoneda] = useState("SOLES");
  const r = d.resumen;

  const pico = [...d.mensual].sort((a, b) => b.valores_activos - a.valores_activos)[0];
  const ultimo = d.mensual.at(-1);
  const monedas = d.monedas.filter((m) => d.mensual.some((x) => x.montos?.[m] != null));
  const moneda = monedas.includes(preferida) ? preferida : monedas[0];
  const mensual = d.mensual.map((m) => ({ ...m, monto: m.montos?.[moneda] ?? null }));
  const valle = minPor(d.mensual, "valores_activos");
  const alcistas = d.mensual.filter((m) => m.al_alza > m.a_la_baja).length;
  const picoMonto = maxPor(mensual, "monto"), medMonto = mediana(mensual.map((m) => m.monto));
  return <div className="stack">
    <Lectura testid="lectura-analitica" puntos={[
      ultimo?.dias_negociacion === 1 && { tipo: "warn", texto: <>En {fmes(ultimo.mes)} solo hay una sesión registrada. Los totales de ese mes cubren un solo día.</> },
      pico && { tipo: "info", texto: <>El mes con más valores negociados fue <b>{fmes(pico.mes)}</b> ({pico.valores_activos} valores en {pico.dias_negociacion} días).</> },
      ultimo && { tipo: ultimo.al_alza >= ultimo.a_la_baja ? "ok" : "warn", texto: <>En <b>{fmes(ultimo.mes)}</b> hubo {fnum(ultimo.al_alza, 0)} cierres al alza y {fnum(ultimo.a_la_baja, 0)} a la baja
        {ultimo.al_alza + ultimo.a_la_baja > 0 && <>({fpct(ultimo.al_alza / (ultimo.al_alza + ultimo.a_la_baja))} al alza entre los que variaron)</>}.</> },
      monedas.includes("SIN_MONEDA") && { tipo: "warn", texto: <>Parte del monto negociado no tiene moneda en Gold; se muestra aparte y nunca se suma con soles o dólares.</> },
    ]} />
    <div className="grid g-kpi">
      <Kpi i={0} label="Valores negociados" color={T.cat[0]} pie={`mediana de ${fnum(r.valores_por_dia_mediana, 0)} valores por día`} testid="an-valores">{fnum(r.valores, 0)}</Kpi>
      <Kpi i={1} label="Días de negociación" color={T.cat[2]} pie={`${ffecha(r.desde)} → ${ffecha(r.hasta)}`}>{fnum(r.dias_negociacion, 0)}</Kpi>
      <Kpi i={2} label="Cotizaciones con retorno" color={T.cat[6]} pie={`${fnum(r.observaciones, 0)} filas Gold`}>{fnum(r.observaciones_retorno, 0)}</Kpi>
      <Kpi i={3} label={`Cotizaciones con |retorno| ≥ ${fnum(r.umbrales.alto, 1)} %`} color={CLASE.ALTO.color}
        ayuda="Movimientos altos ÷ cotizaciones con retorno. Es el umbral de la clase ALTO del modelo." pie={`${fnum(r.movimientos_altos, 0)} de ${fnum(r.observaciones_retorno, 0)}`}>{fpct(r.tasa_movimientos_altos)}</Kpi>
    </div>
    <div className="grid g2">
      <Tarjeta titulo="¿Cuántos valores se negocian cada mes?" sub="valores distintos con al menos una cotización" alto={240}
        lee={pico && valle && <>el mes más activo fue <b>{fmes(pico.mes)}</b> ({pico.valores_activos} valores) y el más flojo <b>{fmes(valle.mes)}</b> ({valle.valores_activos}). Barras parejas = actividad estable.</>}>
        <ResponsiveContainer><BarChart data={d.mensual} margin={{ top: 8, right: 8, left: 0, bottom: 0 }}>
          <CartesianGrid stroke={T.grid} vertical={false} /><XAxis dataKey="mes" tickFormatter={(m) => fmes(m, true)} minTickGap={24} {...eje(T)} />
          <YAxis {...ejeY(T, (v) => fnum(v, 0), 40)} />
          <Tooltip cursor={cursor(T)} content={({ active, payload }) => active && payload?.[0] ? <TooltipCaja titulo={fmes(payload[0].payload.mes)}
            filas={[["Valores activos", payload[0].payload.valores_activos], ["Días de negociación", payload[0].payload.dias_negociacion]]} /> : null} />
          <Bar dataKey="valores_activos" fill={T.cat[0]} radius={[4, 4, 0, 0]} maxBarSize={18} isAnimationActive={false} />
        </BarChart></ResponsiveContainer>
      </Tarjeta>
      <Tarjeta titulo="¿Dominaron las subidas o las bajadas?" sub="cada barra = 100 % de los cierres del mes" alto={240}
        lee={<>si el azul pasa la línea del 50 %, ese mes subieron más valores de los que bajaron. Ocurrió en <b>{alcistas} de {d.mensual.length}</b> meses.</>}>
        <Leyenda items={[["Al alza", T.pos], ["Sin variación", T.mid], ["A la baja", T.neg]]} />
        <ResponsiveContainer height={210}><BarChart data={d.mensual} stackOffset="expand" margin={{ top: 4, right: 8, left: 0, bottom: 0 }}>
          <CartesianGrid stroke={T.grid} vertical={false} /><XAxis dataKey="mes" tickFormatter={(m) => fmes(m, true)} minTickGap={24} {...eje(T)} />
          <YAxis {...ejeY(T, (v) => `${Math.round(v * 100)} %`, 44)} />
          <ReferenceLine y={0.5} stroke={T.axis} strokeDasharray="3 3" />
          <Tooltip cursor={cursor(T)} content={({ active, payload }) => {
            const p = payload?.[0]?.payload; if (!active || !p) return null;
            const n = p.al_alza + p.a_la_baja + p.sin_variacion;
            return <TooltipCaja titulo={fmes(p.mes)} filas={[["Al alza", `${p.al_alza} (${fpct(p.al_alza / n)})`],
              ["Sin variación", `${p.sin_variacion} (${fpct(p.sin_variacion / n)})`], ["A la baja", `${p.a_la_baja} (${fpct(p.a_la_baja / n)})`]]} />;
          }} />
          <Bar dataKey="al_alza" stackId="a" fill={T.pos} isAnimationActive={false} stroke={T.surface} strokeWidth={1} />
          <Bar dataKey="sin_variacion" stackId="a" fill={T.mid} isAnimationActive={false} stroke={T.surface} strokeWidth={1} />
          <Bar dataKey="a_la_baja" stackId="a" fill={T.neg} isAnimationActive={false} stroke={T.surface} strokeWidth={1} />
        </BarChart></ResponsiveContainer>
      </Tarjeta>
    </div>
    <Tarjeta titulo="¿Cuánto dinero se negoció?" sub={`${MONEDAS[moneda] ?? moneda ?? "Sin montos disponibles"} · suma dentro de la moneda`} alto={250}
      lee={picoMonto && medMonto > 0 && <><b>{fmes(picoMonto.mes)}</b> concentró el mayor monto ({fcorto(picoMonto.monto)}), {fnum(picoMonto.monto / medMonto, 1)} veces un mes típico. Las monedas nunca se suman entre sí.</>}
      derecha={<div className="selector-grafico" role="group" aria-label="Moneda">
        {monedas.map((m) => <button key={m} aria-pressed={moneda === m} onClick={() => setMoneda(m)}>{MONEDAS[m] ?? m}</button>)}</div>}>
      <ResponsiveContainer><BarChart data={mensual} margin={{ top: 8, right: 8, left: 0, bottom: 0 }}>
        <CartesianGrid stroke={T.grid} vertical={false} /><XAxis dataKey="mes" tickFormatter={(m) => fmes(m, true)} minTickGap={24} {...eje(T)} />
        <YAxis {...ejeY(T, fcorto)} />
        <Tooltip cursor={cursor(T)} content={({ active, payload }) => active && payload?.[0] ? <TooltipCaja titulo={fmes(payload[0].payload.mes)}
          filas={[[MONEDAS[moneda] ?? moneda, fnum(payload[0].payload.monto, 0)]]} /> : null} />
        <Bar dataKey="monto" fill={moneda === "SIN_MONEDA" ? T.mid : T.cat[2]} radius={[4, 4, 0, 0]} maxBarSize={18} isAnimationActive={false} />
      </BarChart></ResponsiveContainer>
    </Tarjeta>
    <details className="market-details"><summary>Consultar tablas por valor y tipo de instrumento</summary><div className="stack">
    <Panel titulo="Valores con más días de cotización" sub="más días con cotización en el periodo">
      <Tabla testid="tabla-liquidez" filas={d.liquidez.slice(0, 12)} cols={[
        ["Valor", (v) => <b>{v.nemonico}</b>],
        ["Emisor", (v) => <span className="dim">{v.razon_social ?? "—"}</span>],
        ["Tipo", (v) => <span className="dim">{v.tipo_valor}</span>],
        ["Días", (v) => v.dias_con_cotizacion, true],
        ["Monto", (v) => (v.monto_total == null ? "—" : `${fcorto(v.monto_total)} ${v.moneda === "SIN_MONEDA" ? "(sin moneda)" : v.moneda.toLowerCase()}`), true],
        ["Volatilidad diaria", (v) => (v.volatilidad_diaria_pct == null ? "—" : `${fnum(v.volatilidad_diaria_pct)} %`), true],
        ["Retorno acumulado", (v) => (v.retorno_acumulado_pct == null ? "—" : `${fsigno(v.retorno_acumulado_pct, 1)} %`), true],
      ]} />
    </Panel>
    <Panel titulo="Por tipo de valor" sub="según la ficha del valor en Gold">
      <Tabla filas={d.por_tipo} cols={[
        ["Tipo", (t) => t.tipo_valor], ["Valores", (t) => t.valores, true], ["Cotizaciones", (t) => fnum(t.observaciones, 0), true],
        ["Monto en soles", (t) => fcorto(t.montos?.SOLES), true], ["Monto en dólares", (t) => fcorto(t.montos?.DOLARES), true],
        ["Monto sin moneda", (t) => fcorto(t.montos?.SIN_MONEDA), true],
      ]} />
      {d.por_tipo.some((t) => t.tipo_valor === "Sin dato") && <p className="dim" style={{ marginTop: 8 }}>«Sin dato»: valores sin ficha de emisor vinculada en Gold (por ejemplo, valores extranjeros).</p>}
    </Panel>
    </div></details>
  </div>;
}

// ------------------------------------------------------------------ Riesgo

function Riesgo({ d }) {
  const T = useT();
  const dist = d.distribucion, p = dist.percentiles;
  const anios = d.por_anio.map((a) => ({ ...a, anio: String(a.anio) }));
  const tasa = d.mensual.map((m) => ({ mes: m.mes, tasa: m.tasa_movimientos_altos == null ? null : m.tasa_movimientos_altos * 100 }));
  const puntos = useMemo(() => {
    const vs = d.riesgo_retorno;
    const q = (arr, k) => { const s = [...arr].sort((a, b) => a - b); return s[Math.floor((s.length - 1) * k)]; };
    const ys = vs.map((v) => v.retorno_acumulado_pct), xs = vs.map((v) => v.volatilidad_diaria_pct);
    const lim = { y: [q(ys, 0.02), q(ys, 0.98)], x: q(xs, 0.98) };
    const dentro = vs.filter((v) => v.retorno_acumulado_pct >= lim.y[0] && v.retorno_acumulado_pct <= lim.y[1] && v.volatilidad_diaria_pct <= lim.x);
    return { dentro, fuera: vs.length - dentro.length };
  }, [d]);
  const monedas = ["SOLES", "DOLARES", "SIN_MONEDA"];
  const colorMoneda = (m) => T.cat[Math.max(0, monedas.indexOf(m))];
  // Reparto por clase: barras del histograma + días sin variación (BAJO) + extremos fuera del eje (ALTO).
  const porClase = { BAJO: dist.sin_variacion ?? 0, MEDIO: 0, ALTO: (dist.bajo_limite ?? 0) + (dist.sobre_limite ?? 0) };
  dist.bins.forEach((b) => { porClase[b.clase] = (porClase[b.clase] ?? 0) + b.n; });
  const totClase = porClase.BAJO + porClase.MEDIO + porClase.ALTO || 1;
  const tAlta = maxPor(tasa, "tasa"), tBaja = minPor(tasa, "tasa");
  const positivos = d.riesgo_retorno.filter((v) => v.retorno_acumulado_pct > 0).length;
  const tc = d.tipo_cambio, tc0 = tc[0]?.valor, tc1 = tc.at(-1)?.valor;
  return <div className="stack">
    <div className="grid g-kpi">
      <Kpi i={0} label="Retorno diario típico" color={T.cat[0]} ayuda="Mediana de todos los retornos diarios del periodo." pie={`la mitad de los días entre ${fsigno(p.p25)} % y ${fsigno(p.p75)} %`}>{fsigno(p.p50)} %</Kpi>
      <Kpi i={1} label="Peor 5 % de los días" color={T.neg} ayuda="Percentil 5: solo el 5 % de los retornos diarios fue menor." pie="percentil 5">{fsigno(p.p5)} %</Kpi>
      <Kpi i={2} label="Mejor 5 % de los días" color={T.pos} ayuda="Percentil 95: solo el 5 % de los retornos diarios fue mayor." pie="percentil 95">{fsigno(p.p95)} %</Kpi>
      <Kpi i={3} label="Cotizaciones con movimiento alto" color={CLASE.ALTO.color} pie={`|retorno| ≥ ${fnum(d.resumen.umbrales.alto, 1)} %`}>{fpct(d.resumen.tasa_movimientos_altos)}</Kpi>
    </div>
    <Tarjeta titulo="¿Cuánto se mueve un valor en un día?" sub={`distribución de ${fnum(dist.observaciones, 0)} retornos diarios · intervalos de ${fnum(dist.paso, 1)} %`} alto={300}
      lee={<>casi todos los días el precio cambia poco: <b>{fpct(porClase.BAJO / totClase)}</b> de las cotizaciones se movió menos de 1 % (azul) y solo <b>{fpct(porClase.ALTO / totClase)}</b> superó 2,5 % (rojo). Esos días rojos son los que el modelo intenta anticipar.</>}>
      <Leyenda items={Object.entries(CLASE).map(([k, c]) => [`${k} (${k === "BAJO" ? "< 1 %" : k === "MEDIO" ? "1–2,5 %" : "≥ 2,5 %"})`, c.color])} />
      <ResponsiveContainer height={240}><BarChart data={dist.bins} barCategoryGap={1} margin={{ top: 4, right: 8, left: 0, bottom: 0 }}>
        <CartesianGrid stroke={T.grid} vertical={false} />
        <XAxis dataKey="desde" tickFormatter={(v) => `${fnum(v, 0)} %`} interval={3} {...eje(T)} />
        <YAxis {...ejeY(T, fcorto, 44)} />
        <Tooltip cursor={cursor(T)} content={({ active, payload }) => {
          const b = payload?.[0]?.payload; if (!active || !b) return null;
          return <TooltipCaja titulo={`${fsigno(b.desde, 1)} % a ${fsigno(b.hasta, 1)} %`} filas={[["Días", fnum(b.n, 0)], ["Proporción", fpct(b.n / dist.observaciones)], ["Clase", b.clase]]} />;
        }} />
        <Bar dataKey="n" isAnimationActive={false} radius={[3, 3, 0, 0]}>{dist.bins.map((b, i) => <Cell key={i} fill={CLASE[b.clase].color} />)}</Bar>
      </BarChart></ResponsiveContainer>
      <p className="dim" style={{ marginTop: 6 }}>No se grafican {fnum(dist.sin_variacion, 0)} días sin variación (0 %, {fpct(dist.sin_variacion / dist.observaciones)}) ni los extremos:
        {" "}{fnum(dist.bajo_limite, 0)} bajo −{dist.limite} % y {fnum(dist.sobre_limite, 0)} sobre +{dist.limite} % (percentiles 1 y 99: {fsigno(p.p1, 1)} % y {fsigno(p.p99, 1)} %).</p>
    </Tarjeta>
    <div className="grid g2">
      {anios.length === 1 ? <Tarjeta titulo={`¿Cómo se repartieron los movimientos en ${anios[0].anio}?`} sub="cotizaciones por clase del modelo" alto={260}
        lee={<>de cada 10 cotizaciones, unas <b>{fnum(10 * anios[0].ALTO / Math.max(1, anios[0].BAJO + anios[0].MEDIO + anios[0].ALTO), 0)}</b> fueron movimientos ALTOS. Elige «Todo» en el periodo para comparar años.</>}>
        <BarraProporcion testid="clases-anio" partes={["BAJO", "MEDIO", "ALTO"].map((k) => ({ nombre: k === "BAJO" ? "BAJO · < 1 %" : k === "MEDIO" ? "MEDIO · 1–2,5 %" : "ALTO · ≥ 2,5 %", n: anios[0][k], color: CLASE[k].color }))} />
      </Tarjeta> : <Tarjeta titulo="¿Hubo años más agitados que otros?" sub="proporción de cotizaciones en cada clase del modelo" alto={260}
        lee={<>cuanto más rojo tiene la barra, más días de movimiento fuerte hubo ese año.</>}>
        <Leyenda items={Object.entries(CLASE).map(([k, c]) => [k, c.color])} />
        <ResponsiveContainer height={225}><BarChart data={anios} stackOffset="expand" margin={{ top: 4, right: 8, left: 0, bottom: 0 }}>
          <CartesianGrid stroke={T.grid} vertical={false} /><XAxis dataKey="anio" {...eje(T)} /><YAxis {...ejeY(T, (v) => `${Math.round(v * 100)} %`, 44)} />
          <Tooltip cursor={cursor(T)} content={({ active, payload }) => {
            const a = payload?.[0]?.payload; if (!active || !a) return null;
            const n = a.BAJO + a.MEDIO + a.ALTO;
            return <TooltipCaja titulo={a.anio} filas={["ALTO", "MEDIO", "BAJO"].map((k) => [k, `${fnum(a[k], 0)} (${fpct(a[k] / n)})`])} />;
          }} />
          {["BAJO", "MEDIO", "ALTO"].map((k) => <Bar key={k} dataKey={k} stackId="c" fill={CLASE[k].color} stroke={T.surface} strokeWidth={1} maxBarSize={90} isAnimationActive={false} />)}
        </BarChart></ResponsiveContainer>
      </Tarjeta>}
      <Tarjeta titulo="¿En qué meses hubo más sobresaltos?" sub={`% de cotizaciones con |retorno| ≥ ${fnum(d.resumen.umbrales.alto, 1)} %`} alto={260}
        lee={tAlta && tBaja && <>el mes más agitado fue <b>{fmes(tAlta.mes)}</b> ({fnum(tAlta.tasa, 1)} %) y el más tranquilo <b>{fmes(tBaja.mes)}</b> ({fnum(tBaja.tasa, 1)} %). La línea punteada es el promedio del periodo.</>}>
        <ResponsiveContainer><ComposedChart data={tasa} margin={{ top: 8, right: 8, left: 0, bottom: 0 }}>
          <CartesianGrid stroke={T.grid} vertical={false} /><XAxis dataKey="mes" tickFormatter={(m) => fmes(m, true)} minTickGap={24} {...eje(T)} />
          <YAxis {...ejeY(T, (v) => `${fnum(v, 0)} %`, 44)} domain={[0, "auto"]} />
          <ReferenceLine y={d.resumen.tasa_movimientos_altos * 100} stroke={T.muted} strokeDasharray="4 4" label={{ value: "periodo", fill: T.ink2, fontSize: 11, position: "insideTopRight" }} />
          <Tooltip cursor={{ stroke: T.muted, strokeDasharray: "3 3" }} content={({ active, payload }) => active && payload?.[0] ? <TooltipCaja titulo={fmes(payload[0].payload.mes)} filas={[["Movimientos altos", `${fnum(payload[0].payload.tasa, 1)} %`]]} /> : null} />
          <Line dataKey="tasa" stroke={CLASE.ALTO.color} strokeWidth={2} dot={false} activeDot={{ r: 5, stroke: T.surface, strokeWidth: 2 }} isAnimationActive={false} />
        </ComposedChart></ResponsiveContainer>
      </Tarjeta>
    </div>
    <Tarjeta titulo="¿Más riesgo trajo más ganancia?" sub={`cada punto es un valor con 20+ retornos · ${puntos.fuera} extremos fuera de escala`} alto={360}
      lee={<>más a la derecha = el precio se mueve más cada día; más arriba = ganó más en el periodo; punto grande = cotizó más días. <b>{positivos}</b> de {d.riesgo_retorno.length} valores terminaron en positivo: moverse mucho no garantiza ganar.</>}>
      <Leyenda items={monedas.map((m) => [MONEDAS[m], colorMoneda(m)])} />
      <ResponsiveContainer height={320}><ScatterChart margin={{ top: 8, right: 16, left: 0, bottom: 8 }}>
        <CartesianGrid stroke={T.grid} />
        <XAxis type="number" dataKey="volatilidad_diaria_pct" name="Volatilidad" tickFormatter={(v) => `${fnum(v, 0)} %`} {...eje(T)} />
        <YAxis type="number" dataKey="retorno_acumulado_pct" name="Retorno" {...ejeY(T, (v) => `${fnum(v, 0)} %`, 52)} />
        <ZAxis type="number" dataKey="dias_con_cotizacion" range={[30, 220]} />
        <ReferenceLine y={0} stroke={T.axis} />
        <Tooltip cursor={{ strokeDasharray: "3 3" }} content={({ active, payload }) => {
          const v = payload?.[0]?.payload; if (!active || !v) return null;
          return <TooltipCaja titulo={v.nemonico} filas={[v.razon_social && ["Emisor", v.razon_social], ["Volatilidad diaria", `${fnum(v.volatilidad_diaria_pct)} %`],
            ["Retorno acumulado", `${fsigno(v.retorno_acumulado_pct, 1)} %`], ["Días con cotización", v.dias_con_cotizacion], ["Moneda", MONEDAS[v.moneda] ?? v.moneda]]} />;
        }} />
        {monedas.map((m) => <Scatter key={m} data={puntos.dentro.filter((v) => v.moneda === m)} fill={colorMoneda(m)} fillOpacity={0.75} stroke={T.surface} strokeWidth={1} isAnimationActive={false} />)}
      </ScatterChart></ResponsiveContainer>
    </Tarjeta>
    {d.tipo_cambio.length > 1 && <Tarjeta titulo="¿Cómo se movió el dólar?" sub="tipo de cambio venta, soles por dólar · último dato de cada semana" alto={220}
      lee={tc0 && tc1 && <>pasó de S/ {fnum(tc0, 3)} a S/ {fnum(tc1, 3)} por dólar ({fsigno(100 * (tc1 / tc0 - 1), 1)} %). {tc1 < tc0 ? "El sol se fortaleció" : "El sol se debilitó"}: importa al comparar montos en dólares y soles.</>}>
      <ResponsiveContainer><ComposedChart data={d.tipo_cambio.map((x) => ({ ...x, t: ts(x.fecha) }))} margin={{ top: 8, right: 8, left: 0, bottom: 0 }}>
        <CartesianGrid stroke={T.grid} vertical={false} />
        <XAxis dataKey="t" type="number" scale="time" domain={["dataMin", "dataMax"]} tickFormatter={(t) => ffecha(t, { corta: true })} minTickGap={50} {...eje(T)} />
        <YAxis {...ejeY(T, (v) => fnum(v, 2), 48)} domain={["auto", "auto"]} />
        <Tooltip cursor={{ stroke: T.muted, strokeDasharray: "3 3" }} content={({ active, payload }) => active && payload?.[0] ? <TooltipCaja titulo={ffecha(payload[0].payload.fecha)} filas={[["S/ por US$", fnum(payload[0].payload.valor, 3)]]} /> : null} />
        <Line dataKey="valor" stroke={T.cat[6]} strokeWidth={2} dot={false} activeDot={{ r: 5, stroke: T.surface, strokeWidth: 2 }} isAnimationActive={false} />
      </ComposedChart></ResponsiveContainer>
    </Tarjeta>}
  </div>;
}

// ------------------------------------------------------------------ SAB

function Sab({ d }) {
  const T = useT();
  const r = d.resumen;
  const barras = [...d.top.map((s) => ({ nombre: s.nombre, participacion: s.participacion * 100, monto: s.monto_total })),
    d.otras.sab ? { nombre: `Otras ${d.otras.sab} SAB`, participacion: d.otras.participacion * 100, monto: d.otras.monto_total, otras: true } : null].filter(Boolean);
  const noVerificada = (d.cobertura.COMPLETA ?? 0) < r.dias;
  const picoSab = maxPor(d.mensual, "monto_total");
  const activas = d.mensual.map((m) => m.sab_activas).filter((x) => x != null);
  return <div className="stack">
    {noVerificada && <Aviso tipo="warn" titulo="Cobertura SAB no verificada">
      Gold marca la cobertura como {Object.entries(d.cobertura).map(([k, v]) => `${k} en ${v} días`).join(", ")}. Las participaciones salen de los montos
      reportados; el HHI del periodo es orientativo y el HHI diario validado no está disponible.</Aviso>}
    <div className="grid g-kpi">
      <Kpi i={0} label="SAB activas" color={T.cat[0]} pie={`${fnum(r.dias, 0)} días con reporte`}>{r.sab}</Kpi>
      <Kpi i={1} label="Monto total reportado" color={T.cat[2]} pie="compras + ventas, moneda de la fuente">{fcorto(r.monto_total)}</Kpi>
      <Kpi i={2} label="Peso de las 3 mayores" color={T.cat[6]} pie={d.top.slice(0, 3).map((s) => s.nombre.replace(/ SAB.*$/i, "")).join(" · ")}>{fpct(r.participacion_top3)}</Kpi>
      <Kpi i={3} label="HHI del periodo" color={T.cat[1]} ayuda="Suma de participaciones al cuadrado × 10 000 con los montos acumulados del periodo. 10 000 = una sola SAB."
        pie={r.hhi_periodo < 1500 ? "poco concentrado (< 1 500)" : r.hhi_periodo < 2500 ? "moderadamente concentrado" : "muy concentrado (> 2 500)"}>{fnum(r.hhi_periodo, 0)}</Kpi>
    </div>
    <div className="grid g2">
      <Tarjeta titulo="¿Quién mueve más dinero?" sub="% del monto total reportado en el periodo" alto={Math.max(300, barras.length * 30)}
        lee={d.top[0] && <><b>{d.top[0].nombre}</b> lidera con {fpct(d.top[0].participacion)}; las 3 mayores suman {fpct(r.participacion_top3)}. Con un HHI de {fnum(r.hhi_periodo, 0)} el mercado está {r.hhi_periodo < 1500 ? "poco concentrado" : r.hhi_periodo < 2500 ? "moderadamente concentrado" : "muy concentrado"}.</>}>
        <ResponsiveContainer><BarChart data={barras} layout="vertical" margin={{ top: 4, right: 40, left: 0, bottom: 0 }}>
          <CartesianGrid stroke={T.grid} horizontal={false} />
          <XAxis type="number" tickFormatter={(v) => `${fnum(v, 0)} %`} {...eje(T)} />
          <YAxis type="category" dataKey="nombre" width={170} tickLine={false} axisLine={false} tick={{ fill: T.ink2, fontSize: 11 }} />
          <Tooltip cursor={cursor(T)} content={({ active, payload }) => active && payload?.[0] ? <TooltipCaja titulo={payload[0].payload.nombre}
            filas={[["Participación", `${fnum(payload[0].payload.participacion, 1)} %`], ["Monto", fnum(payload[0].payload.monto, 0)]]} /> : null} />
          <Bar dataKey="participacion" radius={[0, 4, 4, 0]} maxBarSize={18} isAnimationActive={false}
            label={{ position: "right", fill: T.ink2, fontSize: 11, formatter: (v) => `${fnum(v, 1)} %` }}>
            {barras.map((b, i) => <Cell key={i} fill={b.otras ? T.mid : T.cat[0]} />)}</Bar>
        </BarChart></ResponsiveContainer>
      </Tarjeta>
      <div className="stack">
        <Tarjeta titulo="¿Cuánto intermediaron cada mes?" sub="compras + ventas de todas las SAB" alto={170}
          lee={picoSab && <>el mes de mayor actividad fue <b>{fmes(picoSab.mes)}</b> ({fcorto(picoSab.monto_total)}).</>}>
          <ResponsiveContainer><BarChart data={d.mensual} margin={{ top: 8, right: 8, left: 0, bottom: 0 }}>
            <CartesianGrid stroke={T.grid} vertical={false} /><XAxis dataKey="mes" tickFormatter={(m) => fmes(m, true)} minTickGap={24} {...eje(T)} />
            <YAxis {...ejeY(T, fcorto)} />
            <Tooltip cursor={cursor(T)} content={({ active, payload }) => active && payload?.[0] ? <TooltipCaja titulo={fmes(payload[0].payload.mes)}
              filas={[["Monto", fnum(payload[0].payload.monto_total, 0)], ["SAB activas", payload[0].payload.sab_activas]]} /> : null} />
            <Bar dataKey="monto_total" fill={T.cat[2]} radius={[4, 4, 0, 0]} maxBarSize={18} isAnimationActive={false} />
          </BarChart></ResponsiveContainer>
        </Tarjeta>
        <Tarjeta titulo="¿Cuántas SAB operaron?" sub="SAB con reporte en el mes" alto={110}
          lee={activas.length > 0 && <>entre <b>{Math.min(...activas)}</b> y <b>{Math.max(...activas)}</b> SAB cada mes: el número casi no cambia.</>}>
          <ResponsiveContainer><ComposedChart data={d.mensual} margin={{ top: 8, right: 8, left: 0, bottom: 0 }}>
            <CartesianGrid stroke={T.grid} vertical={false} /><XAxis dataKey="mes" tickFormatter={(m) => fmes(m, true)} minTickGap={24} {...eje(T)} />
            <YAxis {...ejeY(T, (v) => fnum(v, 0), 32)} domain={[0, "auto"]} allowDecimals={false} />
            <Tooltip content={({ active, payload }) => active && payload?.[0] ? <TooltipCaja titulo={fmes(payload[0].payload.mes)} filas={[["SAB activas", payload[0].payload.sab_activas]]} /> : null} />
            <Line dataKey="sab_activas" type="stepAfter" stroke={T.cat[6]} strokeWidth={2} dot={false} isAnimationActive={false} />
          </ComposedChart></ResponsiveContainer>
        </Tarjeta>
      </div>
    </div>
    <CompararSab d={d} />
    <Panel titulo="Detalle de las mayores SAB" sub="compras, ventas y saldo neto en el periodo">
      <Tabla testid="tabla-sab" filas={d.top} cols={[
        ["SAB", (s) => <b>{s.nombre}</b>], ["Participación", (s) => fpct(s.participacion), true], ["Compras", (s) => fcorto(s.compras), true],
        ["Ventas", (s) => fcorto(s.ventas), true], ["Saldo neto", (s) => `${s.saldo_neto >= 0 ? "+" : "−"}${fcorto(Math.abs(s.saldo_neto))}`, true],
        ["Días activos", (s) => s.dias_activos, true]]} />
    </Panel>
  </div>;
}

function Chips({ opciones, elegidos, onChange, max = 4, color }) {
  return <div className="row" style={{ gap: 6, flexWrap: "wrap" }}>
    {opciones.map((o, i) => {
      const activo = elegidos.includes(o.id);
      return <button key={o.id} className="chip-sel" aria-pressed={activo} disabled={!activo && elegidos.length >= max}
        onClick={() => onChange(activo ? elegidos.filter((x) => x !== o.id) : [...elegidos, o.id])}
        style={activo ? { borderColor: color(o, i), color: "var(--ink)" } : undefined}>
        <span className="dot" style={{ background: activo ? color(o, i) : "var(--line)" }} />{o.nombre}</button>;
    })}
  </div>;
}

function CompararSab({ d }) {
  const T = useT();
  const sabs = d.por_sab ?? [];
  const [sel, setSel] = useState(() => sabs.slice(0, 3).map((s) => s.codigo_sab));
  const [medida, setMedida] = useState("participacion");
  // El color sigue a la SAB (su posición en el ranking del periodo), no al orden de selección.
  const color = (codigo) => T.cat[Math.max(0, sabs.findIndex((s) => s.codigo_sab === codigo)) % T.cat.length];
  const meses = [...new Set(sabs.flatMap((s) => s.serie.map((x) => x.mes)))].sort();
  const datos = meses.map((mes) => Object.fromEntries([["mes", mes], ...sabs.filter((s) => sel.includes(s.codigo_sab)).map((s) => {
    const p = s.serie.find((x) => x.mes === mes);
    return [s.codigo_sab, p ? (medida === "participacion" ? (p.participacion ?? null) * 100 : p.monto) : null];
  })]));
  if (!sabs.length) return null;
  return <Panel titulo="Comparar SAB" sub={medida === "participacion" ? "participación mensual en el monto total reportado (%)" : "monto mensual reportado"}
    derecha={<div className="selector-grafico" role="group" aria-label="Medida">
      <button aria-pressed={medida === "participacion"} onClick={() => setMedida("participacion")}>Participación</button>
      <button aria-pressed={medida === "monto"} onClick={() => setMedida("monto")}>Monto</button></div>}>
    <Chips opciones={sabs.map((s) => ({ id: s.codigo_sab, nombre: s.nombre }))} elegidos={sel} onChange={setSel} max={4} color={(o) => color(o.id)} />
    <div style={{ height: 260, marginTop: 10 }} data-testid="comparar-sab">
      <ResponsiveContainer><ComposedChart data={datos} margin={{ top: 8, right: 12, left: 0, bottom: 0 }}>
        <CartesianGrid stroke={T.grid} vertical={false} /><XAxis dataKey="mes" tickFormatter={(m) => fmes(m, true)} minTickGap={24} {...eje(T)} />
        <YAxis {...ejeY(T, medida === "participacion" ? (v) => `${fnum(v, 0)} %` : fcorto)} domain={[0, "auto"]} />
        <Tooltip cursor={{ stroke: T.muted, strokeDasharray: "3 3" }} content={({ active, payload, label }) => active && payload?.length ? <TooltipCaja titulo={fmes(label)}
          filas={payload.map((p) => [sabs.find((s) => s.codigo_sab === p.dataKey)?.nombre ?? p.dataKey,
            p.value == null ? "—" : medida === "participacion" ? `${fnum(p.value, 1)} %` : fnum(p.value, 0)])} /> : null} />
        {sel.map((c) => <Line key={c} dataKey={c} name={sabs.find((s) => s.codigo_sab === c)?.nombre} stroke={color(c)} strokeWidth={2} dot={false}
          activeDot={{ r: 5, stroke: T.surface, strokeWidth: 2 }} connectNulls={false} isAnimationActive={false} />)}
      </ComposedChart></ResponsiveContainer>
    </div>
  </Panel>;
}

const METRICAS_EMPRESA = {
  total_ingreso: ["Ingresos", fcorto, true], utilidad_neta: ["Utilidad neta", fcorto, true], activo_total: ["Activo total", fcorto, true],
  roe_aproximado_pct: ["ROE aproximado", (v) => `${fnum(v, 1)} %`, false], margen_neto_pct: ["Margen neto", (v) => `${fnum(v, 1)} %`, false],
  endeudamiento_pct: ["Endeudamiento", (v) => `${fnum(v, 1)} %`, false],
};

function EvolucionEmpresas({ d }) {
  const T = useT();
  const cat = d.catalogo ?? [];
  const iniciales = (d.top_ingresos ?? []).slice(0, 2).map((e) => cat.find((c) => c.nombre === e.nombre_empresa)?.clave).filter(Boolean);
  const [slots, setSlots] = useState(() => Object.fromEntries(iniciales.map((c, i) => [c, i])));
  const sel = Object.keys(slots);
  const setSel = (lista) => setSlots((s) => {
    const nuevo = Object.fromEntries(Object.entries(s).filter(([c]) => lista.includes(c)));
    for (const c of lista) if (!(c in nuevo)) nuevo[c] = [0, 1, 2, 3].find((i) => !Object.values(nuevo).includes(i));
    return nuevo;
  });
  const [buscar, setBuscar] = useState("");
  const [metrica, setMetrica] = useState("total_ingreso");
  const { data, error } = useApi("analitica/empresas/serie", { empresas: sel.join(",") }, { activo: sel.length > 0 });
  const color = (clave) => T.cat[(slots[clave] ?? 0) % T.cat.length];     // el color sigue a la empresa, no a su posición
  const [nombre, fmt, monetaria] = METRICAS_EMPRESA[metrica];
  const encontradas = buscar.length >= 2 ? cat.filter((c) => c.nombre.toLowerCase().includes(buscar.toLowerCase()) && !sel.includes(c.clave)).slice(0, 8) : [];
  const fechas = [...new Set((data?.empresas ?? []).flatMap((e) => e.serie.map((p) => p.fecha_fin_trimestre)))].sort();
  const datos = fechas.map((f) => Object.fromEntries([["t", ts(f)], ["fecha", f], ...(data?.empresas ?? []).map((e) => {
    const p = e.serie.filter((x) => x.fecha_fin_trimestre === f);
    return [e.clave, p.length === 1 ? p[0][metrica] : null];      // trimestres duplicados no se grafican
  })]));
  return <Panel titulo="Evolución por empresa" sub="informes trimestrales aptos · acumulados del ejercicio, sin anualizar"
    derecha={<div className="selector-grafico" role="group" aria-label="Indicador">
      {Object.entries(METRICAS_EMPRESA).map(([k, [n]]) => <button key={k} aria-pressed={metrica === k} onClick={() => setMetrica(k)}>{n}</button>)}</div>}>
    <div className="row" style={{ alignItems: "flex-end", gap: 10, flexWrap: "wrap" }}>
      {sel.map((c) => <span key={c} className="chip-sel" aria-pressed="true" style={{ borderColor: color(c) }}>
        <span className="dot" style={{ background: color(c) }} />{cat.find((x) => x.clave === c)?.nombre ?? c}
        <button className="linkbtn" aria-label="Quitar" onClick={() => setSel(sel.filter((x) => x !== c))} style={{ marginLeft: 6 }}>×</button></span>)}
      {sel.length < 3 && <label className="field" style={{ minWidth: 240 }}><span>Agregar empresa</span>
        <input className="input" value={buscar} onChange={(e) => setBuscar(e.target.value)} placeholder="Escribe parte del nombre" data-testid="buscar-empresa" /></label>}
    </div>
    {encontradas.length > 0 && <div className="row" style={{ gap: 6, flexWrap: "wrap", marginTop: 6 }}>
      {encontradas.map((c) => <button key={c.clave} className="chip-sel" onClick={() => { setSel([...sel, c.clave]); setBuscar(""); }}>{c.nombre}</button>)}</div>}
    {error && <Aviso error={error} />}
    {data?.mezcla_monedas && monetaria && <Aviso tipo="warn" titulo="Monedas distintas">Estas empresas informan en {data.monedas.join(" y ")}: los montos no son comparables sin conversión.</Aviso>}
    {sel.length > 0 && data?.disponible && <div style={{ height: 280, marginTop: 10 }} data-testid="evolucion-empresas">
      <ResponsiveContainer><ComposedChart data={datos} margin={{ top: 8, right: 12, left: 0, bottom: 0 }}>
        <CartesianGrid stroke={T.grid} vertical={false} />
        <XAxis dataKey="t" type="number" scale="time" domain={["dataMin", "dataMax"]} tickFormatter={(t) => ffecha(t, { corta: false }).slice(3)} minTickGap={40} {...eje(T)} />
        <YAxis {...ejeY(T, fmt, 60)} />
        {!monetaria && <ReferenceLine y={0} stroke={T.axis} />}
        <Tooltip cursor={{ stroke: T.muted, strokeDasharray: "3 3" }} content={({ active, payload }) => {
          const p = payload?.[0]?.payload; if (!active || !p) return null;
          return <TooltipCaja titulo={`Trimestre al ${ffecha(p.fecha)}`} filas={(data?.empresas ?? []).map((e) => [e.nombre, p[e.clave] == null ? "—" : fmt(p[e.clave])])} />;
        }} />
        {(data?.empresas ?? []).map((e) => <Line key={e.clave} dataKey={e.clave} name={e.nombre} stroke={color(e.clave)} strokeWidth={2}
          dot={{ r: 2.5, fill: color(e.clave), stroke: T.surface }} connectNulls isAnimationActive={false} />)}
      </ComposedChart></ResponsiveContainer>
    </div>}
    {!sel.length && <p className="dim">Agrega hasta 3 empresas para comparar su {nombre.toLowerCase()} trimestre a trimestre.</p>}
  </Panel>;
}

// ------------------------------------------------------------------ Empresas

function Empresas({ d }) {
  const T = useT();
  const r = d.resumen;
  const q = (c, suf = " %") => (c ? `${fnum(c.mediana, 1)}${suf}` : "—");
  const rango = (c) => (c ? `la mitad entre ${fnum(c.p25, 1)} % y ${fnum(c.p75, 1)} %` : "sin datos");
  const sectores = d.sectores.filter((s) => s.sector !== "Sin dato").slice(0, 10);
  const anios = d.por_anio.map((a) => ({ ...a, anio: String(a.anio) }));
  const ultAnio = anios.at(-1);
  const sobre100 = d.endeudamiento.filter((b) => b.desde >= 100).reduce((a, b) => a + b.n, 0);
  const roeNeg = d.dispersion.filter((e) => e.roe_aproximado_pct < 0).length;
  return <div className="stack">
    <div className="grid g-kpi">
      <Kpi i={0} label="Empresas con informe apto" color={T.cat[0]} pie={`${fnum(r.informes, 0)} informes trimestrales · hasta ${r.periodo_max ?? "—"}`}>{r.empresas}</Kpi>
      <Kpi i={1} label="Empresas con utilidad" color={T.pos} pie={`${r.con_perdida} con pérdida`}>{fpct(r.con_utilidad / Math.max(1, r.con_utilidad + r.con_perdida))}</Kpi>
      <Kpi i={2} label="Endeudamiento mediano" color={T.cat[1]} ayuda="Pasivo ÷ activo. Mediana entre empresas (no promedio)." pie={rango(r.endeudamiento)}>{q(r.endeudamiento)}</Kpi>
      <Kpi i={3} label="ROE mediano" color={T.cat[6]} ayuda="Utilidad ÷ patrimonio, según el informe trimestral (acumulado del ejercicio)." pie={rango(r.roe)}>{q(r.roe)}</Kpi>
    </div>
    <div className="grid g2">
      <Tarjeta titulo="¿Cuántas empresas ganan dinero?" sub="último trimestre informado de cada año" alto={260}
        lee={ultAnio && <>en {ultAnio.anio}, <b>{fpct(ultAnio.con_utilidad / Math.max(1, ultAnio.con_utilidad + ultAnio.con_perdida))}</b> de las empresas reportó utilidad ({ultAnio.con_utilidad} de {ultAnio.con_utilidad + ultAnio.con_perdida}). La parte roja son las que tuvieron pérdida.</>}>
        <Leyenda items={[["Con utilidad", T.pos], ["Con pérdida", T.neg]]} />
        <ResponsiveContainer height={225}><BarChart data={anios} margin={{ top: 4, right: 8, left: 0, bottom: 0 }}>
          <CartesianGrid stroke={T.grid} vertical={false} /><XAxis dataKey="anio" {...eje(T)} /><YAxis {...ejeY(T, (v) => fnum(v, 0), 40)} allowDecimals={false} />
          <Tooltip cursor={cursor(T)} content={({ active, payload }) => {
            const a = payload?.[0]?.payload; if (!active || !a) return null;
            return <TooltipCaja titulo={a.anio} filas={[["Con utilidad", a.con_utilidad], ["Con pérdida", a.con_perdida], ["Empresas", a.empresas]]} />;
          }} />
          <Bar dataKey="con_utilidad" stackId="u" fill={T.pos} maxBarSize={44} stroke={T.surface} strokeWidth={1} isAnimationActive={false} />
          <Bar dataKey="con_perdida" stackId="u" fill={T.neg} radius={[4, 4, 0, 0]} maxBarSize={44} stroke={T.surface} strokeWidth={1} isAnimationActive={false} />
        </BarChart></ResponsiveContainer>
      </Tarjeta>
      <Tarjeta titulo="¿Qué tan endeudadas están?" sub="empresas por tramo de endeudamiento (pasivo ÷ activo, %)" alto={260}
        lee={<>la empresa típica debe el <b>{q(r.endeudamiento)}</b> de lo que tiene. {sobre100 > 0 ? <><b>{sobre100}</b> deben más de lo que poseen (tramo ≥ 100), una señal de alerta financiera.</> : "Ninguna debe más de lo que posee."}</>}>
        <ResponsiveContainer><BarChart data={d.endeudamiento.map((b) => ({ ...b, tramo: b.hasta == null ? `≥ ${b.desde}` : `${b.desde}–${b.hasta}` }))} margin={{ top: 8, right: 8, left: 0, bottom: 0 }}>
          <CartesianGrid stroke={T.grid} vertical={false} /><XAxis dataKey="tramo" {...eje(T)} interval={0} tick={{ fill: T.ink2, fontSize: 10 }} />
          <YAxis {...ejeY(T, (v) => fnum(v, 0), 32)} allowDecimals={false} />
          <Tooltip cursor={cursor(T)} content={({ active, payload }) => active && payload?.[0] ? <TooltipCaja titulo={`Endeudamiento ${payload[0].payload.tramo} %`} filas={[["Empresas", payload[0].payload.n]]} /> : null} />
          <Bar dataKey="n" fill={T.cat[1]} radius={[4, 4, 0, 0]} isAnimationActive={false} />
        </BarChart></ResponsiveContainer>
      </Tarjeta>
    </div>
    {sectores.length > 0 && <div className="grid g2">
      <Tarjeta titulo="¿De qué sectores son?" sub="sector según la SMV · último informe" alto={Math.max(260, sectores.length * 28)}
        lee={sectores[0] && <><b>{sectores[0].sector.toLowerCase()}</b> es el sector con más empresas ({sectores[0].empresas}). Pasa el mouse para ver su deuda y rentabilidad típicas.</>}>
        <ResponsiveContainer><BarChart data={sectores} layout="vertical" margin={{ top: 4, right: 30, left: 0, bottom: 0 }}>
          <CartesianGrid stroke={T.grid} horizontal={false} /><XAxis type="number" allowDecimals={false} {...eje(T)} />
          <YAxis type="category" dataKey="sector" width={150} tickLine={false} axisLine={false} tick={{ fill: T.ink2, fontSize: 11 }} />
          <Tooltip cursor={cursor(T)} content={({ active, payload }) => {
            const s = payload?.[0]?.payload; if (!active || !s) return null;
            return <TooltipCaja titulo={s.sector} filas={[["Empresas", s.empresas], ["Endeudamiento mediano", q(s.endeudamiento)], ["ROE mediano", q(s.roe)], ["Margen neto mediano", q(s.margen)]]} />;
          }} />
          <Bar dataKey="empresas" fill={T.cat[0]} radius={[0, 4, 4, 0]} maxBarSize={18} isAnimationActive={false} label={{ position: "right", fill: T.ink2, fontSize: 11 }} />
        </BarChart></ResponsiveContainer>
      </Tarjeta>
      <Tarjeta titulo="¿Más deuda, más rentabilidad?" sub="cada punto es una empresa · tamaño = activo total" alto={Math.max(260, sectores.length * 28)}
        lee={<>arriba a la izquierda = rentable y con poca deuda; abajo = con pérdidas (<b>{roeNeg}</b> empresas con ROE negativo).</>}>
        <ResponsiveContainer><ScatterChart margin={{ top: 8, right: 16, left: 0, bottom: 8 }}>
          <CartesianGrid stroke={T.grid} />
          <XAxis type="number" dataKey="endeudamiento_pct" name="Endeudamiento" tickFormatter={(v) => `${fnum(v, 0)} %`} {...eje(T)} domain={[0, "auto"]} />
          <YAxis type="number" dataKey="roe_aproximado_pct" name="ROE" {...ejeY(T, (v) => `${fnum(v, 0)} %`, 44)} />
          <ZAxis type="number" dataKey="activo_total" range={[25, 260]} />
          <ReferenceLine y={0} stroke={T.axis} />
          <Tooltip cursor={{ strokeDasharray: "3 3" }} content={({ active, payload }) => {
            const e = payload?.[0]?.payload; if (!active || !e) return null;
            return <TooltipCaja titulo={e.nombre_empresa} filas={[["Sector", e.tipo_sector], ["Endeudamiento", `${fnum(e.endeudamiento_pct, 1)} %`], ["ROE", `${fsigno(e.roe_aproximado_pct, 1)} %`]]} />;
          }} />
          <Scatter data={d.dispersion} fill={T.cat[0]} fillOpacity={0.7} stroke={T.surface} strokeWidth={1} isAnimationActive={false} />
        </ScatterChart></ResponsiveContainer>
      </Tarjeta>
    </div>}
    <EvolucionEmpresas d={d} />
    <Panel titulo="Mayores ingresos" sub={`último informe · ${r.moneda_principal ?? ""} · cifras en la unidad del informe`}>
      <Tabla testid="tabla-ingresos" filas={d.top_ingresos} cols={[
        ["Empresa", (e) => <b className="trunc" title={e.nombre_empresa}>{e.nombre_empresa}</b>], ["Sector", (e) => <span className="dim">{e.tipo_sector}</span>], ["Periodo", (e) => e.periodo],
        ["Ingresos", (e) => fcorto(e.total_ingreso), true], ["Utilidad neta", (e) => fcorto(e.utilidad_neta), true],
        ["Margen neto", (e) => (e.margen_neto_pct == null ? "—" : `${fnum(e.margen_neto_pct, 1)} %`), true],
        ["Endeudamiento", (e) => (e.endeudamiento_pct == null ? "—" : `${fnum(e.endeudamiento_pct, 1)} %`), true]]} />
    </Panel>
  </div>;
}

// ------------------------------------------------------------------ vista

export default function Analitica({ rev }) {
  const [seccion, setSeccion] = useState(() => {
    const s = typeof window !== "undefined" ? new URLSearchParams(window.location.search).get("seccion") : null;
    return SECCIONES.some((x) => x.id === s) ? s : "mercado";
  });
  const rango = useApi("indicadores/mercado", { dias: 1 }, { version: rev });
  const max = rango.data?.periodo?.gold_max, min = rango.data?.periodo?.gold_min;
  const anios = max && min ? Array.from({ length: Number(max.slice(0, 4)) - Number(min.slice(0, 4)) + 1 }, (_, i) => String(Number(max.slice(0, 4)) - i)) : [];
  const [periodo, setPeriodo] = useState(null);
  const defecto = rango.data?.periodo?.anio_defecto ? String(rango.data.periodo.anio_defecto) : anios[0];
  const elegido = periodo ?? defecto ?? "todo";
  const params = elegido === "todo" ? {} : { desde: `${elegido}-01-01`, hasta: `${elegido}-12-31` };
  const tema = seccion === "riesgo" ? "mercado" : seccion;
  const listo = !!max || !!rango.error;
  const { data, error, cargando } = useApi(`analitica/${tema}`, params, { activo: listo, version: rev });

  return <div className="stack">
    <Intro icono={IconoLinea} pregunta="Analítica de la Bolsa de Valores de Lima"
      respuesta="Qué tan activo y riesgoso fue el mercado, quién intermedia y cómo están las empresas emisoras, según las cotizaciones y los informes del periodo elegido."
      como={["Elige un año o todo el historial. Pasa el mouse sobre los gráficos para ver el detalle.",
        "Las tasas salen de conteos y los montos se suman solo dentro de una misma moneda.",
        "Las clases BAJO, MEDIO y ALTO usan los mismos umbrales que el modelo de riesgo (1 % y 2,5 %)."]} />
    <div className="row" style={{ alignItems: "flex-end" }}>
      <nav className="selector-grafico" role="tablist" aria-label="Secciones de analítica">
        {SECCIONES.map((s) => { const I = s.icono; return <button key={s.id} role="tab" aria-pressed={seccion === s.id} aria-selected={seccion === s.id} onClick={() => setSeccion(s.id)}><I size={14} /> {s.nombre}</button>; })}
      </nav>
      <div className="spacer" />
      <Select label={seccion === "empresas" ? "Informes hasta" : "Periodo"} value={elegido} onChange={setPeriodo} options={[...anios, "todo"]} testid="anio"
        format={(a) => (a === "todo" ? (seccion === "empresas" ? "Último disponible" : anios.length ? `Todo (${anios.at(-1)}–${anios[0]})` : "Todo el historial") : a)} style={{ minWidth: 170 }} />
      {cargando && <span className="chip">CALCULANDO…</span>}
    </div>
    <div className="contexto-analitica"><p className="seccion-guia" data-testid="guia-seccion">{SECCIONES.find((s) => s.id === seccion)?.guia}</p>
      {data && !cargando && <small>{data.fuente === "bigquery" ? "BigQuery · Gold" : "Gold local"}
        {data.resumen?.desde && <> · {ffecha(data.resumen.desde)} – {ffecha(data.resumen.hasta)}</>}
        {data.resumen?.fecha_max && <> · Último informe al {ffecha(data.resumen.fecha_max)}</>}
      </small>}
    </div>
    {error && <Aviso error={error} />}
    {rango.error && <Aviso tipo="warn" titulo="Selector de año sin datos">Consulta disponible para todo el historial.</Aviso>}
    {!data && !error && <><div className="grid g-kpi">{[0, 1, 2, 3].map((i) => <Skeleton key={i} h={100} />)}</div><Skeleton h={320} /></>}
    {data && !data.disponible && <Aviso tipo="info" titulo="Sin datos">{data.mensaje}</Aviso>}
    {!cargando && data?.disponible && (
      <motion.div key={`${seccion}-${elegido}`} initial={{ opacity: 0, y: 6 }} animate={{ opacity: 1, y: 0 }} transition={{ duration: 0.25 }}>
        {seccion === "mercado" && data.tema === "mercado" && <Mercado d={data} />}
        {seccion === "riesgo" && data.tema === "mercado" && <Riesgo d={data} />}
        {seccion === "sab" && data.tema === "sab" && <Sab d={data} />}
        {seccion === "empresas" && data.tema === "empresas" && <Empresas d={data} />}
      </motion.div>
    )}

  </div>;
}
