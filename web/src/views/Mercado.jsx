import { useMemo, useState } from "react";
import { motion, useReducedMotion } from "motion/react";
import { Activity, ArrowDownRight, ArrowUpRight, GitCompareArrows, Waves } from "lucide-react";
import {
  Area, Bar, CartesianGrid, ComposedChart, Line, ReferenceLine, ResponsiveContainer, Tooltip, XAxis, YAxis,
} from "recharts";
import { runsGuardados, useApi } from "../api";
import { ffecha, fnum, fsigno, ts } from "../format";
import { useT } from "../theme";
import { Aviso, DateField, Intro, Kpi, Lectura, Panel, Select, Skeleton, TooltipCaja } from "../components/ui";

// Vista de valor de negocio: indicadores Gold (mercado_valor_diario + actividad_sab_diaria) servidos
// por GET /api/indicadores/mercado. No requiere modelo ML. Los cálculos viven en el backend.

const PERIODOS = [30, 90, 180, 365];
const INDICADORES = ["Precio", "Rango", "Retorno", "Volatilidad"];
const MONEDAS_FILTRO = { "": "Todas las monedas", SOLES: "Soles (PEN)", DOLARES: "Dólares (USD)", SIN_MONEDA: "Sin moneda informada" };
const MONEDA = { SIN_MONEDA: "Sin moneda informada" };
const MIN_DIAS = 10;

const cursor = (T) => ({ stroke: T.muted, strokeWidth: 1, strokeDasharray: "3 3" });

function Grafico({ T, filas, indicador, moneda }) {
  const datos = filas.map((f) => ({ ...f, t: ts(f.fecha) }));
  const ejeX = <XAxis dataKey="t" type="number" scale="time" domain={["dataMin", "dataMax"]} tickLine={false}
    axisLine={{ stroke: T.axis }} tickFormatter={(t) => ffecha(t, { corta: true })} minTickGap={40} />;
  const tip = (campo, etiqueta, fmt) => (
    <Tooltip cursor={cursor(T)} content={({ active, payload }) => {
      const p = payload?.[0]?.payload;
      if (!active || !p) return null;
      return <TooltipCaja titulo={ffecha(p.fecha, { larga: true })} filas={[[etiqueta, fmt(p[campo])],
        indicador !== "Precio" && ["Cierre", `${fnum(p.precio_cierre)} ${moneda}`]]} />;
    }} />
  );
  return (
    <ResponsiveContainer width="100%" height={290}>
      <ComposedChart data={datos} margin={{ top: 8, right: 14, left: 0, bottom: 0 }}>
        <CartesianGrid stroke={T.grid} vertical={false} />
        {ejeX}
        {indicador === "Precio" && <>
          <defs><linearGradient id="relleno-mercado" x1="0" x2="0" y1="0" y2="1">
            <stop offset="0%" stopColor={T.price} stopOpacity={0.32} /><stop offset="100%" stopColor={T.price} stopOpacity={0.02} />
          </linearGradient></defs>
          <YAxis width={64} domain={["auto", "auto"]} tickFormatter={(v) => fnum(v, 2)} tickLine={false} axisLine={false} />
          {tip("precio_cierre", `Cierre (${moneda})`, (v) => fnum(v))}
          <Area dataKey="precio_cierre" name="Precio de cierre" stroke={T.price} strokeWidth={2} fill="url(#relleno-mercado)"
            connectNulls={false} dot={false} activeDot={{ r: 5, stroke: T.surface, strokeWidth: 2 }} isAnimationActive={false} />
        </>}
        {indicador === "Rango" && <>
          <YAxis width={64} domain={["auto", "auto"]} tickFormatter={(v) => fnum(v, 2)} tickLine={false} axisLine={false} />
          <Tooltip cursor={cursor(T)} content={({ active, payload }) => {
            const p = payload?.[0]?.payload;
            if (!active || !p) return null;
            return <TooltipCaja titulo={ffecha(p.fecha, { larga: true })} filas={[["Apertura", fnum(p.precio_apertura)], ["Máximo", fnum(p.precio_maximo)],
              ["Mínimo", fnum(p.precio_minimo)], ["Cierre", fnum(p.precio_cierre)], ["Cierre anterior", fnum(p.precio_anterior)],
              ["Variación", p.variacion_precio == null ? "—" : fsigno(p.variacion_precio)], ["Rango intradía", p.rango_intradia_pct == null ? "—" : `${fnum(p.rango_intradia_pct)} %`]]} />;
          }} />
          <Bar dataKey={(d) => (d.precio_minimo != null && d.precio_maximo != null ? [d.precio_minimo, d.precio_maximo] : null)} name="Mínimo–máximo"
            fill={T.barMuted} stroke={T.muted} strokeWidth={1} maxBarSize={8} isAnimationActive={false} />
          <Line dataKey="precio_cierre" name="Cierre" stroke={T.price} strokeWidth={2} dot={{ r: 2.5, fill: T.price, stroke: T.surface }} isAnimationActive={false} />
          <Line dataKey="precio_apertura" name="Apertura" stroke="none" dot={{ r: 3, fill: T.surface, stroke: T.line2, strokeWidth: 1.5 }} isAnimationActive={false} />
        </>}
        {indicador === "Retorno" && <>
          <YAxis width={64} tickFormatter={(v) => `${fnum(v, 1)} %`} tickLine={false} axisLine={false} />
          <ReferenceLine y={0} stroke={T.axis} />
          {tip("retorno_diario_pct", "Retorno del día", (v) => (v == null ? "—" : `${fsigno(v)} %`))}
          <Bar dataKey="retorno_diario_pct" name="Retorno diario" fill={T.price} radius={[3, 3, 0, 0]} maxBarSize={10} isAnimationActive={false} />
        </>}
        {indicador === "Volatilidad" && <>
          <YAxis width={64} tickFormatter={(v) => `${fnum(v, 1)} %`} tickLine={false} axisLine={false} />
          {tip("volatilidad_20d_pct", "Volatilidad 20 d", (v) => (v == null ? "—" : `${fnum(v)} %`))}
          <Line dataKey="volatilidad_20d_pct" name="Volatilidad 20 días" stroke={T.vol} strokeWidth={2} dot={false}
            activeDot={{ r: 5, stroke: T.surface, strokeWidth: 2 }} connectNulls isAnimationActive={false} />
        </>}
      </ComposedChart>
    </ResponsiveContainer>
  );
}

function GraficoHhi({ T, filas }) {
  const datos = filas.map((f) => ({ ...f, t: ts(f.fecha) }));
  return (
    <ResponsiveContainer width="100%" height={200}>
      <ComposedChart data={datos} margin={{ top: 8, right: 14, left: 0, bottom: 0 }}>
        <CartesianGrid stroke={T.grid} vertical={false} />
        <XAxis dataKey="t" type="number" scale="time" domain={["dataMin", "dataMax"]} tickLine={false}
          axisLine={{ stroke: T.axis }} tickFormatter={(t) => ffecha(t, { corta: true })} minTickGap={40} />
        <YAxis width={64} domain={[0, "auto"]} tickFormatter={(v) => fnum(v, 0)} tickLine={false} axisLine={false} />
        <Tooltip cursor={cursor(T)} content={({ active, payload }) => {
          const p = payload?.[0]?.payload;
          if (!active || !p) return null;
          return <TooltipCaja titulo={ffecha(p.fecha, { larga: true })} filas={[["HHI", fnum(p.hhi_validado, 0)],
            ["SAB distintas", p.sab_distintos], ["Cobertura", p.estado_cobertura]]} />;
        }} />
        <Line dataKey="hhi_validado" name="HHI" stroke={T.freq} strokeWidth={2} dot={false} connectNulls={false}
          activeDot={{ r: 5, stroke: T.surface, strokeWidth: 2 }} isAnimationActive={false} />
      </ComposedChart>
    </ResponsiveContainer>
  );
}

export default function Mercado({ rev, nav, setNav }) {
  const T = useT();
  const reducir = useReducedMotion();
  const [dias, setDias] = useState(90);
  const [indicador, setIndicador] = useState("Precio");
  const [todos, setTodos] = useState(false);
  const runs = runsGuardados();
  const runId = nav.run_id ?? "";
  const [rango, setRango] = useState({ desde: "", hasta: "" });
  const [moneda, setMoneda] = useState("");
  const libre = rango.desde && rango.hasta;
  const { data, error, cargando } = useApi("indicadores/mercado", {
    dias: libre ? undefined : dias, desde: libre ? rango.desde : undefined, hasta: libre ? rango.hasta : undefined,
    run_id: runId || undefined, moneda: moneda || undefined }, { version: rev });

  const [liquidos, setLiquidos] = useState(true);
  const todosValores = useMemo(() => [...(data?.kpis?.por_valor ?? [])]
    .sort((a, b) => (b.volatilidad_20d_pct ?? -1) - (a.volatilidad_20d_pct ?? -1)), [data]);
  // Con pocas cotizaciones la volatilidad no es representativa: por defecto se listan los valores líquidos.
  const porValor = liquidos ? todosValores.filter((v) => v.dias_con_cotizacion >= MIN_DIAS) : todosValores;
  const masLiquido = useMemo(() => [...todosValores].sort((a, b) => b.dias_con_cotizacion - a.dias_con_cotizacion)[0]?.nemonico, [todosValores]);
  const nemonico = (nav.nemonico_mercado && todosValores.some((v) => v.nemonico === nav.nemonico_mercado))
    ? nav.nemonico_mercado : masLiquido;
  const filas = useMemo(() => (data?.serie ?? []).filter((f) => f.nemonico === nemonico), [data, nemonico]);
  const monedas = [...new Set(filas.map((f) => f.moneda_referencia).filter(Boolean))];
  const unidad = monedas.length === 1 ? monedas[0] : monedas.length ? "monedas mixtas" : "moneda n/d";
  const sabCompleta = (data?.sab ?? []).filter((s) => s.estado_cobertura === "COMPLETA" && s.hhi_validado != null);

  if (error) return <Aviso error={error} />;
  if (!data) return <div className="stack"><div className="grid g-kpi">{[0, 1, 2, 3].map((i) => <Skeleton key={i} h={100} />)}</div><Skeleton h={360} /></div>;
  if (!data.disponible) return <Aviso tipo="info" titulo="Gold sin datos">{data.mensaje}</Aviso>;

  const k = data.kpis;
  const comp = data.comparacion ?? {};
  const elegir = (n) => setNav((x) => ({ ...x, nemonico_mercado: n }));
  const lista = todos ? porValor : porValor.slice(0, 15);

  return (
    <div className="stack">
      <Intro icono={Activity} pregunta="¿Cómo está el mercado de la BVL?"
        respuesta={`Indicadores de la capa Gold en BigQuery del ${ffecha(data.periodo.desde)} al ${ffecha(data.periodo.hasta)}. No dependen del modelo ML.`}
        como={["Los KPIs describen la última fecha con cotizaciones: cuántos valores subieron o bajaron y los extremos.",
          "El retorno es el retorno_diario_pct de Gold; no se recalcula ni se promedian porcentajes entre valores.",
          "Elige un valor en la tabla para ver su precio, retorno y volatilidad de 20 días."]} />

      <div className="row" style={{ alignItems: "flex-end" }}>
        <Select label="Periodo" value={libre ? "libre" : dias} onChange={(d) => { if (d !== "libre") { setDias(d); setRango({ desde: "", hasta: "" }); } }}
          options={[...PERIODOS, "libre"]} format={(d) => (d === "libre" ? "Rango elegido" : `Últimos ${d} días`)} style={{ minWidth: 150 }} testid="periodo" />
        <DateField label="Desde" value={rango.desde || data?.periodo?.desde} min={data?.periodo?.gold_min} max={data?.periodo?.gold_max} testid="mercado-desde"
          onChange={(v) => setRango((r) => ({ desde: v, hasta: r.hasta || data?.periodo?.hasta }))} />
        <DateField label="Hasta" value={rango.hasta || data?.periodo?.hasta} min={data?.periodo?.gold_min} max={data?.periodo?.gold_max} testid="mercado-hasta"
          onChange={(v) => setRango((r) => ({ desde: r.desde || data?.periodo?.desde, hasta: v }))} />
        <Select label="Moneda" value={moneda} onChange={setMoneda} testid="moneda"
          options={["", ...(data?.monedas_disponibles ?? [])]} format={(m) => MONEDAS_FILTRO[m] ?? m} style={{ minWidth: 170 }} />
        <Select label="Comparar con la ingesta" value={runId} onChange={(r) => setNav((x) => ({ ...x, run_id: r || undefined }))}
          options={["", ...new Set([runId, ...runs.map((r) => r.run_id)].filter(Boolean))]} style={{ minWidth: 220 }} testid="run-comparar"
          format={(r) => { if (!r) return "Sin comparación"; const x = runs.find((y) => y.run_id === r); return x ? `${x.nombre || r.slice(0, 10)} · ${String(x.creado).slice(0, 16).replace("T", " ")}` : r; }} />
        <div className="ctx" style={{ paddingBottom: 9 }}>Gold disponible: {ffecha(data.periodo.gold_min)} → <b>{ffecha(data.periodo.gold_max)}</b> · fuente <b>{data.fuente}</b></div>
        <div className="spacer" />{cargando && <span className="chip">ACTUALIZANDO…</span>}
      </div>

      <div className="grid g-kpi" data-testid="kpis-mercado">
        <Kpi i={0} label={`Valores con cotización · ${ffecha(k.fecha)}`} color="#3b82f6" testid="kpi-cotizan"
          pie={`${k.valores_al_alza} al alza · ${k.valores_a_la_baja} a la baja · ${k.valores_sin_variacion} sin variación`}>{k.valores_con_cotizacion}</Kpi>
        <Kpi i={1} label="Mayor alza del día" color="#10b981" testid="kpi-alza" pie={k.mayor_alza?.nemonico ?? "Ningún valor subió"}>
          {k.mayor_alza ? <><ArrowUpRight size={18} /> {fsigno(k.mayor_alza.valor)} %</> : "—"}</Kpi>
        <Kpi i={2} label="Mayor baja del día" color="#e5484d" testid="kpi-baja" pie={k.mayor_baja?.nemonico ?? "Ningún valor bajó"}>
          {k.mayor_baja ? <><ArrowDownRight size={18} /> {fsigno(k.mayor_baja.valor)} %</> : "—"}</Kpi>
        <Kpi i={3} label="Mayor volatilidad 20 d" color="#a78bfa" testid="kpi-vol" ayuda="Desviación estándar muestral del retorno diario en los últimos 20 días calendario."
          pie={k.mayor_volatilidad?.nemonico ?? "—"}>{k.mayor_volatilidad ? `${fnum(k.mayor_volatilidad.valor)} %` : "—"}</Kpi>
      </div>

      {k.monto_por_moneda?.length > 0 && (
        <Lectura titulo={`MONTO NEGOCIADO · ${ffecha(k.fecha)}`} testid="montos" puntos={k.monto_por_moneda.map((m) => ({
          tipo: m.moneda === "SIN_MONEDA" ? "warn" : "info",
          texto: <><b>{MONEDA[m.moneda] ?? m.moneda}</b>: {fnum(m.monto, 0)}{m.moneda === "SIN_MONEDA" ? " (sin moneda en Gold: no se suma con las demás)" : ""}</>,
        }))} decision="Los montos se suman solo dentro de una misma moneda y fecha." />
      )}

      <Panel titulo={nemonico ?? "Sin valores"} sub={`Unidad de precio: ${unidad}`}
        derecha={<div className="selector-grafico" role="group" aria-label="Indicador del gráfico">
          {INDICADORES.map((i) => <button key={i} aria-pressed={indicador === i} onClick={() => setIndicador(i)}>{i}</button>)}
        </div>}>
        {filas.length ? (
          <motion.div key={`${nemonico}-${indicador}`} initial={reducir ? false : { opacity: 0, y: 6 }} animate={{ opacity: 1, y: 0 }} transition={{ duration: 0.25 }}>
            <p className="chart-sub">{indicador === "Precio" ? "Precio de cierre observado; los días sin cotización quedan sin línea."
              : indicador === "Rango" ? "Barra = mínimo a máximo del día; línea = cierre; círculo = apertura (columnas de Gold)."
                : indicador === "Retorno" ? "Retorno diario de Gold (%), sobre el cierre anterior del mismo valor."
                  : "Volatilidad móvil de 20 días calendario (%), la misma ventana del pipeline ML."}</p>
            <Grafico T={T} filas={filas} indicador={indicador} moneda={unidad} />
          </motion.div>
        ) : <p className="dim">Sin filas para este valor en el periodo.</p>}
        {filas.length > 0 && <details className="interpretacion" style={{ marginTop: 8 }}><summary>Últimas sesiones de {nemonico}</summary>
          <div className="tablewrap"><table className="t" data-testid="tabla-sesiones"><thead><tr>{["Fecha", "Apertura", "Máximo", "Mínimo", "Cierre", "Cierre anterior", "Variación", "Retorno", "Monto"].map((t) => <th key={t}>{t}</th>)}</tr></thead>
            <tbody>{[...filas].reverse().slice(0, 15).map((f) => <tr key={f.fecha}><td>{ffecha(f.fecha)}</td><td className="mono">{fnum(f.precio_apertura)}</td>
              <td className="mono">{fnum(f.precio_maximo)}</td><td className="mono">{fnum(f.precio_minimo)}</td><td className="mono">{fnum(f.precio_cierre)}</td>
              <td className="mono">{fnum(f.precio_anterior)}</td><td className="mono">{f.variacion_precio == null ? "—" : fsigno(f.variacion_precio)}</td>
              <td className="mono">{f.retorno_diario_pct == null ? "—" : `${fsigno(f.retorno_diario_pct)} %`}</td><td className="mono">{fnum(f.monto_negociado, 0)}</td></tr>)}</tbody>
          </table></div></details>}
      </Panel>

      <Panel titulo="Valores del periodo" sub={`${porValor.length} de ${todosValores.length} valores · ordenados por volatilidad`}
        derecha={<div className="row">
          <label className="row" style={{ gap: 6, fontSize: 13 }}><input type="checkbox" checked={liquidos} onChange={(e) => setLiquidos(e.target.checked)} data-testid="solo-liquidos" />
            Solo con {MIN_DIAS}+ días de cotización</label>
          {porValor.length > 15 && <button className="linkbtn" onClick={() => setTodos((t) => !t)}>{todos ? "Ver menos" : `Ver los ${porValor.length}`}</button>}
        </div>}>
        <div className="tablewrap"><table className="t" data-testid="tabla-mercado">
          <thead><tr>{["Valor", "Último cierre", "Fecha", "Retorno del día", "Volatilidad 20 d", "Días con cotización", "Mayor |retorno|"].map((t) => <th key={t}>{t}</th>)}</tr></thead>
          <tbody>{lista.map((v) => (
            <tr key={v.nemonico} className={v.nemonico === nemonico ? "sel" : ""} onClick={() => elegir(v.nemonico)} style={{ cursor: "pointer" }}>
              <td><b>{v.nemonico}</b></td><td className="mono">{fnum(v.precio_cierre)}</td><td>{ffecha(v.fecha)}</td>
              <td className="mono">{v.retorno_diario_pct == null ? "—" : `${fsigno(v.retorno_diario_pct)} %`}</td>
              <td className="mono">{v.volatilidad_20d_pct == null ? "—" : `${fnum(v.volatilidad_20d_pct)} %`}</td>
              <td className="mono">{v.dias_con_cotizacion}</td>
              <td className="mono">{v.mayor_abs_retorno_pct == null ? "—" : `${fnum(v.mayor_abs_retorno_pct)} %`}</td>
            </tr>))}</tbody>
        </table></div>
      </Panel>

      <Panel titulo="Antes vs. después de la ingesta" sub={comp.run_id ? `run_id ${comp.run_id}` : "Elige una ingesta arriba"}
        derecha={<GitCompareArrows size={16} />}>
        {comp.disponible ? (
          <div className="stack" data-testid="comparacion">
            <p>{comp.detalle}</p>
            <p><b>{comp.total_nuevas}</b> filas nuevas · <b>{comp.total_corregidas}</b> corregidas · <b>{comp.total_retiradas}</b> retiradas
              · <b>{comp.valores_cambiados.length}</b> valores cambiaron y <b>{comp.sin_cambio ?? "—"}</b> permanecieron iguales.</p>
            {comp.valores_cambiados.length > 0 && <div className="tablewrap"><table className="t">
              <thead><tr>{["Valor", "Cambio", "Cierre antes", "Cierre después", "Retorno antes", "Retorno después", "Última fecha"].map((t) => <th key={t}>{t}</th>)}</tr></thead>
              <tbody>{comp.por_valor.filter((r) => r.cambio).map((r) => (
                <tr key={r.nemonico} onClick={() => elegir(r.nemonico)} style={{ cursor: "pointer" }}>
                  <td><b>{r.nemonico}</b></td>
                  <td>{[r.filas_nuevas && `${r.filas_nuevas} nuevas`, r.filas_corregidas && `${r.filas_corregidas} corregidas`, r.filas_retiradas && `${r.filas_retiradas} retiradas`].filter(Boolean).join(" · ")}</td>
                  <td className="mono">{fnum(r.cierre_antes)}</td><td className="mono">{fnum(r.cierre_despues)}</td>
                  <td className="mono">{r.retorno_antes == null ? "—" : `${fsigno(r.retorno_antes)} %`}</td>
                  <td className="mono">{r.retorno_despues == null ? "—" : `${fsigno(r.retorno_despues)} %`}</td>
                  <td>{ffecha(r.ultima_fecha_despues)}</td>
                </tr>))}</tbody>
            </table></div>}
          </div>
        ) : <p className="dim">{comp.detalle ?? "Cuando una ingesta enviada desde «Cargar datos» llegue a Gold, aquí se comparan sus filas con el Gold previo."}</p>}
      </Panel>

      <Panel titulo="Concentración entre SAB (HHI)" sub="actividad_sab_diaria" derecha={<Waves size={16} />}>
        {sabCompleta.length ? <>
          <p className="chart-sub">HHI diario solo en fechas con cobertura SAB COMPLETA ({sabCompleta.length} de {data.sab.length} días). 10 000 = una sola SAB concentra todo.</p>
          <GraficoHhi T={T} filas={data.sab.map((s) => (s.estado_cobertura === "COMPLETA" ? s : { ...s, hhi_validado: null }))} />
        </> : <p className="dim">Sin fechas con cobertura SAB completa en el periodo: el HHI no se muestra para no inducir a error.</p>}
      </Panel>

      <details className="interpretacion"><summary>Criterios de cálculo</summary>
        <ul>{(data.criterios ?? []).map((c) => <li key={c}>{c}</li>)}</ul>
      </details>
    </div>
  );
}
