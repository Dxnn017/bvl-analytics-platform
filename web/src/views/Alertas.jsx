import { useT } from "../theme";
import { useMemo, useState } from "react";
import { Plegable } from "../components/ui";
import { motion } from "motion/react";
import { ArrowRight, BellRing } from "lucide-react";
import {
  Bar, BarChart, CartesianGrid, Cell, LabelList, ReferenceLine, ResponsiveContainer, Scatter, ScatterChart,
  Tooltip, XAxis, YAxis, ZAxis,
} from "recharts";
import { useApi } from "../api";
import { CLASE, RESULTADO, RESULTADOS, fdia, ffecha, fnum, fpct, fsigno, sumarDias } from "../format";
import { EscalaRiesgo } from "../components/ui";
import { Aviso, ClaseBadge, Contador, DateField, Forma, Intro, Kpi, Lectura, Panel, ResultadoBadge, Select, Skeleton, TooltipCaja } from "../components/ui";

const FILTROS = ["Todos los cortes", "Solo alertas ALTO", "Solo movimientos altos", "Solo pendientes"];
const EVALUABLES = RESULTADOS.filter((r) => r !== "Pendiente de evaluación");
const clave = (n, f) => `${n}|${f}`;

function Dispersion({ filas, sel, onSel, umbralAlto, umbralMedio, horizonte }) {
  const T = useT();
  const series = EVALUABLES.map((r) => ({ r, datos: filas.filter((f) => f.evaluable && f.resultado === r) }));
  const foco = filas.filter((f) => sel && f.evaluable && f.nemonico === sel[0] && f.fecha_corte === sel[1]);
  return (
    <ResponsiveContainer width="100%" height={360}>
      <ScatterChart margin={{ top: 10, right: 16, left: 0, bottom: 8 }}>
        <CartesianGrid stroke={T.grid} />
        <XAxis type="number" dataKey="score_riesgo" domain={[0, 1]} ticks={[0, 0.2, 0.4, 0.6, 0.8, 1]} tickFormatter={(v) => fnum(v, 1)}
          label={{ value: "Score del modelo en el corte", position: "insideBottom", offset: -4 }} height={40} tickLine={false} />
        <YAxis type="number" dataKey="movimiento_max_pct" width={64} tickFormatter={(v) => fnum(v, 1)} tickLine={false} axisLine={false}
          label={{ value: `Mayor |retorno| ${horizonte} d (%)`, angle: -90, position: "insideLeft", offset: 14, style: { textAnchor: "middle" } }} />
        <ZAxis range={[60, 60]} />
        <ReferenceLine y={umbralAlto} stroke={CLASE.ALTO.color} strokeDasharray="6 4"
          label={{ value: `Umbral ALTO ${fnum(umbralAlto, 1)} % · provisional`, position: "insideTopRight", fill: CLASE.ALTO.color, fontSize: 11 }} />
        <ReferenceLine y={umbralMedio} stroke={T.muted} strokeDasharray="4 4"
          label={{ value: `MEDIO ${fnum(umbralMedio, 0)} %`, position: "insideBottomRight", fill: T.ink2, fontSize: 11 }} />
        <Tooltip cursor={{ strokeDasharray: "3 3", stroke: T.muted }} content={({ active, payload }) => {
          const p = payload?.[0]?.payload;
          if (!active || !p) return null;
          return <TooltipCaja titulo={`${p.nemonico} · ${ffecha(p.fecha_corte, { larga: true })}`} filas={[
            ["Clase predicha", `${CLASE[p.clase]?.glifo} ${p.clase}`], ["Score", fnum(p.score_riesgo, 3)],
            ["Mayor |retorno|", `${fnum(p.movimiento_max_pct, 2)} %`], ["Resultado", `${RESULTADO[p.resultado].glifo} ${p.resultado}`]]} />;
        }} />
        {series.map(({ r, datos }) => (
          <Scatter key={r} name={r} data={datos} animationDuration={700} style={{ cursor: "pointer" }}
            onClick={(p) => onSel([p.nemonico ?? p.payload?.nemonico, p.fecha_corte ?? p.payload?.fecha_corte])}
            shape={(props) => <Forma {...props} forma={RESULTADO[r].forma} color={RESULTADO[r].color} size={r === "Sin alerta ni movimiento alto" ? 4 : 5.5} />} />
        ))}
        {foco.length > 0 && <Scatter data={foco} isAnimationActive={false} shape={(props) => <Forma {...props} ring />} />}
      </ScatterChart>
    </ResponsiveContainer>
  );
}

function Posterior({ dias, umbral }) {
  const T = useT();
  const data = dias.map((d) => ({ ...d, ret: d.retorno_diario_pct, etq: `D+${d.dia}` }));
  const max = Math.max(umbral * 1.6, ...data.filter((d) => d.ret != null).map((d) => Math.abs(d.ret) * 1.3));
  const Tick = ({ x, y, payload }) => {
    const d = data[payload.index];
    return (
      <g transform={`translate(${x},${y + 4})`}>
        <text textAnchor="middle" y={8} fill={T.ink} fontSize={11} fontFamily="var(--mono)">{d.etq}</text>
        <text textAnchor="middle" y={22} fill={T.ink2} fontSize={10.5} fontFamily="var(--mono)">{fdia(d.fecha)} {ffecha(d.fecha, { corta: true })}</text>
        {d.ret == null && <text textAnchor="middle" y={36} fill={T.muted} fontSize={10} fontFamily="var(--mono)">{d.situacion}</text>}
      </g>
    );
  };
  return (
    <ResponsiveContainer width="100%" height={310}>
      <BarChart data={data} margin={{ top: 18, right: 10, left: 0, bottom: 0 }}>
        <CartesianGrid stroke={T.grid} vertical={false} />
        <XAxis dataKey="etq" tick={<Tick />} height={52} tickLine={false} axisLine={{ stroke: T.axis }} interval={0} />
        <YAxis domain={[-max, max]} width={48} tickFormatter={(v) => fnum(v, 0)} tickLine={false} axisLine={false} />
        <ReferenceLine y={0} stroke={T.axis} />
        <ReferenceLine y={umbral} stroke={CLASE.ALTO.color} strokeDasharray="6 4" />
        <ReferenceLine y={-umbral} stroke={CLASE.ALTO.color} strokeDasharray="6 4" />
        <Tooltip cursor={{ fill: T.cursorFill }} content={({ active, payload }) => {
          const p = payload?.[0]?.payload;
          if (!active || !p) return null;
          return <TooltipCaja titulo={ffecha(p.fecha, { larga: true })} filas={[["Retorno diario", p.ret == null ? p.situacion : `${fsigno(p.ret)} %`]]} />;
        }} />
        <Bar dataKey="ret" radius={4} maxBarSize={46} animationDuration={800}>
          {data.map((d) => <Cell key={d.dia} fill={d.ret != null && Math.abs(d.ret) >= umbral ? CLASE.ALTO.color : T.barNeutral} />)}
          <LabelList dataKey="ret" content={({ x, y, width, height, value }) => value == null ? null : (
            <text x={x + width / 2} y={value >= 0 ? y - 6 : y + height + 14} textAnchor="middle" fill={T.ink} fontSize={11.5} fontFamily="var(--mono)">{fsigno(value)}</text>)} />
        </Bar>
      </BarChart>
    </ResponsiveContainer>
  );
}

export default function Alertas({ base, rev, ir, nav, setNav, etiqueta }) {
  const T = useT();
  const { data: lista } = useApi("nemonicos", base, { version: rev });
  const nem = nav.nemAlertas ?? "Todos";
  const { data, error, cargando } = useApi("alertas", { ...base, desde: nav.sgDesde, hasta: nav.sgHasta, nemonico: nem }, { version: rev });
  const filtro = nav.sgFiltro ?? FILTROS[0];
  const [verFilas, setVerFilas] = useState(200);      // con un año de predicciones reales hay miles de cortes
  const set = (k) => (v) => setNav((n) => ({ ...n, [k]: v }));

  const filas = useMemo(() => (Array.isArray(data?.filas) ? data.filas : []), [data]);
  const alertas = filas.filter((f) => f.clase === "ALTO");
  const foco = nav.foco && filas.some((f) => f.nemonico === nav.foco[0] && f.fecha_corte === nav.foco[1]) ? nav.foco : null;
  const opciones = [...(foco && !alertas.some((a) => a.nemonico === foco[0] && a.fecha_corte === foco[1]) ? [foco] : []),
    ...alertas.map((a) => [a.nemonico, a.fecha_corte])];
  const evaluable = Object.fromEntries(filas.map((f) => [clave(f.nemonico, f.fecha_corte), f.evaluable]));
  const sel = foco ?? opciones.find((o) => evaluable[clave(...o)]) ?? opciones[0] ?? null;
  const fila = sel && filas.find((f) => f.nemonico === sel[0] && f.fecha_corte === sel[1]);
  const { data: post } = useApi("posterior", { snapshot: base.snapshot, nemonico: sel?.[0], corte: sel?.[1] }, { activo: !!sel, version: rev });

  const tabla = filas.filter((f) => (filtro === "Solo alertas ALTO" ? f.clase === "ALTO"
    : filtro === "Solo movimientos altos" ? f.clase_obs === "ALTO"
      : filtro === "Solo pendientes" ? f.resultado === "Pendiente de evaluación" : true));
  const m = data?.metricas;
  const desde = nav.sgDesde ?? data?.desde, hasta = nav.sgHasta ?? data?.hasta;
  const ultimo = data?.fechas?.[0];

  return (
    <div className="stack">
      <Intro icono={BellRing} pregunta="¿Qué ocurrió después de que el modelo emitió una alerta?"
        respuesta="Para cada valor y fecha, compara la clase que predijo el modelo con el mayor movimiento diario de los 5 días siguientes y clasifica el resultado."
        como={["Elige el periodo y, si quieres, un solo nemónico.", "En el gráfico, cada punto es un corte: más a la derecha, más riesgo estimado; más arriba, mayor movimiento real. Haz clic para ver el detalle.",
          "A la derecha ves día por día qué pasó tras la alerta seleccionada; la línea roja es el umbral de 2,5 %.", "La tabla lista todos los cortes; los pendientes aún no tienen 5 días de datos."]} />
      <motion.div className="callout" initial={{ opacity: 0, y: 10 }} animate={{ opacity: 1, y: 0 }} data-testid="definicion">
        <strong>¿Qué significa una alerta alta?</strong>
        <p>El modelo espera que el precio pueda subir o bajar <b>{fnum(etiqueta.umbral_alto, 1)} % o más</b> en un solo día durante los próximos {etiqueta.horizonte} días. Por ejemplo, si ayer costaba 100, un cierre de 103 sería un movimiento fuerte.</p>
        <details><summary>Cómo comprobamos si acertó</summary>
          Comparamos los retornos diarios observados con este umbral provisional. Los cortes sin un horizonte completo o sin cotizaciones quedan pendientes.
        </details>
        <EscalaRiesgo umbralMedio={etiqueta.umbral_medio} umbralAlto={etiqueta.umbral_alto} horizonte={etiqueta.horizonte} testid="escala-alertas" />
      </motion.div>

      <div className="row" style={{ alignItems: "flex-end" }}>
        <DateField label="Cortes desde" value={desde} onChange={set("sgDesde")} min={data?.fechas?.at(-1)} max={ultimo} testid="sg-desde" />
        <DateField label="Cortes hasta" value={hasta} onChange={set("sgHasta")} min={data?.fechas?.at(-1)} max={ultimo} testid="sg-hasta" />
        {lista && <Select label="Nemónico" value={nem} onChange={(v) => setNav((n) => ({ ...n, nemAlertas: v }))} options={["Todos", ...lista.nemonicos]} style={{ minWidth: 140 }} testid="sg-nemonico" />}

        <div className="spacer" />{cargando && <span className="chip">ACTUALIZANDO…</span>}
      </div>

      {error && <Aviso error={error} />}
      {!data && !error && <><div className="grid g-kpi">{[0, 1, 2, 3, 4].map((i) => <Skeleton key={i} h={100} />)}</div><Skeleton h={420} /></>}
      {data && !error && !filas.length && <Aviso tipo="info" titulo="Sin coincidencias">Sin predicciones en el periodo y población elegidos.</Aviso>}

      {data && !error && filas.length > 0 && (
        <>
            <Panel titulo="Qué ocurrió después" sub={`${etiqueta.horizonte} días calendario tras el corte`} delay={0.14}>
              {!opciones.length ? <Aviso tipo="info" titulo="Sin alertas">No hay alertas ALTO en el periodo y población elegidos.</Aviso> : (
                <>
                  <Select label="Alerta" value={sel} onChange={(v) => setNav((n) => ({ ...n, foco: v }))} options={opciones} testid="sg-alerta"
                    format={(o) => `${o[0]} · corte ${ffecha(o[1])}${evaluable[clave(...o)] ? "" : " · pendiente"}`} />
                  {post ? <Posterior dias={post.dias} umbral={etiqueta.umbral_alto} /> : <Skeleton h={310} style={{ marginTop: 10 }} />}
                  {fila && (
                    <motion.div key={clave(...sel)} className="note" initial={{ opacity: 0 }} animate={{ opacity: 1 }} data-testid="detalle-alerta">
                      Predicción en el corte: <ClaseBadge clase={fila.clase} mini /> score {fnum(fila.score_riesgo, 3)} · retornos observados {fila.retornos_observados ?? 0} de {etiqueta.horizonte} días ·{" "}
                      {fila.evaluable
                        ? <>mayor |retorno| <b>{fnum(fila.movimiento_max_pct, 2)} %</b> el {ffecha(fila.fecha_movimiento)} → observada <ClaseBadge clase={fila.clase_obs} mini /> · <ResultadoBadge resultado={fila.resultado} /></>
                        : <><ResultadoBadge resultado={fila.resultado} />: {fila.horizonte_completo ? "no hay retornos observados en la ventana" : "el horizonte aún no está completo en el snapshot"}.</>}
                    </motion.div>
                  )}
                  {sel && <button className="btn" style={{ marginTop: 12 }} onClick={() => ir("valor", { nemonico: sel[0], desde: null, hasta: [sumarDias(sel[1], etiqueta.horizonte), ultimo].sort()[0] })}>
                    Ver precio y frecuencia del valor <ArrowRight size={15} /></button>}
                </>
              )}
            </Panel>
          <Plegable titulo="Comparar todas las alertas y revisar métricas"><div className="stack">
            <Panel titulo="Score vs. movimiento observado" sub="cortes evaluables · clic para seleccionar" delay={0.08}>
              <div className="legend">{EVALUABLES.map((r) => <span key={r}><b style={{ color: RESULTADO[r].color }}>{{ circle: "●", square: "■", triangle: "▲" }[RESULTADO[r].forma]}</b>{r}</span>)}<span>◯ seleccionada</span></div>
              {m.evaluados ? <Dispersion filas={filas} sel={sel} onSel={(s) => setNav((n) => ({ ...n, foco: s }))}
                umbralAlto={etiqueta.umbral_alto} umbralMedio={etiqueta.umbral_medio} horizonte={etiqueta.horizonte} />
                : <Aviso tipo="info" titulo="Todo pendiente">Todos los cortes del periodo están pendientes de evaluación.</Aviso>}
            </Panel>
          <div className="grid g-kpi">
            <Kpi i={0} label="Precisión ALTO" ayuda="Aciertos ÷ alertas ALTO evaluables." testid="kpi-precision"><Contador valor={m.precision_alto} formato={(v) => fpct(v)} /></Kpi>
            <Kpi i={1} label="Recall ALTO" ayuda="Aciertos ÷ movimientos ALTO observados."><Contador valor={m.recall_alto} formato={(v) => fpct(v)} /></Kpi>
            <Kpi i={2} label="F1 ALTO" color={T.freq}><Contador valor={m.f1_alto} dec={3} /></Kpi>
            <Kpi i={3} label="Soporte ALTO" color={CLASE.ALTO.color} ayuda="Cortes evaluables cuyo movimiento observado fue ALTO."><Contador valor={m.soporte_alto} /></Kpi>
            <Kpi i={4} label="Pendientes excluidos" color={T.muted} testid="kpi-pendientes"><Contador valor={m.pendientes} /></Kpi>
          </div>
          <div className="note">Seguimiento del <b>conjunto publicado</b> · periodo evaluado {m.evaluados ? `${ffecha(m.desde)} → ${ffecha(m.hasta)}` : "sin cortes evaluables"} ·
            población: {m.evaluados} cortes evaluables de {m.valores} {m.valores === 1 ? "valor" : "valores"} ({nem === "Todos" ? "todos los valores" : nem}) ·
            {" "}{m.pendientes} pendientes excluidos · tasa de alertas ALTO {fpct(m.proporcion_alertas_alto)} (alertas ÷ cortes evaluables).</div>
          <div className="counts">
            {RESULTADOS.map((r, i) => (
              <motion.span key={r} className="count" style={{ borderLeft: `3px solid ${RESULTADO[r].color}` }}
                initial={{ opacity: 0, scale: 0.9 }} animate={{ opacity: 1, scale: 1 }} transition={{ delay: 0.05 * i }}>
                {RESULTADO[r].glifo} {r} · <b><Contador valor={data.conteos[r]} /></b>
              </motion.span>
            ))}
          </div>

          <Lectura testid="lectura-alertas" puntos={[
            { tipo: m.alertas_alto ? (m.precision_alto >= 0.6 ? "ok" : "warn") : "info", texto: <>{m.alertas_alto} alertas ALTO evaluadas: <b>{m.aciertos} acertaron</b> y {m.falsas_alarmas} fueron falsas alarmas (revisiones que no hacían falta).</> },
            { tipo: m.omisiones ? "warn" : "ok", texto: <>{m.omisiones} movimientos fuertes ocurrieron <b>sin alerta</b>: riesgo que el modelo no cubrió en este periodo.</> },
            m.pendientes > 0 && { tipo: "info", texto: <>{m.pendientes} cortes recientes siguen pendientes: se evaluarán cuando pasen los {etiqueta.horizonte} días.</> },
          ]} decision={<><b>Para decidir:</b> ¿conviene confiar en las alertas? <button className="btn primary" style={{ height: 30 }} onClick={() => ir("desempeno", { nemDes: nem })}>Ver diagnóstico del modelo <ArrowRight size={13} /></button></>} />
          </div></Plegable>


          <Plegable titulo="Consultar la tabla de alertas">
        <Select label="Mostrar en la tabla" value={filtro} onChange={set("sgFiltro")} options={FILTROS} style={{ minWidth: 200 }} />
          <Panel titulo="Alertas por valor y fecha" sub={`${tabla.length} cortes`} delay={0.18}>
            {!tabla.length ? <Aviso tipo="info" titulo="Sin coincidencias">Ningún corte coincide con el filtro de la tabla.</Aviso> : (
              <div className="tablewrap">
                <table className="t" data-testid="tabla-alertas">
                  <thead><tr><th>Nemónico</th><th>Corte</th><th>Clase predicha</th><th className="num">Score</th><th className="num">Mayor |ret.| {etiqueta.horizonte}d (%)</th>
                    <th>Fecha del movimiento</th><th className="num">Retornos obs.</th><th>Clase observada</th><th>Resultado</th></tr></thead>
                  <tbody>
                    {tabla.slice(0, verFilas).map((f) => (
                      <tr key={clave(f.nemonico, f.fecha_corte)} className={`click ${sel && sel[0] === f.nemonico && sel[1] === f.fecha_corte ? "sel" : ""}`}
                        onClick={() => setNav((n) => ({ ...n, foco: [f.nemonico, f.fecha_corte] }))}>
                        <td className="mono"><b>{f.nemonico}</b></td><td className="mono">{ffecha(f.fecha_corte)}</td>
                        <td><ClaseBadge clase={f.clase} mini /></td><td className="num mono">{fnum(f.score_riesgo, 3)}</td>
                        <td className="num mono">{fnum(f.movimiento_max_pct, 2)}</td><td className="mono">{f.fecha_movimiento ? ffecha(f.fecha_movimiento) : "—"}</td>
                        <td className="num mono">{f.retornos_observados ?? 0}</td>
                        <td>{f.clase_obs ? <ClaseBadge clase={f.clase_obs} mini /> : <span className="dim">—</span>}</td>
                        <td><ResultadoBadge resultado={f.resultado} /></td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
            {tabla.length > verFilas && <button className="btn" style={{ marginTop: 10 }} onClick={() => setVerFilas((v) => v + 200)}>Ver 200 más de {tabla.length}</button>}
          </Panel>
          </Plegable>
          <details className="detalle-vista"><summary>Entrenamiento y últimas corridas</summary><Entrenamiento base={base} rev={rev} version={base.version} /></details>
        </>
      )}
    </div>
  );
}

function Entrenamiento({ base, rev, version }) {
  const { data, error } = useApi("corridas", { snapshot: base.snapshot, n: 10 }, { version: rev });
  if (error) return <Aviso error={error} />;
  if (!data) return <Skeleton h={200} />;
  const propias = data.corridas.filter((c) => c.modelo_version === version);
  const ult = propias[0];
  const ev = data.evaluacion;
  const filas = ev ? [["Precisión ALTO", ev.modelo.precision_alto, ev.baseline.precision_alto, 3], ["Recall ALTO", ev.modelo.recall_alto, ev.baseline.recall_alto, 3],
    ["F1 ALTO", ev.modelo.f1_alto, ev.baseline.f1_alto, 3], ["Soporte ALTO", ev.modelo.soporte_alto, ev.baseline.soporte_alto, 0]]
    : ult ? [["F1 ALTO", ult.f1_clase_minoritaria, ult.f1_baseline_minoritaria, 3]] : [];
  return (
    <div className="grid g-split-eq">
      <Panel titulo="Métricas del entrenamiento" sub="conjunto distinto del seguimiento">
        {!ult ? <Aviso tipo="info" titulo="Sin corridas">No hay corridas registradas para esta versión del modelo.</Aviso> : (
          <>
            <div className="tablewrap"><table className="t" data-testid="tabla-entrenamiento">
              <thead><tr><th>Métrica</th><th className="num">Modelo (RandomForest)</th><th className="num">Baseline (clase mayoritaria)</th></tr></thead>
              <tbody>{filas.map(([n, a, b, d]) => <tr key={n}><td>{n}</td><td className="num mono">{fnum(a, d)}</td><td className="num mono">{fnum(b, d)}</td></tr>)}</tbody>
            </table></div>
            <div className="note" style={{ marginTop: 10 }}>Evaluación temporal registrada por el pipeline al entrenar: etiquetas de cortes posteriores a --split {ev?.corte ?? "del pipeline"}, con el snapshot de esa corrida.
              Corrida {String(ult.run_id).slice(0, 8)} · {String(ult.fecha_ejecucion_utc).slice(0, 19).replace("T", " ")} UTC. El baseline asigna siempre la clase más frecuente del entrenamiento.</div>
          </>
        )}
      </Panel>
      <Panel titulo="Últimas corridas" sub="registro de auditoría">
        {!data.corridas.length ? <Aviso tipo="info" titulo="Sin corridas">Aún no hay corridas registradas.</Aviso> : (
          <div className="tablewrap"><table className="t">
            <thead><tr><th>Ejecución (UTC)</th><th>Versión</th><th>Último corte</th><th className="num">Evaluados</th><th className="num">Insertados</th><th className="num">Actualizados</th><th className="num">Cambios clase</th></tr></thead>
            <tbody>{data.corridas.map((c) => (
              <tr key={c.run_id}><td className="mono">{String(c.fecha_ejecucion_utc).slice(0, 19).replace("T", " ")}</td><td className="mono">{c.modelo_version ?? "—"}</td>
                <td className="mono">{c.fecha_corte_max ? ffecha(c.fecha_corte_max) : "—"}</td><td className="num mono">{c.registros_evaluados ?? "—"}</td>
                <td className="num mono">{c.registros_insertados ?? "—"}</td><td className="num mono">{c.registros_actualizados ?? "—"}</td><td className="num mono">{c.cambios_clase_detectados ?? "—"}</td></tr>))}
            </tbody></table></div>
        )}
      </Panel>
    </div>
  );
}
