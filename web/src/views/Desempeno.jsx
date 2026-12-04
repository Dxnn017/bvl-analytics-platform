import { motion } from "motion/react";
import { AlertOctagon, CheckCircle2, CircleHelp, Gauge, ShieldAlert, TriangleAlert, ArrowRight } from "lucide-react";
import { Bar, BarChart, CartesianGrid, Legend, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { useApi } from "../api";
import { CLASE, RESULTADO, ffecha, fnum, fpct } from "../format";
import { useT } from "../theme";
import { Aviso, Contador, DateField, Intro, Kpi, Panel, Select, Skeleton, TooltipCaja } from "../components/ui";

const ESTADO = {
  util: { icono: CheckCircle2, tag: "Confiable para priorizar" },
  cautela: { icono: TriangleAlert, tag: "Usar con cautela" },
  debil: { icono: AlertOctagon, tag: "No confiable en este periodo" },
  insuficiente: { icono: CircleHelp, tag: "Datos insuficientes" },
};
const TIPO = { ok: { c: "#10b981", i: CheckCircle2 }, warn: { c: "#ca8a04", i: TriangleAlert }, bad: { c: "#e5484d", i: ShieldAlert }, info: { c: "#3b82f6", i: CircleHelp } };

function Celda({ n, total, resultado, titulo, texto, i }) {
  const r = RESULTADO[resultado];
  return (
    <motion.div className="celda" style={{ borderColor: `${r.color}66`, background: `linear-gradient(135deg, ${r.color}22, transparent 75%)` }}
      initial={{ opacity: 0, scale: 0.94 }} animate={{ opacity: 1, scale: 1 }} transition={{ delay: 0.1 + i * 0.07, type: "spring", stiffness: 260, damping: 24 }}>
      <span className="pct">{fpct(total ? n / total : null, 0)}</span>
      <div className="n" style={{ color: r.color }}><Contador valor={n} /></div>
      <div className="t"><span className="mono">{r.glifo}</span> {titulo}</div>
      <p>{texto}</p>
    </motion.div>
  );
}

export default function Desempeno({ base, rev, ir, nav, setNav }) {
  const T = useT();
  const { data: lista } = useApi("nemonicos", base, { version: rev });
  const nem = nav.nemDes ?? "Todos";
  const { data, error, cargando } = useApi("desempeno", { ...base, desde: nav.dDesde, hasta: nav.dHasta, nemonico: nem }, { version: rev });
  const set = (k) => (v) => setNav((n) => ({ ...n, [k]: v }));
  const m = data?.metricas;
  const d = data?.diagnostico;
  const ultimo = data?.fechas?.[0];

  return (
    <div className="stack">
      <Intro icono={Gauge} pregunta="¿Puedo confiar en las alertas del modelo para decidir qué revisar?"
        respuesta="Compara lo que el modelo anticipó con lo que realmente pasó en los 5 días siguientes, y traduce los resultados en impacto y acciones."
        como={["El semáforo resume si las alertas sirven para priorizar en el periodo elegido.",
          "Las tarjetas explican cada métrica con un ejemplo de 10 alertas o 10 movimientos.",
          "La matriz muestra los cuatro resultados posibles y qué significa cada uno para quien decide.",
          "Los cortes pendientes (horizonte incompleto) no se cuentan."]} />

      <div className="row" style={{ alignItems: "flex-end" }}>
        <DateField label="Cortes desde" value={nav.dDesde ?? data?.desde} onChange={set("dDesde")} min={data?.fechas?.at(-1)} max={ultimo} testid="d-desde" />
        <DateField label="Cortes hasta" value={nav.dHasta ?? data?.hasta} onChange={set("dHasta")} min={data?.fechas?.at(-1)} max={ultimo} testid="d-hasta" />
        {lista && <Select label="Población" value={nem} onChange={set("nemDes")} options={["Todos", ...lista.nemonicos]}
          format={(o) => (o === "Todos" ? "Todos los valores" : o)} style={{ minWidth: 170 }} testid="d-nemonico" />}
        <div className="spacer" />{cargando && <span className="chip">ACTUALIZANDO…</span>}
      </div>

      {error && <Aviso error={error} />}
      {!data && !error && <><Skeleton h={110} /><div className="grid g-kpi">{[0, 1, 2, 3, 4].map((i) => <Skeleton key={i} h={110} />)}</div></>}

      {data && d && !error && (
        <>
          <motion.div className={`diag d-${d.estado}`} data-testid="diagnostico" initial={{ opacity: 0, y: 14, scale: 0.98 }} animate={{ opacity: 1, y: 0, scale: 1 }}
            transition={{ type: "spring", stiffness: 220, damping: 24 }}>
            <motion.div className="semaforo" initial={{ rotate: -12, scale: 0.6 }} animate={{ rotate: 0, scale: 1 }} transition={{ delay: 0.15, type: "spring", stiffness: 260, damping: 14 }}>
              {(() => { const I = ESTADO[d.estado].icono; return <I size={32} />; })()}
            </motion.div>
            <div>
              <span className="tag">{ESTADO[d.estado].tag}</span>
              <h2>{d.titulo}</h2>
              <p>{d.resumen}</p>
              {m && <p className="note" style={{ marginTop: 6 }}>Periodo {ffecha(m.desde)} → {ffecha(m.hasta)} · {m.evaluados} cortes evaluados de {m.valores} {m.valores === 1 ? "valor" : "valores"} ({nem === "Todos" ? "todos" : nem}) · {data.pendientes} pendientes excluidos.</p>}
            </div>
          </motion.div>

          {m && (
            <>
              <details className="detalle-vista"><summary>Métricas e impacto de los errores</summary><div className="stack">
              <div className="grid g-kpi">
                <Kpi i={0} label="Precisión" color="#10b981" testid="d-precision" pie={m.precision_alto != null ? `De cada 10 alertas ALTO, ${Math.round(m.precision_alto * 10)} acertaron` : "Sin alertas ALTO"}>
                  <Contador valor={m.precision_alto} formato={(v) => fpct(v, 0)} /></Kpi>
                <Kpi i={1} label="Recall (detección)" color="#3b82f6" pie={m.recall_alto != null ? `Detectó ${Math.round(m.recall_alto * 10)} de cada 10 movimientos fuertes` : "Sin movimientos fuertes"}>
                  <Contador valor={m.recall_alto} formato={(v) => fpct(v, 0)} /></Kpi>
                <Kpi i={2} label="Lift vs. azar" color="#8b5cf6" pie="Veces que una alerta mejora a elegir al azar">
                  <Contador valor={data.lift} formato={(v) => `${fnum(v, 1)}×`} /></Kpi>
                <Kpi i={3} label="Tasa base" color="#64748b" pie="Cortes con movimiento fuerte, haya alerta o no">
                  <Contador valor={data.tasa_base} formato={(v) => fpct(v, 0)} /></Kpi>
                <Kpi i={4} label="F1 ALTO" color="#ca8a04" pie={`Soporte: ${m.soporte_alto} movimientos fuertes`}>
                  <Contador valor={m.f1_alto} dec={2} /></Kpi>
              </div>

              <div className="grid g-3">
                {d.hallazgos.map((h, i) => {
                  const t = TIPO[h.tipo] ?? TIPO.info;
                  const I = t.i;
                  return (
                    <motion.div key={h.titulo} className="hallazgo" style={{ borderTopColor: t.c }} initial={{ opacity: 0, y: 14 }} animate={{ opacity: 1, y: 0 }} transition={{ delay: 0.12 + i * 0.07 }}>
                      <h5><I size={16} color={t.c} /> {h.titulo}</h5>
                      <p>{h.texto}</p>
                      <div className="imp"><b>Impacto:</b> {h.impacto}</div>
                    </motion.div>
                  );
                })}
              </div>

              </div></details>
              <details className="detalle-vista"><summary>Resultados por clase y evolución semanal</summary><div className="stack">
              <div className="grid g-split-eq">
                <Panel titulo="Los cuatro resultados posibles" sub="qué significa cada uno para quien decide" delay={0.1}>
                  <div className="matriz">
                    <div />
                    <div className="eje">Hubo movimiento fuerte (≥ 2,5 %)</div>
                    <div className="eje">No hubo movimiento fuerte</div>
                    <div className="eje" style={{ writingMode: "vertical-rl", transform: "rotate(180deg)" }}>Alerta ALTO</div>
                    <Celda i={0} n={m.aciertos} total={m.evaluados} resultado="Acierto" titulo="Acierto" texto="Se anticipó un movimiento fuerte: la alerta permitió priorizar a tiempo." />
                    <Celda i={1} n={m.falsas_alarmas} total={m.evaluados} resultado="Falsa alarma" titulo="Falsa alarma" texto="Se revisó un valor que no se movió fuerte: costo de tiempo y atención." />
                    <div className="eje" style={{ writingMode: "vertical-rl", transform: "rotate(180deg)" }}>Sin alerta ALTO</div>
                    <Celda i={2} n={m.omisiones} total={m.evaluados} resultado="Movimiento alto sin alerta" titulo="Movimiento sin alerta" texto="Riesgo no cubierto: el movimiento ocurrió sin aviso del modelo." />
                    <Celda i={3} n={data.tn} total={m.evaluados} resultado="Sin alerta ni movimiento alto" titulo="Sin alerta, sin movimiento" texto="Tranquilidad justificada: no hubo alerta ni movimiento fuerte." />
                  </div>
                  <div className="note" style={{ marginTop: 10 }}>Porcentajes sobre {m.evaluados} cortes evaluados. Una falsa alarma cuesta atención; un movimiento sin alerta es riesgo no cubierto: cada equipo decide cuál pesa más.</div>
                </Panel>

                <Panel titulo="Cuando el modelo dice…, ¿qué pasó?" sub="movimiento observado según la clase predicha" delay={0.16}>
                  <ResponsiveContainer width="100%" height={230}>
                    <BarChart data={data.por_clase.map((c) => ({ ...c, etq: `Dijo ${c.clase}`, ...Object.fromEntries(["BAJO", "MEDIO", "ALTO"].map((k) => [k, c.n ? c[`obs_${k}`] / c.n : 0])) }))}
                      layout="vertical" margin={{ top: 4, right: 16, left: 8, bottom: 0 }} stackOffset="expand">
                      <CartesianGrid stroke={T.grid} horizontal={false} />
                      <XAxis type="number" tickFormatter={(v) => fpct(v, 0)} tickLine={false} axisLine={{ stroke: T.axis }} />
                      <YAxis type="category" dataKey="etq" width={92} tickLine={false} axisLine={false} />
                      <Tooltip cursor={{ fill: T.cursorFill }} content={({ active, payload }) => {
                        const p = payload?.[0]?.payload;
                        if (!active || !p) return null;
                        return <TooltipCaja titulo={`${p.etq} · ${p.n} cortes`} filas={["BAJO", "MEDIO", "ALTO"].map((k) => [`Pasó ${k}`, `${p[`obs_${k}`]} (${fpct(p[k], 0)})`])} />;
                      }} />
                      {["BAJO", "MEDIO", "ALTO"].map((k) => <Bar key={k} dataKey={k} stackId="a" fill={CLASE[k].color} animationDuration={800} />)}
                    </BarChart>
                  </ResponsiveContainer>
                  <div className="legend" style={{ justifyContent: "center" }}>{["BAJO", "MEDIO", "ALTO"].map((k) => <span key={k}><b style={{ color: CLASE[k].color }}>■</b> pasó {CLASE[k].glifo} {k}</span>)}</div>
                  <div className="note">
                    {data.por_clase.filter((c) => c.n).map((c) => <span key={c.clase} style={{ display: "block" }}>Cuando dijo <b>{c.clase}</b> ({c.n} cortes), hubo movimiento fuerte en <b>{fpct(c.tasa_alto, 0)}</b> de los casos.</span>)}
                  </div>
                </Panel>
              </div>

              <div className="grid g-split-eq">
                <Panel titulo="¿Se mantiene en el tiempo?" sub="precisión y recall por semana de corte" delay={0.1}>
                  <ResponsiveContainer width="100%" height={250}>
                    <LineChart data={data.semanal} margin={{ top: 8, right: 16, left: 0, bottom: 0 }}>
                      <CartesianGrid stroke={T.grid} />
                      <XAxis dataKey="semana" tickFormatter={(v) => ffecha(v, { corta: true })} tickLine={false} axisLine={{ stroke: T.axis }} />
                      <YAxis domain={[0, 1]} tickFormatter={(v) => fpct(v, 0)} width={52} tickLine={false} axisLine={false} />
                      <Tooltip content={({ active, payload }) => {
                        const p = payload?.[0]?.payload;
                        if (!active || !p) return null;
                        return <TooltipCaja titulo={`Semana del ${ffecha(p.semana)}`} filas={[["Precisión", `${fpct(p.precision, 0)} (${p.aciertos}/${p.alertas})`],
                          ["Recall", `${fpct(p.recall, 0)} (${p.aciertos}/${p.soporte})`], ["Cortes evaluados", p.evaluados]]} />;
                      }} />
                      <Legend formatter={(v) => <span style={{ color: T.ink2, fontSize: 12 }}>{v === "precision" ? "Precisión" : "Recall"}</span>} />
                      <Line dataKey="precision" stroke="#10b981" strokeWidth={2.4} dot={{ r: 3.5 }} connectNulls={false} animationDuration={900} />
                      <Line dataKey="recall" stroke="#3b82f6" strokeWidth={2.4} strokeDasharray="6 3" dot={{ r: 3.5 }} connectNulls={false} animationDuration={1100} />
                    </LineChart>
                  </ResponsiveContainer>
                  <div className="note">Cada punto usa solo los conteos de esa semana (no se promedian porcentajes). Caídas sostenidas sugieren que el mercado cambió desde el entrenamiento.</div>
                </Panel>
                <Panel titulo="Seguimiento vs. entrenamiento" sub="dos conjuntos distintos" delay={0.16}>
                  {data.entrenamiento ? (
                    <div className="tablewrap"><table className="t">
                      <thead><tr><th>Métrica</th><th className="num">Al entrenar</th><th className="num">Seguimiento</th></tr></thead>
                      <tbody>
                        <tr><td>Precisión ALTO</td><td className="num mono">{fpct(data.entrenamiento.precision, 0)}</td><td className="num mono">{fpct(m.precision_alto, 0)}</td></tr>
                        <tr><td>Recall ALTO</td><td className="num mono">{fpct(data.entrenamiento.recall, 0)}</td><td className="num mono">{fpct(m.recall_alto, 0)}</td></tr>
                        <tr><td>F1 ALTO</td><td className="num mono">{fnum(data.entrenamiento.f1, 2)}</td><td className="num mono">{fnum(m.f1_alto, 2)}</td></tr>
                        <tr><td>F1 baseline (clase mayoritaria)</td><td className="num mono">{fnum(data.entrenamiento.f1_baseline, 2)}</td><td className="num dim">—</td></tr>
                      </tbody></table></div>
                  ) : <Aviso tipo="info" titulo="Sin corridas">No hay corridas registradas para esta versión.</Aviso>}
                  <div className="note" style={{ marginTop: 10 }}>«Al entrenar»: evaluación temporal registrada por el pipeline. «Seguimiento»: periodo y población elegidos arriba.</div>
                </Panel>
              </div>
              </div></details>
            </>
          )}

          <Panel titulo="¿Qué hacer con esto?" sub="acciones sugeridas según el diagnóstico" delay={0.12}>
            <ul className="acciones" data-testid="acciones">
              {d.acciones.map((a, i) => (
                <motion.li key={a} initial={{ opacity: 0, x: -10 }} animate={{ opacity: 1, x: 0 }} transition={{ delay: 0.15 + i * 0.07 }}>
                  <CheckCircle2 size={18} color="#10b981" style={{ flexShrink: 0, marginTop: 1 }} /> {a}
                </motion.li>
              ))}
            </ul>
            <div className="row" style={{ marginTop: 12 }}>
              <button className="btn primary" onClick={() => ir("resumen")}>Ver los valores en alerta hoy <ArrowRight size={15} /></button>
              <button className="btn" onClick={() => ir("alertas")}>Revisar alerta por alerta</button>
            </div>
            <div className="disc" style={{ marginTop: 12 }}>
              Criterios de lectura (provisionales, pendientes de validación de negocio): «confiable» si lift ≥ {fnum(data.criterios.lift_util, 1)}, precisión ≥ {fpct(data.criterios.precision_util, 0)} y recall ≥ {fpct(data.criterios.recall_util, 0)};
              «cautela» si lift ≥ {fnum(data.criterios.lift_cautela, 1)}; «datos insuficientes» con menos de {data.criterios.min_evaluados} cortes evaluados o {data.criterios.min_soporte} movimientos fuertes.
              Estas sugerencias orientan la revisión; no son recomendaciones de inversión.
            </div>
          </Panel>
        </>
      )}
    </div>
  );
}
