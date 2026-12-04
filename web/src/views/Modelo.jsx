import { Bar, BarChart, CartesianGrid, Cell, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { Brain } from "lucide-react";
import { useApi } from "../api";
import { CLASE, ffecha, fnum, fpct } from "../format";
import { useT } from "../theme";
import { Aviso, Intro, Kpi, Lectura, Panel, Skeleton, TooltipCaja } from "../components/ui";

// Cómo funciona el modelo Spark MLlib: objetivo, datos de entrada, importancia de variables y
// métricas reales de la evaluación temporal (reporte de la corrida: /api/corridas → evaluacion).

const DESCRIPCION = {
  volatilidad_20d_pct: "Desviación estándar del retorno diario en los últimos 20 días calendario.",
  rango_intradia_pct: "Diferencia entre máximo y mínimo del día respecto al precio.",
  retorno_diario_pct: "Variación porcentual del cierre frente al cierre anterior.",
  monto_negociado: "Monto negociado del día (en la moneda del valor).",
  frecuencia_cotizacion_20d: "Días con cierre válido en los últimos 20 días ÷ 20 (liquidez).",
  tipo_cambio_venta: "Tipo de cambio venta S/ por US$ del día.",
  embig_peru: "Riesgo país (EMBIG Perú) del día.",
  dias_desde_cierre_anterior: "Días desde el cierre anterior del mismo valor.",
  hhi_mercado_fecha: "Concentración entre SAB del día (solo con cobertura SAB COMPLETA).",
  roa_aproximado_pct: "ROA del último informe financiero disponible a esa fecha.",
  roe_aproximado_pct: "ROE del último informe financiero disponible a esa fecha.",
  endeudamiento_pct: "Pasivo ÷ activo del último informe disponible a esa fecha.",
  margen_neto_pct: "Margen neto del último informe disponible a esa fecha.",
  autonomia_financiera_pct: "Patrimonio ÷ activo del último informe disponible a esa fecha.",
};
const RATIO = "fecha_ingesta de empresa_trimestre posterior a todas las cotizaciones (carga histórica)";
const MOTIVO_EXCLUSION = {
  hhi_mercado_fecha: "ninguna fecha tiene cobertura SAB COMPLETA en Gold",
  roa_aproximado_pct: RATIO, roe_aproximado_pct: RATIO, endeudamiento_pct: RATIO, margen_neto_pct: RATIO, autonomia_financiera_pct: RATIO,
};
const CLASES = ["BAJO", "MEDIO", "ALTO"];

function porClase(m) {
  if (!m) return null;
  return CLASES.map((c, i) => {
    const tp = m[i][i], real = m[i].reduce((a, b) => a + b, 0), pred = m.reduce((a, f) => a + f[i], 0);
    return { clase: c, soporte: real, precision: pred ? tp / pred : null, recall: real ? tp / real : null, f1: real + pred ? (2 * tp) / (real + pred) : null };
  });
}

export default function Modelo({ ir, mlLocal }) {
  const T = useT();
  const { data, error } = useApi("corridas", { n: 5 });
  if (error) return <Aviso error={error} />;
  if (!data) return <Skeleton h={420} />;
  const ev = data.evaluacion;
  const corrida = data.corridas?.[0];
  if (!ev) return <Aviso tipo="info" titulo="Sin reporte de evaluación">La corrida publicada no incluye el reporte de evaluación (metricas_json). Las métricas por clase se mostrarán cuando el job lo registre.</Aviso>;
  const mod = porClase(ev.modelo?.matriz), base = porClase(ev.baseline?.matriz);
  const n = ev.modelo.matriz.flat().reduce((a, b) => a + b, 0);
  const exactitud = ev.modelo.matriz.reduce((a, f, i) => a + f[i], 0) / n;
  const imp = (ev.importancias ?? []).map((x) => ({ ...x, pct: x.importancia * 100 }));
  const top = imp[0];
  const umbrales = ev.umbrales ?? { medio: 1, alto: 2.5 };
  const excluidas = ev.features_excluidas ?? [];
  return <div className="stack" data-testid="modelo-ml">
    <Intro icono={Brain} pregunta="¿Qué predice el modelo y cuánto acierta?"
      respuesta={`Para cada valor y fecha, un RandomForest de Spark MLlib estima la clase del mayor movimiento diario (al alza o a la baja) en los ${ev.horizonte_dias ?? 5} días siguientes.`}
      como={["Entrena solo con fechas hasta el corte y se evalúa con fechas posteriores que nunca vio (validación temporal).",
        "El baseline siempre responde la clase más frecuente; un modelo útil debe superarlo, sobre todo en ALTO.",
        "Ninguna variable usa información posterior a la fecha de la predicción."]} />
    <Panel titulo="Objetivo y variable predicha">
      <div className="grid g-kpi">
        {CLASES.map((c, i) => <Kpi key={c} i={i} label={`Clase ${c}`} color={CLASE[c].color}
          pie={c === "BAJO" ? `mayor |retorno| < ${fnum(umbrales.medio, 0)} %` : c === "MEDIO" ? `entre ${fnum(umbrales.medio, 0)} % y ${fnum(umbrales.alto, 1)} %` : `≥ ${fnum(umbrales.alto, 1)} %`}>
          {fpct(mod[i].soporte / n)}</Kpi>)}
        <Kpi i={3} label="Casos evaluados" color={T.cat[6]} pie={`después del ${ffecha(ev.corte)}`}>{fnum(n, 0)}</Kpi>
      </div>
      <p className="dim" style={{ marginTop: 8 }}>Los porcentajes muestran cuántos casos reales de la evaluación cayeron en cada clase.
        Entrenamiento: {fnum(ev.filas_entrenamiento, 0)} filas hasta el {ffecha(ev.corte)} · {ev.algoritmo?.nombre ?? "RandomForest"} ({ev.algoritmo?.num_trees ?? 24} árboles, profundidad {ev.algoritmo?.max_depth ?? 5}, imputación por mediana del entrenamiento).
        {mlLocal && <> Gold {mlLocal.version_gold}, run_id {mlLocal.run_id}.</>}</p>
    </Panel>
    <div className="grid g2">
      <Panel titulo="¿Qué datos pesan más?" sub="importancia de cada variable en el bosque (suma 100 %)">
        <div style={{ height: Math.max(220, imp.length * 30) }} data-testid="importancias">
          <ResponsiveContainer><BarChart data={imp} layout="vertical" margin={{ top: 4, right: 60, left: 0, bottom: 0 }}>
            <CartesianGrid stroke={T.grid} horizontal={false} />
            <XAxis type="number" tickFormatter={(v) => `${fnum(v, 0)} %`} tickLine={false} axisLine={{ stroke: T.axis }} tick={{ fill: T.ink2, fontSize: 11 }} />
            <YAxis type="category" dataKey="feature" width={180} tickLine={false} axisLine={false} tick={{ fill: T.ink2, fontSize: 11 }} />
            <Tooltip cursor={{ fill: T.cursorFill }} content={({ active, payload }) => active && payload?.[0] ? <TooltipCaja titulo={payload[0].payload.feature}
              filas={[["Importancia", `${fnum(payload[0].payload.pct, 1)} %`], ["Qué mide", DESCRIPCION[payload[0].payload.feature] ?? "—"]]} /> : null} />
            <Bar dataKey="pct" radius={[0, 4, 4, 0]} maxBarSize={18} isAnimationActive={false} label={{ position: "right", fill: T.ink2, fontSize: 11, formatter: (v) => `${fnum(v, 1)} %` }}>
              {imp.map((x, i) => <Cell key={i} fill={i === 0 ? T.cat[0] : T.mid} />)}</Bar>
          </BarChart></ResponsiveContainer>
        </div>
      </Panel>
      <Panel titulo="Métricas por clase" sub="modelo frente al baseline (siempre la clase más frecuente)">
        <div className="tablewrap"><table className="t" data-testid="metricas-clase"><thead><tr><th>Clase</th><th>Casos reales</th><th>Precisión</th><th>Recall</th><th>F1</th><th>F1 baseline</th></tr></thead>
          <tbody>{mod.map((m, i) => <tr key={m.clase}><td><b style={{ color: CLASE[m.clase].color }}>{CLASE[m.clase].glifo}</b> {m.clase}</td><td className="mono">{fnum(m.soporte, 0)}</td>
            <td className="mono">{fpct(m.precision)}</td><td className="mono">{fpct(m.recall)}</td><td className="mono">{fnum(m.f1, 2)}</td><td className="mono">{fnum(base[i].f1, 2)}</td></tr>)}</tbody></table></div>
        <p style={{ marginTop: 10 }}><b>Matriz de confusión</b> <span className="dim">(filas = lo que pasó, columnas = lo que predijo)</span></p>
        <div className="tablewrap"><table className="t"><thead><tr><th>Real \ Predicho</th>{CLASES.map((c) => <th key={c}>{c}</th>)}</tr></thead>
          <tbody>{ev.modelo.matriz.map((fila, i) => <tr key={i}><td><b>{CLASES[i]}</b></td>{fila.map((v, j) => <td key={j} className="mono" style={i === j ? { fontWeight: 700 } : undefined}>{fnum(v, 0)}</td>)}</tr>)}</tbody></table></div>
        <p className="dim" style={{ marginTop: 6 }}>Exactitud global {fpct(exactitud)} · el baseline acierta {fpct(base[0].soporte / n)} prediciendo siempre BAJO, pero nunca detecta un ALTO.</p>
      </Panel>
    </div>
    <Lectura testid="lectura-modelo" titulo="INTERPRETACIÓN" puntos={[
      top && { tipo: "info", texto: <><b>{top.feature}</b> explica el {fnum(top.pct, 0)} % de las decisiones: el modelo se apoya sobre todo en cuánto se ha estado moviendo el valor recientemente.</> },
      { tipo: mod[2].precision >= 0.5 ? "ok" : "warn", texto: <>Cuando predice ALTO acierta {fpct(mod[2].precision)} de las veces y detecta {fpct(mod[2].recall)} de los movimientos fuertes reales.</> },
      { tipo: "info", texto: <>MEDIO es la clase más difícil (F1 {fnum(mod[1].f1, 2)}): se confunde con sus vecinas BAJO y ALTO.</> },
      excluidas.length > 0 && { tipo: "warn", texto: <>Variables excluidas por falta de datos: {Object.entries(excluidas.reduce((acc, f) => {
        const m = MOTIVO_EXCLUSION[f] ?? "sin datos en el entrenamiento"; (acc[m] ??= []).push(f); return acc; }, {}))
        .map(([m, fs]) => `${fs.join(", ")} (${m})`).join("; ")}.</> },
    ]} decision="El score es una señal para priorizar revisión, no una recomendación de inversión." />
    <Panel titulo="Variables de entrada" sub={`${(ev.features ?? []).length} usadas · ${excluidas.length} excluidas`}>
      <div className="tablewrap"><table className="t"><thead><tr><th>Variable</th><th>Qué mide</th><th>Estado</th></tr></thead>
        <tbody>{[...(ev.features ?? []).map((f) => [f, "usada"]), ...excluidas.map((f) => [f, "excluida"])].map(([f, e]) =>
          <tr key={f}><td><code>{f}</code></td><td>{DESCRIPCION[f] ?? "—"}</td><td className={e === "excluida" ? "dim" : ""}>{e === "excluida" ? "Excluida: sin datos en el entrenamiento" : "Usada"}</td></tr>)}</tbody></table></div>
      <div className="row" style={{ marginTop: 10 }}><button className="btn primary" onClick={() => ir("resumen")}>Ver las predicciones del último corte →</button></div>
      {corrida && <p className="dim" style={{ marginTop: 6 }}>Corrida {corrida.run_id} · {corrida.modelo_version} · {String(corrida.fecha_ejecucion_utc ?? "").slice(0, 19).replace("T", " ")} UTC · {fnum(corrida.registros_evaluados, 0)} predicciones</p>}
    </Panel>
  </div>;
}
