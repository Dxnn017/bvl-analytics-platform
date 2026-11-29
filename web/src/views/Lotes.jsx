import { useEffect, useMemo, useRef, useState } from "react";
import { CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { CheckCircle2, CircleDashed, Clock3, Loader2, MinusCircle, ShieldAlert, Upload, Workflow, XCircle } from "lucide-react";
import { enviarArchivo, guardarRun, runsGuardados, useApi } from "../api";
import { ffecha, fnum } from "../format";
import { useT } from "../theme";
import { Aviso, Field, Intro, Panel, Select, TooltipCaja } from "../components/ui";

// Ingesta → backend (POST /api/ingesta/cotizaciones-json) y seguimiento (GET /api/ingesta/estado/{id}).
// Contrato F8: la web valida con la prevalidación oficial y deposita el original en el landing
// (create-only). El run_id oficial, la promoción a Bronze, Quality y la publicación los hace la
// orquestación; la web solo lee sus recibos y nunca muestra «Publicado» sin confirmación oficial.

export const ESTADOS = {
  RECIBIDO: { color: "#3b82f6", icono: Clock3, texto: "Recibido", def: "El original está en el landing (create-only); espera que la orquestación lo promueva a Bronze y asigne el run_id." },
  EN_PROCESO: { color: "#3b82f6", icono: Loader2, texto: "En proceso", def: "El pipeline está procesando el lote (Bronze → Silver → Quality → Gold)." },
  PROCESADO: { color: "#ca8a04", icono: CheckCircle2, texto: "Procesado · no publicado", def: "Silver/Gold validaron el lote en staging; falta la publicación autorizada por Quality en BigQuery." },
  SIN_CAMBIOS: { color: "#7584a8", icono: MinusCircle, texto: "Sin cambios", def: "El lote no trae cotizaciones nuevas ni corregidas: no hay nada que publicar." },
  PUBLICADO: { color: "#10b981", icono: CheckCircle2, texto: "Publicado", def: "Gold confirmó la carga en BigQuery (bigquery_committed y visible_as_production) con la versión vigente." },
  RECHAZADO: { color: "#e5484d", icono: XCircle, texto: "Rechazado", def: "La prevalidación, Quality o el pipeline rechazaron el lote (ver motivo)." },
};

export function EstadoBadge({ estado }) {
  const e = ESTADOS[estado] ?? { color: "#7584a8", icono: CircleDashed, texto: estado ?? "—" };
  const Icono = e.icono;
  return <span className="badge" title={e.def} data-testid="estado-run" style={{ color: e.color, borderColor: `${e.color}55`, background: `${e.color}14` }}>
    <Icono size={13} className={estado === "EN_PROCESO" ? "gira" : ""} /> {e.texto}</span>;
}

const CICLO = [
  ["Validado", "Prevalidación oficial F8 superada"],
  ["Recibido", "Original en el landing de Bronze"],
  ["Procesado", "Silver/Gold validaron el lote"],
  ["Publicado", "Confirmado en BigQuery"],
];
const NIVEL = { RECHAZADO: -1, RECIBIDO: 2, EN_PROCESO: 2, PROCESADO: 3, SIN_CAMBIOS: 3, PUBLICADO: 4 };

function Ciclo({ estado, validado = true }) {
  const nivel = NIVEL[estado] ?? (validado ? 1 : 0);
  return <ol className="ciclo" data-testid="ciclo">
    {CICLO.map(([t, d], i) => {
      const hecho = nivel > i || (estado === "SIN_CAMBIOS" && i === 2);
      const activo = nivel === i + 1 && estado !== "PUBLICADO" && estado !== "SIN_CAMBIOS";
      return <li key={t} className={`${hecho ? "hecho" : ""} ${activo ? "activo" : ""} ${estado === "RECHAZADO" ? "rechazado" : ""}`}>
        <span className="punto">{hecho ? "✓" : i + 1}</span><b>{t}</b><small>{i === 3 && estado === "SIN_CAMBIOS" ? "No aplica: sin novedades" : d}</small></li>;
    })}
  </ol>;
}

const ETIQUETAS = { filas_lote: "Filas del lote", repetidas_lote: "Repetidas en el lote", nuevas: "Nuevas", corregidas: "Corregidas",
  sin_cambio: "Sin cambio", silver_antes: "Filas en Silver antes", inserted: "Insertadas en Gold", updated: "Actualizadas en Gold",
  unchanged: "Sin cambio en Gold", deleted: "Eliminadas", affected_keys: "Claves afectadas", rows_before: "Filas Gold antes",
  rows_after_candidate: "Filas Gold después" };

function Conteos({ datos, testid }) {
  const filas = Object.entries(datos || {}).filter(([, v]) => typeof v === "number");
  if (!filas.length) return null;
  return <div className="conteos" data-testid={testid}>{filas.map(([k, v]) => <div key={k}><b>{fnum(v, 0)}</b><span>{ETIQUETAS[k] ?? k.replaceAll("_", " ")}</span></div>)}</div>;
}

function VistaPrevia({ filas }) {
  const T = useT();
  const valores = useMemo(() => [...new Set(filas.map((f) => f.nemonico))], [filas]);
  const [sel, elegir] = useState("");
  const valor = valores.includes(sel) ? sel : valores[0];
  if (!valor) return null;
  const datos = filas.filter((f) => f.nemonico === valor).sort((a, b) => (a.fecha < b.fecha ? -1 : 1));
  return <Panel titulo="Vista previa del archivo" sub="primeras filas normalizadas">
    <div className="row" style={{ alignItems: "flex-end" }}><Select label="Valor" value={valor} options={valores} onChange={elegir} /></div>
    {datos.length > 1 && <ResponsiveContainer width="100%" height={200}><LineChart data={datos} margin={{ top: 12, right: 16 }}>
      <CartesianGrid vertical={false} stroke={T.grid} /><XAxis dataKey="fecha" tickFormatter={(f) => ffecha(f, { corta: true })} minTickGap={40} tickLine={false} />
      <YAxis domain={["auto", "auto"]} width={60} tickLine={false} axisLine={false} />
      <Tooltip content={({ active, payload }) => active && payload?.[0] ? <TooltipCaja titulo={ffecha(payload[0].payload.fecha)} filas={[["Cierre", fnum(payload[0].payload.precio_cierre)]]} /> : null} />
      <Line dataKey="precio_cierre" name="Precio de cierre" stroke={T.price} strokeWidth={2} dot={{ r: 4 }} isAnimationActive={false} />
    </LineChart></ResponsiveContainer>}
    <div className="tablewrap"><table className="t"><thead><tr>{["Fecha", "Valor", "Apertura", "Máximo", "Mínimo", "Cierre anterior", "Cierre", "Monto"].map((t) => <th key={t}>{t}</th>)}</tr></thead>
      <tbody>{datos.map((f) => <tr key={f.fecha}><td>{ffecha(f.fecha)}</td><td>{f.nemonico}</td><td className="mono">{fnum(f.precio_apertura)}</td>
        <td className="mono">{fnum(f.precio_maximo)}</td><td className="mono">{fnum(f.precio_minimo)}</td><td className="mono">{fnum(f.precio_anterior)}</td>
        <td className="mono">{fnum(f.precio_cierre)}</td><td className="mono">{fnum(f.monto_negociado)}</td></tr>)}</tbody></table></div>
  </Panel>;
}

function Informe({ informe }) {
  return <div className="stack" style={{ gap: 6 }}>
    <p>{fnum(informe.recibidos, 0)} registros recibidos · {fnum(informe.claves_unicas ?? informe.recibidos, 0)} claves fecha+valor únicas ·
      {" "}{fnum(informe.duplicados, 0)} duplicados idénticos · {fnum(informe.valores, 0)} valores
      {informe.fecha_min && <> · fechas {ffecha(informe.fecha_min)} → {ffecha(informe.fecha_max)}</>}.</p>
    {informe.fuente && <p className="dim">Fuente detectada <b>{informe.fuente}</b>{informe.preflight_id && <> · preflight_id <code>{informe.preflight_id}</code></>}
      {informe.monedas_bvl && <> · monedas {Object.entries(informe.monedas_bvl).map(([m, n]) => `${m} ${n}`).join(", ")}</>}</p>}
    {informe.errores?.map((e, i) => <p key={i} role="alert" className="error-linea">{e}</p>)}
    {informe.advertencias?.length > 0 && <details className="interpretacion"><summary>{informe.advertencias.length} advertencia(s) de controles adicionales</summary>
      <ul>{informe.advertencias.map((a, i) => <li key={i}>{a}</li>)}</ul></details>}
  </div>;
}

export function Carga({ ir, salud }) {
  const [archivo, elegir] = useState(null);
  const [informe, setInforme] = useState(null);
  const [envio, setEnvio] = useState(null);
  const [error, fallo] = useState(null);
  const [ocupado, trabajar] = useState("");
  const habilitada = !!salud?.ingesta_habilitada;

  async function correr(tipo, fn) {
    trabajar(tipo); fallo(null);
    try { await fn(); } catch (e) { fallo(e); } finally { trabajar(""); }
  }
  const validar = () => correr("validar", async () => { setEnvio(null); setInforme(await enviarArchivo("ingesta/validar", archivo)); });
  const enviar = () => correr("enviar", async () => {
    const r = await enviarArchivo("ingesta/cotizaciones-json", archivo);
    guardarRun(r);
    setEnvio(r);
  });
  const id = envio?.seguimiento_id ?? envio?.run_id;

  return <section className="stack">
    <Intro icono={Upload} pregunta="Cargar cotizaciones"
      respuesta="Sube el JSON original de cotizaciones (SMV o boletín BVL, lista «Resultado»). Se valida con la prevalidación oficial F8; al enviarlo, el backend deposita el original en el landing de Bronze sin sobrescribir nada."
      como={["Validar no guarda nada.",
        "Enviar deja el archivo en el landing. La orquestación aprobada por Quality lo promueve a Bronze, asigna el run_id y lo procesa.",
        "La web no escribe en Silver ni Gold, no genera run_id oficiales ni autoriza publicaciones."]} />
    {salud && !habilitada && <Aviso tipo="warn" titulo="Envío deshabilitado (modo solo lectura)">
      El backend lee BigQuery sin landing configurado. Puedes validar archivos; el envío se activa en el despliegue con BVL_ENV=gcp y BRONZE_LANDING_BUCKET.</Aviso>}
    <Panel titulo="Archivo de cotizaciones" sub={`JSON · máximo ${Math.round((salud?.limite_mib ?? 25))} MiB`}>
      <label className="archivo">Selecciona el archivo .json
        <input type="file" accept=".json,application/json" data-testid="archivo" disabled={!!ocupado}
          onChange={(e) => { elegir(e.target.files[0] ?? null); setInforme(null); setEnvio(null); fallo(null); }} /></label>
      <div className="row">
        <button className="btn" disabled={!archivo || !!ocupado} onClick={validar} data-testid="validar">{ocupado === "validar" ? "Validando…" : "Validar archivo"}</button>
        <button className="btn primary" disabled={!archivo || !informe?.valido || !habilitada || !!ocupado || !!envio} onClick={enviar} data-testid="enviar">
          {ocupado === "enviar" ? "Enviando…" : "Enviar a procesamiento"}</button>
      </div>
    </Panel>
    {error && <Aviso error={error} />}
    {informe && !envio && <Panel titulo={informe.valido ? "Archivo válido" : "Archivo rechazado"} sub={informe.nombre}
      derecha={<span className="badge">{informe.valido ? "PREVALIDADO · NO INGESTADO" : "RECHAZADO"}</span>}>
      <Informe informe={informe} />
    </Panel>}
    {envio && <Panel titulo={envio.estado === "RECHAZADO" ? "Lote rechazado" : envio.repetido ? "Este archivo ya fue recibido" : "Lote recibido"}
      sub={envio.nombre_archivo} derecha={<EstadoBadge estado={envio.estado} />}>
      <Ciclo estado={envio.estado} validado={envio.estado !== "RECHAZADO"} />
      {id && <p>{envio.run_id ? "run_id" : "Identificador de seguimiento (preflight_id)"} <code data-testid="run-id">{id}</code>
        {!envio.run_id && envio.preflight_id && <span className="dim"> · el run_id oficial lo asignará la orquestación</span>}</p>}
      {envio.motivo && <p role="alert" className="error-linea">{envio.motivo}</p>}
      {envio.landing_uri && <p className="dim">Original en {envio.landing_uri}{envio.generation && <> · generación {envio.generation}</>}</p>}
      {id && <button className="btn primary" onClick={() => ir("lotes", { lote: id })}>Seguir el procesamiento →</button>}
    </Panel>}
    {informe?.vista_previa?.length > 0 && <VistaPrevia filas={informe.vista_previa} />}
  </section>;
}

function Etapas({ etapas }) {
  if (!etapas?.length) return null;
  return <ol className="etapas" data-testid="etapas">{etapas.map((e, i) => {
    const ok = ["OK", "SIN_CAMBIOS", "STAGING_VALIDADO_NO_PUBLICADO", "BIGQUERY_COMMITTED"].includes(e.estado);
    const mal = ["RECHAZADO", "FALLIDO", "FALLO", "BLOQUEADO_CORRECCIONES"].includes(e.estado);
    const Icono = ok ? CheckCircle2 : mal ? ShieldAlert : e.estado === "OMITIDO" ? MinusCircle : Clock3;
    const extra = Object.fromEntries(Object.entries(e).filter(([k, v]) => !["etapa", "estado", "detalle", "motivo", "conteos"].includes(k) && typeof v === "number"));
    return <li key={i}><strong><Icono size={13} /> {String(e.etapa).replaceAll("_", " ")}</strong>
      <span>{e.estado}{(e.detalle || e.motivo) && ` · ${e.detalle ?? e.motivo}`}</span>
      <Conteos datos={{ ...extra, ...(e.conteos || {}) }} /></li>;
  })}</ol>;
}

export function Seguimiento({ nav, setNav, ir, onPublicado }) {
  const [rev, cambiar] = useState(0);
  const [manual, setManual] = useState("");
  const runs = runsGuardados();
  const runId = nav.lote ?? runs[0]?.run_id;
  const { data, error, cargando } = useApi(`ingesta/estado/${encodeURIComponent(runId ?? "")}`, {}, { activo: !!runId, version: rev });
  useEffect(() => {
    if (!data || !["EN_PROCESO", "RECIBIDO", "PROCESADO"].includes(data.estado)) return undefined;
    const t = setInterval(() => { if (!document.hidden) cambiar((n) => n + 1); }, 15000);
    return () => clearInterval(t);
  }, [data?.estado, runId]);
  // Al confirmarse la publicación, se vacían las cachés del backend para que Mercado, Analítica y
  // Predicciones lean el Gold recién publicado sin recargar a mano.
  const anterior = useRef({});
  const [actualizado, setActualizado] = useState(false);
  useEffect(() => {
    if (!data?.estado) return;
    const previo = anterior.current[runId];
    anterior.current[runId] = data.estado;
    if (data.estado === "PUBLICADO" && previo && previo !== "PUBLICADO") {
      fetch("/api/refrescar", { method: "POST" }).then(() => { setActualizado(true); onPublicado?.(); }).catch(() => {});
    }
  }, [data?.estado, runId]);
  const opciones = [...new Set([runId, ...runs.map((r) => r.run_id)].filter(Boolean))];
  const g = data?.gold, s = data?.silver;

  return <section className="stack">
    <Intro icono={Workflow} pregunta="Seguimiento del procesamiento"
      respuesta="Cada lote pasa por Validado → Recibido → Procesado → Publicado. El estado sale de los recibos oficiales del pipeline (landing, Silver F8, Gold y BigQuery) y se actualiza solo cada 15 s mientras no termina." />
    <div className="row" style={{ alignItems: "flex-end" }}>
      {opciones.length > 0 && <Select label="Lote" value={runId} options={opciones} style={{ minWidth: 280 }} testid="lote"
        format={(id) => { const r = runs.find((x) => x.run_id === id); return r ? `${r.nombre || id} · ${String(r.creado).slice(0, 16).replace("T", " ")}` : id; }}
        onChange={(id) => setNav((n) => ({ ...n, lote: id }))} />}
      <Field label="Consultar por run_id o preflight_id">
        <input className="input" value={manual} onChange={(e) => setManual(e.target.value.trim())} placeholder="run_id oficial o preflight_id" data-testid="run-manual" />
      </Field>
      <button className="btn" disabled={!manual} onClick={() => { setNav((n) => ({ ...n, lote: manual })); setManual(""); }}>Consultar</button>
      <div className="spacer" />
      <button className="btn" disabled={!runId} onClick={() => cambiar((n) => n + 1)}>{cargando ? "Consultando…" : "Actualizar estado"}</button>
    </div>
    {!runId && <p>Aún no hay lotes enviados desde este navegador. Empieza en Cargar datos o consulta un run_id.</p>}
    {error && <Aviso error={error} />}
    {data && <>
      <Panel titulo={data.nombre_archivo ?? data.run_id ?? data.seguimiento_id} sub={data.run_id ? `run_id ${data.run_id}` : `preflight_id ${data.seguimiento_id}`}
        derecha={<EstadoBadge estado={data.estado} />}>
        <Ciclo estado={data.estado} validado={data.fase !== "VALIDACION_ENTRADA" && data.fase !== "PREVALIDACION_F8"} />
        <p>Fase <b>{String(data.fase ?? "—").replaceAll("_", " ")}</b>
          {data.solicitado_utc && <> · recibido {String(data.solicitado_utc).slice(0, 19).replace("T", " ")} UTC</>}
          {data.consultado_utc && <> · consultado {String(data.consultado_utc).slice(11, 19)} UTC</>}</p>
        {data.motivo && <Aviso tipo={data.estado === "RECHAZADO" ? "error" : "info"} titulo={data.estado === "RECHAZADO" ? "Motivo" : "Pendiente"}>{data.motivo}</Aviso>}
        {actualizado && <Aviso tipo="info" titulo="Indicadores actualizados">Gold confirmó la publicación: Mercado, Analítica y Predicciones ya leen los datos nuevos.</Aviso>}
        {data.estado === "PROCESADO" && <Aviso tipo="warn" titulo="Aún no publicado">Los datos de este lote no se muestran como disponibles en Gold/BigQuery hasta la confirmación oficial de publicación.</Aviso>}
        {data.informe && <Informe informe={data.informe} />}
        {data.workflow && <p className="dim">Workflow: {data.workflow.estado}{data.workflow.paso ? ` · paso ${data.workflow.paso}` : ""}{data.workflow.error ? ` · ${data.workflow.error}` : ""}</p>}
        <div className="row">
          <button className="btn" onClick={() => ir("mercado", { run_id: data.seguimiento_id ?? data.run_id })} disabled={data.estado !== "PUBLICADO" && !(data.estado === "PROCESADO" && !data.gold)}>
            Ver antes vs. después en Mercado →</button>
          {data.estado === "PUBLICADO" && <button className="btn" onClick={() => ir("alertas")}>Ver predicciones →</button>}
        </div>
      </Panel>
      <Etapas etapas={data.etapas} />
      {s && <Panel titulo="Resultado Silver F8" sub={`${s.estado_oficial} · intento ${s.attempt_id}`}>
        <Conteos datos={s.conteos} testid="conteos-silver" />
        <p className="dim">Recibo {s.uri} · generación {s.generation}{s.particiones ? ` · ${s.particiones} particiones en staging` : ""}</p>
      </Panel>}
      {g && <Panel titulo="Resultado Gold incremental" sub={`${g.status} · ${g.product ?? "mercado_valor_diario"}`}>
        <Conteos datos={g.metrics} testid="conteos-gold" />
        <p>Versión anterior <code>{g.previous_gold_version ?? "—"}</code> → aplicada <code>{g.applied_gold_version ?? "—"}</code> · vigente en BigQuery <code>{g.version_gold_bigquery ?? "—"}</code></p>
        <p className="dim">Quality verificado: {g.quality_verified ? "sí" : "no"} · BigQuery confirmado: {g.bigquery_committed ? "sí" : "no"} · visible en producción: {g.visible_as_production ? "sí" : "no"}</p>
      </Panel>}
      {data.ml?.length > 0 && <Panel titulo="Corridas ML de este run_id">
        <div className="tablewrap"><table className="t"><thead><tr>{["Capa", "Intento", "Modelo", "Estado", "Fecha UTC", "F1 ALTO", "F1 baseline"].map((t) => <th key={t}>{t}</th>)}</tr></thead>
          <tbody>{data.ml.map((c, i) => <tr key={i}><td>{c.capa}</td><td>{c.attempt_id ?? "—"}</td><td>{c.modelo_version}</td><td>{c.estado}</td>
            <td>{String(c.fecha_ejecucion_utc ?? "").slice(0, 19).replace("T", " ")}</td><td className="mono">{fnum(c.f1_clase_minoritaria, 3)}</td>
            <td className="mono">{fnum(c.f1_baseline_minoritaria, 3)}</td></tr>)}</tbody></table></div>
      </Panel>}
    </>}
  </section>;
}
