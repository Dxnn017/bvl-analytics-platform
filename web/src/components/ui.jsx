import { useT } from "../theme";
import { useEffect, useRef, useState } from "react";
import { animate, motion, useReducedMotion } from "motion/react";
import { AlertTriangle, Info, PlugZap, Database } from "lucide-react";
import { CLASE, RESULTADO, esNulo, fnum } from "../format";

export const aparecer = {
  initial: { opacity: 0, y: 14 },
  animate: { opacity: 1, y: 0 },
  transition: { duration: 0.45, ease: [0.22, 1, 0.36, 1] },
};

/** Número que cuenta hasta su valor al cambiar. */
export function Contador({ valor, dec = 0, suf = "", formato }) {
  const reducir = useReducedMotion();
  const [v, setV] = useState(esNulo(valor) ? null : valor);
  const prev = useRef(esNulo(valor) ? 0 : valor);
  useEffect(() => {
    if (esNulo(valor)) { setV(null); return undefined; }
    if (reducir) { setV(valor); prev.current = valor; return undefined; }
    const c = animate(prev.current, valor, { duration: 0.9, ease: [0.16, 1, 0.3, 1], onUpdate: setV });
    prev.current = valor;
    return () => c.stop();
  }, [valor, reducir]);
  if (v === null) return "—";
  return formato ? formato(v) : `${fnum(v, dec)}${suf}`;
}

export function Kpi({ label, children, ayuda, pie, color = "#3b82f6", i = 0, testid }) {
  return (
    <motion.div className="kpi" data-testid={testid} style={{ "--kc": color }} initial={{ opacity: 0, y: 16, scale: 0.98 }}
      animate={{ opacity: 1, y: 0, scale: 1 }} transition={{ delay: 0.05 * i, duration: 0.5, ease: [0.22, 1, 0.36, 1] }}>
      <div className="glow" style={{ background: color }} />
      <div className="lbl">{label}{ayuda && <span className="info" title={ayuda}><Info size={12} /></span>}</div>
      <div className="val">{children}</div>
      {pie && <div className="foot">{pie}</div>}
    </motion.div>
  );
}

export function ClaseBadge({ clase, mini = false }) {
  if (!clase) return <span className="dim">Sin predicción</span>;
  const c = CLASE[clase];
  return (
    <span className="badge" title={c.def} style={{ color: c.color, borderColor: `${c.color}55`, background: `${c.color}14`, padding: mini ? "3px 6px" : undefined }}>
      <span className="g">{c.glifo}</span>{clase}
    </span>
  );
}

export function ResultadoBadge({ resultado }) {
  const r = RESULTADO[resultado];
  if (!r) return null;
  const tenue = resultado === "Sin alerta ni movimiento alto" || resultado === "Pendiente de evaluación";
  return (
    <span className="res" style={{ color: tenue ? "var(--ink2)" : r.color }}>
      <span className="mono" style={{ width: 12, textAlign: "center" }}>{r.glifo}</span>{resultado}
    </span>
  );
}

export function Field({ label, children, style }) {
  return <label className="field" style={style}><span>{label}</span>{children}</label>;
}

export function Select({ label, value, onChange, options, format = (o) => o, style, testid }) {
  const idx = options.findIndex((o) => JSON.stringify(o) === JSON.stringify(value));
  return (
    <Field label={label} style={style}>
      <select className="input" data-testid={testid} value={idx < 0 ? "" : idx} onChange={(e) => onChange(options[Number(e.target.value)])}>
        {options.map((o, i) => <option key={i} value={i}>{format(o)}</option>)}
      </select>
    </Field>
  );
}

export function DateField({ label, value, onChange, min, max, testid }) {
  return (
    <Field label={label}>
      <input className="input" type="date" data-testid={testid} value={value ?? ""} min={min} max={max}
        onChange={(e) => e.target.value && onChange(e.target.value)} />
    </Field>
  );
}

export function Panel({ titulo, sub, children, derecha, style, delay = 0 }) {
  return (
    <motion.section className="panel" style={style} initial={{ opacity: 0, y: 18 }} animate={{ opacity: 1, y: 0 }}
      transition={{ delay, duration: 0.5, ease: [0.22, 1, 0.36, 1] }}>
      {(titulo || derecha) && (
        <div className="row" style={{ marginBottom: 12 }}>
          <h3 className="ptitle" style={{ margin: 0 }}>{titulo}{sub && <span className="sub">· {sub}</span>}</h3>
          <div className="spacer" />{derecha}
        </div>
      )}
      {children}
    </motion.section>
  );
}

export function Skeleton({ h = 120, style }) {
  return <div className="sk" style={{ height: h, ...style }} aria-hidden="true" />;
}

const ICONO = { conexion: PlugZap, muestra: Database };

export function Aviso({ error, tipo = "error", titulo, children }) {
  const Icono = (error && ICONO[error.tipo]) || (tipo === "info" ? Info : AlertTriangle);
  const tt = titulo ?? (error?.tipo === "muestra" ? "Muestra aún no generada" : error?.tipo === "conexion"
    ? "Sin conexión con la API" : error?.tipo === "parametro" ? "Filtro inválido" : error ? "Error del conector" : "");
  return (
    <motion.div className={`alert ${tipo === "error" ? "" : tipo}`} role={tipo === "error" ? "alert" : "status"} {...aparecer}>
      <Icono size={18} style={{ flexShrink: 0, marginTop: 1, color: tipo === "warn" ? "var(--amber-ink)" : tipo === "info" ? "var(--accent)" : "var(--red)" }} />
      <div><h4>{tt}</h4><p>{error?.message ?? children}</p></div>
    </motion.div>
  );
}

export function TooltipCaja({ titulo, filas }) {
  return (
    <div className="tt">
      {titulo && <h5>{titulo}</h5>}
      {filas.filter(Boolean).map(([k, v]) => <div className="r" key={k}><span>{k}</span><b>{v}</b></div>)}
    </div>
  );
}

/** Marcador por forma: el color nunca va solo. */
export function Forma({ cx, cy, forma = "circle", color, size = 7, stroke, ring = false }) {
  const T = useT();
  stroke = stroke ?? T.surface;
  if (cx == null || cy == null || Number.isNaN(cy)) return null;
  if (ring) return <circle cx={cx} cy={cy} r={11} fill="none" stroke={T.ink} strokeWidth={1.6} />;
  if (forma === "square") return <rect x={cx - size} y={cy - size} width={size * 2} height={size * 2} rx={1.5} fill={color} stroke={stroke} strokeWidth={1.5} />;
  if (forma === "triangle") {
    const s = size * 1.25;
    return <path d={`M${cx},${cy - s} L${cx + s},${cy + s * 0.8} L${cx - s},${cy + s * 0.8} Z`} fill={color} stroke={stroke} strokeWidth={1.5} strokeLinejoin="round" />;
  }
  return <circle cx={cx} cy={cy} r={size} fill={color} stroke={stroke} strokeWidth={1.5} />;
}

/** Encabezado de vista: qué pregunta responde y cómo leerla, en lenguaje simple. */
export function Intro({ icono: Icono, pregunta, respuesta, como = [] }) {
  const [abierto, setAbierto] = useState(false);
  return (
    <motion.div className="intro" {...aparecer}>
      <div className="ico">{Icono && <Icono size={20} />}</div>
      <div style={{ flex: 1 }}>
        <h2>{pregunta}</h2>
        {(abierto || !como.length) && <p>{respuesta}</p>}
        {como.length > 0 && (
          <>
            <button className="linkbtn" style={{ marginTop: 6 }} onClick={() => setAbierto((a) => !a)} aria-expanded={abierto}>
              {abierto ? "Ocultar" : "¿Cómo leer esta vista?"}
            </button>
            {abierto && (
              <motion.ol className="como" initial={{ opacity: 0, height: 0 }} animate={{ opacity: 1, height: "auto" }}>
                {como.map((c, i) => <li key={i}>{c}</li>)}
              </motion.ol>
            )}
          </>
        )}
      </div>
    </motion.div>
  );
}

const ICONO_LECTURA = { ok: "#10b981", warn: "#ca8a04", bad: "#e5484d", info: "#3b82f6" };

/** Lectura rápida: hallazgos con su impacto y una decisión sugerida (nunca una recomendación de inversión). */
export function Lectura({ titulo = "LECTURA RÁPIDA", puntos, decision, testid }) {
  return (
    <motion.div className="lectura" data-testid={testid} initial={{ opacity: 0, y: 10 }} animate={{ opacity: 1, y: 0 }} transition={{ delay: 0.1, duration: 0.45 }}>
      <h4><Sparkle /> {titulo}</h4>
      <ul>
        {puntos.filter(Boolean).map((p, i) => (
          <motion.li key={i} initial={{ opacity: 0, x: -8 }} animate={{ opacity: 1, x: 0 }} transition={{ delay: 0.15 + i * 0.06 }}>
            <svg width="10" height="10" viewBox="0 0 10 10"><circle cx="5" cy="5" r="4" fill={ICONO_LECTURA[p.tipo ?? "info"]} /></svg>
            <span>{p.texto}</span>
          </motion.li>
        ))}
      </ul>
      {decision && <div className="decision">{decision}</div>}
    </motion.div>
  );
}

function Sparkle() {
  return <svg width="13" height="13" viewBox="0 0 24 24" fill="currentColor"><path d="M12 2l2.2 6.6L21 11l-6.8 2.4L12 20l-2.2-6.6L3 11l6.8-2.4z" /></svg>;
}


/** <details> que monta su contenido solo al abrirse: con miles de filas, lo plegado no debe costar nada. */
export function Plegable({ titulo, children, abierto: inicial = false }) {
  const [abierto, setAbierto] = useState(inicial);
  return (
    <details className="detalle-vista" open={abierto} onToggle={(e) => setAbierto(e.currentTarget.open)}>
      <summary>{titulo}</summary>
      {abierto && children}
    </details>
  );
}

/** Término con definición al pasar el mouse o enfocar con teclado (no ocupa espacio en la página). */
export function Termino({ children, def }) {
  return (
    <span className="termino" tabIndex={0} aria-label={`${typeof children === "string" ? children : ""}: ${def}`}>
      {children}<span className="tip-pop" role="tooltip">{def}</span>
    </span>
  );
}

export const DEF_RIESGO = "«Riesgo» aquí es qué tan fuerte podría moverse el precio en un solo día, al alza o a la baja. No indica si se gana o se pierde, y es una estimación del modelo, no una recomendación.";

/** Escala BAJO / MEDIO / ALTO en una línea. Pasa el mouse por cada nivel para ver un ejemplo. */
export function EscalaRiesgo({ umbralMedio = 1, umbralAlto = 2.5, horizonte = 5, testid = "escala-riesgo" }) {
  const rangos = { BAJO: `< ${fnum(umbralMedio, 0)} %`, MEDIO: `${fnum(umbralMedio, 0)}–${fnum(umbralAlto, 1)} %`, ALTO: `≥ ${fnum(umbralAlto, 1)} %` };
  return (
    <div className="escala" data-testid={testid}>
      <span className="escala-t"><Termino def={DEF_RIESGO}>¿Qué significa el riesgo?</Termino></span>
      <span className="escala-d">Mayor movimiento diario esperado, al alza o a la baja, en {horizonte} días:</span>
      <span className="escala-niveles">
        {Object.entries(CLASE).map(([k, c]) => (
          <span key={k} className="nivel" tabIndex={0} style={{ "--c": c.color }} aria-label={`${k} ${rangos[k]}: ${c.def}`}>
            <i aria-hidden="true">{c.glifo}</i><b>{k}</b><span className="mono">{rangos[k]}</span>
            <span className="tip-pop" role="tooltip">{c.def}</span>
          </span>
        ))}
      </span>
    </div>
  );
}
