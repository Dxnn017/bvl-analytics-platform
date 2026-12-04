import { useEffect, useRef, useState } from "react";
import { AnimatePresence, motion } from "motion/react";
import { Loader2, Send, Sparkles, Trash2, X } from "lucide-react";

// Preguntas sugeridas según la vista en la que está el usuario.
const SUGERENCIAS = {
  mercado: ["¿Cómo estuvo el mercado en la última sesión?", "¿Qué significa la volatilidad 20d?", "¿Qué cambió con la última carga?"],
  analitica: ["¿Qué tendencias muestra el mercado este año?", "¿Cómo leo el gráfico riesgo-retorno?"],
  resumen: ["¿Qué valores debería mirar hoy y por qué?", "¿Qué significa el score de riesgo?", "¿Hay más valores en ALTO que antes?"],
  valor: ["¿Por qué este valor tiene esa clase de riesgo?", "¿Cómo ha evolucionado su riesgo?"],
  alertas: ["¿Cuántas alertas acertaron últimamente?", "¿Qué es una falsa alarma?"],
  desempeno: ["¿Qué tan confiable es el modelo?", "¿Qué significa el lift?", "¿Puedo usarlo para decidir?"],
  modelo: ["¿Qué variables usa el modelo?", "¿Cómo se define la clase ALTO?"],
  empresas: ["¿Qué información financiera muestra esta vista?"],
  carga: ["¿Qué formato debe tener el archivo?", "¿Qué pasa cuando subo un archivo?"],
  lotes: ["¿Cómo terminó mi última carga?", "¿Qué significa la cuarentena?"],
};
const GENERALES = ["¿Qué muestra esta vista?", "¿Qué valores debería mirar hoy?", "¿Qué tan confiable es el modelo?"];

// Markdown mínimo y seguro: escapa HTML y solo interpreta **negrita**, *cursiva*, `código`, títulos y viñetas.
function Texto({ texto }) {
  const lineas = texto.split("\n");
  const inline = (s, k) => {
    const partes = s.split(/(\*\*[^*]+\*\*|\*[^*]+\*|`[^`]+`)/g).filter(Boolean);
    return partes.map((p, i) => p.startsWith("**") ? <b key={`${k}-${i}`}>{p.slice(2, -2)}</b>
      : p.startsWith("`") ? <code key={`${k}-${i}`}>{p.slice(1, -1)}</code>
        : p.startsWith("*") && p.length > 2 ? <i key={`${k}-${i}`}>{p.slice(1, -1)}</i> : p);
  };
  const out = [];
  let lista = [];
  const cerrar = () => { if (lista.length) { out.push(<ul key={`ul${out.length}`}>{lista}</ul>); lista = []; } };
  lineas.forEach((l, i) => {
    const t = l.trim();
    if (/^[-*•]\s+/.test(t)) { lista.push(<li key={i}>{inline(t.replace(/^[-*•]\s+/, ""), i)}</li>); return; }
    cerrar();
    if (!t) return;
    if (/^#{1,4}\s/.test(t)) out.push(<h4 key={i}>{inline(t.replace(/^#{1,4}\s/, ""), i)}</h4>);
    else out.push(<p key={i}>{inline(t, i)}</p>);
  });
  cerrar();
  return <>{out}</>;
}

export default function Asistente({ vista, nav }) {
  const [abierto, setAbierto] = useState(false);
  const [disponible, setDisponible] = useState(null);
  const [msgs, setMsgs] = useState(() => { try { return JSON.parse(sessionStorage.getItem("asistente") || "[]"); } catch { return []; } });
  const [texto, setTexto] = useState("");
  const [pensando, setPensando] = useState(false);
  const fin = useRef(null);

  useEffect(() => { fetch("/api/asistente/estado").then((r) => r.json()).then((d) => setDisponible(!!d.disponible)).catch(() => setDisponible(false)); }, []);
  useEffect(() => { sessionStorage.setItem("asistente", JSON.stringify(msgs.slice(-30))); fin.current?.scrollIntoView({ behavior: "smooth" }); }, [msgs, pensando]);

  if (disponible === false) return null;

  async function preguntar(p) {
    const pregunta = (p ?? texto).trim();
    if (!pregunta || pensando) return;
    setTexto("");
    const historial = msgs.filter((m) => !m.error).map(({ rol, texto }) => ({ rol, texto }));
    setMsgs((m) => [...m, { rol: "usuario", texto: pregunta }]);
    setPensando(true);
    try {
      const navPlano = Object.fromEntries(Object.entries(nav || {}).filter(([, v]) => ["string", "number"].includes(typeof v)));
      const r = await fetch("/api/asistente", { method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ pregunta, vista, historial, nav: navPlano }) });
      const d = await r.json().catch(() => ({}));
      if (!r.ok) throw new Error(d.error || `Error ${r.status}`);
      setMsgs((m) => [...m, { rol: "asistente", texto: d.respuesta, herramientas: d.herramientas }]);
    } catch (e) {
      setMsgs((m) => [...m, { rol: "asistente", texto: e.message || "No se pudo consultar al asistente.", error: true }]);
    } finally {
      setPensando(false);
    }
  }

  const sugeridas = SUGERENCIAS[vista] ?? GENERALES;
  return <>
    <button className="asistente-fab" onClick={() => setAbierto((a) => !a)} aria-label="Abrir asistente" data-testid="asistente-abrir">
      {abierto ? <X size={20} /> : <Sparkles size={20} />}<span>{abierto ? "Cerrar" : "Asistente"}</span>
    </button>
    <AnimatePresence>
      {abierto && <motion.aside className="asistente" role="dialog" aria-label="Asistente de interpretación"
        initial={{ opacity: 0, y: 16, scale: 0.98 }} animate={{ opacity: 1, y: 0, scale: 1 }} exit={{ opacity: 0, y: 16 }}
        transition={{ duration: 0.18 }}>
        <header>
          <div><b><Sparkles size={14} /> Asistente</b><small>Explica la web y ayuda a interpretar las predicciones</small></div>
          {msgs.length > 0 && <button className="icon-btn" onClick={() => setMsgs([])} title="Borrar conversación"><Trash2 size={14} /></button>}
        </header>
        <div className="asistente-msgs">
          {msgs.length === 0 && <div className="asistente-hola">
            <p>Hola. Puedo explicarte qué muestra cada vista, cómo leer una predicción, qué tan confiable es el modelo y qué valores conviene mirar.
              Leo los datos actuales de la web antes de responder.</p>
          </div>}
          {msgs.map((m, i) => <div key={i} className={`msg ${m.rol === "asistente" ? "bot" : "usuario"} ${m.error ? "error" : ""}`}>
            {m.rol === "asistente" ? <Texto texto={m.texto} /> : m.texto}
            {m.herramientas?.length > 0 && <small className="fuentes">Datos consultados: {m.herramientas.join(", ").replaceAll("_", " ")}</small>}
          </div>)}
          {pensando && <div className="msg bot pensando"><Loader2 size={14} className="gira" /> Revisando los datos…</div>}
          <div ref={fin} />
        </div>
        <div className="asistente-sug">{sugeridas.map((s) => <button key={s} className="chip-sug" disabled={pensando} onClick={() => preguntar(s)}>{s}</button>)}</div>
        <form className="asistente-input" onSubmit={(e) => { e.preventDefault(); preguntar(); }}>
          <input value={texto} onChange={(e) => setTexto(e.target.value)} maxLength={1200} placeholder="Pregunta sobre lo que ves…" aria-label="Pregunta" />
          <button className="btn primary" disabled={pensando || !texto.trim()} aria-label="Enviar"><Send size={14} /></button>
        </form>
        <small className="asistente-nota">Respuestas generadas con IA (Gemini) a partir de los datos de la web. No es una recomendación de inversión.</small>
      </motion.aside>}
    </AnimatePresence>
  </>;
}
