// Formato y semántica visual compartidos. Nada de lógica analítica: eso vive en la API.

const NUM = {};
const fmt = (dec) => (NUM[dec] ??= new Intl.NumberFormat("es-ES", {
  minimumFractionDigits: dec, maximumFractionDigits: dec, useGrouping: "always",
}));

export const esNulo = (x) => x === null || x === undefined || Number.isNaN(x);
export const fnum = (x, dec = 2, suf = "") => (esNulo(x) ? "—" : `${fmt(dec).format(x)}${suf}`);
export const fpct = (x, dec = 1) => (esNulo(x) ? "n/d" : `${fmt(dec).format(100 * x)} %`);
/** 1 353 822 -> "1,4 M"; 3 489 300 000 -> "3,5 mil M" (ejes, KPIs y tablas de montos). */
export function fcorto(x) {
  if (esNulo(x)) return "—";
  const a = Math.abs(x);
  if (a >= 1e9) return `${fmt(1).format(x / 1e9)} mil M`;
  if (a >= 1e6) return `${fmt(1).format(x / 1e6)} M`;
  if (a >= 1e3) return `${fmt(1).format(x / 1e3)} mil`;
  return fmt(0).format(x);
}
export const fsigno =(x, dec = 2) => (esNulo(x) ? "—" : `${x > 0 ? "+" : ""}${fmt(dec).format(x)}`);

const MESES = ["ene", "feb", "mar", "abr", "may", "jun", "jul", "ago", "sep", "oct", "nov", "dic"];
const DIAS = ["dom", "lun", "mar", "mié", "jue", "vie", "sáb"];

/** "2024-07-02" -> ms UTC (sin desfases de zona horaria). */
export const ts = (iso) => (iso ? Date.parse(`${String(iso).slice(0, 10)}T00:00:00Z`) : null);
export const iso = (t) => new Date(t).toISOString().slice(0, 10);
export const sumarDias = (isoFecha, n) => iso(ts(isoFecha) + n * 86400000);

/** "2025-03" -> "mar 2025" */
export const fmes = (m, corto = false) => {
  if (!m) return "—";
  const [a, mm] = String(m).split("-");
  return corto ? `${MESES[Number(mm) - 1]} ${a.slice(2)}` : `${MESES[Number(mm) - 1]} ${a}`;
};

export function ffecha(v, { larga = false, corta = false } = {}) {
  if (!v && v !== 0) return "—";
  const d = new Date(typeof v === "number" ? v : ts(v));
  const dia = String(d.getUTCDate()).padStart(2, "0");
  const base = corta ? `${dia} ${MESES[d.getUTCMonth()]}` : `${dia} ${MESES[d.getUTCMonth()]} ${d.getUTCFullYear()}`;
  return larga ? `${DIAS[d.getUTCDay()]} ${base}` : base;
}
export const fdia = (v) => DIAS[new Date(typeof v === "number" ? v : ts(v)).getUTCDay()];

/** Días hábiles (lun–vie) entre dos fechas ISO, inclusive. */
export function diasHabiles(desde, hasta) {
  const out = [];
  for (let t = ts(desde); t <= ts(hasta); t += 86400000) {
    const w = new Date(t).getUTCDay();
    if (w !== 0 && w !== 6) out.push(t);
  }
  return out;
}

// Paleta validada en superficie oscura (#131c38) y clara (#ffffff); siempre con glifo/forma + texto.
export const CLASE = {
  BAJO: { color: "#3b82f6", glifo: "●○○", forma: "circle", orden: 0, texto: "Movimiento diario esperado menor a 1 %", def: "Riesgo bajo: se esperan movimientos diarios pequeños, menores a 1 %. Si el valor cuesta 100, variaría menos de 1 por día." },
  MEDIO: { color: "#ca8a04", glifo: "●●○", forma: "square", orden: 1, texto: "Movimiento diario esperado entre 1 % y 2,5 %", def: "Riesgo medio: algún día podría moverse entre 1 % y 2,5 %. Si cuesta 100, entre 1 y 2,50 en un día." },
  ALTO: { color: "#e5484d", glifo: "●●●", forma: "triangle", orden: 2, texto: "Se anticipa algún día con movimiento de 2,5 % o más", def: "Riesgo alto: algún día podría subir o bajar 2,5 % o más. Si cuesta 100, cerrar en 102,50 o más, o en 97,50 o menos." },
};

export const RESULTADO = {
  "Acierto": { color: "#10b981", glifo: "✓", forma: "circle", corto: "Acierto" },
  "Falsa alarma": { color: "#ca8a04", glifo: "✗", forma: "square", corto: "Falsa alarma" },
  "Movimiento alto sin alerta": { color: "#e5484d", glifo: "!", forma: "triangle", corto: "Alto sin alerta" },
  "Sin alerta ni movimiento alto": { color: "#7584a8", glifo: "·", forma: "circle", corto: "Sin alerta" },
  "Pendiente de evaluación": { color: "#64748b", glifo: "…", forma: "circle", corto: "Pendiente" },
};
export const RESULTADOS = Object.keys(RESULTADO);
