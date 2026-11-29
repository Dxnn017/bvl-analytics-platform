import { useMemo, useState } from "react";
import { Bar, BarChart, CartesianGrid, Cell, ComposedChart, Line, ReferenceDot, ReferenceLine, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { ffecha, fnum, fsigno } from "../format";
import { useT } from "../theme";

// Velas japonesas (OHLC) de UN valor con las columnas de Gold: precio_apertura, precio_maximo,
// precio_minimo, precio_cierre y monto_negociado. Agregación semanal/mensual del MISMO valor
// (apertura del primer día, cierre del último, máximo y mínimo del periodo, monto sumado en su moneda).
// Subida = cuerpo hueco, bajada = cuerpo relleno: la dirección no depende solo del color.

const SUBE = "#14a38b", BAJA = "#e5484d";
const AGRUPACIONES = { D: "Diario", S: "Semanal", M: "Mensual" };

function clave(fecha, modo) {
  const d = new Date(`${String(fecha).slice(0, 10)}T00:00:00Z`);
  if (modo === "M") return String(fecha).slice(0, 7);
  if (modo === "S") { const lunes = new Date(d); lunes.setUTCDate(d.getUTCDate() - ((d.getUTCDay() + 6) % 7)); return lunes.toISOString().slice(0, 10); }
  return String(fecha).slice(0, 10);
}

export function construirVelas(filas, modo = "D") {
  const validas = filas.filter((f) => [f.precio_apertura, f.precio_maximo, f.precio_minimo, f.precio_cierre].every((v) => v != null && Number.isFinite(v)))
    .sort((a, b) => (a.fecha < b.fecha ? -1 : 1));
  const grupos = new Map();
  for (const f of validas) {
    const k = clave(f.fecha, modo);
    const g = grupos.get(k);
    if (!g) grupos.set(k, { fecha: String(f.fecha).slice(0, 10), hasta: String(f.fecha).slice(0, 10), o: f.precio_apertura, h: f.precio_maximo, l: f.precio_minimo, c: f.precio_cierre, monto: f.monto_negociado ?? null, sesiones: 1 });
    else Object.assign(g, { hasta: String(f.fecha).slice(0, 10), h: Math.max(g.h, f.precio_maximo), l: Math.min(g.l, f.precio_minimo), c: f.precio_cierre,
      monto: f.monto_negociado == null ? g.monto : (g.monto ?? 0) + f.monto_negociado, sesiones: g.sesiones + 1 });
  }
  const velas = [...grupos.values()];
  velas.forEach((v, i) => {
    v.rango = [v.l, v.h];
    v.sube = v.c >= v.o;
    v.ant = i ? velas[i - 1].c : null;
    v.var = v.ant ? ((v.c - v.ant) / v.ant) * 100 : null;
    const ventana = velas.slice(Math.max(0, i - 19), i + 1);
    v.media20 = ventana.length === 20 ? ventana.reduce((s, x) => s + x.c, 0) / 20 : null;
  });
  return velas;
}

/** Forma de cada vela: Recharts entrega el rectángulo del rango [mínimo, máximo]; mecha y cuerpo se ubican en él. */
function Vela({ x, y, width, height, payload }) {
  if (!payload || height == null || !Number.isFinite(y)) return null;
  const { o, h, l, c, sube } = payload;
  const color = sube ? SUBE : BAJA;
  const yv = (v) => (h === l ? y : y + ((h - v) / (h - l)) * height);
  const cx = x + width / 2, ancho = Math.max(2, Math.min(width * 0.7, 14));
  const top = yv(Math.max(o, c)), alto = Math.max(1, Math.abs(yv(o) - yv(c)));
  return (
    <g>
      <line x1={cx} x2={cx} y1={y} y2={y + height} stroke={color} strokeWidth={1.2} />
      <rect x={cx - ancho / 2} y={top} width={ancho} height={alto} rx={1} fill={sube ? "var(--panel, transparent)" : color} fillOpacity={sube ? 1 : 0.95} stroke={color} strokeWidth={1.4} />
    </g>
  );
}

export default function Velas({ filas, moneda, nemonico }) {
  const T = useT();
  const [modo, setModo] = useState("D");
  const [media, setMedia] = useState(true);
  const [activa, setActiva] = useState(null);
  const velas = useMemo(() => construirVelas(filas, modo), [filas, modo]);
  if (velas.length < 2) return <p className="dim">No hay suficientes sesiones con apertura, máximo, mínimo y cierre para dibujar velas.</p>;
  const ultima = velas.at(-1);
  const v = (activa != null && velas[activa]) || ultima;
  const max = velas.reduce((a, b) => (b.h > a.h ? b : a)), min = velas.reduce((a, b) => (b.l < a.l ? b : a));
  const dec = ultima.c < 10 ? 3 : 2;
  const fecha = (f) => ffecha(f, { corta: modo !== "M" }).replace(/^\d+ /, modo === "M" ? "" : "$&");
  const sube = velas.filter((x) => x.sube).length;
  const mover = (e) => setActiva(e && e.activeTooltipIndex != null ? Number(e.activeTooltipIndex) : null);
  const ejeX = { dataKey: "fecha", tickLine: false, axisLine: { stroke: T.axis }, tick: { fill: T.ink2, fontSize: 11 }, minTickGap: 36, tickFormatter: fecha };

  return (
    <div data-testid="velas">
      <div className="row" style={{ gap: 14, flexWrap: "wrap", alignItems: "baseline", marginBottom: 6 }}>
        <span className="velas-ohlc" data-testid="velas-ohlc">
          <b>{nemonico}</b>
          <span>Apertura <b style={{ color: v.sube ? SUBE : BAJA }}>{fnum(v.o, dec)}</b></span>
          <span>Alto <b style={{ color: SUBE }}>{fnum(v.h, dec)}</b></span>
          <span>Bajo <b style={{ color: BAJA }}>{fnum(v.l, dec)}</b></span>
          <span>Cierre <b style={{ color: v.sube ? SUBE : BAJA }}>{fnum(v.c, dec)}</b></span>
          <span>Variación <b style={{ color: (v.var ?? 0) >= 0 ? SUBE : BAJA }}>{v.var == null ? "—" : `${fsigno(v.var)} %`}</b></span>
          <span className="dim">{modo === "D" ? ffecha(v.fecha, { larga: true }) : `${ffecha(v.fecha)} → ${ffecha(v.hasta)} · ${v.sesiones} sesiones`}</span>
        </span>
        <div className="spacer" />
        <div className="selector-grafico" role="group" aria-label="Agrupación de las velas">
          {Object.entries(AGRUPACIONES).map(([k, n]) => <button key={k} aria-pressed={modo === k} onClick={() => { setModo(k); setActiva(null); }} title={n}>{k === "D" ? "D" : k === "S" ? "S" : "M"}</button>)}
        </div>
        <label className="row" style={{ gap: 6, fontSize: 12.5 }}><input type="checkbox" checked={media} onChange={(e) => setMedia(e.target.checked)} data-testid="velas-media" /> Media 20</label>
      </div>
      <ResponsiveContainer width="100%" height={300}>
        <ComposedChart data={velas} syncId="velas" margin={{ top: 18, right: 64, left: 0, bottom: 0 }} onMouseMove={mover} onMouseLeave={() => setActiva(null)}>
          <CartesianGrid stroke={T.grid} strokeDasharray="3 3" />
          <XAxis {...ejeX} hide />
          <YAxis orientation="right" domain={["auto", "auto"]} width={56} tickLine={false} axisLine={false} tick={{ fill: T.ink2, fontSize: 11 }} tickFormatter={(x) => fnum(x, dec)} />
          <Tooltip cursor={{ stroke: T.muted, strokeDasharray: "3 3" }} content={() => null} />
          <Bar dataKey="rango" shape={<Vela />} isAnimationActive={false} />
          {media && <Line dataKey="media20" stroke={T.vol} strokeWidth={1.5} dot={false} connectNulls isAnimationActive={false} name="Media 20" />}
          <ReferenceLine y={ultima.c} stroke={T.muted} strokeDasharray="4 4"
            label={({ viewBox }) => viewBox ? (
              <g data-testid="velas-ultimo">
                <rect x={viewBox.x + viewBox.width + 2} y={viewBox.y - 9} width={58} height={18} rx={3} fill={ultima.sube ? SUBE : BAJA} />
                <text x={viewBox.x + viewBox.width + 31} y={viewBox.y + 4} textAnchor="middle" fontSize={11} fontWeight={600} fill="#fff">{fnum(ultima.c, dec)}</text>
              </g>) : null} />
          <ReferenceDot x={max.fecha} y={max.h} r={0} label={{ value: `↑ ${fnum(max.h, dec)}`, position: "top", fill: T.ink, fontSize: 11 }} />
          <ReferenceDot x={min.fecha} y={min.l} r={0} label={{ value: `↓ ${fnum(min.l, dec)}`, position: "bottom", fill: T.ink, fontSize: 11 }} />
        </ComposedChart>
      </ResponsiveContainer>
      <ResponsiveContainer width="100%" height={86}>
        <BarChart data={velas} syncId="velas" margin={{ top: 4, right: 64, left: 0, bottom: 0 }} onMouseMove={mover} onMouseLeave={() => setActiva(null)}>
          <XAxis {...ejeX} />
          <YAxis orientation="right" width={56} tickLine={false} axisLine={false} tick={{ fill: T.ink2, fontSize: 10 }} tickCount={2}
            tickFormatter={(x) => (x >= 1e6 ? `${fnum(x / 1e6, 1)} M` : x >= 1e3 ? `${fnum(x / 1e3, 0)} mil` : fnum(x, 0))} />
          <Tooltip cursor={{ fill: T.cursorFill }} content={() => null} />
          <Bar dataKey="monto" isAnimationActive={false} maxBarSize={14}>{velas.map((x, i) => <Cell key={i} fill={x.sube ? SUBE : BAJA} fillOpacity={0.45} />)}</Bar>
        </BarChart>
      </ResponsiveContainer>
      <p className="chart-sub" style={{ marginTop: 6 }}>
        {velas.length} velas {AGRUPACIONES[modo].toLowerCase()}s · {sube} al alza y {velas.length - sube} a la baja · máximo {fnum(max.h, dec)} el {ffecha(max.fecha)},
        mínimo {fnum(min.l, dec)} el {ffecha(min.fecha)} · precios en {moneda} · panel inferior: monto negociado.
        Vela hueca = cerró sobre la apertura; rellena = cerró por debajo; las mechas marcan el máximo y el mínimo.
      </p>
    </div>
  );
}
