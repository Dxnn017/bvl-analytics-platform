import { useState } from "react";
import { Area, AreaChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { useApi } from "../api";
import { ffecha, fnum } from "../format";
import { Aviso, DateField, Panel, Select } from "../components/ui";

export function Empresas({base,rev,ml=true}) {
  const [fecha,setFecha]=useState(""), [empresa,elegir]=useState("");
  // Con ML: fechas de corte publicadas. Sin ML: fecha libre (por defecto hoy), porque empresa_trimestre
  // filtra por fecha_ingesta y la carga histórica de Gold se ingirió después de la última cotización.
  const fechas=useApi("fechas",base,{activo:ml && !!base.version,version:rev});
  const opciones=fechas.data?.fechas || [];
  const hoy=new Date().toISOString().slice(0,10);
  const corte=ml ? (opciones.includes(fecha) ? fecha : opciones[0]) : (fecha || hoy);
  const {data,error}=useApi("empresas",{snapshot:base.snapshot,fecha:corte},{activo:!!corte,version:rev});
  const filas=data?.empresas || [];
  const nombres=[...new Set(filas.map(r=>r.nombre_empresa))].sort();
  const nombre=nombres.includes(empresa) ? empresa : nombres[0];
  return <section className="stack"><h1>Empresas</h1><p>¿Qué tenía la empresa, cuánto debía y cuánto ganó en el trimestre? Cada fila corresponde al último informe financiero publicado hasta la fecha elegida.</p>
    <div className="row" style={{alignItems:"flex-end"}}>{ml ? <Select label="Información disponible al" options={opciones} value={corte || ""} format={ffecha} onChange={setFecha}/>
      : <DateField label="Información disponible al" value={corte} max={hoy} onChange={setFecha} testid="fecha-empresas"/>}
    <Select label="Empresa" options={nombres} value={nombre || ""} onChange={elegir}/></div>
    {data && !filas.length && <Aviso tipo="info" titulo="Sin informes">No hay informes financieros publicados en Gold hasta esa fecha.</Aviso>}
    {(error || fechas.error) && <Aviso error={error || fechas.error}/>}
    {data && <Panel titulo={nombre || "Sin informes disponibles"}><div className="tablewrap"><table className="t"><thead><tr>{["Periodo","RUC","Moneda","Activos","Deudas","Ganancia neta"].map(t=><th key={t}>{t}</th>)}</tr></thead>
    <tbody>{filas.filter(r=>r.nombre_empresa===nombre).map(r=><tr key={r.id_registro}><td>{r.periodo}</td><td>{r.ruc}</td><td>{r.moneda}</td><td>{fnum(r.activo_total)}</td><td>{fnum(r.pasivo_total)}</td><td>{fnum(r.utilidad_neta)}</td></tr>)}</tbody></table></div></Panel>}
  </section>;
}

export function ContextoMercado({base,rev,corte,valores}) {
  const [seleccion,elegir]=useState("");
  const opciones=valores.map(v=>v.nemonico);
  const valor=opciones.includes(seleccion) ? seleccion : opciones[0];
  const serie=useApi("serie",{...base,nemonico:valor,hasta:corte},{activo:!!valor,version:rev});
  const gold=useApi("empresas",{snapshot:base.snapshot,fecha:corte},{version:rev});
  const volatil=valores.filter(v=>v.volatilidad_20d_pct!=null).sort((a,b)=>b.volatilidad_20d_pct-a.volatilidad_20d_pct)[0];
  return <div className="stack"><Panel titulo="¿Cómo cambió el precio?">
    <Select label="Valor de la bolsa" options={opciones} value={valor || ""} onChange={elegir}/>
    {serie.error && <Aviso error={serie.error}/>}
    {serie.data?.monedas?.length===1 && <><p>Precio de cierre en {serie.data.monedas[0]} por fecha. Cada punto muestra un precio observado.</p>
    <ResponsiveContainer width="100%" height={205}><AreaChart data={serie.data.filas}><CartesianGrid vertical={false} stroke="var(--line)"/>
      <XAxis dataKey="fecha" minTickGap={50}/><YAxis domain={["auto","auto"]}/><Tooltip/><Area name="Precio de cierre" dataKey="precio_cierre" stroke="var(--accent)" fill="var(--accent-soft)" strokeWidth={2}/></AreaChart></ResponsiveContainer></>}
    {serie.data && serie.data.monedas.length!==1 && <p>Se necesita una moneda común para comparar estos precios.</p>}
    {volatil && <p><strong>{volatil.nemonico}</strong> tuvo la mayor volatilidad del corte ({fnum(volatil.volatilidad_20d_pct)} %). Es el valor cuyos cambios diarios de precio variaron más durante la ventana de 20 días.</p>}
  </Panel>
  <details className="interpretacion"><summary>¿Cuánto negociaron las sociedades agentes de bolsa?</summary>
    <p>Las SAB son intermediarios que compran y venden valores para sus clientes. Estos son sus montos registrados para el {ffecha(corte)}.</p>
    {gold.error && <Aviso error={gold.error}/>}
    {gold.data && (gold.data.sab?.length ? <div className="tablewrap"><table className="t"><thead><tr><th>Intermediario</th><th>Monto negociado</th><th>Cobertura</th></tr></thead><tbody>{gold.data.sab.map(s=><tr key={s.codigo_sab}><td>{s.sociedad_agente_bolsa}</td><td>{fnum(s.monto_total)}</td><td>{s.estado_cobertura}</td></tr>)}</tbody></table></div> : <p>Sin registros SAB para este corte.</p>)}
  </details></div>;
}
