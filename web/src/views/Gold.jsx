import { useState } from "react";
import { Building2 } from "lucide-react";
import { Area, AreaChart, Bar, BarChart, CartesianGrid, Cell, ReferenceLine, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { useApi } from "../api";
import { fcorto, ffecha, fnum, fpct } from "../format";
import { useT } from "../theme";
import { Aviso, DateField, Intro, Kpi, Panel, Select, TooltipCaja } from "../components/ui";

export function Empresas({base,rev,ml=true}) {
  const T=useT();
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
  const propias=filas.filter(r=>r.nombre_empresa===nombre).sort((x,y)=>String(x.periodo).localeCompare(String(y.periodo)));
  const u=propias.at(-1);
  const deuda=u && u.activo_total ? u.pasivo_total/u.activo_total : null;
  const conPerdida=propias.filter(r=>r.utilidad_neta<0).length;
  return <section className="stack">
    <Intro icono={Building2} pregunta="¿Cómo están las finanzas de cada empresa?"
      respuesta="Qué tenía la empresa (activos), cuánto debía (deudas) y cuánto ganó o perdió en cada trimestre, según sus informes financieros a la SMV."
      como={["Elige la empresa. Cada trimestre corresponde al último informe publicado hasta la fecha elegida.",
        "Las cifras están en la moneda y unidad del informe; no se convierten.",
        "Los resultados trimestrales son acumulados del ejercicio (T4 = año completo)."]} />
    <div className="row" style={{alignItems:"flex-end"}}>
      <Select label="Empresa" options={nombres} value={nombre || ""} onChange={elegir} style={{flex:"1 1 340px",maxWidth:560}}/>
      {ml ? <Select label="Información disponible al" options={opciones} value={corte || ""} format={ffecha} onChange={setFecha}/>
      : <DateField label="Información disponible al" value={corte} max={hoy} onChange={setFecha} testid="fecha-empresas"/>}
    </div>
    {data && !filas.length && <Aviso tipo="info" titulo="Sin informes">No hay informes financieros publicados en Gold hasta esa fecha.</Aviso>}
    {(error || fechas.error) && <Aviso error={error || fechas.error}/>}
    {u && <div className="grid g-kpi">
      <Kpi i={0} label={`Activos · ${u.periodo}`} color={T.cat[0]} pie={`lo que tiene la empresa · ${u.moneda}`}>{fcorto(u.activo_total)}</Kpi>
      <Kpi i={1} label={`Deudas · ${u.periodo}`} color={T.cat[1]} pie={deuda==null ? "pasivo total" : `${fpct(deuda)} de sus activos`}>{fcorto(u.pasivo_total)}</Kpi>
      <Kpi i={2} label={`Ganancia neta · ${u.periodo}`} color={u.utilidad_neta>=0 ? T.pos : T.neg} pie={u.utilidad_neta>=0 ? "reportó utilidad" : "reportó pérdida"}>{fcorto(u.utilidad_neta)}</Kpi>
      <Kpi i={3} label="Trimestres con pérdida" color={T.neg} pie={`de ${propias.length} informes`}>{conPerdida}</Kpi>
    </div>}
    {propias.length>1 && <Panel titulo="¿Ganó o perdió dinero en cada trimestre?" sub={`ganancia neta · ${u?.moneda ?? ""} · azul = utilidad, rojo = pérdida`}>
      <div style={{height:240}} data-testid="empresa-utilidad"><ResponsiveContainer><BarChart data={propias} margin={{top:8,right:8,left:0,bottom:0}}>
        <CartesianGrid stroke={T.grid} vertical={false}/>
        <XAxis dataKey="periodo" tickLine={false} axisLine={{stroke:T.axis}} tick={{fill:T.ink2,fontSize:11}} minTickGap={16}/>
        <YAxis tickLine={false} axisLine={false} width={64} tick={{fill:T.ink2,fontSize:11}} tickFormatter={fcorto}/>
        <ReferenceLine y={0} stroke={T.axis}/>
        <Tooltip cursor={{fill:T.cursorFill}} content={({active,payload})=>active && payload?.[0] ? <TooltipCaja titulo={payload[0].payload.periodo}
          filas={[["Ganancia neta",fnum(payload[0].payload.utilidad_neta)],["Activos",fnum(payload[0].payload.activo_total)],["Deudas",fnum(payload[0].payload.pasivo_total)]]}/> : null}/>
        <Bar dataKey="utilidad_neta" maxBarSize={22} isAnimationActive={false}>{propias.map((r,i)=><Cell key={i} fill={r.utilidad_neta>=0 ? T.pos : T.neg}/>)}</Bar>
      </BarChart></ResponsiveContainer></div>
      <p className="lee"><b>Lo que muestra:</b> {conPerdida===0 ? <>la empresa reportó utilidad en <b>todos</b> sus {propias.length} trimestres.</> : <>tuvo pérdida en <b>{conPerdida}</b> de {propias.length} trimestres.</>} {deuda!=null && <>Hoy sus deudas equivalen al <b>{fpct(deuda)}</b> de sus activos{deuda>=1 ? ", es decir, debe más de lo que tiene" : ""}.</>}</p>
    </Panel>}
    {propias.length>0 && <details className="market-details"><summary>Ver todos los informes de {nombre} <span>{propias.length} trimestres</span></summary>
    <div className="tablewrap"><table className="t"><thead><tr>{["Periodo","RUC","Moneda","Activos","Deudas","Ganancia neta"].map(t=><th key={t}>{t}</th>)}</tr></thead>
    <tbody>{[...propias].reverse().map(r=><tr key={r.id_registro}><td>{r.periodo}</td><td>{r.ruc}</td><td>{r.moneda}</td><td className="mono">{fnum(r.activo_total)}</td><td className="mono">{fnum(r.pasivo_total)}</td><td className="mono">{fnum(r.utilidad_neta)}</td></tr>)}</tbody></table></div></details>}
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
