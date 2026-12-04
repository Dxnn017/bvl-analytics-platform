import { useEffect, useRef, useState } from "react";

export class ErrorApi extends Error {
  constructor(mensaje, tipo, status, cuerpo = null) {
    super(mensaje);
    this.tipo = tipo;
    this.status = status;
    this.cuerpo = cuerpo;
  }
}

const SIN_CONEXION = "No se pudo conectar con el backend. ¿Está corriendo «python -m backend.api»?";

async function leer(r, ruta) {
  let cuerpo = null;
  try { cuerpo = await r.json(); } catch { /* respuesta no JSON */ }
  if (!r.ok) {
    const detalle = Array.isArray(cuerpo?.detail) ? cuerpo.detail.map((d) => d.msg).join("; ") : cuerpo?.detail;
    throw new ErrorApi(cuerpo?.error ?? cuerpo?.motivo ?? detalle ?? `Error ${r.status} al consultar ${ruta}.`,
      cuerpo?.tipo ?? "http", r.status, cuerpo);
  }
  return cuerpo;
}

/** GET /api/<ruta>?params. Las lecturas nunca entrenan, predicen ni escriben en Silver/Gold. */
export async function pedir(ruta, params = {}, signal) {
  const q = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) if (v !== undefined && v !== null && v !== "") q.set(k, v);
  let r;
  try {
    r = await fetch(`/api/${ruta}?${q}`, { signal, headers: { Accept: "application/json" } });
  } catch (e) {
    if (e.name === "AbortError") throw e;
    throw new ErrorApi(SIN_CONEXION, "conexion", 0);
  }
  return leer(r, ruta);
}

/** POST multipart con el archivo (campo `archivo`), p. ej. ingesta/validar o ingesta/cotizaciones-json. */
export async function enviarArchivo(ruta, archivo) {
  const datos = new FormData();
  datos.append("archivo", archivo, archivo.name);
  let r;
  try {
    r = await fetch(`/api/${ruta}`, { method: "POST", body: datos, headers: { Accept: "application/json" } });
  } catch {
    throw new ErrorApi(SIN_CONEXION, "conexion", 0);
  }
  // 422 de la ingesta = lote rechazado con manifiesto: se devuelve como resultado, no como fallo.
  if (r.status === 422) {
    const cuerpo = await r.json().catch(() => null);
    if (cuerpo?.estado === "RECHAZADO") return cuerpo;
    throw new ErrorApi(cuerpo?.error ?? "El archivo no es válido.", cuerpo?.tipo ?? "parametro", 422, cuerpo);
  }
  return leer(r, ruta);
}

/**
 * Hook de lectura: { data, error, cargando }. Conserva el último dato mientras recarga
 * (las transiciones no parpadean) y cancela peticiones obsoletas.
 */
export function useApi(ruta, params, { activo = true, version = 0 } = {}) {
  const [estado, setEstado] = useState({ data: null, error: null, cargando: activo });
  const clave = JSON.stringify(params);
  const ultimo = useRef(null);
  useEffect(() => {
    if (!activo) return undefined;
    const ctrl = new AbortController();
    setEstado((s) => ({ ...s, cargando: true }));
    pedir(ruta, params, ctrl.signal)
      .then((data) => { ultimo.current = data; setEstado({ data, error: null, cargando: false }); })
      .catch((error) => { if (error.name !== "AbortError") setEstado({ data: null, error, cargando: false }); });
    return () => ctrl.abort();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [ruta, clave, activo, version]);
  return estado;
}

// Solicitudes de ingesta enviadas desde este navegador (solo sus run_id; el estado vive en el backend).
const CLAVE_RUNS = "bvl-runs";
export function runsGuardados() {
  try { return JSON.parse(localStorage.getItem(CLAVE_RUNS) || "[]"); } catch { return []; }
}
export function guardarRun(run) {
  // seguimiento_id = preflight_id (GCP: el run_id oficial lo asigna la orquestación) o run_id (local).
  const id = run.seguimiento_id ?? run.run_id;
  if (!id) return runsGuardados();
  const otros = runsGuardados().filter((r) => r.run_id !== id);
  const lista = [{ run_id: id, nombre: run.nombre_archivo ?? run.nombre ?? "", creado: run.solicitado_utc ?? new Date().toISOString() }, ...otros].slice(0, 30);
  try { localStorage.setItem(CLAVE_RUNS, JSON.stringify(lista)); } catch { /* sin almacenamiento */ }
  return lista;
}
