import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import App from "../App";
import { diasHabiles, ffecha, fnum, fpct, ts } from "../format";
import fx from "./fixtures.json";
import { construirVelas } from "../components/Velas";

const SALUD = { ok: true, env: "local", lecturas: "local", ingesta_habilitada: true, dataset_gold: "bvl-analytics-2026.gold_analytics", workflow: "orquestador_local" };
const fila = (nemonico, fecha, precio_cierre, retorno_diario_pct, volatilidad_20d_pct) =>
  ({ nemonico, fecha, precio_cierre, retorno_diario_pct, volatilidad_20d_pct, monto_negociado: 1000, moneda_referencia: "SOLES" });
const INDICADORES = {
  disponible: true, fuente: "local",
  periodo: { desde: "2024-06-01", hasta: "2024-07-02", gold_min: "2024-01-01", gold_max: "2024-07-02" },
  kpis: {
    fecha: "2024-07-02", valores_con_cotizacion: 2, valores_al_alza: 1, valores_a_la_baja: 1, valores_sin_variacion: 0,
    mayor_alza: { nemonico: "SIM1", valor: 3.1 }, mayor_baja: { nemonico: "SIM2", valor: -1.5 },
    mayor_volatilidad: { nemonico: "SIM1", valor: 2.2 }, monto_por_moneda: [{ moneda: "SOLES", monto: 2000 }],
    por_valor: [
      { nemonico: "SIM1", fecha: "2024-07-02", precio_cierre: 103.1, retorno_diario_pct: 3.1, volatilidad_20d_pct: 2.2, dias_con_cotizacion: 12, mayor_abs_retorno_pct: 3.1 },
      { nemonico: "SIM2", fecha: "2024-07-02", precio_cierre: 98.5, retorno_diario_pct: -1.5, volatilidad_20d_pct: 1.1, dias_con_cotizacion: 2, mayor_abs_retorno_pct: 1.5 },
    ],
  },
  serie: [fila("SIM1", "2024-07-01", 100, 0.5, null), fila("SIM1", "2024-07-02", 103.1, 3.1, 2.2),
    fila("SIM2", "2024-07-01", 100, 0.2, null), fila("SIM2", "2024-07-02", 98.5, -1.5, 1.1)],
  sab: [{ fecha: "2024-07-02", sab_distintos: 5, estado_cobertura: "COMPLETA", hhi_validado: 2100 }],
  comparacion: { disponible: false, por_valor: [], cambios: [], valores_cambiados: [], modo: "sin_ingesta", detalle: "Selecciona un run_id de ingesta para comparar." },
  criterios: ["Retorno = retorno_diario_pct de Gold; no se recalcula desde precios."],
};
const VALIDO = { valido: true, nombre: "smv.json", sha256: "a".repeat(64), errores: [], recibidos: 2, rechazados: 0, duplicados: 0, valores: 2,
  fecha_min: "2024-07-03", fecha_max: "2024-07-03", vista_previa: [{ nemonico: "SIM0", fecha: "2024-07-03", precio_anterior: 100, precio_cierre: 103.1, monto_negociado: 25000 }] };
const ENVIO = { run_id: "abc123", estado: "EN_PROCESO", fase: "WORKFLOW_INICIADO", nombre_archivo: "smv.json", solicitado_utc: "2026-11-29T10:00:00+00:00", repetido: false, landing_uri: "landing/run_id=abc123" };
const ESTADO_RUN = { run_id: "abc123", estado: "PROCESADO", fase: "GOLD", nombre_archivo: "smv.json", solicitado_utc: "2026-11-29T10:00:00+00:00",
  consultado_utc: "2026-11-29T10:01:00+00:00", etapas: [{ etapa: "BRONZE", estado: "OK" }, { etapa: "SILVER", estado: "OK" }, { etapa: "QUALITY", estado: "OK" }, { etapa: "GOLD", estado: "OK" }],
  workflow: { estado: "SUCCEEDED" }, ml: [], informe: { recibidos: 2, rechazados: 0, duplicados: 0, valores: 2, errores: [] } };

const ANALITICA = {
  disponible: true, tema: "mercado", fuente: "local", monedas: ["SOLES", "SIN_MONEDA"],
  resumen: { desde: "2024-01-02", hasta: "2024-07-02", valores: 9, dias_negociacion: 120, observaciones: 1000, observaciones_retorno: 990,
    movimientos_altos: 200, tasa_movimientos_altos: 0.2, valores_por_dia_mediana: 8, umbrales: { medio: 1, alto: 2.5 } },
  mensual: [{ mes: "2024-06", dias_negociacion: 20, valores_activos: 9, observaciones: 170, al_alza: 80, a_la_baja: 70, sin_variacion: 20,
    movimientos_altos: 30, tasa_movimientos_altos: 0.176, montos: { SOLES: 5000, SIN_MONEDA: 100 } }],
  por_anio: [{ anio: 2024, observaciones: 990, BAJO: 500, MEDIO: 290, ALTO: 200, valores: 9 }],
  por_tipo: [{ tipo_valor: "Sin dato", valores: 9, observaciones: 1000, montos: { SOLES: 5000 } }],
  distribucion: { bins: [{ desde: -0.5, hasta: 0, n: 300, clase: "BAJO" }, { desde: 2.5, hasta: 3, n: 50, clase: "ALTO" }], sin_variacion: 40,
    bajo_limite: 1, sobre_limite: 2, observaciones: 990, percentiles: { p1: -9, p5: -4, p25: -0.5, p50: 0.02, p75: 0.6, p95: 4.2, p99: 9 }, paso: 0.5, limite: 10 },
  liquidez: [{ nemonico: "SIM1", razon_social: null, tipo_valor: "Sin dato", dias_con_cotizacion: 120, moneda: "SOLES", monto_total: 3000,
    volatilidad_diaria_pct: 1.5, retorno_acumulado_pct: 12.3, movimientos_altos: 20 }],
  riesgo_retorno: [{ nemonico: "SIM1", volatilidad_diaria_pct: 1.5, retorno_acumulado_pct: 12.3, dias_con_cotizacion: 120, moneda: "SOLES" }],
  tipo_cambio: [],
};

function respuesta(ruta) {
  if (ruta.startsWith("analitica/")) return ANALITICA;
  if (ruta.startsWith("ingesta/validar")) return VALIDO;
  if (ruta.startsWith("ingesta/cotizaciones-json")) return ENVIO;
  if (ruta.startsWith("ingesta/estado/")) return ESTADO_RUN;
  if (ruta.startsWith("indicadores/mercado")) return INDICADORES;
  if (ruta.startsWith("salud")) return SALUD;
  return fx[ruta.split("?")[0]] ?? { ok: true };
}

function mockApi(sobrescribir = {}) {
  const llamadas = [];
  globalThis.fetch = vi.fn(async (url, opts) => {
    const ruta = String(url).replace(/^\/api\//, "");
    const nombre = ruta.split(/[/?]/)[0];
    llamadas.push({ ruta: nombre, url: String(url), metodo: opts?.method ?? "GET" });
    const r = sobrescribir[nombre];
    if (r) return { ok: r.status < 400, status: r.status, json: async () => r.body };
    return { ok: true, status: 200, json: async () => respuesta(ruta) };
  });
  return llamadas;
}

beforeEach(() => localStorage.clear());
afterEach(() => { cleanup(); vi.restoreAllMocks(); });

describe("formato", () => {
  it("usa coma decimal y fechas sin desfase de zona horaria", () => {
    expect(fnum(2.5, 1)).toBe("2,5");
    expect(fpct(0.2222)).toBe("22,2 %");
    expect(fnum(null)).toBe("—");
    expect(ffecha("2024-07-02", { larga: true })).toBe("mar 02 jul 2024");
    expect(diasHabiles("2024-06-28", "2024-07-02").map((t) => new Date(t).getUTCDay())).toEqual([5, 1, 2]);
    expect(ts("2024-01-01")).toBe(Date.UTC(2024, 0, 1));
  });
});

describe("velas japonesas", () => {
  const d = (fecha, o, h, l, c, monto = 100) => ({ fecha, precio_apertura: o, precio_maximo: h, precio_minimo: l, precio_cierre: c, monto_negociado: monto });
  const filas = [d("2024-07-01", 10, 11, 9, 10.5), d("2024-07-02", 10.5, 12, 10, 11.8), d("2024-07-03", 11.8, 11.9, 10.8, 11),
    d("2024-07-08", 11, 11.5, 10.2, 10.4), { fecha: "2024-07-09", precio_cierre: 10.6 }];
  it("arma velas diarias con dirección, variación y descarta días sin OHLC completo", () => {
    const v = construirVelas(filas, "D");
    expect(v).toHaveLength(4);
    expect(v.map((x) => x.sube)).toEqual([true, true, false, false]);
    expect(v[1].var).toBeCloseTo(((11.8 - 10.5) / 10.5) * 100, 6);
    expect(v[0].rango).toEqual([9, 11]);
  });
  it("agrupa por semana: apertura del primer día, cierre del último, máximo y mínimo, monto sumado", () => {
    const [s1, s2] = construirVelas(filas, "S");
    expect([s1.o, s1.h, s1.l, s1.c, s1.monto, s1.sesiones]).toEqual([10, 12, 9, 11, 300, 3]);
    expect([s2.fecha, s2.sesiones]).toEqual(["2024-07-08", 1]);
  });
});

describe("web", () => {
  it("abre en Mercado con los KPIs Gold del backend", async () => {
    const llamadas = mockApi();
    render(<App />);
    expect(await screen.findByTestId("chip-sintetico")).toBeTruthy();
    const kpis = await screen.findByTestId("kpis-mercado");
    expect(screen.getByTestId("kpi-alza").textContent).toContain("+3,10 %");
    expect(screen.getByTestId("kpi-baja").textContent).toContain("SIM2");
    expect(screen.getByText("1 al alza")).toBeTruthy();
    expect(screen.getByTestId("tabla-mercado").querySelectorAll("tbody tr").length).toBe(1);   // SIM2 cotizó poco
    fireEvent.click(screen.getByTestId("solo-liquidos"));
    expect(screen.getByTestId("tabla-mercado").querySelectorAll("tbody tr").length).toBe(2);
    expect(llamadas.some((l) => l.url.startsWith("/api/indicadores/mercado"))).toBe(true);
  });

  it("recorre la historia de riesgo cuando hay ML publicado", async () => {
    const llamadas = mockApi();
    render(<App />);
    await screen.findByTestId("chip-sintetico");
    fireEvent.click(screen.getByRole("tab", { name: "Riesgo del día" }));
    await waitFor(() => expect(screen.getByTestId("consulta").textContent).toContain("mar 02 jul 2024"));
    expect(screen.getByTestId("kpi-hhi").textContent).toContain("HHI");
    expect(screen.queryByTestId("tabla-resumen")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Clasificación" }));
    expect(screen.getByTestId("tabla-resumen")).toBeTruthy();
    fireEvent.click(screen.getByTestId("analizar"));
    await waitFor(() => expect(llamadas.some((l) => l.ruta === "serie" && l.url.includes("nemonico=SIM6"))).toBe(true));
    fireEvent.click(await screen.findByRole("button", { name: "Volatilidad", exact: true }));
    expect(screen.getByText(/Volatilidad 20 días · desviación/)).toBeTruthy();
    fireEvent.click(await screen.findByTestId("ver-seguimiento"));
    expect(await screen.findByTestId("definicion")).toBeTruthy();
    const plegado = await screen.findByText("Comparar todas las alertas y revisar métricas");
    expect(screen.queryByTestId("kpi-pendientes")).toBeNull();                 // plegado: no se monta
    const det = plegado.closest("details"); det.open = true; fireEvent(det, new Event("toggle"));
    await waitFor(() => expect(screen.getByTestId("kpi-pendientes").textContent).toMatch(/\d/));
    expect(llamadas.find((l) => l.ruta === "alertas").url).toContain("nemonico=SIM6");
    expect(llamadas.every((l) => l.metodo === "GET")).toBe(true);           // solo lectura: nunca entrena
  });

  it("explica el desempeño con diagnóstico, impacto y acciones; cambia de tema", async () => {
    mockApi();
    render(<App />);
    await screen.findByTestId("chip-sintetico");
    fireEvent.click(screen.getByRole("tab", { name: "Riesgo del día" }));
    expect((await screen.findByTestId("lectura-resumen")).textContent).toMatch(/Para decidir/);
    fireEvent.click(screen.getByRole("tab", { name: "Predicciones" }));
    fireEvent.click(await screen.findByRole("button", { name: /Desempeño del modelo/ }));
    const diag = await screen.findByTestId("diagnostico");
    expect(diag.textContent).toContain(fx.desempeno.diagnostico.titulo);
    expect(screen.getAllByText(/Impacto:/).length).toBe(fx.desempeno.diagnostico.hallazgos.length);
    expect(screen.getByTestId("acciones").querySelectorAll("li").length).toBe(fx.desempeno.diagnostico.acciones.length);
    fireEvent.click(screen.getByTestId("tema"));
    expect(document.documentElement.dataset.theme).toBe("claro");
  });

  it("sin ML publicado muestra el mercado y avisa en las vistas predictivas", async () => {
    mockApi({ estado: { status: 200, body: { backend: "bigquery", sintetico: false, ml_disponible: false, versiones: [], catalogo: [], mensaje_ml: "Aún no hay predicciones ML publicadas." } },
      salud: { status: 200, body: { ...SALUD, lecturas: "bigquery", ingesta_habilitada: false } } });
    render(<App />);
    expect(await screen.findByTestId("kpis-mercado")).toBeTruthy();
    expect(await screen.findByTestId("chip-bigquery")).toBeTruthy();
    expect(screen.getByTestId("chip-sin-ml")).toBeTruthy();
    expect(screen.getByTestId("aviso-gold")).toBeTruthy();
    fireEvent.click(screen.getByRole("tab", { name: "Predicciones" }));
    expect((await screen.findByTestId("sin-ml")).textContent).toContain("Aún no hay predicciones ML publicadas.");
    // Con la carga deshabilitada, las pestañas de ingesta no se muestran (la web es solo lectura).
    expect(screen.queryByRole("tab", { name: "Cargar datos" })).toBeNull();
    expect(screen.queryByRole("tab", { name: "Seguimiento" })).toBeNull();
  });

  it("valida, envía al backend y sigue el lote por su run_id sin autorizar publicaciones", async () => {
    const llamadas = mockApi();
    render(<App />);
    fireEvent.click(screen.getByRole("tab", { name: "Cargar datos" }));
    const archivo = new File([JSON.stringify({ Resultado: [] })], "smv.json", { type: "application/json" });
    await waitFor(() => expect(screen.getByTestId("validar")).toBeTruthy());
    expect(screen.getByTestId("enviar").disabled).toBe(true);
    fireEvent.change(screen.getByTestId("archivo"), { target: { files: [archivo] } });
    fireEvent.click(screen.getByTestId("validar"));
    expect(await screen.findByText("Archivo válido")).toBeTruthy();
    await waitFor(() => expect(screen.getByTestId("enviar").disabled).toBe(false));
    fireEvent.click(screen.getByTestId("enviar"));
    expect((await screen.findByTestId("run-id")).textContent).toBe("abc123");
    expect(JSON.parse(localStorage.getItem("bvl-runs"))[0].run_id).toBe("abc123");
    fireEvent.click(screen.getByRole("button", { name: /Seguir el procesamiento/ }));
    expect((await screen.findByTestId("etapas")).textContent).toContain("GOLD");
    await waitFor(() => expect(screen.getByTestId("estado-run").textContent).toContain("Procesado"));
    const posts = llamadas.filter((l) => l.metodo === "POST").map((l) => l.url);
    expect(posts).toEqual(["/api/ingesta/validar", "/api/ingesta/cotizaciones-json"]);
    expect(screen.queryByText(/autorizar/i)).toBeNull();
  });

  it("muestra la analítica del mercado y su distribución de riesgo desde el backend", async () => {
    const llamadas = mockApi();
    render(<App />);
    fireEvent.click(screen.getByRole("tab", { name: "Analítica" }));
    expect((await screen.findByTestId("an-valores")).textContent).toContain("9");
    expect(screen.getByTestId("lectura-analitica").textContent).toContain("jun 2024");
    expect(screen.getByTestId("tabla-liquidez").textContent).toContain("+12,3 %");
    fireEvent.click(screen.getByRole("tab", { name: /Riesgo y retornos/ }));
    expect(await screen.findByText(/No se grafican 40 días sin variación/)).toBeTruthy();
    expect(llamadas.some((l) => l.url.startsWith("/api/analitica/mercado"))).toBe(true);
    expect(llamadas.filter((l) => l.ruta === "analitica").every((l) => l.metodo === "GET")).toBe(true);
  });

  it("sigue un lote GCP desde el landing y no lo da por publicado sin confirmación oficial", async () => {
    const pid = "smv-cotizaciones-0123456789abcdef";
    localStorage.setItem("bvl-runs", JSON.stringify([{ run_id: pid, nombre: "smv.json", creado: "2026-12-01T10:00:00Z" }]));
    mockApi({ ingesta: { status: 200, body: { seguimiento_id: pid, preflight_id: pid, run_id: "bvl-cotizaciones-20261201-abcdef1234-x", estado: "PROCESADO",
      fase: "SILVER_STAGING_PENDIENTE_PUBLICACION", nombre_archivo: "smv.json", etapas: [{ etapa: "LANDING", estado: "OK" }, { etapa: "BRONZE", estado: "OK" },
        { etapa: "SILVER", estado: "STAGING_VALIDADO_NO_PUBLICADO", conteos: { nuevas: 50, sin_cambio: 6 } }],
      silver: { estado_oficial: "STAGING_VALIDADO_NO_PUBLICADO", attempt_id: "a1", uri: "gs://c/result.json", generation: "1", conteos: { filas_lote: 56, nuevas: 50, sin_cambio: 6 } },
      gold: null, ml: [] } } });
    render(<App />);
    fireEvent.click(screen.getByRole("tab", { name: "Seguimiento" }));
    expect((await screen.findByTestId("conteos-silver")).textContent).toContain("Nuevas");
    expect(screen.getByText("Aún no publicado")).toBeTruthy();
    const ciclo = screen.getByTestId("ciclo").querySelectorAll("li");
    expect(ciclo[2].className).toContain("hecho");
    expect(ciclo[3].className).not.toContain("hecho");                 // «Publicado» sigue pendiente
  });

  it("al confirmarse la publicación refresca los indicadores sin intervención", async () => {
    const pid = "smv-cotizaciones-0123456789abcdef";
    localStorage.setItem("bvl-runs", JSON.stringify([{ run_id: pid, nombre: "smv.json", creado: "2026-12-01T10:00:00Z" }]));
    let n = 0;
    const llamadas = [];
    globalThis.fetch = vi.fn(async (url, opts) => {
      const ruta = String(url).replace(/^\/api\//, "");
      llamadas.push({ ruta, metodo: opts?.method ?? "GET" });
      if (ruta.startsWith("ingesta/estado/")) {
        n += 1;
        return { ok: true, status: 200, json: async () => ({ seguimiento_id: pid, run_id: "smv-cotizaciones-x", nombre_archivo: "smv.json",
          estado: n === 1 ? "PROCESADO" : "PUBLICADO", fase: n === 1 ? "GOLD_LOCAL_STAGING_READY" : "GOLD_PUBLICADO_BIGQUERY", etapas: [], ml: [] }) };
      }
      return { ok: true, status: 200, json: async () => respuesta(ruta) };
    });
    render(<App />);
    fireEvent.click(screen.getByRole("tab", { name: "Seguimiento" }));
    expect(await screen.findByText("Aún no publicado")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: /Actualizar estado|Consultando/ }));
    expect(await screen.findByText("Indicadores actualizados")).toBeTruthy();
    expect(llamadas.some((l) => l.ruta === "refrescar" && l.metodo === "POST")).toBe(true);
  });

  it("explica el modelo: objetivo, importancia de variables y métricas por clase", async () => {
    const evaluacion = { corte: "2024-12-31", horizonte_dias: 5, umbrales: { medio: 1, alto: 2.5 }, filas_entrenamiento: 46533,
      modelo: { matriz: [[80, 15, 5], [10, 30, 10], [5, 10, 35]] }, baseline: { matriz: [[100, 0, 0], [50, 0, 0], [50, 0, 0]] },
      features: ["volatilidad_20d_pct", "retorno_diario_pct"], features_excluidas: ["hhi_mercado_fecha"],
      importancias: [{ feature: "volatilidad_20d_pct", importancia: 0.8 }, { feature: "retorno_diario_pct", importancia: 0.2 }] };
    mockApi({ corridas: { status: 200, body: { corridas: [{ run_id: "r1", modelo_version: "v1", registros_evaluados: 200 }], evaluacion } } });
    render(<App />);
    await screen.findByTestId("chip-sintetico");
    fireEvent.click(screen.getByRole("tab", { name: "Predicciones" }));
    fireEvent.click(await screen.findByTestId("ver-modelo"));
    expect(await screen.findByTestId("importancias")).toBeTruthy();
    const tabla = screen.getByTestId("metricas-clase").textContent;
    expect(tabla).toContain("70,0 %");                                  // precisión ALTO = 35 / 50
    expect(screen.getByTestId("lectura-modelo").textContent).toContain("volatilidad_20d_pct explica el 80 %");
  });

  it("explica qué significa el riesgo BAJO, MEDIO y ALTO", async () => {
    mockApi();
    render(<App />);
    await screen.findByTestId("chip-sintetico");
    fireEvent.click(screen.getByRole("tab", { name: "Riesgo del día" }));
    const escala = await screen.findByTestId("escala-riesgo");
    const niveles = escala.querySelectorAll(".nivel");
    expect([...niveles].map((n) => n.querySelector("b").textContent)).toEqual(["BAJO", "MEDIO", "ALTO"]);
    expect(niveles[2].querySelector("[role=tooltip]").textContent).toMatch(/2,5 % o más/);
  });

  it("etiqueta las predicciones locales como no publicadas", async () => {
    const ml_local = { run_id: "local-1", modelo_version: "v1", version_gold: "v01-gold", split: "2024-12-31",
      metricas: { modelo: { precision_alto: 0.58, recall_alto: 0.69, f1_alto: 0.63 } }, features_excluidas: ["hhi_mercado_fecha"] };
    mockApi({ estado: { status: 200, body: { ...fx.estado, backend: "ml_local", sintetico: false, ml_disponible: true, ml_local, detalle: "no publicado" } },
      salud: { status: 200, body: { ...SALUD, lecturas: "bigquery" } } });
    render(<App />);
    expect(await screen.findByTestId("chip-ml-local")).toBeTruthy();
    fireEvent.click(screen.getByRole("tab", { name: "Riesgo del día" }));
    const aviso = await screen.findByTestId("aviso-ml-local");
    expect(aviso.textContent).toContain("precisión ALTO 58 %");
    expect(aviso.textContent).toContain("hhi_mercado_fecha");
    expect(aviso.textContent).toContain("no escriben en BigQuery");
    // El aviso Gold es distinto del aviso ML y documenta el hueco de cobertura.
    const gold = screen.getByTestId("aviso-gold");
    expect(gold.textContent).toContain("publicados oficialmente");
    expect(gold.textContent).toContain("110 255");
    expect(gold.textContent).toMatch(/31 dic.? 2025/i);
    expect(gold).not.toBe(aviso);
    expect(screen.queryByTestId("chip-sintetico")).toBeNull();
  });

  it("muestra el error del conector sin cambiar a la muestra", async () => {
    mockApi({ estado: { status: 503, body: { error: "BigQuery devolvió un error: 403 Access Denied", tipo: "fuente" } },
      salud: { status: 200, body: { ...SALUD, lecturas: "bigquery" } } });
    render(<App />);
    fireEvent.click(screen.getByRole("tab", { name: "Predicciones" }));
    expect(await screen.findByText(/403 Access Denied/)).toBeTruthy();
    expect(screen.getByText("Error del conector")).toBeTruthy();
    expect(screen.queryByTestId("chip-sintetico")).toBeNull();
  });
});
