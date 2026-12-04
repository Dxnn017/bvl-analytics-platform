"""Asistente de interpretación (Gemini) para la web BVL/Riesgo.

    POST /api/asistente          {pregunta, vista, historial:[{rol, texto}], nav:{...}}
    GET  /api/asistente/estado   {disponible, modelo}

Responde en español sobre lo que muestra la web: qué significa cada vista, cómo leer una predicción,
qué tan confiable es el modelo y qué valores mirar. NO inventa cifras: obtiene los datos con
herramientas de SOLO LECTURA sobre los mismos endpoints que usa la web (Gold vigente y base ML).

Clave: GEMINI_API_KEY (variable de entorno; en local también se lee de `.env.local`, ignorado por git).
Modelo: GEMINI_MODEL (por defecto gemini-3.5-flash) con respaldo GEMINI_MODEL_RESPALDO si está saturado.
Límites (el link es público): ASISTENTE_MAX_POR_IP preguntas cada 10 min por IP y ASISTENTE_MAX_DIA en total.
"""
from __future__ import annotations

import json
import os
import threading
import time
from collections import defaultdict, deque
from datetime import date

from backend.config import RAIZ

MAX_PREGUNTA = 1200
MAX_TURNOS = 8          # historial que se reenvía (pares pregunta/respuesta)
MAX_SALIDA_HERRAMIENTA = 6000

VISTAS = {
    "mercado": "Mercado: KPIs de la última sesión Gold (valores negociados, cuántos subieron/bajaron, mayor alza/baja), "
               "evolución de precio/retorno/volatilidad por valor y comparación antes vs. después de una ingesta.",
    "analitica": "Analítica: resumen descriptivo de Gold por periodo (actividad mensual y anual, distribución de retornos, "
                 "liquidez, riesgo-retorno, tipo de cambio, intermediarios SAB y ratios de empresas).",
    "resumen": "Riesgo del día: para una fecha de corte, la clase de riesgo predicha (BAJO/MEDIO/ALTO) y el score de cada valor, "
               "más el historial de cuántos valores quedaron en ALTO.",
    "valor": "Por valor: serie de un valor con precio, retorno, volatilidad 20d, frecuencia de cotización y la predicción de cada corte.",
    "empresas": "Empresas: información financiera trimestral de los emisores (Gold empresa_trimestre).",
    "alertas": "Predicciones/Alertas: cada predicción contrastada con lo que pasó en los 5 días siguientes "
               "(acierto, falsa alarma, movimiento alto sin alerta, pendiente).",
    "desempeno": "Desempeño del modelo: precisión, recall, F1 y lift de la clase ALTO, matriz de confusión y diagnóstico de confianza.",
    "modelo": "Cómo funciona el modelo: Random Forest de Spark MLlib, variables de entrada y etiqueta.",
    "carga": "Cargar datos: subir un JSON SMV/BVL de cotizaciones; se valida y recorre landing → Bronze → Silver → Quality → Gold → ML → web.",
    "lotes": "Seguimiento: estado en vivo de cada lote cargado por sus 7 etapas y su resultado.",
}

SISTEMA = """Eres el asistente de interpretación de «BVL/Riesgo», una plataforma académica de Big Data y Machine Learning
sobre la Bolsa de Valores de Lima. Ayudas a estudiantes y docentes a ENTENDER lo que muestra la web y a tomar
decisiones de análisis con base en los resultados. Responde siempre en español, claro y breve (máximo ~200 palabras
salvo que pidan detalle), con viñetas cuando ayuden y cifras concretas.

Reglas:
- Nunca inventes cifras, fechas ni valores: usa las herramientas para leer los datos actuales y cita lo que devuelven.
  Si una herramienta no trae el dato, dilo.
- No das asesoría de inversión ni recomiendas comprar o vender. Puedes decir qué valores conviene MIRAR o analizar,
  qué tan confiable es una señal y qué limitaciones tiene. El score es un indicador del modelo, no una probabilidad de pérdida.
- Explica los conceptos con lenguaje simple y relaciónalos con la vista en la que está el usuario.
- Si el dato depende de una carga reciente o de datos de prueba, adviértelo.
- Si un nemónico no aparece, usa buscar_valores para sugerir el correcto antes de concluir que no existe.

Contexto del modelo:
- Etiqueta: mayor movimiento absoluto de un retorno diario en los {horizonte} días calendario siguientes al corte.
  ALTO si ≥ {alto} %, MEDIO si ≥ {medio} %, BAJO si es menor. Umbrales de trabajo, pendientes de validación de negocio.
- Modelo: Random Forest (PySpark MLlib) entrenado con datos hasta el corte temporal y evaluado después (sin fuga temporal).
- «Lift» = precisión de las alertas ALTO dividida entre la tasa base de ALTO: cuántas veces mejor que alertar al azar.
- Pipeline: landing → Bronze (copia inmutable con SHA-256) → Silver → Quality → Gold → ML → web.

Vistas de la web:
{vistas}
"""


# ------------------------------------------------------------------ configuración y límites

def _clave() -> str | None:
    k = os.getenv("GEMINI_API_KEY", "").strip()
    if k:
        return k
    p = RAIZ / ".env.local"
    if p.is_file():
        for linea in p.read_text(encoding="utf-8").splitlines():
            if linea.strip().startswith("GEMINI_API_KEY="):
                return linea.split("=", 1)[1].strip() or None
    return None


def modelos() -> list[str]:
    return [m for m in (os.getenv("GEMINI_MODEL", "gemini-3.5-flash"),
                        os.getenv("GEMINI_MODEL_RESPALDO", "gemini-3.5-flash-lite")) if m]


class Limitador:
    """Ventana deslizante por IP + tope diario global (en memoria de la instancia)."""

    def __init__(self, por_ip: int, ventana_s: int, por_dia: int):
        self.por_ip, self.ventana, self.por_dia = por_ip, ventana_s, por_dia
        self.ips: dict[str, deque] = defaultdict(deque)
        self.dia, self.total = date.today(), 0
        self.lock = threading.Lock()

    def permitir(self, ip: str) -> str | None:
        ahora = time.time()
        with self.lock:
            if date.today() != self.dia:
                self.dia, self.total = date.today(), 0
            if self.total >= self.por_dia:
                return "El asistente alcanzó su límite diario de preguntas. Vuelve mañana."
            q = self.ips[ip]
            while q and ahora - q[0] > self.ventana:
                q.popleft()
            if len(q) >= self.por_ip:
                return f"Hiciste muchas preguntas seguidas. Espera {int(self.ventana - (ahora - q[0])) + 1} s."
            q.append(ahora)
            self.total += 1
        return None


class ErrorAsistente(Exception):
    def __init__(self, mensaje: str, codigo: int = 503):
        super().__init__(mensaje)
        self.codigo = codigo


# ------------------------------------------------------------------ herramientas (solo lectura)

def _recortar(x, n: int = MAX_SALIDA_HERRAMIENTA):
    s = json.dumps(x, ensure_ascii=False, default=str)
    return x if len(s) <= n else json.loads(json.dumps({"nota": "respuesta recortada", "datos": s[:n]}))


def _r(v, d=3):
    return round(v, d) if isinstance(v, float) else v


def crear_herramientas(srv, vistas, responder):
    """Funciones que Gemini puede llamar. `responder(servicio, nombre, q)` es W.responder."""

    def base() -> dict:
        _, e = responder(vistas(), "estado", {})
        return dict(version=e.get("version_defecto"), horizonte=(e.get("etiqueta") or {}).get("horizonte", 5),
                    snapshot=e.get("snapshot")), e

    def leer(nombre: str, **q) -> dict:
        b, _ = base()
        st, cuerpo = responder(vistas(), nombre, {k: v for k, v in dict(b, **q).items() if v not in (None, "")})
        if st != 200:
            return dict(error=cuerpo.get("error", f"Error {st}"))
        return cuerpo

    def estado_plataforma() -> dict:
        """Estado general: origen de los datos, snapshot Gold vigente, rango de fechas de Gold, modelo ML,
        cantidad de cargas procesadas desde la web y definición de la etiqueta de riesgo."""
        b, e = base()
        m = srv().indicadores_mercado(None, None, None, None, 5, None)
        cat = (e.get("catalogo") or [{}])[0]
        return _recortar(dict(origen=e.get("origen"), detalle=e.get("detalle"), ingestas_web=e.get("ingestas"),
                              gold=m.get("periodo"), modelo=b["version"], predicciones=cat,
                              etiqueta=e.get("etiqueta"), ultima_corrida_ml=e.get("ultima_publicacion_ml")))

    def riesgo_del_dia(fecha_corte: str = "") -> dict:
        """Riesgo del día para una fecha de corte (AAAA-MM-DD; vacío = la más reciente): cuántos valores se evaluaron,
        cuántos quedaron en ALTO, los 15 de mayor score con su clase, volatilidad 20d y frecuencia de cotización,
        y la evolución reciente de la cantidad de valores en ALTO."""
        r = leer("resumen", fecha=fecha_corte or None)
        if "error" in r:
            return r
        top = sorted(r.get("valores") or [], key=lambda v: -(v.get("score_riesgo") or 0))[:15]
        return _recortar(dict(fecha=r.get("fecha"), evaluados=r.get("evaluados"), en_alto=r.get("alto"),
                              proporcion_alto=_r(r.get("proporcion_alto")),
                              conteo_por_clase={c: sum(1 for v in r.get("valores") or [] if v.get("clase") == c)
                                                for c in ("ALTO", "MEDIO", "BAJO")},
                              top_score=[{k: _r(v.get(k)) for k in ("nemonico", "clase", "score_riesgo",
                                                                    "volatilidad_20d_pct", "frecuencia_cotizacion_20d")}
                                         for v in top],
                              historial_reciente=(r.get("historial") or [])[-10:]))

    def historial_valor(nemonico: str, ultimas: int = 15) -> dict:
        """Últimas sesiones de un valor (nemónico, p. ej. VOLCABC1): fecha, precio de cierre, retorno diario %,
        volatilidad 20d, frecuencia de cotización y la predicción (clase y score) de cada corte."""
        r = leer("serie", nemonico=nemonico.strip().upper())
        if "error" in r:
            return r
        filas = (r.get("filas") or [])[-max(1, min(int(ultimas), 40)):]
        return _recortar(dict(nemonico=r.get("nemonico"), rango=r.get("rango"),
                              dias_sin_cotizacion=len(r.get("sin_cotizacion") or []),
                              filas=[{k: _r(f.get(k)) for k in ("fecha", "precio_cierre", "retorno_diario_pct",
                                                                "volatilidad_20d_pct", "frecuencia_cotizacion_20d",
                                                                "clase", "score_riesgo")} for f in filas]))

    def desempeno_modelo() -> dict:
        """Qué tan confiable es el modelo: precisión, recall y F1 de la clase ALTO, lift frente al azar, tasa base,
        matriz de confusión, acierto por clase predicha, diagnóstico de confianza y variables usadas/excluidas."""
        r = leer("desempeno")
        if "error" in r:
            return r
        met = srv().metricas(None, None)
        sel = met.get("seleccionada") or {}
        try:
            mj = json.loads(sel.get("metricas_json") or "{}")
        except ValueError:
            mj = {}
        return _recortar(dict(periodo=dict(desde=r.get("desde"), hasta=r.get("hasta")),
                              metricas={k: _r(v) for k, v in (r.get("metricas") or {}).items()},
                              tasa_base_alto=_r(r.get("tasa_base")), lift=_r(r.get("lift")), matriz=r.get("matriz"),
                              por_clase=[{k: _r(v) for k, v in c.items()} for c in r.get("por_clase") or []],
                              diagnostico=r.get("diagnostico"), criterios=r.get("criterios"),
                              corte_entrenamiento=mj.get("corte"), variables=mj.get("features"),
                              variables_excluidas=mj.get("features_excluidas")))

    def alertas_evaluadas(nemonico: str = "") -> dict:
        """Predicciones ya contrastadas con lo ocurrido (últimos ~2 meses): aciertos, falsas alarmas,
        movimientos altos sin alerta y pendientes; opcionalmente de un solo valor. Incluye los casos más recientes."""
        r = leer("alertas", nemonico=nemonico.strip().upper() or None)
        if "error" in r:
            return r
        filas = r.get("filas") or []
        recientes = [{k: _r(f.get(k)) for k in ("nemonico", "fecha_corte", "clase", "score_riesgo",
                                               "movimiento_max_pct", "resultado")} for f in filas[:25]]
        return _recortar(dict(desde=r.get("desde"), hasta=r.get("hasta"), conteos=r.get("conteos"),
                              metricas={k: _r(v) for k, v in (r.get("metricas") or {}).items()}, casos_recientes=recientes))

    def mercado_resumen(dias: int = 30) -> dict:
        """Resumen del mercado en la última sesión Gold y su ventana: KPIs (valores negociados, alzas y bajas,
        mayor alza y mayor baja, montos), periodo y, si hubo una carga reciente, la comparación antes vs. después."""
        m = srv().indicadores_mercado(None, None, None, None, max(1, min(int(dias), 365)), None)
        comp = m.get("comparacion") or {}
        return _recortar(dict(periodo=m.get("periodo"), kpis=m.get("kpis"), monedas=m.get("monedas_disponibles"),
                              comparacion={k: comp.get(k) for k in ("disponible", "run_id", "detalle", "resumen",
                                                                   "valores_cambiados") if k in comp}))

    def estado_carga(run_id: str) -> dict:
        """Estado de un lote cargado desde la web (por su run_id): etapas del pipeline, filas nuevas/corregidas,
        cuarentena y resultado del modelo."""
        e = srv().estado(run_id.strip())
        return _recortar({k: e.get(k) for k in ("run_id", "estado", "fase", "motivo", "nombre_archivo", "etapas")})

    def buscar_valores(texto: str) -> dict:
        """Busca nemónicos de la BVL en Gold por texto aproximado (p. ej. un nemónico mal escrito como «PMLL»
        o parte del nombre). Úsala cuando un valor no se encuentra, antes de decir que no existe."""
        import difflib
        t = texto.strip().upper()
        noms = srv().consultas.nemonicos()
        exactos = [n for n in noms if t and t in n.upper()]
        parecidos = difflib.get_close_matches(t, noms, n=8, cutoff=0.5)
        return dict(buscado=t, coincidencias=sorted(set(exactos))[:15], parecidos=[p for p in parecidos if p not in exactos])

    return [estado_plataforma, riesgo_del_dia, historial_valor, desempeno_modelo, alertas_evaluadas,
            mercado_resumen, estado_carga, buscar_valores]


# ------------------------------------------------------------------ asistente

class Asistente:
    def __init__(self, srv, vistas, responder, cliente=None):
        self.herramientas = crear_herramientas(srv, vistas, responder)
        self.vistas, self.responder = vistas, responder
        self._cliente = cliente
        self.limitador = Limitador(int(os.getenv("ASISTENTE_MAX_POR_IP", "15")), 600,
                                   int(os.getenv("ASISTENTE_MAX_DIA", "400")))

    @property
    def disponible(self) -> bool:
        return self._cliente is not None or _clave() is not None

    def cliente(self):
        if self._cliente is None:
            clave = _clave()
            if not clave:
                raise ErrorAsistente("El asistente no está configurado (falta GEMINI_API_KEY).", 503)
            from google import genai
            from google.genai import types
            # Sin reintentos largos del SDK: si un modelo está saturado se pasa enseguida al de respaldo.
            self._cliente = genai.Client(api_key=clave, http_options=types.HttpOptions(
                timeout=int(os.getenv('GEMINI_TIMEOUT_MS', '20000')), retry_options=types.HttpRetryOptions(attempts=1)))
        return self._cliente

    def _sistema(self) -> str:
        try:
            _, e = self.responder(self.vistas(), "estado", {})
            et = e.get("etiqueta") or {}
        except Exception:  # noqa: BLE001 - el prompt usa valores por defecto
            et = {}
        return SISTEMA.format(horizonte=et.get("horizonte", 5), alto=et.get("umbral_alto", 2.5),
                              medio=et.get("umbral_medio", 1.0),
                              vistas="\n".join(f"- {v}" for v in VISTAS.values()))

    def responder_pregunta(self, pregunta: str, vista: str = "", historial: list | None = None,
                           nav: dict | None = None, ip: str = "?") -> dict:
        pregunta = (pregunta or "").strip()
        if not pregunta:
            raise ErrorAsistente("Escribe una pregunta.", 400)
        if len(pregunta) > MAX_PREGUNTA:
            raise ErrorAsistente(f"La pregunta es muy larga (máximo {MAX_PREGUNTA} caracteres).", 400)
        bloqueo = self.limitador.permitir(ip)
        if bloqueo:
            raise ErrorAsistente(bloqueo, 429)
        from google.genai import errors, types
        contenidos = []
        for t in (historial or [])[-2 * MAX_TURNOS:]:
            texto = str(t.get("texto", ""))[:4000]
            if texto:
                contenidos.append(types.Content(role="model" if t.get("rol") == "asistente" else "user",
                                                parts=[types.Part(text=texto)]))
        ctx = f"[El usuario está en la vista «{vista}»: {VISTAS.get(vista, 'sin descripción')}]"
        if nav:
            ctx += f" [Selección en pantalla: {json.dumps({k: v for k, v in nav.items() if isinstance(v, (str, int, float))}, ensure_ascii=False)[:400]}]"
        contenidos.append(types.Content(role="user", parts=[types.Part(text=f"{ctx}\n\n{pregunta}")]))
        usadas: list[str] = []

        def envolver(f):
            def g(*a, **k):
                usadas.append(f.__name__)
                try:
                    return f(*a, **k)
                except Exception as exc:  # noqa: BLE001 - el modelo recibe el error como dato
                    return dict(error=str(exc)[:300])
            g.__name__, g.__doc__, g.__annotations__ = f.__name__, f.__doc__, f.__annotations__
            import inspect
            g.__signature__ = inspect.signature(f)
            return g

        config = types.GenerateContentConfig(
            system_instruction=self._sistema(), tools=[envolver(f) for f in self.herramientas],
            max_output_tokens=1500,
            automatic_function_calling=types.AutomaticFunctionCallingConfig(maximum_remote_calls=6))
        ultimo = None
        for modelo in modelos():
            try:
                r = self.cliente().models.generate_content(model=modelo, contents=contenidos, config=config)
                texto = (r.text or "").strip()
                if not texto:
                    raise ErrorAsistente("El asistente no generó respuesta; intenta reformular la pregunta.", 502)
                return dict(respuesta=texto, modelo=modelo, herramientas=sorted(set(usadas)))
            except errors.APIError as exc:
                ultimo = exc
                if getattr(exc, "code", None) in (404, 408, 429, 500, 502, 503, 504):
                    continue            # saturado, lento o no disponible: probar el modelo de respaldo
                raise ErrorAsistente(f"Error del servicio de IA ({getattr(exc, 'code', '?')}).", 502) from exc
            except ErrorAsistente:
                raise
            except Exception as exc:  # noqa: BLE001 - p. ej. timeout de red: también pasa al respaldo
                if "timeout" not in type(exc).__name__.lower() and "timeout" not in str(exc).lower():
                    raise
                ultimo = exc
        raise ErrorAsistente(f"El servicio de IA está saturado en este momento; intenta en un minuto. ({getattr(ultimo, 'code', '')})", 503)
