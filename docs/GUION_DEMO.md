# Guion de la demostración (≈ 10 minutos)

Arranque: `powershell -ExecutionPolicy Bypass -File .\demo.ps1` → http://localhost:8081 (o Cloud Run vía
`gcloud run services proxy bvl-app`). Antes de empezar, dejar la web abierta 1 minuto: la caché se precarga.

## 1. Datos reales de Gold en BigQuery (2 min) — pestaña **Mercado**
- Chip **BIGQUERY** arriba: todo sale de `gold_analytics` (110 199 filas, versión `v01-gold-v3-…`).
- KPIs del último día (valores al alza/baja, mayor alza, mayor baja, mayor volatilidad).
- Elegir un valor líquido (VOLCABC1, FERREYC1) → **velas japonesas** con las columnas OHLC de Gold: cada vela es
  un día (o semana/mes con **D · S · M**); hueca = cerró al alza, rellena = a la baja; mechas = máximo y mínimo.
  Pasar el cursor muestra Apertura/Alto/Bajo/Cierre/Variación; línea punteada = último cierre; media de 20
  sesiones = tendencia; panel inferior = monto negociado. Luego **Precio · Retorno · Volatilidad**.
- Filtro de **moneda** y rango de fechas libre. Montos nunca se suman entre monedas.

## 2. Analítica (2 min) — pestaña **Analítica**
- **Riesgo y retornos**: histograma coloreado con las clases BAJO/MEDIO/ALTO del modelo — conecta el
  mercado real con lo que predice el ML. Frecuencia mensual de movimientos ≥ 2,5 %.
- **Intermediarios (SAB)**: participación (Credicorp ≈ 26 %), comparar SAB elegidas mes a mes.
- **Empresas**: utilidad/pérdida por año y evolución trimestral (p. ej. BCP vs. BBVA).

## 3. Machine Learning (3 min) — pestaña **Predicciones**
- **Cómo funciona el modelo**: objetivo (mayor |retorno| en 5 días), RandomForest Spark MLlib,
  validación temporal (entrena ≤ 2024, evalúa 2025: 18 967 casos), F1 ALTO 0,63 vs. baseline 0,
  volatilidad 20 d = 79 % de la importancia, variables excluidas y por qué.
- **Riesgo del día**: valores en riesgo alto en el último corte → **Explorar** el destacado.
- **Desempeño del modelo**: diagnóstico «usar con cautela», lift 1,88.
- Aclarar el chip **ML LOCAL · NO PUBLICADO**: el modelo corrió sobre Gold real; la publicación
  oficial la hace el workflow (Dataproc + Quality).

## 4. Ingesta y trazabilidad (3 min) — **Cargar datos** → **Seguimiento**
- Subir un JSON inválido → rechazo con el motivo exacto de la prevalidación oficial F8.
- Subir el JSON válido → **Validar** (claves, duplicados, fechas, fuente SMV/BVL) → **Enviar**.
- **Seguimiento**: ciclo Validado → Recibido → Procesado → Publicado, conteos de Silver (nuevas,
  corregidas, sin cambio) y de Gold, versión publicada. «Publicado» solo con confirmación de BigQuery.
- Al publicarse, la web se refresca sola y Mercado muestra el **antes vs. después** del `run_id`.
- Si el despliegue GCP aún no está listo: mostrar la validación con los datos reales y, para la
  automatización, abrir la demo local del recorrido completo (datos SINTÉTICOS, aparte de la web real):
  `powershell -ExecutionPolicy Bypass -File .\demo_e2e.ps1` → http://localhost:8090, subir
  `outputs\tmp\demo_e2e\cotizaciones_demo.json` → en ~25 s Seguimiento muestra Bronze, Silver, Quality, Gold y
  ML en OK y Mercado el antes vs. después (2 filas nuevas). Aclarar que es la simulación local del workflow.

## Preguntas frecuentes
- ¿Se reentrena al abrir la web? No: las vistas solo leen; el modelo corre en el pipeline.
- ¿Por qué no se usan ratios financieros? `empresa_trimestre.fecha_ingesta` es posterior a todas las
  cotizaciones en la carga histórica; usarlos filtraría información del futuro.
- ¿Por qué el HHI aparece «no verificado»? Gold marca la cobertura SAB como DESCONOCIDA.
