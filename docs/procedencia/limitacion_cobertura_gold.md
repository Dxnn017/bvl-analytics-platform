# Limitación de cobertura de Gold: tramo sin sesiones 2025-12-31 → 2026-11-27

**Estado:** limitación documentada de los datos (aprobada por Quality el 2026-11-30). **No se rellena artificialmente.**

## Hecho verificado

Se consultó `bvl-analytics-2026.gold_analytics.mercado_valor_diario` el 2026-11-30 (665 KB procesados):

| Métrica | Valor |
|---|---|
| Primera sesión | 2021-01-04 |
| Última sesión | 2026-11-27 |
| Sesiones distintas | 1 222 |
| Filas | 83 186 |
| Saltos de más de 10 días entre sesiones | **uno solo**: 2025-12-31 → 2026-11-27 (331 días) |

```sql
SELECT fecha, sig, DATE_DIFF(sig, fecha, DAY) AS dias
FROM (SELECT fecha, LEAD(fecha) OVER (ORDER BY fecha) AS sig
      FROM (SELECT DISTINCT fecha FROM `bvl-analytics-2026.gold_analytics.mercado_valor_diario`))
WHERE DATE_DIFF(sig, fecha, DAY) > 10;
```

## Tratamiento

- **No se imputan** precios, montos ni indicadores en el tramo vacío. No se interpola ni se arrastra el último valor (*forward fill*).
- **Retorno diario:** `retorno_diario_pct` del 2026-11-27 no tiene nulos (56 filas) y su magnitud media (1,24 %) es comparable a la del 2025-12-31 (1,23 %). Se comporta como un retorno de una sesión, no como una variación acumulada de 11 meses. Los indicadores que se calculan sobre *n* sesiones previas sí abarcan el hueco en las primeras sesiones posteriores; léalos con esa reserva.
- **ML:** la etiqueta (`scripts/processing/etiqueta.py`) se evalúa solo si el horizonte de 5 días calendario está completo y tiene al menos un retorno observado. Los cortes cuyo horizonte cae en el hueco quedan sin etiqueta; no se generan etiquetas sintéticas.
- **Web (bvl-web):** el aviso «Datos Gold · certificación oficial pendiente» menciona el tramo. La vista Mercado amplía su ventana por defecto a las últimas 20 sesiones (`backend/servicios.py`, `MIN_SESIONES`), para que el gráfico de velas tenga historia sin inventar días.

## Cuándo revisar

Si la fuente Silver publica sesiones de ese periodo, entrarán por el flujo normal (Silver → Gold → Quality). En ese caso hay que actualizar este documento y la constante `HUECO_GOLD` de `web/src/App.jsx`.
