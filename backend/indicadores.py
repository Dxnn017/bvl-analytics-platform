"""Cálculos de indicadores sobre filas Gold ya leídas (idénticos en local y BigQuery).

Criterios (docs/bigquery/consumo_matthew/CRITERIOS_KPI_Y_CALIDAD.md, rama analytics-piero):
- No se suman precios de valores distintos ni se promedian porcentajes/ratios precalculados.
- El retorno es siempre `retorno_diario_pct` de Gold (hereda su tratamiento de eventos
  corporativos); no se recalculan rendimientos a partir de precios.
- Los agregados de mercado son conteos (valores al alza/baja) o extremos con su valor.
- Los montos se suman solo dentro de una misma moneda y fecha; NULL no equivale a cero.
- La volatilidad móvil es la desviación estándar muestral de `retorno_diario_pct` en 20 días
  calendario (misma ventana que el pipeline ML: rangeBetween(-19, 0)).
"""
from __future__ import annotations

import numpy as np
import pandas as pd

VENTANA_VOL = 20
COLS_MERCADO = ("nemonico", "fecha", "precio_cierre", "retorno_diario_pct", "monto_negociado",
                "moneda_referencia", "fecha_ingesta", "precio_apertura", "precio_maximo", "precio_minimo",
                "precio_anterior", "variacion_precio", "rango_intradia_pct")
PRECIOS = ("precio_cierre", "retorno_diario_pct", "monto_negociado", "precio_apertura", "precio_maximo",
           "precio_minimo", "precio_anterior", "variacion_precio", "rango_intradia_pct")
TOL = 1e-9


def _num(s):
    return pd.to_numeric(s, errors="coerce")


def preparar(df: pd.DataFrame) -> pd.DataFrame:
    d = df.copy()
    for c in COLS_MERCADO:
        if c not in d:
            d[c] = pd.NA
    d["fecha"] = pd.to_datetime(d["fecha"], errors="coerce").dt.normalize()
    for c in PRECIOS:
        d[c] = _num(d[c])
    d = d.dropna(subset=["nemonico", "fecha"])
    if d.duplicated(["nemonico", "fecha"]).any():
        raise ValueError("mercado_valor_diario tiene claves duplicadas (nemonico, fecha).")
    return d.sort_values(["nemonico", "fecha"]).reset_index(drop=True)


def volatilidad_movil(df: pd.DataFrame, ventana: int = VENTANA_VOL) -> pd.Series:
    """Desv. estándar muestral del retorno Gold en `ventana` días calendario (incluye el día)."""
    if df.empty:
        return pd.Series(dtype=float)
    out = pd.Series(np.nan, index=df.index, dtype=float)
    for _, g in df.groupby("nemonico", sort=False):
        s = g.set_index("fecha")["retorno_diario_pct"].astype(float)
        out.loc[g.index] = s.rolling(f"{ventana}D", min_periods=2).std(ddof=1).to_numpy()
    return out


def serie_con_volatilidad(df: pd.DataFrame, desde, ventana: int = VENTANA_VOL) -> pd.DataFrame:
    """Añade la volatilidad usando la historia previa a `desde` y luego recorta al periodo."""
    d = preparar(df)
    d["volatilidad_20d_pct"] = volatilidad_movil(d, ventana)
    return d[d["fecha"] >= pd.Timestamp(desde)].reset_index(drop=True)


def kpis(serie: pd.DataFrame) -> dict:
    """KPIs de la última fecha con cotización y del periodo, sin promediar porcentajes."""
    if serie.empty:
        return dict(fecha=None, valores_con_cotizacion=0, valores_al_alza=0, valores_a_la_baja=0,
                    valores_sin_variacion=0, mayor_alza=None, mayor_baja=None, monto_por_moneda=[],
                    mayor_volatilidad=None, por_valor=[])
    ultima = serie["fecha"].max()
    dia = serie[serie["fecha"] == ultima]
    ret = dia["retorno_diario_pct"]

    def extremo(df, col, mayor=True):
        d = df.dropna(subset=[col])
        if d.empty:
            return None
        fila = d.loc[d[col].idxmax() if mayor else d[col].idxmin()]
        return dict(nemonico=fila["nemonico"], valor=float(fila[col]))

    montos = (dia.dropna(subset=["monto_negociado"])
              .groupby(dia["moneda_referencia"].fillna("SIN_MONEDA"))["monto_negociado"].sum())
    ultimos = serie.sort_values("fecha").groupby("nemonico").tail(1).sort_values("nemonico")
    por_valor = [dict(nemonico=r.nemonico, fecha=r.fecha, precio_cierre=r.precio_cierre,
                      retorno_diario_pct=r.retorno_diario_pct, volatilidad_20d_pct=r.volatilidad_20d_pct,
                      dias_con_cotizacion=int(serie.loc[serie["nemonico"] == r.nemonico, "precio_cierre"].notna().sum()),
                      mayor_abs_retorno_pct=float(serie.loc[serie["nemonico"] == r.nemonico, "retorno_diario_pct"].abs().max())
                      if serie.loc[serie["nemonico"] == r.nemonico, "retorno_diario_pct"].notna().any() else None)
                 for r in ultimos.itertuples()]
    return dict(fecha=ultima, valores_con_cotizacion=int(dia["precio_cierre"].notna().sum()),
                valores_al_alza=int((ret > 0).sum()), valores_a_la_baja=int((ret < 0).sum()),
                valores_sin_variacion=int((ret == 0).sum()),
                mayor_alza=extremo(dia[ret > 0], "retorno_diario_pct"),
                mayor_baja=extremo(dia[ret < 0], "retorno_diario_pct", mayor=False),
                mayor_volatilidad=extremo(dia, "volatilidad_20d_pct"),
                monto_por_moneda=[dict(moneda=k, monto=float(v)) for k, v in montos.items()],
                por_valor=por_valor)


def comparar(antes: pd.DataFrame | None, despues: pd.DataFrame) -> dict:
    """Antes vs. después de una ingesta: filas nuevas, corregidas y retiradas por valor."""
    d = preparar(despues)
    if antes is None:
        return dict(disponible=False, por_valor=[], cambios=[], valores_cambiados=[])
    a = preparar(antes)
    cols = ["precio_cierre", "retorno_diario_pct", "monto_negociado"]
    m = a[["nemonico", "fecha", *cols]].merge(d[["nemonico", "fecha", *cols]], on=["nemonico", "fecha"],
                                              how="outer", suffixes=("_antes", "_despues"), indicator=True)

    def distinto(c):
        x, y = m[f"{c}_antes"], m[f"{c}_despues"]
        return (x.isna() != y.isna()) | ((x - y).abs() > TOL)

    m["tipo"] = np.select([m["_merge"].eq("right_only"), m["_merge"].eq("left_only"),
                           distinto(cols[0]) | distinto(cols[1]) | distinto(cols[2])],
                          ["NUEVA", "RETIRADA", "CORREGIDA"], "SIN_CAMBIO")
    cambios = m[m["tipo"] != "SIN_CAMBIO"].drop(columns="_merge").sort_values(["nemonico", "fecha"])
    resumen = []
    for nem in sorted(set(a["nemonico"]) | set(d["nemonico"])):
        ua = a[a["nemonico"] == nem].tail(1)
        ud = d[d["nemonico"] == nem].tail(1)
        c = cambios[cambios["nemonico"] == nem]["tipo"].value_counts()
        fila = dict(nemonico=nem,
                    ultima_fecha_antes=ua["fecha"].iloc[0] if len(ua) else None,
                    ultima_fecha_despues=ud["fecha"].iloc[0] if len(ud) else None,
                    cierre_antes=ua["precio_cierre"].iloc[0] if len(ua) else None,
                    cierre_despues=ud["precio_cierre"].iloc[0] if len(ud) else None,
                    retorno_antes=ua["retorno_diario_pct"].iloc[0] if len(ua) else None,
                    retorno_despues=ud["retorno_diario_pct"].iloc[0] if len(ud) else None,
                    filas_nuevas=int(c.get("NUEVA", 0)), filas_corregidas=int(c.get("CORREGIDA", 0)),
                    filas_retiradas=int(c.get("RETIRADA", 0)))
        fila["cambio"] = bool(fila["filas_nuevas"] or fila["filas_corregidas"] or fila["filas_retiradas"])
        resumen.append(fila)
    return dict(disponible=True, por_valor=resumen, cambios=cambios.head(500).to_dict("records"),
                valores_cambiados=[r["nemonico"] for r in resumen if r["cambio"]],
                total_nuevas=int((cambios["tipo"] == "NUEVA").sum()),
                total_corregidas=int((cambios["tipo"] == "CORREGIDA").sum()),
                total_retiradas=int((cambios["tipo"] == "RETIRADA").sum()))


def metricas_por_clase(matriz, clases=("BAJO", "MEDIO", "ALTO")) -> list[dict]:
    """Precisión, recall, F1 y soporte por clase desde una matriz (filas reales, columnas predichas)."""
    m = np.asarray(matriz, dtype=float)
    out = []
    for i, nombre in enumerate(clases):
        tp, real, pred = m[i, i], m[i].sum(), m[:, i].sum()
        out.append(dict(clase=nombre, soporte=int(real), predichos=int(pred),
                        precision=tp / pred if pred else None, recall=tp / real if real else None,
                        f1=2 * tp / (real + pred) if real + pred else None))
    return out
