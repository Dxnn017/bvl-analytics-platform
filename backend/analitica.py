"""Analítica descriptiva sobre las tablas Gold (idéntica con la muestra local y con BigQuery).

Criterios (mismos que backend/indicadores.py):
- Las tasas salen de conteos (p. ej. movimientos altos ÷ observaciones), nunca de promediar porcentajes.
- Los montos se suman solo dentro de una misma moneda; NULL no equivale a cero.
- El retorno es `retorno_diario_pct` de Gold. El retorno acumulado encadena esos retornos diarios.
- Las distribuciones entre empresas se resumen con medianas y cuartiles (robustos), no con medias.
- Los umbrales de movimiento diario (1 % y 2,5 %) son los de la etiqueta del modelo ML.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from scripts.processing.etiqueta import UMBRAL_ALTO, UMBRAL_MEDIO

MERCADO_COLS = ("nemonico", "fecha", "precio_cierre", "retorno_diario_pct", "monto_negociado",
                "moneda_referencia", "tipo_valor", "razon_social", "rango_intradia_pct", "tipo_cambio_venta")
SAB_COLS = ("fecha", "codigo_sab", "sociedad_agente_bolsa", "monto_compras", "monto_ventas", "monto_total",
            "hhi_diario", "estado_cobertura")
EMPRESA_COLS = ("ruc", "nombre_empresa", "tipo_sector", "anio", "trimestre", "periodo", "fecha_fin_trimestre",
                "moneda", "apto_kpi_general", "activo_total", "pasivo_total", "patrimonio_total", "total_ingreso",
                "utilidad_neta", "roe_aproximado_pct", "roa_aproximado_pct", "endeudamiento_pct", "margen_neto_pct")
MIN_OBS = 20          # observaciones mínimas para la volatilidad de un valor
SIN_DATO = "Sin dato"


def _num(s):
    return pd.to_numeric(s, errors="coerce").astype(float)


def _clase(movimiento_abs):
    return "ALTO" if movimiento_abs >= UMBRAL_ALTO else "MEDIO" if movimiento_abs >= UMBRAL_MEDIO else "BAJO"


def _texto(s):
    return s.astype("string").str.strip().replace("", pd.NA).fillna(SIN_DATO)


def _bool(s):
    return s.map({True: True, False: False, "True": True, "False": False, "true": True, "false": False}).fillna(False)


# ------------------------------------------------------------------ mercado

def preparar_mercado(df: pd.DataFrame) -> pd.DataFrame:
    d = df.copy()
    d["fecha"] = pd.to_datetime(d["fecha"], errors="coerce").dt.normalize()
    for c in ("precio_cierre", "retorno_diario_pct", "monto_negociado", "rango_intradia_pct", "tipo_cambio_venta"):
        d[c] = _num(d[c]) if c in d else np.nan
    d["moneda_referencia"] = _texto(d["moneda_referencia"]).replace(SIN_DATO, "SIN_MONEDA")
    d["tipo_valor"] = _texto(d["tipo_valor"]) if "tipo_valor" in d else SIN_DATO
    d = d.dropna(subset=["nemonico", "fecha"])
    d["mes"] = d["fecha"].dt.to_period("M").astype(str)
    d["anio"] = d["fecha"].dt.year
    return d.sort_values(["nemonico", "fecha"]).reset_index(drop=True)


def _montos(d, clave):
    m = d.dropna(subset=["monto_negociado"]).groupby([clave, "moneda_referencia"])["monto_negociado"].sum()
    out = {}
    for (k, mon), v in m.items():
        out.setdefault(k, {})[mon] = float(v)
    return out


def distribucion_retornos(r: pd.Series, paso=0.5, limite=10.0) -> dict:
    r = r.dropna()
    bordes = np.round(np.arange(-limite, limite + paso, paso), 6)
    # Los días sin variación (retorno exactamente 0) se informan aparte: caerían todos en [0; 0,5) y
    # deformarían la forma de la distribución.
    cero = r == 0
    n, _ = np.histogram(r[~cero & (r >= -limite) & (r <= limite)], bins=bordes)
    # Los umbrales (1 y 2,5) son múltiplos del paso: cada intervalo cae entero en una clase, la de su menor |borde|.
    bins = [dict(desde=float(a), hasta=float(b), n=int(k), clase=_clase(min(abs(a), abs(b))))
            for a, b, k in zip(bordes[:-1], bordes[1:], n)]
    q = r.quantile([0.01, 0.05, 0.25, 0.5, 0.75, 0.95, 0.99]) if len(r) else pd.Series(dtype=float)
    return dict(bins=bins, sin_variacion=int(cero.sum()), bajo_limite=int((r < -limite).sum()), sobre_limite=int((r > limite).sum()),
                observaciones=int(len(r)), percentiles={f"p{int(round(k * 100))}": float(v) for k, v in q.items()},
                paso=paso, limite=limite)


def analitica_mercado(df: pd.DataFrame) -> dict:
    d = preparar_mercado(df)
    if d.empty:
        return dict(disponible=False, mensaje="No hay filas de mercado en el periodo.")
    r = d["retorno_diario_pct"]
    a = r.abs()
    d["alto"], d["medio"], d["bajo"] = a >= UMBRAL_ALTO, (a >= UMBRAL_MEDIO) & (a < UMBRAL_ALTO), a < UMBRAL_MEDIO

    montos_mes = _montos(d, "mes")
    mensual = []
    for mes, g in d.groupby("mes"):
        obs = int(g["retorno_diario_pct"].notna().sum())
        mensual.append(dict(mes=mes, dias_negociacion=int(g["fecha"].nunique()), valores_activos=int(g["nemonico"].nunique()),
                            observaciones=obs, al_alza=int((g["retorno_diario_pct"] > 0).sum()),
                            a_la_baja=int((g["retorno_diario_pct"] < 0).sum()),
                            sin_variacion=int((g["retorno_diario_pct"] == 0).sum()),
                            movimientos_altos=int(g["alto"].sum()),
                            tasa_movimientos_altos=(g["alto"].sum() / obs) if obs else None,
                            montos=montos_mes.get(mes, {})))

    por_anio = []
    for anio, g in d.groupby("anio"):
        obs = int(g["retorno_diario_pct"].notna().sum())
        por_anio.append(dict(anio=int(anio), observaciones=obs, BAJO=int(g["bajo"].sum()), MEDIO=int(g["medio"].sum()),
                             ALTO=int(g["alto"].sum()), valores=int(g["nemonico"].nunique())))

    montos_tipo = _montos(d, "tipo_valor")
    por_tipo = sorted([dict(tipo_valor=t, valores=int(g["nemonico"].nunique()), observaciones=int(len(g)),
                            montos=montos_tipo.get(t, {})) for t, g in d.groupby("tipo_valor")],
                      key=lambda x: -x["observaciones"])

    valores = []
    for nem, g in d.groupby("nemonico", sort=False):
        ret = g["retorno_diario_pct"].dropna()
        monedas = g["moneda_referencia"].unique().tolist()
        moneda = monedas[0] if len(monedas) == 1 else "MIXTA"
        valores.append(dict(
            nemonico=nem, razon_social=(g["razon_social"].dropna().iloc[-1] if "razon_social" in g and g["razon_social"].notna().any() else None),
            tipo_valor=g["tipo_valor"].iloc[-1], dias_con_cotizacion=int(g["precio_cierre"].notna().sum()),
            observaciones_retorno=int(len(ret)), moneda=moneda,
            monto_total=float(g["monto_negociado"].sum()) if moneda != "MIXTA" and g["monto_negociado"].notna().any() else None,
            volatilidad_diaria_pct=float(ret.std(ddof=1)) if len(ret) >= MIN_OBS else None,
            retorno_acumulado_pct=float((np.prod(1 + ret / 100) - 1) * 100) if len(ret) >= MIN_OBS else None,
            movimientos_altos=int((ret.abs() >= UMBRAL_ALTO).sum()),
            rango_intradia_mediano_pct=float(g["rango_intradia_pct"].median()) if g["rango_intradia_pct"].notna().any() else None,
            primera_fecha=g["fecha"].min(), ultima_fecha=g["fecha"].max()))
    valores.sort(key=lambda v: -v["dias_con_cotizacion"])

    tc = (d.dropna(subset=["tipo_cambio_venta"]).groupby("fecha")["tipo_cambio_venta"].median()
          .resample("W-FRI").last().dropna())
    dias = int(d["fecha"].nunique())
    obs = int(r.notna().sum())
    return dict(
        disponible=True,
        resumen=dict(desde=d["fecha"].min(), hasta=d["fecha"].max(), valores=int(d["nemonico"].nunique()),
                     dias_negociacion=dias, observaciones=int(len(d)), observaciones_retorno=obs,
                     movimientos_altos=int(d["alto"].sum()), tasa_movimientos_altos=(d["alto"].sum() / obs) if obs else None,
                     valores_por_dia_mediana=float(d.groupby("fecha")["nemonico"].nunique().median()),
                     umbrales=dict(medio=UMBRAL_MEDIO, alto=UMBRAL_ALTO)),
        mensual=mensual, por_anio=por_anio, por_tipo=por_tipo,
        distribucion=distribucion_retornos(r),
        liquidez=valores[:20],
        riesgo_retorno=[v for v in valores if v["volatilidad_diaria_pct"] is not None][:400],
        tipo_cambio=[dict(fecha=f, valor=float(v)) for f, v in tc.items()],
        monedas=sorted(d["moneda_referencia"].unique().tolist(),
                       key=lambda m: ({"SOLES": 0, "DOLARES": 1, "SIN_MONEDA": 3}.get(m, 2), m)))


# ------------------------------------------------------------------ SAB

def analitica_sab(df: pd.DataFrame, top=10) -> dict:
    d = df.copy()
    if d.empty:
        return dict(disponible=False, mensaje="No hay actividad SAB en el periodo.")
    d["fecha"] = pd.to_datetime(d["fecha"], errors="coerce").dt.normalize()
    for c in ("monto_compras", "monto_ventas", "monto_total", "hhi_diario"):
        d[c] = _num(d[c])
    d["mes"] = d["fecha"].dt.to_period("M").astype(str)
    d["estado_cobertura"] = _texto(d["estado_cobertura"])
    dia = d.groupby("fecha").agg(estado=("estado_cobertura", "first"), hhi=("hhi_diario", "first"),
                                 sab=("codigo_sab", "nunique"), monto=("monto_total", "sum"))
    dia["mes"] = dia.index.to_period("M").astype(str)
    completos = dia[dia["estado"] == "COMPLETA"]
    mensual = []
    for mes, g in d.groupby("mes"):
        c = completos[completos["mes"] == mes]["hhi"].dropna()
        mensual.append(dict(mes=mes, monto_total=float(g["monto_total"].sum()), sab_activas=int(g["codigo_sab"].nunique()),
                            dias=int(g["fecha"].nunique()), dias_cobertura_completa=int(len(c)),
                            hhi_mediano=float(c.median()) if len(c) else None))
    sab = d.groupby("codigo_sab").agg(nombre=("sociedad_agente_bolsa", "last"), monto_total=("monto_total", "sum"),
                                      compras=("monto_compras", "sum"), ventas=("monto_ventas", "sum"),
                                      dias_activos=("fecha", "nunique")).sort_values("monto_total", ascending=False)
    total = float(sab["monto_total"].sum())
    sab["participacion"] = sab["monto_total"] / total if total else np.nan
    filas = [dict(codigo_sab=k, nombre=v.nombre, monto_total=float(v.monto_total), compras=float(v.compras),
                  ventas=float(v.ventas), saldo_neto=float(v.compras - v.ventas), dias_activos=int(v.dias_activos),
                  participacion=float(v.participacion) if total else None) for k, v in sab.head(top).iterrows()]
    resto = sab.iloc[top:]
    otras = dict(sab=int(len(resto)), monto_total=float(resto["monto_total"].sum()),
                 participacion=float(resto["monto_total"].sum() / total) if total else None)
    hhi = float(((sab["monto_total"] / total) ** 2).sum() * 10000) if total else None
    top3 = float(sab["participacion"].head(3).sum()) if total else None
    # Comparación entre SAB: monto mensual de cada una de las mayores y su participación en el total del mes
    # (participación = monto SAB ÷ monto total del mes, ambos sumados desde el detalle; no se promedian %).
    total_mes = d.groupby("mes")["monto_total"].sum()
    por_sab = []
    for cod in sab.head(top).index:
        g = d[d["codigo_sab"] == cod].groupby("mes")["monto_total"].sum()
        por_sab.append(dict(codigo_sab=cod, nombre=sab.loc[cod, "nombre"],
                            serie=[dict(mes=m, monto=float(v), participacion=float(v / total_mes[m]) if total_mes[m] else None)
                                   for m, v in g.items()]))
    return dict(disponible=True,
                resumen=dict(desde=d["fecha"].min(), hasta=d["fecha"].max(), sab=int(len(sab)), dias=int(len(dia)),
                             monto_total=total, hhi_periodo=hhi, participacion_top3=top3,
                             dias_cobertura_completa=int(len(completos))),
                cobertura={str(k): int(v) for k, v in dia["estado"].value_counts().items()},
                mensual=mensual, top=filas, otras=otras, por_sab=por_sab)


# ------------------------------------------------------------------ empresas

SERIE_EMPRESA = ("total_ingreso", "utilidad_neta", "activo_total", "pasivo_total", "patrimonio_total",
                 "roe_aproximado_pct", "roa_aproximado_pct", "endeudamiento_pct", "margen_neto_pct")


def serie_empresas(df: pd.DataFrame, claves: list[str], max_empresas: int = 4) -> dict:
    """Evolución trimestral de empresas (informes aptos). Una fila por empresa y fecha de cierre;
    si hay varios registros para el mismo trimestre (no se garantiza unicidad por RUC) se informan
    todos marcados como `duplicado_trimestre`, sin elegir uno arbitrariamente."""
    claves = [c for c in dict.fromkeys(claves) if c][:max_empresas]
    d = df.copy()
    d = d[_bool(d["apto_kpi_general"])]
    d["clave"] = d["ruc"].astype("string").fillna(d["nombre_empresa"].astype("string"))
    d = d[d["clave"].isin(claves)]
    d["fecha_fin_trimestre"] = pd.to_datetime(d["fecha_fin_trimestre"], errors="coerce")
    for c in SERIE_EMPRESA:
        d[c] = _num(d[c])
    out = []
    for clave in claves:
        g = d[d["clave"] == clave].sort_values("fecha_fin_trimestre")
        if g.empty:
            continue
        dup = g.duplicated("fecha_fin_trimestre", keep=False)
        out.append(dict(clave=clave, nombre=g["nombre_empresa"].iloc[-1], moneda=sorted(g["moneda"].dropna().unique().tolist()),
                        serie=[dict(periodo=r.periodo, fecha_fin_trimestre=r.fecha_fin_trimestre, duplicado_trimestre=bool(dp),
                                    **{c: getattr(r, c) for c in SERIE_EMPRESA}) for r, dp in zip(g.itertuples(), dup)]))
    monedas = sorted({m for e in out for m in e["moneda"]})
    return dict(disponible=bool(out), empresas=out, monedas=monedas, mezcla_monedas=len(monedas) > 1,
                nota="Los estados trimestrales son acumulados en el ejercicio; no se anualizan ni se suman ratios.")

def _cuartiles(s):
    s = s.dropna()
    if not len(s):
        return None
    return dict(p25=float(s.quantile(0.25)), mediana=float(s.median()), p75=float(s.quantile(0.75)), n=int(len(s)))


def analitica_empresas(df: pd.DataFrame, fecha_corte=None) -> dict:
    d = df.copy()
    d = d[_bool(d["apto_kpi_general"])]
    d["fecha_fin_trimestre"] = pd.to_datetime(d["fecha_fin_trimestre"], errors="coerce")
    if fecha_corte is not None:
        d = d[d["fecha_fin_trimestre"] <= pd.Timestamp(fecha_corte)]
    if d.empty:
        return dict(disponible=False, mensaje="No hay informes financieros aptos en el periodo.")
    for c in ("activo_total", "pasivo_total", "patrimonio_total", "total_ingreso", "utilidad_neta",
              "roe_aproximado_pct", "roa_aproximado_pct", "endeudamiento_pct", "margen_neto_pct"):
        d[c] = _num(d[c])
    d["tipo_sector"] = _texto(d["tipo_sector"]) if "tipo_sector" in d else SIN_DATO
    d["clave"] = d["ruc"].astype("string").fillna(d["nombre_empresa"].astype("string"))
    d["anio"] = _num(d["anio"]).fillna(d["fecha_fin_trimestre"].dt.year).astype(int)
    d = d.sort_values("fecha_fin_trimestre")
    ultimo = d.groupby("clave").tail(1)
    # Por año se toma el último trimestre informado de cada empresa (los estados son acumulados en el ejercicio).
    cierre = d.groupby(["clave", "anio"]).tail(1)
    por_anio = [dict(anio=int(a), empresas=int(len(g)), con_utilidad=int((g["utilidad_neta"] > 0).sum()),
                     con_perdida=int((g["utilidad_neta"] < 0).sum()), sin_dato=int(g["utilidad_neta"].isna().sum()))
                for a, g in cierre.groupby("anio")]
    sectores = sorted([dict(sector=s, empresas=int(len(g)), endeudamiento=_cuartiles(g["endeudamiento_pct"]),
                            roe=_cuartiles(g["roe_aproximado_pct"]), margen=_cuartiles(g["margen_neto_pct"]))
                       for s, g in ultimo.groupby("tipo_sector")], key=lambda x: -x["empresas"])
    bordes = list(range(0, 101, 10))
    e = ultimo["endeudamiento_pct"].dropna()
    dist = [dict(desde=a, hasta=b, n=int(((e >= a) & (e < b)).sum())) for a, b in zip(bordes[:-1], bordes[1:])]
    dist.append(dict(desde=100, hasta=None, n=int((e >= 100).sum())))
    moneda = ultimo["moneda"].mode().iloc[0] if ultimo["moneda"].notna().any() else None
    top = (ultimo[ultimo["moneda"] == moneda].dropna(subset=["total_ingreso"])
           .sort_values("total_ingreso", ascending=False).head(12))
    cols = ["nombre_empresa", "tipo_sector", "periodo", "moneda", "total_ingreso", "utilidad_neta", "activo_total",
            "margen_neto_pct", "roe_aproximado_pct", "endeudamiento_pct"]
    puntos = ultimo.dropna(subset=["endeudamiento_pct", "roe_aproximado_pct"])
    puntos = puntos[puntos["endeudamiento_pct"].between(0, 150) & puntos["roe_aproximado_pct"].between(-100, 100)]
    return dict(disponible=True,
                resumen=dict(empresas=int(ultimo["clave"].nunique()), informes=int(len(d)),
                             periodo_max=ultimo["periodo"].dropna().max() if ultimo["periodo"].notna().any() else None,
                             fecha_max=d["fecha_fin_trimestre"].max(), moneda_principal=moneda,
                             con_utilidad=int((ultimo["utilidad_neta"] > 0).sum()),
                             con_perdida=int((ultimo["utilidad_neta"] < 0).sum()),
                             endeudamiento=_cuartiles(ultimo["endeudamiento_pct"]), roe=_cuartiles(ultimo["roe_aproximado_pct"]),
                             margen=_cuartiles(ultimo["margen_neto_pct"])),
                por_anio=por_anio, sectores=sectores, endeudamiento=dist,
                top_ingresos=top[cols].to_dict("records"),
                catalogo=[dict(clave=str(r.clave), nombre=r.nombre_empresa, sector=r.tipo_sector, moneda=r.moneda)
                          for r in ultimo.sort_values("nombre_empresa").itertuples()],
                dispersion=puntos[["nombre_empresa", "tipo_sector", "endeudamiento_pct", "roe_aproximado_pct", "activo_total", "moneda"]]
                .head(400).to_dict("records"))
