"""Adaptador de lectura para la web: una interfaz, dos orígenes.

La web solo consulta resultados ya calculados (predicciones, corridas y Gold).
Nunca entrena ni predice. La lógica analítica común (cruce validado, evaluación
de alertas con la etiqueta del pipeline, cobertura SAB y métricas) vive en la
clase base y es idéntica para la muestra local y para BigQuery.
"""
from __future__ import annotations

import json
import os
import sqlite3
from datetime import date, datetime, timedelta
from functools import lru_cache
from pathlib import Path

import numpy as np
import pandas as pd

from scripts.integration.registro import PRED, RUN
from scripts.processing.etiqueta import ALTO, CLASES, HORIZON, UMBRAL_ALTO, UMBRAL_MEDIO

PROYECTO = "bvl-analytics-2026"
DATASET = "gold_analytics"
REGION = "southamerica-west1"
MERCADO = "mercado_valor_diario"
SAB = "actividad_sab_diaria"

PRED_COLS = ("nemonico", "fecha_corte", "horizonte_dias", "modelo_version", "clase_predicha",
             "etiqueta_riesgo", "score_riesgo", "frecuencia_cotizacion_20d", "volatilidad_20d_pct",
             "hhi_mercado_fecha", "run_id")
MERCADO_COLS = ("nemonico", "fecha", "precio_cierre", "monto_negociado", "moneda_referencia",
                "retorno_diario_pct")
SAB_COLS = ("fecha", "codigo_sab", "hhi_diario", "estado_cobertura", "cobertura_completa",
            "trazabilidad_verificada")
RUN_COLS = ("run_id", "tipo_ejecucion", "modelo_version", "fecha_ejecucion_utc", "fecha_corte_min",
            "fecha_corte_max", "registros_evaluados", "registros_insertados", "registros_actualizados",
            "cambios_clase_detectados", "f1_clase_minoritaria", "f1_baseline_minoritaria",
            "versiones_gold_json", "estado")

ACIERTO = "Acierto"
FALSA = "Falsa alarma"
OMISION = "Movimiento alto sin alerta"
NEGATIVO = "Sin alerta ni movimiento alto"
PENDIENTE = "Pendiente de evaluación"
RESULTADOS = (ACIERTO, FALSA, OMISION, NEGATIVO, PENDIENTE)


class ErrorFuente(Exception):
    """Error de lectura con un mensaje en español listo para mostrar."""


class MuestraNoGenerada(ErrorFuente):
    pass


# ---------------------------------------------------------------- lógica común

def _fechas(serie):
    return pd.to_datetime(pd.Series(serie), errors="coerce").dt.normalize()


def _con_columnas(df, cols):
    """Garantiza las columnas pedidas; las ausentes quedan como faltantes, no como cero."""
    for c in cols:
        if c not in df.columns:
            df[c] = pd.NA
    return df[list(cols)]


def unir_serie(mercado: pd.DataFrame, pred: pd.DataFrame) -> pd.DataFrame:
    """Cruza mercado (nemonico, fecha) con predicciones (nemonico, fecha_corte).

    `pred` debe venir ya filtrado a una versión y un horizonte. Se exige una fila por
    valor y fecha en cada lado y en el resultado; no se crean días sin cotización.
    """
    if pred[["modelo_version", "horizonte_dias"]].drop_duplicates().shape[0] > 1:
        raise ErrorFuente("El cruce requiere fijar antes una sola versión y un solo horizonte.")
    for nombre, df, clave in (("mercado_valor_diario", mercado, ["nemonico", "fecha"]),
                              ("ml_predicciones_riesgo", pred, ["nemonico", "fecha_corte"])):
        if df.duplicated(clave).any():
            raise ErrorFuente(f"{nombre} tiene claves duplicadas {clave}; no se puede cruzar.")
    m = mercado.copy()
    m["fecha"] = _fechas(m["fecha"])
    p = pred.rename(columns={"fecha_corte": "fecha"}).copy()
    p["fecha"] = _fechas(p["fecha"])
    m["en_mercado"] = True
    p["con_prediccion"] = True
    out = m.merge(p, on=["nemonico", "fecha"], how="outer", validate="one_to_one")
    out["en_mercado"] = out["en_mercado"].eq(True)
    out["con_prediccion"] = out["con_prediccion"].eq(True)
    if out.duplicated(["nemonico", "fecha"]).any() or len(out) != len(
            pd.concat([m[["nemonico", "fecha"]], p[["nemonico", "fecha"]]]).drop_duplicates()):
        raise ErrorFuente("El cruce no conserva una fila por valor y corte.")
    return out.sort_values(["nemonico", "fecha"]).reset_index(drop=True)


def dias_sin_cotizacion(serie: pd.DataFrame, desde: date, hasta: date) -> list:
    """Días hábiles (lun–vie) del intervalo sin cierre válido en el snapshot."""
    con_cierre = set(serie.loc[serie["en_mercado"] & serie["precio_cierre"].notna(), "fecha"])
    habiles = pd.bdate_range(pd.Timestamp(desde), pd.Timestamp(hasta))
    return [d for d in habiles if d not in con_cierre]


def clase_observada(movimiento: pd.Series) -> pd.Series:
    """Misma regla que el pipeline (scripts/processing/etiqueta.py)."""
    out = np.select([movimiento >= UMBRAL_ALTO, movimiento >= UMBRAL_MEDIO], [2, 1], 0).astype(float)
    out[movimiento.isna().to_numpy()] = np.nan
    return pd.Series(out, index=movimiento.index)


def evaluar_alertas(pred: pd.DataFrame, mercado: pd.DataFrame, ultima: pd.Series) -> pd.DataFrame:
    """Compara cada predicción con el mayor |retorno| en (corte, corte + HORIZON].

    `ultima` es la última fecha de cada nemónico en el snapshot (igual que el pipeline).
    Sin horizonte completo o sin retornos observados el corte queda pendiente.
    """
    cols = ["movimiento_max_pct", "fecha_movimiento", "retornos_observados", "horizonte_completo",
            "evaluable", "clase_observada", "resultado"]
    if pred.empty:
        return pred.assign(**{c: pd.Series(dtype=object) for c in cols})
    p = pred.reset_index(drop=True).copy()
    p["fecha_corte"] = _fechas(p["fecha_corte"])
    m = mercado[["nemonico", "fecha", "retorno_diario_pct"]].copy()
    m["fecha"] = _fechas(m["fecha"])
    if m.duplicated(["nemonico", "fecha"]).any():
        raise ErrorFuente("mercado_valor_diario tiene claves duplicadas (nemonico, fecha).")
    largo = p[["nemonico", "fecha_corte"]].loc[np.repeat(p.index, HORIZON)]
    largo["_i"] = largo.index
    largo["fecha"] = largo["fecha_corte"] + pd.to_timedelta(np.tile(np.arange(1, HORIZON + 1), len(p)), "D")
    largo = largo.merge(m, on=["nemonico", "fecha"], how="left", validate="many_to_one")
    largo["abs_ret"] = pd.to_numeric(largo["retorno_diario_pct"], errors="coerce").abs()
    agg = largo.groupby("_i").agg(movimiento_max_pct=("abs_ret", "max"), retornos_observados=("abs_ret", "count"))
    top = largo.dropna(subset=["abs_ret"]).sort_values(["_i", "abs_ret", "fecha"], ascending=[True, False, True])
    agg["fecha_movimiento"] = top.drop_duplicates("_i").set_index("_i")["fecha"]
    p = p.join(agg)
    fin = p["nemonico"].map(pd.Series(_fechas(ultima.values).values, index=ultima.index)) if len(ultima)         else pd.Series(pd.NaT, index=p.index)
    p["horizonte_completo"] = (p["fecha_corte"] + np.timedelta64(HORIZON, "D")) <= fin
    p["horizonte_completo"] = p["horizonte_completo"].fillna(False).astype(bool)
    p["evaluable"] = p["horizonte_completo"] & p["retornos_observados"].gt(0)
    p["clase_observada"] = clase_observada(p["movimiento_max_pct"]).where(p["evaluable"])
    pred_alto = pd.to_numeric(p["clase_predicha"], errors="coerce").eq(ALTO)
    obs_alto = p["clase_observada"].eq(ALTO)
    p["resultado"] = np.select(
        [~p["evaluable"], pred_alto & obs_alto, pred_alto & ~obs_alto, ~pred_alto & obs_alto],
        [PENDIENTE, ACIERTO, FALSA, OMISION], NEGATIVO)
    return p


def metricas_alto(ev: pd.DataFrame) -> dict:
    """Precisión, recall, F1 y soporte de ALTO sobre los cortes evaluables (sin pendientes)."""
    e = ev[ev["evaluable"]] if len(ev) else ev
    pred = int(pd.to_numeric(e.get("clase_predicha"), errors="coerce").eq(ALTO).sum()) if len(e) else 0
    real = int(e["clase_observada"].eq(ALTO).sum()) if len(e) else 0
    tp = int((e["resultado"] == ACIERTO).sum()) if len(e) else 0
    return dict(
        evaluados=len(e), pendientes=int(len(ev) - len(e)), valores=int(e["nemonico"].nunique()) if len(e) else 0,
        desde=e["fecha_corte"].min() if len(e) else None, hasta=e["fecha_corte"].max() if len(e) else None,
        alertas_alto=pred, soporte_alto=real, aciertos=tp, falsas_alarmas=pred - tp, omisiones=real - tp,
        precision_alto=tp / pred if pred else None, recall_alto=tp / real if real else None,
        f1_alto=2 * tp / (pred + real) if pred + real else None,
        proporcion_alertas_alto=pred / len(e) if len(e) else None)


def evaluar_cobertura(agg: dict | None) -> dict:
    """Clasifica la cobertura SAB de una fecha ya agregada (una fila por fecha)."""
    if not agg or not agg.get("filas_sab"):
        return dict(estado="SIN_FILAS", hhi_observado=None, filas_sab=0)
    n = agg["filas_sab"]
    if agg["filas_cobertura_completa"] == n:
        estado = "COMPLETA"
    elif agg["filas_cobertura_parcial"] == n:
        estado = "PARCIAL"
    elif agg["filas_cobertura_desconocida"] == n:
        estado = "DESCONOCIDA"
    else:
        estado = "MIXTA_O_INCONSISTENTE"
    ok = estado == "COMPLETA" and agg["variantes_hhi"] == 1 and agg["hhi_presente"] == n \
        and agg["sab_distintos"] == n
    return dict(agg, estado=estado, hhi_observado=float(agg["hhi_candidato"]) if ok else None)


def resolver_hhi(pred: pd.DataFrame, cobertura: dict) -> tuple[float | None, str]:
    """HHI publicado por el pipeline si es único en la fecha y la cobertura SAB es completa."""
    valores = pred["hhi_mercado_fecha"].dropna().unique() if len(pred) else []
    if len(pred) == 0 or pred["hhi_mercado_fecha"].isna().any() or len(valores) != 1:
        return None, "El HHI falta o no es único en las predicciones de esta fecha."
    if cobertura["estado"] != "COMPLETA" or cobertura["hhi_observado"] is None:
        return None, f"Cobertura SAB {cobertura['estado'].replace('_', ' ').lower()} en el snapshot."
    if abs(float(valores[0]) - cobertura["hhi_observado"]) > 1e-6:
        return None, "El HHI de las predicciones no coincide con actividad_sab_diaria."
    return float(valores[0]), "Cobertura SAB completa y trazable."


def _agregar_sab(df: pd.DataFrame) -> dict | None:
    """Agrega actividad_sab_diaria a nivel de fecha (misma lógica que el SQL de Piero)."""
    if df.empty:
        return None
    completa = (df["estado_cobertura"].eq("COMPLETA") & df["cobertura_completa"].eq(True)
                & df["trazabilidad_verificada"].eq(True))
    return dict(filas_sab=len(df), sab_distintos=int(df["codigo_sab"].nunique()),
                filas_cobertura_completa=int(completa.sum()),
                filas_cobertura_parcial=int(df["estado_cobertura"].eq("PARCIAL").sum()),
                filas_cobertura_desconocida=int(df["estado_cobertura"].eq("DESCONOCIDA").sum()),
                hhi_presente=int(df["hhi_diario"].notna().sum()),
                variantes_hhi=int(df["hhi_diario"].nunique()), hhi_candidato=df["hhi_diario"].max())


class Fuente:
    """Interfaz común. Las subclases implementan solo las lecturas primitivas."""
    backend = "base"
    sintetico = False

    # primitivas --------------------------------------------------------------
    def catalogo_modelos(self) -> pd.DataFrame: raise NotImplementedError
    def fechas_disponibles(self, version, horizonte) -> list: raise NotImplementedError
    def conteo_por_corte(self, version, horizonte, desde, hasta) -> pd.DataFrame: raise NotImplementedError
    def nemonicos(self, version, horizonte) -> list: raise NotImplementedError
    def rango_mercado(self, nemonico) -> tuple: raise NotImplementedError
    def ultimas_corridas(self, n=10) -> pd.DataFrame: raise NotImplementedError
    def _pred(self, version, horizonte, desde, hasta, nemonico=None) -> pd.DataFrame: raise NotImplementedError
    def _mercado(self, desde, hasta, nemonico=None) -> pd.DataFrame: raise NotImplementedError
    def _ultima_fecha(self, desde, nemonico=None) -> pd.Series: raise NotImplementedError
    def _sab_dia(self, fecha) -> dict | None: raise NotImplementedError

    def evaluacion_pipeline(self) -> dict | None:
        return None

    # lecturas compuestas -----------------------------------------------------
    def resumen_corte(self, version, horizonte, fecha) -> dict:
        pred = self._pred(version, horizonte, fecha, fecha)
        cobertura = evaluar_cobertura(self._sab_dia(fecha))
        hhi, motivo = resolver_hhi(pred, cobertura)
        pred = pred.sort_values(["score_riesgo", "nemonico"], ascending=[False, True]).reset_index(drop=True)
        evaluados = int(pred["nemonico"].nunique())
        alto = int(pred.loc[pd.to_numeric(pred["clase_predicha"], errors="coerce").eq(ALTO), "nemonico"].nunique())
        return dict(pred=pred, cobertura=cobertura, hhi=hhi, motivo_hhi=motivo, evaluados=evaluados,
                    alto=alto, proporcion_alto=alto / evaluados if evaluados else None)

    def serie_valor(self, nemonico, desde, hasta, version, horizonte) -> pd.DataFrame:
        pred = self._pred(version, horizonte, desde, hasta, nemonico)
        mercado = self._mercado(desde, hasta, nemonico)
        return unir_serie(mercado, pred)

    def alertas(self, version, horizonte, desde, hasta, nemonico=None) -> pd.DataFrame:
        pred = self._pred(version, horizonte, desde, hasta, nemonico)
        if pred.empty:
            return evaluar_alertas(pred, pd.DataFrame(columns=list(MERCADO_COLS)), pd.Series(dtype=object))
        fin = pd.Timestamp(hasta) + np.timedelta64(HORIZON, "D")
        mercado = self._mercado(pd.Timestamp(desde) + np.timedelta64(1, "D"), fin, nemonico)
        return evaluar_alertas(pred, mercado, self._ultima_fecha(desde, nemonico))

    def retornos_posteriores(self, nemonico, corte) -> pd.DataFrame:
        corte = pd.Timestamp(corte)
        m = self._mercado(corte + np.timedelta64(1, "D"), corte + np.timedelta64(HORIZON, "D"), nemonico)
        m["fecha"] = _fechas(m["fecha"])
        dias = pd.DataFrame({"dia": range(1, HORIZON + 1)})
        dias["fecha"] = corte + pd.to_timedelta(dias["dia"], "D")
        dias["nemonico"] = nemonico
        out = dias.merge(m, on=["nemonico", "fecha"], how="left", validate="one_to_one")
        fin = self._ultima_fecha(corte, nemonico)
        fin = pd.Timestamp(fin.iloc[0]) if len(fin) else corte
        out["situacion"] = np.select(
            [out["retorno_diario_pct"].notna(), out["fecha"] > fin, out["fecha"].dt.weekday >= 5],
            ["Con retorno", "Aún sin dato", "Fin de semana"], "Sin cotización")
        return out


# ------------------------------------------------------------------- muestra

RAIZ = Path(__file__).resolve().parents[2]


@lru_cache(maxsize=32)
def _leer_csv(path: str, mtime: float, cols: tuple) -> pd.DataFrame:
    df = pd.read_csv(path, usecols=lambda c: c in cols, dtype={"nemonico": str, "codigo_sab": str,
                                                               "moneda_referencia": str})
    df = _con_columnas(df, cols)
    if "fecha" in df:
        df["fecha"] = _fechas(df["fecha"])
    return df


def snapshots_locales(raiz: Path | None = None) -> list[dict]:
    """Snapshots Gold locales con mercado y SAB: lote 1, lote 2, otros en outputs/tmp y GOLD_DIR opcional."""
    raiz = Path(raiz or RAIZ)
    candidatos = [("Lote 1 · data/sample", raiz / "data/sample"),
                  ("Lote 2 · outputs/tmp/lote2", raiz / "outputs/tmp/lote2")]
    tmp = raiz / "outputs/tmp"
    if tmp.is_dir():
        candidatos += [(f"{d.name} · outputs/tmp/{d.name}", d) for d in sorted(tmp.iterdir())
                       if d.is_dir() and d.name != "lote2"]
    if os.getenv("GOLD_DIR"):
        candidatos.insert(0, (f"GOLD_DIR · {os.getenv('GOLD_DIR')}", Path(os.getenv("GOLD_DIR"))))
    vistos, out = set(), []
    for nombre, d in candidatos:
        d = d.resolve()
        if d in vistos or not all((d / f"{t}.csv").is_file() for t in (MERCADO, SAB)):
            continue
        vistos.add(d)
        m = _leer_csv(str(d / f"{MERCADO}.csv"), (d / f"{MERCADO}.csv").stat().st_mtime, MERCADO_COLS)
        out.append(dict(nombre=nombre, ruta=d, fecha_min=m["fecha"].min(), fecha_max=m["fecha"].max()))
    return out


def elegir_snapshot(snapshots: list[dict], corte_max) -> dict | None:
    """Prefiere el snapshot más corto que cubre todos los cortes publicados; si ninguno, el más largo."""
    if not snapshots:
        return None
    if corte_max is None:
        return snapshots[0]
    cubren = [s for s in snapshots if s["fecha_max"] >= pd.Timestamp(corte_max)]
    return min(cubren, key=lambda s: s["fecha_max"]) if cubren else max(snapshots, key=lambda s: s["fecha_max"])


EMPRESA_WEB = ("id_registro","nombre_empresa","ruc","periodo","fecha_fin_trimestre","fecha_ingesta","moneda","activo_total","pasivo_total","utilidad_neta","margen_neto_pct","apto_kpi_general")
SAB_WEB = ("fecha","codigo_sab","sociedad_agente_bolsa","monto_total","cobertura_completa","estado_cobertura")


class MuestraLocal(Fuente):
    """SQLite del pipeline + snapshot Gold CSV. No necesita credenciales."""
    backend = "sample"
    sintetico = True

    def __init__(self, db: str | Path | None = None, gold_dir: str | Path | None = None):
        self.db = Path(db or os.getenv("ML_DB") or RAIZ / "outputs/riesgo.sqlite").resolve()
        if not self.db.is_file():
            raise MuestraNoGenerada(
                f"Aún no se generó la base de predicciones ({self.db.name}). Ejecuta el pipeline local: "
                "python -m scripts.processing.riesgo --env local --model outputs/tmp/rf-v1 --version rf-v1 "
                "--gold muestra1 muestra1 muestra1")
        self.gold_dir = Path(gold_dir).resolve() if gold_dir else None
        self._cols = {}

    def _sql(self, sql, params=()):
        try:
            with sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True) as con:
                return pd.read_sql_query(sql, con, params=params)
        except sqlite3.Error as exc:
            raise ErrorFuente(f"No se pudo leer la base local {self.db.name}: {exc}") from exc

    def _columnas(self, tabla, deseadas):
        if tabla not in self._cols:
            info = self._sql(f"PRAGMA table_info({tabla})")
            if info.empty:
                raise MuestraNoGenerada(f"La tabla {tabla} aún no existe en {self.db.name}. Ejecuta el pipeline local.")
            self._cols[tabla] = set(info["name"])
        return [c for c in deseadas if c in self._cols[tabla]]

    def _select(self, tabla, deseadas, where="", params=(), suffix=""):
        cols = self._columnas(tabla, deseadas)
        df = self._sql(f"SELECT {','.join(cols)} FROM {tabla} {where} {suffix}", params)
        return _con_columnas(df, deseadas)

    def _gold(self, tabla, cols):
        if self.gold_dir is None:
            raise MuestraNoGenerada("No hay un snapshot Gold local. Genera la muestra con: "
                                    "python -m scripts.ingestion.muestra --lote 1")
        path = self.gold_dir / f"{tabla}.csv"
        if not path.is_file():
            raise MuestraNoGenerada(f"Falta {tabla}.csv en {self.gold_dir}. Genera la muestra con "
                                    "python -m scripts.ingestion.muestra.")
        return _leer_csv(str(path), path.stat().st_mtime, cols).copy()

    def empresas(self, fecha):
        df = self._gold("empresa_trimestre", EMPRESA_WEB)
        visibles = (pd.to_datetime(df.fecha_ingesta) <= fecha) & (pd.to_datetime(df.fecha_fin_trimestre) <= fecha)
        return df[visibles & df.apto_kpi_general.eq(True)].sort_values(["nombre_empresa","fecha_fin_trimestre"])

    def intermediarios(self, fecha):
        df = self._gold("actividad_sab_diaria", SAB_WEB)
        return df[df.fecha.eq(fecha)].sort_values("monto_total",ascending=False)

    def catalogo_modelos(self):
        return self._sql(f"SELECT modelo_version, horizonte_dias, MIN(fecha_corte) AS corte_min, "
                         f"MAX(fecha_corte) AS corte_max, COUNT(*) AS filas FROM {PRED} "
                         "GROUP BY modelo_version, horizonte_dias ORDER BY modelo_version, horizonte_dias")

    def fechas_disponibles(self, version, horizonte):
        df = self._sql(f"SELECT DISTINCT fecha_corte FROM {PRED} WHERE modelo_version=? AND horizonte_dias=? "
                       "ORDER BY fecha_corte DESC", (version, int(horizonte)))
        return [d.date() for d in _fechas(df["fecha_corte"])]

    def conteo_por_corte(self, version, horizonte, desde, hasta):
        df = self._sql(f"SELECT fecha_corte, COUNT(DISTINCT nemonico) AS evaluados, "
                       f"COUNT(DISTINCT CASE WHEN clase_predicha={ALTO} THEN nemonico END) AS alto FROM {PRED} "
                       "WHERE modelo_version=? AND horizonte_dias=? AND fecha_corte BETWEEN ? AND ? "
                       "GROUP BY fecha_corte ORDER BY fecha_corte",
                       (version, int(horizonte), _iso(desde), _iso(hasta)))
        df["fecha_corte"] = _fechas(df["fecha_corte"])
        return df

    def nemonicos(self, version, horizonte):
        df = self._sql(f"SELECT DISTINCT nemonico FROM {PRED} WHERE modelo_version=? AND horizonte_dias=? "
                       "ORDER BY nemonico", (version, int(horizonte)))
        return df["nemonico"].tolist()

    def rango_mercado(self, nemonico):
        m = self._gold(MERCADO, MERCADO_COLS)
        f = m.loc[m["nemonico"] == nemonico, "fecha"]
        return (f.min(), f.max()) if len(f) else (None, None)

    def ultimas_corridas(self, n=10):
        df = self._select(RUN, RUN_COLS, suffix="ORDER BY fecha_ejecucion_utc DESC LIMIT ?", params=(int(n),))
        return df

    def _pred(self, version, horizonte, desde, hasta, nemonico=None):
        where = "WHERE modelo_version=? AND horizonte_dias=? AND fecha_corte BETWEEN ? AND ?"
        params = [version, int(horizonte), _iso(desde), _iso(hasta)]
        if nemonico:
            where += " AND nemonico=?"
            params.append(nemonico)
        df = self._select(PRED, PRED_COLS, where, tuple(params))
        df["fecha_corte"] = _fechas(df["fecha_corte"])
        return df

    def _mercado(self, desde, hasta, nemonico=None):
        m = self._gold(MERCADO, MERCADO_COLS)
        sel = m["fecha"].between(pd.Timestamp(desde), pd.Timestamp(hasta))
        if nemonico:
            sel &= m["nemonico"] == nemonico
        return m[sel].reset_index(drop=True)

    def _ultima_fecha(self, desde, nemonico=None):
        m = self._gold(MERCADO, MERCADO_COLS)
        m = m[m["fecha"] >= pd.Timestamp(desde)]
        if nemonico:
            m = m[m["nemonico"] == nemonico]
        return m.groupby("nemonico")["fecha"].max()

    def _sab_dia(self, fecha):
        s = self._gold(SAB, SAB_COLS)
        for c in ("cobertura_completa", "trazabilidad_verificada"):
            s[c] = s[c].map({True: True, False: False, "True": True, "False": False, "true": True, "false": False})
        return _agregar_sab(s[s["fecha"] == pd.Timestamp(fecha)])

    def evaluacion_pipeline(self):
        path = Path(os.getenv("ML_EVALUACION") or RAIZ / "outputs/performance/evaluacion.json")
        return json.loads(path.read_text(encoding="utf8")) if path.is_file() else None


def _iso(d):
    return pd.Timestamp(d).date().isoformat()


# ------------------------------------------------------------------ BigQuery

class BigQueryFuente(Fuente):
    """Lee bvl-analytics-2026.gold_analytics con ADC. Consultas parametrizadas, solo columnas necesarias."""
    backend = "bigquery"
    sintetico = False

    def __init__(self, client=None, proyecto=PROYECTO, dataset=DATASET, ubicacion=REGION, max_bytes=None):
        self._client, self.proyecto, self.dataset, self.ubicacion = client, proyecto, dataset, ubicacion
        self.max_bytes = int(max_bytes or os.getenv("BQ_MAX_BYTES_BILLED") or 1_000_000_000)

    @property
    def client(self):
        if self._client is None:
            try:
                from google.cloud import bigquery
                self._client = bigquery.Client(project=self.proyecto, location=self.ubicacion)
            except Exception as exc:
                raise ErrorFuente(f"No se pudo crear el cliente BigQuery con las credenciales del entorno (ADC): {exc}") from exc
        return self._client

    def _t(self, tabla):
        return f"`{self.proyecto}.{self.dataset}.{tabla}`"

    def _q(self, sql, **params):
        from google.cloud import bigquery
        tipos = {bool: "BOOL", int: "INT64", float: "FLOAT64", str: "STRING"}
        qp = []
        for k, v in params.items():
            if isinstance(v, (list, tuple)):
                qp.append(bigquery.ArrayQueryParameter(k, "STRING", [str(x) for x in v]))
            elif isinstance(v, datetime) and v.tzinfo is not None:
                qp.append(bigquery.ScalarQueryParameter(k, "TIMESTAMP", v))
            elif k in ("desde", "hasta", "fecha") or isinstance(v, (pd.Timestamp, date)):
                qp.append(bigquery.ScalarQueryParameter(k, "DATE", pd.Timestamp(v).date()))
            else:
                qp.append(bigquery.ScalarQueryParameter(k, tipos.get(type(v), "STRING"), v))
        try:
            config = bigquery.QueryJobConfig(query_parameters=qp, maximum_bytes_billed=self.max_bytes)
            job = self.client.query(sql, job_config=config, location=self.ubicacion)
            result = job.result()
            nombres = [f.name for f in result.schema]
            return pd.DataFrame([dict(r.items()) if hasattr(r, "items") else dict(r) for r in result], columns=nombres)
        except ErrorFuente:
            raise
        except Exception as exc:
            raise ErrorFuente(f"BigQuery ({self.proyecto}.{self.dataset}, {self.ubicacion}) devolvió un error: {exc}") from exc

    def _filtro_nem(self, nemonico, alias=""):
        return f" AND {alias}nemonico = @nemonico" if nemonico else ""

    def empresas(self, fecha):
        return self._q(f"SELECT {','.join(EMPRESA_WEB)} FROM {self._t('empresa_trimestre')} "
                       "WHERE apto_kpi_general AND fecha_fin_trimestre<=@fecha AND fecha_ingesta<=@fecha "
                       "ORDER BY nombre_empresa,fecha_fin_trimestre",fecha=fecha)

    def intermediarios(self, fecha):
        return self._q(f"SELECT {','.join(SAB_WEB)} FROM {self._t('actividad_sab_diaria')} "
                       "WHERE fecha=@fecha ORDER BY monto_total DESC",fecha=fecha)

    def catalogo_modelos(self):
        return self._q(f"SELECT modelo_version, horizonte_dias, MIN(fecha_corte) AS corte_min, "
                       f"MAX(fecha_corte) AS corte_max, COUNT(*) AS filas FROM {self._t(PRED)} "
                       "GROUP BY modelo_version, horizonte_dias ORDER BY modelo_version, horizonte_dias")

    def fechas_disponibles(self, version, horizonte):
        df = self._q(f"SELECT DISTINCT fecha_corte FROM {self._t(PRED)} "
                     "WHERE modelo_version = @version AND horizonte_dias = @horizonte ORDER BY fecha_corte DESC",
                     version=version, horizonte=int(horizonte))
        return [d.date() for d in _fechas(df["fecha_corte"])]

    def conteo_por_corte(self, version, horizonte, desde, hasta):
        df = self._q(f"SELECT fecha_corte, COUNT(DISTINCT nemonico) AS evaluados, "
                     f"COUNT(DISTINCT IF(clase_predicha = {ALTO}, nemonico, NULL)) AS alto FROM {self._t(PRED)} "
                     "WHERE modelo_version = @version AND horizonte_dias = @horizonte "
                     "AND fecha_corte BETWEEN @desde AND @hasta GROUP BY fecha_corte ORDER BY fecha_corte",
                     version=version, horizonte=int(horizonte), desde=desde, hasta=hasta)
        df["fecha_corte"] = _fechas(df["fecha_corte"])
        return df

    def nemonicos(self, version, horizonte):
        return self._q(f"SELECT DISTINCT nemonico FROM {self._t(PRED)} WHERE modelo_version = @version "
                       "AND horizonte_dias = @horizonte ORDER BY nemonico",
                       version=version, horizonte=int(horizonte))["nemonico"].tolist()

    def rango_mercado(self, nemonico):
        df = self._q(f"SELECT MIN(fecha) AS fecha_min, MAX(fecha) AS fecha_max FROM {self._t(MERCADO)} "
                     "WHERE nemonico = @nemonico", nemonico=nemonico)
        if df.empty or pd.isna(df.loc[0, "fecha_min"]):
            return None, None
        return pd.Timestamp(df.loc[0, "fecha_min"]), pd.Timestamp(df.loc[0, "fecha_max"])

    def ultimas_corridas(self, n=10):
        return self._q(f"SELECT {', '.join(RUN_COLS)} FROM {self._t(RUN)} "
                       "ORDER BY fecha_ejecucion_utc DESC LIMIT @n", n=int(n))

    def _pred(self, version, horizonte, desde, hasta, nemonico=None):
        params = dict(version=version, horizonte=int(horizonte), desde=desde, hasta=hasta)
        if nemonico:
            params["nemonico"] = nemonico
        df = self._q(f"SELECT {', '.join(PRED_COLS)} FROM {self._t(PRED)} "
                     "WHERE fecha_corte BETWEEN @desde AND @hasta AND modelo_version = @version "
                     f"AND horizonte_dias = @horizonte{self._filtro_nem(nemonico)}", **params)
        df["fecha_corte"] = _fechas(df["fecha_corte"])
        return df

    def _mercado(self, desde, hasta, nemonico=None):
        params = dict(desde=desde, hasta=hasta)
        if nemonico:
            params["nemonico"] = nemonico
        df = self._q(f"SELECT {', '.join(MERCADO_COLS)} FROM {self._t(MERCADO)} "
                     f"WHERE fecha BETWEEN @desde AND @hasta{self._filtro_nem(nemonico)}", **params)
        df["fecha"] = _fechas(df["fecha"])
        return df

    def _ultima_fecha(self, desde, nemonico=None):
        params = dict(desde=desde)
        if nemonico:
            params["nemonico"] = nemonico
        df = self._q(f"SELECT nemonico, MAX(fecha) AS ultima_fecha FROM {self._t(MERCADO)} "
                     f"WHERE fecha >= @desde{self._filtro_nem(nemonico)} GROUP BY nemonico", **params)
        return pd.Series(_fechas(df["ultima_fecha"]).values, index=df["nemonico"].values, dtype="datetime64[ns]")

    def _sab_dia(self, fecha):
        df = self._q(
            "SELECT fecha, COUNT(*) AS filas_sab, COUNT(DISTINCT codigo_sab) AS sab_distintos, "
            "COUNTIF(estado_cobertura = 'COMPLETA' AND cobertura_completa IS TRUE AND trazabilidad_verificada IS TRUE) "
            "AS filas_cobertura_completa, COUNTIF(estado_cobertura = 'PARCIAL') AS filas_cobertura_parcial, "
            "COUNTIF(estado_cobertura = 'DESCONOCIDA') AS filas_cobertura_desconocida, "
            "COUNT(hhi_diario) AS hhi_presente, COUNT(DISTINCT hhi_diario) AS variantes_hhi, "
            f"MAX(hhi_diario) AS hhi_candidato FROM {self._t(SAB)} WHERE fecha = @fecha GROUP BY fecha",
            fecha=fecha)
        return None if df.empty else {k: (v.item() if hasattr(v, "item") else v) for k, v in df.iloc[0].items()}


# -------------------------------------------------------------------- fábrica

def crear_fuente(backend: str | None = None, **kw) -> Fuente:
    backend = (backend or os.getenv("DATA_BACKEND", "sample")).strip().lower()
    if backend == "sample":
        return MuestraLocal(**kw)
    if backend == "bigquery":
        return BigQueryFuente(**kw)
    raise ErrorFuente(f"DATA_BACKEND='{backend}' no es válido. Usa 'sample' o 'bigquery'.")


__all__ = ["Fuente", "MuestraLocal", "BigQueryFuente", "crear_fuente", "ErrorFuente", "MuestraNoGenerada",
           "unir_serie", "evaluar_alertas", "metricas_alto", "evaluar_cobertura", "resolver_hhi",
           "snapshots_locales", "elegir_snapshot", "dias_sin_cotizacion", "CLASES", "RESULTADOS",
           "ACIERTO", "FALSA", "OMISION", "NEGATIVO", "PENDIENTE", "HORIZON", "UMBRAL_ALTO", "UMBRAL_MEDIO"]
