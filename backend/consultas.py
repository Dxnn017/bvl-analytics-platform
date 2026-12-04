"""Lecturas de solo consulta sobre Gold y salidas ML.

`ConsultasLocal`: snapshot Gold vigente del orquestador local (o `BVL_GOLD_BASE_DIR`) + SQLite ML.
`ConsultasBigQuery`: `gold_analytics` y `ml_analytics_staging` mediante el adaptador de
`scripts/integration/lectura.py` (consultas parametrizadas, solo columnas necesarias y
`maximum_bytes_billed = BQ_MAX_BYTES_BILLED`).

Ninguna lectura escribe ni crea tablas.
"""
from __future__ import annotations

import json
import re
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

from backend.config import Config
from backend.indicadores import COLS_MERCADO
from scripts.integration import lectura as L
from scripts.integration.registro import PRED, RUN

PRED_COLS = ("nemonico", "ruc", "fecha_corte", "horizonte_dias", "clase_predicha", "etiqueta_riesgo",
             "probabilidad_clase_0", "probabilidad_clase_1", "probabilidad_clase_2", "score_riesgo",
             "frecuencia_cotizacion_20d", "volatilidad_20d_pct", "hhi_mercado_fecha", "modelo_nombre",
             "modelo_version", "run_id", "version_gold_mercado", "version_gold_sab", "version_gold_empresa",
             "fecha_prediccion_utc")
SAB_AGG = ("fecha", "filas_sab", "sab_distintos", "filas_cobertura_completa", "filas_cobertura_parcial",
           "filas_cobertura_desconocida", "hhi_presente", "variantes_hhi", "hhi_candidato")
RUN_ID = re.compile(r"^[A-Za-z0-9_-]{1,91}$")   # run_id oficial F8: hasta 91 caracteres
TIME_TRAVEL_MAX = timedelta(days=6, hours=12)


def sufijo_staging(run_id: str) -> str:
    """Nombre seguro de tabla para un run_id (BigQuery: letras, dígitos y guion bajo)."""
    if not RUN_ID.match(run_id or ""):
        raise ValueError("run_id inválido.")
    return run_id.replace("-", "_")


class ConsultasLocal:
    backend = "local"

    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.gold = Path(cfg.raiz_local) / "gold"

    # --- snapshots Gold del orquestador local
    def historial(self) -> list[dict]:
        p = self.gold / "historial.jsonl"
        if not p.is_file():
            return []
        return [json.loads(l) for l in p.read_text(encoding="utf-8").splitlines() if l.strip()]

    def gold_actual(self) -> Path:
        p = self.gold / "ACTUAL.json"
        if p.is_file():
            return Path(json.loads(p.read_text(encoding="utf-8"))["dir"])
        return Path(self.cfg.gold_base_dir)

    def _csv(self, carpeta: Path, tabla: str, cols) -> pd.DataFrame:
        path = Path(carpeta) / f"{tabla}.csv"
        if not path.is_file():
            raise L.MuestraNoGenerada(f"Falta {tabla}.csv en {carpeta}. Genera la muestra: "
                                      "python -m scripts.ingestion.muestra --lote 1")
        return L._leer_csv(str(path), path.stat().st_mtime, tuple(cols)).copy()

    def _filtrar(self, df, desde, hasta, nemonicos):
        sel = df["fecha"].between(pd.Timestamp(desde), pd.Timestamp(hasta))
        if nemonicos:
            sel &= df["nemonico"].isin(list(nemonicos))
        return df[sel].reset_index(drop=True)

    def rango_fechas(self):
        m = self._csv(self.gold_actual(), L.MERCADO, ("fecha",))
        return m["fecha"].min(), m["fecha"].max()

    def inicio_ultimas_sesiones(self, hasta, n):
        """Fecha de la n-ésima sesión de negociación más reciente hasta `hasta` (None si no hay datos)."""
        f = pd.to_datetime(self._csv(self.gold_actual(), L.MERCADO, ("fecha",))["fecha"]).dropna()
        f = sorted(f[f <= pd.Timestamp(hasta)].unique())
        return pd.Timestamp(f[-n]) if len(f) >= n else (pd.Timestamp(f[0]) if f else None)

    def nemonicos(self) -> list[str]:
        m = self._csv(self.gold_actual(), L.MERCADO, ("nemonico",))
        return sorted(m["nemonico"].dropna().unique().tolist())

    def mercado(self, desde, hasta, nemonicos=None):
        return self._filtrar(self._csv(self.gold_actual(), L.MERCADO, COLS_MERCADO), desde, hasta, nemonicos)

    def tabla_gold(self, tabla, cols, desde=None, hasta=None, campo="fecha"):
        """Columnas de una tabla Gold (las ausentes en la muestra quedan vacías), filtradas por fecha."""
        df = self._csv(self.gold_actual(), tabla, tuple(cols))
        if campo in df and (desde is not None or hasta is not None):
            f = pd.to_datetime(df[campo], errors="coerce")
            df = df[f.between(pd.Timestamp(desde or f.min()), pd.Timestamp(hasta or f.max()))]
        return df.reset_index(drop=True)

    def mercado_antes(self, desde, hasta, nemonicos=None, ingesta: dict | None = None):
        hist = self.historial()
        entrada = None
        if ingesta and ingesta.get("run_id"):
            entrada = next((h for h in reversed(hist) if h["run_id"] == ingesta["run_id"]), None)
        elif hist:
            entrada = hist[-1]
        if entrada is None:
            return None, dict(modo="sin_ingesta", detalle="Aún no hay una ingesta procesada en Gold local.")
        if not (Path(entrada["antes"]) / f"{L.MERCADO}.csv").is_file():
            return None, dict(modo="depurado", run_id=entrada["run_id"],
                              detalle="El snapshot previo de ese lote ya se depuró (se conservan el vigente y el anterior).")
        df = self._csv(Path(entrada["antes"]), L.MERCADO, COLS_MERCADO)
        return self._filtrar(df, desde, hasta, nemonicos), dict(
            modo="snapshots", run_id=entrada["run_id"], referencia=entrada["creado"],
            detalle=f"Snapshot previo {Path(entrada['antes']).name} vs. vigente {Path(entrada['despues']).name}.")

    def sab(self, desde, hasta):
        s = self._csv(self.gold_actual(), L.SAB, L.SAB_COLS)
        for c in ("cobertura_completa", "trazabilidad_verificada"):
            s[c] = s[c].map({True: True, False: False, "True": True, "False": False, "true": True, "false": False})
        s = s[s["fecha"].between(pd.Timestamp(desde), pd.Timestamp(hasta))]
        filas = [dict(L._agregar_sab(g), fecha=f) for f, g in s.groupby("fecha")]
        return pd.DataFrame(filas, columns=list(SAB_AGG))

    # --- ML (SQLite)
    @staticmethod
    def _columnas_tabla(db: Path, tabla: str) -> set:
        if not Path(db).is_file():
            return set()
        with sqlite3.connect(Path(db).as_uri() + "?mode=ro", uri=True) as con:
            return {r[1] for r in con.execute(f"PRAGMA table_info({tabla})")}

    def _sql(self, db: Path, sql: str, params=(), tabla: str = PRED) -> pd.DataFrame:
        """Lectura de solo lectura; tabla inexistente → DataFrame vacío."""
        if not self._columnas_tabla(db, tabla):
            return pd.DataFrame()
        with sqlite3.connect(Path(db).as_uri() + "?mode=ro", uri=True) as con:
            return pd.read_sql_query(sql, con, params=params)

    def _cols(self, db, tabla, deseadas):
        nombres = self._columnas_tabla(db, tabla)
        return [c for c in deseadas if c in nombres]

    def predicciones(self, nemonico=None, fecha_corte=None, run_id=None, version=None, limite=500):
        db = self.cfg.ml_db
        cols = self._cols(db, PRED, PRED_COLS)
        if not cols:
            return pd.DataFrame(columns=list(PRED_COLS))
        where, params = [], []
        if version:
            where.append("modelo_version=?"); params.append(version)
        if nemonico:
            where.append("nemonico=?"); params.append(nemonico)
        if run_id:
            where.append("run_id=?"); params.append(run_id)
        if fecha_corte is None and not run_id:
            ultimo = self._sql(db, f"SELECT MAX(fecha_corte) AS f FROM {PRED}" +
                               (" WHERE modelo_version=?" if version else ""), tuple([version] if version else []))
            fecha_corte = ultimo["f"].iloc[0] if len(ultimo) else None
        if fecha_corte is not None:
            where.append("fecha_corte=?"); params.append(pd.Timestamp(fecha_corte).date().isoformat())
        sql_fin = (" WHERE " + " AND ".join(where) if where else "") + " ORDER BY fecha_corte DESC, score_riesgo DESC, nemonico LIMIT ?"
        df = L._con_columnas(self._sql(db, f"SELECT {','.join(cols)} FROM {PRED}" + sql_fin, tuple(params) + (int(limite),)), PRED_COLS)
        if len(df) or not run_id:
            return df.assign(capa="gold")
        # Por run_id sin publicación final: las predicciones en staging (corrida ML no publicada todavía).
        st_cols = self._cols(self.cfg.ml_staging_db, PRED, PRED_COLS)
        if not st_cols:
            return df.assign(capa="gold")
        st = L._con_columnas(self._sql(self.cfg.ml_staging_db, f"SELECT {','.join(st_cols)} FROM {PRED}" + sql_fin,
                                       tuple(params) + (int(limite),)), PRED_COLS)
        return st.assign(capa="staging")

    def fechas_corte(self, version=None, n=60):
        df = self._sql(self.cfg.ml_db, f"SELECT DISTINCT fecha_corte FROM {PRED}" +
                       (" WHERE modelo_version=?" if version else "") + " ORDER BY fecha_corte DESC LIMIT ?",
                       tuple(([version] if version else []) + [int(n)]))
        return [pd.Timestamp(x).date() for x in df.get("fecha_corte", [])]

    def corridas(self, run_id=None, version=None, n=20):
        frames = []
        for db, capa in ((self.cfg.ml_db, "gold"), (self.cfg.ml_staging_db, "staging")):
            where, params = [], []
            if run_id:
                where.append("run_id=?"); params.append(run_id)
            if version:
                where.append("modelo_version=?"); params.append(version)
            df = self._sql(db, f"SELECT * FROM {RUN}" + (" WHERE " + " AND ".join(where) if where else "")
                           + " ORDER BY fecha_ejecucion_utc DESC LIMIT ?", tuple(params) + (int(n),), tabla=RUN)
            if len(df):
                frames.append(df.assign(capa=capa))
        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

    def fuente_lectura(self):
        return L.MuestraLocal(db=self.cfg.ml_db, gold_dir=self.gold_actual())


class ConsultasBigQuery:
    backend = "bigquery"

    def __init__(self, cfg: Config, cliente=None):
        self.cfg = cfg
        self.bq = L.BigQueryFuente(client=cliente, proyecto=cfg.proyecto, dataset=cfg.dataset_gold,
                                   ubicacion=cfg.region, max_bytes=cfg.bq_max_bytes_billed)

    def _t(self, tabla, dataset=None):
        return self.cfg.tabla(tabla, dataset)

    def _q(self, sql, **params):
        return self.bq._q(sql, **params)

    def rango_fechas(self):
        df = self._q(f"SELECT MIN(fecha) AS fecha_min, MAX(fecha) AS fecha_max FROM {self._t(L.MERCADO)}")
        if df.empty or pd.isna(df.loc[0, "fecha_max"]):
            return None, None
        return pd.Timestamp(df.loc[0, "fecha_min"]), pd.Timestamp(df.loc[0, "fecha_max"])

    def inicio_ultimas_sesiones(self, hasta, n):
        """Fecha de la n-ésima sesión de negociación más reciente hasta `hasta` (None si no hay datos)."""
        df = self._q(f"SELECT MIN(fecha) AS f FROM (SELECT DISTINCT fecha FROM {self._t(L.MERCADO)} "
                     "WHERE fecha <= @hasta ORDER BY fecha DESC LIMIT @n)", hasta=pd.Timestamp(hasta), n=int(n))
        if "f" not in getattr(df, "columns", []) or not len(df) or pd.isna(df.loc[0, "f"]):
            return None
        return pd.Timestamp(df.loc[0, "f"])

    def nemonicos(self):
        hasta = self.rango_fechas()[1]
        if hasta is None:
            return []
        df = self._q(f"SELECT DISTINCT nemonico FROM {self._t(L.MERCADO)} WHERE fecha BETWEEN @desde AND @hasta "
                     "ORDER BY nemonico", desde=hasta - pd.to_timedelta(365, unit="D"), hasta=hasta)
        return df["nemonico"].tolist()

    def _mercado_sql(self, viaje=False, nemonicos=None):
        tiempo = " FOR SYSTEM_TIME AS OF @referencia" if viaje else ""
        filtro = " AND nemonico IN UNNEST(@nemonicos)" if nemonicos else ""
        return (f"SELECT {', '.join(COLS_MERCADO)} FROM {self._t(L.MERCADO)}{tiempo} "
                f"WHERE fecha BETWEEN @desde AND @hasta{filtro}")

    def mercado(self, desde, hasta, nemonicos=None):
        p = dict(desde=desde, hasta=hasta)
        if nemonicos:
            p["nemonicos"] = list(nemonicos)
        return self._q(self._mercado_sql(False, nemonicos), **p)

    def tabla_gold(self, tabla, cols, desde=None, hasta=None, campo="fecha"):
        """Solo las columnas pedidas (BigQuery factura por columna) y, si se indica, el rango de fechas."""
        if not all(c.isidentifier() for c in cols) or not campo.isidentifier():
            raise ValueError("Nombre de columna inválido.")
        filtro, p = "", {}
        if desde is not None and hasta is not None:
            filtro, p = f" WHERE {campo} BETWEEN @desde AND @hasta", dict(desde=desde, hasta=hasta)
        df = self._q(f"SELECT {', '.join(cols)} FROM {self._t(tabla)}{filtro}", **p)
        if campo in df:
            df[campo] = pd.to_datetime(df[campo], errors="coerce")
        return df

    def mercado_antes(self, desde, hasta, nemonicos=None, ingesta: dict | None = None):
        """Estado de Gold justo antes de la ingesta: time travel de BigQuery (≤ 7 días)."""
        if not ingesta or not ingesta.get("solicitado_utc"):
            return None, dict(modo="sin_ingesta", detalle="Selecciona un run_id de ingesta para comparar.")
        ref = pd.Timestamp(ingesta["solicitado_utc"])
        ref = ref.tz_localize("UTC") if ref.tzinfo is None else ref.tz_convert("UTC")
        p = dict(desde=desde, hasta=hasta)
        if nemonicos:
            p["nemonicos"] = list(nemonicos)
        if datetime.now(timezone.utc) - ref.to_pydatetime() <= TIME_TRAVEL_MAX:
            df = self._q(self._mercado_sql(True, nemonicos), referencia=ref.to_pydatetime(), **p)
            return df, dict(modo="time_travel", run_id=ingesta.get("run_id"), referencia=ref.isoformat(),
                            detalle="Gold vigente vs. Gold en el instante de la solicitud (FOR SYSTEM_TIME AS OF).")
        filtro = " AND nemonico IN UNNEST(@nemonicos)" if nemonicos else ""
        df = self._q(f"SELECT {', '.join(COLS_MERCADO)} FROM {self._t(L.MERCADO)} WHERE fecha BETWEEN @desde "
                     f"AND @hasta AND (fecha_ingesta IS NULL OR fecha_ingesta < @fecha){filtro}",
                     fecha=ref.date(), **p)
        return df, dict(modo="fecha_ingesta", run_id=ingesta.get("run_id"), referencia=ref.isoformat(),
                        detalle="Fuera de la ventana de time travel: se aproxima con fecha_ingesta anterior "
                                "a la solicitud (las correcciones figuran como filas nuevas).")

    def sab(self, desde, hasta):
        return self._q(
            "SELECT fecha, COUNT(*) AS filas_sab, COUNT(DISTINCT codigo_sab) AS sab_distintos, "
            "COUNTIF(estado_cobertura = 'COMPLETA' AND cobertura_completa IS TRUE AND trazabilidad_verificada IS TRUE) "
            "AS filas_cobertura_completa, COUNTIF(estado_cobertura = 'PARCIAL') AS filas_cobertura_parcial, "
            "COUNTIF(estado_cobertura = 'DESCONOCIDA') AS filas_cobertura_desconocida, "
            "COUNT(hhi_diario) AS hhi_presente, COUNT(DISTINCT hhi_diario) AS variantes_hhi, "
            f"MAX(hhi_diario) AS hhi_candidato FROM {self._t(L.SAB)} WHERE fecha BETWEEN @desde AND @hasta "
            "GROUP BY fecha ORDER BY fecha", desde=desde, hasta=hasta)

    def predicciones(self, nemonico=None, fecha_corte=None, run_id=None, version=None, limite=500):
        where, p = [], dict(limite=int(limite))
        if version:
            where.append("modelo_version = @version"); p["version"] = version
        if nemonico:
            where.append("nemonico = @nemonico"); p["nemonico"] = nemonico
        if run_id:
            where.append("run_id = @run_id"); p["run_id"] = run_id
        if fecha_corte is None and not run_id:
            f = self._q(f"SELECT MAX(fecha_corte) AS f FROM {self._t(PRED)}" +
                        (" WHERE modelo_version = @version" if version else ""), **({"version": version} if version else {}))
            fecha_corte = f["f"].iloc[0] if len(f) and pd.notna(f["f"].iloc[0]) else None
        if fecha_corte is not None:
            where.append("fecha_corte = @fecha"); p["fecha"] = pd.Timestamp(fecha_corte)
        cola = (" WHERE " + " AND ".join(where) if where else "") + " ORDER BY fecha_corte DESC, score_riesgo DESC, nemonico LIMIT @limite"
        df = self._q(f"SELECT {', '.join(PRED_COLS)} FROM {self._t(PRED)}" + cola, **p)
        if len(df) or not run_id:
            return df.assign(capa="gold")
        # Por run_id sin publicación final: staging ml_pred_<run>_a<intento> (no publicadas).
        try:
            # run_id implica WHERE: se antepone el filtro de tabla del comodín.
            st = self._q(f"SELECT {', '.join(PRED_COLS)} FROM `{self.cfg.proyecto}.{self.cfg.dataset_staging_ml}.ml_pred_*`"
                         + cola.replace(" WHERE ", " WHERE STARTS_WITH(_TABLE_SUFFIX, @sufijo) AND ", 1),
                         sufijo=f"{sufijo_staging(run_id)}_a", **p)
        except L.ErrorFuente as exc:
            if "does not match any table" not in str(exc) and "Not found" not in str(exc):
                raise
            return df.assign(capa="gold")
        return st.assign(capa="staging")

    def fechas_corte(self, version=None, n=60):
        df = self._q(f"SELECT DISTINCT fecha_corte FROM {self._t(PRED)}" +
                     (" WHERE modelo_version = @version" if version else "") + " ORDER BY fecha_corte DESC LIMIT @n",
                     n=int(n), **({"version": version} if version else {}))
        return [pd.Timestamp(x).date() for x in df.get("fecha_corte", [])]

    def corridas(self, run_id=None, version=None, n=20):
        where, p = [], dict(n=int(n))
        if run_id:
            where.append("run_id = @run_id"); p["run_id"] = run_id
        if version:
            where.append("modelo_version = @version"); p["version"] = version
        cond = (" WHERE " + " AND ".join(where)) if where else ""
        gold = self._q(f"SELECT * FROM {self._t(RUN)}{cond} ORDER BY fecha_ejecucion_utc DESC LIMIT @n", **p)
        frames = [gold.assign(capa="gold")] if len(gold) else []
        if run_id:
            try:
                st = self._q(f"SELECT * FROM `{self.cfg.proyecto}.{self.cfg.dataset_staging_ml}.ml_corridas_*` "
                             "WHERE STARTS_WITH(_TABLE_SUFFIX, @sufijo) ORDER BY fecha_ejecucion_utc DESC LIMIT @n",
                             sufijo=f"{sufijo_staging(run_id)}_a", n=int(n))
                if len(st):
                    frames.append(st.assign(capa="staging"))
            except L.ErrorFuente as exc:   # sin tablas staging para el patrón
                if "does not match any table" not in str(exc) and "Not found" not in str(exc):
                    raise
        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

    def fuente_lectura(self):
        return self.bq


def crear(cfg: Config, cliente_bigquery=None):
    return ConsultasBigQuery(cfg, cliente_bigquery) if cfg.lee_bigquery else ConsultasLocal(cfg)
