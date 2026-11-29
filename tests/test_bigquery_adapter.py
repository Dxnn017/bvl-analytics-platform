"""Adaptador BigQuery con cliente simulado: nunca se contacta Google Cloud."""
import re
from types import SimpleNamespace

import pandas as pd
import pytest
import streamlit as st
from streamlit.testing.v1 import AppTest

from scripts.integration import lectura as L
from tests.conftest import APP, predicciones

TABLA = "`bvl-analytics-2026.gold_analytics.{}`"


class Resultado(list):
    def __init__(self, df):
        super().__init__(df.astype(object).where(df.notna(), None).to_dict("records"))
        self.schema = [SimpleNamespace(name=c) for c in df.columns]


class ClienteSimulado:
    """Responde por patrón de consulta con datos en memoria y registra SQL, parámetros y región."""

    def __init__(self, pred, mercado, sab, corridas, fallo=None):
        self.pred, self.mercado, self.sab, self.corridas, self.fallo = pred, mercado, sab, corridas, fallo
        self.llamadas = []

    def query(self, sql, job_config=None, location=None):
        params = {p.name: p.value for p in job_config.query_parameters}
        self.llamadas.append(SimpleNamespace(sql=sql, params=params, location=location,
                                             tipos={p.name: p.type_ for p in job_config.query_parameters}))
        if self.fallo:
            raise RuntimeError(self.fallo)
        return SimpleNamespace(result=lambda: Resultado(self._responder(sql, params)))

    def _rango(self, df, col, p):
        d = df
        if "desde" in p:
            d = d[d[col] >= pd.Timestamp(p["desde"])]
        if "hasta" in p:
            d = d[d[col] <= pd.Timestamp(p["hasta"])]
        if "fecha" in p:
            d = d[d[col] == pd.Timestamp(p["fecha"])]
        if "nemonico" in p:
            d = d[d["nemonico"] == p["nemonico"]]
        return d

    def _modelo(self, p):
        return self.pred[(self.pred.modelo_version == p["version"]) & (self.pred.horizonte_dias == p["horizonte"])]

    def _responder(self, sql, p):
        if TABLA.format(L.PRED) in sql:
            if "GROUP BY modelo_version, horizonte_dias" in sql:
                g = self.pred.groupby(["modelo_version", "horizonte_dias"])["fecha_corte"]
                return g.agg(corte_min="min", corte_max="max", filas="count").reset_index()
            if "SELECT DISTINCT fecha_corte" in sql:
                return self._modelo(p)[["fecha_corte"]].drop_duplicates().sort_values("fecha_corte", ascending=False)
            if "SELECT DISTINCT nemonico" in sql:
                return self._modelo(p)[["nemonico"]].drop_duplicates().sort_values("nemonico")
            if "GROUP BY fecha_corte" in sql:
                d = self._rango(self._modelo(p), "fecha_corte", p)
                return d.groupby("fecha_corte").agg(evaluados=("nemonico", "nunique"),
                                                    alto=("clase_predicha", lambda c: int((c == 2).sum()))).reset_index()
            cols = re.search(r"SELECT (.+?) FROM", sql).group(1).split(", ")
            return self._rango(self._modelo(p), "fecha_corte", p)[cols]
        if TABLA.format(L.RUN) in sql:
            return self.corridas.head(p["n"])
        if TABLA.format(L.MERCADO) in sql:
            if "MIN(fecha) AS fecha_min" in sql:
                f = self.mercado.loc[self.mercado.nemonico == p["nemonico"], "fecha"]
                return pd.DataFrame({"fecha_min": [f.min()], "fecha_max": [f.max()]})
            if "MAX(fecha) AS ultima_fecha" in sql:
                d = self._rango(self.mercado, "fecha", p)
                return d.groupby("nemonico")["fecha"].max().rename("ultima_fecha").reset_index()
            cols = re.search(r"SELECT (.+?) FROM", sql).group(1).split(", ")
            return self._rango(self.mercado, "fecha", p)[cols]
        if TABLA.format(L.SAB) in sql:
            d = self._rango(self.sab, "fecha", p)
            agg = L._agregar_sab(d)
            return pd.DataFrame([dict(fecha=p["fecha"], **agg)]) if agg else pd.DataFrame(columns=["fecha"])
        raise AssertionError(f"Consulta no prevista: {sql}")


@pytest.fixture
def cliente(proyecto):
    pred = pd.DataFrame(predicciones(proyecto["lote2"], "v1"))
    pred["fecha_corte"] = pd.to_datetime(pred["fecha_corte"])
    mercado = pd.read_csv(proyecto["lote2"] / "mercado_valor_diario.csv", parse_dates=["fecha"])
    sab = pd.read_csv(proyecto["lote2"] / "actividad_sab_diaria.csv", parse_dates=["fecha"])
    corridas = pd.DataFrame([{c: None for c in L.RUN_COLS} | dict(run_id="r1", modelo_version="v1",
                             fecha_ejecucion_utc="2026-11-28T00:00:00", f1_clase_minoritaria=0.7,
                             f1_baseline_minoritaria=0.0, estado="OK")])
    return ClienteSimulado(pred, mercado, sab, corridas)


def test_consultas_parametrizadas_y_columnas_minimas(cliente):
    bq = L.BigQueryFuente(client=cliente)
    serie = bq.serie_valor("SIM0", "2024-05-01", "2024-06-30", "v1", 5)
    ev = bq.alertas("v1", 5, "2024-05-01", "2024-07-02", "SIM0")
    resumen = bq.resumen_corte("v1", 5, "2024-06-03")
    assert len(serie) and not serie.duplicated(["nemonico", "fecha"]).any()
    assert set(ev["resultado"]) <= set(L.RESULTADOS) and (ev["resultado"] == L.PENDIENTE).any()
    assert resumen["hhi"] == 5200.0
    for c in cliente.llamadas:
        assert c.location == "southamerica-west1"
        assert "SELECT *" not in c.sql and "bvl-analytics-2026.gold_analytics." in c.sql
        assert "SIM0" not in c.sql and "2024-" not in c.sql and "'v1'" not in c.sql   # valores solo como parámetros
        if L.MERCADO in c.sql or L.SAB in c.sql:
            assert "@desde" in c.sql or "@fecha" in c.sql or "@nemonico" in c.sql      # nunca la tabla completa
    pred_sql = next(c for c in cliente.llamadas if c.params.get("nemonico") == "SIM0" and L.PRED in c.sql)
    assert set(re.search(r"SELECT (.+?) FROM", pred_sql.sql).group(1).split(", ")) == set(L.PRED_COLS)
    assert pred_sql.tipos["desde"] == "DATE" and pred_sql.tipos["horizonte"] == "INT64"
    sab_sql = next(c for c in cliente.llamadas if L.SAB in c.sql)
    assert "GROUP BY fecha" in sab_sql.sql                                             # SAB agregada por fecha


def test_misma_logica_que_la_muestra(cliente, proyecto):
    from tests.conftest import publicar
    publicar(proyecto["db"], predicciones(proyecto["lote2"], "v1"), "run02")
    muestra = L.MuestraLocal(gold_dir=proyecto["lote2"]).alertas("v1", 5, "2024-05-01", "2024-07-02")
    remoto = L.BigQueryFuente(client=cliente).alertas("v1", 5, "2024-05-01", "2024-07-02")
    clave = ["nemonico", "fecha_corte"]
    a = muestra.sort_values(clave).reset_index(drop=True)[clave + ["resultado", "movimiento_max_pct"]]
    b = remoto.sort_values(clave).reset_index(drop=True)[clave + ["resultado", "movimiento_max_pct"]]
    pd.testing.assert_frame_equal(a, b)


def test_error_de_bigquery_se_informa(cliente):
    cliente.fallo = "403 Access Denied: Table gold_analytics.ml_predicciones_riesgo"
    with pytest.raises(L.ErrorFuente, match="BigQuery .*403 Access Denied"):
        L.BigQueryFuente(client=cliente).fechas_disponibles("v1", 5)


def test_app_con_bigquery_simulado_y_sin_fallback(cliente, monkeypatch):
    original = L.BigQueryFuente.__init__
    monkeypatch.setattr(L.BigQueryFuente, "__init__", lambda self, client=None, **kw: original(self, client=cliente, **kw))
    monkeypatch.setenv("DATA_BACKEND", "bigquery")
    st.cache_data.clear()
    st.cache_resource.clear()
    app = AppTest.from_file(APP, default_timeout=60).run()
    assert not app.exception and not app.error
    assert app.metric[0].value == "4"
    assert not any("SINTÉTICOS" in m.value for m in app.markdown)
    assert any("BIGQUERY" in m.value for m in app.markdown)
    app.segmented_control(key="vista").set_value("Seguimiento de alertas").run()
    assert not app.exception and app.metric[0].label == "Precisión ALTO"

    cliente.fallo = "403 Access Denied"
    st.cache_data.clear()
    app = AppTest.from_file(APP, default_timeout=60).run()
    assert not app.exception
    assert any("403 Access Denied" in e.value for e in app.error)
    assert not app.metric                                              # no cambia en silencio a la muestra
    assert not any("SINTÉTICOS" in m.value for m in app.markdown)
