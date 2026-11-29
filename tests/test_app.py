"""Pantallas con Streamlit AppTest sobre la muestra local (sin credenciales)."""
import sqlite3

import pandas as pd
from streamlit.testing.v1 import AppTest

from scripts.integration.registro import PRED
from tests.conftest import APP, predicciones, publicar


def abrir():
    app = AppTest.from_file(APP, default_timeout=60).run()
    assert not app.exception, app.exception
    return app


def textos(app):
    return " ".join(m.value for m in app.markdown)


def tabla_con(app, columna):
    return next(d.value for d in app.dataframe if columna in d.value.columns)


def metricas(app):
    return {m.label: m.value for m in app.metric}


def test_historia_completa_y_navegacion(proyecto):
    publicar(proyecto["db"], predicciones(proyecto["lote2"], "v1"), "run02")
    app = abrir()
    assert app.sidebar.selectbox(key="snapshot").value.startswith("Lote 2")
    assert app.selectbox(key="rs_corte").value == pd.Timestamp("2024-07-02").date()   # última fecha por defecto
    assert "Consultando el corte <b>mar 02 jul 2024</b>" in textos(app)
    assert "DATOS SINTÉTICOS" in textos(app)
    assert metricas(app)["Valores evaluados"] == "4"
    destino = app.selectbox(key="rs_destino").value
    app.button(key="rs_ir").click().run()                                            # resumen -> detalle
    assert not app.exception and app.segmented_control(key="vista").value == "Análisis por valor"
    assert app.selectbox(key="av_nem").value == destino
    assert "Frecuencia 20 d" in metricas(app) and not app.error
    assert "20 días calendario" in textos(app)
    app.button(key="av_ir").click().run()                                            # detalle -> seguimiento
    assert not app.exception and app.segmented_control(key="vista").value == "Seguimiento de alertas"
    assert app.selectbox(key="sg_nem").value == destino
    assert "2,5 % o más" in textos(app) and "UMBRAL PROVISIONAL" in textos(app)
    assert {"Precisión ALTO", "Recall ALTO", "F1 ALTO", "Soporte ALTO", "Pendientes excluidos"} <= set(metricas(app))
    assert int(metricas(app)["Pendientes excluidos"]) > 0
    tabla = tabla_con(app, "Resultado")
    assert tabla["Resultado"].str.contains("Pendiente de evaluación").any()
    assert tabla.loc[tabla["Resultado"].str.contains("Pendiente"), f"Mayor |ret.| 5d (%)"].isna().all()
    assert not tabla.duplicated(["Nemónico", "Corte"]).any()
    assert "Métricas del entrenamiento" in textos(app)                              # separadas del seguimiento


def test_seleccion_de_version_y_fecha(proyecto):
    publicar(proyecto["db"], predicciones(proyecto["lote1"], "v2"), "run02")
    with sqlite3.connect(proyecto["db"]) as con:
        filas = con.execute(f"SELECT fecha_corte, SUM(modelo_version='v1' AND clase_predicha=2), "
                            f"SUM(modelo_version='v2' AND clase_predicha=2) FROM {PRED} GROUP BY fecha_corte "
                            "HAVING SUM(modelo_version='v1' AND clase_predicha=2) != "
                            "SUM(modelo_version='v2' AND clase_predicha=2) ORDER BY fecha_corte").fetchall()
    fecha, alto_v1, alto_v2 = filas[0]
    fecha = pd.Timestamp(fecha).date()
    app = abrir()
    assert app.selectbox(key="version").value == "v2"                                # versión de la corrida más reciente
    app.selectbox(key="rs_corte").set_value(fecha).run()
    assert f"Consultando el corte <b>{['lun', 'mar', 'mié', 'jue', 'vie'][fecha.weekday()]} {fecha.day:02d}" in textos(app)
    assert metricas(app)["Clasificados ALTO"] == str(alto_v2)
    app.selectbox(key="version").set_value("v1").run()
    assert not app.exception and app.selectbox(key="rs_corte").value == fecha        # la fecha se conserva
    assert metricas(app)["Clasificados ALTO"] == str(alto_v1)


def test_lote2_snapshot_y_correccion_al_refrescar(proyecto):
    app = abrir()
    app.selectbox(key="rs_corte").set_value(pd.Timestamp("2024-05-30").date()).run()
    antes = app.dataframe(key="rs_tabla").value.set_index("Nemónico").loc["SIM0", "Score"]
    publicar(proyecto["db"], predicciones(proyecto["lote2"], "v1"), "run02")         # lote 2 con corrección
    app.run()                                                                        # refrescar
    despues = app.dataframe(key="rs_tabla").value.set_index("Nemónico").loc["SIM0", "Score"]
    assert despues > antes
    app.sidebar.selectbox(key="snapshot").set_value(app.sidebar.selectbox(key="snapshot").options[0]).run()
    assert any("termina antes que las predicciones" in w.value for w in app.sidebar.warning)   # lote 1 incoherente
    app.selectbox(key="rs_corte").set_value(pd.Timestamp("2024-07-02").date()).run()
    assert metricas(app)["HHI del mercado · SAB"] == "Sin dato de cobertura suficiente"
    app.sidebar.selectbox(key="snapshot").set_value(app.sidebar.selectbox(key="snapshot").options[1]).run()
    tabla = app.dataframe(key="rs_tabla").value
    publicar(proyecto["db"], predicciones(proyecto["lote2"], "v1"), "run03")         # repetir el lote
    app.run()
    pd.testing.assert_frame_equal(tabla, app.dataframe(key="rs_tabla").value)
    assert not app.sidebar.warning


def test_estados_vacios_y_errores(proyecto, monkeypatch, tmp_path):
    app = abrir()
    app.segmented_control(key="vista").set_value("Seguimiento de alertas").run()
    app.selectbox(key="sg_nem").set_value("SIM1").run()
    app.date_input(key="sg_desde").set_value(pd.Timestamp("2024-06-20").date()).run()
    app.date_input(key="sg_hasta").set_value(pd.Timestamp("2024-06-10").date()).run()
    assert any("posterior a la final" in e.value for e in app.error)
    monkeypatch.setenv("ML_DB", str(tmp_path / "vacia.sqlite"))
    app = abrir()
    assert any("Aún no se generó" in e.value for e in app.error)
    monkeypatch.setenv("DATA_BACKEND", "postgres")
    app = abrir()
    assert any("no es válido" in e.value for e in app.error)
