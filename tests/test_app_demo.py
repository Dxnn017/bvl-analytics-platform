"""App de la demo (Streamlit AppTest) sobre el backend local en proceso."""
import streamlit as st
from streamlit.testing.v1 import AppTest

from tests.conftest import RAIZ_REPO
from tests.test_backend import enviar, lote_valido, plataforma, procesar  # noqa: F401 - fixture

APP = str(RAIZ_REPO / "app_demo.py")


def abrir():
    st.cache_data.clear()
    st.cache_resource.clear()
    app = AppTest.from_file(APP, default_timeout=60).run()
    assert not app.exception, app.exception
    return app


def test_tres_pestañas_sin_autorizacion_de_publicacion(plataforma):  # noqa: F811
    app = abrir()
    assert [t.label for t in app.tabs] == ["1 · Carga SMV y trazabilidad", "2 · Valor de negocio BVL",
                                          "3 · Predicciones ML"]
    etiquetas = " ".join(b.label for b in app.button).lower()
    assert "autoriz" not in etiquetas and "publicar" not in etiquetas
    metricas = {m.label: m.value for m in app.metric}
    esperado = plataforma["servicio"].indicadores_mercado()["kpis"]["valores_con_cotizacion"]
    assert metricas["Valores con cotización"] == str(esperado) and "●●● ALTO" in metricas
    assert not app.error


def test_seguimiento_por_run_id_y_refresco(plataforma):  # noqa: F811
    p = plataforma
    app = abrir()
    run_id = enviar(p["api"], lote_valido(p)).json()["run_id"]
    app.text_input(key="run_input").set_value(run_id).run()
    assert any("EN_PROCESO" in i.value for i in app.info)
    procesar(p, run_id)
    app.button(key="refrescar_estado").click().run()
    assert not app.exception
    assert any("PROCESADO" in s.value for s in app.success)
    metricas = {m.label: m.value for m in app.metric}
    assert metricas["Valores con cotización"] == "2"              # Gold nuevo tras el refresco
    assert metricas["Valores que cambiaron"] == "3"
    tabla = next(d.value for d in app.dataframe if "Cambio" in getattr(d.value, "columns", []))
    tabla = getattr(tabla, "data", tabla)                       # Styler → DataFrame
    assert set(tabla.loc[tabla["Cambio"] != "", "nemonico"]) == {"SIM0", "SIM1", "SIM2"}
