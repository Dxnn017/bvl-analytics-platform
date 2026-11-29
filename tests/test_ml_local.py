"""ML local sobre Gold real: la web lee las predicciones locales, etiquetadas como no publicadas."""
import json

import pandas as pd
import pytest

from backend import exportar_gold as E
from backend.ml_local import ServicioMLLocal
from scripts.integration import api
from tests.conftest import predicciones, publicar

BASE = {"version": "v1", "horizonte": "5"}


def _manifiesto(carpeta, proyecto, **extra):
    man = dict(run_id="local-t1", modelo_version="v1", split="2024-04-30", db=str(proyecto["db"]),
               evaluacion=str(carpeta / "evaluacion.json"), gold_dir=str(proyecto["lote2"]), version_gold="vg-1",
               gold_exportado_utc="2026-11-29T00:00:00+00:00", features_excluidas=["hhi_mercado_fecha"],
               metricas=dict(modelo=dict(precision_alto=0.5, recall_alto=0.6, f1_alto=0.55)), creado_utc="2026-11-29", **extra)
    (carpeta / "manifiesto.json").write_text(json.dumps(man), encoding="utf-8")
    (carpeta / "evaluacion.json").write_text(json.dumps({"modelo": {"precision_alto": 0.5, "recall_alto": 0.6}}), encoding="utf-8")
    return man


def test_servicio_ml_local_no_es_sintetico_y_se_etiqueta(proyecto, tmp_path):
    publicar(proyecto["db"], predicciones(proyecto["lote2"], "v1"), "run02")
    _manifiesto(tmp_path, proyecto)
    srv = ServicioMLLocal(tmp_path)
    st, e = api.responder(srv, "estado", {})
    assert st == 200 and e["backend"] == "ml_local" and e["sintetico"] is False and e["ml_disponible"] is True
    assert e["ml_local"]["run_id"] == "local-t1" and "no publicado" in e["detalle"]
    assert e["ml_local"]["features_excluidas"] == ["hhi_mercado_fecha"]
    st, r = api.responder(srv, "resumen", BASE)
    assert st == 200 and r["valores"]
    st, n = api.responder(srv, "nemonicos", BASE)
    assert st == 200 and n["destacado"] in n["nemonicos"]          # «Por valor» abre en un valor con predicción
    st, c = api.responder(srv, "corridas", {})
    assert st == 200 and c["evaluacion"]["modelo"]["precision_alto"] == 0.5     # evaluación de la corrida local


def test_servicio_ml_local_sin_manifiesto(tmp_path):
    st, e = api.responder(ServicioMLLocal(tmp_path), "estado", {})
    assert st == 503 and "backend.ml_local" in e["error"]


def test_alertas_por_defecto_ultimos_60_dias(proyecto):
    filas = predicciones(proyecto["lote2"], "v1", desde="2024-01-02")
    publicar(proyecto["db"], filas, "run03")
    st, a = api.responder(api.Servicio("sample"), "alertas", BASE)
    assert st == 200 and (pd.Timestamp(a["hasta"]) - pd.Timestamp(a["desde"])).days <= api.VENTANA_ALERTAS


def test_exportar_gold_tipa_como_spark():
    cols = [("n", "bigint"), ("f", "date"), ("b", "boolean"), ("x", "double"), ("s", "string")]
    df = pd.DataFrame(dict(n=[1, None], f=["2025-01-02", None], b=[True, None], x=[1.5, None], s=["a", None], extra=[1, 2]))
    out = E.tipar(df, cols)
    assert list(out.columns) == ["n", "f", "b", "x", "s"]
    csv = out.to_csv(index=False).splitlines()
    assert csv[1] == "1,2025-01-02,true,1.5,a" and csv[2] == ",,,,"               # enteros sin ".0" (FAILFAST)


def test_diccionario_cubre_las_tablas_del_pipeline():
    dic = E.diccionario()
    assert set(E.TABLAS) <= set(dic) and all(dic[t] for t in E.TABLAS)


@pytest.mark.parametrize("valor,esperado", [("outputs/tmp/x", True), ("", False)])
def test_config_ml_local(valor, esperado):
    from backend.config import cargar
    assert cargar(dict(BVL_ML_LOCAL=valor)).publico()["ml_local"] is esperado
