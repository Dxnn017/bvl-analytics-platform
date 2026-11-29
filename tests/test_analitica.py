"""Analítica descriptiva Gold: tasas desde conteos, montos por moneda, distribución y concentración."""
import math

import pandas as pd
import pytest

from backend import analitica as An
from tests.test_backend import plataforma  # noqa: F401 - fixture compartida


def _mercado():
    filas = []
    for i, (fecha, r) in enumerate(zip(pd.date_range("2025-01-01", periods=25, freq="D"), [1.0, -2.0, 0.0, 3.0, 0.4] * 5)):
        filas.append(dict(nemonico="AAA", fecha=fecha, precio_cierre=10 + i, retorno_diario_pct=r, monto_negociado=100.0,
                          moneda_referencia="SOLES", tipo_valor="ACCIONES", razon_social="AAA S.A.", rango_intradia_pct=1.0,
                          tipo_cambio_venta=3.7))
    filas.append(dict(nemonico="BBB", fecha=pd.Timestamp("2025-01-02"), precio_cierre=5, retorno_diario_pct=-12.0,
                      monto_negociado=50.0, moneda_referencia=None, tipo_valor=None, razon_social=None,
                      rango_intradia_pct=None, tipo_cambio_venta=None))
    return pd.DataFrame(filas)


def test_mercado_tasas_desde_conteos_y_montos_por_moneda():
    out = An.analitica_mercado(_mercado())
    r = out["resumen"]
    assert r["valores"] == 2 and r["observaciones_retorno"] == 26
    assert r["movimientos_altos"] == 5 + 1                                   # 3,0 % ×5 y −12 %
    assert math.isclose(r["tasa_movimientos_altos"], 6 / 26)
    ene = out["mensual"][0]
    assert ene["montos"] == {"SOLES": 2500.0, "SIN_MONEDA": 50.0}             # nunca se mezclan monedas
    assert ene["al_alza"] + ene["a_la_baja"] + ene["sin_variacion"] == 26
    anio = out["por_anio"][0]
    assert (anio["BAJO"], anio["MEDIO"], anio["ALTO"]) == (10, 10, 6)       # 0 y 0,4 → BAJO; 1 y −2 → MEDIO
    aaa = next(v for v in out["liquidez"] if v["nemonico"] == "AAA")
    esperado = (1.01 * 0.98 * 1.0 * 1.03 * 1.004) ** 5 - 1
    assert math.isclose(aaa["retorno_acumulado_pct"], esperado * 100, rel_tol=1e-9)
    bbb = next(v for v in out["liquidez"] if v["nemonico"] == "BBB")
    assert bbb["volatilidad_diaria_pct"] is None                             # menos de 20 retornos
    assert out["monedas"] == ["SOLES", "SIN_MONEDA"]


def test_distribucion_excluye_ceros_y_respeta_umbrales():
    d = An.distribucion_retornos(pd.Series([0.0, 0.0, 0.3, -0.7, 1.2, -2.6, 2.5, 15.0, -11.0]))
    assert d["sin_variacion"] == 2 and d["sobre_limite"] == 1 and d["bajo_limite"] == 1
    assert sum(b["n"] for b in d["bins"]) == 5
    clase = {(b["desde"], b["hasta"]): b["clase"] for b in d["bins"]}
    assert clase[(0.0, 0.5)] == "BAJO" and clase[(-1.0, -0.5)] == "BAJO"
    assert clase[(1.0, 1.5)] == "MEDIO" and clase[(2.5, 3.0)] == "ALTO" and clase[(-3.0, -2.5)] == "ALTO"


def test_sab_participacion_y_hhi_del_periodo():
    df = pd.DataFrame([dict(fecha="2025-01-02", codigo_sab=c, sociedad_agente_bolsa=f"SAB {c}", monto_compras=m / 2,
                            monto_ventas=m / 2, monto_total=m, hhi_diario=None, estado_cobertura="DESCONOCIDA")
                       for c, m in (("A", 60.0), ("B", 30.0), ("C", 10.0))])
    out = An.analitica_sab(df, top=2)
    assert [round(s["participacion"], 2) for s in out["top"]] == [0.6, 0.3]
    assert out["otras"] == dict(sab=1, monto_total=10.0, participacion=0.1)
    assert math.isclose(out["resumen"]["hhi_periodo"], (0.36 + 0.09 + 0.01) * 10000)
    assert out["cobertura"] == {"DESCONOCIDA": 1} and out["mensual"][0]["hhi_mediano"] is None


def test_empresas_ultimo_trimestre_por_anio_y_medianas():
    base = dict(nombre_empresa="X", tipo_sector="BANCOS", moneda="PEN", apto_kpi_general=True, activo_total=100.0,
                pasivo_total=50.0, patrimonio_total=50.0, total_ingreso=10.0, roa_aproximado_pct=1.0, margen_neto_pct=5.0)
    filas = [dict(base, ruc="1", anio=2024, trimestre=2, periodo="2024-T2", fecha_fin_trimestre="2024-06-30", utilidad_neta=-5.0,
                  roe_aproximado_pct=-10.0, endeudamiento_pct=50.0),
             dict(base, ruc="1", anio=2024, trimestre=4, periodo="2024-T4", fecha_fin_trimestre="2024-12-31", utilidad_neta=8.0,
                  roe_aproximado_pct=16.0, endeudamiento_pct=40.0),
             dict(base, ruc="2", anio=2024, trimestre=4, periodo="2024-T4", fecha_fin_trimestre="2024-12-31", utilidad_neta=-1.0,
                  roe_aproximado_pct=-2.0, endeudamiento_pct=120.0, tipo_sector=None),
             dict(base, ruc="3", anio=2024, trimestre=4, periodo="2024-T4", fecha_fin_trimestre="2024-12-31", utilidad_neta=1.0,
                  roe_aproximado_pct=2.0, endeudamiento_pct=10.0, apto_kpi_general=False)]
    out = An.analitica_empresas(pd.DataFrame(filas))
    assert out["por_anio"] == [dict(anio=2024, empresas=2, con_utilidad=1, con_perdida=1, sin_dato=0)]   # T4, no T2; sin no aptas
    assert out["resumen"]["endeudamiento"]["mediana"] == 80.0
    assert {s["sector"] for s in out["sectores"]} == {"BANCOS", "Sin dato"}
    assert out["endeudamiento"][-1] == dict(desde=100, hasta=None, n=1)
    assert An.analitica_empresas(pd.DataFrame(filas), fecha_corte="2024-07-01")["por_anio"][0]["con_perdida"] == 1


def test_endpoint_analitica_local(plataforma):
    api = plataforma["api"]
    m = api.get("/api/analitica/mercado")
    assert m.status_code == 200 and m.json()["disponible"] and m.json()["fuente"] == "local"
    assert api.get("/api/analitica/sab").status_code == 200
    assert api.get("/api/analitica/empresas").status_code == 200
    assert api.get("/api/analitica/otra").status_code == 404
    assert api.get("/api/analitica/mercado", params=dict(desde="2024-05-01", hasta="2024-01-01")).status_code == 400


def test_sab_comparacion_mensual_por_sab():
    filas = []
    for mes, montos in (("2025-01-15", (60.0, 40.0)), ("2025-02-14", (30.0, 70.0))):
        for cod, m in zip("AB", montos):
            filas.append(dict(fecha=mes, codigo_sab=cod, sociedad_agente_bolsa=f"SAB {cod}", monto_compras=m / 2, monto_ventas=m / 2,
                              monto_total=m, hhi_diario=None, estado_cobertura="DESCONOCIDA"))
    out = An.analitica_sab(pd.DataFrame(filas))
    a = next(s for s in out["por_sab"] if s["codigo_sab"] == "A")
    assert [round(x["participacion"], 2) for x in a["serie"]] == [0.6, 0.3]      # monto SAB ÷ total del mes
    assert [x["monto"] for x in a["serie"]] == [60.0, 30.0]


def test_serie_empresas_marca_trimestres_duplicados():
    base = dict(nombre_empresa="X", tipo_sector="BANCOS", moneda="PEN", apto_kpi_general=True, activo_total=100.0, pasivo_total=50.0,
                patrimonio_total=50.0, total_ingreso=10.0, utilidad_neta=1.0, roe_aproximado_pct=2.0, roa_aproximado_pct=1.0,
                endeudamiento_pct=50.0, margen_neto_pct=10.0, anio=2024, trimestre=1)
    filas = [dict(base, ruc="1", periodo="2024-T1", fecha_fin_trimestre="2024-03-31"),
             dict(base, ruc="1", periodo="2024-T2", fecha_fin_trimestre="2024-06-30", total_ingreso=20.0),
             dict(base, ruc="1", periodo="2024-T2", fecha_fin_trimestre="2024-06-30", total_ingreso=21.0),
             dict(base, ruc="2", periodo="2024-T1", fecha_fin_trimestre="2024-03-31", moneda="USD")]
    out = An.serie_empresas(pd.DataFrame(filas), ["1", "2", "9"])
    uno = next(e for e in out["empresas"] if e["clave"] == "1")
    assert [p["duplicado_trimestre"] for p in uno["serie"]] == [False, True, True]
    assert out["mezcla_monedas"] is True and {e["clave"] for e in out["empresas"]} == {"1", "2"}


def test_endpoints_moneda_y_serie_empresas(plataforma):
    api = plataforma["api"]
    todo = api.get("/api/indicadores/mercado", params=dict(dias=30)).json()
    assert todo["monedas_disponibles"] == ["PEN"]
    pen = api.get("/api/indicadores/mercado", params=dict(dias=30, moneda="PEN")).json()
    assert len(pen["serie"]) == len(todo["serie"]) and pen["moneda"] == "PEN"
    assert api.get("/api/indicadores/mercado", params=dict(dias=30, moneda="SIN_MONEDA")).json()["serie"] == []
    assert api.get("/api/indicadores/mercado", params=dict(moneda="pen; drop")).status_code == 400
    assert {"precio_apertura", "precio_maximo", "precio_minimo"} <= set(todo["serie"][0])
    r = api.get("/api/analitica/empresas/serie", params=dict(empresas="20000000000,20000000001"))
    assert r.status_code == 200 and len(r.json()["empresas"]) == 2
    assert api.get("/api/analitica/empresas/serie", params=dict(empresas="1,2,3,4,5")).status_code == 400


@pytest.mark.parametrize("cols", [("fecha; DROP",), ("a b",)])
def test_gold_rechaza_columnas_no_validas(cols):
    from backend.consultas import ConsultasBigQuery
    from backend.config import cargar
    with pytest.raises(ValueError):
        ConsultasBigQuery(cargar(dict(BVL_LECTURAS="bigquery")), cliente=object()).tabla_gold("t", cols)
