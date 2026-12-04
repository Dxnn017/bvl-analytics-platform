"""Lógica común del adaptador: cruce, etiqueta, pendientes, cobertura, lote 2 e idempotencia."""
import sqlite3

import pandas as pd
import pytest

from scripts.integration import lectura as L
from scripts.integration.registro import PRED, RUN
from scripts.processing.etiqueta import UMBRAL_ALTO, clase_movimiento
from tests.conftest import predicciones, publicar


def _pred(rows, version="v1", h=5):
    return pd.DataFrame([dict(nemonico=n, fecha_corte=pd.Timestamp(f), clase_predicha=c, score_riesgo=s,
                              modelo_version=version, horizonte_dias=h) for n, f, c, s in rows])


def _mercado(rows):
    return pd.DataFrame([dict(nemonico=n, fecha=pd.Timestamp(f), retorno_diario_pct=r, precio_cierre=100.0)
                         for n, f, r in rows])


def test_cruce_una_fila_por_valor_y_corte():
    m = _mercado([("A", "2024-01-01", 0.1), ("A", "2024-01-02", 0.2), ("A", "2024-01-04", 0.3)])
    p = _pred([("A", "2024-01-02", 0, .1), ("A", "2024-01-04", 2, .9), ("A", "2024-01-05", 1, .5)])
    s = L.unir_serie(m, p)
    assert len(s) == 4 and not s.duplicated(["nemonico", "fecha"]).any()
    assert s.loc[s["fecha"] == "2024-01-03"].empty                      # no se inventa el día sin cotización
    assert s.loc[s["fecha"] == "2024-01-05", "precio_cierre"].isna().all()  # corte sin mercado: precio faltante, no cero
    with pytest.raises(L.ErrorFuente, match="duplicadas"):
        L.unir_serie(pd.concat([m, m.iloc[:1]]), p)
    with pytest.raises(L.ErrorFuente, match="una sola versión"):
        L.unir_serie(m, pd.concat([p, _pred([("A", "2024-01-01", 0, .1)], version="v2")]))


def test_clase_observada_reutiliza_la_etiqueta_del_pipeline():
    mov = pd.Series([0.0, 0.99, 1.0, 2.49, UMBRAL_ALTO, 7.0, None], dtype=float)
    esperado = [clase_movimiento(v) for v in mov]
    obtenido = [None if pd.isna(v) else int(v) for v in L.clase_observada(mov)]
    assert obtenido == esperado == [0, 0, 1, 1, 2, 2, None]


def test_resultados_y_pendientes():
    mercado = _mercado([
        ("A", "2024-01-02", 3.0), ("A", "2024-01-03", -0.2), ("A", "2024-01-08", 0.1), ("A", "2024-01-09", 0.2),
        ("A", "2024-01-15", 0.1), ("A", "2024-01-16", 2.6), ("A", "2024-01-20", 0.4),
        ("B", "2024-01-02", 0.1), ("B", "2024-01-20", 0.1)])
    pred = _pred([
        ("A", "2024-01-01", 2, .9),   # |3,0| al día siguiente -> acierto
        ("A", "2024-01-07", 2, .8),   # máx 0,2 -> falsa alarma
        ("A", "2024-01-14", 0, .1),   # 2,6 -> movimiento alto sin alerta
        ("A", "2024-01-08", 0, .1),   # 0,2 -> sin alerta ni movimiento alto
        ("A", "2024-01-17", 2, .9),   # 17+5=22 > última fecha 20 -> horizonte incompleto
        ("B", "2024-01-03", 2, .9)])  # horizonte completo pero sin retornos observados
    ev = L.evaluar_alertas(pred, mercado, mercado.groupby("nemonico")["fecha"].max())
    res = dict(zip(zip(ev["nemonico"], ev["fecha_corte"].dt.day), ev["resultado"]))
    assert res == {("A", 1): L.ACIERTO, ("A", 7): L.FALSA, ("A", 14): L.OMISION, ("A", 8): L.NEGATIVO,
                   ("A", 17): L.PENDIENTE, ("B", 3): L.PENDIENTE}
    assert ev.loc[ev["fecha_corte"].dt.day == 1, "movimiento_max_pct"].item() == 3.0
    m = L.metricas_alto(ev)
    assert (m["evaluados"], m["pendientes"], m["soporte_alto"], m["alertas_alto"]) == (4, 2, 2, 2)
    assert m["precision_alto"] == 0.5 and m["recall_alto"] == 0.5 and m["f1_alto"] == 0.5
    assert m["proporcion_alertas_alto"] == 2 / 4                      # conteo ÷ evaluados, no promedio de ratios


def test_cobertura_y_hhi_sin_dato():
    pred = pd.DataFrame({"hhi_mercado_fecha": [5200.0, 5200.0]})
    base = dict(filas_sab=2, sab_distintos=2, filas_cobertura_completa=2, filas_cobertura_parcial=0,
                filas_cobertura_desconocida=0, hhi_presente=2, variantes_hhi=1, hhi_candidato=5200.0)
    assert L.resolver_hhi(pred, L.evaluar_cobertura(base))[0] == 5200.0
    parcial = dict(base, filas_cobertura_completa=1, filas_cobertura_parcial=1)
    assert L.evaluar_cobertura(parcial)["estado"] == "MIXTA_O_INCONSISTENTE"
    assert L.resolver_hhi(pred, L.evaluar_cobertura(parcial))[0] is None
    assert L.resolver_hhi(pred.assign(hhi_mercado_fecha=[5200.0, None]), L.evaluar_cobertura(base))[0] is None
    assert L.resolver_hhi(pred, L.evaluar_cobertura(None))[0] is None


def test_lectura_lote2_y_snapshot_coherente(proyecto):
    publicar(proyecto["db"], predicciones(proyecto["lote2"], "v1"), "run02")
    snaps = L.snapshots_locales()
    assert [s["nombre"].split(" · ")[0] for s in snaps] == ["Lote 1", "Lote 2"]
    assert L.elegir_snapshot(snaps, pd.Timestamp("2024-07-02"))["nombre"].startswith("Lote 2")
    lote2 = L.MuestraLocal(gold_dir=proyecto["lote2"])
    assert lote2.fechas_disponibles("v1", 5)[0] == pd.Timestamp("2024-07-02").date()
    s = lote2.serie_valor("SIM0", "2024-05-25", "2024-07-02", "v1", 5)
    assert not s.duplicated(["nemonico", "fecha"]).any() and s["en_mercado"].all()
    assert s.loc[s["fecha"] == "2024-05-30", "monto_negociado"].item() > 50000   # corrección del lote 2
    post = lote2.retornos_posteriores("SIM0", "2024-07-02")
    assert set(post["situacion"]) == {"Aún sin dato"} and post["retorno_diario_pct"].isna().all()
    post = lote2.retornos_posteriores("SIM0", "2024-06-14")                  # vie: sáb/dom sin cotización
    assert list(post["situacion"])[:2] == ["Fin de semana", "Fin de semana"]
    lote1 = L.MuestraLocal(gold_dir=proyecto["lote1"])
    s1 = lote1.serie_valor("SIM0", "2024-05-25", "2024-07-02", "v1", 5)
    assert (~s1["en_mercado"]).sum() >= 1                                     # cortes del lote 2 sin mercado en lote 1
    assert lote1.resumen_corte("v1", 5, "2024-07-02")["hhi"] is None          # sin SAB en lote 1 para esa fecha


def test_correccion_historica_y_repeticion_idempotente(proyecto):
    fuente = L.MuestraLocal(gold_dir=proyecto["lote2"])
    antes = fuente.resumen_corte("v1", 5, "2024-05-30")["pred"].set_index("nemonico")
    publicar(proyecto["db"], predicciones(proyecto["lote2"], "v1"), "run02")
    despues = fuente.resumen_corte("v1", 5, "2024-05-30")["pred"].set_index("nemonico")
    assert despues.loc["SIM0", "score_riesgo"] > antes.loc["SIM0", "score_riesgo"]
    assert despues.drop(index="SIM0")["score_riesgo"].equals(antes.drop(index="SIM0")["score_riesgo"])
    alertas = fuente.alertas("v1", 5, "2024-05-01", "2024-07-02")
    publicar(proyecto["db"], predicciones(proyecto["lote2"], "v1"), "run03")
    pd.testing.assert_frame_equal(alertas, fuente.alertas("v1", 5, "2024-05-01", "2024-07-02"))
    with sqlite3.connect(proyecto["db"]) as con:
        assert con.execute(f"SELECT COUNT(*) FROM {PRED} GROUP BY nemonico, fecha_corte, horizonte_dias, "
                           "modelo_version HAVING COUNT(*) > 1").fetchall() == []
        ultima = con.execute(f"SELECT registros_insertados, registros_actualizados FROM {RUN} "
                             "WHERE run_id = 'run03'").fetchone()
    assert ultima == (0, 0)


def test_muestra_no_generada_mensaje_claro(tmp_path):
    with pytest.raises(L.MuestraNoGenerada, match="Aún no se generó"):
        L.MuestraLocal(db=tmp_path / "falta.sqlite")
    with pytest.raises(L.ErrorFuente, match="no es válido"):
        L.crear_fuente("oracle")
