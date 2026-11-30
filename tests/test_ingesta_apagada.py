"""La web desplegada no acepta carga manual (BVL_INGESTA_DESHABILITADA=1), aun en modo gcp."""
import pytest

from backend.config import ErrorConfiguracion, cargar


def test_ingesta_apagada_en_gcp(monkeypatch):
    for k, v in {"BVL_ENV": "gcp", "BVL_LECTURAS": "bigquery", "BVL_INGESTA_DESHABILITADA": "1",
                 "BRONZE_LANDING_BUCKET": "b"}.items():
        monkeypatch.setenv(k, v)
    cfg = cargar()
    assert cfg.ingesta_habilitada is False and cfg.publico()["ingesta_habilitada"] is False
    with pytest.raises(ErrorConfiguracion, match="Carga manual deshabilitada"):
        cfg.validar_ingesta()


def test_sin_variable_conserva_comportamiento(monkeypatch):
    monkeypatch.setenv("BVL_ENV", "gcp")
    monkeypatch.setenv("BVL_LECTURAS", "bigquery")
    monkeypatch.delenv("BVL_INGESTA_DESHABILITADA", raising=False)
    assert cargar().ingesta_habilitada is True


def test_ventanas_por_defecto_cubren_cortes_tras_el_hueco():
    """Con el hueco Gold, una ventana de 60 días tras el 27/11/2026 tendría 1 corte; se amplía a N cortes."""
    import pandas as pd
    from scripts.integration.api import _desde_cortes
    fechas = ["2026-11-27"] + [d.date().isoformat() for d in pd.bdate_range("2025-11-01", "2025-12-31")][::-1]
    d = _desde_cortes(fechas, pd.Timestamp("2026-11-27"), 60, 30)
    assert sum(pd.Timestamp(x) >= d for x in fechas) == 30
    denso = [d.date().isoformat() for d in pd.bdate_range("2025-01-01", "2025-12-31")][::-1]
    assert _desde_cortes(denso, pd.Timestamp("2025-12-31"), 60, 30) == pd.Timestamp("2025-11-01")
