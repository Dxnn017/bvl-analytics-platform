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
