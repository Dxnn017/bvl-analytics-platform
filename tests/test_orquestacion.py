"""Orquestación candidata landing → Bronze → F8 (sin GCP): promotor, preparador y empaquetado ML."""
import hashlib
import json
import zipfile
from datetime import datetime, timedelta, timezone

import pytest

from scripts.orquestacion import preparar_f8 as P
from scripts.orquestacion import promotor_landing_bronze as PR

BRONZE, CONTROL, SILVER = PR.BRONZE, PR.CONTROL, "bvl26-silver-7f3a9c"
AHORA = datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc)


class PreconditionFailed(Exception):
    code = 412


class Blob:
    def __init__(self, gcs, bucket, name, generation=None):
        self.gcs, self.bucket, self.name, self.pin = gcs, bucket, name, generation

    @property
    def generation(self):
        return self.gcs.obj.get((self.bucket, self.name), (None, None))[1]

    def upload_from_string(self, data, content_type=None, if_generation_match=None, **_):
        if if_generation_match == 0 and (self.bucket, self.name) in self.gcs.obj:
            raise PreconditionFailed()
        if self.gcs.fallar_en and self.gcs.fallar_en in self.name:
            self.gcs.fallar_en = None
            raise RuntimeError("corte simulado")
        self.gcs.gen += 1
        self.gcs.obj[(self.bucket, self.name)] = (data, self.gcs.gen)

    def download_as_bytes(self, if_generation_match=None, **_):
        datos, gen = self.gcs.obj[(self.bucket, self.name)]
        esperado = if_generation_match or self.pin
        if esperado is not None and int(esperado) != gen:
            raise RuntimeError("412 generación distinta")
        return datos


class Bucket:
    def __init__(self, gcs, name):
        self.gcs, self.name = gcs, name

    def blob(self, name, generation=None):
        return Blob(self.gcs, self.name, name, generation)

    def get_blob(self, name):
        return Blob(self.gcs, self.name, name) if (self.name, name) in self.gcs.obj else None


class GCS:
    def __init__(self):
        self.obj, self.gen, self.fallar_en = {}, 100, None

    def bucket(self, name):
        return Bucket(self, name)

    def poner(self, bucket, name, datos):
        datos = datos if isinstance(datos, bytes) else json.dumps(datos).encode()
        self.gen += 1
        self.obj[(bucket, name)] = (datos, self.gen)
        return dict(uri=f"gs://{bucket}/{name}", generation=str(self.gen), sha256=hashlib.sha256(datos).hexdigest())

    def json(self, bucket, name):
        return json.loads(self.obj[(bucket, name)][0])


def smv(n=2):
    filas = [dict(FechaCotizacion="01/12/2026 00:00:00", Valor=f"SIM{i}", Descripcion=f"Valor SIM{i}",
                  FechaAnterior="30/11/2026 00:00:00", Cierre_Anterior=100.0, Cierre_Actual=101.0, Apertura_Actual=100.0,
                  Maxima_Actual=102.0, Minima_Actual=99.0, Promedio_Actual=100.5, Monto_Negociado=2500.0,
                  FechaRegistro="01/12/2026 18:00:00") for i in range(n)]
    return json.dumps({"Resultado": filas}).encode()


def landing(gcs, contenido=None):
    contenido = contenido or smv()
    sha = hashlib.sha256(contenido).hexdigest()
    ref = gcs.poner(BRONZE, f"landing/smv/cotizaciones/preflight_id=smv-cotizaciones-{sha[:16]}/cotizaciones_{sha}.json", contenido)
    return ref, sha


def politica(gcs, **cambios):
    doc = dict(schema_version=PR.SCHEMA_POLITICA, estado="APROBADA", datasets=["smv/cotizaciones", "bvl/cotizaciones"],
               vigente_hasta_utc=(AHORA + timedelta(days=30)).isoformat(), max_bytes_por_lote=25 * 1024 * 1024,
               max_registros_por_lote=5000)
    doc.update(cambios)
    return gcs.poner(CONTROL, "politicas/recurrente/cotizaciones/v1.json", doc)


def test_sin_politica_queda_pendiente_de_quality():
    gcs = GCS()
    ref, sha = landing(gcs)
    r = PR.promover(gcs, landing_uri=ref["uri"], landing_generation=ref["generation"], sha256=sha, ahora=AHORA)
    run = r["run_id"]
    assert r["estado"] == "PROMOVIDO" and r["status"] == "BRONZE_PENDIENTE_QUALITY" and r["quality_approved"] is False
    assert run == f"smv-cotizaciones-20261201-{sha[:10]}-20261201T100000Z"
    assert (BRONZE, f"smv/cotizaciones/run_id={run}/cotizaciones_smv_20261201.json") in gcs.obj
    man = gcs.json(CONTROL, f"manifests/bronze/smv/cotizaciones/run_id={run}/manifest.json")
    assert man["quality_approved"] is False and man["silver_consumption_allowed"] is False
    assert man["files"][0]["sha256"] == sha and man["files"][0]["size_bytes"] == len(smv())
    idx = gcs.json(CONTROL, f"index/landing/preflight_id=smv-cotizaciones-{sha[:16]}.json")
    assert idx["run_id"] == run and idx["manifest_sha256"] == hashlib.sha256(
        gcs.obj[(CONTROL, f"manifests/bronze/smv/cotizaciones/run_id={run}/manifest.json")][0]).hexdigest()


def test_con_politica_vigente_el_bronze_queda_aprobado():
    gcs = GCS()
    ref, sha = landing(gcs)
    r = PR.promover(gcs, landing_uri=ref["uri"], landing_generation=ref["generation"], politica=politica(gcs), ahora=AHORA)
    man = gcs.json(CONTROL, f"manifests/bronze/smv/cotizaciones/run_id={r['run_id']}/manifest.json")
    assert man["status"] == "BRONZE_COMPLETADO" and man["quality_approved"] is True and man["silver_consumption_allowed"] is True


@pytest.mark.parametrize("cambio", [dict(estado="BORRADOR"), dict(datasets=["bvl/cotizaciones"]),
                                    dict(vigente_hasta_utc="2026-11-01T00:00:00+00:00"), dict(max_registros_por_lote=1)])
def test_politica_no_aplicable_no_aprueba(cambio):
    gcs = GCS()
    ref, _ = landing(gcs)
    r = PR.promover(gcs, landing_uri=ref["uri"], landing_generation=ref["generation"], politica=politica(gcs, **cambio), ahora=AHORA)
    assert r["quality_approved"] is False and r["status"] == "BRONZE_PENDIENTE_QUALITY"


def test_idempotente_y_reanudable_tras_un_corte():
    gcs = GCS()
    ref, sha = landing(gcs)
    gcs.fallar_en = "manifests/bronze"                       # se corta después de copiar a Bronze
    with pytest.raises(RuntimeError):
        PR.promover(gcs, landing_uri=ref["uri"], landing_generation=ref["generation"], ahora=AHORA)
    r = PR.promover(gcs, landing_uri=ref["uri"], landing_generation=ref["generation"], ahora=AHORA + timedelta(minutes=5))
    assert r["estado"] == "PROMOVIDO" and r["run_id"].endswith("20261201T100000Z")   # reutiliza el run_id reservado
    otra = PR.promover(gcs, landing_uri=ref["uri"], landing_generation=ref["generation"], ahora=AHORA + timedelta(hours=1))
    assert otra["estado"] == "YA_PROMOVIDO" and otra["run_id"] == r["run_id"]
    assert sum(1 for b, n in gcs.obj if b == BRONZE and n.startswith("smv/")) == 1


def test_rechaza_sha_generacion_o_ruta_incorrectos():
    gcs = GCS()
    ref, sha = landing(gcs)
    with pytest.raises(PR.PromocionInvalida, match="SHA-256"):
        PR.promover(gcs, landing_uri=ref["uri"], landing_generation=ref["generation"], sha256="0" * 64, ahora=AHORA)
    with pytest.raises(RuntimeError, match="generación"):
        PR.promover(gcs, landing_uri=ref["uri"], landing_generation="1", ahora=AHORA)
    otro = gcs.poner(BRONZE, "smv/cotizaciones/x.json", smv())
    with pytest.raises(PR.PromocionInvalida, match="landing"):
        PR.promover(gcs, landing_uri=otro["uri"], landing_generation=otro["generation"], ahora=AHORA)
    malo = gcs.poner(BRONZE, "landing/smv/cotizaciones/x/malo.json", b'{"Resultado": []}')
    with pytest.raises(PR.PromocionInvalida, match="Prevalidación"):
        PR.promover(gcs, landing_uri=malo["uri"], landing_generation=malo["generation"], ahora=AHORA)


def _bronze_aprobado(gcs):
    ref, _ = landing(gcs)
    return PR.promover(gcs, landing_uri=ref["uri"], landing_generation=ref["generation"], politica=politica(gcs), ahora=AHORA)["run_id"]


def test_preparar_f8_espera_a_quality_y_luego_arma_job_args():
    gcs = GCS()
    run = _bronze_aprobado(gcs)
    att = P.intento_para(AHORA)
    assert att == "silver-bvl-20261201T100000Z"
    assert P.preparar(gcs, run_id=run, attempt_id=att)["estado"] == "PENDIENTE_SILVER_REGISTRO"
    ver = "v01-bvl-bronze-inicial-20261125-001-cotizaciones-4cd3944afbbf413e"
    gcs.poner(CONTROL, f"version_registry/silver/{P.PRODUCTO}/current.json", {"version_id": ver})
    gcs.poner(CONTROL, f"manifests/silver/{P.PRODUCTO}/version_id={ver}/manifest.json", {"version_id": ver})
    pend = P.preparar(gcs, run_id=run, attempt_id=att, release=None)
    assert pend["estado"] == "PENDIENTE_QUALITY_SILVER" and len(pend["faltan"]) == 3
    assert P.solicitar_autorizacion(gcs, run_id=run, attempt_id=att, ahora=AHORA)["estado"] == "SOLICITADA"
    assert P.solicitar_autorizacion(gcs, run_id=run, attempt_id=att)["estado"] == "YA_SOLICITADA"
    base = f"run_id={run}/attempt_id={att}/"
    gcs.poner(CONTROL, f"events/approved/f8/supervised/silver/{base}execution_context.json", {"event_id": "evt-20261201-0001"})
    gcs.poner(CONTROL, f"authorizations/recurrent/silver/cotizaciones/{base}authorization.json", {"ok": True})
    gcs.poner(CONTROL, f"authorizations/recurrent/silver/cotizaciones/{base}authorization.sig", b"firma")
    gcs.poner(CONTROL, "releases/silver/f8/commit=fb474ad/MANIFIESTO.json", {"commit": "fb474ad"})
    listo = P.preparar(gcs, run_id=run, attempt_id=att, ingestion_date="2026-12-01",
                       release={"commit": "f" * 40, "manifest_uri": f"gs://{CONTROL}/releases/silver/f8/commit=fb474ad/MANIFIESTO.json"})
    assert listo["estado"] == "LISTO", listo
    arg = listo["argumento_f8"]
    assert arg["mode"] == "SILVER_STAGING" and arg["batch_id"] == "silver-bvl-20261201t100000z"
    ja = arg["job_args"]
    assert ja[ja.index("--run-id") + 1] == run and ja[ja.index("--attempt-id") + 1] == att
    assert ja[ja.index("--bronze") + 1] == f"gs://{BRONZE}/smv/cotizaciones/run_id={run}/cotizaciones_smv_20261201.json"
    assert ja[ja.index("--current") + 1] == f"gs://{SILVER}/versions/{P.PRODUCTO}/version={ver}/"
    assert "--quality-authorization-uri" in ja and "--silver-manifest-sha256" in ja


def test_preparar_no_avanza_si_el_bronze_no_esta_aprobado():
    gcs = GCS()
    ref, _ = landing(gcs)
    run = PR.promover(gcs, landing_uri=ref["uri"], landing_generation=ref["generation"], ahora=AHORA)["run_id"]
    assert P.preparar(gcs, run_id=run, attempt_id="silver-bvl-x1234567")["estado"] == "PENDIENTE_QUALITY_BRONZE"


def test_resultado_silver_lee_el_recibo_oficial():
    gcs = GCS()
    assert P.resultado_silver(gcs, run_id="smv-cotizaciones-x1234567", attempt_id="a1234567")["estado"] == "SIN_RECIBO"
    gcs.poner(CONTROL, "audit/silver/cotizaciones/run_id=smv-cotizaciones-x1234567/attempt_id=a1234567/result.json",
              {"estado": "STAGING_VALIDADO_NO_PUBLICADO", "reporte_incremental": {"nuevas": 2, "sin_cambio": 0}})
    r = P.resultado_silver(gcs, run_id="smv-cotizaciones-x1234567", attempt_id="a1234567")
    assert r["estado"] == "STAGING_VALIDADO_NO_PUBLICADO" and r["conteos"] == {"nuevas": 2, "sin_cambio": 0}


def test_seguimiento_muestra_bronze_pendiente_de_quality():
    from types import SimpleNamespace
    from backend.config import cargar
    from backend.seguimiento_gcp import SeguimientoGCP
    gcs = GCS()
    ref, sha = landing(gcs)
    PR.promover(gcs, landing_uri=ref["uri"], landing_generation=ref["generation"], ahora=AHORA)
    cfg = cargar(dict(BVL_ENV="gcp", BRONZE_LANDING_BUCKET=BRONZE,
                      RUN_INDEX_URI_TEMPLATE=f"gs://{CONTROL}/index/landing/preflight_id={{preflight_id}}.json"))
    e = SeguimientoGCP(cfg, gcs, SimpleNamespace()).estado(f"smv-cotizaciones-{sha[:16]}", ref["uri"])
    assert e["estado"] == "EN_PROCESO" and e["fase"] == "BRONZE_PENDIENTE_QUALITY"
    assert [x["etapa"] for x in e["etapas"]] == ["LANDING", "BRONZE", "QUALITY_BRONZE"]


def test_paquete_ml_determinista(tmp_path):
    from scripts.ml.empaquetar_dataproc import MODULOS, empaquetar
    a = empaquetar(tmp_path / "a")
    b = empaquetar(tmp_path / "b")
    assert a["archivos"]["bvl_ml.zip"]["sha256"] == b["archivos"]["bvl_ml.zip"]["sha256"]
    with zipfile.ZipFile(tmp_path / "a" / "bvl_ml.zip") as z:
        assert sorted(z.namelist()) == sorted(MODULOS)
    assert "from scripts.processing.riesgo import main" in (tmp_path / "a" / "riesgo_main.py").read_text(encoding="utf-8")
