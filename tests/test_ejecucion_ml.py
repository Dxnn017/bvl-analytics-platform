"""Ejecutor ML en GCP (sin GCP): autorización Quality verificada dentro del ejecutor, paquete vinculado a la
solicitud firmada, intento único (claim/result create-only) y recuperación de jobs BigQuery por job_id."""
import hashlib
import json
from datetime import timedelta
from types import SimpleNamespace

import pytest

from scripts.integration import ejecucion_ml as E
from test_orquestacion import AHORA, FIRMA_OK, GCS, VERIFICADOR

RUN, ATT = "bvl-cotizaciones-20261201t100000z-abc123", "ml-bvl-20261201T120000Z"
GOLD = ["v02-gold-incremental", "v01", "v01"]
CONTROL = E.CONTROL


def modulos():
    return E.hashes_en_ejecucion()


def preparar_quality(gcs, *, final=False, mods=None, **cambio):
    """Solicitud create-only (como la deja el orquestador) + autorización firmada (como la emite Quality)."""
    sol = dict(run_id=RUN, attempt_id=ATT, etapa="ml_publicacion" if final else "ml", enable_final_gold_write=final,
               versiones_gold=dict(zip(E.TABLAS, GOLD)), paquete_ml=dict(commit="c0ffee", modulos=mods or modulos()))
    raw = E._canon(sol)
    gcs.poner(CONTROL, f"requests/recurrent/ml/run_id={RUN}/attempt_id={ATT}/request.json", raw)
    aut = dict(run_id=RUN, attempt_id=ATT, etapa="ml_publicacion" if final else "ml", decision="AUTORIZADA",
               emitida_por="sa-bvl-quality", valida_hasta=(AHORA + timedelta(hours=6)).isoformat(),
               enable_final_gold_write=final, solicitud=dict(sha256=hashlib.sha256(raw).hexdigest()))
    base = f"authorizations/ml/run_id={RUN}/attempt_id={ATT}/"
    gcs.poner(CONTROL, base + "authorization.json", dict(aut, **cambio))
    gcs.poner(CONTROL, base + "authorization.sig", FIRMA_OK)
    return base


def verificar(gcs, final=False, verificador=VERIFICADOR, gold=GOLD, mods=None):
    return E.verificar_autorizacion(gcs, run_id=RUN, attempt_id=ATT, final=final, gold=gold, verificador=verificador,
                                    modulos=mods, ahora=AHORA)


# ------------------------------------------------------------------ 1. autorización verificada en el ejecutor
def test_procesamiento_autorizado_y_firmado_se_acepta():
    gcs = GCS()
    preparar_quality(gcs)
    ctx = verificar(gcs)
    assert ctx["etapa"] == "ml" and ctx["firma"]["sha256"] and ctx["solicitud"]["generation"]


@pytest.mark.parametrize("caso,motivo", [
    ("sin_autorizacion", "Sin autorización"), ("sin_verificador", "verificador"), ("firma_falsa", "inválida"),
    ("verificador_roto", "Error del verificador")])
def test_firma_quality_obligatoria(caso, motivo):
    gcs = GCS()
    if caso != "sin_autorizacion":
        base = preparar_quality(gcs)
    if caso == "firma_falsa":
        gcs.poner(CONTROL, base + "authorization.sig", b"firma-falsa")
    ver = {"sin_verificador": None, "verificador_roto": lambda r, f, d: 1 / 0}.get(caso, VERIFICADOR)
    with pytest.raises(E.EjecucionRechazada, match=motivo):
        verificar(gcs, verificador=ver)


@pytest.mark.parametrize("cambio,motivo", [
    (dict(etapa="ml_publicacion"), "etapa"), (dict(decision="RECHAZADA"), "decision"),
    (dict(attempt_id="otro"), "attempt_id"), (dict(emitida_por=""), "emitida_por"),
    (dict(valida_hasta=(AHORA - timedelta(seconds=1)).isoformat()), "vencida"),
    (dict(enable_final_gold_write=True), "enable_final_gold_write"), (dict(solicitud={"sha256": "0" * 64}), "solicitud")])
def test_contenido_de_la_autorizacion(cambio, motivo):
    gcs = GCS()
    preparar_quality(gcs, **cambio)
    with pytest.raises(E.EjecucionRechazada, match=motivo):
        verificar(gcs)


def test_publicacion_exige_su_propia_autorizacion():
    gcs = GCS()
    preparar_quality(gcs)                                   # autorización de PROCESAMIENTO
    with pytest.raises(E.EjecucionRechazada, match="etapa no es ml_publicacion"):
        verificar(gcs, final=True)                          # no sirve para publicar
    gcs2 = GCS()
    preparar_quality(gcs2, final=True)
    assert verificar(gcs2, final=True)["etapa"] == "ml_publicacion"


# ------------------------------------------------------------------ 2. paquete vinculado a la solicitud firmada
def test_codigo_en_ejecucion_distinto_al_paquete_autorizado_se_rechaza():
    gcs = GCS()
    mods = dict(modulos(), **{"scripts/processing/riesgo.py": "0" * 64})
    preparar_quality(gcs, mods=mods)
    with pytest.raises(E.EjecucionRechazada, match="riesgo.py"):
        verificar(gcs)


def test_versiones_gold_deben_ser_las_de_la_solicitud():
    gcs = GCS()
    preparar_quality(gcs)
    with pytest.raises(E.EjecucionRechazada, match="--gold"):
        verificar(gcs, gold=["v03", "v01", "v01"])


def test_hashes_en_ejecucion_coinciden_con_el_manifiesto_del_paquete(tmp_path):
    from scripts.ml.empaquetar_dataproc import empaquetar
    man = empaquetar(tmp_path)
    assert man["modulos"] == E.hashes_en_ejecucion()
    assert "scripts/integration/ejecucion_ml.py" in man["modulos"]


# ------------------------------------------------------------------ 3. intento único y recuperación de jobs
class Conflict(Exception):
    code = 409


class Job:
    def __init__(self, filas=None, errors=None):
        self.filas, self.errors, self.esperas = filas or [], errors, 0

    def result(self):
        self.esperas += 1
        return self.filas


class BQ:
    """Jobs con job_id único: relanzar el mismo id da 409 (como BigQuery)."""

    def __init__(self, caer_en=None):
        self.jobs, self.lanzados, self.caer_en = {}, [], caer_en

    def _nuevo(self, job_id, filas=None):
        if job_id in self.jobs:
            raise Conflict()
        self.lanzados.append(job_id)
        self.jobs[job_id] = Job(filas)
        if self.caer_en and job_id.endswith(self.caer_en):
            self.caer_en = None
            raise RuntimeError("corte simulado tras crear el job")
        return self.jobs[job_id]

    def load_table_from_uri(self, uri, tabla, job_id=None, **_):
        return self._nuevo(job_id)

    def load_table_from_json(self, filas, tabla, job_id=None, **_):
        return self._nuevo(job_id)

    def query(self, sql, job_id=None, **_):
        fila = SimpleNamespace(values=lambda: [None] * 23)
        return self._nuevo(job_id, [fila])

    def get_job(self, job_id, location=None):
        return self.jobs[job_id]


class Escritor:
    def __init__(self, gcs):
        self.gcs, self.carpetas = gcs, []

    def mode(self, m):
        assert m == "errorifexists"
        return self

    def parquet(self, carpeta):
        self.carpetas.append(carpeta)
        b, n = carpeta[5:].split("/", 1)
        self.gcs.poner(b, n + "/part-0.parquet", b"PAR1")


def args(final=False, model="gs://bvl26-gold-7f3a9c/ml/modelos/rf/x", load_model=True):
    return SimpleNamespace(run_id=RUN, attempt_id=ATT, publicar_final=final, gold=GOLD, version="rf-bvl-gold-v3",
                           model=model, load_model=load_model, env="gcp", project="bvl-analytics-2026",
                           gold_dataset="gold_analytics", staging_dataset="bvl-analytics-2026.ml_analytics_staging",
                           region="southamerica-west1")


REPORTE = dict(modelo=dict(f1_alto=0.63, matriz=[]), baseline=dict(f1_alto=0.0, matriz=[]))


def nueva(gcs, bq, final=False):
    preparar_quality(gcs, final=final)
    return E.preparar(args(final), st=gcs, bq=bq, verificador=VERIFICADOR, ahora=AHORA)


def test_corrida_completa_y_reejecucion_no_duplica():
    gcs, bq = GCS(), BQ()
    ej = nueva(gcs, bq)
    assert ej.reclamar() is None and ej.reporte() is None
    preds = SimpleNamespace(write=Escritor(gcs), columns=["nemonico", "fecha_corte"])
    rep = ej.guardar_predicciones(preds, REPORTE)
    r = ej.cargar_bigquery(rep)
    assert r["estado"] == "PROCESADO" and r["reutilizado"] is False
    assert bq.lanzados == [f"bvl_ml_{ej.suf}_carga_predicciones", f"bvl_ml_{ej.suf}_conteos", f"bvl_ml_{ej.suf}_registro"]
    # segunda ejecución del mismo intento: devuelve el resultado, no recalcula ni relanza jobs
    otra = E.preparar(args(), st=gcs, bq=bq, verificador=VERIFICADOR, ahora=AHORA)
    previo = otra.reclamar()
    assert previo["reutilizado"] is True and previo["jobs"] == r["jobs"] and len(bq.lanzados) == 3


def test_recuperacion_tras_caida_reutiliza_checkpoint_y_jobs():
    gcs, bq = GCS(), BQ(caer_en="_conteos")
    ej = nueva(gcs, bq)
    ej.reclamar()
    rep = ej.guardar_predicciones(SimpleNamespace(write=Escritor(gcs), columns=["nemonico"]), REPORTE)
    with pytest.raises(RuntimeError, match="corte simulado"):
        ej.cargar_bigquery(rep)                             # el job de conteos se creó y el proceso cayó
    reanudada = E.preparar(args(), st=gcs, bq=bq, verificador=VERIFICADOR, ahora=AHORA)
    assert reanudada.reclamar() is None                     # mismo claim: se recupera, no se rechaza
    rep2 = reanudada.reporte()
    assert rep2["predicciones_uri"] == rep["predicciones_uri"]          # sin recalcular predicciones
    r = reanudada.cargar_bigquery(rep2)
    assert r["estado"] == "PROCESADO"
    assert bq.lanzados.count(f"bvl_ml_{ej.suf}_carga_predicciones") == 1     # recuperado por 409, no relanzado
    assert bq.lanzados.count(f"bvl_ml_{ej.suf}_conteos") == 1


def test_checkpoint_create_only_gana_el_primero():
    gcs, bq = GCS(), BQ()
    ej = nueva(gcs, bq)
    ej.reclamar()
    a = ej.guardar_predicciones(SimpleNamespace(write=Escritor(gcs), columns=["n"]), REPORTE)
    b = ej.guardar_predicciones(SimpleNamespace(write=Escritor(gcs), columns=["n"]), REPORTE)
    assert a["predicciones_uri"] == b["predicciones_uri"]


def test_intento_reclamado_con_otra_autorizacion_se_rechaza():
    gcs, bq = GCS(), BQ()
    nueva(gcs, bq).reclamar()
    base = f"authorizations/ml/run_id={RUN}/attempt_id={ATT}/"
    doc = gcs.json(CONTROL, base + "authorization.json")
    gcs.poner(CONTROL, base + "authorization.json", dict(doc, emitida_por="otra-cuenta-quality"))
    with pytest.raises(E.EjecucionRechazada, match="otra autorización"):
        E.preparar(args(), st=gcs, bq=bq, verificador=VERIFICADOR, ahora=AHORA).reclamar()


def test_job_terminado_con_error_exige_intento_nuevo():
    gcs, bq = GCS(), BQ()
    ej = nueva(gcs, bq)
    ej.reclamar()
    bq.jobs[f"bvl_ml_{ej.suf}_carga_predicciones"] = Job(errors=[{"reason": "invalid"}])
    rep = ej.guardar_predicciones(SimpleNamespace(write=Escritor(gcs), columns=["n"]), REPORTE)
    with pytest.raises(RuntimeError, match="intento nuevo"):
        ej.cargar_bigquery(rep)


def test_publicacion_final_un_solo_job_transaccional():
    gcs, bq = GCS(), BQ()
    ej = nueva(gcs, bq, final=True)
    ej.reclamar()
    rep = ej.guardar_predicciones(SimpleNamespace(write=Escritor(gcs), columns=["nemonico", "fecha_corte"]),
                                  dict(REPORTE))
    r = ej.cargar_bigquery(rep)
    assert r["estado"] == "PUBLICADO" and bq.lanzados[-1] == f"bvl_ml_{ej.suf}_publicacion"
    assert json.loads(gcs.obj[(CONTROL, ej.base + "claim.json")][0])["etapa"] == "ml_publicacion"


def test_entrenamiento_interrumpido_reutiliza_el_modelo_de_su_intento():
    gcs, bq = GCS(), BQ()
    preparar_quality(gcs)
    ej = E.preparar(args(load_model=False, model="gs://bvl26-gold-7f3a9c/ml/modelos/rf/r_attempt_a"), st=gcs, bq=bq,
                    verificador=VERIFICADOR, ahora=AHORA)
    assert ej.modelo_guardado() is False
    gcs.poner("bvl26-gold-7f3a9c", "ml/modelos/rf/r_attempt_a/metadata/part-00000", b"{}")
    assert ej.modelo_guardado() is False                    # incompleto: falta stages/
    gcs.poner("bvl26-gold-7f3a9c", "ml/modelos/rf/r_attempt_a/stages/0_Imputer/metadata/part-00000", b"{}")
    assert ej.modelo_guardado() is True
