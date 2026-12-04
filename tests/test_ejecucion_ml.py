"""Ejecutor ML en GCP (sin GCP): autorización Quality verificada dentro del ejecutor, paquete y MODELO EXACTO
vinculados a la solicitud firmada, publicación del CHECKPOINT autorizado (sin recalcular), intento único
(claim/result create-only) y recuperación de jobs BigQuery por job_id.

Depende de tests/test_orquestacion.py (dobles de GCS, firma y verificador): se entregan juntos."""
import hashlib
import json
from datetime import timedelta
from types import SimpleNamespace

import pytest

from scripts.integration import ejecucion_ml as E
from scripts.orquestacion import preparar_f8 as P
from test_orquestacion import AHORA, FIRMA_OK, GCS, VERIFICADOR

RUN = "bvl-cotizaciones-20261201t100000z-abc123"
ATT, PUB = "ml-bvl-20261201T120000Z", "ml-bvl-20261201T130000Z"
GOLD = ["v02-gold-incremental", "v01", "v01"]
CONTROL, GB = E.CONTROL, E.GOLD_BUCKET
MODELO = f"gs://{GB}/ml/modelos/rf-bvl-gold-v3/oficial_attempt_x"


def modulos():
    return E.hashes_en_ejecucion()


def poner_modelo(gcs, uri=MODELO):
    pref = uri[len(f"gs://{GB}/"):]
    gcs.poner(GB, pref + "/metadata/part-00000", b'{"class":"PipelineModel"}')
    gcs.poner(GB, pref + "/stages/2_RandomForest/data/part-0.parquet", b"PAR1-modelo")


def modelo_carga(gcs, uri=MODELO):
    poner_modelo(gcs, uri)
    return P.modelo_para_solicitud(gcs, run_id=RUN, attempt_id=ATT, modelo_uri=uri, version="rf-bvl-gold-v3")


def autorizar(gcs, *, att=ATT, final=False, mods=None, modelo=None, checkpoint=None, **cambio):
    """Solicitud create-only (como la deja el orquestador) + autorización firmada (como la emite Quality)."""
    sol = dict(run_id=RUN, attempt_id=att, etapa="ml_publicacion" if final else "ml", enable_final_gold_write=final,
               versiones_gold=dict(zip(E.TABLAS, GOLD)), paquete_ml=dict(commit="c0ffee", modulos=mods or modulos()))
    sol.update(dict(checkpoint_autorizado=checkpoint) if final else dict(modelo=modelo))
    raw = E._canon(sol)
    gcs.poner(CONTROL, f"requests/recurrent/ml/run_id={RUN}/attempt_id={att}/request.json", raw)
    aut = dict(run_id=RUN, attempt_id=att, etapa="ml_publicacion" if final else "ml", decision="AUTORIZADA",
               emitida_por="sa-bvl-quality", valida_hasta=(AHORA + timedelta(hours=6)).isoformat(),
               enable_final_gold_write=final, solicitud=dict(sha256=hashlib.sha256(raw).hexdigest()))
    base = f"authorizations/ml/run_id={RUN}/attempt_id={att}/"
    gcs.poner(CONTROL, base + "authorization.json", dict(aut, **cambio))
    gcs.poner(CONTROL, base + "authorization.sig", FIRMA_OK)
    return base


def verificar(gcs, *, att=ATT, final=False, verificador=VERIFICADOR, gold=GOLD, modelo_uri=MODELO, cargar=True):
    return E.verificar_autorizacion(gcs, run_id=RUN, attempt_id=att, final=final, gold=gold, verificador=verificador,
                                    ahora=AHORA, modelo_uri=modelo_uri, cargar_modelo=cargar)


# ------------------------------------------------------------------ dobles BigQuery / Spark
class Conflict(Exception):
    code = 409


class Job:
    def __init__(self, filas=None, errors=None):
        self.filas, self.errors = filas or [], errors

    def result(self):
        return self.filas


class BQ:
    """Jobs con job_id único: relanzar el mismo id da 409 (como BigQuery)."""

    def __init__(self, caer_en=None):
        self.jobs, self.lanzados, self.cargas, self.caer_en = {}, [], [], caer_en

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
        self.cargas.append((uri, tabla))
        return self._nuevo(job_id)

    def load_table_from_json(self, filas, tabla, job_id=None, **_):
        return self._nuevo(job_id)

    def query(self, sql, job_id=None, **_):
        return self._nuevo(job_id, [SimpleNamespace(values=lambda: [None] * 23)])

    def get_job(self, job_id, location=None):
        return self.jobs[job_id]


class Escritor:
    def __init__(self, gcs):
        self.gcs = gcs

    def mode(self, m):
        assert m == "errorifexists"
        return self

    def parquet(self, carpeta):
        b, n = carpeta[5:].split("/", 1)
        self.gcs.poner(b, n + "/part-0.parquet", b"PAR1-predicciones")


def args(*, att=ATT, final=False, model=MODELO, load_model=True):
    return SimpleNamespace(run_id=RUN, attempt_id=att, publicar_final=final, gold=GOLD, version="rf-bvl-gold-v3",
                           model=model, load_model=load_model, env="gcp", project="bvl-analytics-2026",
                           gold_dataset="gold_analytics", staging_dataset="bvl-analytics-2026.ml_analytics_staging",
                           region="southamerica-west1")


REPORTE = dict(modelo=dict(f1_alto=0.63, matriz=[]), baseline=dict(f1_alto=0.0, matriz=[]))


def preds(gcs):
    return SimpleNamespace(write=Escritor(gcs), columns=["nemonico", "fecha_corte"])


def procesar(gcs, bq):
    """Procesamiento completo autorizado con el modelo exacto; devuelve su result."""
    autorizar(gcs, modelo=modelo_carga(gcs))
    ej = E.preparar(args(), st=gcs, bq=bq, verificador=VERIFICADOR, ahora=AHORA)
    assert ej.reclamar() is None
    return ej.cargar_bigquery(ej.guardar_predicciones(preds(gcs), REPORTE))


# ------------------------------------------------------------------ 1. autorización verificada en el ejecutor
def test_procesamiento_autorizado_firmado_y_con_modelo_exacto_se_acepta():
    gcs = GCS()
    autorizar(gcs, modelo=modelo_carga(gcs))
    ctx = verificar(gcs)
    assert ctx["etapa"] == "ml" and ctx["firma"]["sha256"] and ctx["modelo"]["huella"]["objetos"] == 2


@pytest.mark.parametrize("caso,motivo", [
    ("sin_autorizacion", "Sin autorización"), ("sin_verificador", "verificador"), ("firma_falsa", "inválida"),
    ("verificador_roto", "Error del verificador")])
def test_firma_quality_obligatoria(caso, motivo):
    gcs = GCS()
    if caso != "sin_autorizacion":
        base = autorizar(gcs, modelo=modelo_carga(gcs))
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
    autorizar(gcs, modelo=modelo_carga(gcs), **cambio)
    with pytest.raises(E.EjecucionRechazada, match=motivo):
        verificar(gcs)


# ------------------------------------------------------------------ 2. paquete y MODELO EXACTO
def test_codigo_en_ejecucion_distinto_al_paquete_autorizado_se_rechaza():
    gcs = GCS()
    autorizar(gcs, modelo=modelo_carga(gcs), mods=dict(modulos(), **{"scripts/processing/riesgo.py": "0" * 64}))
    with pytest.raises(E.EjecucionRechazada, match="riesgo.py"):
        verificar(gcs)


def test_versiones_gold_deben_ser_las_de_la_solicitud():
    gcs = GCS()
    autorizar(gcs, modelo=modelo_carga(gcs))
    with pytest.raises(E.EjecucionRechazada, match="--gold"):
        verificar(gcs, gold=["v03", "v01", "v01"])


def test_hashes_en_ejecucion_coinciden_con_el_manifiesto_del_paquete(tmp_path):
    from scripts.ml.empaquetar_dataproc import empaquetar
    man = empaquetar(tmp_path)
    assert man["modulos"] == E.hashes_en_ejecucion()
    assert "scripts/integration/ejecucion_ml.py" in man["modulos"]


@pytest.mark.parametrize("alteracion", ["objeto_nuevo", "objeto_reescrito", "objeto_quitado"])
def test_modelo_alterado_tras_la_autorizacion_se_rechaza(alteracion):
    gcs = GCS()
    autorizar(gcs, modelo=modelo_carga(gcs))
    pref = MODELO[len(f"gs://{GB}/"):]
    if alteracion == "objeto_nuevo":
        gcs.poner(GB, pref + "/stages/3_Extra/data/part-0.parquet", b"x")
    elif alteracion == "objeto_reescrito":
        gcs.poner(GB, pref + "/stages/2_RandomForest/data/part-0.parquet", b"PAR1-otro-modelo")
    else:
        del gcs.obj[(GB, pref + "/stages/2_RandomForest/data/part-0.parquet")]
    with pytest.raises(E.EjecucionRechazada, match="huella del modelo"):
        verificar(gcs)


def test_otro_modelo_o_modo_distinto_se_rechaza():
    gcs = GCS()
    autorizar(gcs, modelo=modelo_carga(gcs))
    otro = f"gs://{GB}/ml/modelos/rf-bvl-gold-v3/otro_attempt_y"
    poner_modelo(gcs, otro)
    with pytest.raises(E.EjecucionRechazada, match="no es el de la solicitud"):
        verificar(gcs, modelo_uri=otro)
    with pytest.raises(E.EjecucionRechazada, match="destino de entrenamiento"):
        verificar(gcs, cargar=False)                           # autorizado para cargar, no para entrenar


def test_entrenamiento_inicial_fija_su_destino_exacto():
    gcs = GCS()
    modelo = P.modelo_para_solicitud(gcs, run_id=RUN, attempt_id=ATT, modelo_uri="", version="rf-bvl-gold-v3")
    destino = E.destino_modelo("rf-bvl-gold-v3", RUN, ATT)
    assert modelo == dict(modo="entrenamiento", version="rf-bvl-gold-v3", uri_destino=destino)
    autorizar(gcs, modelo=modelo)
    assert verificar(gcs, modelo_uri=destino, cargar=False)["modelo"]["modo"] == "entrenamiento"
    with pytest.raises(E.EjecucionRechazada, match="destino"):
        verificar(gcs, modelo_uri=destino + "_otro", cargar=False)
    with pytest.raises(ValueError, match="no existe"):
        P.modelo_para_solicitud(gcs, run_id=RUN, attempt_id=ATT, modelo_uri=MODELO + "_inexistente", version="v")


# ------------------------------------------------------------------ 3. intento único y recuperación de jobs
def test_corrida_completa_registra_huellas_y_reejecucion_no_duplica():
    gcs, bq = GCS(), BQ()
    r = procesar(gcs, bq)
    suf = E.Ejecucion(gcs, bq, args(), {}).suf
    assert r["estado"] == "PROCESADO" and r["reutilizado"] is False
    assert r["huella_predicciones"]["objetos"] == 1 and r["modelo"]["huella"]["objetos"] == 2
    assert bq.lanzados == [f"bvl_ml_{suf}_carga_predicciones", f"bvl_ml_{suf}_conteos", f"bvl_ml_{suf}_registro"]
    otra = E.preparar(args(), st=gcs, bq=bq, verificador=VERIFICADOR, ahora=AHORA)
    previo = otra.reclamar()
    assert previo["reutilizado"] is True and previo["jobs"] == r["jobs"] and len(bq.lanzados) == 3


def test_recuperacion_tras_caida_reutiliza_checkpoint_y_jobs():
    gcs, bq = GCS(), BQ(caer_en="_conteos")
    autorizar(gcs, modelo=modelo_carga(gcs))
    ej = E.preparar(args(), st=gcs, bq=bq, verificador=VERIFICADOR, ahora=AHORA)
    ej.reclamar()
    rep = ej.guardar_predicciones(preds(gcs), REPORTE)
    with pytest.raises(RuntimeError, match="corte simulado"):
        ej.cargar_bigquery(rep)                             # el job de conteos se creó y el proceso cayó
    reanudada = E.preparar(args(), st=gcs, bq=bq, verificador=VERIFICADOR, ahora=AHORA)
    assert reanudada.reclamar() is None                     # mismo claim: se recupera, no se rechaza
    rep2 = reanudada.reporte()
    assert rep2["predicciones_uri"] == rep["predicciones_uri"]          # sin recalcular predicciones
    assert reanudada.cargar_bigquery(rep2)["estado"] == "PROCESADO"
    assert bq.lanzados.count(f"bvl_ml_{ej.suf}_carga_predicciones") == 1     # recuperado por 409, no relanzado
    assert bq.lanzados.count(f"bvl_ml_{ej.suf}_conteos") == 1


def test_checkpoint_create_only_gana_el_primero():
    gcs, bq = GCS(), BQ()
    autorizar(gcs, modelo=modelo_carga(gcs))
    ej = E.preparar(args(), st=gcs, bq=bq, verificador=VERIFICADOR, ahora=AHORA)
    ej.reclamar()
    a = ej.guardar_predicciones(preds(gcs), REPORTE)
    b = ej.guardar_predicciones(preds(gcs), REPORTE)
    assert a["predicciones_uri"] == b["predicciones_uri"]


def test_intento_reclamado_con_otra_autorizacion_se_rechaza():
    gcs, bq = GCS(), BQ()
    autorizar(gcs, modelo=modelo_carga(gcs))
    E.preparar(args(), st=gcs, bq=bq, verificador=VERIFICADOR, ahora=AHORA).reclamar()
    base = f"authorizations/ml/run_id={RUN}/attempt_id={ATT}/"
    doc = gcs.json(CONTROL, base + "authorization.json")
    gcs.poner(CONTROL, base + "authorization.json", dict(doc, emitida_por="otra-cuenta-quality"))
    with pytest.raises(E.EjecucionRechazada, match="otra autorización"):
        E.preparar(args(), st=gcs, bq=bq, verificador=VERIFICADOR, ahora=AHORA).reclamar()


def test_job_terminado_con_error_exige_intento_nuevo():
    gcs, bq = GCS(), BQ()
    autorizar(gcs, modelo=modelo_carga(gcs))
    ej = E.preparar(args(), st=gcs, bq=bq, verificador=VERIFICADOR, ahora=AHORA)
    ej.reclamar()
    bq.jobs[f"bvl_ml_{ej.suf}_carga_predicciones"] = Job(errors=[{"reason": "invalid"}])
    with pytest.raises(RuntimeError, match="intento nuevo"):
        ej.cargar_bigquery(ej.guardar_predicciones(preds(gcs), REPORTE))


def test_entrenamiento_interrumpido_reutiliza_el_modelo_de_su_intento():
    gcs, bq = GCS(), BQ()
    destino = E.destino_modelo("rf-bvl-gold-v3", RUN, ATT)
    autorizar(gcs, modelo=P.modelo_para_solicitud(gcs, run_id=RUN, attempt_id=ATT, modelo_uri="", version="rf-bvl-gold-v3"))
    ej = E.preparar(args(load_model=False, model=destino), st=gcs, bq=bq, verificador=VERIFICADOR, ahora=AHORA)
    assert ej.modelo_guardado() is False
    pref = destino[len(f"gs://{GB}/"):]
    gcs.poner(GB, pref + "/metadata/part-00000", b"{}")
    assert ej.modelo_guardado() is False                    # incompleto: falta stages/
    gcs.poner(GB, pref + "/stages/0_Imputer/metadata/part-00000", b"{}")
    assert ej.modelo_guardado() is True


# ------------------------------------------------------------------ 4. publicación del CHECKPOINT autorizado
def autorizar_publicacion(gcs):
    cp = P.checkpoint_para_publicacion(gcs, run_id=RUN, intento_procesamiento=ATT)
    autorizar(gcs, att=PUB, final=True, checkpoint=cp)
    return cp


def test_publicacion_usa_exactamente_el_checkpoint_autorizado_sin_recalcular():
    gcs, bq = GCS(), BQ()
    proc = procesar(gcs, bq)
    autorizar_publicacion(gcs)
    ej = E.preparar(args(att=PUB, final=True), st=gcs, bq=bq, verificador=VERIFICADOR, ahora=AHORA)
    assert ej.reclamar() is None and ej.reporte() is None
    rep = ej.derivar_de_checkpoint()                        # sin Spark: hereda el Parquet autorizado
    assert rep["predicciones_uri"] == proc["predicciones_uri"] and rep["log"]["estado"] == "PUBLICADO"
    r = ej.cargar_bigquery(rep)
    assert r["estado"] == "PUBLICADO" and bq.lanzados[-1] == f"bvl_ml_{ej.suf}_publicacion"
    assert bq.cargas[-1][0] == proc["predicciones_uri"] + "/*.parquet"
    assert r["checkpoint_autorizado"]["attempt_id"] == ATT
    assert json.loads(gcs.obj[(CONTROL, ej.base + "claim.json")][0])["checkpoint_reporte_sha256"]


def test_autorizacion_de_procesamiento_no_sirve_para_publicar():
    gcs, bq = GCS(), BQ()
    procesar(gcs, bq)
    with pytest.raises(E.EjecucionRechazada, match="etapa no es ml_publicacion"):
        verificar(gcs, final=True)


@pytest.mark.parametrize("alteracion,motivo", [
    ("parquet", "Parquet"), ("reporte", "reporte.json"), ("result", "result.json")])
def test_checkpoint_alterado_tras_autorizar_la_publicacion_se_rechaza(alteracion, motivo):
    gcs, bq = GCS(), BQ()
    proc = procesar(gcs, bq)
    autorizar_publicacion(gcs)
    base = f"audit/ml/run_id={RUN}/attempt_id={ATT}/"
    if alteracion == "parquet":
        b, n = proc["predicciones_uri"][5:].split("/", 1)
        gcs.poner(b, n + "/part-1.parquet", b"PAR1-inyectado")
    else:
        nombre = base + f"{alteracion}.json"
        gcs.poner(CONTROL, nombre, gcs.obj[(CONTROL, nombre)][0])      # misma data, nueva generación
    with pytest.raises(E.EjecucionRechazada, match=motivo):
        verificar(gcs, att=PUB, final=True)


def test_no_se_puede_pedir_publicacion_de_un_procesamiento_incompleto():
    gcs, bq = GCS(), BQ()
    autorizar(gcs, modelo=modelo_carga(gcs))
    ej = E.preparar(args(), st=gcs, bq=bq, verificador=VERIFICADOR, ahora=AHORA)
    ej.reclamar()
    ej.guardar_predicciones(preds(gcs), REPORTE)            # hay reporte pero no result.json
    with pytest.raises(ValueError, match="checkpoint completo"):
        P.checkpoint_para_publicacion(gcs, run_id=RUN, intento_procesamiento=ATT)
