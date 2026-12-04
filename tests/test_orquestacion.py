"""Orquestación candidata v2 (sin GCP): promotor con candidato/manifest separados, aprobación con firma
verificada, reintentos tras fallos parciales, lote BVL validado con verify_context de Daniela,
verificaciones estrictas de publicación Silver, resultado Gold y autorización ML."""
import hashlib
import json
import zipfile
from datetime import datetime, timedelta, timezone

import pytest

from scripts.orquestacion import preparar_f8 as P
from scripts.orquestacion import promotor_landing_bronze as PR
from scripts.processing import cotizaciones_gcs_f8_io as IO

BRONZE, CONTROL, SILVER = PR.BRONZE, PR.CONTROL, "bvl26-silver-7f3a9c"
AHORA = datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc)
FIRMA_OK = b"firma-quality-valida"
VERIFICADOR = lambda raw, firma, doc: firma == FIRMA_OK          # noqa: E731 - sustituto del verificador KMS de Quality
VER_SILVER = "v01-bvl-bronze-inicial-20261125-001-cotizaciones-4cd3944afbbf413e"


class PreconditionFailed(Exception):
    code = 412


class Blob:
    def __init__(self, gcs, bucket, name, generation=None):
        self.gcs, self.bucket, self.name, self.pin = gcs, bucket, name, generation

    @property
    def generation(self):
        return self.gcs.obj.get((self.bucket, self.name), (None, None))[1]

    @property
    def size(self):
        return len(self.gcs.obj[(self.bucket, self.name)][0])

    def reload(self, **_):
        if (self.bucket, self.name) not in self.gcs.obj:
            raise RuntimeError("404")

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

    def list_blobs(self, bucket, prefix="", max_results=None, **_):
        return [Blob(self, b, n) for (b, n) in sorted(self.obj) if b == bucket and n.startswith(prefix)]

    def poner(self, bucket, name, datos):
        datos = datos if isinstance(datos, bytes) else json.dumps(datos).encode()
        self.gen += 1
        self.obj[(bucket, name)] = (datos, self.gen)
        return dict(uri=f"gs://{bucket}/{name}", generation=str(self.gen), sha256=hashlib.sha256(datos).hexdigest())

    def json(self, bucket, name):
        return json.loads(self.obj[(bucket, name)][0])

    def existe(self, bucket, name):
        return (bucket, name) in self.obj


def smv(n=2):
    filas = [dict(FechaCotizacion="01/12/2026 00:00:00", Valor=f"SIM{i}", Descripcion=f"Valor SIM{i}",
                  FechaAnterior="30/11/2026 00:00:00", Cierre_Anterior=100.0, Cierre_Actual=101.0, Apertura_Actual=100.0,
                  Maxima_Actual=102.0, Minima_Actual=99.0, Promedio_Actual=100.5, Monto_Negociado=2500.0,
                  FechaRegistro="01/12/2026 18:00:00") for i in range(n)]
    return json.dumps({"Resultado": filas}).encode()


def bvl():
    """Fixture representativo del boletín BVL: procedencia (MetadatosFuente), moneda y campos derivados."""
    filas = [dict(FechaCotizacion="01/12/2026", Valor=v, Descripcion=f"Valor BVL {v}", FechaAnterior="28/11/2026",
                  Cierre_Anterior=ca, Cierre_Actual=c, Apertura_Actual=a, Maxima_Actual=mx, Minima_Actual=mn,
                  Promedio_Actual=pr, Monto_Negociado=m, FechaRegistro="2026-12-01T18:05:00Z", Moneda=mon)
             for v, ca, c, a, mx, mn, pr, m, mon in (("VOLCABC1", "0.74", "0.76", "0.75", "0.77", "0.74", "0.755", "152300.50", "S/"),
                                                     ("BVN", "18.20", "18.45", "18.30", "18.60", "18.25", "18.41", "98250.00", "US$"))]
    meta = dict(origen_real="BVL", fuente="https://documents.bvl.com.pe/pubdif/boldia/stockq.htm",
                sha256_html_original="a" * 64, fecha_boletin="2026-12-01")
    return json.dumps({"MetadatosFuente": meta, "Resultado": filas}).encode()


def landing(gcs, contenido=None, fuente="smv/cotizaciones"):
    contenido = contenido or smv()
    sha = hashlib.sha256(contenido).hexdigest()
    pid = f"{fuente.replace('/', '-')}-{sha[:16]}"
    ref = gcs.poner(BRONZE, f"landing/{fuente}/preflight_id={pid}/cotizaciones_{sha}.json", contenido)
    return ref, sha, pid


def politica(gcs, firma=FIRMA_OK, **cambios):
    doc = dict(schema_version=PR.SCHEMA_POLITICA, estado="APROBADA", emitida_por="quality-lizeth", version="pr-cot-v1",
               datasets=["smv/cotizaciones", "bvl/cotizaciones"], vigente_desde_utc="2026-11-29T00:00:00+00:00",
               vigente_hasta_utc=(AHORA + timedelta(days=30)).isoformat(), max_bytes_por_lote=25 * 1024 * 1024,
               max_registros_por_lote=5000)
    doc.update(cambios)
    p = gcs.poner(CONTROL, "politicas/recurrente/cotizaciones/v1.json", doc)
    s = gcs.poner(CONTROL, "politicas/recurrente/cotizaciones/v1.json.sig", firma)
    return dict(p, signature_uri=s["uri"], signature_generation=s["generation"], signature_sha256=s["sha256"])


def rutas(dataset, run):
    return (f"manifests/bronze/{dataset}/run_id={run}/candidate.json", f"manifests/bronze/{dataset}/run_id={run}/manifest.json")


# ------------------------------------------------------------------ promotor

def test_sin_aprobacion_solo_queda_el_candidato_inmutable():
    gcs = GCS()
    ref, sha, pid = landing(gcs)
    r = PR.promover(gcs, landing_uri=ref["uri"], landing_generation=ref["generation"], sha256=sha, ahora=AHORA)
    run = r["run_id"]
    assert run == f"smv-cotizaciones-20261201-{sha[:10]}-20261201T100000Z"
    assert r["status"] == "BRONZE_PENDIENTE_QUALITY" and r["quality_approved"] is False and r["manifest"] is None
    cand, man = rutas("smv/cotizaciones", run)
    assert gcs.existe(CONTROL, cand) and not gcs.existe(CONTROL, man)
    c = gcs.json(CONTROL, cand)
    assert c["status"] == "BRONZE_CANDIDATO" and c["quality_approved"] is False and c["files"][0]["sha256"] == sha
    idx = gcs.json(CONTROL, f"index/landing/preflight_id={pid}.json")
    assert "attempt_id" not in idx and "status" not in idx and idx["run_id"] == run          # índice = solo identidad


def test_aprobacion_con_firma_verificada_crea_el_manifest_oficial_aparte():
    gcs = GCS()
    ref, sha, _ = landing(gcs)
    r = PR.promover(gcs, landing_uri=ref["uri"], landing_generation=ref["generation"], politica=politica(gcs),
                    verificador=VERIFICADOR, ahora=AHORA)
    cand, man = rutas("smv/cotizaciones", r["run_id"])
    m, c = gcs.json(CONTROL, man), gcs.json(CONTROL, cand)
    assert r["status"] == "BRONZE_COMPLETADO" and m["quality_approved"] is True and m["silver_consumption_allowed"] is True
    assert c["quality_approved"] is False                                                     # el candidato no cambió
    assert m["candidato"]["sha256"] == hashlib.sha256(gcs.obj[(CONTROL, cand)][0]).hexdigest()
    assert m["politica_quality"]["signature_sha256"] == hashlib.sha256(FIRMA_OK).hexdigest()


@pytest.mark.parametrize("politica_kw,verificador", [
    ({}, None),                                                          # sin verificador Quality → no se aprueba
    (dict(firma=b"firma-falsa"), VERIFICADOR),                           # firma inválida
    (dict(estado="BORRADOR"), VERIFICADOR), (dict(emitida_por=""), VERIFICADOR),
    (dict(datasets=["bvl/cotizaciones"]), VERIFICADOR),
    (dict(vigente_hasta_utc="2026-11-30T00:00:00+00:00"), VERIFICADOR), (dict(max_registros_por_lote=1), VERIFICADOR)])
def test_politica_que_no_se_verifica_no_aprueba(politica_kw, verificador):
    gcs = GCS()
    ref, _, _ = landing(gcs)
    r = PR.promover(gcs, landing_uri=ref["uri"], landing_generation=ref["generation"], politica=politica(gcs, **politica_kw),
                    verificador=verificador, ahora=AHORA)
    assert r["quality_approved"] is False and not gcs.existe(CONTROL, rutas("smv/cotizaciones", r["run_id"])[1])


def test_politica_sin_firma_fijada_se_rechaza():
    gcs = GCS()
    ref, _, _ = landing(gcs)
    p = politica(gcs)
    del p["signature_sha256"]
    with pytest.raises(PR.PromocionInvalida, match="firma"):
        PR.promover(gcs, landing_uri=ref["uri"], landing_generation=ref["generation"], politica=p, verificador=VERIFICADOR, ahora=AHORA)


def test_aprobacion_posterior_e_idempotente():
    gcs = GCS()
    ref, _, _ = landing(gcs)
    run = PR.promover(gcs, landing_uri=ref["uri"], landing_generation=ref["generation"], ahora=AHORA)["run_id"]
    p = politica(gcs)
    uno = PR.emitir_manifest_oficial(gcs, run_id=run, politica=p, verificador=VERIFICADOR)
    dos = PR.emitir_manifest_oficial(gcs, run_id=run, politica=p, verificador=VERIFICADOR)
    assert uno["estado"] == dos["estado"] == "BRONZE_COMPLETADO" and uno["manifest"] == dos["manifest"]


@pytest.mark.parametrize("corte", ["manifests/bronze", "index/landing/preflight_id=smv", "manifest.json"])
def test_reintento_tras_fallo_parcial_reconstruye_los_mismos_bytes(corte):
    gcs = GCS()
    ref, _, pid = landing(gcs)
    gcs.fallar_en = corte if corte != "index/landing/preflight_id=smv" else f"index/landing/preflight_id={pid}.json"
    with pytest.raises(RuntimeError):
        PR.promover(gcs, landing_uri=ref["uri"], landing_generation=ref["generation"], politica=politica(gcs),
                    verificador=VERIFICADOR, ahora=AHORA)
    r = PR.promover(gcs, landing_uri=ref["uri"], landing_generation=ref["generation"], politica=politica(gcs),
                    verificador=VERIFICADOR, ahora=AHORA + timedelta(hours=3))             # otra hora: mismo contenido
    assert r["status"] == "BRONZE_COMPLETADO" and r["run_id"].endswith("20261201T100000Z")
    otra = PR.promover(gcs, landing_uri=ref["uri"], landing_generation=ref["generation"], ahora=AHORA + timedelta(days=1))
    assert otra["run_id"] == r["run_id"] and sum(1 for b, n in gcs.obj if b == BRONZE and n.startswith("smv/")) == 1


def test_rechaza_sha_generacion_ruta_o_lote_invalido():
    gcs = GCS()
    ref, _, _ = landing(gcs)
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
    bvl_en_smv = gcs.poner(BRONZE, "landing/smv/cotizaciones/x/bvl.json", bvl())
    with pytest.raises(PR.PromocionInvalida, match="fuente"):
        PR.promover(gcs, landing_uri=bvl_en_smv["uri"], landing_generation=bvl_en_smv["generation"], ahora=AHORA)


@pytest.mark.parametrize("contenido,fuente,archivo", [(smv(), "smv/cotizaciones", "cotizaciones_smv_20261201.json"),
                                                      (bvl(), "bvl/cotizaciones", "cotizaciones_bvl_20261201.json")])
def test_manifest_oficial_pasa_verify_context_de_daniela(contenido, fuente, archivo):
    gcs = GCS()
    ref, sha, _ = landing(gcs, contenido, fuente)
    r = PR.promover(gcs, landing_uri=ref["uri"], landing_generation=ref["generation"], politica=politica(gcs),
                    verificador=VERIFICADOR, ahora=AHORA)
    run = r["run_id"]
    assert run.startswith(fuente.replace("/", "-") + "-20261201-")
    bronze_uri = f"gs://{BRONZE}/{fuente}/run_id={run}/{archivo}"
    out = IO.verify_context(gcs, run_id=run, bronze_inputs=[bronze_uri], bronze_manifest_uri=r["manifest"]["uri"],
                            bronze_manifest_generation=r["manifest"]["generation"], bronze_manifest_sha256=r["manifest"]["sha256"],
                            silver_current=f"gs://{SILVER}/versions/mercado_diario/cotizaciones/version={VER_SILVER}/",
                            stage_root=f"gs://{SILVER}/staging/mercado_diario/cotizaciones/run_id={run}/attempt_id=silver-bvl-x/")
    assert out["estado"] == "ENTRADAS_GCS_VERIFICADAS_STAGING_NO_AUTORIZADO" and out["dataset"] == fuente
    if fuente == "bvl/cotizaciones":
        cand = gcs.json(CONTROL, rutas(fuente, run)[0])
        assert cand["origen"]["prevalidacion"]["monedas_bvl"] == {"PEN": 1, "USD": 1}       # procedencia y moneda conservadas
        assert gcs.obj[(BRONZE, f"{fuente}/run_id={run}/{archivo}")][0] == contenido      # campos BVL intactos


def test_verify_context_rechaza_el_candidato_no_aprobado():
    gcs = GCS()
    ref, _, _ = landing(gcs)
    run = PR.promover(gcs, landing_uri=ref["uri"], landing_generation=ref["generation"], ahora=AHORA)["run_id"]
    cand = rutas("smv/cotizaciones", run)[0]
    raw, gen = gcs.obj[(CONTROL, cand)]
    with pytest.raises(IO.EntradaF8Invalida):
        IO.verify_context(gcs, run_id=run, bronze_inputs=[gcs.json(CONTROL, cand)["files"][0]["uri"]],
                          bronze_manifest_uri=f"gs://{CONTROL}/{cand}", bronze_manifest_generation=str(gen),
                          bronze_manifest_sha256=hashlib.sha256(raw).hexdigest(),
                          silver_current=f"gs://{SILVER}/versions/mercado_diario/cotizaciones/version={VER_SILVER}/",
                          stage_root=f"gs://{SILVER}/staging/mercado_diario/cotizaciones/run_id={run}/attempt_id=a/")


# ------------------------------------------------------------------ preparador F8 y verificaciones

def _bronze_aprobado(gcs, contenido=None, fuente="smv/cotizaciones"):
    ref, _, _ = landing(gcs, contenido, fuente)
    return PR.promover(gcs, landing_uri=ref["uri"], landing_generation=ref["generation"], politica=politica(gcs),
                       verificador=VERIFICADOR, ahora=AHORA)["run_id"]


def test_intentos_distintos_por_etapa_bajo_el_mismo_run():
    assert [P.intento(e, AHORA) for e in ("silver", "gold", "ml")] == [
        "silver-bvl-20261201T100000Z", "gold-bvl-20261201T100000Z", "ml-bvl-20261201T100000Z"]


def test_preparar_f8_espera_a_quality_y_luego_arma_job_args():
    gcs = GCS()
    run = _bronze_aprobado(gcs, bvl(), "bvl/cotizaciones")
    att = P.intento("silver", AHORA)
    assert P.preparar(gcs, run_id=run, attempt_id=att)["estado"] == "PENDIENTE_SILVER_REGISTRO"
    gcs.poner(CONTROL, f"version_registry/silver/{P.PRODUCTO}/current.json", {"version_id": VER_SILVER})
    gcs.poner(CONTROL, f"manifests/silver/{P.PRODUCTO}/version_id={VER_SILVER}/manifest.json", {"version_id": VER_SILVER})
    assert P.preparar(gcs, run_id=run, attempt_id=att)["estado"] == "PENDIENTE_QUALITY_SILVER"
    assert P.solicitar_autorizacion(gcs, run_id=run, attempt_id=att, ahora=AHORA)["estado"] == "SOLICITADA"
    assert P.solicitar_autorizacion(gcs, run_id=run, attempt_id=att)["estado"] == "YA_SOLICITADA"
    base = f"run_id={run}/attempt_id={att}/"
    gcs.poner(CONTROL, f"events/approved/f8/supervised/silver/{base}execution_context.json", {"event_id": "evt-20261201-0001"})
    gcs.poner(CONTROL, f"authorizations/recurrent/silver/cotizaciones/{base}authorization.json", {"ok": True})
    gcs.poner(CONTROL, f"authorizations/recurrent/silver/cotizaciones/{base}authorization.sig", b"firma")
    gcs.poner(CONTROL, "releases/silver/f8/commit=fb34eed/MANIFIESTO.json", {"commit": "fb34eed"})
    listo = P.preparar(gcs, run_id=run, attempt_id=att, ingestion_date="2026-12-01",
                       release={"commit": "f" * 40, "manifest_uri": f"gs://{CONTROL}/releases/silver/f8/commit=fb34eed/MANIFIESTO.json"})
    assert listo["estado"] == "LISTO", listo
    ja = listo["argumento_f8"]["job_args"]
    assert listo["argumento_f8"]["batch_id"] == "silver-bvl-20261201t100000z"
    assert ja[ja.index("--bronze") + 1] == f"gs://{BRONZE}/bvl/cotizaciones/run_id={run}/cotizaciones_bvl_20261201.json"
    assert ja[ja.index("--bronze-manifest-uri") + 1].endswith(f"run_id={run}/manifest.json")      # el oficial, no el candidato


def test_preparar_no_avanza_con_solo_candidato():
    gcs = GCS()
    ref, _, _ = landing(gcs)
    run = PR.promover(gcs, landing_uri=ref["uri"], landing_generation=ref["generation"], ahora=AHORA)["run_id"]
    assert P.preparar(gcs, run_id=run, attempt_id="silver-bvl-x1234567")["estado"] == "PENDIENTE_BRONZE"


PLANT_SILVER = f"gs://{CONTROL}/events/approved/f8/silver_published/run_id={{run_id}}/publication.json"


def test_publicacion_silver_se_verifica_no_solo_su_existencia():
    gcs, run = GCS(), "smv-cotizaciones-20261201-abcdef1234-20261201T100000Z"
    assert P.verificar_publicacion_silver(gcs, run_id=run, plantilla="")["estado"] == "SIN_CONFIGURAR"
    assert P.verificar_publicacion_silver(gcs, run_id=run, plantilla=PLANT_SILVER)["estado"] == "PENDIENTE"
    nombre = f"events/approved/f8/silver_published/run_id={run}/publication.json"
    gcs.poner(CONTROL, f"version_registry/silver/{P.PRODUCTO}/current.json", {"version_id": "v02-silver"})
    bueno = dict(run_id=run, publicado=True, silver_version="v02-silver", emitida_por="sa-bvl-quality")
    gcs.poner(CONTROL, nombre + ".sig", FIRMA_OK)
    for cambio, motivo in ((dict(run_id="otro-run-12345678"), "run_id"), (dict(publicado="true"), "publicado"),
                           (dict(silver_version="v01-vieja"), "vigente"), (dict(emitida_por=""), "emitida_por")):
        gcs.poner(CONTROL, nombre, dict(bueno, **cambio))
        r = P.verificar_publicacion_silver(gcs, run_id=run, plantilla=PLANT_SILVER, verificador=VERIFICADOR)
        assert r["estado"] == "NO_VERIFICADO" and motivo in r["motivo"]
    gcs.poner(CONTROL, nombre, bueno)
    # contenido correcto pero sin control Quality acreditado: no basta
    assert "verificador" in P.verificar_publicacion_silver(gcs, run_id=run, plantilla=PLANT_SILVER)["motivo"]
    gcs.poner(CONTROL, nombre + ".sig", b"firma-falsa")
    r = P.verificar_publicacion_silver(gcs, run_id=run, plantilla=PLANT_SILVER, verificador=VERIFICADOR)
    assert r["estado"] == "NO_VERIFICADO" and "inválida" in r["motivo"]
    roto = lambda raw, firma, doc: 1 / 0       # noqa: E731 - un verificador que falla nunca aprueba
    assert P.verificar_publicacion_silver(gcs, run_id=run, plantilla=PLANT_SILVER, verificador=roto)["estado"] == "NO_VERIFICADO"
    gcs.poner(CONTROL, nombre + ".sig", FIRMA_OK)
    ok = P.verificar_publicacion_silver(gcs, run_id=run, plantilla=PLANT_SILVER, verificador=VERIFICADOR)
    assert ok["estado"] == "VERIFICADO" and ok["recibo"]["sha256"] and ok["firma"]["generation"] and ok["registro"]["generation"]


GOLD = dict(run_id="smv-cotizaciones-20261201-abcdef1234-20261201T100000Z", attempt_id="gold-bvl-20261201T100000Z",
            status="PUBLISHED", quality_verified=True, bigquery_committed=True, reconciliation_verified=True,
            visible_as_production=True, applied_gold_version="v02-gold-incremental", ml_execution_allowed=True,
            product="mercado_valor_diario", previous_gold_version="v01",
            metrics=dict(inserted=56, updated=0, unchanged=83130, deleted=0))
ETIQ = {"mercado_valor_diario": "v02-gold-incremental", "actividad_sab_diaria": "v01", "empresa_trimestre": "v01"}


@pytest.mark.parametrize("cambio,motivo", [({}, None), (dict(status="LOCAL_STAGING_READY"), "PUBLISHED"),
                                           (dict(attempt_id="gold-bvl-otro"), "attempt_id"), (dict(run_id="otro"), "run_id"),
                                           (dict(reconciliation_verified="true"), "reconciliation_verified"),
                                           (dict(visible_as_production=1), "visible_as_production"),
                                           (dict(applied_gold_version="v03"), "mercado_valor_diario"),
                                           (dict(previous_gold_version="v00"), "actividad_sab_diaria"),
                                           (dict(previous_gold_version=None), "previous_gold_version"),
                                           (dict(product="otra_tabla"), "desconocido"),
                                           (dict(candidate_versions={"mercado_valor_diario": "v02-gold-incremental",
                                                                     "actividad_sab_diaria": "v01", "empresa_trimestre": "v09"}),
                                            "empresa_trimestre"),
                                           (dict(previous_gold_version=None,
                                                 candidate_versions={"mercado_valor_diario": "v02-gold-incremental",
                                                                     "actividad_sab_diaria": "v01", "empresa_trimestre": "v01"}), None)])
def test_resultado_gold_se_verifica_estrictamente_desde_el_archivo_final(cambio, motivo):
    gcs = GCS()
    gcs.poner(CONTROL, f"audit/gold/run_id={GOLD['run_id']}/resultado_run.json", dict(GOLD, **cambio))
    r = P.verificar_resultado_gold(gcs, run_id=GOLD["run_id"], attempt_id=GOLD["attempt_id"], etiquetas=ETIQ)
    if motivo is None:
        assert r["estado"] == "VERIFICADO" and r["ml_execution_allowed"] is True and r["metrics"]["inserted"] == 56
    else:
        assert r["estado"] == "NO_VERIFICADO" and motivo in r["motivo"]


def _autorizar_ml(gcs, run, att, **cambio):
    sol = gcs.json(CONTROL, f"requests/recurrent/ml/run_id={run}/attempt_id={att}/request.json")
    raw = json.dumps(sol, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    doc = dict(run_id=run, attempt_id=att, etapa="ml", decision="AUTORIZADA", emitida_por="sa-bvl-quality",
               valida_hasta=(AHORA + timedelta(hours=6)).isoformat(), enable_final_gold_write=False,
               solicitud=dict(sha256=hashlib.sha256(raw).hexdigest()))
    base = f"authorizations/ml/run_id={run}/attempt_id={att}/"
    gcs.poner(CONTROL, base + "authorization.json", dict(doc, **cambio))
    gcs.poner(CONTROL, base + "authorization.sig", FIRMA_OK)
    return base


PAQ = dict(commit="c0ffee", modulos={"scripts/processing/riesgo.py": "ab" * 32})
MOD = dict(modo="entrenamiento", version="rf-bvl-gold-v3", uri_destino="gs://bvl26-gold-7f3a9c/ml/modelos/rf-bvl-gold-v3/r_attempt_a")
GOLD_OK = dict(estado="VERIFICADO", attempt_id="gold-bvl-20261201T101500Z", ml_execution_allowed=False,
               versiones_gold={"mercado_valor_diario": "v02"}, resultado={"uri": "gs://x/r.json", "generation": "1"})


@pytest.mark.parametrize("cambio,motivo", [
    (dict(run_id="otro"), "run_id"), (dict(attempt_id="ml-bvl-otro"), "attempt_id"), (dict(etapa="silver"), "etapa"),
    (dict(decision="RECHAZADA"), "decision"), (dict(emitida_por=None), "emitida_por"),
    (dict(valida_hasta=(AHORA - timedelta(minutes=1)).isoformat()), "vencida"),
    (dict(enable_final_gold_write=True), "enable_final_gold_write"), (dict(solicitud={"sha256": "0" * 64}), "solicitud")])
def test_autorizacion_ml_acredita_el_control_quality(cambio, motivo):
    gcs, run, att = GCS(), GOLD["run_id"], P.intento("ml", AHORA)
    assert P.verificar_autorizacion_ml(gcs, run_id=run, attempt_id=att)["estado"] == "PENDIENTE_AUTORIZACION_ML"
    P.solicitar_autorizacion_ml(gcs, run_id=run, attempt_id=att, gold=GOLD_OK, paquete=PAQ, modelo=MOD, ahora=AHORA)
    _autorizar_ml(gcs, run, att, **cambio)
    r = P.verificar_autorizacion_ml(gcs, run_id=run, attempt_id=att, verificador=VERIFICADOR, ahora=AHORA)
    assert r["estado"] == "NO_AUTORIZADO" and motivo in r["motivo"]


def test_autorizacion_ml_exige_firma_verificada():
    gcs, run, att = GCS(), GOLD["run_id"], P.intento("ml", AHORA)
    P.solicitar_autorizacion_ml(gcs, run_id=run, attempt_id=att, gold=GOLD_OK, paquete=PAQ, modelo=MOD, ahora=AHORA)
    base = _autorizar_ml(gcs, run, att)
    assert "verificador" in P.verificar_autorizacion_ml(gcs, run_id=run, attempt_id=att, ahora=AHORA)["motivo"]
    gcs.poner(CONTROL, base + "authorization.sig", b"firma-falsa")
    r = P.verificar_autorizacion_ml(gcs, run_id=run, attempt_id=att, verificador=VERIFICADOR, ahora=AHORA)
    assert r["estado"] == "NO_AUTORIZADO" and "inválida" in r["motivo"]
    gcs.poner(CONTROL, base + "authorization.sig", FIRMA_OK)
    ok = P.verificar_autorizacion_ml(gcs, run_id=run, attempt_id=att, verificador=VERIFICADOR, ahora=AHORA)
    assert ok["estado"] == "AUTORIZADO_VERIFICADO" and ok["signature"]["sha256"] and ok["solicitud"]["generation"]


def test_resultado_silver_lee_el_recibo_oficial():
    gcs = GCS()
    assert P.resultado_silver(gcs, run_id="smv-cotizaciones-x1234567", attempt_id="a1234567")["estado"] == "SIN_RECIBO"
    gcs.poner(CONTROL, "audit/silver/cotizaciones/run_id=smv-cotizaciones-x1234567/attempt_id=a1234567/result.json",
              {"estado": "STAGING_VALIDADO_NO_PUBLICADO", "reporte_incremental": {"nuevas": 56, "sin_cambio": 0}})
    r = P.resultado_silver(gcs, run_id="smv-cotizaciones-x1234567", attempt_id="a1234567")
    assert r["estado"] == "STAGING_VALIDADO_NO_PUBLICADO" and r["conteos"] == {"nuevas": 56, "sin_cambio": 0}


# ------------------------------------------------------------------ reanudación sin duplicar

def test_reanudacion_estado_bronze_antes_y_despues_de_la_aprobacion():
    gcs = GCS()
    ref, _, _ = landing(gcs)
    run = PR.promover(gcs, landing_uri=ref["uri"], landing_generation=ref["generation"], ahora=AHORA)["run_id"]
    assert P.estado_bronze(gcs, run_id=run)["estado"] == "BRONZE_PENDIENTE_QUALITY"
    PR.emitir_manifest_oficial(gcs, run_id=run, politica=politica(gcs), verificador=VERIFICADOR)
    e = P.estado_bronze(gcs, run_id=run)
    assert e["estado"] == "BRONZE_COMPLETADO" and e["quality_approved"] is True and e["manifest"]["sha256"]
    assert P.estado_bronze(gcs, run_id="smv-cotizaciones-20261201-0000000000-20261201T100000Z")["estado"] == "SIN_BRONZE"


def test_reanudar_reutiliza_el_ultimo_recibo_silver():
    gcs, run = GCS(), "smv-cotizaciones-20261201-abcdef1234-20261201T100000Z"
    assert P.ultimo_intento_silver(gcs, run_id=run)["estado"] == "SIN_INTENTOS"
    base = f"audit/silver/cotizaciones/run_id={run}/"
    gcs.poner(CONTROL, base + "attempt_id=silver-bvl-20261201T090000Z/failure.json", {"estado": "FALLO"})
    gcs.poner(CONTROL, base + "attempt_id=silver-bvl-20261201T100000Z/result.json",
              {"estado": "STAGING_VALIDADO_NO_PUBLICADO", "reporte_incremental": {"nuevas": 56}})
    r = P.ultimo_intento_silver(gcs, run_id=run)
    assert r["estado"] == "STAGING_VALIDADO_NO_PUBLICADO" and r["attempt_id"] == "silver-bvl-20261201T100000Z"
    assert r["intentos"] == 2 and r["conteos"] == {"nuevas": 56}


def test_reanudar_gold_sin_intento_acepta_el_del_resultado_final_con_reglas_estrictas():
    gcs = GCS()
    gcs.poner(CONTROL, f"audit/gold/run_id={GOLD['run_id']}/resultado_run.json", GOLD)
    r = P.verificar_resultado_gold(gcs, run_id=GOLD["run_id"], attempt_id=None, etiquetas=ETIQ)
    assert r["estado"] == "VERIFICADO" and r["attempt_id"] == GOLD["attempt_id"]
    gcs.poner(CONTROL, f"audit/gold/run_id={GOLD['run_id']}/resultado_run.json", dict(GOLD, attempt_id="ml-bvl-x", bigquery_committed="true"))
    r = P.verificar_resultado_gold(gcs, run_id=GOLD["run_id"], attempt_id=None, etiquetas=ETIQ)
    assert r["estado"] == "NO_VERIFICADO" and "attempt_id" in r["motivo"] and "bigquery_committed" in r["motivo"]


def test_verificador_quality_se_conecta_por_variable_de_entorno(monkeypatch):
    from scripts.orquestacion import servicio
    monkeypatch.delenv("VERIFICADOR_QUALITY", raising=False)
    assert servicio.verificador_quality() is None                                    # sin configurar: nada se aprueba solo
    monkeypatch.setenv("VERIFICADOR_QUALITY", "tests.test_orquestacion:verificador_de_prueba")
    v = servicio.verificador_quality()
    assert v(b"{}", FIRMA_OK, {}) is True and v(b"{}", b"otra", {}) is False
    assert servicio.salud()["verificador_quality_configurado"] is True


def verificador_de_prueba(raw, firma, doc):
    return firma == FIRMA_OK


# ------------------------------------------------------------------ seguimiento en la web

def _seguimiento(gcs):
    from types import SimpleNamespace
    from backend.config import cargar
    from backend.seguimiento_gcp import SeguimientoGCP
    cfg = cargar(dict(BVL_ENV="gcp", BRONZE_LANDING_BUCKET=BRONZE))
    return SeguimientoGCP(cfg, gcs, SimpleNamespace(get_table=lambda ref: SimpleNamespace(labels={"version_gold": "v02-gold-incremental"})))


def test_seguimiento_bronze_candidato_pendiente_y_luego_aprobado():
    gcs = GCS()
    ref, _, pid = landing(gcs)
    run = PR.promover(gcs, landing_uri=ref["uri"], landing_generation=ref["generation"], ahora=AHORA)["run_id"]
    e = _seguimiento(gcs).estado(pid, ref["uri"])
    assert e["estado"] == "EN_PROCESO" and e["fase"] == "BRONZE_PENDIENTE_QUALITY"
    PR.emitir_manifest_oficial(gcs, run_id=run, politica=politica(gcs), verificador=VERIFICADOR)
    e = _seguimiento(gcs).estado(pid, ref["uri"])
    assert e["fase"] == "SILVER" and e["run_id"] == run                                          # avanza a esperar Silver


def test_paquete_ml_determinista(tmp_path):
    from scripts.ml.empaquetar_dataproc import MODULOS, empaquetar
    a = empaquetar(tmp_path / "a")
    b = empaquetar(tmp_path / "b")
    assert a["archivos"]["bvl_ml.zip"]["sha256"] == b["archivos"]["bvl_ml.zip"]["sha256"]
    with zipfile.ZipFile(tmp_path / "a" / "bvl_ml.zip") as z:
        assert sorted(z.namelist()) == sorted(MODULOS)
    assert "from scripts.processing.riesgo import main" in (tmp_path / "a" / "riesgo_main.py").read_text(encoding="utf-8")


def test_solicitud_ml_create_only_y_reanudacion_reutiliza_intento():
    """Gold verificado no autoriza ML: se deja solicitud create-only; al reanudar se reutiliza el mismo intento."""
    gcs, run = GCS(), "bvl-cotizaciones-20261201t100000z-abc123"
    gold = dict(estado="VERIFICADO", attempt_id="gold-bvl-20261201T101500Z", ml_execution_allowed=False,
                versiones_gold={"mercado_valor_diario": "v02"}, resultado={"uri": "gs://x/r.json", "generation": "1"})
    assert P.solicitar_autorizacion_ml(gcs, run_id=run, attempt_id="ml-a", gold=dict(estado="PENDIENTE"),
                                       paquete=None)["estado"] == "GOLD_NO_VERIFICADO"
    assert P.ultimo_intento_ml(gcs, run_id=run)["estado"] == "SIN_INTENTOS"
    r = P.solicitar_autorizacion_ml(gcs, run_id=run, attempt_id="ml-bvl-20261201T102000Z", gold=gold,
                                    paquete=PAQ, modelo=MOD, ahora=AHORA)
    assert r["estado"] == "SOLICITADA"
    doc = gcs.json(CONTROL, f"requests/recurrent/ml/run_id={run}/attempt_id=ml-bvl-20261201T102000Z/request.json")
    assert doc["enable_final_gold_write"] is False and doc["gold_attempt_id"] == gold["attempt_id"]
    assert P.solicitar_autorizacion_ml(gcs, run_id=run, attempt_id="ml-bvl-20261201T102000Z", gold=gold,
                                       paquete=None)["estado"] == "PAQUETE_ML_SIN_FIJAR"
    assert P.solicitar_autorizacion_ml(gcs, run_id=run, attempt_id="ml-bvl-20261201T102000Z", gold=gold,
                                       paquete=PAQ, modelo=MOD)["estado"] == "YA_SOLICITADA"
    previo = P.ultimo_intento_ml(gcs, run_id=run)
    assert previo == dict(estado="SOLICITADO", run_id=run, attempt_id="ml-bvl-20261201T102000Z", intentos=1)
    assert P.verificar_autorizacion_ml(gcs, run_id=run, attempt_id=previo["attempt_id"])["estado"] == "PENDIENTE_AUTORIZACION_ML"
    _autorizar_ml(gcs, run, previo["attempt_id"])
    assert P.verificar_autorizacion_ml(gcs, run_id=run, attempt_id=previo["attempt_id"], verificador=VERIFICADOR,
                                       ahora=AHORA)["estado"] == "AUTORIZADO_VERIFICADO"


def test_paquete_ml_se_fija_desde_el_manifiesto_publicado_y_publicacion_es_otra_solicitud():
    gcs, run = GCS(), GOLD["run_id"]
    uri = f"gs://bvl26-gold-7f3a9c/ml/codigo/commit=c0ffee/MANIFIESTO_RELEASE_ML.json"
    with pytest.raises(ValueError):
        P.paquete_ml_desde_manifiesto(gcs, uri)
    gcs.poner("bvl26-gold-7f3a9c", uri.split("/", 3)[3], dict(commit="c0ffee", archivos={}, modulos=PAQ["modulos"]))
    paq = P.paquete_ml_desde_manifiesto(gcs, uri)
    assert paq["modulos"] == PAQ["modulos"] and paq["manifiesto"]["sha256"] and paq["commit"] == "c0ffee"
    att = "ml-bvl-20261201T110000Z"
    assert P.solicitar_autorizacion_ml(gcs, run_id=run, attempt_id=att, gold=GOLD_OK, paquete=paq,
                                       ahora=AHORA)["estado"] == "MODELO_SIN_FIJAR"
    assert P.solicitar_autorizacion_ml(gcs, run_id=run, attempt_id=att, gold=GOLD_OK, paquete=paq, publicar=True,
                                       ahora=AHORA)["estado"] == "CHECKPOINT_SIN_FIJAR"
    cp = dict(attempt_id="ml-bvl-proc", result={"uri": "gs://x/r", "generation": "1", "sha256": "a" * 64})
    assert P.solicitar_autorizacion_ml(gcs, run_id=run, attempt_id=att, gold=GOLD_OK, paquete=paq, publicar=True,
                                       checkpoint=cp, ahora=AHORA)["estado"] == "SOLICITADA"
    doc = gcs.json(CONTROL, f"requests/recurrent/ml/run_id={run}/attempt_id={att}/request.json")
    assert doc["etapa"] == "ml_publicacion" and doc["enable_final_gold_write"] is True and doc["paquete_ml"]["modulos"]
    assert doc["checkpoint_autorizado"] == cp and "modelo" not in doc
