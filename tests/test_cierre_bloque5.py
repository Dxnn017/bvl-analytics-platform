"""Pruebas del script reanudable Bloque 5 (desde persistir), sin GCP.

La verificacion contra el checkpoint real se hace con ops/cierre_gold_bloque5/simular_checkpoint_real.py
(evidencia en docs/evidencias/cierre_bloque5/). Con BVL_FUENTE_F74812E se prueba ademas el resultado oficial
con el modulo real persistencia_final_operativa_t22.
"""
import ast
import hashlib
import importlib.util
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

RAIZ = Path(__file__).resolve().parents[1]
DIR = RAIZ / "ops/cierre_gold_bloque5"
B4 = (RAIZ / "ops/cierre_gold_bloque4/cerrar_fase8_002_bloque4.py").read_text(encoding="utf-8")
SCRIPT = (DIR / "reanudar_fase8_002_persistir.py").read_text(encoding="utf-8")
spec = importlib.util.spec_from_file_location("gen_b5", DIR / "generar_reanudacion.py")
GEN = importlib.util.module_from_spec(spec)
spec.loader.exec_module(GEN)
TAGS_B4 = {"GoldControlRead", "GoldAudit", "BQControlRead", "BQAudit", "RelControlRead", "RelAudit", "GoldCAS",
           "GoldVersionCreate", "GoldDataRead", "BQDataRead", "ReleaseLock", "BQWrite", "BQLabel", "BQRead", "BQSubmit",
           "OrchOperationsRead"}


def fuente(texto, nombre):
    nodo = next(n for n in ast.parse(texto).body if isinstance(n, ast.FunctionDef) and n.name == nombre)
    return ast.get_source_segment(texto, nodo)


@pytest.fixture
def modulo(monkeypatch):
    def cargar(simular=False):
        monkeypatch.setenv("BVL_F8_SIMULAR", "1" if simular else "0")
        ns = {"__name__": "reanudacion_b5_prueba", "__file__": str(DIR / "reanudar_fase8_002_persistir.py")}
        exec(compile(SCRIPT, "reanudar_fase8_002_persistir.py", "exec"), ns)
        return ns
    return cargar


# ------------------------------------------------------------- generacion y conservacion del Bloque 4

def test_regenera_identico():
    assert GEN.generar() == SCRIPT


def test_parte_del_bloque4_fijado():
    assert hashlib.sha256(B4.encode()).hexdigest() == GEN.B4_SHA


def test_helpers_ml_y_retiros_verbatim_del_bloque4():
    for f in ("finish_ml", "fingerprint", "stagejob", "runjob", "cloud_job", "jobterminal", "signed", "create", "grant",
              "revoke", "retirar_recovery02", "run_iam", "policy_has", "validtimes", "no_active"):
        assert fuente(SCRIPT, f) == fuente(B4, f), f


def test_alcance_solo_falso_positivo_conocido():
    sys.path.insert(0, str(RAIZ / "ops/cierre_gold_bloque4"))
    import analisis_alcance
    assert analisis_alcance.analizar(SCRIPT) <= {("NOMBRE_NO_DEFINIDO", "ml_auth", "new")}
    # ml_auth es anidada en finish_ml(..., new): `new` llega por cierre.
    assert "def finish_ml(rel,manifest,final,orf,osf,dp,regref,new):" in SCRIPT


def test_no_repite_etapas_completadas():
    main = fuente(SCRIPT, "main")
    for prohibido in ("pubstage(", "stagejob('reconciliar'", "stagejob('bigquery'", "'transferir',SA", "physical.construir_version",
                      "transfer.preparar_transferencia", "operative.preparar", "delete(", "claim_delete_allowed':True"):
        assert prohibido not in main, prohibido
    assert main.count("stagejob(") == 1 and "stagejob('persistir',BQSA," in main


def test_cuatro_autorizaciones_independientes_en_orden():
    main = fuente(SCRIPT, "main")
    orden = [main.index(w) for w in ("'RENOVAR_PERMISOS'", "'AUTORIZAR_PERSISTIR'", "'AUTORIZAR_LIBERAR_RESERVA'", "finish_ml(")]
    assert orden == sorted(orden)
    ml = fuente(SCRIPT, "finish_ml")
    orden = [ml.index(w) for w in ("'FIRMAR_ML_PROCESAR'", "'EJECUTAR_ML_PROCESAR'", "'FIRMAR_ML_PUBLICAR'", "'EJECUTAR_ML_PUBLICAR'")]
    assert orden == sorted(orden)
    # Cada firma KMS de persistir y liberar va despues de su confirmacion.
    assert main.index("'AUTORIZAR_PERSISTIR'") < main.index("signed(client(),AUTH+OPAUTH_DIR") < main.index("signed(client(),AUTH,'official_result'")
    assert main.index("'AUTORIZAR_LIBERAR_RESERVA'") < main.index("signed(client(),AUTH,'release_authorization'")


def test_cierre_retira_permisos_y_recovery02():
    main = fuente(SCRIPT, "main")
    assert main.index("finish_ml(") < main.index("retirar_recovery02()") < main.index("revoke();save('CIERRE_FASE8.json'")


# ------------------------------------------------------------- pines y estado acreditado

def test_pines_recovery03_coinciden_con_la_evidencia(modulo):
    ns = modulo()
    ev = json.loads((RAIZ / "docs/evidencias/recuperacion_reconciliar_03/cierre/evidencia_cierre.json").read_text(encoding="utf-8"))
    for nombre, clave in (("claim.json", "claim.json"), ("receipt.json", "receipt.json"),
                          ("recoveries/01/claim.json", "recoveries/01/claim.json"),
                          ("recoveries/01/receipt.json", "recoveries/01/receipt.json")):
        g, h = ns["PINS"]["AUDIT/remote_jobs/reconciliar/" + clave]
        assert (g, h) == (ev["recibos"][nombre]["generation"], ev["recibos"][nombre]["sha256"])
    assert ns["PINS"]["AUDIT/recoveries/bigquery/02/receipt.json"][0] == "1796002251032265"
    assert ns["PINS"]["AUTH/recovery/bigquery-02/bigquery_authorization_renovada.json"][0] == "1796001932057587"


def test_recibos_locales_recovery03_tienen_el_hash_fijado(modulo):
    ns = modulo()
    d = RAIZ / "docs/evidencias/recuperacion_reconciliar_03/cierre"
    for local, clave in (("receipt.json", "receipt.json"), ("recoveries_01_receipt.json", "recoveries/01/receipt.json"),
                         ("claim.json", "claim.json"), ("recoveries_01_claim.json", "recoveries/01/claim.json")):
        assert hashlib.sha256((d / local).read_bytes()).hexdigest() == ns["PINS"]["AUDIT/remote_jobs/reconciliar/" + clave][1]


def test_veinticinco_autorizaciones_y_renovar_mas_retirar_son_las_16(modulo):
    ns = modulo()
    assert len(ns["AUTH_25"]) == 25
    assert set(ns["RENOVAR"]) | set(ns["NO_RENOVAR"]) == TAGS_B4 and not set(ns["RENOVAR"]) & set(ns["NO_RENOVAR"])
    assert {"BQWrite", "BQLabel"} <= set(ns["NO_RENOVAR"]) and not any(t.startswith("Gold") for t in ns["RENOVAR"])


def test_estado_persistir_exige_todas_las_marcas():
    v = fuente(SCRIPT, "verificar_checkpoint")
    for marca in ("remote_jobs/persistir/claim.json", "remote_jobs/persistir/receipt.json", "existe(official)",
                  "'bvl-f8-002-persistir' in f8", "NUEVOS_PERSISTIR&aut", "bool(extra)"):
        assert marca in v
    assert "Persistir parcial o incierto" in v and "Liberacion parcial o incierta" in v and "ML ya iniciado" in v


# ------------------------------------------------------------- permisos: renovacion, inventario y cobertura

def filas(tmp_path, vence="2026-11-30T06:00:00Z", quitar=None, extra=None):
    d = tmp_path / "renovacion_bloque4"
    d.mkdir()
    for t in TAGS_B4 - {quitar}:
        row = {"kind": "bucket", "resource": "gs://bvl26-control-7f3a9c", "sa": "x@p.iam.gserviceaccount.com",
               "role": "roles/storage.objectViewer",
               "condition": f"^@^title=F8Close002{t}@expression=(resource.name.startsWith('projects/_/buckets/bvl26-control-7f3a9c/objects/a/')) && request.time < timestamp('{vence}')"}
        for k in ("intent", "applied"):
            (d / f"iam_{k}_{t}.json").write_text(json.dumps(row if k == "intent" or t != extra else {**row, "role": "otro"}))
    return tmp_path


def test_renovacion_previa_real(modulo, tmp_path):
    ns = modulo()
    ns["ROOT"] = filas(tmp_path)
    assert set(ns["renovacion_previa"]()) == TAGS_B4


@pytest.mark.parametrize("kw,msg", [({"vence": "2026-11-30T01:36:00Z"}, "Vencimiento previo"), ({"quitar": "BQAudit"}, "incompleta"),
                                    ({"extra": "BQRead"}, "incompleta o distinta")])
def test_renovacion_previa_rechaza(modulo, tmp_path, kw, msg):
    ns = modulo()
    ns["ROOT"] = filas(tmp_path, **kw)
    with pytest.raises(RuntimeError, match=msg):
        ns["renovacion_previa"]()


def test_renovada_solo_cambia_vencimiento(modulo):
    ns = modulo()
    ns["EXPIRY"] = "2026-11-30T16:00:00Z"
    row = {"kind": "project", "resource": "p", "sa": "s", "role": "r",
           "condition": "^@^title=F8Close002BQRead@expression=(resource.name == 'x') && request.time < timestamp('2026-11-30T06:00:00Z')"}
    n = ns["renovada"](row)
    assert n["condition"] == row["condition"].replace("2026-11-30T06:00:00Z", "2026-11-30T16:00:00Z") and {**n, "condition": 0} == {**row, "condition": 0}
    with pytest.raises(RuntimeError, match="no renovable"):
        ns["renovada"]({**row, "condition": row["condition"].replace("06:00:00Z", "07:00:00Z")})


def test_cubre(modulo):
    ns = modulo()
    pref = "^@^title=F8Close002X@expression="
    sw = {"kind": "bucket", "resource": "gs://bvl26-control-7f3a9c",
          "condition": pref + "(resource.name.startsWith('projects/_/buckets/bvl26-control-7f3a9c/objects/audit/gold/run_id=R/')) && request.time < timestamp('T')"}
    assert ns["cubre"](sw, "gs://bvl26-control-7f3a9c/audit/gold/run_id=R/resultado_run.json")
    assert not ns["cubre"](sw, "gs://bvl26-control-7f3a9c/audit/gold/run_id=OTRO/x")
    assert not ns["cubre"](sw, "gs://bvl26-gold-7f3a9c/audit/gold/run_id=R/x")
    eq = {"kind": "project", "resource": "bvl-analytics-2026",
          "condition": pref + "(resource.name == 'projects/_/buckets/bvl26-control-7f3a9c/objects/locks/a.json') && request.time < timestamp('T')"}
    assert ns["cubre"](eq, "gs://bvl26-control-7f3a9c/locks/a.json") and not ns["cubre"](eq, "gs://bvl26-control-7f3a9c/locks/b.json")


def test_permisos_rol_por_iam_rest_sin_project(modulo):
    """Regresion: `gcloud --project=... iam roles describe roles/...` falla con roles predefinidos (simulacion 08:38Z)."""
    ns = modulo()
    llamadas = []

    def api(method, url, **kw):
        llamadas.append((method, url))
        return {"name": url.split("/v1/", 1)[1], "includedPermissions": ["storage.objects.get"]}
    ns["api"] = api
    ns["gc"] = lambda *a: pytest.fail("permisos_rol no debe usar gcloud: " + " ".join(a))
    assert ns["permisos_rol"]("roles/storage.objectViewer") == {"storage.objects.get"}
    assert ns["permisos_rol"]("projects/bvl-analytics-2026/roles/bvlBqLockReleaser") == {"storage.objects.get"}
    ns["permisos_rol"]("roles/storage.objectViewer")  # cache
    assert llamadas == [("GET", "https://iam.googleapis.com/v1/roles/storage.objectViewer"),
                        ("GET", "https://iam.googleapis.com/v1/projects/bvl-analytics-2026/roles/bvlBqLockReleaser")]
    for malo in ("storage.objectViewer", "projects/otro/roles/x", "roles/../x", "organizations/1/roles/x"):
        with pytest.raises(RuntimeError, match="Rol no reconocido"):
            ns["url_rol"](malo)
    ns["api"] = lambda m, u, **k: {"name": "roles/otro", "includedPermissions": []}
    with pytest.raises(RuntimeError, match="Rol no disponible"):
        ns["permisos_rol"]("roles/storage.objectCreator")


def test_ningun_iam_roles_describe_con_gcloud():
    assert "'iam','roles','describe'" not in fuente(SCRIPT, "permisos_rol")
    main = fuente(SCRIPT, "main")
    assert "'iam','roles','describe'" not in main


def test_inventario_detiene_si_lo_renovado_no_alcanza(modulo, tmp_path):
    ns = modulo(simular=True)
    ns["EXPIRY"] = "2026-11-30T16:00:00Z"
    ns["AUTH"] = "gs://bvl26-control-7f3a9c/authorizations/x/cierre_productivo/"
    ns["AUDIT"] = "gs://bvl26-control-7f3a9c/audit/gold/run_id=R/attempt_id=A/"
    ns["ROOT"] = filas(tmp_path)
    prev = ns["renovacion_previa"]()
    ns["permisos_rol"] = lambda r: {"storage.objects.get"}
    with pytest.raises(RuntimeError, match="no alcanzan"):
        ns["inventario_permisos"](prev, "gs://bvl26-control-7f3a9c/audit/gold/run_id=R/resultado_run.json")
    doc = json.loads((ns["_SIM_DIR"] / "inventario_permisos.json").read_text())
    assert len(doc["filas"]) == 16 and doc["accesos_sin_cobertura"] and {f["accion"] for f in doc["filas"]} == {"RENOVAR", "RETIRAR_VENCIDO"}
    # Con cobertura total del bucket de control y todos los permisos, pasa.
    for t in prev:
        prev[t] = {**prev[t], "condition": prev[t]["condition"].replace(
            "objects/a/", "objects/"), "kind": "project" if t == "ReleaseLock" else "bucket"}
    ns["permisos_rol"] = lambda r: {"storage.objects.get", "storage.objects.create", "storage.objects.delete"}
    for t in prev:
        prev[t]["sa"] = {"Rel": ns["REL"]}.get(t[:3], ns["BQSA"])
    assert not ns["inventario_permisos"](prev, "gs://bvl26-control-7f3a9c/audit/gold/run_id=R/resultado_run.json")["accesos_sin_cobertura"]


# ------------------------------------------------------------- autorizacion operativa y resultado oficial

def test_autorizacion_operativa_solo_vigencia_e_identificador(modulo):
    ns = modulo()
    base = {"schema_version": "BVL-T21-BIGQUERY-AUTHORIZATION-v1", "sql_sha256": "s", "authorization_id": "a-bigquery",
            "not_before_utc": "2026-11-29T22:44:26Z", "expires_at_utc": "2026-11-30T00:39:31Z"}
    ren02 = {**base, "authorization_id": "a-bigquery-recovery-02", "not_before_utc": "1", "expires_at_utc": "2"}
    ns["read"] = lambda cl, r: json.dumps(base).encode() if r == "auth" else b"sig"
    ns["client"] = lambda: None
    ns["KEY"] = type("K", (), {"verify": lambda *a: None})()
    ns["fijado"] = lambda clave: ({}, json.dumps(ren02).encode())
    est = {"rin": {"files": {"autorizacion": "auth", "firma": "firma"}}}
    n = ns["autorizacion_operativa"](est, "2026-11-30T10:00:00Z", "2026-11-30T11:30:00Z")
    assert {k for k in n if n[k] != base[k]} == {"not_before_utc", "expires_at_utc", "authorization_id"}
    assert n["authorization_id"] == ns["ATT5"] + "-bigquery-persistir-04"
    ns["fijado"] = lambda clave: ({}, json.dumps({**ren02, "sql_sha256": "otro"}).encode())
    with pytest.raises(RuntimeError, match="fuera de alcance"):
        ns["autorizacion_operativa"](est, "x", "y")


def test_resultado_oficial_usa_el_informe_con_la_autorizacion_vigente(modulo):
    ns = modulo()
    vistos = {}

    class Persist:
        @staticmethod
        def contexto(datos, informe):
            vistos["informe"] = informe
            return {"reconciliation_sha256": hashlib.sha256(json.dumps(informe, sort_keys=True).encode()).hexdigest()}
    est = {"reconciliar": {"result": {"status": "FINAL_READONLY_REVIEW_READY", "authorization_sha256": "vieja", "total_rows": 110255}},
           "datos": {}}
    f = ns["resultado_oficial"](est, Persist, b"autorizacion-nueva")
    assert vistos["informe"]["authorization_sha256"] == hashlib.sha256(b"autorizacion-nueva").hexdigest()
    assert vistos["informe"]["total_rows"] == 110255 and est["reconciliar"]["result"]["authorization_sha256"] == "vieja"
    assert f["status"] == "PUBLISHED" and f["visible_as_production"] is True and f["supplement_sha256"] == ns["ADAPTER_V2_SHA"]
    fin = datetime.fromisoformat(f["expires_at_utc"].replace("Z", "+00:00"))
    assert timedelta(minutes=39) < fin - datetime.now(timezone.utc) <= timedelta(minutes=40)


@pytest.mark.skipif(not os.getenv("BVL_FUENTE_F74812E"), reason="export f74812e no disponible")
def test_resultado_oficial_con_modulo_real(modulo):
    ns = modulo()
    f = Path(os.environ["BVL_FUENTE_F74812E"])
    for x in ["src/gold/bigquery/incremental", "src/gold/bigquery/historico", "src/gold/remote", "src", ""]:
        sys.path.insert(0, str(f / x))
    import persistencia_final_operativa_t22 as persist
    rec = json.loads((RAIZ / "docs/evidencias/recuperacion_reconciliar_03/cierre/receipt.json").read_text(encoding="utf-8"))["result"]
    datos = {"parametros": {"run_id": rec["run_id"], "attempt_id": rec["attempt_id"], "batch_id": rec["batch_id"],
                            "mercado_previous_version": ns["OLD"], "mercado_new_version": ns["NEW5"]}}
    try:
        final = ns["resultado_oficial"]({"reconciliar": {"result": rec}, "datos": datos}, persist, b"nueva")
    except KeyError:
        pytest.skip("rutas_resultado exige parametros completos de bigquery_datos.json")
    assert final["reconciliation_sha256"] == hashlib.sha256(persist.canonico({**rec, "authorization_sha256": hashlib.sha256(b"nueva").hexdigest()})).hexdigest()


# ------------------------------------------------------------- simulacion

def test_simulacion_bloquea_iam_kms_y_ejecucion_y_previsualiza(modulo):
    ns = modulo(simular=True)
    ns["_gc_real"] = lambda *a: "{}"
    ns["_api_real"] = lambda m, u, **k: {"ok": True}
    Term = ns["SimulacionTerminada"]
    for args in (("projects", "add-iam-policy-binding", "p"), ("storage", "buckets", "remove-iam-policy-binding", "gs://b"),
                 ("kms", "asymmetric-sign", "--key=k"), ("run", "jobs", "execute", "j"), ("workflows", "deploy", "w")):
        with pytest.raises(Term):
            ns["gc"](*args)
    with pytest.raises(Term):
        ns["api"]("POST", "https://run.googleapis.com/v2/projects/p/locations/r/jobs")
    r = ns["create"](None, "gs://bvl26-control-7f3a9c/x/terminal_jobs.json", b"{}")
    assert r["generation"] == "0" and (ns["_SIM_DIR"] / "creado_terminal_jobs.json").read_bytes() == b"{}"
    a, s = ns["signed"](None, "gs://bvl26-control-7f3a9c/p/", "official_result", {"a": 1}, None)
    assert a["sha256"] == hashlib.sha256(ns["enc"]({"a": 1})).hexdigest() and s["sha256"] == "SIMULACION"
    assert json.loads((ns["_SIM_DIR"] / "official_result.json").read_text()) == {"a": 1}


def test_detener_solo_persistir_o_liberar():
    main = fuente(SCRIPT, "main")
    assert "need(DETENER in ('','persistir','liberar')" in main
    assert "if DETENER=='persistir':return detener(" in main and "if DETENER=='liberar':return detener(" in main
    assert "revoke()" in fuente(SCRIPT, "detener")


def test_ventana_de_permisos_cubre_persistir_liberar_y_ml():
    main = fuente(SCRIPT, "main")
    assert "ahora+timedelta(hours=2)<=nuevo_dt<=ahora+timedelta(hours=8)" in main
    assert "timedelta(minutes=90)" in main  # vigencia de la autorizacion operativa de persistir
