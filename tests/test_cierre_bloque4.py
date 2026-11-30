"""Pruebas del script de cierre Bloque 4 generado desde el script de Lizeth (sin GCP).

Si el script original de Lizeth no esta disponible (BVL_SCRIPT_LIZ), se valida el generado del repo.
"""
import ast
import copy
import hashlib
import importlib.util
import json
import os
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

RAIZ = Path(__file__).resolve().parents[1]
DIR = RAIZ / "ops/cierre_gold_bloque4"
SCRIPT = (DIR / "cerrar_fase8_002_bloque4.py").read_text(encoding="utf-8")
spec = importlib.util.spec_from_file_location("gen_b4", DIR / "generar_cierre_bloque4.py")
GEN = importlib.util.module_from_spec(spec)
spec.loader.exec_module(GEN)


def funcion(nombre):
    arbol = ast.parse(SCRIPT)
    nodo = next(n for n in arbol.body if isinstance(n, ast.FunctionDef) and n.name == nombre)
    return ast.get_source_segment(SCRIPT, nodo)


@pytest.mark.skipif(not os.getenv("BVL_SCRIPT_LIZ"), reason="script original de Lizeth no disponible")
def test_regenera_identico():
    texto = GEN.generar(Path(os.environ["BVL_SCRIPT_LIZ"]).read_text(encoding="utf-8"))
    assert texto == SCRIPT


def test_compila():
    compile(SCRIPT, "cerrar_fase8_002_bloque4.py", "exec")


def test_sin_gcloud_run_iam_con_condition():
    assert "gc('run','jobs','add-iam-policy-binding'" not in SCRIPT
    assert "gc('run','jobs','remove-iam-policy-binding'" not in SCRIPT
    rj = funcion("runjob")
    assert "run_iam(jid,'add'" in rj and "run_iam(jid,'remove'" in rj


def test_no_ejecuta_bigquery_y_fija_recibos():
    assert "runjob('bigquery'" not in SCRIPT
    for v in (GEN.REC02_GEN, GEN.REC02_SHA, GEN.STD02_GEN, GEN.STD02_SHA, GEN.CLAIM_GEN):
        assert v in SCRIPT
    assert "Recuperacion 02 con error" in SCRIPT


def test_confirmaciones_ml_en_orden():
    orden = ["FIRMAR_ML_PROCESAR", "ml_auth('procesar')", "EJECUTAR_ML_PROCESAR", "execute('procesar')",
             "FIRMAR_ML_PUBLICAR", "ml_auth('publicar',cp)", "EJECUTAR_ML_PUBLICAR", "execute('publicar')"]
    pos = [SCRIPT.index(x, SCRIPT.index("def finish_ml")) for x in orden]
    assert pos == sorted(pos)


def test_renovacion_y_retiro_recovery02_antes_de_revoke():
    assert "BVL_F8_RENOVAR_HASTA" in SCRIPT and "RENOVAR_PERMISOS" in SCRIPT
    assert "retirar_recovery02();revoke()" in SCRIPT


def test_adapter_v2_solo_en_etapas_nuevas():
    assert "sha(BOOT_002.encode())=='" + GEN.BOOT_002_SHA in SCRIPT
    assert "BOOT_002,'bigquery'" in SCRIPT


# ------------------------------------------------------------- run_iam (REST v3) con API simulada

ORCH = "sa-bvl-orchestrator@bvl-analytics-2026.iam.gserviceaccount.com"


class API:
    def __init__(self, bindings):
        self.pol = {"version": 1, "etag": "e1", "bindings": bindings}
        self.sets = []

    def __call__(self, method, url, **kw):
        if url.endswith(":getIamPolicy"):
            assert kw["params"] == {"options.requestedPolicyVersion": 3}
            return copy.deepcopy(self.pol)
        assert url.endswith(":setIamPolicy")
        p = kw["json"]["policy"]
        assert p["version"] == 3 and p["etag"] == self.pol["etag"]
        self.sets.append(p)
        self.pol = {**copy.deepcopy(p), "etag": "e%d" % (len(self.sets) + 1)}
        return self.pol


def cargar_run_iam(api):
    ns = {"re": re, "json": json, "datetime": datetime, "timezone": timezone, "api": api,
          "ORCH": ORCH, "RH": "https://run.googleapis.com/v2", "JROOT": "projects/p/locations/r/jobs",
          "log": lambda *a: None}

    def need(ok, msg):
        if not ok:
            raise RuntimeError(msg)
    ns["need"] = need
    exec(funcion("run_iam"), ns)
    return ns["run_iam"]


def cond(minutos=60, titulo="F8Close002transferirRun"):
    t = (datetime.now(timezone.utc) + timedelta(minutes=minutos)).strftime("%Y-%m-%dT%H:%M:%SZ")
    return f"^@^title={titulo}@expression=request.time < timestamp('{t}')"


OTRO = {"role": "roles/run.developer", "members": ["user:x@y.z"]}


def test_run_iam_agrega_y_retira_conservando_otros():
    api = API([OTRO])
    run_iam = cargar_run_iam(api)
    c = cond()
    p = run_iam("bvl-f8-002-transferir", "add", "serviceAccount:" + ORCH, "roles/run.invoker", c)
    b = [x for x in p["bindings"] if x["role"] == "roles/run.invoker"][0]
    assert b["members"] == ["serviceAccount:" + ORCH] and b["condition"]["title"] == "F8Close002transferirRun"
    assert OTRO in p["bindings"]
    p = run_iam("bvl-f8-002-transferir", "remove", "serviceAccount:" + ORCH, "roles/run.invoker", c)
    assert p["bindings"] == [OTRO] and len(api.sets) == 2


def test_run_iam_idempotente():
    api = API([OTRO])
    run_iam = cargar_run_iam(api)
    c = cond()
    run_iam("j", "add", "serviceAccount:" + ORCH, "roles/run.invoker", c)
    run_iam("j", "add", "serviceAccount:" + ORCH, "roles/run.invoker", c)
    assert sum(1 for b in api.pol["bindings"] if b["role"] == "roles/run.invoker") == 1


@pytest.mark.parametrize("member,role,c,msg", [
    ("serviceAccount:otra@x.iam.gserviceaccount.com", "roles/run.invoker", None, "fuera de alcance"),
    (None, "roles/run.admin", None, "fuera de alcance"),
    (None, "roles/run.invoker", "^@^title=Otro@expression=request.time < timestamp('2099-01-01T00:00:00Z')", "fuera de alcance"),
    (None, "roles/run.invoker", "^@^title=F8Close002x@expression=true", "no temporal"),
    (None, "roles/run.invoker", "VENCIDA", "vencida"),
])
def test_run_iam_rechaza(member, role, c, msg):
    api = API([])
    run_iam = cargar_run_iam(api)
    c = cond(-5) if c == "VENCIDA" else (c or cond())
    with pytest.raises(RuntimeError, match=msg):
        run_iam("j", "add", member or "serviceAccount:" + ORCH, role, c)
    assert api.sets == []


def test_run_iam_detecta_politica_no_aplicada():
    class Ignora(API):
        def __call__(self, method, url, **kw):
            if url.endswith(":setIamPolicy"):
                return self.pol
            return super().__call__(method, url, **kw)
    with pytest.raises(RuntimeError, match="no verificada"):
        cargar_run_iam(Ignora([]))("j", "add", "serviceAccount:" + ORCH, "roles/run.invoker", cond())


# ------------------------------------------------------------- retiro Recovery02 con gcloud simulado

def test_retirar_recovery02():
    bq = "serviceAccount:sa-bvl-bigquery@bvl-analytics-2026.iam.gserviceaccount.com"
    rec = {"role": "roles/storage.objectViewer", "members": [bq],
           "condition": {"title": "BQRecovery02Read", "expression": "request.time < timestamp('2026-11-30T09:30:00Z')"}}
    ajeno = {"role": "roles/storage.objectViewer", "members": [bq], "condition": {"title": "F8Close002BQRead", "expression": "x"}}
    estado = {"projects": [], "gs://bvl26-control-7f3a9c": [rec, ajeno], "gs://bvl26-gold-7f3a9c": []}
    llamadas, guardado, confirmados = [], {}, []

    def gc(*a):
        llamadas.append(a)
        if "get-iam-policy" in a:
            clave = "projects" if a[0] == "projects" else a[-2]
            return json.dumps({"bindings": estado[clave]})
        assert "remove-iam-policy-binding" in a
        estado[a[a.index("remove-iam-policy-binding") + 1]].remove(rec)
        return ""

    def need(ok, msg):
        if not ok:
            raise RuntimeError(msg)
    ns = {"re": re, "json": json, "gc": gc, "need": need, "log": lambda *a: None, "P": "bvl-analytics-2026",
          "BQSA": "sa-bvl-bigquery@bvl-analytics-2026.iam.gserviceaccount.com",
          "confirm": lambda t, w: confirmados.append(w), "save": lambda n, d: guardado.update({n: d})}
    exec(funcion("retirar_recovery02"), ns)
    out = ns["retirar_recovery02"]()
    assert len(out) == 1 and confirmados == ["RETIRAR_RECOVERY02"]
    assert estado["gs://bvl26-control-7f3a9c"] == [ajeno]
    assert "recovery02_permisos_retirados.json" in guardado


def test_job_bigquery_original_con_una_ejecucion_fallida():
    """Respuesta real de Cloud Run v2 (30/11): executionCount 1, s25tq EXECUTION_FAILED."""
    assert "int(j.get('executionCount',0))==0 and int(j['template']" not in SCRIPT
    linea = next(l for l in SCRIPT.splitlines() if "'Job BigQuery previo disti" in l)
    m = re.search(r"int\(j\.get\('executionCount',0\)\)==1 and (.+?) and int\(j\['template'\]", linea)
    assert m
    real = {"executionCount": 1, "template": {"taskCount": 1},
            "latestCreatedExecution": {"name": "bvl-f8-002-bigquery-s25tq", "completionStatus": "EXECUTION_FAILED"}}
    assert eval(m.group(1), {"j": real, "str": str}) is True
    otra = copy.deepcopy(real)
    otra["latestCreatedExecution"]["completionStatus"] = "EXECUTION_SUCCEEDED"
    assert eval(m.group(1), {"j": otra, "str": str}) is False
    ex = next(l for l in SCRIPT.splitlines() if "'Ejecucion BigQuery original inesperada'" in l)
    assert "bvl-f8-002-bigquery-s25tq" in ex and "succeededCount" in ex


# ------------------------------------------------------------- arranque con el inventario real del checkpoint 002

ALLOWED_002 = ['scope.json', 'inventory.json', 'adapter.py', 'bootstrap.py', 'preflight.json', 'gold_workflow.yaml',
               'gold_workflow_env.yaml', 'physical_refs.json', 'exclusion_execution_verified.json', 'gold_quality.json',
               'gold_quality.sig', 'bigquery_authorization.json', 'bigquery_authorization.sig', 'bigquery_input.json',
               'bigquery_input.sig', 'bigquery_job.json', 'bigquery_create_submission.json', 'bigquery_create_operation.json']
WORKFLOW_002 = ['bigquery_workflow_intent.json', 'bigquery_workflow_submission.json', 'bigquery_workflow_terminal.json']
TAGS = ['GoldControlRead', 'GoldAudit', 'BQControlRead', 'BQAudit', 'RelControlRead', 'RelAudit', 'GoldCAS',
        'GoldVersionCreate', 'GoldDataRead', 'BQDataRead', 'ReleaseLock', 'BQWrite', 'BQLabel', 'BQRead', 'BQSubmit',
        'OrchOperationsRead']
EXEC = ('projects/622594431096/locations/southamerica-west1/workflows/bvl-gold-t22-cierre-002/executions/'
        'bad7733f-9d1d-455e-af4f-7eea920f6382')
ARG = {"attempt_id": "gold-t22-20261129T220000Z", "run_id": "bvl-cotizaciones-20261127-caaf78e014-20261129T070055Z",
       "stage": "bigquery"}
RESULT = {"attempt_id": ARG["attempt_id"], "automatic_release": False, "automatic_retry": False,
          "ml_execution_allowed": False, "run_id": ARG["run_id"], "status": "BLOCK_AND_RECOVER",
          "visible_as_production": False}


def checkpoint(tmp_path, extra=()):
    out = tmp_path / "cierre_productivo_002"
    out.mkdir()
    for n in ALLOWED_002:
        (out / n).write_text("{}")
    (out / WORKFLOW_002[0]).write_text(json.dumps({"workflow": "bvl-gold-t22-cierre-002", "stage": "bigquery",
                                                   "job": "bvl-f8-002-bigquery"}))
    (out / WORKFLOW_002[1]).write_text(json.dumps({"name": EXEC, "argument": json.dumps(ARG), "state": "ACTIVE"}))
    (out / WORKFLOW_002[2]).write_text(json.dumps({"name": EXEC, "argument": json.dumps(ARG), "state": "SUCCEEDED",
                                                   "result": json.dumps(RESULT)}))
    for t in TAGS:
        row = {"kind": "project", "resource": "bvl-analytics-2026", "sa": "x", "role": "r",
               "condition": f"^@^title=F8Close002{t}@expression=(true) && request.time < timestamp('2026-11-30T01:36:00Z')"}
        for k in ("intent", "applied"):
            (out / f"iam_{k}_{t}.json").write_text(json.dumps(row))
    (out / "error_20261129T224227.txt").write_text(
        "CalledProcessError: Command '['gcloud', 'run', 'jobs', 'add-iam-policy-binding']' returned non-zero exit status 2.")
    (out / "error_20261129T230600.txt").write_text("RuntimeError: Workflow no confirma job")
    (out / "error_20261130T020000.txt").write_text("RuntimeError: Evidencia posterior inesperada: no reenviar")
    for n in extra:
        (out / n).write_text("{}")
    return out


def cargar_recover(out):
    def need(ok, msg):
        if not ok:
            raise RuntimeError(msg)
    ns = {"re": re, "json": json, "OUT": out, "need": need, "PREVIOUS_GRANTS": {}, "PREVIOUS_EXPIRY": None}
    exec(funcion("recover_deploy_failure"), ns)
    return ns


def test_arranque_con_inventario_real_del_checkpoint(tmp_path):
    ns = cargar_recover(checkpoint(tmp_path))
    assert ns["recover_deploy_failure"]() is True
    assert ns["PREVIOUS_EXPIRY"] == "2026-11-30T01:36:00Z" and set(ns["PREVIOUS_GRANTS"]) == set(TAGS)


def test_arranque_rechaza_evidencia_desconocida(tmp_path):
    ns = cargar_recover(checkpoint(tmp_path, extra=["transferir_job.json"]))
    with pytest.raises(RuntimeError, match="Evidencia posterior inesperada"):
        ns["recover_deploy_failure"]()


def test_arranque_exige_los_tres_archivos_del_workflow(tmp_path):
    out = checkpoint(tmp_path)
    (out / WORKFLOW_002[2]).unlink()
    with pytest.raises(RuntimeError, match="incompleta"):
        cargar_recover(out)["recover_deploy_failure"]()


def ejecutar_wf_hist(out, wx):
    def need(ok, msg):
        if not ok:
            raise RuntimeError(msg)
    ns = {"json": json, "OUT": out, "need": need, "WF": "bvl-gold-t22-cierre-002", "run": ARG["run_id"],
          "att": ARG["attempt_id"], "wx": wx}
    exec(GEN.WF_HIST, ns)


WX_REAL = {"executions": [{"name": EXEC, "state": "SUCCEEDED", "status": {}, "startTime": "2026-11-29T23:05:22Z"}]}


def test_workflow_historico_real_valido(tmp_path):
    ejecutar_wf_hist(checkpoint(tmp_path), WX_REAL)
    assert GEN.WF_HIST.strip().splitlines()[0] in SCRIPT.replace("\n        ", "\n")


@pytest.mark.parametrize("archivo,cambio,msg", [
    (0, {"workflow": "otro", "stage": "bigquery", "job": "bvl-f8-002-bigquery"}, "Intencion"),
    (1, {"name": EXEC.replace("bad7733f", "ffff7733f"), "argument": json.dumps(ARG)}, "Envio"),
    (2, {"name": EXEC, "argument": json.dumps(ARG), "state": "FAILED", "result": json.dumps(RESULT)}, "Terminal"),
    (2, {"name": EXEC, "argument": json.dumps({**ARG, "stage": "transferir"}), "state": "SUCCEEDED",
         "result": json.dumps(RESULT)}, "Argumento"),
])
def test_workflow_historico_rechaza_alteraciones(tmp_path, archivo, cambio, msg):
    out = checkpoint(tmp_path)
    (out / WORKFLOW_002[archivo]).write_text(json.dumps(cambio))
    with pytest.raises(RuntimeError, match=msg):
        ejecutar_wf_hist(out, WX_REAL)


def test_workflow_historico_rechaza_otra_ejecucion(tmp_path):
    otra = {"executions": [*WX_REAL["executions"], {"name": EXEC[:-4] + "0000", "state": "ACTIVE"}]}
    with pytest.raises(RuntimeError, match="distintas de la historica"):
        ejecutar_wf_hist(checkpoint(tmp_path), otra)


# ------------------------------------------------------------- alcance de variables y carga dinamica del modulo

spec_a = importlib.util.spec_from_file_location("analisis_alcance", DIR / "analisis_alcance.py")
ALC = importlib.util.module_from_spec(spec_a)
spec_a.loader.exec_module(ALC)


def test_alcance_sin_lecturas_antes_de_asignar_ni_nombres_indefinidos():
    assert ALC.analizar(SCRIPT) == set()


def test_analizador_detecta_el_error_de_9a993ce():
    defectuoso = "X=1\ndef main():\n    global Y\n    a=repr(X)\n    X=2\n"
    assert ("LECTURA_ANTES_DE_ASIGNAR", "main", "X") in ALC.analizar(defectuoso)
    assert ALC.analizar("X=1\ndef f():\n    return X\n") == set()


def test_main_no_asigna_adapter():
    arbol = ast.parse(SCRIPT)
    main = next(n for n in arbol.body if isinstance(n, ast.FunctionDef) and n.name == "main")
    asignados = {n.id for n in ast.walk(main) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store)}
    assert "ADAPTER" not in asignados and "BOOT_002" in asignados


@pytest.fixture
def modulo(monkeypatch):
    def cargar(simular):
        monkeypatch.setenv("BVL_F8_SIMULAR", "1" if simular else "0")
        ns = {"__name__": "cierre_b4_prueba", "__file__": str(DIR / "cerrar_fase8_002_bloque4.py")}
        exec(compile(SCRIPT, "cerrar_fase8_002_bloque4.py", "exec"), ns)
        return ns
    return cargar


def test_modulo_carga_y_construye_ambos_bootstraps(modulo):
    ns = modulo(False)
    assert ns["SIM"] is False
    assert hashlib.sha256(ns["construir_boot_002"]().encode()).hexdigest() == GEN.BOOT_002_SHA
    ns2 = {"BOOT_ORIGINAL": ns["BOOT_ORIGINAL"], "ADAPTER": ns["ADAPTER"]}
    exec(GEN.BOOT_A + "\n" + GEN.BOOT_B, ns2)
    assert hashlib.sha256(ns2["BOOT"].encode()).hexdigest() == GEN.BOOT_V2_SHA
    assert hashlib.sha256(ns["ADAPTER_002"].encode()).hexdigest() == GEN.ADAPTER_002_SHA
    assert hashlib.sha256(ns["ADAPTER"].encode()).hexdigest() == GEN.ADAPTER_V2_SHA


def test_simulacion_bloquea_toda_escritura(modulo):
    ns = modulo(True)
    assert ns["SIM"] is True
    leidos = []
    ns["_gc_real"] = lambda *a: leidos.append(a) or "{}"
    ns["_api_real"] = lambda m, u, **k: {"ok": True}
    Term = ns["SimulacionTerminada"]
    for args in (("projects", "add-iam-policy-binding", "p"), ("storage", "buckets", "remove-iam-policy-binding", "gs://b"),
                 ("kms", "asymmetric-sign", "--key=k"), ("run", "jobs", "execute", "j"), ("workflows", "deploy", "w"),
                 ("storage", "cp", "a", "b"), ("storage", "rm", "a")):
        with pytest.raises(Term):
            ns["gc"](*args)
    for lectura in (("run", "jobs", "list"), ("workflows", "describe", "w"), ("projects", "get-iam-policy", "p"),
                    ("dataproc", "batches", "list"), ("iam", "roles", "describe", "r"), ("auth", "print-access-token")):
        ns["gc"](*lectura)
    assert len(leidos) == 6
    with pytest.raises(Term):
        ns["api"]("POST", "https://run.googleapis.com/v2/x:setIamPolicy")
    assert ns["api"]("GET", "https://x") == {"ok": True}
    with pytest.raises(Term):
        ns["create"](None, "gs://bvl26-control-7f3a9c/x.json", b"{}")
    ns["confirm"]("texto", "PALABRA")  # no bloquea en simulacion
    ruta = ns["save"]("x.json", {"a": 1})
    assert str(ruta).startswith(str(ns["_SIM_DIR"])) and json.loads(ruta.read_text()) == {"a": 1}


# ------------------------------------------------------------- Quality historica 002 y diagnostico de diferencias

def test_quality_firmada_usa_suplemento_y_bootstrap_002():
    linea = next(l for l in SCRIPT.splitlines() if "quality={'schema_version':'BVL-T22-GOLD-BIGQUERY-QUALITY-v1'" in l)
    assert "'supplement_sha256':sha(ADAPTER_002.encode())" in linea and "'bootstrap_sha256':sha(BOOT_002.encode())" in linea
    assert "sha(ADAPTER.encode())" not in linea and "sha(BOOT.encode())" not in linea


def test_comparaciones_historicas_con_diagnostico_sin_relajar():
    assert "exigir_igual(enc(_h)==enc(_a),_h,_a,'Configuracion BigQuery previa diferente','preflight')" in SCRIPT
    assert "exigir_igual(q==quality,q,quality,'Quality distinta','gold_quality')" in SCRIPT
    assert "exigir_igual(_hs==scope," in SCRIPT and "exigir_igual(_hi==INV," in SCRIPT


def test_diagnostico_rutas_json(modulo, tmp_path):
    ns = modulo(False)
    ns["ROOT"] = tmp_path
    hist = {"params": {"a": 1, "b": [1, 2]}, "context": {"gold_approval_sha256": "aaa", "x": 1}, "configs": {}}
    obs = {"params": {"a": 1, "b": [1, 3]}, "context": {"gold_approval_sha256": "bbb"}, "configs": {"n": 1}}
    difs = ns["diferencias"](hist, obs)
    assert ("$.params.b[1]", 2, 3) in difs and ("$.context.gold_approval_sha256", "aaa", "bbb") in difs
    assert ("$.context.x", 1, "<ausente>") in difs and ("$.configs.n", "<ausente>", 1) in difs
    with pytest.raises(RuntimeError, match="Configuracion BigQuery previa diferente"):
        ns["exigir_igual"](False, hist, obs, "Configuracion BigQuery previa diferente", "preflight")
    detalle = json.loads((tmp_path / "diagnostico_bloque4" / "preflight_diferencias.json").read_text())
    assert {d["ruta"] for d in detalle} == {r for r, _, _ in difs}
    ns["exigir_igual"](True, hist, obs, "no debe fallar", "x")
