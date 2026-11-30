"""Pruebas del Bloque 6 (reanudacion solo ML) y de la imagen runtime ML corregida, sin GCP.

La verificacion contra el estado real: ops/cierre_ml_bloque6/simular_ml_real.py
(docs/evidencias/cierre_ml_bloque6/simulacion_ml_real.json). La imagen se prueba con
ops/dataproc_ml_runtime/prueba_imports.py y el pipeline ML local dentro del interprete de la imagen.
"""
import ast
import hashlib
import importlib.util
import json
import re
import sys
from pathlib import Path

import pytest

RAIZ = Path(__file__).resolve().parents[1]
DIR = RAIZ / "ops/cierre_ml_bloque6"
B5 = (RAIZ / "ops/cierre_gold_bloque5/reanudar_fase8_002_persistir.py").read_text(encoding="utf-8")
SCRIPT = (DIR / "reanudar_fase8_002_ml.py").read_text(encoding="utf-8")
spec = importlib.util.spec_from_file_location("gen_b6", DIR / "generar_reanudacion_ml.py")
GEN = importlib.util.module_from_spec(spec)
spec.loader.exec_module(GEN)
DIGEST = "sha256:470abdd576ccb0807a237bd487242d79ab496d17bbec9d54242b41755c62a106"
PREVIA = "sha256:f72afefdc2842230b68d569ce31f3499d537993c8bc32035f7ce324e708ad1f2"


def fuente(texto, nombre):
    nodo = next(n for n in ast.parse(texto).body if isinstance(n, ast.FunctionDef) and n.name == nombre)
    return ast.get_source_segment(texto, nodo)


@pytest.fixture
def modulo(monkeypatch):
    def cargar(simular=False):
        monkeypatch.setenv("BVL_F8_SIMULAR", "1" if simular else "0")
        ns = {"__name__": "b6_prueba", "__file__": str(DIR / "reanudar_fase8_002_ml.py")}
        exec(compile(SCRIPT, "reanudar_fase8_002_ml.py", "exec"), ns)
        return ns
    return cargar


# ------------------------------------------------------------- generacion: solo los cambios declarados

def test_regenera_identico_desde_bloque5_fijado():
    assert hashlib.sha256(B5.encode()).hexdigest() == GEN.B5_SHA
    assert GEN.generar() == SCRIPT


def test_helpers_verbatim_del_bloque5():
    for f in ("stagejob", "runjob", "cloud_job", "signed", "create", "grant", "revoke", "retirar_recovery02", "policy_has",
              "permisos_rol", "url_rol", "no_active", "validtimes", "fingerprint", "autorizacion_operativa", "renovar"):
        assert fuente(SCRIPT, f) == fuente(B5, f), f


def test_finish_ml_solo_cambia_imagen_y_solicitud():
    a, b = fuente(B5, "finish_ml"), fuente(SCRIPT, "finish_ml")
    assert b == a.replace(GEN.IMG, GEN.IMG_B6).replace(GEN.NOTA, GEN.NOTA_B6) and a != b
    assert "DP_IMAGE" not in b and b.count("ML_IMAGE") == 2


def test_verificar_checkpoint_solo_cambia_ml_previo_y_vista_full():
    a, b = fuente(B5, "verificar_checkpoint"), fuente(SCRIPT, "verificar_checkpoint")
    assert b == a.replace(GEN.ML_CHECK, GEN.ML_CHECK_B6).replace(GEN.WFX, GEN.WFX_B6)
    assert "params={'view':'FULL'}" in b and "ml_previo_ok()" in b


def test_alcance_solo_falso_positivo_conocido():
    sys.path.insert(0, str(RAIZ / "ops/cierre_gold_bloque4"))
    import analisis_alcance
    assert analisis_alcance.analizar(SCRIPT) <= {("NOMBRE_NO_DEFINIDO", "ml_auth", "new")}


# ------------------------------------------------------------- main: solo ML, sin repetir Gold

def test_main_no_ejecuta_etapas_gold():
    main = fuente(SCRIPT, "main")
    for prohibido in ("stagejob(", "runjob(", "pubstage(", "cloud_job(", "create(", "signed(", "renovar(", "AUTORIZAR_PERSISTIR",
                      "AUTORIZAR_LIBERAR_RESERVA"):
        assert prohibido not in main, prohibido
    assert "need(est['persistir']=='COMPLETA' and est['liberar']=='COMPLETA'" in main


def test_orden_retiro_ml_y_cierre():
    main = fuente(SCRIPT, "main")
    orden = [main.index(w) for w in ("imagen_ml_publicada()", "retirar_sesion(filas)", "EXPIRY=NUEVO", "finish_ml(",
                                     "retirar_recovery02()", "revoke();save('CIERRE_FASE8.json'")]
    assert orden == sorted(orden)
    ml = fuente(SCRIPT, "finish_ml")
    pal = [ml.index(w) for w in ("'FIRMAR_ML_PROCESAR'", "'EJECUTAR_ML_PROCESAR'", "'FIRMAR_ML_PUBLICAR'", "'EJECUTAR_ML_PUBLICAR'")]
    assert pal == sorted(pal)


def test_imagen_ml_es_la_corregida(modulo):
    ns = modulo()
    assert ns["ML_IMAGE"].endswith("/bvl-dataproc-f8/gold-ml-runtime@" + DIGEST) and ns["DP_IMAGE"].endswith(PREVIA)
    assert PREVIA in (RAIZ / "ops/dataproc_ml_runtime/Dockerfile").read_text(encoding="utf-8")


# ------------------------------------------------------------- ml_previo_ok

def entorno_ml(ns, audit=(), au=None, sr=None, gold=(), batch=None):
    f = ns["ML_FALLIDO"]
    au = {f"attempt_id={f}/authorization.json", f"attempt_id={f}/authorization.sig"} if au is None else au
    sr = {f"attempt_id={f}/request.json"} if sr is None else sr
    ns["RUN5"] = ns["RUN5"]
    ns["glist"] = lambda u: list(audit) if "/audit/ml/" in u else [type("B", (), {"name": g}) for g in gold]
    ns["nombres"] = lambda u: au if "/authorizations/ml/" in u else sr
    b = {"state": "FAILED", "stateMessage": "Job failed with message [ModuleNotFoundError: No module named 'numpy'].",
         "runtimeConfig": {"containerImage": ns["DP_IMAGE"]}} if batch is None else batch
    ns["api"] = lambda m, u, **k: b


def test_ml_previo_acepta_solo_el_intento_fallido(modulo):
    ns = modulo()
    entorno_ml(ns)
    ns["ml_previo_ok"]()


@pytest.mark.parametrize("kw,msg", [
    ({"audit": ["x"]}, "auditoria"),
    ({"au": {"attempt_id=otro/authorization.json"}}, "inesperadas"),
    ({"gold": ["ml/staging/run_id=X/a"]}, "staging"),
    ({"batch": {"state": "SUCCEEDED", "stateMessage": "", "runtimeConfig": {"containerImage": "x"}}}, "Batch ML fallido distinto"),
])
def test_ml_previo_rechaza(modulo, kw, msg):
    ns = modulo()
    entorno_ml(ns, **kw)
    with pytest.raises(RuntimeError, match=msg):
        ns["ml_previo_ok"]()


# ------------------------------------------------------------- sesion fallida y retiro de permisos

def sesion(tmp_path, nombre="20261130T085900Z", renovados=None, ml=("MLdataprocworker", "MLTemp", "OrchMLActAs")):
    s = tmp_path / "reanudacion_bloque5" / nombre
    (s / "renovacion").mkdir(parents=True)
    for t in renovados:
        (s / "renovacion" / f"iam_applied_{t}.json").write_text(json.dumps(
            {"kind": "project", "resource": "p", "sa": "s", "role": "r", "condition": f"^@^title=F8Close002{t}@expression=x"}))
    for t in ml:
        (s / f"iam_applied_{t}.json").write_text(json.dumps(
            {"kind": "bucket", "resource": "gs://b", "sa": "m", "role": "r", "condition": f"^@^title=F8Close002{t}@expression=y"}))
    return s


def test_sesion_b5_lee_renovados_y_ml(modulo, tmp_path, monkeypatch):
    ns = modulo()
    ns["ROOT"] = tmp_path
    sesion(tmp_path, renovados=ns["RENOVAR"])
    s, filas = ns["sesion_b5"]()
    assert len(filas) == 9 + 3
    sesion(tmp_path, nombre="otra", renovados=ns["RENOVAR"])
    with pytest.raises(RuntimeError, match="Defina BVL_F8_SESION_B5"):
        ns["sesion_b5"]()
    monkeypatch.setenv("BVL_F8_SESION_B5", "otra")
    assert ns["sesion_b5"]()[0].name == "otra"


def test_sesion_b5_exige_los_9_renovados(modulo, tmp_path):
    ns = modulo()
    ns["ROOT"] = tmp_path
    sesion(tmp_path, renovados=list(ns["RENOVAR"])[:8])
    with pytest.raises(RuntimeError, match="9 permisos renovados"):
        ns["sesion_b5"]()


def test_retirar_sesion_solo_lo_presente_y_verifica(modulo, tmp_path):
    ns = modulo()
    ns["OUT"] = tmp_path
    filas = [{"kind": "bucket", "resource": "gs://b", "sa": "s", "role": "r", "condition": f"^@^title=F8Close002T{i}@expression=x"} for i in range(3)]
    presentes = {filas[0]["condition"], filas[2]["condition"]}
    llamadas = []
    ns["policy_has"] = lambda row: row["condition"] in presentes
    ns["gc"] = lambda *a: (llamadas.append(a), presentes.discard(a[-1].split("=", 1)[1]))
    ns["retirar_sesion"](filas)
    assert len(llamadas) == 2 and all(a[2] == "remove-iam-policy-binding" for a in llamadas)
    assert json.loads((tmp_path / "permisos_sesion_fallida_retirados.json").read_text())["revisados"] == 3


def test_retirar_sesion_en_simulacion_no_toca_iam(modulo):
    ns = modulo(simular=True)
    ns["policy_has"] = lambda row: pytest.fail("no debe leer IAM en simulacion")
    ns["retirar_sesion"]([{"kind": "project", "resource": "p", "sa": "s", "role": "r", "condition": "^@^title=F8Close002X@expression=x"}])


# ------------------------------------------------------------- imagen runtime ML

def test_runtime_ml_fija_numpy_menor_a_2_y_compatible():
    req = (RAIZ / "ops/dataproc_ml_runtime/requirements-ml.txt").read_text(encoding="utf-8")
    pines = dict(re.findall(r"^([a-z]+)==([\d.]+)$", req, re.M))
    assert pines["numpy"].startswith("1.") and pines["pandas"] == "2.2.3" and pines["pyarrow"] == "17.0.0"
    df = (RAIZ / "ops/dataproc_ml_runtime/Dockerfile").read_text(encoding="utf-8")
    assert "pip check" in df and df.strip().endswith("USER spark") and "/opt/f8-venv/bin/pip install" in df
