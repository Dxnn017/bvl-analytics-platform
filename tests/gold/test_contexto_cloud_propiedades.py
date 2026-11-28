"""Regresion del contexto cloud Gold, sin credenciales ni llamadas GCP."""
import importlib.util
import json
from pathlib import Path
import sys
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
LAUNCHER = ROOT / "src/gold/dataproc/launcher_correctivo_supervisado.py"
spec = importlib.util.spec_from_file_location("launcher_gold_under_test", LAUNCHER)
launcher = importlib.util.module_from_spec(spec)
spec.loader.exec_module(launcher)

PROJECT = "bvl-analytics-2026"
REGION = "southamerica-west1"
ACCOUNT = "sa-bvl-gold@bvl-analytics-2026.iam.gserviceaccount.com"
BATCH = "bvl-gold-v3-20261128t084211z-51e51813"
NAME = f"projects/{PROJECT}/locations/{REGION}/batches/{BATCH}"
UUID = "43c77077-6db5-499b-957b-50f500daa8ce"
ARGS = ["--execute-supervised", "--batch-id", BATCH]
REQUIRED = {
    "spark.task.maxFailures": "1",
    "spark.stage.maxConsecutiveAttempts": "1",
    "spark.speculation": "false",
    "spark.dynamicAllocation.enabled": "false",
    "spark.driver.cores": "4",
    "spark.executor.cores": "4",
    "spark.executor.instances": "2",
    "spark.sql.session.timeZone": "UTC",
}
# Formato y valores observados en el runtimeConfig del batch FAILED.
# No se afirma que se haya conservado la respuesta HTTP completa.
OBSERVED = {"spark:" + k: v for k, v in REQUIRED.items()}
OBSERVED.update({
    "spark:spark.app.name": NAME,
    "spark:spark.dataproc.autotuning.cohortId": UUID,
    "spark:spark.dataproc.engine": "default",
    "spark:spark.dataproc.lightningEngine.runtime": "default",
    "spark:spark.dataproc.scaling.version": "2",
    "spark:spark.driver.memory": "9600m",
    "spark:spark.dynamicAllocation.executorAllocationRatio": "0.3",
    "spark:spark.executor.memory": "9600m",
})

class ContextTests(unittest.TestCase):
    def invoke(self, props, *, override=None, metadata_account=ACCOUNT):
        batch = {
            "name": NAME, "uuid": UUID, "state": "RUNNING",
            "environmentConfig": {"executionConfig": {"serviceAccount": ACCOUNT}},
            "pysparkBatch": {"args": ARGS},
            "runtimeConfig": {"version": "2.2.91", "properties": props},
        }
        batch.update(override or {})
        calls = []
        credential = object()
        class Session:
            def __init__(self, credentials, max_refresh_attempts):
                assert credentials is credential and max_refresh_attempts == 0
            def __enter__(self): return self
            def __exit__(self, *args): pass
            def get(self, url, timeout):
                calls.append((url, timeout))
                return SimpleNamespace(raise_for_status=lambda: None,
                                       json=lambda: batch)
        modules = {name: ModuleType(name) for name in (
            "google", "google.auth", "google.auth.compute_engine",
            "google.auth.transport", "google.auth.transport.requests",
            "autorizacion_correctiva_quality",
        )}
        for name, module in modules.items():
            if "." in name:
                parent, child = name.rsplit(".", 1)
                setattr(modules[parent], child, module)
        modules["google.auth.compute_engine"].Credentials = lambda **kw: credential
        modules["google.auth.transport.requests"].AuthorizedSession = Session
        auth = modules["autorizacion_correctiva_quality"]
        auth.PROYECTO, auth.REGION, auth.CUENTA = PROJECT, REGION, ACCOUNT
        def metadata(field):
            return {"project/project-id": PROJECT,
                    "instance/service-accounts/default/email": metadata_account}[field]
        with patch.dict(sys.modules, modules), patch.object(launcher, "metadata_google", metadata), patch.object(sys, "argv", ["launcher.py", *ARGS]):
            result = launcher.verificar_contexto_cloud({"batch_id": BATCH})
        self.assertEqual(calls, [("https://dataproc.googleapis.com/v1/" + NAME, 15)])
        self.assertIs(result[0], credential)
        self.assertEqual(result[1]["runtime_properties"], REQUIRED)
        self.assertEqual(result[1]["batch_uuid"], UUID)
        return result

    def test_formato_observado(self): self.invoke(OBSERVED)
    def test_formato_plano(self): self.invoke(REQUIRED)
    def test_formato_mixto(self):
        self.invoke({("spark:" if i % 2 else "") + k: v for i, (k, v) in enumerate(REQUIRED.items())})
    def test_alias_iguales(self): self.invoke({**REQUIRED, **OBSERVED})
    def test_ausente_cada_propiedad(self):
        for key in REQUIRED:
            with self.subTest(key=key):
                props = dict(OBSERVED); del props["spark:" + key]
                with self.assertRaisesRegex(ValueError, "Propiedad batch ausente"):
                    self.invoke(props)
    def test_valor_incorrecto_cada_propiedad(self):
        for key in REQUIRED:
            for prefix in ("", "spark:"):
                with self.subTest(key=key, prefix=prefix):
                    props = {**REQUIRED} if not prefix else dict(OBSERVED)
                    props[prefix + key] = "invalid"
                    with self.assertRaisesRegex(ValueError, "Propiedad batch incompatible"):
                        self.invoke(props)
    def test_conflicto_cada_alias(self):
        for key in REQUIRED:
            with self.subTest(key=key):
                with self.assertRaisesRegex(ValueError, "Propiedad batch ambigua"):
                    self.invoke({**OBSERVED, key: "invalid"})
    def test_tipos_incompatibles(self):
        for val in (None, 1, True, [], {}):
            with self.subTest(val=val):
                with self.assertRaisesRegex(ValueError, "Propiedad batch incompatible"):
                    self.invoke({**OBSERVED, "spark:spark.task.maxFailures": val})
    def test_mapa_incompatible(self):
        for val in (None, [], "text"):
            with self.subTest(val=val):
                with self.assertRaisesRegex(ValueError, "Mapa de propiedades batch incompatible"):
                    self.invoke(val)
    def test_prefijo_duplicado_no_autoriza(self):
        props = dict(OBSERVED); del props["spark:spark.task.maxFailures"]
        props["spark:spark:spark.task.maxFailures"] = "1"
        with self.assertRaisesRegex(ValueError, "Propiedad batch ausente"):
            self.invoke(props)
    def test_batch_no_running(self):
        with self.assertRaisesRegex(ValueError, "Batch autorizado incompatible"):
            self.invoke(OBSERVED, override={"state": "FAILED"})
    def test_cuenta_metadata_incompatible(self):
        with self.assertRaisesRegex(ValueError, "Identidad metadata incompatible"):
            self.invoke(OBSERVED, metadata_account="otro@example.invalid")
    def test_cuenta_batch_incompatible(self):
        with self.assertRaisesRegex(ValueError, "Batch autorizado incompatible"):
            self.invoke(OBSERVED, override={"environmentConfig": {"executionConfig": {"serviceAccount": "otro@example.invalid"}}})
    def test_argumentos_incompatibles(self):
        with self.assertRaisesRegex(ValueError, "Argumentos del batch incompatibles"):
            self.invoke(OBSERVED, override={"pysparkBatch": {"args": []}})

if __name__ == "__main__":
    unittest.main(verbosity=2)
