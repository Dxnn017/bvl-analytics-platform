"""Integracion funcional local de la sesion cloud.

Utiliza Parquet materializados y dobles de servicios.
No construye clientes autenticados ni llama a GCP.
"""

import json
import unittest

from collections import defaultdict
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock

from google.api_core.exceptions import NotFound

from sesion_cloud_historica import (
    SesionHistorica,
    GCSHistoricoReal,
    cargar_materializacion,
    BATCH,
)

from control_ejecucion_historica import (
    PROJECT,
    REGION,
    PRODUCTS,
    digest,
    expected_scope,
)

from puente_transferencia_reserva import (
    LOCK,
    canon,
    sha,
    plan_fuentes,
)

from orquestador_historico_local import (
    cargar_contratos_exactos,
    planificar_staging,
)

from ejecutor_historico_candidato import ROWS


DIRECTORIO = (
    Path.home()
    / "VALIDACION_FASE7_550"
    / "bq_hist_20261128_067ad9ef_mRAMsN"
)


class GCSLocal:

    def __init__(self):

        self.objetos = {}
        self.generacion = 0

    def crear(self, uri, datos):

        if uri in self.objetos:
            raise RuntimeError("Objeto existente")

        self.generacion += 1

        ref = {
            "uri": uri,
            "generation": str(self.generacion),
            "size_bytes": len(datos),
            "sha256": sha(datos),
        }

        self.objetos[uri] = (ref, datos)

        return dict(ref)

    def adquirir(
        self, batch_id, run_id, attempt_id, version
    ):

        return self.crear(
            LOCK,
            canon({
                "batch_id": batch_id,
                "run_id": run_id,
                "attempt_id": attempt_id,
                "version": version,
                "service_account":
                    "sa-bvl-bigquery@bvl-analytics-2026.iam.gserviceaccount.com",
            }),
        )

    def crear_transferencia(
        self, ref, datos, batch_id
    ):

        assert batch_id == BATCH
        assert sha(datos) == ref["sha256"]
        assert len(datos) == ref["size_bytes"]

        return self.crear(
            ref["uri"], datos
        )

    def verificar_vigente(self, ref):

        esperado, datos = self.objetos[
            ref["uri"]
        ]

        assert esperado == ref

        return datos

    def verificar_inventario(self, refs):

        for ref in refs:
            self.verificar_vigente(ref)


class Tests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):

        cls.raiz, cls.snapshot, cls.propuestos = (
            cargar_materializacion(DIRECTORIO)
        )

        cls.contratos = cargar_contratos_exactos(
            Path.cwd()
        )

    def setUp(self):

        temporal = TemporaryDirectory()

        self.addCleanup(temporal.cleanup)

        self.s = SesionHistorica.__new__(
            SesionHistorica
        )

        self.s.raiz = self.raiz
        self.s.snapshot = self.snapshot
        self.s.propuestos = self.propuestos
        self.s.contratos = self.contratos

        self.s.scope = expected_scope(
            self.snapshot,
            "a" * 40,
            BATCH,
            "test_funcional",
            "attempt_funcional",
        )

        self.s.contexto = {
            "scope": self.s.scope,
            "scope_sha256": digest(self.s.scope),
            "source_files":
                plan_fuentes(self.snapshot),
            "execution_authorized": False,
        }

        self.s.journal = (
            Path(temporal.name)
            / "operacion"
        )

        # Estas dos validaciones son dobles locales.
        # No sustituyen la autorizacion real.
        self.s.revalidar = Mock()
        self.s.verificar_current = Mock()

        self.s.gcs = GCSLocal()
        self.s.bq = Mock()

        self.jobs = {}
        self.presentaciones = defaultdict(int)

        self.s.bq.get_job.side_effect = (
            self.get_job
        )

        self.s.bq.load_table_from_uri.side_effect = (
            self.load_job
        )

    def get_job(self, jid, **kwargs):

        if jid not in self.jobs:
            raise NotFound("Job inexistente")

        return self.jobs[jid]

    def load_job(
        self,
        uris,
        destino,
        *,
        job_id,
        project,
        location,
        job_config,
        **kwargs,
    ):

        assert project == PROJECT
        assert location == REGION

        assert kwargs["retry"] is None

        self.presentaciones[job_id] += 1

        producto = next(
            p for p in PRODUCTS
            if destino.split(".")[-1].startswith(
                p + "_hist_"
            )
        )

        config = job_config.to_api_repr()

        partes = destino.split(".")

        config["load"]["sourceUris"] = uris

        config["load"]["destinationTable"] = {
            "projectId": partes[0],
            "datasetId": partes[1],
            "tableId": partes[2],
        }

        job = Mock()

        job.to_api_repr.return_value = {
            "jobReference": {
                "projectId": PROJECT,
                "location": REGION,
                "jobId": job_id,
            },
            "configuration": config,
            "status": {
                "state": "DONE",
            },
            "statistics": {
                "load": {
                    "outputRows":
                        str(ROWS[producto]),
                },
            },
        }

        self.jobs[job_id] = job

        return job

    def preparar_transferencia(self):

        resultado = (
            self.s.transferir_nuevo_intento()
        )

        self.assertEqual(
            len(resultado["inventory"]), 9
        )

        return resultado

    def test_01_transferencia_completa(self):

        resultado = self.preparar_transferencia()

        self.assertEqual(
            len(self.s.gcs.objetos), 10
        )

        self.assertEqual(
            len(self.s.verificar_transferencia(
                resultado
            )),
            9,
        )

        self.assertTrue(
            (
                self.s.journal
                / "transferencia_completa.json"
            ).is_file()
        )

    def test_02_no_recrear_reserva(self):

        self.preparar_transferencia()

        with self.assertRaises(FileExistsError):

            self.s.transferir_nuevo_intento()

        self.assertEqual(
            len(self.s.gcs.objetos), 10
        )

    def test_03_tres_cargas(self):

        self.preparar_transferencia()

        resultado = self.s.cargar_productos()

        self.assertEqual(
            set(resultado), set(PRODUCTS)
        )

        self.assertTrue(
            all(
                r["confirmed"] is True
                for r in resultado.values()
            )
        )

        self.assertEqual(
            sum(self.presentaciones.values()),
            3,
        )

    def test_04_recuperacion_sin_duplicar(self):

        self.preparar_transferencia()

        inicial = self.s.cargar_productos()

        recuperado = self.s.cargar_productos()

        for p in PRODUCTS:

            self.assertEqual(
                inicial[p]["job_id"],
                recuperado[p]["job_id"],
            )

            self.assertEqual(
                recuperado[p]["action"],
                "RECOVERED",
            )

        self.assertEqual(
            sum(self.presentaciones.values()),
            3,
        )

    def test_05_resultado_incierto(self):

        self.preparar_transferencia()

        self.s.bq.load_table_from_uri.side_effect = (
            TimeoutError("Respuesta perdida")
        )

        producto = next(iter(PRODUCTS))

        with self.assertRaises(TimeoutError):

            self.s.cargar_producto(producto)

        self.assertEqual(
            self.s.bq.load_table_from_uri.call_count,
            1,
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "JOB_INCIERTO_NO_REPRESENTAR",
        ):

            self.s.cargar_producto(producto)

        self.assertEqual(
            self.s.bq.load_table_from_uri.call_count,
            1,
        )

    def test_06_reserva_ajena(self):

        resultado = self.preparar_transferencia()

        self.s.gcs.objetos.pop(LOCK)

        self.s.gcs.crear(
            LOCK,
            b"reserva-de-otro-intento",
        )

        with self.assertRaises(
            (AssertionError, ValueError)
        ):

            self.s.verificar_transferencia(
                resultado
            )

        self.s.bq.load_table_from_uri.assert_not_called()

    def test_07_inventario_alterado(self):

        resultado = self.preparar_transferencia()

        resultado["inventory"][0]["sha256"] = (
            "0" * 64
        )

        with self.assertRaises(ValueError):

            self.s.verificar_transferencia(
                resultado
            )

    def test_08_liberacion_bloqueada(self):

        adaptador = GCSHistoricoReal.__new__(
            GCSHistoricoReal
        )

        with self.assertRaises(PermissionError):

            adaptador.liberar(
                {},
                jobs_activos=False,
                estado_confirmado=True,
            )

    def test_09_job_fallido(self):

        self.preparar_transferencia()

        producto = next(iter(PRODUCTS))

        resultado = self.s.cargar_producto(
            producto
        )

        job = self.jobs[
            resultado["job_id"]
        ]

        job.to_api_repr.return_value[
            "status"
        ]["errorResult"] = {
            "reason": "invalid",
        }

        with self.assertRaises(ValueError):

            self.s.cargar_producto(
                producto
            )

        self.assertEqual(
            sum(self.presentaciones.values()),
            1,
        )


if __name__ == "__main__":

    resultado = unittest.main(
        verbosity=2,
        exit=False,
    ).result

    assert resultado.wasSuccessful()
    assert resultado.testsRun == 9

    print("CONTROLES_FUNCIONALES_CLOUD: 9/9")
    print("TRANSFERENCIA_SIMULADA_INTEGRADA: True")
    print("RECUPERACION_DETERMINISTA_VALIDADA: True")
    print("REPRESENTACION_INCIERTA_BLOQUEADA: True")
    print("LIBERACION_AUTOMATICA: False")
    print("GCP_EJECUTADO: False")
    print("BIGQUERY_EJECUTADO: False")
