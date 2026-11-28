import sys
import unittest

from pathlib import Path
from unittest.mock import Mock, patch

from google.api_core.exceptions import NotFound

ROOT = Path.cwd()

sys.path[:0] = [
    str(ROOT / 'src/gold/bigquery/historico'),
    str(ROOT / 'tests/gold/manual'),
    str(ROOT / 'src/gold/incremental'),
]

import ejecutor_historico_candidato as e

from puente_transferencia_reserva import canon

from test_orquestador_historico_local import (
    Tests as ContextoPruebas,
)


class PresentacionTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        ContextoPruebas.setUpClass()

    def setUp(self):

        self.fixture = ContextoPruebas()

        self.fixture.setUp()

        f = self.fixture

        self.product = e.PRODUCTS[0]

        self.raw, self.sig = f.auth('STAGING')

        self.bq = Mock()
        self.gcs = Mock()

        self.remote_job = Mock()

        self.remote_job.to_api_repr.return_value = (
            f.jobs[self.product]
        )

        self.bq.get_job.return_value = self.remote_job

        self.adapter_patch = patch(
            'adaptador_gcs_historico.GCSHistoricoCandidato'
        )

        self.adapter = self.adapter_patch.start().return_value

        self.addCleanup(self.adapter_patch.stop)

        scope = f.context['scope']

        self.adapter.verificar_vigente.return_value = canon({
            'batch_id': scope['batch_id'],
            'run_id': scope['run_id'],
            'attempt_id': scope['attempt_id'],
            'version': scope['gold_version'],
            'service_account': scope['service_account'],
        })

    def run_load(self):

        f = self.fixture

        return e.presentar_o_recuperar_carga(
            self.bq,
            self.gcs,
            f.context,
            f.contracts,
            f.inventory,
            f.token,
            self.product,
            snapshot=f.snapshot,
            authorization=self.raw,
            signature=self.sig,
            quality_key=f.pem,
            trusted_key_sha256=f.pin,
            now=f.now,
        )

    def test_existing_job(self):

        result = self.run_load()

        self.assertEqual(result['action'], 'RECOVERED')

        self.bq.load_table_from_uri.assert_not_called()

    def test_new_job(self):

        self.bq.get_job.side_effect = [
            NotFound('missing'),
            self.remote_job,
        ]

        result = self.run_load()

        self.assertEqual(result['action'], 'SUBMITTED')

        self.bq.load_table_from_uri.assert_called_once()

        args, kwargs = (
            self.bq.load_table_from_uri.call_args
        )

        self.assertEqual(
            kwargs['job_config'].write_disposition,
            'WRITE_EMPTY'
        )

        self.assertEqual(
            kwargs['job_id'],
            result['job_id']
        )

        self.assertIsNone(kwargs['retry'])

        self.assertEqual(
            args[1],
            self.fixture.stage['plans'][self.product]['staging']
        )

    def test_uncertain_submission(self):

        self.bq.get_job.side_effect = NotFound('missing')

        self.bq.load_table_from_uri.side_effect = (
            TimeoutError('uncertain')
        )

        with self.assertRaises(RuntimeError):
            self.run_load()

        self.bq.load_table_from_uri.assert_called_once()

    def test_lookup_failure(self):

        self.bq.get_job.side_effect = TimeoutError()

        with self.assertRaises(TimeoutError):
            self.run_load()

        self.bq.load_table_from_uri.assert_not_called()

    def test_wrong_lock(self):

        self.adapter.verificar_vigente.return_value = (
            b'wrong attempt'
        )

        with self.assertRaises(ValueError):
            self.run_load()

        self.bq.get_job.assert_not_called()

    def test_invalid_signature(self):

        self.sig = b'invalid'

        with self.assertRaises(Exception):
            self.run_load()

        self.bq.get_job.assert_not_called()

    def test_running_job(self):

        self.fixture.jobs[self.product]['status'] = {
            'state': 'RUNNING'
        }

        with self.assertRaises(ValueError):
            self.run_load()

        self.bq.load_table_from_uri.assert_not_called()

    def test_wrong_rows(self):

        self.fixture.jobs[self.product]['statistics'] = {
            'load': {'outputRows': '0'}
        }

        with self.assertRaises(ValueError):
            self.run_load()

    def test_changed_inventory(self):

        self.adapter.verificar_inventario.side_effect = [
            None,
            ValueError('generation changed')
        ]

        with self.assertRaises(ValueError):
            self.run_load()

    def test_real_client_blocked(self):

        self.bq = object()

        with self.assertRaises(ValueError):
            self.run_load()


if __name__ == '__main__':

    suite = unittest.defaultTestLoader.loadTestsFromTestCase(
        PresentacionTests
    )

    result = unittest.TextTestRunner(
        verbosity=2,
        stream=sys.stdout,
    ).run(suite)

    assert result.wasSuccessful()

    assert result.testsRun == 10

    print('PRESENTACION_Y_RECUPERACION: 10/10')
    print('CLIENTES_REALES_HABILITADOS: False')
    print('GCP_EJECUTADO: False')
    print('BIGQUERY_EJECUTADO: False')
