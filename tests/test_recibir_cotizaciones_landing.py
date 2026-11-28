"""Pruebas aisladas, sin llamadas reales a Google Cloud."""

import unittest
from unittest.mock import MagicMock

from scripts.ingestion.recibir_cotizaciones_landing import recibir_lote
from test_prevalidar_cotizaciones_lote import base_row, payload


class RecepcionLandingTests(unittest.TestCase):
    def setUp(self):
        self.client = MagicMock()
        self.blob = self.client.bucket.return_value.blob.return_value
        self.blob.generation = 123
        self.params = dict(
            storage_client=self.client,
            bucket_name='bucket-prueba',
            object_name='landing/smv/cotizaciones/lote-001.json',
            allowed_prefix='landing/smv/cotizaciones',
        )
        self.data = payload([base_row()])

    def test_landing_valida_sin_publicacion(self):
        r = recibir_lote(self.data, 'cotizaciones.json', **self.params)
        self.blob.upload_from_string.assert_called_once_with(
            self.data, content_type='application/json', if_generation_match=0
        )
        self.assertEqual(r['estado'], 'LANDING_RECIBIDO_PENDIENTE_BRONZE')
        self.assertEqual(r['generation'], '123')
        self.assertIsNone(r['run_id'])
        self.assertFalse(r['publicacion_bronze'])

    def test_formato_invalido_no_escribe(self):
        with self.assertRaises(ValueError):
            recibir_lote(b'no es json', 'cotizaciones.json', **self.params)
        self.client.bucket.assert_not_called()

    def test_extension_invalida_no_escribe(self):
        with self.assertRaises(ValueError):
            recibir_lote(self.data, 'cotizaciones.exe', **self.params)
        self.client.bucket.assert_not_called()

    def test_ruta_fuera_de_prefijo_no_escribe(self):
        p = {**self.params, 'object_name': 'silver/cotizaciones/lote.json'}
        with self.assertRaises(ValueError):
            recibir_lote(self.data, 'cotizaciones.json', **p)
        self.client.bucket.assert_not_called()

    def test_ruta_con_traversal_no_escribe(self):
        p = {**self.params, 'object_name': 'landing/smv/cotizaciones/../lote.json'}
        with self.assertRaises(ValueError):
            recibir_lote(self.data, 'cotizaciones.json', **p)
        self.client.bucket.assert_not_called()

    def test_sin_generacion_no_confirma_recepcion(self):
        self.blob.generation = None
        with self.assertRaisesRegex(RuntimeError, 'generacion'):
            recibir_lote(self.data, 'cotizaciones.json', **self.params)

    def test_error_gcs_no_se_oculta(self):
        self.blob.upload_from_string.side_effect = RuntimeError('Precondition Failed 412')
        with self.assertRaisesRegex(RuntimeError, '412'):
            recibir_lote(self.data, 'cotizaciones.json', **self.params)


if __name__ == '__main__':
    unittest.main()
