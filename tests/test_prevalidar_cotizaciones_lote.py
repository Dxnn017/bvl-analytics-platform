import importlib.util
import json
import unittest
from pathlib import Path

P = Path(__file__).resolve().parents[1] / 'scripts' / 'ingestion' / 'prevalidar_cotizaciones_lote.py'
spec = importlib.util.spec_from_file_location('prevalidar_cotizaciones_lote', P)
validator = importlib.util.module_from_spec(spec)
spec.loader.exec_module(validator)


def base_row(**changes):
    row = {
        'FechaCotizacion': '28/11/2026',
        'Valor': 'TEST1', 'Descripcion': 'Ejemplo de prueba',
        'FechaAnterior': '27/11/2026', 'Cierre_Anterior': '10',
        'Cierre_Actual': '11', 'Apertura_Actual': '10',
        'Maxima_Actual': '12', 'Minima_Actual': '9',
        'Promedio_Actual': '10.5', 'Monto_Negociado': '1000',
        'FechaRegistro': '28/11/2026 18:00:00',
    }
    row.update(changes)
    return row


def payload(rows):
    return json.dumps({'Resultado': rows}, ensure_ascii=False).encode('utf-8')


class PrevalidationTests(unittest.TestCase):
    def test_valido(self):
        data = validator.validate_bytes(payload([base_row()]))
        self.assertEqual(data['estado'], 'PREVALIDADO_NO_INGESTADO')
        self.assertEqual(data['claves_unicas_en_lote'], 1)
        self.assertEqual(data['fecha_min'], '2026-11-28')

    def test_archivo_igual_es_idempotente_en_preflight(self):
        p = payload([base_row()])
        self.assertEqual(validator.validate_bytes(p)['preflight_id'],
                         validator.validate_bytes(p)['preflight_id'])

    def test_duplicado_exacto(self):
        data = validator.validate_bytes(payload([base_row(), base_row()]))
        self.assertEqual(data['duplicados_identicos_en_lote'], 1)

    def test_misma_clave_distinto_contenido_rechazado(self):
        with self.assertRaisesRegex(validator.InvalidBatch, 'conflicto'):
            validator.validate_bytes(payload([base_row(), base_row(Cierre_Actual='12')]))

    def test_falta_columna(self):
        row = base_row()
        del row['Monto_Negociado']
        with self.assertRaisesRegex(validator.InvalidBatch, 'faltan columnas'):
            validator.validate_bytes(payload([row]))

    def test_json_duplicado_rechazado(self):
        with self.assertRaisesRegex(validator.InvalidBatch, 'Clave JSON repetida'):
            validator.validate_bytes(b'{"Resultado":[],"Resultado":[]}')

    def test_json_malformado(self):
        with self.assertRaises(validator.InvalidBatch):
            validator.validate_bytes(b'not-json')

    def test_fecha_invalida(self):
        with self.assertRaisesRegex(validator.InvalidBatch, 'FechaCotizacion'):
            validator.validate_bytes(payload([base_row(FechaCotizacion='99/99/2026')]))

    def test_valor_vacio(self):
        with self.assertRaisesRegex(validator.InvalidBatch, 'Valor'):
            validator.validate_bytes(payload([base_row(Valor=' ')]))

    def test_arreglo_vacio(self):
        with self.assertRaisesRegex(validator.InvalidBatch, 'Resultado vacio'):
            validator.validate_bytes(payload([]))


if __name__ == '__main__':
    unittest.main()
