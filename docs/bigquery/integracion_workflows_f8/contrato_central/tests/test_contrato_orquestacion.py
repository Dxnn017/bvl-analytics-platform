import json
import unittest
from pathlib import Path

BASE = Path(__file__).resolve().parents[1]

CONTRACT = json.loads(
    (BASE / "contracts/contrato_orquestacion_f8.json").read_text()
)

def transition(state, quality_verified=False, historical_ready=False):
    # Simulacion local, no constituye autorizacion.
    if state == "SIN_CAMBIOS":
        return "FINALIZAR_SIN_CAMBIOS"

    if state in ("BLOQUEADO_CORRECCIONES", "FALLO"):
        return "DETENER"

    if state != "STAGING_VALIDADO_NO_PUBLICADO":
        return "DETENER_ESTADO_DESCONOCIDO"

    if not quality_verified:
        return "ESPERAR_QUALITY"

    if not historical_ready:
        return "ESPERAR_INICIALIZACION_BIGQUERY"

    return "CANDIDATO_GOLD_NO_EJECUTADO"


class ContractTests(unittest.TestCase):

    def test_01_sin_cambios(self):
        self.assertEqual(
            transition("SIN_CAMBIOS"),
            "FINALIZAR_SIN_CAMBIOS"
        )

    def test_02_staging_sin_quality(self):
        self.assertEqual(
            transition("STAGING_VALIDADO_NO_PUBLICADO"),
            "ESPERAR_QUALITY"
        )

    def test_03_correcciones(self):
        self.assertEqual(
            transition("BLOQUEADO_CORRECCIONES"),
            "DETENER"
        )

    def test_04_fallo(self):
        self.assertEqual(transition("FALLO"), "DETENER")

    def test_05_desconocido(self):
        self.assertEqual(
            transition("INVALIDO"),
            "DETENER_ESTADO_DESCONOCIDO"
        )

    def test_06_historico_pendiente(self):
        self.assertEqual(
            transition("STAGING_VALIDADO_NO_PUBLICADO", True, False),
            "ESPERAR_INICIALIZACION_BIGQUERY"
        )

    def test_07_gold_candidato(self):
        self.assertEqual(
            transition("STAGING_VALIDADO_NO_PUBLICADO", True, True),
            "CANDIDATO_GOLD_NO_EJECUTADO"
        )

    def test_08_ejecucion_bloqueada(self):
        self.assertIs(CONTRACT["execution_authorized"], False)

    def test_09_publicacion_bloqueada(self):
        self.assertIs(CONTRACT["publication_authorized"], False)

    def test_10_sin_reintentos(self):
        self.assertEqual(CONTRACT["automatic_retries"], 0)

    def test_11_quality_obligatoria(self):
        self.assertIs(
            CONTRACT["security"]["signed_quality_required"], True
        )

    def test_12_aplicacion_no_autoriza(self):
        self.assertIs(
            CONTRACT["security"]["application_can_authorize"], False
        )

    def test_13_delete_prohibido(self):
        self.assertIs(CONTRACT["security"]["delete_allowed"], False)

    def test_14_truncate_prohibido(self):
        self.assertIs(
            CONTRACT["security"]["final_truncate_allowed"], False
        )

    def test_15_productos_gold(self):
        self.assertEqual(
            set(CONTRACT["gold_supported_products"]),
            {
                "mercado_valor_diario",
                "actividad_sab_diaria",
                "empresa_trimestre"
            }
        )

if __name__ == "__main__":
    unittest.main(verbosity=2)
