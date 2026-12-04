"""Definición única de la etiqueta de riesgo, compartida por el pipeline y la web.

El objetivo es el mayor movimiento absoluto de un retorno diario Gold en los
HORIZON días calendario siguientes al corte (ventana (corte, corte + HORIZON]).
Solo se evalúa si el horizonte está completo dentro del snapshot y hay al menos
un retorno observado. Umbrales de trabajo pendientes de validación de negocio.
"""

HORIZON = 5
UMBRAL_MEDIO = 1.0
UMBRAL_ALTO = 2.5
CLASES = ("BAJO", "MEDIO", "ALTO")
ALTO = 2


def clase_movimiento(movimiento):
    """Clase 0/1/2 para un movimiento absoluto en %; None si no hay movimiento."""
    if movimiento is None or movimiento != movimiento:
        return None
    if movimiento >= UMBRAL_ALTO:
        return 2
    if movimiento >= UMBRAL_MEDIO:
        return 1
    return 0
