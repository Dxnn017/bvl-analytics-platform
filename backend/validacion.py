"""Validación previa del JSON de cotizaciones SMV/BVL (contrato `Resultado`).

La decisión la toma la prevalidación oficial F8 de Daniela (`prevalidar_cotizaciones_lote`);
las reglas propias de la app quedan como advertencias. Es una validación de entrada: no genera
run_id oficial ni compara contra Silver; la decisión de Quality ocurre en la orquestación.
"""
from __future__ import annotations

import hashlib
import json
from datetime import datetime
from decimal import Decimal

from scripts.ingestion.prevalidar_cotizaciones_lote import EXPECTED, InvalidBatch, validate_bytes
from scripts.integration.cargas import filas, validar

EXTENSIONES = (".json",)


def _num(v):
    if v in ("", None):
        return None
    return float(Decimal(str(v)))


def _fecha(v):
    if not v:
        return None
    return datetime.strptime(str(v)[:10], "%d/%m/%Y").date().isoformat()


def normalizar(fila: dict) -> dict:
    """Registro SMV → columnas de cotización usadas en Silver/Gold."""
    return dict(nemonico=str(fila["Valor"]).strip(), fecha=_fecha(fila["FechaCotizacion"]),
                descripcion=fila.get("Descripcion"), fecha_anterior=_fecha(fila.get("FechaAnterior")),
                precio_anterior=_num(fila.get("Cierre_Anterior")), precio_cierre=_num(fila.get("Cierre_Actual")),
                precio_apertura=_num(fila.get("Apertura_Actual")), precio_maximo=_num(fila.get("Maxima_Actual")),
                precio_minimo=_num(fila.get("Minima_Actual")), precio_promedio=_num(fila.get("Promedio_Actual")),
                monto_negociado=_num(fila.get("Monto_Negociado")), fecha_registro=_fecha(fila.get("FechaRegistro")))


def registros(contenido: bytes) -> list[dict]:
    """Registros normalizados de un JSON ya validado."""
    return [normalizar(f) for f in filas(contenido.decode("utf-8-sig"), "archivo.json")]


def validar_json(contenido: bytes, nombre: str, limite: int = 25 * 1024 * 1024) -> dict:
    """Informe de validación: `valido`, errores legibles, conteos y vista previa.

    Decide la prevalidación OFICIAL F8 (`scripts.ingestion.prevalidar_cotizaciones_lote`, rama
    pipeline-daniela): formato `Resultado`, columnas, fechas dd/MM/yyyy, claves JSON repetidas,
    conflictos fecha+valor, metadatos BVL y moneda. Las reglas por registro propias de la app
    (`cargas.validar`) se informan como advertencias: nunca rechazan un lote que el contrato acepta.
    """
    sha = hashlib.sha256(contenido).hexdigest()
    base = dict(nombre=nombre, sha256=sha, bytes=len(contenido), estado="RECHAZADO", fuente=None, preflight_id=None)
    vacio = dict(recibidos=0, rechazados=0, duplicados=0, valores=0, advertencias=[], vista_previa=[])
    if not nombre or not nombre.lower().endswith(EXTENSIONES):
        return dict(base, **vacio, valido=False, errores=["Selecciona un archivo .json de cotizaciones SMV/BVL."])
    if len(contenido) > limite:
        return dict(base, **vacio, valido=False, errores=[f"El archivo supera el límite de {limite // (1024 * 1024)} MiB."])
    try:
        oficial = validate_bytes(contenido, filename=nombre)
    except InvalidBatch as exc:
        return dict(base, **vacio, valido=False, errores=[str(exc)])
    propio = validar(contenido, nombre)
    advertencias = [f"Control adicional de la app: {e}" for e in propio["errores"]]
    try:
        normal = registros(contenido)
    except (ValueError, KeyError, TypeError, ArithmeticError):
        normal = []
    valores = len({r["nemonico"] for r in normal}) if normal else propio["valores"]
    return dict(base, valido=True, errores=[], advertencias=advertencias, estado=oficial["estado"],
                fuente=oficial["fuente"], preflight_id=oficial["preflight_id"],
                recibidos=oficial["registros_recibidos"], claves_unicas=oficial["claves_unicas_en_lote"],
                duplicados=oficial["duplicados_identicos_en_lote"], rechazados=0, valores=valores,
                fecha_min=oficial["fecha_min"], fecha_max=oficial["fecha_max"], monedas_bvl=oficial["monedas_bvl"],
                duracion_ms=propio.get("duracion_ms"), vista_previa=normal[:20], campos_requeridos=list(EXPECTED),
                advertencia_contrato=oficial["advertencia"])


def ejemplo_json(nemonicos=("SIM0", "SIM1"), fecha="03/07/2024", anterior="02/07/2024") -> bytes:
    """JSON SMV mínimo válido (para pruebas y para descargar desde la app)."""
    resultado = []
    for i, n in enumerate(nemonicos):
        cierre_ant = 100 + i
        cierre = round(cierre_ant * 1.031, 4)
        resultado.append({"FechaCotizacion": f"{fecha} 00:00:00", "Valor": n, "Descripcion": f"Valor {n}",
                          "FechaAnterior": f"{anterior} 00:00:00", "Cierre_Anterior": cierre_ant,
                          "Cierre_Actual": cierre, "Apertura_Actual": cierre_ant, "Maxima_Actual": cierre * 1.01,
                          "Minima_Actual": cierre_ant * 0.99, "Promedio_Actual": (cierre + cierre_ant) / 2,
                          "Monto_Negociado": 25000 + 100 * i, "FechaRegistro": f"{fecha} 18:00:00"})
    return json.dumps({"Resultado": resultado}, ensure_ascii=False, indent=2).encode("utf-8")
