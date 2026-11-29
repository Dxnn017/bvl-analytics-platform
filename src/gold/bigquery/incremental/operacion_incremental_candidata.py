"""Adaptador candidato del ejecutor Gold-BigQuery.

No reemplaza Workflows.
No verifica autorizaciones criptograficas.
No ejecuta BigQuery ni publica Gold.
"""

import argparse
import hashlib
import json
import re

from datetime import date
from pathlib import Path


PRODUCTOS = {
    "mercado_valor_diario",
    "actividad_sab_diaria",
    "empresa_trimestre",
}

FUENTES = {
    "cotizaciones",
    "tipo_cambio",
    "embig",
    "puente_ruc_nemonico",
    "montos_sab",
    "principales_cuentas",
}

CONTEXTO = {
    "run_id",
    "attempt_id",
    "dataset",
    "ingestion_date",
    "quality_authorization_ref",
}

EXTENSION_SHA256 = (
    "e0a99bbdabfbdb6750b32b99f5bc3f2ae"
    "72f63e7af381db62bcbd64e2c02ca99"
)

DOC = Path(
    "docs/bigquery/integracion_workflows_f8"
)

ESTADOS = {
    "SIN_CAMBIOS": "FINALIZAR_SIN_CAMBIOS",
    "STAGING_VALIDADO_NO_PUBLICADO": "ESPERAR_QUALITY",
    "BLOQUEADO_CORRECCIONES": "DETENER",
    "FALLO": "DETENER",
}


def exigir(condicion, mensaje):

    if not condicion:
        raise ValueError(mensaje)


def sha256(datos):

    return hashlib.sha256(datos).hexdigest()


def leer_json(ruta):

    def pares(items):

        resultado = {}

        for clave, valor in items:

            exigir(
                clave not in resultado,
                "Clave JSON duplicada",
            )

            resultado[clave] = valor

        return resultado

    def invalido(valor):

        raise ValueError("JSON no finito: " + valor)

    return json.loads(
        Path(ruta).read_bytes(),
        object_pairs_hook=pares,
        parse_constant=invalido,
    )


def cargar_contrato(repo):

    raiz = Path(repo) / DOC

    ruta = raiz / "interfaz_gold_bigquery_candidata.json"

    exigir(
        sha256(ruta.read_bytes()) == EXTENSION_SHA256,
        "Extension contractual alterada",
    )

    extension = leer_json(ruta)

    central = (
        raiz / "contrato_central/contracts/"
        "contrato_orquestacion_f8.json"
    )

    exigir(
        sha256(central.read_bytes())
        == extension["parent_contract"]["sha256"],
        "Contrato central alterado",
    )

    contrato = leer_json(central)

    exigir(
        contrato["schema_version"]
        == "BVL-F8-ORQUESTACION-CANDIDATO-v1",
        "Version contractual incompatible",
    )

    exigir(
        set(contrato["required_context"]) == CONTEXTO,
        "Contexto central incompatible",
    )

    exigir(
        set(contrato["gold_supported_products"])
        == PRODUCTOS,
        "Productos incompatibles",
    )

    exigir(
        contrato["execution_authorized"] is False
        and contrato["publication_authorized"] is False
        and extension["execution_authorized"] is False
        and extension["publication_authorized"] is False,
        "Guardas contractuales incompatibles",
    )

    exigir(
        type(contrato["automatic_retries"]) is int
        and contrato["automatic_retries"] == 0,
        "Reintentos no autorizados",
    )

    exigir(
        contrato["historical_bigquery_initialization_required"]
        is True,
        "Inicializacion historica obligatoria",
    )

    return contrato


def validar_contexto(contexto, contrato):

    exigir(
        isinstance(contexto, dict)
        and set(contexto) == CONTEXTO,
        "Parametros de contexto incompatibles",
    )

    for nombre in ("run_id", "attempt_id"):

        valor = contexto[nombre]

        exigir(
            isinstance(valor, str)
            and re.fullmatch(
                r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}",
                valor,
            ) is not None,
            "Identificador invalido: " + nombre,
        )

    exigir(
        contexto["dataset"]
        == contrato["initial_scope"]["dataset"],
        "Dataset fuera del alcance inicial",
    )

    fecha = contexto["ingestion_date"]

    exigir(
        isinstance(fecha, str)
        and re.fullmatch(
            r"\d{4}-\d{2}-\d{2}",
            fecha,
        ) is not None,
        "Fecha de ingestion invalida",
    )

    date.fromisoformat(fecha)

    ref = contexto["quality_authorization_ref"]

    exigir(
        isinstance(ref, str)
        and 0 < len(ref) <= 2048
        and ref == ref.strip()
        and not any(ord(c) < 32 for c in ref),
        "Referencia Quality invalida",
    )

    return dict(contexto)


def prevalidar(repo, contexto, estado_silver):

    contrato = cargar_contrato(repo)

    contexto = validar_contexto(
        contexto,
        contrato,
    )

    estado = ESTADOS.get(
        estado_silver,
        "DETENER_ESTADO_DESCONOCIDO",
    )

    return {
        "schema_version":
            "BVL-F8-GOLD-BIGQUERY-INTERFACE-CANDIDATE-v1",
        **contexto,
        "stage": "GOLD_DATAPROC",
        "status": estado,
        "affected_products": [],
        "evidence_refs": [],
        "error_code": (
            "ESTADO_SILVER_DESCONOCIDO"
            if estado_silver not in ESTADOS
            else None
        ),
        "official_source_verified": False,
        "quality_authorization_verified": False,
        "historical_initialization_verified": False,
        "execution_authorized": False,
        "publication_authorized": False,
        "cloud_execution_authorized": False,
        "automatic_retries": 0,
    }


def ruta_local(ruta, raiz):

    exigir(
        isinstance(ruta, str)
        and ruta
        and "://" not in ruta,
        "Solo se admiten rutas locales",
    )

    original = Path(ruta).expanduser()

    exigir(
        original.is_absolute(),
        "Se requiere una ruta absoluta",
    )

    exigir(
        not original.is_symlink(),
        "Ruta simbolica no permitida",
    )

    resuelta = original.resolve(strict=True)

    exigir(
        resuelta.is_relative_to(raiz),
        "Ruta fuera del laboratorio autorizado",
    )

    exigir(
        resuelta.is_dir()
        or resuelta.suffix == ".parquet",
        "Entrada Parquet invalida",
    )

    return str(resuelta)


def preparar_local(repo, contexto, solicitud, destino):

    contrato = cargar_contrato(repo)

    contexto = validar_contexto(
        contexto,
        contrato,
    )

    campos = {
        "mode",
        "local_root",
        "silver_before",
        "silver_current",
        "gold_base",
        "versions",
        "batch_id",
        "max_rows",
    }

    exigir(
        isinstance(solicitud, dict)
        and set(solicitud) == campos,
        "Solicitud local incompatible",
    )

    exigir(
        solicitud["mode"] == "SYNTHETIC_LOCAL_TEST",
        "Solo laboratorio local autorizado",
    )

    raiz = Path(
        solicitud["local_root"]
    ).expanduser().resolve(strict=True)

    laboratorio = (
        Path.home() / "VALIDACION_FASE8_551"
    ).resolve()

    exigir(
        raiz.is_relative_to(laboratorio),
        "Raiz fuera del laboratorio Fase 8",
    )

    destino = Path(destino).expanduser().resolve()

    exigir(
        destino.is_relative_to(laboratorio)
        and not destino.exists(),
        "Destino local incompatible o existente",
    )

    exigir(
        type(solicitud["max_rows"]) is int
        and 1 <= solicitud["max_rows"] <= 100000,
        "Limite de filas invalido",
    )

    exigir(
        isinstance(solicitud["batch_id"], str)
        and re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}",
            solicitud["batch_id"],
        ) is not None,
        "batch_id invalido",
    )

    exigir(
        set(solicitud["silver_before"])
        == set(solicitud["silver_current"])
        == FUENTES,
        "Fuentes Silver incompletas",
    )

    exigir(
        set(solicitud["gold_base"])
        == set(solicitud["versions"])
        == PRODUCTOS,
        "Productos Gold incompletos",
    )

    rutas = {}

    for campo in (
        "silver_before",
        "silver_current",
        "gold_base",
    ):

        rutas[campo] = {
            nombre: ruta_local(ruta, raiz)
            for nombre, ruta
            in solicitud[campo].items()
        }

    from pyspark.sql import SparkSession

    from puente_silver_gold_multiproducto import (
        preparar_desde_silver_local,
    )

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("BVL-F8-Candidato")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    try:

        datos = {
            campo: {
                nombre: spark.read.parquet(ruta)
                for nombre, ruta in valores.items()
            }
            for campo, valores in rutas.items()
        }

        resultado = preparar_desde_silver_local(
            repo,
            destino,
            datos["silver_before"],
            datos["silver_current"],
            datos["gold_base"],
            solicitud["versions"],
            batch_id=solicitud["batch_id"],
            run_id=contexto["run_id"],
            max_rows=solicitud["max_rows"],
        )

        exigir(
            resultado["execution_authorized"] is False
            and resultado["publication_authorized"] is False,
            "Resultado local incompatible",
        )

        evidencia = destino / "resultado_incremental.json"

        exigir(
            evidencia.is_file(),
            "Falta evidencia incremental",
        )

        return {
            "schema_version":
                "BVL-F8-GOLD-BIGQUERY-INTERFACE-CANDIDATE-v1",
            **contexto,
            "stage": "GOLD_DATAPROC",
            "status": "LOCAL_GOLD_BIGQUERY_CANDIDATE",
            "affected_products":
                resultado["productos_afectados"],
            "evidence_refs": [
                {
                    "path": str(evidencia),
                    "sha256": sha256(evidencia.read_bytes()),
                }
            ],
            "error_code": None,
            "official_source_verified": False,
            "quality_authorization_verified": False,
            "historical_initialization_verified": False,
            "execution_authorized": False,
            "publication_authorized": False,
            "cloud_execution_authorized": False,
            "automatic_retries": 0,
        }

    finally:

        spark.stop()


def ejecutar_productivo():

    raise PermissionError(
        "OPERACION_INCREMENTAL_PRODUCTIVA_BLOQUEADA"
    )


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--mode",
        required=True,
        choices=[
            "prevalidar",
            "preparar-local",
        ],
    )

    parser.add_argument(
        "--repo",
        default=".",
    )

    parser.add_argument(
        "--context",
        required=True,
    )

    parser.add_argument(
        "--silver-state",
    )

    parser.add_argument(
        "--local-request",
    )

    parser.add_argument(
        "--output",
    )

    args = parser.parse_args()

    contexto = leer_json(args.context)

    if args.mode == "prevalidar":

        exigir(
            args.silver_state is not None
            and args.local_request is None
            and args.output is None,
            "Parametros de prevalidacion incompatibles",
        )

        resultado = prevalidar(
            args.repo,
            contexto,
            args.silver_state,
        )

    else:

        exigir(
            args.local_request
            and args.output
            and args.silver_state is None,
            "Solicitud y destino locales obligatorios",
        )

        resultado = preparar_local(
            args.repo,
            contexto,
            leer_json(args.local_request),
            args.output,
        )

    print(
        json.dumps(
            resultado,
            indent=2,
            ensure_ascii=False,
            allow_nan=False,
        )
    )


if __name__ == "__main__":
    main()
