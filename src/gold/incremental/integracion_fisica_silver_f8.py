"""Integracion fisica candidata de seis fuentes Silver.

Materializa snapshots anteriores y vigentes.
No acredita autorizaciones productivas.
No publica ni escribe en servicios cloud.
"""

import hashlib
import json

from pathlib import Path

from materializacion_fisica_silver_f8 import (
    materializar_snapshot,
    escribir_exclusivo,
    exigir,
)

from vinculacion_criptografica_f8 import (
    FUENTES,
    DEPENDENCIAS,
    validar_snapshot_fuente,
)

from trazabilidad_carga_historica import (
    huella_documento,
)


def preparar_fuentes(
    cliente,
    fuentes,
    contratos,
    destino,
    *,
    max_bytes,
    max_rows,
):

    exigir(
        isinstance(fuentes, dict)
        and set(fuentes) == FUENTES,
        "Seis fuentes obligatorias",
    )

    exigir(
        isinstance(contratos, dict)
        and set(contratos) == FUENTES,
        "Contratos Silver incompletos",
    )

    exigir(
        type(max_bytes) is int and max_bytes > 0
        and type(max_rows) is int and max_rows > 0,
        "Limites incompatibles",
    )

    destino = Path(destino)

    exigir(
        destino.is_absolute()
        and destino.parent.is_dir()
        and not destino.exists(),
        "Destino incompatible",
    )

    bytes_totales = 0
    productos_silver = set()

    for nombre in sorted(FUENTES):

        contrato = contratos[nombre]

        exigir(
            set(contrato) == {
                "product",
                "types",
                "keys",
            },
            "Contrato fisico incompatible",
        )

        producto = contrato["product"]

        exigir(
            isinstance(producto, str)
            and bool(producto)
            and producto not in productos_silver,
            "Producto Silver incompatible",
        )

        productos_silver.add(producto)

        fuente = fuentes[nombre]

        exigir(
            set(fuente) == {
                "before",
                "current",
            },
            "Snapshots incompletos",
        )

        for snapshot in fuente.values():

            validar_snapshot_fuente(snapshot)

        anterior = fuente["before"]
        vigente = fuente["current"]

        if (
            anterior["version_id"]
            == vigente["version_id"]
        ):

            exigir(
                anterior == vigente,
                "Version reutilizada con identidad distinta",
            )

        for snapshot in fuente.values():

            bytes_totales += sum(
                x["size_bytes"]
                for x in snapshot["files"]
            )

    exigir(
        bytes_totales <= max_bytes,
        "Limite agregado de bytes excedido",
    )

    destino.mkdir(mode=0o700)

    rutas = {
        "silver_before": {},
        "silver_current": {},
    }

    resultados = {}

    filas_totales = 0

    for nombre in sorted(FUENTES):

        contrato = contratos[nombre]

        raiz = destino / nombre

        raiz.mkdir(mode=0o700)

        resultados[nombre] = {}

        for estado in ("before", "current"):

            snapshot = fuentes[nombre][estado]

            resultado = materializar_snapshot(
                cliente,
                snapshot,
                contrato["product"],
                contrato["types"],
                contrato["keys"],
                raiz / estado,
                max_bytes=max_bytes,
                max_rows=max_rows - filas_totales,
            )

            exigir(
                resultado["physical_integrity_verified"]
                is True
                and resultado["global_keys_verified"]
                is True,
                "Materializacion incompleta",
            )

            exigir(
                resultado["execution_authorized"]
                is False,
                "Autorizacion inesperada",
            )

            filas_totales += resultado["records_count"]

            exigir(
                filas_totales <= max_rows,
                "Limite agregado de filas excedido",
            )

            rutas["silver_" + estado][nombre] = (
                resultado["spark_parquet_path"]
            )

            evidencia = (
                raiz / estado / "materializacion.json"
            )

            resultados[nombre][estado] = {
                "version_id":
                    snapshot["version_id"],
                "snapshot_sha256":
                    huella_documento(snapshot),
                "records_count":
                    resultado["records_count"],
                "files_count":
                    resultado["files_count"],
                "evidence_path":
                    str(evidencia),
                "evidence_sha256":
                    hashlib.sha256(
                        evidencia.read_bytes()
                    ).hexdigest(),
                "spark_parquet_path":
                    resultado["spark_parquet_path"],
            }

    dependencias = {
        producto: huella_documento({
            nombre: fuentes[nombre]
            for nombre in sorted(nombres)
        })
        for producto, nombres in DEPENDENCIAS.items()
    }

    informe = {
        "schema_version":
            "BVL-F8-SILVER-MULTISOURCE-PHYSICAL-v1",
        "sources_count": len(resultados),
        "snapshots_count": sum(
            len(x) for x in resultados.values()
        ),
        "records_count": filas_totales,
        "source_bytes_count": bytes_totales,
        "sources": resultados,
        "silver_sources": fuentes,
        "silver_sources_sha256":
            huella_documento(fuentes),
        "dependencies_sha256": dependencias,
        **rutas,
        "physical_integrity_verified": True,
        "quality_authorization_verified": False,
        "official_source_verified": False,
        "current_registry_verified": False,
        "gold_base_verified": False,
        "execution_authorized": False,
        "publication_authorized": False,
        "automatic_retries": 0,
    }

    escribir_exclusivo(
        destino / "integracion_fisica.json",
        json.dumps(
            informe,
            sort_keys=True,
            indent=2,
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8"),
    )

    return informe


def ejecutar_productivo():

    raise PermissionError(
        "INTEGRACION_FISICA_NO_AUTORIZADA"
    )
