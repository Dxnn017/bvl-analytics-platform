"""Entrada candidata incremental para integracion Dataproc.

Solo laboratorio local. No publica ni presenta jobs cloud.
"""

import hashlib
import json

from pathlib import Path

import pyarrow.parquet as pq

from vinculacion_criptografica_f8 import (
    construir_alcance,
    parametros_ledger,
    PRODUCTOS,
)

from plan_incremental_vinculado import (
    construir_plan,
    aplicar_producto_local,
)

from preparador_incremental import (
    cargar_contratos_incrementales,
)

from transferencia_incremental_local import (
    esquema_staging,
    fila_logica,
    validar_paquete,
)

from trazabilidad_carga_historica import (
    huella_documento,
)


def exigir(condicion, mensaje):

    if not condicion:
        raise ValueError(mensaje)


def sha(ruta):

    return hashlib.sha256(
        Path(ruta).read_bytes()
    ).hexdigest()


def verificar_transferencias(repo, destino, documento):

    destino = Path(destino).resolve(strict=True)

    reporte = documento["report"]

    exigir(
        documento["report_sha256"]
        == huella_documento(reporte),
        "Reporte alterado",
    )

    exigir(
        set(reporte["products"]) == PRODUCTOS,
        "Productos incompletos",
    )

    contratos = cargar_contratos_incrementales(repo)

    paquetes = {}

    for producto, registro in reporte["products"].items():

        if registro["records_count"] == 0:

            exigir(
                registro["transfer"] is None,
                "Transferencia inesperada",
            )

            continue

        envoltura = registro["transfer"]
        transferencia = envoltura["transfer"]

        exigir(
            envoltura["transfer_sha256"]
            == huella_documento(transferencia),
            "Transferencia alterada",
        )

        evidencia = registro["batch_evidence"]

        exigir(
            huella_documento(evidencia)
            == registro["batch_evidence_sha256"]
            == transferencia["evidence_sha256"],
            "Evidencia no vinculada",
        )

        archivo = (
            destino / transferencia["relative_path"]
        )

        exigir(
            not archivo.is_symlink()
            and archivo.resolve(strict=True)
                .is_relative_to(destino),
            "Ruta de transferencia incompatible",
        )

        exigir(
            archivo.stat().st_size
            == transferencia["size_bytes"]
            and sha(archivo)
            == transferencia["sha256"],
            "Parquet alterado",
        )

        contrato = contratos[producto]

        tabla = pq.ParquetFile(archivo).read()

        exigir(
            tabla.schema.equals(
                esquema_staging(contrato),
                check_metadata=False,
            ),
            "Esquema STAGING incompatible",
        )

        exigir(
            tabla.num_rows
            == registro["records_count"],
            "Conteo incompatible",
        )

        staging = [
            fila_logica(fila, contrato)
            for fila in tabla.to_pylist()
        ]

        metadatos = {
            "delete_authorized",
            "batch_id",
            "payload_sha256",
            "run_id",
            "source_version",
        }

        payload = [
            {
                k: v
                for k, v in fila.items()
                if k not in metadatos
            }
            for fila in staging
        ]

        paquete = {
            "payload": payload,
            "staging": staging,
            "evidence": evidencia,
            "evidence_sha256":
                registro["batch_evidence_sha256"],
        }

        validar_paquete(
            producto,
            paquete,
            contrato,
        )

        paquetes[producto] = paquete

    return paquetes


def preparar_plan(
    repo,
    destino,
    contexto,
    batch_id,
    executor_commit,
    fuentes,
    versiones,
):

    destino = Path(destino)

    documento = json.loads(
        (destino / "resultado_incremental.json")
        .read_bytes()
    )

    alcance = construir_alcance(
        repo,
        contexto,
        batch_id,
        executor_commit,
        fuentes,
        versiones,
    )

    paquetes = verificar_transferencias(
        repo,
        destino,
        documento,
    )

    plan = construir_plan(
        repo,
        alcance,
        documento,
    )

    salida = plan["workflow_output"]

    exigir(
        set(salida["affected_products"])
        == set(paquetes),
        "Productos del plan incompatibles",
    )

    vinculaciones = {
        producto: parametros_ledger(
            alcance,
            paquete["evidence"],
        )
        for producto, paquete in paquetes.items()
    }

    return {
        "scope": alcance,
        "batch_report": documento,
        "packages": paquetes,
        "sql_plan": plan,
        "ledger_bindings": vinculaciones,
        "workflow_output": salida,
        "local_physical_transfer_verified": True,
        "official_source_verified": False,
        "execution_authorized": False,
        "publication_authorized": False,
    }


def aplicar_ledger_local(repo, db, producto, preparado):

    return aplicar_producto_local(
        repo,
        db,
        producto,
        preparado["packages"][producto],
        preparado["scope"],
        preparado["batch_report"],
    )


def ejecutar_productivo(*args, **kwargs):

    raise PermissionError(
        "F8_PRODUCTIVO_NO_AUTORIZADO"
    )
