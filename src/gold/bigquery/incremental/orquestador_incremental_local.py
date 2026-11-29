"""Orquestacion incremental local de los productos Gold.

Consume snapshots completos anteriores y candidatos.
No publica versiones ni ejecuta MERGE remoto.
"""

import json

from pathlib import Path

from preparador_carga_historica import (
    PRODUCTOS,
    exigir,
)

from preparador_incremental import (
    cargar_contratos_incrementales,
    preparar_batch_incremental,
    validar_identidad,
)

from adaptador_detector_gold import (
    extraer_delta_local,
)

from transferencia_incremental_local import (
    materializar_parquet,
)

from trazabilidad_carga_historica import (
    validar_sha,
    validar_version,
    huella_documento,
)


def preparar_lote_multiproducto(
    repo,
    destino,
    anteriores,
    vigentes,
    versiones,
    *,
    batch_id,
    run_id,
    max_rows=100000,
):

    productos = tuple(sorted(PRODUCTOS))

    exigir(
        set(anteriores)
        == set(vigentes)
        == set(versiones)
        == set(productos),
        "Snapshots multiproducto incompletos"
    )

    validar_identidad(batch_id)
    validar_identidad(run_id)

    exigir(
        type(max_rows) is int
        and 0 < max_rows <= 100000,
        "Limite incremental incompatible"
    )

    contratos = cargar_contratos_incrementales(
        repo
    )

    # Validar continuidad de versiones.

    for producto in productos:

        version = versiones[producto]

        exigir(
            set(version) == {
                "source_version",
                "previous_gold_version",
                "new_gold_version",
                "current_gold_version",
                "source_manifest_sha256",
            },
            "Metadatos incompatibles"
        )

        for nombre in (
            "source_version",
            "previous_gold_version",
            "new_gold_version",
            "current_gold_version",
        ):

            validar_version(version[nombre])

        validar_sha(
            version["source_manifest_sha256"]
        )

        exigir(
            version["previous_gold_version"]
            == version["current_gold_version"],
            "Continuidad Gold incompatible"
        )

        exigir(
            version["previous_gold_version"]
            != version["new_gold_version"],
            "Version candidata sin avance"
        )

    deltas = {}
    paquetes = {}
    total = 0

    # Detectar cambios antes de materializar.

    for producto in productos:

        delta = extraer_delta_local(
            producto,
            anteriores[producto],
            vigentes[producto],
            contratos[producto],
            max_rows=max_rows,
        )

        exigir(
            delta["deleted_keys"] == 0,
            "DELETE detectado"
        )

        total += len(delta["rows"])

        exigir(
            total <= max_rows,
            "Limite agregado excedido"
        )

        deltas[producto] = delta

    # Preparar UPSERT con contratos vigentes.

    for producto in productos:

        delta = deltas[producto]

        if not delta["rows"]:

            paquetes[producto] = None

            continue

        paquetes[producto] = (
            preparar_batch_incremental(
                producto,
                delta["rows"],
                contratos[producto],
                batch_id=batch_id,
                run_id=run_id,
                **versiones[producto],
                expected_rows=len(
                    delta["rows"]
                ),
                payload_sha256_declarado=(
                    delta["payload_sha256"]
                ),
            )
        )

    # Materializar exclusivamente en local.

    destino = Path(destino).resolve()

    destino.mkdir(
        parents=True,
        exist_ok=False,
        mode=0o700,
    )

    resultados = {}

    for producto in productos:

        delta = deltas[producto]

        paquete = paquetes[producto]

        transferencia = None

        if paquete is not None:

            transferencia = materializar_parquet(
                destino,
                producto,
                paquete,
                contratos[producto],
            )

        resultados[producto] = {
            "status": delta["status"],
            "inserted_keys":
                delta["inserted_keys"],
            "modified_keys":
                delta["modified_keys"],
            "deleted_keys": 0,
            "records_count": len(
                delta["rows"]
            ),
            "payload_sha256":
                delta["payload_sha256"],
            "versions":
                versiones[producto],
            "batch_evidence":
                paquete["evidence"]
                if paquete is not None
                else None,
            "batch_evidence_sha256":
                paquete["evidence_sha256"]
                if paquete is not None
                else None,
            "transfer":
                transferencia,
            "execution_authorized": False,
        }

    informe = {
        "schema_version":
            "BVL-INCREMENTAL-LOCAL-BATCH-v1",
        "status": (
            "LOCAL_STAGING_READY"
            if total
            else "LOCAL_NO_CHANGES"
        ),
        "batch_id": batch_id,
        "run_id": run_id,
        "products": resultados,
        "records_count": total,
        "products_with_changes": sum(
            r["records_count"] > 0
            for r in resultados.values()
        ),
        "deleted_keys": 0,
        "official_source_verified": False,
        "official_version_verified": False,
        "quality_authorization_verified": False,
        "version_advance_authorized": False,
        "production_write_authorized": False,
        "publication_authorized": False,
        "execution_authorized": False,
    }

    documento = {
        "report": informe,
        "report_sha256":
            huella_documento(informe),
    }

    with (
        destino / "resultado_incremental.json"
    ).open("x", encoding="utf-8") as archivo:

        json.dump(
            documento,
            archivo,
            sort_keys=True,
            indent=2,
            ensure_ascii=False,
            allow_nan=False,
        )

        archivo.write("\n")

    return documento
