"""Puente local Silver -> Gold Mercado -> staging BigQuery.

No publica versiones ni ejecuta operaciones cloud.
"""

from pathlib import Path

from actualizar_mercado_desde_silver import (
    actualizar_mercado_desde_silver,
)

from adaptador_detector_gold import (
    extraer_delta_local,
    validar_snapshot,
)

from preparador_incremental import (
    cargar_contratos_incrementales,
    preparar_batch_incremental,
    validar_identidad,
)

from transferencia_incremental_local import (
    materializar_parquet,
)

from trazabilidad_carga_historica import (
    huella_documento,
    json_canonico,
    validar_sha,
    validar_version,
)

from pyspark import StorageLevel


PRODUCTO = "mercado_valor_diario"


def exigir(condicion, mensaje):

    if not condicion:
        raise ValueError(mensaje)


def preparar_mercado_demo(
    *,
    raiz,
    destino,
    cot_antes,
    cot_nuevas,
    tc_antes,
    tc_nuevo,
    embig_antes,
    embig_nuevo,
    puente_antes,
    puente_nuevo,
    gold_base,
    batch_id,
    run_id,
    source_version,
    previous_gold_version,
    new_gold_version,
    current_gold_version,
    source_manifest_sha256,
    max_rows=100000,
):
    """Prepara un lote candidato a partir de snapshots locales.

    Las versiones y referencias recibidas no se consideran
    acreditadas por Quality ni verificadas remotamente.
    """

    validar_identidad(batch_id)
    validar_identidad(run_id)

    validar_sha(source_manifest_sha256)

    for version in (
        source_version,
        previous_gold_version,
        new_gold_version,
        current_gold_version,
    ):
        validar_version(version)

    exigir(
        previous_gold_version == current_gold_version,
        "Continuidad Gold incompatible"
    )

    exigir(
        previous_gold_version != new_gold_version,
        "Version candidata sin avance"
    )

    exigir(
        type(max_rows) is int
        and 0 < max_rows <= 100000,
        "Limite local incompatible"
    )

    contrato = cargar_contratos_incrementales(
        raiz
    )[PRODUCTO]

    validar_snapshot(
        PRODUCTO,
        gold_base,
        contrato,
    )

    resultado = actualizar_mercado_desde_silver(
        cot_antes,
        cot_nuevas,
        tc_antes,
        tc_nuevo,
        embig_antes,
        embig_nuevo,
        puente_antes,
        puente_nuevo,
        gold_base,
    )

    exigir(
        resultado["publicacion_autorizada"] is False,
        "Resultado Gold fuera del alcance local"
    )

    candidato = resultado["gold_candidato"].persist(
        StorageLevel.MEMORY_AND_DISK
    )

    try:

        anteriores = gold_base.count()

        posteriores = candidato.count()

        delta = extraer_delta_local(
            PRODUCTO,
            gold_base,
            candidato,
            contrato,
            max_rows=max_rows,
        )

        insertados = delta["inserted_keys"]
        modificados = delta["modified_keys"]
        eliminados = delta["deleted_keys"]

        exigir(
            eliminados == 0,
            "Eliminaciones no autorizadas"
        )

        exigir(
            posteriores == anteriores + insertados,
            "Balance de registros incompatible"
        )

        exigir(
            modificados <= anteriores,
            "Conteo de modificaciones incompatible"
        )

        exigir(
            len(delta["rows"])
            == insertados + modificados,
            "Delta incompatible"
        )

        informe = {
            "schema_version": "1.0",
            "product": PRODUCTO,
            "run_id": run_id,
            "batch_id": batch_id,
            "source_version": source_version,
            "source_manifest_sha256":
                source_manifest_sha256,
            "previous_gold_version":
                previous_gold_version,
            "candidate_gold_version":
                new_gold_version,
            "applied_gold_version": None,
            "metrics": {
                "rows_before": anteriores,
                "rows_after_candidate": posteriores,
                "inserted": insertados,
                "updated": modificados,
                "unchanged":
                    anteriores - modificados,
                "deleted": eliminados,
                "affected_keys":
                    resultado["claves_afectadas"].count(),
            },
            "payload_sha256":
                delta["payload_sha256"],
            "source_verified": False,
            "quality_verified": False,
            "cloud_execution": False,
            "bigquery_committed": False,
            "execution_authorized": False,
            "publication_authorized": False,
            "version_advance_authorized": False,
            "visible_as_production": False,
        }

        directorio = (
            Path(destino).resolve() / batch_id
        )

        if delta["status"] == "LOCAL_NO_CHANGES":

            informe.update({
                "status": "LOCAL_NO_CHANGES",
                "staging_created": False,
                "transfer": None,
            })

        else:

            exigir(
                delta["status"]
                == "LOCAL_DELTA_CANDIDATE",
                "Estado delta incompatible"
            )

            paquete = preparar_batch_incremental(
                PRODUCTO,
                delta["rows"],
                contrato,
                batch_id=batch_id,
                run_id=run_id,
                source_version=source_version,
                previous_gold_version=
                    previous_gold_version,
                new_gold_version=new_gold_version,
                current_gold_version=
                    current_gold_version,
                source_manifest_sha256=
                    source_manifest_sha256,
                expected_rows=len(delta["rows"]),
                payload_sha256_declarado=
                    delta["payload_sha256"],
            )

            # Crear un directorio exclusivo por lote.
            # No sobrescribir resultados anteriores.
            directorio.mkdir(
                parents=False,
                exist_ok=False,
            )

            transferencia = materializar_parquet(
                directorio,
                PRODUCTO,
                paquete,
                contrato,
            )

            informe.update({
                "status": "LOCAL_STAGING_READY",
                "staging_created": True,
                "batch_evidence_sha256":
                    paquete["evidence_sha256"],
                "transfer": transferencia,
            })

        if not informe["staging_created"]:

            directorio.mkdir(
                parents=False,
                exist_ok=False,
            )

        respuesta = {
            "report": informe,
            "report_sha256":
                huella_documento(informe),
        }

        with (
            directorio / "resultado_run.json"
        ).open("xb") as archivo:

            contenido = json_canonico(respuesta)

            if isinstance(contenido, str):
                contenido = contenido.encode("utf-8")

            archivo.write(contenido)

        return respuesta

    finally:

        candidato.unpersist()
