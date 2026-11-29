"""Preparacion incremental local. Sin autorizacion cloud."""

import re
from trazabilidad_carga_historica import huella_documento


def exigir(ok, mensaje):
    if not ok:
        raise ValueError(mensaje)


def preparar_parametros(documento, alcance, contrato_sha256):
    informe = documento["report"]
    transferencia = informe["transfer"]
    datos = transferencia["transfer"]

    exigir(
        huella_documento(informe) == documento["report_sha256"],
        "Informe alterado",
    )

    exigir(
        huella_documento(datos) == transferencia["transfer_sha256"],
        "Transferencia alterada",
    )

    exigir(
        informe["status"] == "LOCAL_STAGING_READY"
        and informe["product"] == "mercado_valor_diario"
        and informe["metrics"] == {
            "affected_keys": 56,
            "deleted": 0,
            "inserted": 56,
            "rows_after_candidate": 83186,
            "rows_before": 83130,
            "unchanged": 83130,
            "updated": 0,
        },
        "Informe incompatible",
    )

    exigir(
        datos["records_count"] == 56
        and datos["columns_count"] == 47
        and datos["roundtrip_verified"] is True
        and datos["batch_id"] == informe["batch_id"]
        and datos["product"] == informe["product"]
        and datos["payload_sha256"] == informe["payload_sha256"]
        and datos["evidence_sha256"] == informe["batch_evidence_sha256"],
        "Transferencia incompatible",
    )

    exigir(
        alcance["batch_id"] == informe["batch_id"]
        and alcance["run_id"] == informe["run_id"],
        "Alcance incompatible",
    )

    parametros = {
        "attempt_id": alcance["attempt_id"],
        "batch_id": informe["batch_id"],
        "run_id": informe["run_id"],
        "execution_scope_sha256": huella_documento(alcance),
        "mercado_expected_rows": 56,
        "mercado_source_version": informe["source_version"],
        "mercado_previous_version": informe["previous_gold_version"],
        "mercado_new_version": informe["candidate_gold_version"],
        "mercado_source_manifest_sha256": informe["source_manifest_sha256"],
        "mercado_gold_contract_sha256": contrato_sha256,
        "mercado_payload_sha256": informe["payload_sha256"],
        "mercado_staging_content_sha256": datos["staging_content_sha256"],
        "mercado_evidence_sha256": informe["batch_evidence_sha256"],
        "mercado_transfer_sha256": transferencia["transfer_sha256"],
    }

    for nombre, valor in parametros.items():
        if nombre.endswith("sha256"):
            exigir(
                isinstance(valor, str)
                and re.fullmatch(r"[0-9a-f]{64}", valor),
                "Huella incompatible: " + nombre,
            )

    return parametros


def configuracion_candidata(parametros, sql):
    from google.cloud import bigquery

    exigir(
        set(re.findall(r"(?<!@)@([A-Za-z_]\w*)", sql))
        == set(parametros),
        "Parametros incompatibles",
    )

    exigir("ASSERT FALSE" in sql, "SQL sin bloqueo")

    return bigquery.QueryJobConfig(
        use_legacy_sql=False,
        use_query_cache=False,
        query_parameters=[
            bigquery.ScalarQueryParameter(
                nombre,
                "INT64" if type(valor) is int else "STRING",
                valor,
            )
            for nombre, valor in sorted(parametros.items())
        ],
    )
