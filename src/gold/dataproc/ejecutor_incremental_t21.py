"""Procesamiento incremental T21.
No concede permisos ni publica resultados.
"""

from puente_silver_gold_multiproducto import (
    alinear_cotizaciones_t21,
)
from puente_mercado_demo import preparar_mercado_demo
from f8_silver_provenance_v2 import require_gold_consumption

HUELLA_QUALITY = (
    "b19da9a7bc0c801463003ad009223e5"
    "f5421204d5f83396f998d1fc89505439f"
)

def exigir(condicion, mensaje):
    if not condicion:
        raise ValueError(mensaje)


def ejecutar_incremental_t21(
    *,
    cliente,
    contexto,
    registry_raw,
    manifest_raw,
    pem,
    raiz,
    destino,
    silver_antes,
    silver_vigente,
    gold_base,
    versiones,
    batch_id,
    run_id,
):
    acreditacion = require_gold_consumption(
        cliente,
        contexto,
        registry_raw,
        manifest_raw,
        pem,
        trusted_sha=HUELLA_QUALITY,
    )

    exigir(
        acreditacion["mixed"] is True
        and acreditacion["gold_consumption_allowed"] is True,
        "Consumo Silver no autorizado",
    )

    exigir(
        acreditacion["records_count"] == 83186
        and acreditacion["files_count"] == 61
        and acreditacion["rows_by_source"]
        == {"SMV": 83130, "BVL": 56},
        "Alcance T21 incompatible",
    )

    exigir(
        versiones["source_version"]
        == contexto["silver"]["version"],
        "Version Silver incompatible",
    )

    exigir(
        versiones["source_manifest_sha256"]
        == contexto["silver"]["manifest_sha256"],
        "Manifest Silver incompatible",
    )

    cot_antes = alinear_cotizaciones_t21(
        silver_antes["cotizaciones"],
        silver_vigente["cotizaciones"],
    )

    resultado = preparar_mercado_demo(
        raiz=raiz,
        destino=destino,
        cot_antes=cot_antes,
        cot_nuevas=silver_vigente["cotizaciones"],
        tc_antes=silver_antes["tipo_cambio"],
        tc_nuevo=silver_vigente["tipo_cambio"],
        embig_antes=silver_antes["embig"],
        embig_nuevo=silver_vigente["embig"],
        puente_antes=silver_antes["puente_ruc_nemonico"],
        puente_nuevo=silver_vigente["puente_ruc_nemonico"],
        gold_base=gold_base,
        batch_id=batch_id,
        run_id=run_id,
        max_rows=56,
        **versiones,
    )

    informe = resultado["report"]

    exigir(
        informe["metrics"] == {
            "rows_before": 83130,
            "rows_after_candidate": 83186,
            "inserted": 56,
            "updated": 0,
            "unchanged": 83130,
            "deleted": 0,
            "affected_keys": 56,
        },
        "Balance incremental T21 incompatible",
    )

    exigir(
        informe["status"] == "LOCAL_STAGING_READY",
        "Staging incremental no preparado",
    )

    return resultado
