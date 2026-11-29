"""Reconciliacion candidata de versiones Gold T22."""

PROJECT = "bvl-analytics-2026"

PRODUCTOS = {
    "mercado_valor_diario": 83186,
    "actividad_sab_diaria": 21911,
    "empresa_trimestre": 5158,
}

VERSION_HISTORICA = (
    "v01-gold-v3-20261128t175208z-067ad9ef"
)


def versiones_esperadas(parametros):
    anterior = parametros["mercado_previous_version"]
    nueva = parametros["mercado_new_version"]

    if anterior != VERSION_HISTORICA:
        raise ValueError("Version historica incompatible")

    if not isinstance(nueva, str) or not nueva or nueva == anterior:
        raise ValueError("Nueva version incompatible")

    return {
        "mercado_valor_diario": nueva,
        "actividad_sab_diaria": anterior,
        "empresa_trimestre": anterior,
    }


def consulta_versiones():
    return """
    SELECT product, current_version
    FROM `bvl-analytics-2026.gold_analytics_control.product_versions_v2`
    WHERE product IN (
        'mercado_valor_diario',
        'actividad_sab_diaria',
        'empresa_trimestre'
    )
    """


def consulta_ledger():
    return """
    SELECT product, batch_id, run_id,
           previous_version, new_version,
           status, received_rows, inserted_rows,
           updated_rows, deleted_rows, unchanged_rows
    FROM `bvl-analytics-2026.gold_analytics_control.incremental_batches_v2`
    WHERE batch_id = @batch_id
    """


def validar_versiones(parametros, filas):
    filas = list(filas)
    esperado = versiones_esperadas(parametros)

    if len(filas) != len(esperado):
        raise ValueError("Registro incompleto o duplicado")

    observado = {
        f["product"]: f["current_version"]
        for f in filas
    }

    if observado != esperado:
        raise ValueError("Versiones incompatibles")

    return observado


def validar_ledger(parametros, filas):
    filas = list(filas)

    esperado = {
        "product": "mercado_valor_diario",
        "batch_id": parametros["batch_id"],
        "run_id": parametros["run_id"],
        "previous_version": parametros["mercado_previous_version"],
        "new_version": parametros["mercado_new_version"],
        "status": "COMPLETED",
        "received_rows": 56,
        "inserted_rows": 56,
        "updated_rows": 0,
        "deleted_rows": 0,
        "unchanged_rows": 0,
    }

    if len(filas) != 1 or dict(filas[0]) != esperado:
        raise ValueError("Ledger incompatible")

    return esperado


def verificar_etiquetas(cliente, parametros):
    esperado = versiones_esperadas(parametros)
    observado = {}

    for producto, version in esperado.items():
        tabla = cliente.get_table(
            f"{PROJECT}.gold_analytics.{producto}",
            retry=None,
            timeout=60,
        )

        etiqueta = (tabla.labels or {}).get("version_gold")

        if etiqueta != version:
            raise ValueError(
                f"Etiqueta version_gold incompatible: {producto}"
            )

        observado[producto] = etiqueta

    return observado
