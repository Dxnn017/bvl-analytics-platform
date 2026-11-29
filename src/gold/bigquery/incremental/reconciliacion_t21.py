"""Reconciliacion candidata T21. Sin ejecucion remota."""

PROJECT = "bvl-analytics-2026"

GOLD = (
    f"{PROJECT}.gold_analytics.mercado_valor_diario"
)

STAGING = (
    f"{PROJECT}.gold_analytics_staging.mercado_valor_diario_delta"
)


def consulta_previa():
    return f"""
WITH delta AS (
    SELECT *
    FROM `{STAGING}`
    WHERE batch_id = @batch_id
)
SELECT
    (SELECT COUNT(*) FROM delta) AS delta_rows,
    (
        SELECT COUNT(*)
        FROM delta
        WHERE nemonico IS NULL OR fecha IS NULL
    ) AS invalid_keys,
    (
        SELECT COUNT(*)
        FROM (
            SELECT nemonico, fecha
            FROM delta
            GROUP BY nemonico, fecha
            HAVING COUNT(*) > 1
        )
    ) AS duplicate_keys,
    (
        SELECT COUNT(*)
        FROM delta
        WHERE operation IS DISTINCT FROM 'UPSERT'
           OR delete_authorized IS DISTINCT FROM FALSE
           OR fuente IS DISTINCT FROM 'BVL'
    ) AS invalid_operations,
    (
        SELECT COUNT(*)
        FROM delta d
        JOIN `{GOLD}` g
          ON d.nemonico = g.nemonico
         AND d.fecha = g.fecha
    ) AS existing_keys,
    (SELECT COUNT(*) FROM `{GOLD}`) AS rows_before
"""


def consulta_posterior(columnas):
    igualdad = " AND ".join(
        f"g.`{c}` IS NOT DISTINCT FROM d.`{c}`"
        for c in columnas
    )

    return f"""
WITH delta AS (
    SELECT *
    FROM `{STAGING}`
    WHERE batch_id = @batch_id
)
SELECT
    (SELECT COUNT(*) FROM `{GOLD}`) AS rows_after,
    (
        SELECT COUNT(*)
        FROM `{GOLD}`
        WHERE fuente = 'BVL'
    ) AS bvl_rows,
    (
        SELECT COUNT(*)
        FROM `{GOLD}`
        WHERE fuente IS NULL
    ) AS historical_null_source_rows,
    (
        SELECT COUNT(*)
        FROM delta d
        WHERE EXISTS (
            SELECT 1
            FROM `{GOLD}` g
            WHERE g.nemonico = d.nemonico
              AND g.fecha = d.fecha
              AND {igualdad}
        )
    ) AS matching_delta_rows,
    (
        SELECT COUNT(*)
        FROM (
            SELECT nemonico, fecha
            FROM `{GOLD}`
            GROUP BY nemonico, fecha
            HAVING COUNT(*) > 1
        )
    ) AS duplicate_keys,
    (
        SELECT COUNT(*)
        FROM `{GOLD}`
        WHERE nemonico IS NULL OR fecha IS NULL
    ) AS invalid_keys
"""


PREVIO = {
    "delta_rows": 56,
    "invalid_keys": 0,
    "duplicate_keys": 0,
    "invalid_operations": 0,
    "existing_keys": 0,
    "rows_before": 83130,
}

POSTERIOR = {
    "rows_after": 83186,
    "bvl_rows": 56,
    "historical_null_source_rows": 83130,
    "matching_delta_rows": 56,
    "duplicate_keys": 0,
    "invalid_keys": 0,
}


def validar(observado, esperado):
    if dict(observado) != esperado:
        raise ValueError(
            "Reconciliacion incompatible: "
            + str(observado)
        )

    return True
