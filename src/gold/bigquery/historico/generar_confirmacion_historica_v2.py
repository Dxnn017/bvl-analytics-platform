"""Generador historico v2 candidato.

No ejecuta SQL, no instancia clientes cloud
y no concede autorizaciones operativas.
"""

import hashlib
import json
import re

from pathlib import Path

PROJECT = "bvl-analytics-2026"

CONTROL = PROJECT + ".gold_analytics_control"

VERSIONES = f"`{CONTROL}.product_versions_v2`"
HISTORIAL = f"`{CONTROL}.version_history_v2`"
INCREMENTALES = f"`{CONTROL}.incremental_batches_v2`"
AUDITORIA = f"`{CONTROL}.historical_batches_v2`"

PRODUCTOS = {
    "mercado_valor_diario": 83130,
    "actividad_sab_diaria": 21911,
    "empresa_trimestre": 5158,
}

VERSION_GOLD = "v01-gold-v3-20261128t175208z-067ad9ef"

HASHES = {
    "mercado_valor_diario":
        "3e984da7684e08e3d2c825933cb4d7e02"
        "e8f6a1dbadcf367c5749093c380d340",

    "actividad_sab_diaria":
        "f6c520defe557a979306dfcd8da05b97b"
        "e2ac30aeba8271be8adaa53edad0bbe",

    "empresa_trimestre":
        "6cfa9e3cf6ddb78d4ac8a7b97b4d35cb"
        "5b869185ab2ba7ccccb0ea6d5171e705",
}

COLUMNAS = {
    "mercado_valor_diario": 41,
    "actividad_sab_diaria": 41,
    "empresa_trimestre": 58,
}

BLOQUEO = """ASSERT FALSE AS
  'EJECUCION HISTORICA NO AUTORIZADA';
"""

CAMPOS_HASH = (
    "snapshot_sha256",
    "transfer_sha256",
    "reconciliation_sha256",
    "authorization_sha256",
    "execution_scope_sha256",
)


def exigir(condicion, mensaje):
    if not condicion:
        raise ValueError(mensaje)


def identificador(valor):
    exigir(
        isinstance(valor, str)
        and re.fullmatch(
            r"[A-Za-z_][A-Za-z0-9_]*",
            valor
        ) is not None,
        "Identificador incompatible"
    )

    return f"`{valor}`"


def cargar_contratos(raiz):

    contratos = {}

    for producto in PRODUCTOS:

        ruta = (
            Path(raiz)
            / "docs/bigquery"
            / f"{producto}.json"
        )

        contenido = ruta.read_bytes()

        exigir(
            hashlib.sha256(contenido).hexdigest()
            == HASHES[producto],
            "Contrato Gold modificado"
        )

        contrato = json.loads(contenido)

        exigir(
            contrato["product"] == producto,
            "Producto incompatible"
        )

        columnas = [
            c["name"]
            for c in contrato["columns"]
        ]

        exigir(
            len(columnas)
            == len(set(columnas))
            == COLUMNAS[producto],
            "Columnas incompatibles"
        )

        exigir(
            bool(contrato["business_keys"])
            and set(contrato["business_keys"])
            <= set(columnas),
            "Claves incompatibles"
        )

        contratos[producto] = contrato

    return contratos


def generar_auditoria():

    campos_hash = "".join(
        f"  {campo} STRING NOT NULL,\n"
        for campo in CAMPOS_HASH
    )

    return BLOQUEO + f"""
CREATE TABLE IF NOT EXISTS {AUDITORIA} (
  batch_id STRING NOT NULL,
  run_id STRING NOT NULL,
  attempt_id STRING NOT NULL,
  gold_version STRING NOT NULL,
{campos_hash}  status STRING NOT NULL,
  total_rows INT64 NOT NULL,
  total_products INT64 NOT NULL,
  finished_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(finished_at)
CLUSTER BY batch_id;
"""


def generar_confirmacion(contratos, batch_id):

    exigir(
        set(contratos) == set(PRODUCTOS),
        "Conjunto de productos incompleto"
    )

    exigir(
        isinstance(batch_id, str)
        and re.fullmatch(
            r"[A-Za-z0-9_]{1,80}",
            batch_id
        ) is not None,
        "Batch ID incompatible"
    )

    controles_hash = "\n  AND ".join(
        f"COALESCE(REGEXP_CONTAINS(@{campo}, "
        "r'^[0-9a-f]{64}$'), FALSE)"
        for campo in CAMPOS_HASH
    )

    diferencias = "\n      OR ".join(
        f"{campo} IS DISTINCT FROM @{campo}"
        for campo in CAMPOS_HASH
    )

    campos_hash = ", ".join(CAMPOS_HASH)

    parametros_hash = ", ".join(
        f"@{campo}" for campo in CAMPOS_HASH
    )

    productos_sql = ", ".join(
        f"'{p}'" for p in PRODUCTOS
    )

    sql = [
        BLOQUEO,
        f"""
ASSERT @batch_id = '{batch_id}'
  AND @gold_version = '{VERSION_GOLD}'
  AND COALESCE(LENGTH(TRIM(@run_id)) > 0, FALSE)
  AND COALESCE(LENGTH(TRIM(@attempt_id)) > 0, FALSE)
  AND {controles_hash}
AS 'Identidad historica incompatible';

BEGIN
  BEGIN TRANSACTION;

  ASSERT (
    SELECT COUNT(*) <= 1
    FROM {AUDITORIA}
    WHERE batch_id = @batch_id
  ) AS 'Auditoria historica duplicada';

  ASSERT (
    SELECT COUNT(*) = 0
    FROM {AUDITORIA}
    WHERE batch_id = @batch_id
      AND (
        run_id IS DISTINCT FROM @run_id
        OR attempt_id IS DISTINCT FROM @attempt_id
        OR gold_version IS DISTINCT FROM @gold_version
        OR {diferencias}
        OR status IS DISTINCT FROM 'COMPLETED'
        OR total_rows != 110199
        OR total_products != 3
      )
  ) AS 'Replay historico incompatible';

  IF EXISTS (
    SELECT 1 FROM {AUDITORIA}
    WHERE batch_id = @batch_id
  ) THEN
""",
    ]

    for producto in PRODUCTOS:

        sql.append(f"""
    ASSERT (
      SELECT COUNT(*) = 1
      FROM {HISTORIAL}
      WHERE product = '{producto}'
        AND version = @gold_version
    ) AS 'Replay sin historial: {producto}';

    ASSERT (
      SELECT COUNT(*) = 1
      FROM {VERSIONES}
      WHERE product = '{producto}'
    ) AS 'Replay sin registro vigente: {producto}';
""")

    sql.append(f"""
    SELECT 'REPLAY_NOOP' AS resultado,
           0 AS inserted_rows;

  ELSE

    ASSERT (
      SELECT COUNT(*) = 0 FROM {AUDITORIA}
    ) AS 'Carga historica previa existente';

    ASSERT (
      SELECT COUNT(*) = 0 FROM {VERSIONES}
      WHERE product IN ({productos_sql})
    ) AS 'Versiones previamente inicializadas';

    ASSERT (
      SELECT COUNT(*) = 0 FROM {HISTORIAL}
      WHERE product IN ({productos_sql})
    ) AS 'Historial previamente inicializado';

    ASSERT (
      SELECT COUNT(*) = 0 FROM {INCREMENTALES}
      WHERE product IN ({productos_sql})
    ) AS 'Batches incrementales preexistentes';
""")

    for producto, filas in PRODUCTOS.items():

        contrato = contratos[producto]

        nombres = ", ".join(
            identificador(c["name"])
            for c in contrato["columns"]
        )

        claves = [
            identificador(c)
            for c in contrato["business_keys"]
        ]

        claves_sql = ", ".join(claves)

        invalidas = " OR ".join(
            f"{c} IS NULL OR "
            f"TRIM(CAST({c} AS STRING)) = ''"
            for c in claves
        )

        destino = (
            f"`{PROJECT}.gold_analytics."
            f"{producto}`"
        )

        staging = (
            f"`{PROJECT}.gold_analytics_staging."
            f"{producto}_hist_{batch_id}`"
        )

        sql.append(f"""
    ASSERT (
      SELECT COUNT(*) = 0 FROM {destino}
    ) AS 'Destino inicial no vacio: {producto}';

    ASSERT (
      SELECT COUNT(*) = {filas} FROM {staging}
    ) AS 'Conteo staging incompatible: {producto}';

    ASSERT (
      SELECT COUNT(*) = 0
      FROM {staging}
      WHERE {invalidas}
    ) AS 'Claves invalidas: {producto}';

    ASSERT (
      SELECT COUNT(*) = 0
      FROM (
        SELECT {claves_sql}
        FROM {staging}
        GROUP BY {claves_sql}
        HAVING COUNT(*) > 1
      )
    ) AS 'Claves duplicadas: {producto}';

    INSERT INTO {destino} ({nombres})
    SELECT {nombres} FROM {staging};

    ASSERT @@row_count = {filas}
      AS 'Insercion incompleta: {producto}';

    ASSERT (
      SELECT COUNT(*) = {filas} FROM {destino}
    ) AS 'Conteo destino incompatible: {producto}';

    ASSERT (
      SELECT COUNT(*) = 0
      FROM (
        SELECT {nombres} FROM {staging}
        EXCEPT DISTINCT
        SELECT {nombres} FROM {destino}
      )
    ) AS 'Registros faltantes: {producto}';

    ASSERT (
      SELECT COUNT(*) = 0
      FROM (
        SELECT {nombres} FROM {destino}
        EXCEPT DISTINCT
        SELECT {nombres} FROM {staging}
      )
    ) AS 'Registros adicionales: {producto}';

    INSERT INTO {VERSIONES} (
      product, current_version, updated_at
    )
    VALUES (
      '{producto}', @gold_version, CURRENT_TIMESTAMP()
    );

    ASSERT @@row_count = 1
      AS 'Inicializacion de version incompatible';

    INSERT INTO {HISTORIAL} (
      product, version, applied_at
    )
    VALUES (
      '{producto}', @gold_version, CURRENT_TIMESTAMP()
    );

    ASSERT @@row_count = 1
      AS 'Inicializacion de historial incompatible';
""")

    sql.append(f"""
    INSERT INTO {AUDITORIA} (
      batch_id, run_id, attempt_id, gold_version,
      {campos_hash},
      status, total_rows, total_products, finished_at
    )
    VALUES (
      @batch_id, @run_id, @attempt_id, @gold_version,
      {parametros_hash},
      'COMPLETED', 110199, 3, CURRENT_TIMESTAMP()
    );

    ASSERT @@row_count = 1
      AS 'Auditoria historica incompatible';

    SELECT 'HISTORICAL_COMPLETED' AS resultado,
           110199 AS inserted_rows;

  END IF;

  COMMIT TRANSACTION;

EXCEPTION WHEN ERROR THEN
  ROLLBACK TRANSACTION;
  RAISE;
END;
""")

    return "".join(sql)


def exigir_autorizacion_operativa(*args, **kwargs):

    raise PermissionError(
        "CONFIRMACION_HISTORICA_NO_AUTORIZADA"
    )
