-- CANDIDATO LOCAL NO AUTORIZADO.
-- No retirar el bloqueo sin acreditacion Quality.
-- No ejecutar directamente en GCP.

ASSERT FALSE AS
  'EJECUCION OPERATIVA NO AUTORIZADA';

-- Producto: actividad_sab_diaria
-- Requiere reserva exclusiva externa por producto.
-- La identidad criptografica debe acreditarse antes
-- de cargar staging. Comparar parametros no verifica
-- por si solo el contenido de los objetos Parquet.
-- Carga historica oficial previa obligatoria.
-- Ejecutar como un script unico, no por fragmentos.

ASSERT (
  @sab_expected_rows IS NOT NULL
  AND @sab_expected_rows > 0
  AND @batch_id IS NOT NULL
  AND TRIM(@batch_id) != ''
  AND @run_id IS NOT NULL
  AND TRIM(@run_id) != ''
  AND @sab_source_version IS NOT NULL
  AND TRIM(@sab_source_version) != ''
  AND @sab_previous_version IS NOT NULL
  AND TRIM(@sab_previous_version) != ''
  AND @sab_new_version IS NOT NULL
  AND TRIM(@sab_new_version) != ''
  AND @sab_previous_version != @sab_new_version
  AND COALESCE(REGEXP_CONTAINS(@sab_source_manifest_sha256, r'^[0-9a-f]{64}$'), FALSE)
  AND COALESCE(REGEXP_CONTAINS(@sab_gold_contract_sha256, r'^[0-9a-f]{64}$'), FALSE)
  AND COALESCE(REGEXP_CONTAINS(@sab_payload_sha256, r'^[0-9a-f]{64}$'), FALSE)
  AND COALESCE(REGEXP_CONTAINS(@sab_staging_content_sha256, r'^[0-9a-f]{64}$'), FALSE)
  AND COALESCE(REGEXP_CONTAINS(@sab_evidence_sha256, r'^[0-9a-f]{64}$'), FALSE)
  AND COALESCE(REGEXP_CONTAINS(@sab_transfer_sha256, r'^[0-9a-f]{64}$'), FALSE)
  AND @sab_gold_contract_sha256 =
      'f6c520defe557a979306dfcd8da05b97be2ac30aeba8271be8adaa53edad0bbe'
) AS 'Identidad candidata incompatible';



-- Producto: mercado_valor_diario
-- Requiere reserva exclusiva externa por producto.
-- La identidad criptografica debe acreditarse antes
-- de cargar staging. Comparar parametros no verifica
-- por si solo el contenido de los objetos Parquet.
-- Carga historica oficial previa obligatoria.
-- Ejecutar como un script unico, no por fragmentos.

ASSERT (
  @mercado_expected_rows IS NOT NULL
  AND @mercado_expected_rows > 0
  AND @batch_id IS NOT NULL
  AND TRIM(@batch_id) != ''
  AND @run_id IS NOT NULL
  AND TRIM(@run_id) != ''
  AND @mercado_source_version IS NOT NULL
  AND TRIM(@mercado_source_version) != ''
  AND @mercado_previous_version IS NOT NULL
  AND TRIM(@mercado_previous_version) != ''
  AND @mercado_new_version IS NOT NULL
  AND TRIM(@mercado_new_version) != ''
  AND @mercado_previous_version != @mercado_new_version
  AND COALESCE(REGEXP_CONTAINS(@mercado_source_manifest_sha256, r'^[0-9a-f]{64}$'), FALSE)
  AND COALESCE(REGEXP_CONTAINS(@mercado_gold_contract_sha256, r'^[0-9a-f]{64}$'), FALSE)
  AND COALESCE(REGEXP_CONTAINS(@mercado_payload_sha256, r'^[0-9a-f]{64}$'), FALSE)
  AND COALESCE(REGEXP_CONTAINS(@mercado_staging_content_sha256, r'^[0-9a-f]{64}$'), FALSE)
  AND COALESCE(REGEXP_CONTAINS(@mercado_evidence_sha256, r'^[0-9a-f]{64}$'), FALSE)
  AND COALESCE(REGEXP_CONTAINS(@mercado_transfer_sha256, r'^[0-9a-f]{64}$'), FALSE)
  AND @mercado_gold_contract_sha256 =
      '3e984da7684e08e3d2c825933cb4d7e02e8f6a1dbadcf367c5749093c380d340'
) AS 'Identidad candidata incompatible';



-- Reserva exclusiva global externa obligatoria.
-- Historico oficial inicializado previamente.
-- Calidad, staging y hashes verificados externamente.
-- No reintentar automaticamente.

ASSERT (
    COALESCE(
        REGEXP_CONTAINS(
            @attempt_id,
            r'^[A-Za-z0-9][A-Za-z0-9_-]{0,79}$'
        ), FALSE
    )
    AND COALESCE(
        REGEXP_CONTAINS(
            @execution_scope_sha256,
            r'^[0-9a-f]{64}$'
        ), FALSE
    )
) AS 'Identidad multiproducto incompatible';

BEGIN

BEGIN TRANSACTION;

ASSERT (
    SELECT COUNT(*) <= 1
    FROM `bvl-analytics-2026.gold_analytics_control.incremental_groups_v3`
    WHERE batch_id = @batch_id
) AS 'Grupo duplicado';

ASSERT (
    SELECT COUNT(*) = 0
    FROM `bvl-analytics-2026.gold_analytics_control.incremental_groups_v3`
    WHERE batch_id = @batch_id
      AND (
        run_id IS DISTINCT FROM @run_id
        OR attempt_id IS DISTINCT FROM @attempt_id
        OR execution_scope_sha256 IS DISTINCT FROM
           @execution_scope_sha256
        OR products_signature IS DISTINCT FROM
           'actividad_sab_diaria,mercado_valor_diario'
        OR status IS DISTINCT FROM 'COMPLETED'
      )
) AS 'Grupo reutilizado con identidad distinta';

ASSERT (
    SELECT COUNT(*) = 0
    FROM `bvl-analytics-2026.gold_analytics_control.incremental_batches_v2`
    WHERE batch_id = @batch_id
      AND product NOT IN ('actividad_sab_diaria', 'mercado_valor_diario')
) AS 'Productos ajenos al grupo';

ASSERT (
    SELECT COUNT(*) = 0
    FROM `bvl-analytics-2026.gold_analytics_control.incremental_attempt_bindings_v3`
    WHERE batch_id = @batch_id
      AND product NOT IN ('actividad_sab_diaria', 'mercado_valor_diario')
) AS 'Intentos ajenos al grupo';

IF EXISTS (
    SELECT 1 FROM `bvl-analytics-2026.gold_analytics_control.incremental_groups_v3`
    WHERE batch_id = @batch_id
) THEN

    ASSERT (
        SELECT COUNT(*) = 2
        FROM `bvl-analytics-2026.gold_analytics_control.incremental_batches_v2`
        WHERE batch_id = @batch_id
    ) AS 'Replay parcial no permitido';

    ASSERT (
        SELECT COUNT(*) = 2
        FROM `bvl-analytics-2026.gold_analytics_control.incremental_attempt_bindings_v3`
        WHERE batch_id = @batch_id
    ) AS 'Replay sin vinculacion completa';

ELSE

    ASSERT (
        SELECT COUNT(*) = 0
        FROM `bvl-analytics-2026.gold_analytics_control.incremental_batches_v2`
        WHERE batch_id = @batch_id
    ) AS 'Lote anterior sin grupo atomico';

    ASSERT (
        SELECT COUNT(*) = 0
        FROM `bvl-analytics-2026.gold_analytics_control.incremental_attempt_bindings_v3`
        WHERE batch_id = @batch_id
    ) AS 'Vinculacion previa sin grupo';

END IF;


  ASSERT (
    SELECT COUNT(*) <= 1
    FROM `bvl-analytics-2026.gold_analytics_control.incremental_batches_v2`
    WHERE product = 'actividad_sab_diaria'
      AND batch_id = @batch_id
  ) AS 'Batch duplicado';

  ASSERT (
    SELECT COUNT(*) = 0
    FROM `bvl-analytics-2026.gold_analytics_control.incremental_batches_v2`
    WHERE product = 'actividad_sab_diaria'
      AND batch_id = @batch_id
      AND (
        run_id IS DISTINCT FROM @run_id
      OR source_version IS DISTINCT FROM @sab_source_version
      OR previous_version IS DISTINCT FROM @sab_previous_version
      OR new_version IS DISTINCT FROM @sab_new_version
      OR source_manifest_sha256 IS DISTINCT FROM @sab_source_manifest_sha256
      OR gold_contract_sha256 IS DISTINCT FROM @sab_gold_contract_sha256
      OR payload_sha256 IS DISTINCT FROM @sab_payload_sha256
      OR staging_content_sha256 IS DISTINCT FROM @sab_staging_content_sha256
      OR evidence_sha256 IS DISTINCT FROM @sab_evidence_sha256
      OR transfer_sha256 IS DISTINCT FROM @sab_transfer_sha256
        OR status IS DISTINCT FROM 'COMPLETED'
        OR received_rows != @sab_expected_rows
        OR updated_rows !=
           business_updates + technical_updates
        OR received_rows !=
           inserted_rows + updated_rows + unchanged_rows
        OR deleted_rows != 0
        OR inserted_rows < 0
        OR business_updates < 0
        OR technical_updates < 0
        OR unchanged_rows < 0
      )
  ) AS 'Identidad o auditoria de replay incompatible';

  IF EXISTS (
    SELECT 1 FROM `bvl-analytics-2026.gold_analytics_control.incremental_batches_v2`
    WHERE product = 'actividad_sab_diaria'
      AND batch_id = @batch_id
  ) THEN

    ASSERT (
      SELECT COUNT(*) = 1
      FROM `bvl-analytics-2026.gold_analytics_control.version_history_v2`
      WHERE product = 'actividad_sab_diaria'
        AND version = @sab_new_version
    ) AS 'Replay sin historial de version';

    SELECT 'REPLAY_NOOP' AS resultado_batch,
           0 AS applied_rows;

  ELSE

    ASSERT (
      SELECT COUNT(*) = 1
      FROM `bvl-analytics-2026.gold_analytics_control.product_versions_v2`
      WHERE product = 'actividad_sab_diaria'
    ) AS 'Registro de version ausente o duplicado';

    ASSERT (
      SELECT COUNT(*) = 1
      FROM `bvl-analytics-2026.gold_analytics_control.product_versions_v2`
      WHERE product = 'actividad_sab_diaria'
        AND current_version = @sab_previous_version
    ) AS 'Continuidad incompatible';

    ASSERT (
      SELECT COUNT(*) = 1
      FROM `bvl-analytics-2026.gold_analytics_control.version_history_v2`
      WHERE product = 'actividad_sab_diaria'
        AND version = @sab_previous_version
    ) AS 'Version anterior sin historial';

    ASSERT (
      SELECT COUNT(*) = 0
      FROM `bvl-analytics-2026.gold_analytics_control.version_history_v2`
      WHERE product = 'actividad_sab_diaria'
        AND version = @sab_new_version
    ) AS 'Version previamente aplicada';

    -- No omitir filas del batch con metadatos distintos.
    ASSERT (
      SELECT COUNT(*) = 0
      FROM `bvl-analytics-2026.gold_analytics_staging.actividad_sab_diaria_delta`
      WHERE batch_id = @batch_id
        AND (
          run_id IS DISTINCT FROM @run_id
          OR source_version IS DISTINCT FROM @sab_source_version
          OR payload_sha256 IS DISTINCT FROM @sab_payload_sha256
          OR operation IS DISTINCT FROM 'UPSERT'
          OR delete_authorized IS DISTINCT FROM FALSE
        )
    ) AS 'Batch incompatible o DELETE bloqueado';

    CREATE TEMP TABLE sab_delta_batch AS
    SELECT *
    FROM `bvl-analytics-2026.gold_analytics_staging.actividad_sab_diaria_delta`
    WHERE batch_id = @batch_id;

    ASSERT (
      SELECT COUNT(*) = @sab_expected_rows
      FROM sab_delta_batch
    ) AS 'Conteo staging incompatible';

    -- Controles originales del producto:
    -- claves, nulos, cobertura y operaciones.

ASSERT (
  SELECT COUNT(*) = 0
  FROM (
    SELECT *
    FROM `bvl-analytics-2026.gold_analytics_staging.actividad_sab_diaria_delta`
    WHERE batch_id = @batch_id
      AND run_id = @run_id
      AND source_version = @sab_source_version
      AND payload_sha256 = @sab_payload_sha256
  )
  WHERE operation NOT IN ('UPSERT', 'DELETE')
     OR operation IS NULL
     OR run_id IS NULL
     OR source_version IS NULL
     OR (operation = 'DELETE'
         AND delete_authorized IS NOT TRUE)
) AS 'Operación inválida o eliminación no autorizada';

ASSERT (
  SELECT COUNT(*) = 0
  FROM (
    SELECT `fecha`, `codigo_sab`
    FROM (
    SELECT *
    FROM `bvl-analytics-2026.gold_analytics_staging.actividad_sab_diaria_delta`
    WHERE batch_id = @batch_id
      AND run_id = @run_id
      AND source_version = @sab_source_version
      AND payload_sha256 = @sab_payload_sha256
  )
    GROUP BY `fecha`, `codigo_sab`
    HAVING COUNT(*) > 1
  )
) AS 'Claves duplicadas en staging';

-- Controles obligatorios antes del MERGE.
ASSERT (
  SELECT COUNT(*) = 0
  FROM (
    SELECT *
    FROM `bvl-analytics-2026.gold_analytics_staging.actividad_sab_diaria_delta`
    WHERE batch_id = @batch_id
      AND run_id = @run_id
      AND source_version = @sab_source_version
      AND payload_sha256 = @sab_payload_sha256
  )
  WHERE `fecha` IS NULL OR TRIM(CAST(`fecha` AS STRING)) = '' OR `codigo_sab` IS NULL OR TRIM(CAST(`codigo_sab` AS STRING)) = ''
) AS 'Claves nulas o vacías en staging';

ASSERT (
  SELECT COUNT(*) = 0
  FROM `bvl-analytics-2026.gold_analytics.actividad_sab_diaria`
  WHERE `fecha` IS NULL OR TRIM(CAST(`fecha` AS STRING)) = '' OR `codigo_sab` IS NULL OR TRIM(CAST(`codigo_sab` AS STRING)) = ''
) AS 'Claves nulas o vacías en destino';

ASSERT (
  SELECT COUNT(*) = 0
  FROM (
    SELECT `fecha`, `codigo_sab`
    FROM `bvl-analytics-2026.gold_analytics.actividad_sab_diaria`
    GROUP BY `fecha`, `codigo_sab`
    HAVING COUNT(*) > 1
  )
) AS 'Claves duplicadas en destino';

-- Bloqueo temporal: DELETE requiere autorización verificable.
ASSERT (
  SELECT COUNT(*) = 0
  FROM (
    SELECT *
    FROM `bvl-analytics-2026.gold_analytics_staging.actividad_sab_diaria_delta`
    WHERE batch_id = @batch_id
      AND run_id = @run_id
      AND source_version = @sab_source_version
      AND payload_sha256 = @sab_payload_sha256
  )
  WHERE operation = 'DELETE'
) AS 'DELETE bloqueado hasta autorización oficial de Quality';

-- Validación de campos obligatorios para UPSERT.
ASSERT (
  SELECT COUNT(*) = 0
  FROM (
    SELECT *
    FROM `bvl-analytics-2026.gold_analytics_staging.actividad_sab_diaria_delta`
    WHERE batch_id = @batch_id
      AND run_id = @run_id
      AND source_version = @sab_source_version
      AND payload_sha256 = @sab_payload_sha256
  )
  WHERE operation = 'UPSERT'
    AND (
      `montos_validos` IS NULL OR
      `total_consistente` IS NULL OR
      `cantidad_sab_diaria` IS NULL OR
       `estado_cobertura` IS NULL OR
       `estado_cobertura` NOT IN
         ('COMPLETA', 'PARCIAL', 'DESCONOCIDA') OR
       `trazabilidad_verificada` IS NULL OR
       `cobertura_completa` IS NULL OR
       `cobertura_completa` IS DISTINCT FROM
         (`estado_cobertura` = 'COMPLETA') OR
       (`registros_elegibles` IS NOT NULL AND
         (`registros_elegibles` < 0 OR
          `registros_elegibles` != `cantidad_sab_diaria`)) OR
       `registros_cuarentena` < 0 OR
       `archivos_excluidos` < 0 OR
       (`estado_cobertura` IN ('COMPLETA', 'PARCIAL')
         AND (
           `trazabilidad_verificada` IS NOT TRUE OR
           NULLIF(TRIM(`version_silver`), '') IS NULL OR
           NULLIF(TRIM(`scope_quality_id`), '') IS NULL OR
           `registros_elegibles` IS NULL OR
           `registros_cuarentena` IS NULL OR
           `archivos_excluidos` IS NULL
         )) OR
       (`estado_cobertura` = 'COMPLETA'
         AND (`registros_cuarentena` != 0 OR
              `archivos_excluidos` != 0)) OR
       (`estado_cobertura` = 'PARCIAL'
         AND `registros_cuarentena` = 0
         AND `archivos_excluidos` = 0)
    )
) AS 'UPSERT rechazado: campos obligatorios nulos';

-- Integridad de identidad del batch.
ASSERT (
  @batch_id IS NOT NULL
  AND TRIM(@batch_id) != ''
  AND @run_id IS NOT NULL
  AND TRIM(@run_id) != ''
  AND @sab_source_version IS NOT NULL
  AND TRIM(@sab_source_version) != ''
  AND @sab_payload_sha256 IS NOT NULL
  AND REGEXP_CONTAINS(@sab_payload_sha256, r'^[0-9a-fA-F]{64}$')
) AS 'ERROR: parametros del batch invalidos';

ASSERT (
  SELECT COUNT(*) > 0
  FROM `bvl-analytics-2026.gold_analytics_staging.actividad_sab_diaria_delta`
  WHERE batch_id = @batch_id
    AND run_id = @run_id
    AND source_version = @sab_source_version
    AND payload_sha256 = @sab_payload_sha256
) AS 'ERROR: batch vacio';

ASSERT (
  SELECT COUNT(*) = 0
  FROM `bvl-analytics-2026.gold_analytics_staging.actividad_sab_diaria_delta`
  WHERE batch_id = @batch_id
    AND (
      run_id IS DISTINCT FROM @run_id
      OR source_version IS DISTINCT FROM @sab_source_version
      OR payload_sha256 IS DISTINCT FROM @sab_payload_sha256
    )
) AS 'ERROR: batch_id con metadatos inconsistentes';




ASSERT (
  SELECT COUNT(*) = 0
  FROM sab_delta_batch
  WHERE `fecha` IS NULL
     OR anio IS DISTINCT FROM
        EXTRACT(YEAR FROM `fecha`)
     OR mes IS DISTINCT FROM
        EXTRACT(MONTH FROM `fecha`)
) AS 'Particiones incompatibles';


    ASSERT (
      SELECT COUNT(*) = 0
      FROM sab_delta_batch
      WHERE `monto_compras` IS DISTINCT FROM TRUNC(`monto_compras`, 2)
     OR `monto_ventas` IS DISTINCT FROM TRUNC(`monto_ventas`, 2)
     OR `monto_total` IS DISTINCT FROM TRUNC(`monto_total`, 2)
     OR IS_NAN(`porcentaje_compras_original`) OR IS_INF(`porcentaje_compras_original`)
     OR IS_NAN(`porcentaje_ventas_original`) OR IS_INF(`porcentaje_ventas_original`)
     OR IS_NAN(`porcentaje_total_original`) OR IS_INF(`porcentaje_total_original`)
     OR `diferencia_monetaria` IS DISTINCT FROM TRUNC(`diferencia_monetaria`, 2)
     OR `saldo_neto` IS DISTINCT FROM TRUNC(`saldo_neto`, 2)
     OR `total_compras_diario` IS DISTINCT FROM TRUNC(`total_compras_diario`, 2)
     OR `total_ventas_diario` IS DISTINCT FROM TRUNC(`total_ventas_diario`, 2)
     OR `total_actividad_diaria` IS DISTINCT FROM TRUNC(`total_actividad_diaria`, 2)
     OR IS_NAN(`participacion_compras_pct`) OR IS_INF(`participacion_compras_pct`)
     OR IS_NAN(`participacion_ventas_pct`) OR IS_INF(`participacion_ventas_pct`)
     OR IS_NAN(`participacion_total_pct`) OR IS_INF(`participacion_total_pct`)
     OR IS_NAN(`diferencia_participacion_compras`) OR IS_INF(`diferencia_participacion_compras`)
     OR IS_NAN(`diferencia_participacion_ventas`) OR IS_INF(`diferencia_participacion_ventas`)
     OR IS_NAN(`diferencia_participacion_total`) OR IS_INF(`diferencia_participacion_total`)
     OR IS_NAN(`aporte_hhi`) OR IS_INF(`aporte_hhi`)
     OR IS_NAN(`hhi_diario`) OR IS_INF(`hhi_diario`)
    ) AS 'Numericos incompatibles';

    -- Clasificacion previa al MERGE.
    CREATE TEMP TABLE sab_metricas_batch AS
    WITH clasificacion AS (
      SELECT CASE
        WHEN T.`fecha` IS NULL
          THEN 'INSERT'
        WHEN (T.`fecha` IS DISTINCT FROM S.`fecha` OR T.`codigo_sab` IS DISTINCT FROM S.`codigo_sab` OR T.`sociedad_agente_bolsa` IS DISTINCT FROM S.`sociedad_agente_bolsa` OR T.`monto_compras` IS DISTINCT FROM S.`monto_compras` OR T.`monto_ventas` IS DISTINCT FROM S.`monto_ventas` OR T.`monto_total` IS DISTINCT FROM S.`monto_total` OR T.`porcentaje_compras_original` IS DISTINCT FROM S.`porcentaje_compras_original` OR T.`porcentaje_ventas_original` IS DISTINCT FROM S.`porcentaje_ventas_original` OR T.`porcentaje_total_original` IS DISTINCT FROM S.`porcentaje_total_original` OR T.`fuente_datos` IS DISTINCT FROM S.`fuente_datos` OR T.`montos_validos` IS DISTINCT FROM S.`montos_validos` OR T.`diferencia_monetaria` IS DISTINCT FROM S.`diferencia_monetaria` OR T.`total_consistente` IS DISTINCT FROM S.`total_consistente` OR T.`saldo_neto` IS DISTINCT FROM S.`saldo_neto` OR T.`total_compras_diario` IS DISTINCT FROM S.`total_compras_diario` OR T.`total_ventas_diario` IS DISTINCT FROM S.`total_ventas_diario` OR T.`total_actividad_diaria` IS DISTINCT FROM S.`total_actividad_diaria` OR T.`cantidad_sab_diaria` IS DISTINCT FROM S.`cantidad_sab_diaria` OR T.`registros_invalidos_diarios` IS DISTINCT FROM S.`registros_invalidos_diarios` OR T.`actividad_diaria_valida` IS DISTINCT FROM S.`actividad_diaria_valida` OR T.`participacion_compras_pct` IS DISTINCT FROM S.`participacion_compras_pct` OR T.`participacion_ventas_pct` IS DISTINCT FROM S.`participacion_ventas_pct` OR T.`participacion_total_pct` IS DISTINCT FROM S.`participacion_total_pct` OR T.`diferencia_participacion_compras` IS DISTINCT FROM S.`diferencia_participacion_compras` OR T.`diferencia_participacion_ventas` IS DISTINCT FROM S.`diferencia_participacion_ventas` OR T.`diferencia_participacion_total` IS DISTINCT FROM S.`diferencia_participacion_total` OR T.`ranking_diario` IS DISTINCT FROM S.`ranking_diario` OR T.`aporte_hhi` IS DISTINCT FROM S.`aporte_hhi` OR T.`hhi_diario` IS DISTINCT FROM S.`hhi_diario` OR T.`anio` IS DISTINCT FROM S.`anio` OR T.`mes` IS DISTINCT FROM S.`mes` OR T.`trimestre` IS DISTINCT FROM S.`trimestre` OR T.`registros_elegibles` IS DISTINCT FROM S.`registros_elegibles` OR T.`registros_cuarentena` IS DISTINCT FROM S.`registros_cuarentena` OR T.`archivos_excluidos` IS DISTINCT FROM S.`archivos_excluidos` OR T.`estado_cobertura` IS DISTINCT FROM S.`estado_cobertura` OR T.`version_silver` IS DISTINCT FROM S.`version_silver` OR T.`scope_quality_id` IS DISTINCT FROM S.`scope_quality_id` OR T.`trazabilidad_verificada` IS DISTINCT FROM S.`trazabilidad_verificada` OR T.`cobertura_completa` IS DISTINCT FROM S.`cobertura_completa`)
          THEN 'UPDATE_BUSINESS'
        WHEN (T.`fecha_ingesta` IS DISTINCT FROM S.`fecha_ingesta`)
          THEN 'UPDATE_TECHNICAL'
        ELSE 'NOOP'
      END AS accion
      FROM sab_delta_batch S
      LEFT JOIN `bvl-analytics-2026.gold_analytics.actividad_sab_diaria` T
        ON T.`fecha` = S.`fecha` AND T.`codigo_sab` = S.`codigo_sab`
    )
    SELECT
      COUNT(*) AS received_rows,
      COUNTIF(accion = 'INSERT') AS inserted_rows,
      COUNTIF(accion IN (
        'UPDATE_BUSINESS',
        'UPDATE_TECHNICAL'
      )) AS updated_rows,
      COUNTIF(accion = 'UPDATE_BUSINESS')
        AS business_updates,
      COUNTIF(accion = 'UPDATE_TECHNICAL')
        AS technical_updates,
      COUNTIF(accion = 'NOOP') AS unchanged_rows,
      CAST(0 AS INT64) AS deleted_rows
    FROM clasificacion;

    ASSERT (
      SELECT
        received_rows = @sab_expected_rows
        AND updated_rows =
            business_updates + technical_updates
        AND received_rows =
            inserted_rows + updated_rows + unchanged_rows
        AND deleted_rows = 0
      FROM sab_metricas_batch
    ) AS 'Metricas incompatibles';

    MERGE `bvl-analytics-2026.gold_analytics.actividad_sab_diaria` T
    USING sab_delta_batch S
      ON T.`fecha` = S.`fecha` AND T.`codigo_sab` = S.`codigo_sab`

    WHEN MATCHED
      AND (T.`fecha` IS DISTINCT FROM S.`fecha` OR T.`codigo_sab` IS DISTINCT FROM S.`codigo_sab` OR T.`sociedad_agente_bolsa` IS DISTINCT FROM S.`sociedad_agente_bolsa` OR T.`monto_compras` IS DISTINCT FROM S.`monto_compras` OR T.`monto_ventas` IS DISTINCT FROM S.`monto_ventas` OR T.`monto_total` IS DISTINCT FROM S.`monto_total` OR T.`porcentaje_compras_original` IS DISTINCT FROM S.`porcentaje_compras_original` OR T.`porcentaje_ventas_original` IS DISTINCT FROM S.`porcentaje_ventas_original` OR T.`porcentaje_total_original` IS DISTINCT FROM S.`porcentaje_total_original` OR T.`fuente_datos` IS DISTINCT FROM S.`fuente_datos` OR T.`fecha_ingesta` IS DISTINCT FROM S.`fecha_ingesta` OR T.`montos_validos` IS DISTINCT FROM S.`montos_validos` OR T.`diferencia_monetaria` IS DISTINCT FROM S.`diferencia_monetaria` OR T.`total_consistente` IS DISTINCT FROM S.`total_consistente` OR T.`saldo_neto` IS DISTINCT FROM S.`saldo_neto` OR T.`total_compras_diario` IS DISTINCT FROM S.`total_compras_diario` OR T.`total_ventas_diario` IS DISTINCT FROM S.`total_ventas_diario` OR T.`total_actividad_diaria` IS DISTINCT FROM S.`total_actividad_diaria` OR T.`cantidad_sab_diaria` IS DISTINCT FROM S.`cantidad_sab_diaria` OR T.`registros_invalidos_diarios` IS DISTINCT FROM S.`registros_invalidos_diarios` OR T.`actividad_diaria_valida` IS DISTINCT FROM S.`actividad_diaria_valida` OR T.`participacion_compras_pct` IS DISTINCT FROM S.`participacion_compras_pct` OR T.`participacion_ventas_pct` IS DISTINCT FROM S.`participacion_ventas_pct` OR T.`participacion_total_pct` IS DISTINCT FROM S.`participacion_total_pct` OR T.`diferencia_participacion_compras` IS DISTINCT FROM S.`diferencia_participacion_compras` OR T.`diferencia_participacion_ventas` IS DISTINCT FROM S.`diferencia_participacion_ventas` OR T.`diferencia_participacion_total` IS DISTINCT FROM S.`diferencia_participacion_total` OR T.`ranking_diario` IS DISTINCT FROM S.`ranking_diario` OR T.`aporte_hhi` IS DISTINCT FROM S.`aporte_hhi` OR T.`hhi_diario` IS DISTINCT FROM S.`hhi_diario` OR T.`anio` IS DISTINCT FROM S.`anio` OR T.`mes` IS DISTINCT FROM S.`mes` OR T.`trimestre` IS DISTINCT FROM S.`trimestre` OR T.`registros_elegibles` IS DISTINCT FROM S.`registros_elegibles` OR T.`registros_cuarentena` IS DISTINCT FROM S.`registros_cuarentena` OR T.`archivos_excluidos` IS DISTINCT FROM S.`archivos_excluidos` OR T.`estado_cobertura` IS DISTINCT FROM S.`estado_cobertura` OR T.`version_silver` IS DISTINCT FROM S.`version_silver` OR T.`scope_quality_id` IS DISTINCT FROM S.`scope_quality_id` OR T.`trazabilidad_verificada` IS DISTINCT FROM S.`trazabilidad_verificada` OR T.`cobertura_completa` IS DISTINCT FROM S.`cobertura_completa`)
    THEN UPDATE SET
      `sociedad_agente_bolsa` = S.`sociedad_agente_bolsa`,
      `monto_compras` = S.`monto_compras`,
      `monto_ventas` = S.`monto_ventas`,
      `monto_total` = S.`monto_total`,
      `porcentaje_compras_original` = S.`porcentaje_compras_original`,
      `porcentaje_ventas_original` = S.`porcentaje_ventas_original`,
      `porcentaje_total_original` = S.`porcentaje_total_original`,
      `fuente_datos` = S.`fuente_datos`,
      `fecha_ingesta` = S.`fecha_ingesta`,
      `montos_validos` = S.`montos_validos`,
      `diferencia_monetaria` = S.`diferencia_monetaria`,
      `total_consistente` = S.`total_consistente`,
      `saldo_neto` = S.`saldo_neto`,
      `total_compras_diario` = S.`total_compras_diario`,
      `total_ventas_diario` = S.`total_ventas_diario`,
      `total_actividad_diaria` = S.`total_actividad_diaria`,
      `cantidad_sab_diaria` = S.`cantidad_sab_diaria`,
      `registros_invalidos_diarios` = S.`registros_invalidos_diarios`,
      `actividad_diaria_valida` = S.`actividad_diaria_valida`,
      `participacion_compras_pct` = S.`participacion_compras_pct`,
      `participacion_ventas_pct` = S.`participacion_ventas_pct`,
      `participacion_total_pct` = S.`participacion_total_pct`,
      `diferencia_participacion_compras` = S.`diferencia_participacion_compras`,
      `diferencia_participacion_ventas` = S.`diferencia_participacion_ventas`,
      `diferencia_participacion_total` = S.`diferencia_participacion_total`,
      `ranking_diario` = S.`ranking_diario`,
      `aporte_hhi` = S.`aporte_hhi`,
      `hhi_diario` = S.`hhi_diario`,
      `anio` = S.`anio`,
      `mes` = S.`mes`,
      `trimestre` = S.`trimestre`,
      `registros_elegibles` = S.`registros_elegibles`,
      `registros_cuarentena` = S.`registros_cuarentena`,
      `archivos_excluidos` = S.`archivos_excluidos`,
      `estado_cobertura` = S.`estado_cobertura`,
      `version_silver` = S.`version_silver`,
      `scope_quality_id` = S.`scope_quality_id`,
      `trazabilidad_verificada` = S.`trazabilidad_verificada`,
      `cobertura_completa` = S.`cobertura_completa`

    WHEN NOT MATCHED
    THEN INSERT (`fecha`, `codigo_sab`, `sociedad_agente_bolsa`, `monto_compras`, `monto_ventas`, `monto_total`, `porcentaje_compras_original`, `porcentaje_ventas_original`, `porcentaje_total_original`, `fuente_datos`, `fecha_ingesta`, `montos_validos`, `diferencia_monetaria`, `total_consistente`, `saldo_neto`, `total_compras_diario`, `total_ventas_diario`, `total_actividad_diaria`, `cantidad_sab_diaria`, `registros_invalidos_diarios`, `actividad_diaria_valida`, `participacion_compras_pct`, `participacion_ventas_pct`, `participacion_total_pct`, `diferencia_participacion_compras`, `diferencia_participacion_ventas`, `diferencia_participacion_total`, `ranking_diario`, `aporte_hhi`, `hhi_diario`, `anio`, `mes`, `trimestre`, `registros_elegibles`, `registros_cuarentena`, `archivos_excluidos`, `estado_cobertura`, `version_silver`, `scope_quality_id`, `trazabilidad_verificada`, `cobertura_completa`)
      VALUES (S.`fecha`, S.`codigo_sab`, S.`sociedad_agente_bolsa`, S.`monto_compras`, S.`monto_ventas`, S.`monto_total`, S.`porcentaje_compras_original`, S.`porcentaje_ventas_original`, S.`porcentaje_total_original`, S.`fuente_datos`, S.`fecha_ingesta`, S.`montos_validos`, S.`diferencia_monetaria`, S.`total_consistente`, S.`saldo_neto`, S.`total_compras_diario`, S.`total_ventas_diario`, S.`total_actividad_diaria`, S.`cantidad_sab_diaria`, S.`registros_invalidos_diarios`, S.`actividad_diaria_valida`, S.`participacion_compras_pct`, S.`participacion_ventas_pct`, S.`participacion_total_pct`, S.`diferencia_participacion_compras`, S.`diferencia_participacion_ventas`, S.`diferencia_participacion_total`, S.`ranking_diario`, S.`aporte_hhi`, S.`hhi_diario`, S.`anio`, S.`mes`, S.`trimestre`, S.`registros_elegibles`, S.`registros_cuarentena`, S.`archivos_excluidos`, S.`estado_cobertura`, S.`version_silver`, S.`scope_quality_id`, S.`trazabilidad_verificada`, S.`cobertura_completa`);

    -- Conciliacion exacta de claves afectadas.
    ASSERT (
      SELECT COUNT(*) = 0
      FROM sab_delta_batch S
      LEFT JOIN `bvl-analytics-2026.gold_analytics.actividad_sab_diaria` T
        ON T.`fecha` = S.`fecha` AND T.`codigo_sab` = S.`codigo_sab`
      WHERE T.`fecha` IS NULL
         OR (T.`fecha` IS DISTINCT FROM S.`fecha` OR T.`codigo_sab` IS DISTINCT FROM S.`codigo_sab` OR T.`sociedad_agente_bolsa` IS DISTINCT FROM S.`sociedad_agente_bolsa` OR T.`monto_compras` IS DISTINCT FROM S.`monto_compras` OR T.`monto_ventas` IS DISTINCT FROM S.`monto_ventas` OR T.`monto_total` IS DISTINCT FROM S.`monto_total` OR T.`porcentaje_compras_original` IS DISTINCT FROM S.`porcentaje_compras_original` OR T.`porcentaje_ventas_original` IS DISTINCT FROM S.`porcentaje_ventas_original` OR T.`porcentaje_total_original` IS DISTINCT FROM S.`porcentaje_total_original` OR T.`fuente_datos` IS DISTINCT FROM S.`fuente_datos` OR T.`fecha_ingesta` IS DISTINCT FROM S.`fecha_ingesta` OR T.`montos_validos` IS DISTINCT FROM S.`montos_validos` OR T.`diferencia_monetaria` IS DISTINCT FROM S.`diferencia_monetaria` OR T.`total_consistente` IS DISTINCT FROM S.`total_consistente` OR T.`saldo_neto` IS DISTINCT FROM S.`saldo_neto` OR T.`total_compras_diario` IS DISTINCT FROM S.`total_compras_diario` OR T.`total_ventas_diario` IS DISTINCT FROM S.`total_ventas_diario` OR T.`total_actividad_diaria` IS DISTINCT FROM S.`total_actividad_diaria` OR T.`cantidad_sab_diaria` IS DISTINCT FROM S.`cantidad_sab_diaria` OR T.`registros_invalidos_diarios` IS DISTINCT FROM S.`registros_invalidos_diarios` OR T.`actividad_diaria_valida` IS DISTINCT FROM S.`actividad_diaria_valida` OR T.`participacion_compras_pct` IS DISTINCT FROM S.`participacion_compras_pct` OR T.`participacion_ventas_pct` IS DISTINCT FROM S.`participacion_ventas_pct` OR T.`participacion_total_pct` IS DISTINCT FROM S.`participacion_total_pct` OR T.`diferencia_participacion_compras` IS DISTINCT FROM S.`diferencia_participacion_compras` OR T.`diferencia_participacion_ventas` IS DISTINCT FROM S.`diferencia_participacion_ventas` OR T.`diferencia_participacion_total` IS DISTINCT FROM S.`diferencia_participacion_total` OR T.`ranking_diario` IS DISTINCT FROM S.`ranking_diario` OR T.`aporte_hhi` IS DISTINCT FROM S.`aporte_hhi` OR T.`hhi_diario` IS DISTINCT FROM S.`hhi_diario` OR T.`anio` IS DISTINCT FROM S.`anio` OR T.`mes` IS DISTINCT FROM S.`mes` OR T.`trimestre` IS DISTINCT FROM S.`trimestre` OR T.`registros_elegibles` IS DISTINCT FROM S.`registros_elegibles` OR T.`registros_cuarentena` IS DISTINCT FROM S.`registros_cuarentena` OR T.`archivos_excluidos` IS DISTINCT FROM S.`archivos_excluidos` OR T.`estado_cobertura` IS DISTINCT FROM S.`estado_cobertura` OR T.`version_silver` IS DISTINCT FROM S.`version_silver` OR T.`scope_quality_id` IS DISTINCT FROM S.`scope_quality_id` OR T.`trazabilidad_verificada` IS DISTINCT FROM S.`trazabilidad_verificada` OR T.`cobertura_completa` IS DISTINCT FROM S.`cobertura_completa`)
    ) AS 'Conciliacion posterior incompatible';

    ASSERT (
      SELECT COUNT(*) = @sab_expected_rows
      FROM sab_delta_batch S
      JOIN `bvl-analytics-2026.gold_analytics.actividad_sab_diaria` T
        ON T.`fecha` = S.`fecha` AND T.`codigo_sab` = S.`codigo_sab`
    ) AS 'Cardinalidad posterior incompatible';

    INSERT INTO `bvl-analytics-2026.gold_analytics_control.incremental_batches_v2` (
      product, batch_id, run_id, source_version,
      previous_version, new_version,
      source_manifest_sha256,
      gold_contract_sha256,
      payload_sha256, staging_content_sha256,
      evidence_sha256, transfer_sha256,
      status, received_rows, inserted_rows,
      updated_rows, business_updates,
      technical_updates, unchanged_rows,
      deleted_rows, finished_at
    )
    SELECT
      'actividad_sab_diaria', @batch_id, @run_id,
      @sab_source_version, @sab_previous_version,
      @sab_new_version, @sab_source_manifest_sha256,
      @sab_gold_contract_sha256,
      @sab_payload_sha256, @sab_staging_content_sha256,
      @sab_evidence_sha256, @sab_transfer_sha256,
      'COMPLETED', received_rows, inserted_rows,
      updated_rows, business_updates,
      technical_updates, unchanged_rows,
      deleted_rows, CURRENT_TIMESTAMP()
    FROM sab_metricas_batch;

    UPDATE `bvl-analytics-2026.gold_analytics_control.product_versions_v2`
    SET current_version = @sab_new_version,
        updated_at = CURRENT_TIMESTAMP()
    WHERE product = 'actividad_sab_diaria'
      AND current_version = @sab_previous_version;

    ASSERT @@row_count = 1
      AS 'Avance de version incompatible';

    INSERT INTO `bvl-analytics-2026.gold_analytics_control.version_history_v2` (
      product, version, applied_at
    )
    VALUES (
      'actividad_sab_diaria', @sab_new_version, CURRENT_TIMESTAMP()
    );

  END IF;



ASSERT (
    SELECT COUNT(*) = 0
    FROM `bvl-analytics-2026.gold_analytics_control.incremental_attempt_bindings_v3`
    WHERE product = 'actividad_sab_diaria'
      AND batch_id = @batch_id
      AND (
        run_id IS DISTINCT FROM @run_id
        OR attempt_id IS DISTINCT FROM @attempt_id
        OR execution_scope_sha256 IS DISTINCT FROM
           @execution_scope_sha256
        OR evidence_sha256 IS DISTINCT FROM
           @sab_evidence_sha256
      )
) AS 'Identidad attempt incompatible';

IF EXISTS (
    SELECT 1 FROM `bvl-analytics-2026.gold_analytics_control.incremental_groups_v3`
    WHERE batch_id = @batch_id
) THEN

    ASSERT (
        SELECT COUNT(*) = 1
        FROM `bvl-analytics-2026.gold_analytics_control.incremental_attempt_bindings_v3`
        WHERE product = 'actividad_sab_diaria'
          AND batch_id = @batch_id
    ) AS 'Replay sin vinculacion attempt';

ELSE

    ASSERT (
        SELECT COUNT(*) = 0
        FROM `bvl-analytics-2026.gold_analytics_control.incremental_attempt_bindings_v3`
        WHERE product = 'actividad_sab_diaria'
          AND batch_id = @batch_id
    ) AS 'Vinculacion anterior incompatible';

    INSERT INTO `bvl-analytics-2026.gold_analytics_control.incremental_attempt_bindings_v3` (
        product, batch_id, run_id, attempt_id,
        execution_scope_sha256,
        evidence_sha256, finished_at
    )
    VALUES (
        'actividad_sab_diaria', @batch_id, @run_id, @attempt_id,
        @execution_scope_sha256,
        @sab_evidence_sha256,
        CURRENT_TIMESTAMP()
    );

END IF;



  ASSERT (
    SELECT COUNT(*) <= 1
    FROM `bvl-analytics-2026.gold_analytics_control.incremental_batches_v2`
    WHERE product = 'mercado_valor_diario'
      AND batch_id = @batch_id
  ) AS 'Batch duplicado';

  ASSERT (
    SELECT COUNT(*) = 0
    FROM `bvl-analytics-2026.gold_analytics_control.incremental_batches_v2`
    WHERE product = 'mercado_valor_diario'
      AND batch_id = @batch_id
      AND (
        run_id IS DISTINCT FROM @run_id
      OR source_version IS DISTINCT FROM @mercado_source_version
      OR previous_version IS DISTINCT FROM @mercado_previous_version
      OR new_version IS DISTINCT FROM @mercado_new_version
      OR source_manifest_sha256 IS DISTINCT FROM @mercado_source_manifest_sha256
      OR gold_contract_sha256 IS DISTINCT FROM @mercado_gold_contract_sha256
      OR payload_sha256 IS DISTINCT FROM @mercado_payload_sha256
      OR staging_content_sha256 IS DISTINCT FROM @mercado_staging_content_sha256
      OR evidence_sha256 IS DISTINCT FROM @mercado_evidence_sha256
      OR transfer_sha256 IS DISTINCT FROM @mercado_transfer_sha256
        OR status IS DISTINCT FROM 'COMPLETED'
        OR received_rows != @mercado_expected_rows
        OR updated_rows !=
           business_updates + technical_updates
        OR received_rows !=
           inserted_rows + updated_rows + unchanged_rows
        OR deleted_rows != 0
        OR inserted_rows < 0
        OR business_updates < 0
        OR technical_updates < 0
        OR unchanged_rows < 0
      )
  ) AS 'Identidad o auditoria de replay incompatible';

  IF EXISTS (
    SELECT 1 FROM `bvl-analytics-2026.gold_analytics_control.incremental_batches_v2`
    WHERE product = 'mercado_valor_diario'
      AND batch_id = @batch_id
  ) THEN

    ASSERT (
      SELECT COUNT(*) = 1
      FROM `bvl-analytics-2026.gold_analytics_control.version_history_v2`
      WHERE product = 'mercado_valor_diario'
        AND version = @mercado_new_version
    ) AS 'Replay sin historial de version';

    SELECT 'REPLAY_NOOP' AS resultado_batch,
           0 AS applied_rows;

  ELSE

    ASSERT (
      SELECT COUNT(*) = 1
      FROM `bvl-analytics-2026.gold_analytics_control.product_versions_v2`
      WHERE product = 'mercado_valor_diario'
    ) AS 'Registro de version ausente o duplicado';

    ASSERT (
      SELECT COUNT(*) = 1
      FROM `bvl-analytics-2026.gold_analytics_control.product_versions_v2`
      WHERE product = 'mercado_valor_diario'
        AND current_version = @mercado_previous_version
    ) AS 'Continuidad incompatible';

    ASSERT (
      SELECT COUNT(*) = 1
      FROM `bvl-analytics-2026.gold_analytics_control.version_history_v2`
      WHERE product = 'mercado_valor_diario'
        AND version = @mercado_previous_version
    ) AS 'Version anterior sin historial';

    ASSERT (
      SELECT COUNT(*) = 0
      FROM `bvl-analytics-2026.gold_analytics_control.version_history_v2`
      WHERE product = 'mercado_valor_diario'
        AND version = @mercado_new_version
    ) AS 'Version previamente aplicada';

    -- No omitir filas del batch con metadatos distintos.
    ASSERT (
      SELECT COUNT(*) = 0
      FROM `bvl-analytics-2026.gold_analytics_staging.mercado_valor_diario_delta`
      WHERE batch_id = @batch_id
        AND (
          run_id IS DISTINCT FROM @run_id
          OR source_version IS DISTINCT FROM @mercado_source_version
          OR payload_sha256 IS DISTINCT FROM @mercado_payload_sha256
          OR operation IS DISTINCT FROM 'UPSERT'
          OR delete_authorized IS DISTINCT FROM FALSE
        )
    ) AS 'Batch incompatible o DELETE bloqueado';

    CREATE TEMP TABLE mercado_delta_batch AS
    SELECT *
    FROM `bvl-analytics-2026.gold_analytics_staging.mercado_valor_diario_delta`
    WHERE batch_id = @batch_id;

    ASSERT (
      SELECT COUNT(*) = @mercado_expected_rows
      FROM mercado_delta_batch
    ) AS 'Conteo staging incompatible';

    -- Controles originales del producto:
    -- claves, nulos, cobertura y operaciones.

ASSERT (
  SELECT COUNT(*) = 0
  FROM (
    SELECT *
    FROM `bvl-analytics-2026.gold_analytics_staging.mercado_valor_diario_delta`
    WHERE batch_id = @batch_id
      AND run_id = @run_id
      AND source_version = @mercado_source_version
      AND payload_sha256 = @mercado_payload_sha256
  )
  WHERE operation NOT IN ('UPSERT', 'DELETE')
     OR operation IS NULL
     OR run_id IS NULL
     OR source_version IS NULL
     OR (operation = 'DELETE'
         AND delete_authorized IS NOT TRUE)
) AS 'Operación inválida o eliminación no autorizada';

ASSERT (
  SELECT COUNT(*) = 0
  FROM (
    SELECT `nemonico`, `fecha`
    FROM (
    SELECT *
    FROM `bvl-analytics-2026.gold_analytics_staging.mercado_valor_diario_delta`
    WHERE batch_id = @batch_id
      AND run_id = @run_id
      AND source_version = @mercado_source_version
      AND payload_sha256 = @mercado_payload_sha256
  )
    GROUP BY `nemonico`, `fecha`
    HAVING COUNT(*) > 1
  )
) AS 'Claves duplicadas en staging';

-- Controles obligatorios antes del MERGE.
ASSERT (
  SELECT COUNT(*) = 0
  FROM (
    SELECT *
    FROM `bvl-analytics-2026.gold_analytics_staging.mercado_valor_diario_delta`
    WHERE batch_id = @batch_id
      AND run_id = @run_id
      AND source_version = @mercado_source_version
      AND payload_sha256 = @mercado_payload_sha256
  )
  WHERE `nemonico` IS NULL OR TRIM(CAST(`nemonico` AS STRING)) = '' OR `fecha` IS NULL OR TRIM(CAST(`fecha` AS STRING)) = ''
) AS 'Claves nulas o vacías en staging';

ASSERT (
  SELECT COUNT(*) = 0
  FROM `bvl-analytics-2026.gold_analytics.mercado_valor_diario`
  WHERE `nemonico` IS NULL OR TRIM(CAST(`nemonico` AS STRING)) = '' OR `fecha` IS NULL OR TRIM(CAST(`fecha` AS STRING)) = ''
) AS 'Claves nulas o vacías en destino';

ASSERT (
  SELECT COUNT(*) = 0
  FROM (
    SELECT `nemonico`, `fecha`
    FROM `bvl-analytics-2026.gold_analytics.mercado_valor_diario`
    GROUP BY `nemonico`, `fecha`
    HAVING COUNT(*) > 1
  )
) AS 'Claves duplicadas en destino';

-- Bloqueo temporal: DELETE requiere autorización verificable.
ASSERT (
  SELECT COUNT(*) = 0
  FROM (
    SELECT *
    FROM `bvl-analytics-2026.gold_analytics_staging.mercado_valor_diario_delta`
    WHERE batch_id = @batch_id
      AND run_id = @run_id
      AND source_version = @mercado_source_version
      AND payload_sha256 = @mercado_payload_sha256
  )
  WHERE operation = 'DELETE'
) AS 'DELETE bloqueado hasta autorización oficial de Quality';


-- Claves canonicas: no migrar destinos antiguos automaticamente.
ASSERT (
  SELECT COUNT(*) = 0
  FROM `bvl-analytics-2026.gold_analytics.mercado_valor_diario`
  WHERE `nemonico` IS DISTINCT FROM UPPER(TRIM(`nemonico`))
) AS 'Destino no canonico: requiere migracion autorizada';

ASSERT (
  SELECT COUNT(*) = 0
  FROM `bvl-analytics-2026.gold_analytics_staging.mercado_valor_diario_delta`
  WHERE batch_id = @batch_id
    AND run_id = @run_id
    AND source_version = @mercado_source_version
    AND payload_sha256 = @mercado_payload_sha256
    AND operation = 'UPSERT'
    AND (
      `nemonico_original` IS NULL OR
      `nemonico` IS DISTINCT FROM
        UPPER(TRIM(`nemonico_original`))
    )
) AS 'Nemonico canonico o trazabilidad incompatible';

-- Integridad de identidad del batch.
ASSERT (
  @batch_id IS NOT NULL
  AND TRIM(@batch_id) != ''
  AND @run_id IS NOT NULL
  AND TRIM(@run_id) != ''
  AND @mercado_source_version IS NOT NULL
  AND TRIM(@mercado_source_version) != ''
  AND @mercado_payload_sha256 IS NOT NULL
  AND REGEXP_CONTAINS(@mercado_payload_sha256, r'^[0-9a-fA-F]{64}$')
) AS 'ERROR: parametros del batch invalidos';

ASSERT (
  SELECT COUNT(*) > 0
  FROM `bvl-analytics-2026.gold_analytics_staging.mercado_valor_diario_delta`
  WHERE batch_id = @batch_id
    AND run_id = @run_id
    AND source_version = @mercado_source_version
    AND payload_sha256 = @mercado_payload_sha256
) AS 'ERROR: batch vacio';

ASSERT (
  SELECT COUNT(*) = 0
  FROM `bvl-analytics-2026.gold_analytics_staging.mercado_valor_diario_delta`
  WHERE batch_id = @batch_id
    AND (
      run_id IS DISTINCT FROM @run_id
      OR source_version IS DISTINCT FROM @mercado_source_version
      OR payload_sha256 IS DISTINCT FROM @mercado_payload_sha256
    )
) AS 'ERROR: batch_id con metadatos inconsistentes';




ASSERT (
  SELECT COUNT(*) = 0
  FROM mercado_delta_batch
  WHERE `fecha` IS NULL
     OR anio IS DISTINCT FROM
        EXTRACT(YEAR FROM `fecha`)
     OR mes IS DISTINCT FROM
        EXTRACT(MONTH FROM `fecha`)
) AS 'Particiones incompatibles';


    ASSERT (
      SELECT COUNT(*) = 0
      FROM mercado_delta_batch
      WHERE IS_NAN(`precio_anterior`) OR IS_INF(`precio_anterior`)
     OR IS_NAN(`precio_cierre`) OR IS_INF(`precio_cierre`)
     OR IS_NAN(`precio_apertura`) OR IS_INF(`precio_apertura`)
     OR IS_NAN(`precio_maximo`) OR IS_INF(`precio_maximo`)
     OR IS_NAN(`precio_minimo`) OR IS_INF(`precio_minimo`)
     OR IS_NAN(`precio_promedio`) OR IS_INF(`precio_promedio`)
     OR IS_NAN(`monto_negociado`) OR IS_INF(`monto_negociado`)
     OR IS_NAN(`tipo_cambio_venta`) OR IS_INF(`tipo_cambio_venta`)
     OR IS_NAN(`embig_peru`) OR IS_INF(`embig_peru`)
     OR IS_NAN(`variacion_precio`) OR IS_INF(`variacion_precio`)
     OR IS_NAN(`retorno_diario_pct`) OR IS_INF(`retorno_diario_pct`)
     OR IS_NAN(`rango_intradia`) OR IS_INF(`rango_intradia`)
     OR IS_NAN(`rango_intradia_pct`) OR IS_INF(`rango_intradia_pct`)
    ) AS 'Numericos incompatibles';

    -- Clasificacion previa al MERGE.
    CREATE TEMP TABLE mercado_metricas_batch AS
    WITH clasificacion AS (
      SELECT CASE
        WHEN T.`nemonico` IS NULL
          THEN 'INSERT'
        WHEN (T.`nemonico` IS DISTINCT FROM S.`nemonico` OR T.`fecha` IS DISTINCT FROM S.`fecha` OR T.`descripcion` IS DISTINCT FROM S.`descripcion` OR T.`fecha_anterior` IS DISTINCT FROM S.`fecha_anterior` OR T.`precio_anterior` IS DISTINCT FROM S.`precio_anterior` OR T.`precio_cierre` IS DISTINCT FROM S.`precio_cierre` OR T.`precio_apertura` IS DISTINCT FROM S.`precio_apertura` OR T.`precio_maximo` IS DISTINCT FROM S.`precio_maximo` OR T.`precio_minimo` IS DISTINCT FROM S.`precio_minimo` OR T.`precio_promedio` IS DISTINCT FROM S.`precio_promedio` OR T.`monto_negociado` IS DISTINCT FROM S.`monto_negociado` OR T.`fuente` IS DISTINCT FROM S.`fuente` OR T.`tipo_cambio_venta` IS DISTINCT FROM S.`tipo_cambio_venta` OR T.`embig_peru` IS DISTINCT FROM S.`embig_peru` OR T.`ruc` IS DISTINCT FROM S.`ruc` OR T.`razon_social` IS DISTINCT FROM S.`razon_social` OR T.`codigo_isin` IS DISTINCT FROM S.`codigo_isin` OR T.`tipo_valor` IS DISTINCT FROM S.`tipo_valor` OR T.`moneda_referencia` IS DISTINCT FROM S.`moneda_referencia` OR T.`fecha_inscripcion` IS DISTINCT FROM S.`fecha_inscripcion` OR T.`precio_anterior_valido` IS DISTINCT FROM S.`precio_anterior_valido` OR T.`precio_cierre_valido` IS DISTINCT FROM S.`precio_cierre_valido` OR T.`rango_intradia_valido` IS DISTINCT FROM S.`rango_intradia_valido` OR T.`tipo_cambio_disponible` IS DISTINCT FROM S.`tipo_cambio_disponible` OR T.`embig_disponible` IS DISTINCT FROM S.`embig_disponible` OR T.`empresa_vinculada` IS DISTINCT FROM S.`empresa_vinculada` OR T.`inscripcion_compatible` IS DISTINCT FROM S.`inscripcion_compatible` OR T.`monto_negociado_valido` IS DISTINCT FROM S.`monto_negociado_valido` OR T.`monto_negociado_positivo` IS DISTINCT FROM S.`monto_negociado_positivo` OR T.`retorno_calculable` IS DISTINCT FROM S.`retorno_calculable` OR T.`variacion_precio` IS DISTINCT FROM S.`variacion_precio` OR T.`retorno_diario_pct` IS DISTINCT FROM S.`retorno_diario_pct` OR T.`rango_intradia` IS DISTINCT FROM S.`rango_intradia` OR T.`rango_intradia_pct` IS DISTINCT FROM S.`rango_intradia_pct` OR T.`anio` IS DISTINCT FROM S.`anio` OR T.`mes` IS DISTINCT FROM S.`mes` OR T.`trimestre` IS DISTINCT FROM S.`trimestre` OR T.`dias_desde_cierre_anterior` IS DISTINCT FROM S.`dias_desde_cierre_anterior` OR T.`macro_disponible` IS DISTINCT FROM S.`macro_disponible` OR T.`nemonico_original` IS DISTINCT FROM S.`nemonico_original`)
          THEN 'UPDATE_BUSINESS'
        WHEN (T.`fecha_ingesta` IS DISTINCT FROM S.`fecha_ingesta`)
          THEN 'UPDATE_TECHNICAL'
        ELSE 'NOOP'
      END AS accion
      FROM mercado_delta_batch S
      LEFT JOIN `bvl-analytics-2026.gold_analytics.mercado_valor_diario` T
        ON T.`nemonico` = S.`nemonico` AND T.`fecha` = S.`fecha`
    )
    SELECT
      COUNT(*) AS received_rows,
      COUNTIF(accion = 'INSERT') AS inserted_rows,
      COUNTIF(accion IN (
        'UPDATE_BUSINESS',
        'UPDATE_TECHNICAL'
      )) AS updated_rows,
      COUNTIF(accion = 'UPDATE_BUSINESS')
        AS business_updates,
      COUNTIF(accion = 'UPDATE_TECHNICAL')
        AS technical_updates,
      COUNTIF(accion = 'NOOP') AS unchanged_rows,
      CAST(0 AS INT64) AS deleted_rows
    FROM clasificacion;

    ASSERT (
      SELECT
        received_rows = @mercado_expected_rows
        AND updated_rows =
            business_updates + technical_updates
        AND received_rows =
            inserted_rows + updated_rows + unchanged_rows
        AND deleted_rows = 0
      FROM mercado_metricas_batch
    ) AS 'Metricas incompatibles';

    MERGE `bvl-analytics-2026.gold_analytics.mercado_valor_diario` T
    USING mercado_delta_batch S
      ON T.`nemonico` = S.`nemonico` AND T.`fecha` = S.`fecha`

    WHEN MATCHED
      AND (T.`nemonico` IS DISTINCT FROM S.`nemonico` OR T.`fecha` IS DISTINCT FROM S.`fecha` OR T.`descripcion` IS DISTINCT FROM S.`descripcion` OR T.`fecha_anterior` IS DISTINCT FROM S.`fecha_anterior` OR T.`precio_anterior` IS DISTINCT FROM S.`precio_anterior` OR T.`precio_cierre` IS DISTINCT FROM S.`precio_cierre` OR T.`precio_apertura` IS DISTINCT FROM S.`precio_apertura` OR T.`precio_maximo` IS DISTINCT FROM S.`precio_maximo` OR T.`precio_minimo` IS DISTINCT FROM S.`precio_minimo` OR T.`precio_promedio` IS DISTINCT FROM S.`precio_promedio` OR T.`monto_negociado` IS DISTINCT FROM S.`monto_negociado` OR T.`fuente` IS DISTINCT FROM S.`fuente` OR T.`fecha_ingesta` IS DISTINCT FROM S.`fecha_ingesta` OR T.`tipo_cambio_venta` IS DISTINCT FROM S.`tipo_cambio_venta` OR T.`embig_peru` IS DISTINCT FROM S.`embig_peru` OR T.`ruc` IS DISTINCT FROM S.`ruc` OR T.`razon_social` IS DISTINCT FROM S.`razon_social` OR T.`codigo_isin` IS DISTINCT FROM S.`codigo_isin` OR T.`tipo_valor` IS DISTINCT FROM S.`tipo_valor` OR T.`moneda_referencia` IS DISTINCT FROM S.`moneda_referencia` OR T.`fecha_inscripcion` IS DISTINCT FROM S.`fecha_inscripcion` OR T.`precio_anterior_valido` IS DISTINCT FROM S.`precio_anterior_valido` OR T.`precio_cierre_valido` IS DISTINCT FROM S.`precio_cierre_valido` OR T.`rango_intradia_valido` IS DISTINCT FROM S.`rango_intradia_valido` OR T.`tipo_cambio_disponible` IS DISTINCT FROM S.`tipo_cambio_disponible` OR T.`embig_disponible` IS DISTINCT FROM S.`embig_disponible` OR T.`empresa_vinculada` IS DISTINCT FROM S.`empresa_vinculada` OR T.`inscripcion_compatible` IS DISTINCT FROM S.`inscripcion_compatible` OR T.`monto_negociado_valido` IS DISTINCT FROM S.`monto_negociado_valido` OR T.`monto_negociado_positivo` IS DISTINCT FROM S.`monto_negociado_positivo` OR T.`retorno_calculable` IS DISTINCT FROM S.`retorno_calculable` OR T.`variacion_precio` IS DISTINCT FROM S.`variacion_precio` OR T.`retorno_diario_pct` IS DISTINCT FROM S.`retorno_diario_pct` OR T.`rango_intradia` IS DISTINCT FROM S.`rango_intradia` OR T.`rango_intradia_pct` IS DISTINCT FROM S.`rango_intradia_pct` OR T.`anio` IS DISTINCT FROM S.`anio` OR T.`mes` IS DISTINCT FROM S.`mes` OR T.`trimestre` IS DISTINCT FROM S.`trimestre` OR T.`dias_desde_cierre_anterior` IS DISTINCT FROM S.`dias_desde_cierre_anterior` OR T.`macro_disponible` IS DISTINCT FROM S.`macro_disponible` OR T.`nemonico_original` IS DISTINCT FROM S.`nemonico_original`)
    THEN UPDATE SET
      `descripcion` = S.`descripcion`,
      `fecha_anterior` = S.`fecha_anterior`,
      `precio_anterior` = S.`precio_anterior`,
      `precio_cierre` = S.`precio_cierre`,
      `precio_apertura` = S.`precio_apertura`,
      `precio_maximo` = S.`precio_maximo`,
      `precio_minimo` = S.`precio_minimo`,
      `precio_promedio` = S.`precio_promedio`,
      `monto_negociado` = S.`monto_negociado`,
      `fuente` = S.`fuente`,
      `fecha_ingesta` = S.`fecha_ingesta`,
      `tipo_cambio_venta` = S.`tipo_cambio_venta`,
      `embig_peru` = S.`embig_peru`,
      `ruc` = S.`ruc`,
      `razon_social` = S.`razon_social`,
      `codigo_isin` = S.`codigo_isin`,
      `tipo_valor` = S.`tipo_valor`,
      `moneda_referencia` = S.`moneda_referencia`,
      `fecha_inscripcion` = S.`fecha_inscripcion`,
      `precio_anterior_valido` = S.`precio_anterior_valido`,
      `precio_cierre_valido` = S.`precio_cierre_valido`,
      `rango_intradia_valido` = S.`rango_intradia_valido`,
      `tipo_cambio_disponible` = S.`tipo_cambio_disponible`,
      `embig_disponible` = S.`embig_disponible`,
      `empresa_vinculada` = S.`empresa_vinculada`,
      `inscripcion_compatible` = S.`inscripcion_compatible`,
      `monto_negociado_valido` = S.`monto_negociado_valido`,
      `monto_negociado_positivo` = S.`monto_negociado_positivo`,
      `retorno_calculable` = S.`retorno_calculable`,
      `variacion_precio` = S.`variacion_precio`,
      `retorno_diario_pct` = S.`retorno_diario_pct`,
      `rango_intradia` = S.`rango_intradia`,
      `rango_intradia_pct` = S.`rango_intradia_pct`,
      `anio` = S.`anio`,
      `mes` = S.`mes`,
      `trimestre` = S.`trimestre`,
      `dias_desde_cierre_anterior` = S.`dias_desde_cierre_anterior`,
      `macro_disponible` = S.`macro_disponible`,
      `nemonico_original` = S.`nemonico_original`

    WHEN NOT MATCHED
    THEN INSERT (`nemonico`, `fecha`, `descripcion`, `fecha_anterior`, `precio_anterior`, `precio_cierre`, `precio_apertura`, `precio_maximo`, `precio_minimo`, `precio_promedio`, `monto_negociado`, `fuente`, `fecha_ingesta`, `tipo_cambio_venta`, `embig_peru`, `ruc`, `razon_social`, `codigo_isin`, `tipo_valor`, `moneda_referencia`, `fecha_inscripcion`, `precio_anterior_valido`, `precio_cierre_valido`, `rango_intradia_valido`, `tipo_cambio_disponible`, `embig_disponible`, `empresa_vinculada`, `inscripcion_compatible`, `monto_negociado_valido`, `monto_negociado_positivo`, `retorno_calculable`, `variacion_precio`, `retorno_diario_pct`, `rango_intradia`, `rango_intradia_pct`, `anio`, `mes`, `trimestre`, `dias_desde_cierre_anterior`, `macro_disponible`, `nemonico_original`)
      VALUES (S.`nemonico`, S.`fecha`, S.`descripcion`, S.`fecha_anterior`, S.`precio_anterior`, S.`precio_cierre`, S.`precio_apertura`, S.`precio_maximo`, S.`precio_minimo`, S.`precio_promedio`, S.`monto_negociado`, S.`fuente`, S.`fecha_ingesta`, S.`tipo_cambio_venta`, S.`embig_peru`, S.`ruc`, S.`razon_social`, S.`codigo_isin`, S.`tipo_valor`, S.`moneda_referencia`, S.`fecha_inscripcion`, S.`precio_anterior_valido`, S.`precio_cierre_valido`, S.`rango_intradia_valido`, S.`tipo_cambio_disponible`, S.`embig_disponible`, S.`empresa_vinculada`, S.`inscripcion_compatible`, S.`monto_negociado_valido`, S.`monto_negociado_positivo`, S.`retorno_calculable`, S.`variacion_precio`, S.`retorno_diario_pct`, S.`rango_intradia`, S.`rango_intradia_pct`, S.`anio`, S.`mes`, S.`trimestre`, S.`dias_desde_cierre_anterior`, S.`macro_disponible`, S.`nemonico_original`);

    -- Conciliacion exacta de claves afectadas.
    ASSERT (
      SELECT COUNT(*) = 0
      FROM mercado_delta_batch S
      LEFT JOIN `bvl-analytics-2026.gold_analytics.mercado_valor_diario` T
        ON T.`nemonico` = S.`nemonico` AND T.`fecha` = S.`fecha`
      WHERE T.`nemonico` IS NULL
         OR (T.`nemonico` IS DISTINCT FROM S.`nemonico` OR T.`fecha` IS DISTINCT FROM S.`fecha` OR T.`descripcion` IS DISTINCT FROM S.`descripcion` OR T.`fecha_anterior` IS DISTINCT FROM S.`fecha_anterior` OR T.`precio_anterior` IS DISTINCT FROM S.`precio_anterior` OR T.`precio_cierre` IS DISTINCT FROM S.`precio_cierre` OR T.`precio_apertura` IS DISTINCT FROM S.`precio_apertura` OR T.`precio_maximo` IS DISTINCT FROM S.`precio_maximo` OR T.`precio_minimo` IS DISTINCT FROM S.`precio_minimo` OR T.`precio_promedio` IS DISTINCT FROM S.`precio_promedio` OR T.`monto_negociado` IS DISTINCT FROM S.`monto_negociado` OR T.`fuente` IS DISTINCT FROM S.`fuente` OR T.`fecha_ingesta` IS DISTINCT FROM S.`fecha_ingesta` OR T.`tipo_cambio_venta` IS DISTINCT FROM S.`tipo_cambio_venta` OR T.`embig_peru` IS DISTINCT FROM S.`embig_peru` OR T.`ruc` IS DISTINCT FROM S.`ruc` OR T.`razon_social` IS DISTINCT FROM S.`razon_social` OR T.`codigo_isin` IS DISTINCT FROM S.`codigo_isin` OR T.`tipo_valor` IS DISTINCT FROM S.`tipo_valor` OR T.`moneda_referencia` IS DISTINCT FROM S.`moneda_referencia` OR T.`fecha_inscripcion` IS DISTINCT FROM S.`fecha_inscripcion` OR T.`precio_anterior_valido` IS DISTINCT FROM S.`precio_anterior_valido` OR T.`precio_cierre_valido` IS DISTINCT FROM S.`precio_cierre_valido` OR T.`rango_intradia_valido` IS DISTINCT FROM S.`rango_intradia_valido` OR T.`tipo_cambio_disponible` IS DISTINCT FROM S.`tipo_cambio_disponible` OR T.`embig_disponible` IS DISTINCT FROM S.`embig_disponible` OR T.`empresa_vinculada` IS DISTINCT FROM S.`empresa_vinculada` OR T.`inscripcion_compatible` IS DISTINCT FROM S.`inscripcion_compatible` OR T.`monto_negociado_valido` IS DISTINCT FROM S.`monto_negociado_valido` OR T.`monto_negociado_positivo` IS DISTINCT FROM S.`monto_negociado_positivo` OR T.`retorno_calculable` IS DISTINCT FROM S.`retorno_calculable` OR T.`variacion_precio` IS DISTINCT FROM S.`variacion_precio` OR T.`retorno_diario_pct` IS DISTINCT FROM S.`retorno_diario_pct` OR T.`rango_intradia` IS DISTINCT FROM S.`rango_intradia` OR T.`rango_intradia_pct` IS DISTINCT FROM S.`rango_intradia_pct` OR T.`anio` IS DISTINCT FROM S.`anio` OR T.`mes` IS DISTINCT FROM S.`mes` OR T.`trimestre` IS DISTINCT FROM S.`trimestre` OR T.`dias_desde_cierre_anterior` IS DISTINCT FROM S.`dias_desde_cierre_anterior` OR T.`macro_disponible` IS DISTINCT FROM S.`macro_disponible` OR T.`nemonico_original` IS DISTINCT FROM S.`nemonico_original`)
    ) AS 'Conciliacion posterior incompatible';

    ASSERT (
      SELECT COUNT(*) = @mercado_expected_rows
      FROM mercado_delta_batch S
      JOIN `bvl-analytics-2026.gold_analytics.mercado_valor_diario` T
        ON T.`nemonico` = S.`nemonico` AND T.`fecha` = S.`fecha`
    ) AS 'Cardinalidad posterior incompatible';

    INSERT INTO `bvl-analytics-2026.gold_analytics_control.incremental_batches_v2` (
      product, batch_id, run_id, source_version,
      previous_version, new_version,
      source_manifest_sha256,
      gold_contract_sha256,
      payload_sha256, staging_content_sha256,
      evidence_sha256, transfer_sha256,
      status, received_rows, inserted_rows,
      updated_rows, business_updates,
      technical_updates, unchanged_rows,
      deleted_rows, finished_at
    )
    SELECT
      'mercado_valor_diario', @batch_id, @run_id,
      @mercado_source_version, @mercado_previous_version,
      @mercado_new_version, @mercado_source_manifest_sha256,
      @mercado_gold_contract_sha256,
      @mercado_payload_sha256, @mercado_staging_content_sha256,
      @mercado_evidence_sha256, @mercado_transfer_sha256,
      'COMPLETED', received_rows, inserted_rows,
      updated_rows, business_updates,
      technical_updates, unchanged_rows,
      deleted_rows, CURRENT_TIMESTAMP()
    FROM mercado_metricas_batch;

    UPDATE `bvl-analytics-2026.gold_analytics_control.product_versions_v2`
    SET current_version = @mercado_new_version,
        updated_at = CURRENT_TIMESTAMP()
    WHERE product = 'mercado_valor_diario'
      AND current_version = @mercado_previous_version;

    ASSERT @@row_count = 1
      AS 'Avance de version incompatible';

    INSERT INTO `bvl-analytics-2026.gold_analytics_control.version_history_v2` (
      product, version, applied_at
    )
    VALUES (
      'mercado_valor_diario', @mercado_new_version, CURRENT_TIMESTAMP()
    );

  END IF;



ASSERT (
    SELECT COUNT(*) = 0
    FROM `bvl-analytics-2026.gold_analytics_control.incremental_attempt_bindings_v3`
    WHERE product = 'mercado_valor_diario'
      AND batch_id = @batch_id
      AND (
        run_id IS DISTINCT FROM @run_id
        OR attempt_id IS DISTINCT FROM @attempt_id
        OR execution_scope_sha256 IS DISTINCT FROM
           @execution_scope_sha256
        OR evidence_sha256 IS DISTINCT FROM
           @mercado_evidence_sha256
      )
) AS 'Identidad attempt incompatible';

IF EXISTS (
    SELECT 1 FROM `bvl-analytics-2026.gold_analytics_control.incremental_groups_v3`
    WHERE batch_id = @batch_id
) THEN

    ASSERT (
        SELECT COUNT(*) = 1
        FROM `bvl-analytics-2026.gold_analytics_control.incremental_attempt_bindings_v3`
        WHERE product = 'mercado_valor_diario'
          AND batch_id = @batch_id
    ) AS 'Replay sin vinculacion attempt';

ELSE

    ASSERT (
        SELECT COUNT(*) = 0
        FROM `bvl-analytics-2026.gold_analytics_control.incremental_attempt_bindings_v3`
        WHERE product = 'mercado_valor_diario'
          AND batch_id = @batch_id
    ) AS 'Vinculacion anterior incompatible';

    INSERT INTO `bvl-analytics-2026.gold_analytics_control.incremental_attempt_bindings_v3` (
        product, batch_id, run_id, attempt_id,
        execution_scope_sha256,
        evidence_sha256, finished_at
    )
    VALUES (
        'mercado_valor_diario', @batch_id, @run_id, @attempt_id,
        @execution_scope_sha256,
        @mercado_evidence_sha256,
        CURRENT_TIMESTAMP()
    );

END IF;


IF NOT EXISTS (
    SELECT 1 FROM `bvl-analytics-2026.gold_analytics_control.incremental_groups_v3`
    WHERE batch_id = @batch_id
) THEN

    INSERT INTO `bvl-analytics-2026.gold_analytics_control.incremental_groups_v3` (
        batch_id, run_id, attempt_id,
        execution_scope_sha256,
        products_signature,
        status, finished_at
    )
    VALUES (
        @batch_id, @run_id, @attempt_id,
        @execution_scope_sha256,
        'actividad_sab_diaria,mercado_valor_diario',
        'COMPLETED',
        CURRENT_TIMESTAMP()
    );

END IF;

ASSERT (
    SELECT COUNT(*) = 2
    FROM `bvl-analytics-2026.gold_analytics_control.incremental_batches_v2`
    WHERE batch_id = @batch_id
      AND status = 'COMPLETED'
) AS 'Conciliacion global incompatible';

ASSERT (
    SELECT COUNT(*) = 2
    FROM `bvl-analytics-2026.gold_analytics_control.incremental_attempt_bindings_v3`
    WHERE batch_id = @batch_id
      AND attempt_id = @attempt_id
      AND execution_scope_sha256 =
          @execution_scope_sha256
) AS 'Conciliacion attempt incompatible';

COMMIT TRANSACTION;

EXCEPTION WHEN ERROR THEN

    ROLLBACK TRANSACTION;
    RAISE;

END;
