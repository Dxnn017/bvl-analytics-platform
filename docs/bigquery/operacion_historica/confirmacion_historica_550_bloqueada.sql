ASSERT FALSE AS
  'EJECUCION HISTORICA NO AUTORIZADA';

ASSERT @batch_id = 'bq_hist_20261128_067ad9ef'
  AND @gold_version = 'v01-gold-v3-20261128t175208z-067ad9ef'
  AND COALESCE(LENGTH(TRIM(@run_id)) > 0, FALSE)
  AND COALESCE(LENGTH(TRIM(@attempt_id)) > 0, FALSE)
  AND COALESCE(REGEXP_CONTAINS(@snapshot_sha256, r'^[0-9a-f]{64}$'), FALSE)
  AND COALESCE(REGEXP_CONTAINS(@transfer_sha256, r'^[0-9a-f]{64}$'), FALSE)
  AND COALESCE(REGEXP_CONTAINS(@reconciliation_sha256, r'^[0-9a-f]{64}$'), FALSE)
  AND COALESCE(REGEXP_CONTAINS(@authorization_sha256, r'^[0-9a-f]{64}$'), FALSE)
  AND COALESCE(REGEXP_CONTAINS(@execution_scope_sha256, r'^[0-9a-f]{64}$'), FALSE)
AS 'Identidad historica incompatible';

BEGIN
  BEGIN TRANSACTION;

  ASSERT (
    SELECT COUNT(*) <= 1
    FROM `bvl-analytics-2026.gold_analytics_control.historical_batches_v2`
    WHERE batch_id = @batch_id
  ) AS 'Auditoria historica duplicada';

  ASSERT (
    SELECT COUNT(*) = 0
    FROM `bvl-analytics-2026.gold_analytics_control.historical_batches_v2`
    WHERE batch_id = @batch_id
      AND (
        run_id IS DISTINCT FROM @run_id
        OR attempt_id IS DISTINCT FROM @attempt_id
        OR gold_version IS DISTINCT FROM @gold_version
        OR snapshot_sha256 IS DISTINCT FROM @snapshot_sha256
      OR transfer_sha256 IS DISTINCT FROM @transfer_sha256
      OR reconciliation_sha256 IS DISTINCT FROM @reconciliation_sha256
      OR authorization_sha256 IS DISTINCT FROM @authorization_sha256
      OR execution_scope_sha256 IS DISTINCT FROM @execution_scope_sha256
        OR status IS DISTINCT FROM 'COMPLETED'
        OR total_rows != 110199
        OR total_products != 3
      )
  ) AS 'Replay historico incompatible';

  IF EXISTS (
    SELECT 1 FROM `bvl-analytics-2026.gold_analytics_control.historical_batches_v2`
    WHERE batch_id = @batch_id
  ) THEN

    ASSERT (
      SELECT COUNT(*) = 1
      FROM `bvl-analytics-2026.gold_analytics_control.version_history_v2`
      WHERE product = 'mercado_valor_diario'
        AND version = @gold_version
    ) AS 'Replay sin historial: mercado_valor_diario';

    ASSERT (
      SELECT COUNT(*) = 1
      FROM `bvl-analytics-2026.gold_analytics_control.product_versions_v2`
      WHERE product = 'mercado_valor_diario'
    ) AS 'Replay sin registro vigente: mercado_valor_diario';

    ASSERT (
      SELECT COUNT(*) = 1
      FROM `bvl-analytics-2026.gold_analytics_control.version_history_v2`
      WHERE product = 'actividad_sab_diaria'
        AND version = @gold_version
    ) AS 'Replay sin historial: actividad_sab_diaria';

    ASSERT (
      SELECT COUNT(*) = 1
      FROM `bvl-analytics-2026.gold_analytics_control.product_versions_v2`
      WHERE product = 'actividad_sab_diaria'
    ) AS 'Replay sin registro vigente: actividad_sab_diaria';

    ASSERT (
      SELECT COUNT(*) = 1
      FROM `bvl-analytics-2026.gold_analytics_control.version_history_v2`
      WHERE product = 'empresa_trimestre'
        AND version = @gold_version
    ) AS 'Replay sin historial: empresa_trimestre';

    ASSERT (
      SELECT COUNT(*) = 1
      FROM `bvl-analytics-2026.gold_analytics_control.product_versions_v2`
      WHERE product = 'empresa_trimestre'
    ) AS 'Replay sin registro vigente: empresa_trimestre';

    SELECT 'REPLAY_NOOP' AS resultado,
           0 AS inserted_rows;

  ELSE

    ASSERT (
      SELECT COUNT(*) = 0 FROM `bvl-analytics-2026.gold_analytics_control.historical_batches_v2`
    ) AS 'Carga historica previa existente';

    ASSERT (
      SELECT COUNT(*) = 0 FROM `bvl-analytics-2026.gold_analytics_control.product_versions_v2`
      WHERE product IN ('mercado_valor_diario', 'actividad_sab_diaria', 'empresa_trimestre')
    ) AS 'Versiones previamente inicializadas';

    ASSERT (
      SELECT COUNT(*) = 0 FROM `bvl-analytics-2026.gold_analytics_control.version_history_v2`
      WHERE product IN ('mercado_valor_diario', 'actividad_sab_diaria', 'empresa_trimestre')
    ) AS 'Historial previamente inicializado';

    ASSERT (
      SELECT COUNT(*) = 0 FROM `bvl-analytics-2026.gold_analytics_control.incremental_batches_v2`
      WHERE product IN ('mercado_valor_diario', 'actividad_sab_diaria', 'empresa_trimestre')
    ) AS 'Batches incrementales preexistentes';

    ASSERT (
      SELECT COUNT(*) = 0 FROM `bvl-analytics-2026.gold_analytics.mercado_valor_diario`
    ) AS 'Destino inicial no vacio: mercado_valor_diario';

    ASSERT (
      SELECT COUNT(*) = 83130 FROM `bvl-analytics-2026.gold_analytics_staging.mercado_valor_diario_hist_bq_hist_20261128_067ad9ef`
    ) AS 'Conteo staging incompatible: mercado_valor_diario';

    ASSERT (
      SELECT COUNT(*) = 0
      FROM `bvl-analytics-2026.gold_analytics_staging.mercado_valor_diario_hist_bq_hist_20261128_067ad9ef`
      WHERE `nemonico` IS NULL OR TRIM(CAST(`nemonico` AS STRING)) = '' OR `fecha` IS NULL OR TRIM(CAST(`fecha` AS STRING)) = ''
    ) AS 'Claves invalidas: mercado_valor_diario';

    ASSERT (
      SELECT COUNT(*) = 0
      FROM (
        SELECT `nemonico`, `fecha`
        FROM `bvl-analytics-2026.gold_analytics_staging.mercado_valor_diario_hist_bq_hist_20261128_067ad9ef`
        GROUP BY `nemonico`, `fecha`
        HAVING COUNT(*) > 1
      )
    ) AS 'Claves duplicadas: mercado_valor_diario';

    INSERT INTO `bvl-analytics-2026.gold_analytics.mercado_valor_diario` (`nemonico`, `fecha`, `descripcion`, `fecha_anterior`, `precio_anterior`, `precio_cierre`, `precio_apertura`, `precio_maximo`, `precio_minimo`, `precio_promedio`, `monto_negociado`, `fuente`, `fecha_ingesta`, `tipo_cambio_venta`, `embig_peru`, `ruc`, `razon_social`, `codigo_isin`, `tipo_valor`, `moneda_referencia`, `fecha_inscripcion`, `precio_anterior_valido`, `precio_cierre_valido`, `rango_intradia_valido`, `tipo_cambio_disponible`, `embig_disponible`, `empresa_vinculada`, `inscripcion_compatible`, `monto_negociado_valido`, `monto_negociado_positivo`, `retorno_calculable`, `variacion_precio`, `retorno_diario_pct`, `rango_intradia`, `rango_intradia_pct`, `anio`, `mes`, `trimestre`, `dias_desde_cierre_anterior`, `macro_disponible`, `nemonico_original`)
    SELECT `nemonico`, `fecha`, `descripcion`, `fecha_anterior`, `precio_anterior`, `precio_cierre`, `precio_apertura`, `precio_maximo`, `precio_minimo`, `precio_promedio`, `monto_negociado`, `fuente`, `fecha_ingesta`, `tipo_cambio_venta`, `embig_peru`, `ruc`, `razon_social`, `codigo_isin`, `tipo_valor`, `moneda_referencia`, `fecha_inscripcion`, `precio_anterior_valido`, `precio_cierre_valido`, `rango_intradia_valido`, `tipo_cambio_disponible`, `embig_disponible`, `empresa_vinculada`, `inscripcion_compatible`, `monto_negociado_valido`, `monto_negociado_positivo`, `retorno_calculable`, `variacion_precio`, `retorno_diario_pct`, `rango_intradia`, `rango_intradia_pct`, `anio`, `mes`, `trimestre`, `dias_desde_cierre_anterior`, `macro_disponible`, `nemonico_original` FROM `bvl-analytics-2026.gold_analytics_staging.mercado_valor_diario_hist_bq_hist_20261128_067ad9ef`;

    ASSERT @@row_count = 83130
      AS 'Insercion incompleta: mercado_valor_diario';

    ASSERT (
      SELECT COUNT(*) = 83130 FROM `bvl-analytics-2026.gold_analytics.mercado_valor_diario`
    ) AS 'Conteo destino incompatible: mercado_valor_diario';

    ASSERT (
      SELECT COUNT(*) = 0
      FROM (
        SELECT `nemonico`, `fecha`, `descripcion`, `fecha_anterior`, `precio_anterior`, `precio_cierre`, `precio_apertura`, `precio_maximo`, `precio_minimo`, `precio_promedio`, `monto_negociado`, `fuente`, `fecha_ingesta`, `tipo_cambio_venta`, `embig_peru`, `ruc`, `razon_social`, `codigo_isin`, `tipo_valor`, `moneda_referencia`, `fecha_inscripcion`, `precio_anterior_valido`, `precio_cierre_valido`, `rango_intradia_valido`, `tipo_cambio_disponible`, `embig_disponible`, `empresa_vinculada`, `inscripcion_compatible`, `monto_negociado_valido`, `monto_negociado_positivo`, `retorno_calculable`, `variacion_precio`, `retorno_diario_pct`, `rango_intradia`, `rango_intradia_pct`, `anio`, `mes`, `trimestre`, `dias_desde_cierre_anterior`, `macro_disponible`, `nemonico_original` FROM `bvl-analytics-2026.gold_analytics_staging.mercado_valor_diario_hist_bq_hist_20261128_067ad9ef`
        EXCEPT DISTINCT
        SELECT `nemonico`, `fecha`, `descripcion`, `fecha_anterior`, `precio_anterior`, `precio_cierre`, `precio_apertura`, `precio_maximo`, `precio_minimo`, `precio_promedio`, `monto_negociado`, `fuente`, `fecha_ingesta`, `tipo_cambio_venta`, `embig_peru`, `ruc`, `razon_social`, `codigo_isin`, `tipo_valor`, `moneda_referencia`, `fecha_inscripcion`, `precio_anterior_valido`, `precio_cierre_valido`, `rango_intradia_valido`, `tipo_cambio_disponible`, `embig_disponible`, `empresa_vinculada`, `inscripcion_compatible`, `monto_negociado_valido`, `monto_negociado_positivo`, `retorno_calculable`, `variacion_precio`, `retorno_diario_pct`, `rango_intradia`, `rango_intradia_pct`, `anio`, `mes`, `trimestre`, `dias_desde_cierre_anterior`, `macro_disponible`, `nemonico_original` FROM `bvl-analytics-2026.gold_analytics.mercado_valor_diario`
      )
    ) AS 'Registros faltantes: mercado_valor_diario';

    ASSERT (
      SELECT COUNT(*) = 0
      FROM (
        SELECT `nemonico`, `fecha`, `descripcion`, `fecha_anterior`, `precio_anterior`, `precio_cierre`, `precio_apertura`, `precio_maximo`, `precio_minimo`, `precio_promedio`, `monto_negociado`, `fuente`, `fecha_ingesta`, `tipo_cambio_venta`, `embig_peru`, `ruc`, `razon_social`, `codigo_isin`, `tipo_valor`, `moneda_referencia`, `fecha_inscripcion`, `precio_anterior_valido`, `precio_cierre_valido`, `rango_intradia_valido`, `tipo_cambio_disponible`, `embig_disponible`, `empresa_vinculada`, `inscripcion_compatible`, `monto_negociado_valido`, `monto_negociado_positivo`, `retorno_calculable`, `variacion_precio`, `retorno_diario_pct`, `rango_intradia`, `rango_intradia_pct`, `anio`, `mes`, `trimestre`, `dias_desde_cierre_anterior`, `macro_disponible`, `nemonico_original` FROM `bvl-analytics-2026.gold_analytics.mercado_valor_diario`
        EXCEPT DISTINCT
        SELECT `nemonico`, `fecha`, `descripcion`, `fecha_anterior`, `precio_anterior`, `precio_cierre`, `precio_apertura`, `precio_maximo`, `precio_minimo`, `precio_promedio`, `monto_negociado`, `fuente`, `fecha_ingesta`, `tipo_cambio_venta`, `embig_peru`, `ruc`, `razon_social`, `codigo_isin`, `tipo_valor`, `moneda_referencia`, `fecha_inscripcion`, `precio_anterior_valido`, `precio_cierre_valido`, `rango_intradia_valido`, `tipo_cambio_disponible`, `embig_disponible`, `empresa_vinculada`, `inscripcion_compatible`, `monto_negociado_valido`, `monto_negociado_positivo`, `retorno_calculable`, `variacion_precio`, `retorno_diario_pct`, `rango_intradia`, `rango_intradia_pct`, `anio`, `mes`, `trimestre`, `dias_desde_cierre_anterior`, `macro_disponible`, `nemonico_original` FROM `bvl-analytics-2026.gold_analytics_staging.mercado_valor_diario_hist_bq_hist_20261128_067ad9ef`
      )
    ) AS 'Registros adicionales: mercado_valor_diario';

    INSERT INTO `bvl-analytics-2026.gold_analytics_control.product_versions_v2` (
      product, current_version, updated_at
    )
    VALUES (
      'mercado_valor_diario', @gold_version, CURRENT_TIMESTAMP()
    );

    ASSERT @@row_count = 1
      AS 'Inicializacion de version incompatible';

    INSERT INTO `bvl-analytics-2026.gold_analytics_control.version_history_v2` (
      product, version, applied_at
    )
    VALUES (
      'mercado_valor_diario', @gold_version, CURRENT_TIMESTAMP()
    );

    ASSERT @@row_count = 1
      AS 'Inicializacion de historial incompatible';

    ASSERT (
      SELECT COUNT(*) = 0 FROM `bvl-analytics-2026.gold_analytics.actividad_sab_diaria`
    ) AS 'Destino inicial no vacio: actividad_sab_diaria';

    ASSERT (
      SELECT COUNT(*) = 21911 FROM `bvl-analytics-2026.gold_analytics_staging.actividad_sab_diaria_hist_bq_hist_20261128_067ad9ef`
    ) AS 'Conteo staging incompatible: actividad_sab_diaria';

    ASSERT (
      SELECT COUNT(*) = 0
      FROM `bvl-analytics-2026.gold_analytics_staging.actividad_sab_diaria_hist_bq_hist_20261128_067ad9ef`
      WHERE `fecha` IS NULL OR TRIM(CAST(`fecha` AS STRING)) = '' OR `codigo_sab` IS NULL OR TRIM(CAST(`codigo_sab` AS STRING)) = ''
    ) AS 'Claves invalidas: actividad_sab_diaria';

    ASSERT (
      SELECT COUNT(*) = 0
      FROM (
        SELECT `fecha`, `codigo_sab`
        FROM `bvl-analytics-2026.gold_analytics_staging.actividad_sab_diaria_hist_bq_hist_20261128_067ad9ef`
        GROUP BY `fecha`, `codigo_sab`
        HAVING COUNT(*) > 1
      )
    ) AS 'Claves duplicadas: actividad_sab_diaria';

    INSERT INTO `bvl-analytics-2026.gold_analytics.actividad_sab_diaria` (`fecha`, `codigo_sab`, `sociedad_agente_bolsa`, `monto_compras`, `monto_ventas`, `monto_total`, `porcentaje_compras_original`, `porcentaje_ventas_original`, `porcentaje_total_original`, `fuente_datos`, `fecha_ingesta`, `montos_validos`, `diferencia_monetaria`, `total_consistente`, `saldo_neto`, `total_compras_diario`, `total_ventas_diario`, `total_actividad_diaria`, `cantidad_sab_diaria`, `registros_invalidos_diarios`, `actividad_diaria_valida`, `participacion_compras_pct`, `participacion_ventas_pct`, `participacion_total_pct`, `diferencia_participacion_compras`, `diferencia_participacion_ventas`, `diferencia_participacion_total`, `ranking_diario`, `aporte_hhi`, `hhi_diario`, `anio`, `mes`, `trimestre`, `registros_elegibles`, `registros_cuarentena`, `archivos_excluidos`, `estado_cobertura`, `version_silver`, `scope_quality_id`, `trazabilidad_verificada`, `cobertura_completa`)
    SELECT `fecha`, `codigo_sab`, `sociedad_agente_bolsa`, `monto_compras`, `monto_ventas`, `monto_total`, `porcentaje_compras_original`, `porcentaje_ventas_original`, `porcentaje_total_original`, `fuente_datos`, `fecha_ingesta`, `montos_validos`, `diferencia_monetaria`, `total_consistente`, `saldo_neto`, `total_compras_diario`, `total_ventas_diario`, `total_actividad_diaria`, `cantidad_sab_diaria`, `registros_invalidos_diarios`, `actividad_diaria_valida`, `participacion_compras_pct`, `participacion_ventas_pct`, `participacion_total_pct`, `diferencia_participacion_compras`, `diferencia_participacion_ventas`, `diferencia_participacion_total`, `ranking_diario`, `aporte_hhi`, `hhi_diario`, `anio`, `mes`, `trimestre`, `registros_elegibles`, `registros_cuarentena`, `archivos_excluidos`, `estado_cobertura`, `version_silver`, `scope_quality_id`, `trazabilidad_verificada`, `cobertura_completa` FROM `bvl-analytics-2026.gold_analytics_staging.actividad_sab_diaria_hist_bq_hist_20261128_067ad9ef`;

    ASSERT @@row_count = 21911
      AS 'Insercion incompleta: actividad_sab_diaria';

    ASSERT (
      SELECT COUNT(*) = 21911 FROM `bvl-analytics-2026.gold_analytics.actividad_sab_diaria`
    ) AS 'Conteo destino incompatible: actividad_sab_diaria';

    ASSERT (
      SELECT COUNT(*) = 0
      FROM (
        SELECT `fecha`, `codigo_sab`, `sociedad_agente_bolsa`, `monto_compras`, `monto_ventas`, `monto_total`, `porcentaje_compras_original`, `porcentaje_ventas_original`, `porcentaje_total_original`, `fuente_datos`, `fecha_ingesta`, `montos_validos`, `diferencia_monetaria`, `total_consistente`, `saldo_neto`, `total_compras_diario`, `total_ventas_diario`, `total_actividad_diaria`, `cantidad_sab_diaria`, `registros_invalidos_diarios`, `actividad_diaria_valida`, `participacion_compras_pct`, `participacion_ventas_pct`, `participacion_total_pct`, `diferencia_participacion_compras`, `diferencia_participacion_ventas`, `diferencia_participacion_total`, `ranking_diario`, `aporte_hhi`, `hhi_diario`, `anio`, `mes`, `trimestre`, `registros_elegibles`, `registros_cuarentena`, `archivos_excluidos`, `estado_cobertura`, `version_silver`, `scope_quality_id`, `trazabilidad_verificada`, `cobertura_completa` FROM `bvl-analytics-2026.gold_analytics_staging.actividad_sab_diaria_hist_bq_hist_20261128_067ad9ef`
        EXCEPT DISTINCT
        SELECT `fecha`, `codigo_sab`, `sociedad_agente_bolsa`, `monto_compras`, `monto_ventas`, `monto_total`, `porcentaje_compras_original`, `porcentaje_ventas_original`, `porcentaje_total_original`, `fuente_datos`, `fecha_ingesta`, `montos_validos`, `diferencia_monetaria`, `total_consistente`, `saldo_neto`, `total_compras_diario`, `total_ventas_diario`, `total_actividad_diaria`, `cantidad_sab_diaria`, `registros_invalidos_diarios`, `actividad_diaria_valida`, `participacion_compras_pct`, `participacion_ventas_pct`, `participacion_total_pct`, `diferencia_participacion_compras`, `diferencia_participacion_ventas`, `diferencia_participacion_total`, `ranking_diario`, `aporte_hhi`, `hhi_diario`, `anio`, `mes`, `trimestre`, `registros_elegibles`, `registros_cuarentena`, `archivos_excluidos`, `estado_cobertura`, `version_silver`, `scope_quality_id`, `trazabilidad_verificada`, `cobertura_completa` FROM `bvl-analytics-2026.gold_analytics.actividad_sab_diaria`
      )
    ) AS 'Registros faltantes: actividad_sab_diaria';

    ASSERT (
      SELECT COUNT(*) = 0
      FROM (
        SELECT `fecha`, `codigo_sab`, `sociedad_agente_bolsa`, `monto_compras`, `monto_ventas`, `monto_total`, `porcentaje_compras_original`, `porcentaje_ventas_original`, `porcentaje_total_original`, `fuente_datos`, `fecha_ingesta`, `montos_validos`, `diferencia_monetaria`, `total_consistente`, `saldo_neto`, `total_compras_diario`, `total_ventas_diario`, `total_actividad_diaria`, `cantidad_sab_diaria`, `registros_invalidos_diarios`, `actividad_diaria_valida`, `participacion_compras_pct`, `participacion_ventas_pct`, `participacion_total_pct`, `diferencia_participacion_compras`, `diferencia_participacion_ventas`, `diferencia_participacion_total`, `ranking_diario`, `aporte_hhi`, `hhi_diario`, `anio`, `mes`, `trimestre`, `registros_elegibles`, `registros_cuarentena`, `archivos_excluidos`, `estado_cobertura`, `version_silver`, `scope_quality_id`, `trazabilidad_verificada`, `cobertura_completa` FROM `bvl-analytics-2026.gold_analytics.actividad_sab_diaria`
        EXCEPT DISTINCT
        SELECT `fecha`, `codigo_sab`, `sociedad_agente_bolsa`, `monto_compras`, `monto_ventas`, `monto_total`, `porcentaje_compras_original`, `porcentaje_ventas_original`, `porcentaje_total_original`, `fuente_datos`, `fecha_ingesta`, `montos_validos`, `diferencia_monetaria`, `total_consistente`, `saldo_neto`, `total_compras_diario`, `total_ventas_diario`, `total_actividad_diaria`, `cantidad_sab_diaria`, `registros_invalidos_diarios`, `actividad_diaria_valida`, `participacion_compras_pct`, `participacion_ventas_pct`, `participacion_total_pct`, `diferencia_participacion_compras`, `diferencia_participacion_ventas`, `diferencia_participacion_total`, `ranking_diario`, `aporte_hhi`, `hhi_diario`, `anio`, `mes`, `trimestre`, `registros_elegibles`, `registros_cuarentena`, `archivos_excluidos`, `estado_cobertura`, `version_silver`, `scope_quality_id`, `trazabilidad_verificada`, `cobertura_completa` FROM `bvl-analytics-2026.gold_analytics_staging.actividad_sab_diaria_hist_bq_hist_20261128_067ad9ef`
      )
    ) AS 'Registros adicionales: actividad_sab_diaria';

    INSERT INTO `bvl-analytics-2026.gold_analytics_control.product_versions_v2` (
      product, current_version, updated_at
    )
    VALUES (
      'actividad_sab_diaria', @gold_version, CURRENT_TIMESTAMP()
    );

    ASSERT @@row_count = 1
      AS 'Inicializacion de version incompatible';

    INSERT INTO `bvl-analytics-2026.gold_analytics_control.version_history_v2` (
      product, version, applied_at
    )
    VALUES (
      'actividad_sab_diaria', @gold_version, CURRENT_TIMESTAMP()
    );

    ASSERT @@row_count = 1
      AS 'Inicializacion de historial incompatible';

    ASSERT (
      SELECT COUNT(*) = 0 FROM `bvl-analytics-2026.gold_analytics.empresa_trimestre`
    ) AS 'Destino inicial no vacio: empresa_trimestre';

    ASSERT (
      SELECT COUNT(*) = 5158 FROM `bvl-analytics-2026.gold_analytics_staging.empresa_trimestre_hist_bq_hist_20261128_067ad9ef`
    ) AS 'Conteo staging incompatible: empresa_trimestre';

    ASSERT (
      SELECT COUNT(*) = 0
      FROM `bvl-analytics-2026.gold_analytics_staging.empresa_trimestre_hist_bq_hist_20261128_067ad9ef`
      WHERE `id_registro` IS NULL OR TRIM(CAST(`id_registro` AS STRING)) = ''
    ) AS 'Claves invalidas: empresa_trimestre';

    ASSERT (
      SELECT COUNT(*) = 0
      FROM (
        SELECT `id_registro`
        FROM `bvl-analytics-2026.gold_analytics_staging.empresa_trimestre_hist_bq_hist_20261128_067ad9ef`
        GROUP BY `id_registro`
        HAVING COUNT(*) > 1
      )
    ) AS 'Claves duplicadas: empresa_trimestre';

    INSERT INTO `bvl-analytics-2026.gold_analytics.empresa_trimestre` (`rpj`, `ejercicio`, `trimestre_num`, `id_registro`, `clave_negocio`, `ruc`, `ruc_valido`, `nombre_empresa`, `tipo_empresa`, `tipo_sector`, `ciiu`, `trimestre_original`, `tipo_informacion`, `metodo_flujo_efectivo`, `moneda_original`, `activo_total`, `pasivo_total`, `patrimonio_total`, `total_ingreso`, `utilidad_neta`, `cantidad_clave_negocio`, `colision_clave_negocio`, `fuente_datos`, `fecha_ingesta`, `moneda`, `anio`, `trimestre`, `periodo_valido`, `periodo`, `fecha_fin_trimestre`, `activo_valido`, `pasivo_valido`, `patrimonio_valido`, `patrimonio_positivo`, `ingreso_valido`, `ingreso_positivo`, `utilidad_valida`, `moneda_valida`, `identidad_contable_evaluable`, `diferencia_contable`, `identidad_contable_valida`, `cantidad_registros_empresa_periodo`, `colision_financiera`, `sin_incidencias_estructurales`, `apto_kpi_general`, `roa_calculable`, `roe_calculable`, `endeudamiento_calculable`, `margen_neto_calculable`, `autonomia_calculable`, `roa_aproximado_pct`, `roe_aproximado_pct`, `endeudamiento_pct`, `margen_neto_pct`, `autonomia_financiera_pct`, `resultado_financiero`, `patrimonio_negativo`, `motivos_calidad`)
    SELECT `rpj`, `ejercicio`, `trimestre_num`, `id_registro`, `clave_negocio`, `ruc`, `ruc_valido`, `nombre_empresa`, `tipo_empresa`, `tipo_sector`, `ciiu`, `trimestre_original`, `tipo_informacion`, `metodo_flujo_efectivo`, `moneda_original`, `activo_total`, `pasivo_total`, `patrimonio_total`, `total_ingreso`, `utilidad_neta`, `cantidad_clave_negocio`, `colision_clave_negocio`, `fuente_datos`, `fecha_ingesta`, `moneda`, `anio`, `trimestre`, `periodo_valido`, `periodo`, `fecha_fin_trimestre`, `activo_valido`, `pasivo_valido`, `patrimonio_valido`, `patrimonio_positivo`, `ingreso_valido`, `ingreso_positivo`, `utilidad_valida`, `moneda_valida`, `identidad_contable_evaluable`, `diferencia_contable`, `identidad_contable_valida`, `cantidad_registros_empresa_periodo`, `colision_financiera`, `sin_incidencias_estructurales`, `apto_kpi_general`, `roa_calculable`, `roe_calculable`, `endeudamiento_calculable`, `margen_neto_calculable`, `autonomia_calculable`, `roa_aproximado_pct`, `roe_aproximado_pct`, `endeudamiento_pct`, `margen_neto_pct`, `autonomia_financiera_pct`, `resultado_financiero`, `patrimonio_negativo`, `motivos_calidad` FROM `bvl-analytics-2026.gold_analytics_staging.empresa_trimestre_hist_bq_hist_20261128_067ad9ef`;

    ASSERT @@row_count = 5158
      AS 'Insercion incompleta: empresa_trimestre';

    ASSERT (
      SELECT COUNT(*) = 5158 FROM `bvl-analytics-2026.gold_analytics.empresa_trimestre`
    ) AS 'Conteo destino incompatible: empresa_trimestre';

    ASSERT (
      SELECT COUNT(*) = 0
      FROM (
        SELECT `rpj`, `ejercicio`, `trimestre_num`, `id_registro`, `clave_negocio`, `ruc`, `ruc_valido`, `nombre_empresa`, `tipo_empresa`, `tipo_sector`, `ciiu`, `trimestre_original`, `tipo_informacion`, `metodo_flujo_efectivo`, `moneda_original`, `activo_total`, `pasivo_total`, `patrimonio_total`, `total_ingreso`, `utilidad_neta`, `cantidad_clave_negocio`, `colision_clave_negocio`, `fuente_datos`, `fecha_ingesta`, `moneda`, `anio`, `trimestre`, `periodo_valido`, `periodo`, `fecha_fin_trimestre`, `activo_valido`, `pasivo_valido`, `patrimonio_valido`, `patrimonio_positivo`, `ingreso_valido`, `ingreso_positivo`, `utilidad_valida`, `moneda_valida`, `identidad_contable_evaluable`, `diferencia_contable`, `identidad_contable_valida`, `cantidad_registros_empresa_periodo`, `colision_financiera`, `sin_incidencias_estructurales`, `apto_kpi_general`, `roa_calculable`, `roe_calculable`, `endeudamiento_calculable`, `margen_neto_calculable`, `autonomia_calculable`, `roa_aproximado_pct`, `roe_aproximado_pct`, `endeudamiento_pct`, `margen_neto_pct`, `autonomia_financiera_pct`, `resultado_financiero`, `patrimonio_negativo`, `motivos_calidad` FROM `bvl-analytics-2026.gold_analytics_staging.empresa_trimestre_hist_bq_hist_20261128_067ad9ef`
        EXCEPT DISTINCT
        SELECT `rpj`, `ejercicio`, `trimestre_num`, `id_registro`, `clave_negocio`, `ruc`, `ruc_valido`, `nombre_empresa`, `tipo_empresa`, `tipo_sector`, `ciiu`, `trimestre_original`, `tipo_informacion`, `metodo_flujo_efectivo`, `moneda_original`, `activo_total`, `pasivo_total`, `patrimonio_total`, `total_ingreso`, `utilidad_neta`, `cantidad_clave_negocio`, `colision_clave_negocio`, `fuente_datos`, `fecha_ingesta`, `moneda`, `anio`, `trimestre`, `periodo_valido`, `periodo`, `fecha_fin_trimestre`, `activo_valido`, `pasivo_valido`, `patrimonio_valido`, `patrimonio_positivo`, `ingreso_valido`, `ingreso_positivo`, `utilidad_valida`, `moneda_valida`, `identidad_contable_evaluable`, `diferencia_contable`, `identidad_contable_valida`, `cantidad_registros_empresa_periodo`, `colision_financiera`, `sin_incidencias_estructurales`, `apto_kpi_general`, `roa_calculable`, `roe_calculable`, `endeudamiento_calculable`, `margen_neto_calculable`, `autonomia_calculable`, `roa_aproximado_pct`, `roe_aproximado_pct`, `endeudamiento_pct`, `margen_neto_pct`, `autonomia_financiera_pct`, `resultado_financiero`, `patrimonio_negativo`, `motivos_calidad` FROM `bvl-analytics-2026.gold_analytics.empresa_trimestre`
      )
    ) AS 'Registros faltantes: empresa_trimestre';

    ASSERT (
      SELECT COUNT(*) = 0
      FROM (
        SELECT `rpj`, `ejercicio`, `trimestre_num`, `id_registro`, `clave_negocio`, `ruc`, `ruc_valido`, `nombre_empresa`, `tipo_empresa`, `tipo_sector`, `ciiu`, `trimestre_original`, `tipo_informacion`, `metodo_flujo_efectivo`, `moneda_original`, `activo_total`, `pasivo_total`, `patrimonio_total`, `total_ingreso`, `utilidad_neta`, `cantidad_clave_negocio`, `colision_clave_negocio`, `fuente_datos`, `fecha_ingesta`, `moneda`, `anio`, `trimestre`, `periodo_valido`, `periodo`, `fecha_fin_trimestre`, `activo_valido`, `pasivo_valido`, `patrimonio_valido`, `patrimonio_positivo`, `ingreso_valido`, `ingreso_positivo`, `utilidad_valida`, `moneda_valida`, `identidad_contable_evaluable`, `diferencia_contable`, `identidad_contable_valida`, `cantidad_registros_empresa_periodo`, `colision_financiera`, `sin_incidencias_estructurales`, `apto_kpi_general`, `roa_calculable`, `roe_calculable`, `endeudamiento_calculable`, `margen_neto_calculable`, `autonomia_calculable`, `roa_aproximado_pct`, `roe_aproximado_pct`, `endeudamiento_pct`, `margen_neto_pct`, `autonomia_financiera_pct`, `resultado_financiero`, `patrimonio_negativo`, `motivos_calidad` FROM `bvl-analytics-2026.gold_analytics.empresa_trimestre`
        EXCEPT DISTINCT
        SELECT `rpj`, `ejercicio`, `trimestre_num`, `id_registro`, `clave_negocio`, `ruc`, `ruc_valido`, `nombre_empresa`, `tipo_empresa`, `tipo_sector`, `ciiu`, `trimestre_original`, `tipo_informacion`, `metodo_flujo_efectivo`, `moneda_original`, `activo_total`, `pasivo_total`, `patrimonio_total`, `total_ingreso`, `utilidad_neta`, `cantidad_clave_negocio`, `colision_clave_negocio`, `fuente_datos`, `fecha_ingesta`, `moneda`, `anio`, `trimestre`, `periodo_valido`, `periodo`, `fecha_fin_trimestre`, `activo_valido`, `pasivo_valido`, `patrimonio_valido`, `patrimonio_positivo`, `ingreso_valido`, `ingreso_positivo`, `utilidad_valida`, `moneda_valida`, `identidad_contable_evaluable`, `diferencia_contable`, `identidad_contable_valida`, `cantidad_registros_empresa_periodo`, `colision_financiera`, `sin_incidencias_estructurales`, `apto_kpi_general`, `roa_calculable`, `roe_calculable`, `endeudamiento_calculable`, `margen_neto_calculable`, `autonomia_calculable`, `roa_aproximado_pct`, `roe_aproximado_pct`, `endeudamiento_pct`, `margen_neto_pct`, `autonomia_financiera_pct`, `resultado_financiero`, `patrimonio_negativo`, `motivos_calidad` FROM `bvl-analytics-2026.gold_analytics_staging.empresa_trimestre_hist_bq_hist_20261128_067ad9ef`
      )
    ) AS 'Registros adicionales: empresa_trimestre';

    INSERT INTO `bvl-analytics-2026.gold_analytics_control.product_versions_v2` (
      product, current_version, updated_at
    )
    VALUES (
      'empresa_trimestre', @gold_version, CURRENT_TIMESTAMP()
    );

    ASSERT @@row_count = 1
      AS 'Inicializacion de version incompatible';

    INSERT INTO `bvl-analytics-2026.gold_analytics_control.version_history_v2` (
      product, version, applied_at
    )
    VALUES (
      'empresa_trimestre', @gold_version, CURRENT_TIMESTAMP()
    );

    ASSERT @@row_count = 1
      AS 'Inicializacion de historial incompatible';

    INSERT INTO `bvl-analytics-2026.gold_analytics_control.historical_batches_v2` (
      batch_id, run_id, attempt_id, gold_version,
      snapshot_sha256, transfer_sha256, reconciliation_sha256, authorization_sha256, execution_scope_sha256,
      status, total_rows, total_products, finished_at
    )
    VALUES (
      @batch_id, @run_id, @attempt_id, @gold_version,
      @snapshot_sha256, @transfer_sha256, @reconciliation_sha256, @authorization_sha256, @execution_scope_sha256,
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
