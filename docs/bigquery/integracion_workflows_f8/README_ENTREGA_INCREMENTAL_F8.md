# BVL Analytics — Entrega incremental Gold-BigQuery

## Estado

LOCAL_CANDIDATE_ONLY.

No constituye autorizacion operativa ni despliegue productivo.

## Productos

- mercado_valor_diario
- actividad_sab_diaria
- empresa_trimestre

Productos restringidos:

- hechos_empresa
- impacto_hechos_valor

## Validaciones acreditadas

- MERGE SQLite: 3/3 productos.
- Parquet incremental: 3/3 productos.
- Filas iniciales: 9.
- Filas finales: 12.
- INSERT: 3.
- UPDATE: 3.
- DELETE: 0.
- Rollback: 9/9.
- Replay sin duplicidad: 6/6.
- Ledger y auditoria: 3/3 productos.
- Puente Silver-Gold: 12/12 controles.
- Adaptador contractual: 9/9 controles.

Las pruebas del puente utilizan Spark real para detectar
alcances y mocks para los procesadores y el orquestador.

El MERGE local utiliza transacciones independientes
por producto, no una transaccion global multiproducto.

## Contrato central

BVL-F8-ORQUESTACION-CANDIDATO-v1.

Paquete original de Lizeth conservado sin modificaciones.

SHA-256 del ZIP original:

8aecd76990f6cc3b96b728acf21849bb9884f3f6e4837540577cf1f842f54ba7

La extension Gold-BigQuery es candidata y requiere
revision y ratificacion del equipo.

El Workflow central no fue modificado ni duplicado.

## Entorno local acreditado

- Python 3.11.2.
- PySpark 3.5.1.
- PyArrow 18.1.0.
- SQLite3: biblioteca estandar.
- Dataproc runtime candidato 2.2.

## Preparacion del entorno

Desde la raiz del repositorio:

```bash
export PYTHONDONTWRITEBYTECODE=1

export PYTHONPATH="$PWD/src/gold/bigquery/incremental:$PWD/src/gold/bigquery/historico:$PWD/src/gold/bigquery/transaccional:$PWD/src/gold/incremental:$PWD/src/gold/mercado:$PWD/src/gold/empresas:$PWD"

PYTHON_BIN="$HOME/BigData_UPAO/bigdata_env/bin/python"
```

## Comando candidato de prevalidacion

```bash
"$PYTHON_BIN" \
src/gold/bigquery/incremental/operacion_incremental_candidata.py \
--mode prevalidar \
--context docs/bigquery/integracion_workflows_f8/contexto_ejemplo_local.json \
--silver-state STAGING_VALIDADO_NO_PUBLICADO
```

Estado esperado: ESPERAR_QUALITY.

No ejecuta Spark ni servicios cloud.

## Comando candidato de preparacion local

```bash
"$PYTHON_BIN" \
src/gold/bigquery/incremental/operacion_incremental_candidata.py \
--mode preparar-local \
--context /ruta/local/contexto.json \
--local-request /ruta/local/solicitud.json \
--output "$HOME/VALIDACION_FASE8_551/nuevo_lote"
```

Este modo esta implementado, pero su ejecucion integral
con los tres constructores reales sigue pendiente.

La solicitud debe contener exactamente:

- mode: SYNTHETIC_LOCAL_TEST.
- local_root: raiz local del laboratorio Fase 8.
- silver_before: mapa de seis fuentes Silver anteriores.
- silver_current: mapa de seis fuentes Silver vigentes.
- gold_base: mapa de los tres productos Gold.
- versions: metadatos por producto.
- batch_id: identificador del lote.
- max_rows: entero entre 1 y 100000.

Las seis fuentes requeridas son:

- cotizaciones
- tipo_cambio
- embig
- puente_ruc_nemonico
- montos_sab
- principales_cuentas

Cada producto requiere los metadatos de version:

- source_version
- previous_gold_version
- new_gold_version
- current_gold_version
- source_manifest_sha256

Los cinco campos del contexto central son:

- run_id
- attempt_id
- dataset
- ingestion_date
- quality_authorization_ref

El alcance central inicial permanece limitado
a smv/cotizaciones.

## Dependencias funcionales

- operacion_incremental_candidata.py
- puente_silver_gold_multiproducto.py
- orquestador_incremental_local.py
- actualizar_mercado_desde_silver.py
- recalcular_actividad_sab.py
- recalcular_empresa_trimestre.py
- adaptador_detector_gold.py
- preparador_incremental.py
- Constructores Gold y contratos BigQuery existentes.
- Motor transaccional local previamente acreditado.

El repositorio completo en el commit de entrega es
necesario para resolver las dependencias existentes.

## Guardas obligatorias

- Sin DELETE productivo.
- Sin TRUNCATE FINAL.
- Sin reintentos automaticos.
- Sin avance oficial de versiones.
- Sin publicacion Gold.
- Sin ejecucion BigQuery productiva.
- Sin autorizacion concedida por la aplicacion.

Una referencia Quality no equivale a una
autorizacion criptografica verificada.

## Pendientes de habilitacion Fase 8

- Validacion integral con constructores reales.
- Ratificacion de la extension contractual.
- Vinculacion criptografica de entradas y versiones.
- Vinculacion de attempt_id con el ledger operativo.
- Inicializacion historica BigQuery.
- Adaptacion operativa de las etapas Gold Quality,
  BigQuery Incremental y Final Reconciliation.
- Ejecucion MERGE GoogleSQL supervisada.
- Inventario independiente de jobs y recuperacion cloud.

El comando candidato prepara lotes locales.
No incorpora todavia un comando MERGE cloud.

## Pendientes Fase 7

- Cierre IAM efectivo.
- Ratificacion formal Quality.
- Validacion GoogleSQL integral.
- Inventario independiente de jobs.
- Renovacion controlada de credenciales.
- Recuperacion cloud autenticada.
- Activacion transaccional supervisada.
- Liberacion supervisada de reserva.
- Compatibilizacion operativa con Workflows.

Se conserva el ASSERT FALSE de FINAL.

No se repitio la materializacion historica.
