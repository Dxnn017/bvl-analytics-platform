# Recuperación BigQuery 02 — Fase 8, Bloque 3

Intento `gold-t22-20261129T220000Z` · lote `bvl-gold-t21-20261129-002` · ejecutor Gold `f74812e`.

## Estado verificado (solo lectura, 30/11/2026)

| Job | Estado |
|---|---|
| LOAD `bvl_t21_load_ef5f…b1cd` | DONE sin error, 56 filas |
| PRECHECK `bvl_t21_precheck_c9c0…c035` | DONE sin error |
| MERGE `bvl_t21_merge_38d2…d58b` | DONE sin error (23:32:26 UTC) |
| RECONCILE / VERIFY_COMMIT | no existen |

- `mercado_valor_diario` tiene 83 186 filas y 83 186 claves (`nemonico`, `fecha`) distintas.
- `actividad_sab_diaria` tiene 21 911 filas y `empresa_trimestre` 5 158.
- El staging tiene 56 filas.
- El detalle está en `docs/evidencias/recuperacion_bigquery_02/evidencia_preflight.json`.

## Causa del fallo de la recuperación 01

En `recuperacion_bigquery_002_01/bootstrap.py`, `Cliente.get_job` llamaba a `wait()`, que llamaba a `job.result()`. A su vez, `result()` llama a `reload()`, que vuelve a llamar a `Cliente.get_job`. Mientras el job seguía en RUNNING, el ciclo no terminaba y producía un `RecursionError`. Por eso el MERGE se envió y terminó bien en BigQuery, pero el ejecutor lo registró como `QUERY_INCIERTA: BLOCK_AND_RECOVER`.

`tests/test_recuperacion_bigquery_02.py::test_v1_reproduce_recursion_con_job_en_curso` lo reproduce con la librería real (`google-cloud-bigquery` 3.47.0, la misma de la imagen).

## Corrección (`bootstrap.py`)

- `Cliente.get_job` solo verifica el alcance y expone el estado remoto: no espera. La espera es un sondeo con `reload()` y un plazo de 900 s.
- LOAD, PRECHECK y MERGE se recuperan con el ejecutor original sin modificar; nunca se reenvían (`PROHIBIDA_REPETICION_*`). Solo se pueden presentar RECONCILE y VERIFY_COMMIT, con el SQL y la configuración firmados, y solo si el job no existe.
- La autorización operativa BigQuery renovada debe ser idéntica a la original, salvo `not_before_utc`, `expires_at_utc` y `authorization_id`.
- Los conteos exigidos son los posteriores al MERGE. El claim original no se toca y la recuperación 01 queda fijada como evidencia.
- La auditoría se escribe en `audit/.../recoveries/bigquery/02/` (claim, receipt y error, todos create-only) y el recibo estándar en `remote_jobs/bigquery/receipt.json`.

## Pasos

1. **Preflight (hecho).** `preparar_solicitud.py --fuente <f74812e LF> --desde … --hasta …` genera en `outputs/recuperacion_bigquery_02/` los dos documentos sin firmar. Si la vigencia ya no sirve, se regenera con otras fechas.
2. **Quality firma** los bytes exactos de `bigquery_authorization_renovada.json` y `recovery_authorization.json` (ECDSA P-256/SHA-256, DER). Sube cada archivo con su `.sig` a `gs://bvl26-control-7f3a9c/authorizations/recurrent/gold/mercado_valor_diario/run_id=…/attempt_id=gold-t22-20261129T220000Z/cierre_productivo/recovery/bigquery-02/`.
3. **Despliegue del job:** `desplegar_job.py` muestra el plan y `desplegar_job.py --aplicar` crea el job. Requiere `actAs` sobre `sa-bvl-bigquery`.
4. **Ejecución coordinada con Quality:** `gcloud run jobs execute bvl-f8-002-bigquery-recuperacion-02 --region southamerica-west1 --wait`.
5. **Verificación:** que existan `BIGQUERY_RECUPERADO_Y_RECONCILIADO`, `recoveries/bigquery/02/receipt.json` y `remote_jobs/bigquery/receipt.json`, y que los 5 jobs estén en DONE.
