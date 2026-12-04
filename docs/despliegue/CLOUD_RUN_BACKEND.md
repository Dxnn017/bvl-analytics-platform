# Despliegue del backend + web en Cloud Run (para ejecutar por infraestructura)

Estado: propuesto por Matthew. **No ejecutado.** Lo despliega quien administre IAM (Liz),
con la cuenta de servicio `sa-bvl-app`. La app nunca usa credenciales personales.

## Qué hace el servicio

- Sirve la web React y la API (`backend.api`) en un solo contenedor (`Dockerfile`).
- Lee Gold y ML en BigQuery (`gold_analytics`) con `maximum_bytes_billed`.
- Recibe JSON de cotizaciones: prevalidación oficial F8 (`scripts/ingestion/prevalidar_cotizaciones_lote.py`)
  y depósito create-only con `recibir_cotizaciones_landing.recibir_lote` en
  `gs://bvl26-bronze-7f3a9c/landing/<fuente>/preflight_id=<id>/cotizaciones_<sha256>.json`.
- No genera `run_id` oficiales, no escribe en Silver/Gold, no autoriza publicaciones y
  **no puede invocar `bvl-incremental-f8`** (el backend lo bloquea por configuración).
- Lee los recibos oficiales para el seguimiento: `audit/silver/cotizaciones/run_id=…/attempt_id=…/result.json|failure.json`
  en `bvl26-control-7f3a9c` y el reporte Gold incremental (`resultado_run.json`).

## Variables de entorno

| Variable | Valor | Nota |
|---|---|---|
| `BVL_ENV` | `gcp` | |
| `GCP_PROJECT` / `GCP_REGION` | `bvl-analytics-2026` / `southamerica-west1` | |
| `GOLD_DATASET` | `gold_analytics` | |
| `BQ_MAX_BYTES_BILLED` | `1000000000` | tope por consulta |
| `BRONZE_LANDING_BUCKET` | `bvl26-bronze-7f3a9c` | solo el nombre |
| `BRONZE_LANDING_PREFIX` | `landing/{fuente}` | contrato de `recibir_lote` |
| `CONTROL_BUCKET` | `bvl26-control-7f3a9c` | recibos Silver |
| `INGESTION_WORKFLOW_NAME` | *(vacío o workflow de ingesta controlada)* | recibe `{preflight_id, gcs_uri, generation, sha256, …}` sin run_id |
| `RUN_INDEX_URI_TEMPLATE` | por defecto `gs://bvl26-control-7f3a9c/index/landing/preflight_id={preflight_id}.json` | índice que escribe el promotor candidato (`docs/orquestacion/AUTOMATIZACION_E2E.md`) |
| `GOLD_RESULT_URI_TEMPLATE` | *(definir con Piero)* | p. ej. `gs://bvl26-control-7f3a9c/<ruta>/run_id={run_id}/resultado_run.json` |
| `ENABLE_FINAL_GOLD_WRITE` | `false` | informativo; la app no publica |

## Permisos mínimos de `sa-bvl-app`

| Recurso | Rol / permiso |
|---|---|
| Proyecto | `roles/bigquery.jobUser` |
| Dataset `gold_analytics` | `roles/bigquery.dataViewer` (+ metadatos para leer la etiqueta `version_gold`) |
| `gs://bvl26-bronze-7f3a9c`, prefijo `landing/` | `storage.objects.create` y `storage.objects.get/list` (condición IAM por prefijo) — **sin** delete ni overwrite |
| `gs://bvl26-control-7f3a9c`, prefijos `audit/` y el del índice | `storage.objects.get/list` (solo lectura) |
| Workflow de ingesta controlada (si se usa) | `roles/workflows.invoker` sobre ese workflow únicamente |

## Comandos (los ejecuta infraestructura)

```bash
gcloud services enable run.googleapis.com artifactregistry.googleapis.com cloudbuild.googleapis.com \
  --project bvl-analytics-2026

gcloud run deploy bvl-app \
  --project bvl-analytics-2026 --region southamerica-west1 \
  --source . \
  --service-account sa-bvl-app@bvl-analytics-2026.iam.gserviceaccount.com \
  --no-allow-unauthenticated \
  --set-env-vars BVL_ENV=gcp,GCP_PROJECT=bvl-analytics-2026,GCP_REGION=southamerica-west1,GOLD_DATASET=gold_analytics,BRONZE_LANDING_BUCKET=bvl26-bronze-7f3a9c,CONTROL_BUCKET=bvl26-control-7f3a9c,ENABLE_FINAL_GOLD_WRITE=false \
  --set-env-vars "^|^BRONZE_LANDING_PREFIX=landing/{fuente}"
```

Acceso para la demostración sin exponer el servicio públicamente: dar `roles/run.invoker` a las
cuentas del equipo/profesor y abrir la web con

```bash
gcloud run services proxy bvl-app --project bvl-analytics-2026 --region southamerica-west1 --port 8080
# → http://localhost:8080
```

(Alternativa: IAP delante del servicio.)

## Verificación posterior (solo lectura)

```bash
curl -H "Authorization: Bearer $(gcloud auth print-identity-token)" https://<url-del-servicio>/api/salud
```

Debe mostrar `env=gcp`, `lecturas=bigquery`, `ingesta_habilitada=true` y el landing configurado.
