# Automatización de punta a punta: web → Bronze → Silver → Gold → ML → web

Estado: **propuesta candidata con código y pruebas, no desplegada.** Respeta los contratos F8
(pipeline-daniela) y Gold incremental (analytics-piero). Nada aquí firma, aprueba ni publica:
las decisiones de Quality siguen siendo de Quality.

## Flujo

```
Web ──POST JSON──▶ backend (sa-bvl-app)
                     │ prevalidación oficial F8 + recibir_lote (create-only)
                     ▼
        gs://bvl26-bronze-7f3a9c/landing/<fuente>/preflight_id=<id>/…json
                     │ Eventarc: object.finalized
                     ▼
        workflow bvl-ingesta-e2e (sa-bvl-orchestrator)
          1. /promover ─────────▶ Bronze oficial + manifest + índice preflight→run_id
          2. ¿quality_approved?  (política recurrente de Quality)   no → PENDIENTE_QUALITY_BRONZE
          3. /solicitar-autorizacion → espera authorization.json/.sig de Quality (poll)
          4. bvl-incremental-f8 (job_args de plan(), Daniela) → Silver staging
          5. recibo audit/silver/…/result.json
          6. espera publicación Silver (Quality) → GOLD_WORKFLOW (Piero) con el mismo run_id
          7. ml_riesgo (Dataproc, sa-bvl-ml) con versiones Gold oficiales
                     ▼
Web ◀── seguimiento: índice + recibos Silver/Gold + registro ML ── refresco automático al publicar
```

## Piezas y dueños

| Pieza | Archivo | Dueño / revisa | Estado |
|---|---|---|---|
| Recepción web → landing | `backend/servicios.py` + módulos de Daniela | Matthew / Daniela | listo |
| Promotor landing → Bronze + índice | `scripts/orquestacion/promotor_landing_bronze.py` | Daniela (ratificar) | candidato + pruebas |
| Solicitud y espera de autorización | `scripts/orquestacion/preparar_f8.py` | Quality (ratificar rutas) | candidato + pruebas |
| Contexto y job_args F8 | `preparar_f8.preparar` → `plan()` de Daniela | Daniela | candidato + pruebas |
| Servicio HTTP de orquestación | `scripts/orquestacion/servicio.py` | Liz (despliegue) | candidato |
| Workflow e2e | `workflows/bvl_ingesta_e2e.yaml` | Piero / Liz | candidato (YAML validado) |
| Gold incremental | workflow de Piero (`GOLD_WORKFLOW`) | Piero | en desarrollo |
| Job ML | `scripts/ml/empaquetar_dataproc.py`, subworkflow `ml_riesgo` | Matthew | listo |
| Seguimiento y refresco en la web | `backend/seguimiento_gcp.py`, `web/src/views/Lotes.jsx` | Matthew | listo |

## Qué debe ratificar el equipo

1. **Quality — política recurrente** (`BVL-QUALITY-POLITICA-RECURRENTE-COTIZACIONES-v1`), fijada por
   uri + generación + SHA en `POLITICA_QUALITY_REF`:
   `{schema_version, estado: "APROBADA", datasets: [...], vigente_hasta_utc, max_bytes_por_lote, max_registros_por_lote}`.
   Sin ella el promotor deja el Bronze en `BRONZE_PENDIENTE_QUALITY` (no se procesa).
2. **Quality — solicitud de autorización**: `requests/recurrent/silver/cotizaciones/run_id=/attempt_id=/request.json`;
   Quality responde con `authorizations/.../authorization.json|.sig` y `events/approved/f8/supervised/silver/.../execution_context.json` (rutas del run real).
3. **Daniela — convención de run_id** (`<fuente>-<fecha_lote>-<sha10>-<UTC>Z`, observada en el run real) y
   ruta Bronze `…/cotizaciones_<origen>_<YYYYMMDD>.json`.
4. **Quality/Daniela — señal de Silver publicado** (`SILVER_PUBLICADO_URI_TEMPLATE`, con `{run_id}`).
5. **Piero — contrato de `GOLD_WORKFLOW`**: recibe `{run_id, attempt_id, silver_recibo}` y deja
   `resultado_run.json` (esquema de `demo_incremental`) en `GOLD_RESULT_URI_TEMPLATE`.

## Despliegue (lo ejecuta infraestructura con las cuentas de servicio)

```bash
# Servicio de orquestación (privado)
gcloud run deploy bvl-orquestacion --source . --region southamerica-west1 --no-allow-unauthenticated \
  --service-account sa-bvl-orchestrator@bvl-analytics-2026.iam.gserviceaccount.com \
  --command uvicorn --args scripts.orquestacion.servicio:app,--host,0.0.0.0,--port,8080 \
  --set-env-vars "^|^POLITICA_QUALITY_REF={...}|RELEASE_SILVER_REF={...}"

# Workflow
gcloud workflows deploy bvl-ingesta-e2e --location southamerica-west1 --source workflows/bvl_ingesta_e2e.yaml \
  --service-account sa-bvl-orchestrator@bvl-analytics-2026.iam.gserviceaccount.com \
  --set-env-vars ORQUESTADOR_URL=https://<url-bvl-orquestacion>,MAX_ESPERA_QUALITY=120,GOLD_WORKFLOW=<wf-piero>,SILVER_PUBLICADO_URI_TEMPLATE=<…{run_id}…>,ML_MAIN_URI=<…/riesgo_main.py>,ML_PY_FILES=<…/bvl_ml.zip>,ML_MODEL_URI=<modelo>,ML_MODEL_VERSION=rf-bvl-gold-v3,ENABLE_FINAL_GOLD_WRITE=false

# Disparo automático al llegar un lote al landing
gcloud eventarc triggers create bvl-landing-cotizaciones --location southamerica-west1 \
  --event-filters type=google.cloud.storage.object.v1.finalized --event-filters bucket=bvl26-bronze-7f3a9c \
  --destination-workflow bvl-ingesta-e2e --destination-workflow-location southamerica-west1 \
  --service-account sa-bvl-orchestrator@bvl-analytics-2026.iam.gserviceaccount.com
```

Permisos de `sa-bvl-orchestrator`: leer `landing/` y crear en `bvl26-bronze-7f3a9c/<fuente>/run_id=*`;
crear en `bvl26-control-7f3a9c/{manifests/bronze,index/landing,requests}/` y leer `audit/`, `authorizations/`,
`events/approved/`, `version_registry/`, `manifests/silver/`; `roles/run.invoker` sobre `bvl-orquestacion`;
`roles/workflows.invoker` sobre `bvl-incremental-f8` y el workflow Gold; crear batches Dataproc con `actAs`
sobre `sa-bvl-ml`; leer metadatos de las tablas Gold (etiquetas).

## Resultado para el usuario

Con esto desplegado y las ratificaciones hechas, subir un JSON en la web basta: el lote avanza solo y la
pestaña Seguimiento muestra cada etapa; al confirmarse Gold en BigQuery, la web vacía sus cachés y
Mercado, Analítica y Predicciones muestran los datos nuevos y el antes vs. después.
