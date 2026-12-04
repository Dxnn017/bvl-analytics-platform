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

## Correcciones v2 (revisión de Daniela, Piero y Liz)

| Observación | Corrección aplicada |
|---|---|
| El manifest pendiente no podía aprobarse después (create-only) | Dos objetos inmutables: `candidate.json` (siempre, nunca aprobado) y `manifest.json` oficial, creado solo tras la aprobación verificada; fija el candidato por uri + generación + SHA |
| Un reintento tras fallo parcial cambiaba `creado_utc` | Todo documento se reconstruye con el `creado_utc` del claim: el reintento produce bytes idénticos (probado cortando en cada etapa) |
| `quality_approved=true` solo porque la política diga «APROBADA» | Exige la política y su firma fijadas, verificadas por el verificador de Quality (KMS); vinculada a `emitida_por`, `version` y vigencia al recibir el lote. Sin verificador configurado, nada se aprueba |
| Índice con `attempt_id: null` | Índice solo de identidad (sin intentos ni estado); los estados salen del manifest oficial y de los recibos |
| Gold se lanzaba si existía un objeto | `/verificar-publicacion-silver`: recibo con el `run_id` exacto, `publicado is True`, versión Silver = vigente en el registro, fijado por generación + SHA |
| ML con controles débiles | Gold se verifica desde su `resultado_run.json` final (no desde la respuesta del workflow): PUBLISHED, run/attempt exactos, cuatro booleanos `is True`, versión = etiqueta; ML además exige autorización ML separada de Quality (solicitud create-only, espera reanudable; `ml_execution_allowed` de Gold es false y no es la puerta); `--enable-final-gold-write false` fijo |
| Intentos | Un `run_id`; intentos `silver-bvl-…`, `gold-bvl-…`, `ml-bvl-…` |
| Seguimiento web | `is True` estricto, `run_id` exacto, `status == PUBLISHED` y conciliación |
| Prueba BVL | Lote BVL representativo (MetadatosFuente, moneda S/ y US$, campos derivados) validado con `cotizaciones_gcs_f8_io.verify_context` |

Gold: `GOLD_WORKFLOW=bvl-gold-incremental-f8` y `GOLD_RESULT_URI_TEMPLATE=gs://bvl26-control-7f3a9c/audit/gold/run_id={run_id}/resultado_run.json` (propuesta de Piero, pendiente de Liz).

## Qué debe ratificar el equipo

1. **Quality — política recurrente** (`BVL-QUALITY-POLITICA-RECURRENTE-COTIZACIONES-v1`) y su firma, fijadas
   por uri + generación + SHA en `POLITICA_QUALITY_REF` (`uri, generation, sha256, signature_uri,
   signature_generation, signature_sha256`): `{schema_version, estado: "APROBADA", emitida_por, version, datasets,
   vigente_desde_utc, vigente_hasta_utc, max_bytes_por_lote, max_registros_por_lote}`, más el **verificador** de la
   firma, que Quality conecta sin tocar código con `VERIFICADOR_QUALITY=paquete.modulo:funcion`
   (`funcion(politica_bytes, firma_bytes, politica_dict) -> bool`, p. ej. sobre `f8_quality_verifier`/KMS). Sin ambos,
   el lote queda como candidato Bronze; `GET /salud` del servicio informa `promocion_automatica_habilitada`.
   Recibo de publicación Silver (`SILVER_PUBLICACION_URI_TEMPLATE`): `{run_id, publicado: true, silver_version}`.
   Autorización ML: `authorizations/ml/run_id=/attempt_id=/authorization.json|.sig`.
2. **Quality — solicitud de autorización**: `requests/recurrent/silver/cotizaciones/run_id=/attempt_id=/request.json`;
   Quality responde con `authorizations/.../authorization.json|.sig` y `events/approved/f8/supervised/silver/.../execution_context.json` (rutas del run real).
3. **Daniela — convención de run_id** (`<fuente>-<fecha_lote>-<sha10>-<UTC>Z`, observada en el run real) y
   ruta Bronze `…/cotizaciones_<origen>_<YYYYMMDD>.json`.
4. **Quality — autenticidad del recibo de publicación Silver** (`SILVER_PUBLICACION_URI_TEMPLATE`, con `{run_id}`):
   quién lo escribe, con qué cuenta y si va firmado. El orquestador ya exige `run_id` exacto, `publicado: true`
   y versión = la vigente en el registro, fijado por generación + SHA; además `emitida_por` y la firma
   `<recibo>.sig` verificada con `VERIFICADOR_QUALITY` (sin verificador no se acredita la publicación).
   La autorización ML exige lo mismo y su contenido (ver `docs/ml/ENTREGA_F8_ML.md` §3).
5. **Piero — contrato de `GOLD_WORKFLOW`**: recibe `{run_id, attempt_id, silver_recibo}` y deja
   `resultado_run.json` (esquema de `demo_incremental`) en `GOLD_RESULT_URI_TEMPLATE`.

## Despliegue (lo ejecuta infraestructura con las cuentas de servicio)

```bash
# Servicio de orquestación (privado)
gcloud run deploy bvl-orquestacion --source . --region southamerica-west1 --no-allow-unauthenticated \
  --service-account sa-bvl-orchestrator@bvl-analytics-2026.iam.gserviceaccount.com \
  --command uvicorn --args scripts.orquestacion.servicio:app,--host,0.0.0.0,--port,8080 \
  --set-env-vars "^|^POLITICA_QUALITY_REF={...}|VERIFICADOR_QUALITY=<modulo:funcion>|RELEASE_SILVER_REF={...}|SILVER_PUBLICACION_URI_TEMPLATE=gs://bvl26-control-7f3a9c/<ruta>/run_id={run_id}/<recibo>.json|GOLD_RESULT_URI_TEMPLATE=gs://bvl26-control-7f3a9c/audit/gold/run_id={run_id}/resultado_run.json"

# Workflow
gcloud workflows deploy bvl-ingesta-e2e --location southamerica-west1 --source workflows/bvl_ingesta_e2e.yaml \
  --service-account sa-bvl-orchestrator@bvl-analytics-2026.iam.gserviceaccount.com \
  --set-env-vars ORQUESTADOR_URL=https://<url-bvl-orquestacion>,MAX_ESPERA_QUALITY=120,GOLD_WORKFLOW=bvl-gold-incremental-f8,ML_MAIN_URI=<…/riesgo_main.py>,ML_PY_FILES=<…/bvl_ml.zip>,ML_MODEL_URI=<modelo>,ML_MODEL_VERSION=rf-bvl-gold-v3

# Disparo automático al llegar un lote al landing
gcloud eventarc triggers create bvl-landing-cotizaciones --location southamerica-west1 \
  --event-filters type=google.cloud.storage.object.v1.finalized --event-filters bucket=bvl26-bronze-7f3a9c \
  --destination-workflow bvl-ingesta-e2e --destination-workflow-location southamerica-west1 \
  --service-account sa-bvl-orchestrator@bvl-analytics-2026.iam.gserviceaccount.com

# Reanudación automática: cuando Quality crea el manifest Bronze oficial, el mismo workflow retoma ese run
gcloud eventarc triggers create bvl-bronze-aprobado --location southamerica-west1 \
  --event-filters type=google.cloud.storage.object.v1.finalized --event-filters bucket=bvl26-control-7f3a9c \
  --destination-workflow bvl-ingesta-e2e --destination-workflow-location southamerica-west1 \
  --service-account sa-bvl-orchestrator@bvl-analytics-2026.iam.gserviceaccount.com

# Reanudación manual de un run (idempotente: no repite Bronze, Silver con recibo ni Gold verificado)
gcloud workflows run bvl-ingesta-e2e --location southamerica-west1 --data '{"run_id":"<run_id>"}'
```

**Reanudación (v3).** El workflow acepta tres entradas: lote nuevo en el landing, manifest Bronze oficial recién
creado (reanuda solo) o `{run_id}` manual. Desde `reanudar` todo es idempotente: Bronze no se re-promueve; si ya
hay un recibo Silver `STAGING_VALIDADO_NO_PUBLICADO` se reutiliza su intento, `SIN_CAMBIOS`/`BLOQUEADO`/`FALLO`
terminan sin reintentar (conciliación de Quality); si ya existe el resultado final de Gold verificado, Gold no se
vuelve a ejecutar. Las esperas de Quality devuelven `reanudable: true`.

Permisos de `sa-bvl-orchestrator`: leer `landing/` y crear en `bvl26-bronze-7f3a9c/<fuente>/run_id=*`;
crear en `bvl26-control-7f3a9c/{manifests/bronze,index/landing,requests}/` y leer `audit/`, `authorizations/`,
`events/approved/`, `version_registry/`, `manifests/silver/`; `roles/run.invoker` sobre `bvl-orquestacion`;
`roles/workflows.invoker` sobre `bvl-incremental-f8` y el workflow Gold; crear batches Dataproc con `actAs`
sobre `sa-bvl-ml`; leer metadatos de las tablas Gold (etiquetas).

## Resultado para el usuario

Con esto desplegado y las ratificaciones hechas, subir un JSON en la web basta: el lote avanza solo y la
pestaña Seguimiento muestra cada etapa; al confirmarse Gold en BigQuery, la web vacía sus cachés y
Mercado, Analítica y Predicciones muestran los datos nuevos y el antes vs. después.
