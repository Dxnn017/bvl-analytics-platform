# Entrega definitiva ML · Fase 8

Responsable: Matthew. Para: Daniela (integración F8), Piero (Gold), Liz (Quality/IAM).
Estado: **listo para integrar, no ejecutado en GCP** (no tengo permisos de despliegue ni he lanzado jobs cloud).

## 1. Rama, commit y ZIP

- Rama `Matt-core` · commit: el que indique `COMMIT.txt` dentro del ZIP (lo genera `python -m scripts.ml.entrega_f8`
  después del push y se niega si hay cambios sin commit).
- ZIP: `outputs/entrega_f8_ml/ENTREGA_F8_ML_<commit>.zip` con `release_ml/`, contratos, workflow, evidencias y `SHA256SUMS.txt`.
- Paquete Dataproc (determinista y con fin de línea LF: `python -m scripts.ml.empaquetar_dataproc` da el mismo SHA en Windows o Linux):

| Archivo | SHA-256 | Uso |
|---|---|---|
| `bvl_ml.zip` | `7c13bfcdd9e598a3beb28c0dae9eeedd3f1cbbe797bb051ffd89a8a220da6c53` | `pythonFileUris` |
| `riesgo_main.py` | `1c8470a81753753bf67598a0541556564f7dea59ede6573a2812c1ae2279eafc` | `mainPythonFileUri` |
| `MANIFIESTO_RELEASE_ML.json` | en el ZIP | commit + SHA de cada módulo |

Destino: `gs://bvl26-gold-7f3a9c/ml/codigo/commit=<commit>/` (lo sube quien tenga permiso).

## 2. Procesador ML productivo

`scripts/processing/riesgo.py` (Spark MLlib, Dataproc Serverless 2.2, cuenta `sa-bvl-ml`).

- Objetivo: clase del mayor |retorno diario| de los 5 días siguientes: BAJO < 1 %, MEDIO 1–2,5 %, ALTO ≥ 2,5 %.
- RandomForest de 24 árboles, profundidad 5, imputación por mediana ajustada solo con entrenamiento, semilla 42.
- Validación temporal: entrena hasta el 31/12/2024 y evalúa 2025 (18 967 casos).
- Métricas sobre Gold real `v01-gold-v3-20261128t175208z-067ad9ef`:
  - ALTO: precisión 57,9 %, recall 68,5 %, F1 0,63 (el baseline da 0); lift 1,88.
  - `volatilidad_20d_pct` explica el 79 % de la importancia.
  - Se excluyen `hhi_mercado_fecha` y los 5 ratios financieros porque están 100 % vacíos en el entrenamiento.
- Controles:
  - Antes de leer datos, compara `--gold` con la etiqueta `version_gold` de las 3 tablas y se detiene si no coinciden.
  - El modelo se guarda sin `overwrite`.
- **Ejecutor GCP** (`scripts/integration/ejecucion_ml.py`, correctivo de Liz). Antes de iniciar Spark:
  1. **Verificación criptográfica de la autorización dentro del ejecutor.**
     - Lee `authorization.json` y `.sig` fijados por generación y valida la firma con el verificador de Quality
       (`--verificador-quality` o `VERIFICADOR_QUALITY`).
     - Procesamiento exige `etapa: "ml"` y `enable_final_gold_write: false`.
     - Publicación exige `etapa: "ml_publicacion"` y `true`: una autorización de procesamiento **no** sirve para publicar.
     - Sin verificador, con firma inválida o con contenido incorrecto, el job termina sin leer ni escribir nada.
  2. **Paquete vinculado a la solicitud firmada.**
     - La autorización cita el `sha256` de la solicitud, y la solicitud fija `paquete_ml.modulos`, tomado del
       `MANIFIESTO_RELEASE_ML.json` publicado.
     - El ejecutor calcula el SHA de los módulos que **realmente** está ejecutando y se detiene si difieren.
     - También exige que `--gold` coincida con las `versiones_gold` de la solicitud.
     - **Modelo exacto.** La solicitud fija `modelo`:
       - `{modo: "carga", uri, huella}`: la huella cubre todos los objetos del modelo en GCS (nombre, generación,
         tamaño y CRC32C);
       - `{modo: "entrenamiento", uri_destino}`: el destino exacto del entrenamiento inicial.
       El ejecutor recalcula la huella antes de cargar el modelo. Si se añadió, quitó o reescribió cualquier objeto,
       o si el modelo o el modo no son los autorizados, se detiene.
     - **Checkpoint autorizado para publicación.** La solicitud de publicación fija `checkpoint_autorizado`:
       `result.json` y `reporte.json` del intento de procesamiento (generación y SHA) y la huella de su Parquet.
       La publicación **no ejecuta Spark ni recalcula nada**. Verifica ese checkpoint exacto (cualquier cambio de
       generación, SHA u objeto Parquet la rechaza) y publica ese mismo Parquet.
  3. **Sin duplicados y con recuperación persistente** en `gs://bvl26-control-7f3a9c/audit/ml/run_id=/attempt_id=/`:
     - `claim.json` (create-only): el intento queda ligado a una sola autorización y a unos parámetros; otro claim
       distinto se rechaza.
     - `result.json` (create-only): si existe, el intento ya terminó y se devuelve sin recalcular.
     - `reporte.json` (create-only): checkpoint con la carpeta Parquet de predicciones. Al reanudar no se recalcula,
       y si el modelo de ese intento ya se guardó, se carga en lugar de reentrenar.
     - Cada job BigQuery lleva un `job_id` determinista `bvl_ml_<run>_a<att>_<paso>`. Si ya existe (409), se recupera
       con `get_job` y se espera su resultado; nunca se lanza dos veces.
     - Un job terminado con error exige un intento nuevo, con su propia autorización.
- Corrección de esta entrega: en modo incremental, las variables del reporte e importancias ahora se toman del modelo
  cargado. Antes se etiquetaban con la lista completa y quedaban desplazadas.

## 3. Contrato de integración Gold → ML

Archivo: `config/contrato_gold_ml_v1.json`. Lo propone ML y lo deben ratificar Piero y Quality.

1. **Puerta Gold.** El orquestador lee el `resultado_run.json` final de Gold, fijado por generación y SHA.
   - Exige `PUBLISHED`, `run_id` exacto y los 4 booleanos `is True`.
   - Verifica las etiquetas `version_gold` de **los tres** productos con la regla de Gold T22 (`versiones_esperadas` de Piero):
     - `mercado_valor_diario` debe tener `applied_gold_version`;
     - `actividad_sab_diaria` y `empresa_trimestre` deben conservar `previous_gold_version`;
     - si el resultado declara versiones por producto, se exigen exactamente esas.
     Las tres tablas **no** comparten la versión aplicada.
   - El resultado de Gold publica `ml_execution_allowed=false` y `ml_requires_separate_authorization=true`, así que esa
     bandera **no** es la puerta: ML exige la autorización separada (punto 2).
2. **Autorización ML.**
   - El orquestador deja la solicitud create-only en
     `requests/recurrent/ml/run_id=<run>/attempt_id=<ml>/request.json`. Fija el resultado Gold, sus versiones y el
     paquete ML: commit, manifiesto (generación y SHA) y SHA de cada módulo, leídos de `ML_PAQUETE_MANIFIESTO_URI`.
     Sin paquete fijado no hay solicitud.
   - Procesamiento: la solicitud incluye `modelo_uri` y `modelo_version` (los manda el workflow). El servicio calcula la
     huella del modelo o, si `modelo_uri` va vacío, el destino del entrenamiento inicial.
   - La publicación final se pide con `publicar: true` e `intento_procesamiento`: es otra solicitud y otro intento
     (`etapa: "ml_publicacion"`). El servicio fija el checkpoint de ese intento solo si terminó en `PROCESADO` y su
     Parquet no cambió.
   - Quality responde con `authorizations/ml/run_id=<run>/attempt_id=<ml>/authorization.json` + `.sig`.
   - El orquestador **acredita el control de Quality**; que el objeto exista no basta. Exige:
     - `run_id` y `attempt_id` exactos, `etapa: "ml"` y `decision: "AUTORIZADA"`;
     - `emitida_por` y un `valida_hasta` vigente;
     - `enable_final_gold_write: false`;
     - `solicitud.sha256` igual al SHA de la solicitud de ese intento;
     - la firma `.sig` verificada con `VERIFICADOR_QUALITY`.
     Si algo no cumple, responde `NO_AUTORIZADO` con el motivo y el ML no corre. Sin verificador configurado, nunca autoriza.
   - El workflow espera hasta `MAX_ESPERA_QUALITY` y, si no llega, termina con `reanudable: true`.
   - Cuando aparece el `.sig` en el bucket de control, el mismo trigger reanuda el run.
   - Al reanudar no se repiten Bronze, Silver ni Gold, se reutiliza el mismo intento ML y un `batchId` existente
     (409) se consulta en lugar de relanzarse.
3. **Identificadores.**
   - Se mantiene el mismo `run_id`.
   - Intento ML: `ml-bvl-<UTC>Z`.
   - `batchId`: `ml-<últimos 42 del run>-<últimos 16 del intento>` (≤ 63 caracteres).

## 4. Comandos y parámetros

Integrado en `workflows/bvl_ingesta_e2e.yaml`, subworkflow `ml_riesgo`, como un solo bloque desde la carga hasta el ML.
Variables del workflow:

| Variable | Valor |
|---|---|
| `ML_MAIN_URI` | `gs://bvl26-gold-7f3a9c/ml/codigo/commit=<commit>/riesgo_main.py` |
| `ML_PY_FILES` | `gs://bvl26-gold-7f3a9c/ml/codigo/commit=<commit>/bvl_ml.zip`, más el paquete del verificador de Quality, separados por coma |
| `ML_VERIFICADOR_QUALITY` | `modulo:funcion` del verificador KMS de Quality; sin él el job no corre |
| `ML_MODEL_VERSION` | `rf-bvl-gold-v3` |
| `ML_MODEL_URI` | **vacía la primera vez** (entrena el modelo oficial); después, la ruta del modelo guardado |
| `ML_SPLIT` | `2024-12-31` (valor por defecto) |

Variable del servicio de orquestación: `ML_PAQUETE_MANIFIESTO_URI=gs://bvl26-gold-7f3a9c/ml/codigo/commit=<commit>/MANIFIESTO_RELEASE_ML.json`.

Ejecución manual equivalente, por ejemplo para la primera corrida autorizada:

```bash
gcloud dataproc batches submit pyspark gs://bvl26-gold-7f3a9c/ml/codigo/commit=<commit>/riesgo_main.py \
  --project bvl-analytics-2026 --region southamerica-west1 --version 2.2 \
  --batch ml-<run42>-<att16> --service-account sa-bvl-ml@bvl-analytics-2026.iam.gserviceaccount.com \
  --py-files gs://bvl26-gold-7f3a9c/ml/codigo/commit=<commit>/bvl_ml.zip,<zip del verificador de Quality> \
  -- --env gcp --version rf-bvl-gold-v3 --split 2024-12-31 --gold <v_mercado> <v_sab> <v_empresa> \
     --run-id <run_id> --attempt-id ml-bvl-<UTC>Z --enable-final-gold-write false \
     --verificador-quality <modulo:funcion>
# --gold debe ser exactamente versiones_gold de la solicitud firmada (mercado = aplicada; SAB y empresa = anterior).
# Corridas incrementales: añadir  --load-model --model gs://bvl26-gold-7f3a9c/ml/modelos/rf-bvl-gold-v3/<run>_attempt_<att>
```

Publicación final ML: es otra ejecución con un intento nuevo, autorizado por Quality para publicar, y
`--enable-final-gold-write true`. El modelo y Gold son los mismos y las predicciones son deterministas.

## 5. Contratos de escritura de resultados

**GCS de trabajo** (create-only, sin borrar):
- Predicciones en Parquet: `gs://bvl26-gold-7f3a9c/ml/staging/run_id=<run>/attempt_id=<att>/escritura=<uuid>/`.
- Auditoría del intento: `gs://bvl26-control-7f3a9c/audit/ml/run_id=<run>/attempt_id=<att>/claim.json`, `reporte.json` y
  `result.json`. Este último incluye los `job_id`, las referencias de autorización y solicitud y el commit del paquete.

**BigQuery staging** (se carga desde el Parquet con jobs deterministas; expira en 7 días):
- `ml_analytics_staging.ml_pred_<run>_a<attempt>`: predicciones, misma estructura que `ml_predicciones_riesgo`.
- `ml_analytics_staging.ml_corridas_<run>_a<attempt>`: una fila con estado `PROCESADO` y los conteos contra Gold.

**BigQuery final** (solo con `--enable-final-gold-write true`), en una sola transacción:
1. `INSERT` en `gold_analytics.ml_corridas_registro` con estado `PUBLICADO`.
2. `MERGE` en `gold_analytics.ml_predicciones_riesgo`:
   - clave `(nemonico, fecha_corte, horizonte_dias, modelo_version)`;
   - actualiza solo si cambia `hash_features_entrada` o las versiones Gold.

Las tres columnas `attempt_id`, `metricas_json` y `modelo_uri` las **verifiqué en BigQuery** el 29/11/2026.
Las dos tablas están vacías. DDL de referencia: `config/salidas_ml.sql`.

**GCS:**
- Modelo: `gs://bvl26-gold-7f3a9c/ml/modelos/<version>/<run>_attempt_<att>/`, create-only, solo al entrenar.
- Código: `gs://bvl26-gold-7f3a9c/ml/codigo/commit=<commit>/`.
- Solicitudes y autorizaciones: en `gs://bvl26-control-7f3a9c/` (rutas del punto 3).

**Contenido de `metricas_json`:**
- matrices del modelo y del baseline;
- importancias;
- variables usadas y excluidas;
- umbrales, corte temporal y algoritmo.

## 6. IAM pendiente (lo otorga Liz; no he modificado IAM)

| Cuenta | Permiso | Alcance |
|---|---|---|
| `sa-bvl-ml` | `roles/dataproc.worker`, `roles/bigquery.jobUser`, `roles/bigquery.readSessionUser` | proyecto |
| `sa-bvl-ml` | `roles/bigquery.dataViewer` (lee datos y la etiqueta `version_gold`) | dataset `gold_analytics` |
| `sa-bvl-ml` | `roles/bigquery.dataEditor` | dataset `ml_analytics_staging` |
| `sa-bvl-ml` | `roles/bigquery.dataEditor` **solo cuando se autorice la publicación final** | tablas `ml_predicciones_riesgo` y `ml_corridas_registro` |
| `sa-bvl-ml` | lectura de objetos; creación sin borrado en `ml/modelos/` y `ml/staging/` | `gs://bvl26-gold-7f3a9c/ml/` |
| `sa-bvl-ml` | leer `authorizations/ml/` y `requests/recurrent/ml/`; crear (sin borrar ni sobrescribir) en `audit/ml/` | `gs://bvl26-control-7f3a9c` |
| `sa-bvl-ml` | uso de la clave KMS de verificación (lo define Quality) | KMS |
| `sa-bvl-orchestrator` | crear y consultar batches Dataproc + `roles/iam.serviceAccountUser` | `sa-bvl-ml` |
| `sa-bvl-orchestrator` | crear en `requests/recurrent/ml/`; leer `authorizations/ml/` y el manifiesto en `ml/codigo/` | `gs://bvl26-control-7f3a9c`, `gs://bvl26-gold-7f3a9c` |
| `sa-bvl-quality` | escribir `authorizations/ml/…/authorization.json` + `.sig` | `gs://bvl26-control-7f3a9c` |
| Red | subred de `southamerica-west1` con Private Google Access | requisito de Dataproc Serverless |

Para subir el paquete a `ml/codigo/` y desplegar la App, también se necesita que Liz suba los archivos o me asigne
los roles de despliegue (ver `docs/despliegue/CLOUD_RUN_BACKEND.md`).

## 7. Evidencias

- `docs/evidencias/pytest.txt`: 170 pruebas pasan.
- `tests/test_ejecucion_ml.py` cubre:
  - firma obligatoria y contenido de la autorización;
  - paquete distinto y versiones Gold;
  - modelo alterado (objeto nuevo, reescrito o quitado), otro modelo y destino de entrenamiento;
  - intento repetido, caída y recuperación de jobs por 409, y job con error;
  - publicación del checkpoint exacto sin recalcular, y checkpoint alterado (Parquet, `reporte.json` o `result.json`).
- `tests/test_ejecucion_ml.py` depende de `tests/test_orquestacion.py`; los dos van en el ZIP. Cubren orquestación, reanudación, solicitud y autorización ML,
  F8, analítica, ML local y backend, más el rechazo de autorizaciones y recibos sin firma o con contenido incorrecto.
- `docs/evidencias/ml_scoring_gold_real.json` y `.txt`: modo incremental (`--load-model`) sobre la copia de Gold real.
  - Reproduce F1 ALTO 0,6276.
  - Genera 23 921 predicciones (ALTO 9 066, MEDIO 6 473, BAJO 8 382) y 1 registro `PROCESADO`.
- Workflow validado: 42 pasos en `main` y 7 en `ml_riesgo`, sin saltos rotos.

## 8. Pendiente antes de la primera corrida en GCP

1. Piero y Quality ratifican `config/contrato_gold_ml_v1.json`, sobre todo las rutas `requests/` y `authorizations/ml/`.
2. Liz otorga los permisos IAM del punto 6 y sube el paquete a `ml/codigo/commit=<commit>/`.
3. En la primera corrida se debe verificar que la imagen 2.2 trae `google-cloud-bigquery` y `google-cloud-storage`.
   Si faltan, el job se detiene antes de leer o escribir nada.
4. Primera corrida autorizada con `ML_MODEL_URI` vacía, que entrena el modelo oficial. Luego se fija
   `ML_MODEL_URI` con la ruta resultante.
