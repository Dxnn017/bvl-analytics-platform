# Contrato del job ML (Spark MLlib) para Dataproc Serverless

Estado: listo para integrar. **No desplegado.** Responsable: Matthew. Integra: Piero (workflow).

## Qué hace

Para cada valor (`nemonico`) y fecha predice la clase del **mayor |retorno diario| de los 5 días
calendario siguientes**: BAJO (< 1 %), MEDIO (1–2,5 %) o ALTO (≥ 2,5 %). RandomForest (24 árboles,
profundidad 5, imputación por mediana ajustada solo con entrenamiento). Validación temporal.

Evaluación sobre Gold real `v01-gold-v3-20261128t175208z-067ad9ef` (entrena hasta 2024-12-31, evalúa 2025,
18 967 casos): ALTO precisión 57,9 %, recall 68,5 %, F1 0,63 (baseline 0); exactitud 60,5 %; lift 1,88.
La volatilidad de 20 días explica el 79 % de la importancia.

## Paquete

```bash
python -m scripts.ml.empaquetar_dataproc        # outputs/tmp/release_ml/ (ZIP determinista + manifiesto SHA-256)
gcloud storage cp outputs/tmp/release_ml/* gs://bvl26-gold-7f3a9c/ml/codigo/commit=<commit>/   # quien tenga permiso
```

| Archivo | Uso en Dataproc |
|---|---|
| `riesgo_main.py` | `mainPythonFileUri` |
| `bvl_ml.zip` | `pythonFileUris` |
| `MANIFIESTO_RELEASE_ML.json` | commit, SHA-256 de cada archivo y módulo |

Runtime 2.2 (PySpark 3.5, conector Spark-BigQuery incluido). Verificar que la imagen tenga
`google-cloud-bigquery` (lo usa el registro y la verificación de versiones); si no, imagen propia.

## Entrada (argumentos)

| Argumento | Valor |
|---|---|
| `--env` | `gcp` |
| `--load-model --model <uri>` | modelo oficial entrenado (corridas incrementales) |
| `--version` | versión del modelo, p. ej. `rf-bvl-gold-v3` |
| `--gold <mercado> <sab> <empresa>` | versiones Gold **oficiales**; el job las compara con la etiqueta `version_gold` de cada tabla y se detiene si difieren |
| `--run-id`, `--attempt-id` | los del lote (hasta 91 caracteres; letras, dígitos, `-`, `_`) |
| `--enable-final-gold-write` | `true`/`false`, lo fija el workflow (`ENABLE_FINAL_GOLD_WRITE`), nunca la App |

Cuenta: `sa-bvl-ml` (lee Gold, escribe `ml_analytics_staging` y `gs://bvl26-gold-7f3a9c/ml/modelos/`).
El `batchId` de Dataproc debe tener ≤ 63 caracteres en minúsculas: el workflow usa
`ml-<últimos 50 del run_id>-<últimos 8 del attempt>`.

Entrenamiento inicial del modelo oficial (una vez): mismos argumentos sin `--load-model --model`;
el destino se calcula como `gs://bvl26-gold-7f3a9c/ml/modelos/<version>/<run_id>_attempt_<attempt>/` (nunca sobrescribe).

## Salida

- Staging (siempre): `ml_analytics_staging.ml_pred_<run>_a<attempt>` y `ml_corridas_<run>_a<attempt>`,
  creadas con `errorifexists` (sin borrar nada).
- Publicación final (solo con `--enable-final-gold-write true`): transacción INSERT en
  `gold_analytics.ml_corridas_registro` + MERGE en `ml_predicciones_riesgo`. Requiere el `ALTER`
  de `config/salidas_ml.sql` (attempt_id, metricas_json, modelo_uri).
- `metricas_json` incluye matrices modelo/baseline, importancias, variables usadas y excluidas.
- La web lee estas tablas por `run_id`: «Procesado» con staging, «Publicado» con el registro Gold.

## Estado del modelo oficial

- **Aún no hay modelo oficial en GCS.** El modelo entrenado y evaluado sobre Gold real existe solo en local
  (`outputs/tmp/ml_gold_real/`, run `local-20261129T111822Z`). El entrenamiento oficial debe correr en Dataproc con
  `sa-bvl-ml` (una vez, autorizado) y quedará en `gs://bvl26-gold-7f3a9c/ml/modelos/rf-bvl-gold-v3/<run_id>_attempt_<attempt>/`.
- Paquete actual: `bvl_ml.zip` SHA-256 `331c7b7d74a13479e7d48b5990ef8cb036b77ecb79fe808f070c3df8c66a1045`,
  `riesgo_main.py` SHA-256 `1c8470a81753753bf67598a0541556564f7dea59ede6573a2812c1ae2279eafc` (determinista:
  `python -m scripts.ml.empaquetar_dataproc` lo reproduce; la ruta GCS lleva el commit).

## Reglas de ejecución (contrato Gold v2)

- ML se lanza SOLO después de verificar el resultado final de Gold (PUBLISHED, `quality_verified`,
  `bigquery_committed`, `reconciliation_verified`, `visible_as_production` en `true`, versión = etiqueta) y con
  la autorización ML separada de Quality (`authorizations/ml/run_id=/attempt_id=/`); Gold publica `ml_execution_allowed=false`, que no es la puerta. Detalle: `docs/ml/ENTREGA_F8_ML.md`.
- Mismo `run_id`; intento propio `ml-bvl-<UTC>Z`. `--enable-final-gold-write false` hasta autorización independiente.
- No reprocesa histórico: `--load-model` con el modelo oficial puntúa el Gold vigente.

## Integración en el workflow

Subworkflow `ml_riesgo` en `workflows/bvl_ingesta_e2e.yaml`: recibe las versiones Gold ya verificadas
(`/verificar-gold`, que las lee de las etiquetas `version_gold`), lanza el batch con
`--enable-final-gold-write false`, espera su estado y devuelve `{estado, batch, versiones_gold}`.
Variables: `ML_MAIN_URI`, `ML_PY_FILES`, `ML_MODEL_URI`, `ML_MODEL_VERSION`.
