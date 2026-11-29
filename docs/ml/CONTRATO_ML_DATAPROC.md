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

## Integración en el workflow

Subworkflow `ml_riesgo` en `workflows/bvl_ingesta_e2e.yaml`: lee las etiquetas `version_gold` de las
tres tablas, lanza el batch, espera su estado y devuelve `{estado, batch, versiones_gold}`.
Variables: `ML_MAIN_URI`, `ML_PY_FILES`, `ML_MODEL_URI`, `ML_MODEL_VERSION`, `ENABLE_FINAL_GOLD_WRITE`.
