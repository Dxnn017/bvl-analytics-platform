# Bloque 6: reanudación solo de ML

Gold ya está publicado y la reserva liberada (Bloque 5). Solo falta ML. El primer batch ML (`ml-bvl-20261130T091046Z`) falló en Dataproc con `ModuleNotFoundError: No module named 'numpy'`. Murió al importar, antes de reclamar el intento: no dejó nada en `audit/ml`, ni modelo, ni staging.

## Imagen runtime corregida (`ops/dataproc_ml_runtime/`)

`gold-ml-runtime@sha256:470abdd576ccb0807a237bd487242d79ab496d17bbec9d54242b41755c62a106` (tag `ml-numpy-20261130`).

Es la imagen anterior (`f72afefd…`) más una sola capa en `/opt/f8-venv`, con `numpy==1.26.4`, `pandas==2.2.3`, `pytz`/`tzdata` y `pyarrow==17.0.0`. Hace falta bajar pyarrow porque la versión 26 exige NumPy 2, y PySpark 3.5 exige `numpy<2`. Usuario, PATH y `PYSPARK_PYTHON` quedan iguales.

Las pruebas usan el mismo intérprete `/opt/f8-venv/bin/python` (evidencia en `docs/evidencias/ml_runtime_numpy/`):
- `pip check` no reporta problemas.
- `prueba_imports.py` importa los 25 módulos: `pyspark.ml`, numpy, pandas, el paquete `bvl_ml.zip` y el verificador Quality, con los hashes del manifiesto de ae4ff67.
- La misma prueba sobre la imagen anterior reproduce el error de numpy.
- El pipeline completo (`riesgo_main.py` del release, Spark local, Gold real) entrena, evalúa, guarda el modelo y escribe staging, y termina con exit 0.

`Dockerfile.prueba` solo agrega Java y PySpark para esa prueba; no se publica. Dataproc aporta Spark y Java en ejecución.

## Script `reanudar_fase8_002_ml.py`

Se genera desde el del Bloque 5 (`14ead4ce…`, commit 4461a37) con estos cambios exactos:
1. **`main()` solo de ML.**
   - Comprueba con `verificar_checkpoint()` que persistir y liberar están COMPLETAS y que el resultado oficial Gold está firmado y es v02 con 110 255 filas.
   - Comprueba que la imagen nueva existe en Artifact Registry.
   - Retira los permisos temporales que dejó la sesión fallida: los 9 renovados y los de ML.
   - Ejecuta `finish_ml()` con intentos nuevos.
2. **`ml_previo_ok()`:** admite como ML previo solo el intento fallido. Exige que su batch esté FAILED por numpy con la imagen anterior, y que no exista `audit/ml`, modelo ni staging.
3. **Vista `FULL` del workflow:** `verificar_checkpoint()` lista las ejecuciones del workflow con `view=FULL`. La vista básica omite `argument`, y sin él no se puede reconocer que persistir está COMPLETA. Es un defecto del Bloque 5 que encontró la simulación real.
4. **`finish_ml()`:** el batch usa `ML_IMAGE`, y la solicitud que firma Quality cita `imagen_runtime_ml`.

No ejecuta ni firma nada de Gold. Lo que sigue pidiendo confirmación es:
- `FIRMAR_ML_PROCESAR` y `EJECUTAR_ML_PROCESAR`;
- `FIRMAR_ML_PUBLICAR` y `EJECUTAR_ML_PUBLICAR`;
- `SIN_PERMISOS_RECOVERY02`, solo si no queda ningún binding Recovery 02.

```bash
BVL_F8_SIMULAR=1 BVL_F8_RENOVAR_HASTA=<UTC +2h..+6h> python3 reanudar_fase8_002_ml.py   # simulación
BVL_F8_RENOVAR_HASTA=<UTC +2h..+6h> python3 reanudar_fase8_002_ml.py                    # ejecución
```

La simulación se detiene en el primer cambio de IAM de ML (el primer `grant`), sin haber escrito nada.

## Web

Cuando ML está publicado, `python ops/web/desplegar_web.py <imagen> --aplicar --publico --ml-oficial` despliega sin `BVL_ML_LOCAL`. Antes verifica que BigQuery tenga al menos una corrida `PUBLICADO` y predicciones. El `Dockerfile` ya no empaqueta `ml_web/`.
