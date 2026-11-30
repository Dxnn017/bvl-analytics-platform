# Bloque 5: reanudación del cierre F8 desde persistir

Lo ejecuta Quality (Lizeth) con su cuenta, su firma KMS y los mismos archivos locales del Bloque 4:
`REFERENCIAS_*`, `quality_public.pem`, `renovacion_bloque4/` y `correccion_build_01/build_context`.

Reutiliza las etapas ya completadas sin volver a ejecutarlas: **exclusion, bigquery (LOAD y MERGE), transferir, registro, etiquetas y reconciliar** (esta última vía Recovery 03). Solo quedan **persistir, liberar la reserva, procesar ML y publicar ML**. Cada una lleva su propia confirmación y su propia firma KMS.

## Archivos

| Archivo | Qué es |
|---|---|
| `reanudar_fase8_002_persistir.py` | Script a ejecutar (generado) |
| `generar_reanudacion.py` | Lo regenera desde `cerrar_fase8_002_bloque4.py` (SHA `7a0f021b…`, commit 85b51f7) |
| `fragmento_reanudacion.py` | Nuevo `main()` y sus funciones; es lo único que cambia frente al Bloque 4 |
| `simular_checkpoint_real.py` | Simulación de solo lectura contra GCS, BigQuery, Cloud Run y Workflows reales |

Quedan **idénticos al Bloque 4**, comprobado por prueba:
- `finish_ml` (ML), `stagejob`, `runjob`, `cloud_job`;
- `signed`, `create`, `grant`, `revoke`;
- `retirar_recovery02`, `run_iam`, adapter v2 y `BOOT_ORIGINAL`.

## Uso

```bash
# 1. Simulación: sin IAM, KMS, escrituras ni ejecuciones; llega hasta el primer envío a Cloud Run
BVL_F8_SIMULAR=1 BVL_F8_RENOVAR_HASTA=2026-11-30T20:00:00Z python3 reanudar_fase8_002_persistir.py

# 2. Ejecución supervisada (pide RENOVAR_PERMISOS, AUTORIZAR_PERSISTIR, AUTORIZAR_LIBERAR_RESERVA,
#    FIRMAR/EJECUTAR_ML_PROCESAR y FIRMAR/EJECUTAR_ML_PUBLICAR)
BVL_F8_RENOVAR_HASTA=2026-11-30T20:00:00Z python3 reanudar_fase8_002_persistir.py

# Opcional: detenerse limpiamente tras una etapa (retira los permisos renovados)
BVL_F8_DETENER_EN=persistir   # o liberar
```

`BVL_F8_RENOVAR_HASTA` es el nuevo vencimiento IAM. Debe caer entre 2 h y 8 h desde el arranque.

## Estado reanudable

`verificar_checkpoint()` es de solo lectura y clasifica cada etapa pendiente:

| Etapa | PENDIENTE (se ejecuta) | COMPLETA (se reutiliza) | Cualquier otra combinación |
|---|---|---|---|
| persistir | Sin claim, recibo, `resultado_run.json`, job, autorizaciones nuevas ni ejecución extra del workflow | Todo lo anterior presente, recibo `SIGNED_FINAL_RESULT_PERSISTED` ligado a la entrada firmada | **Se detiene**, sin reenviar |
| liberar | `active.json` presente, sin `release/`, job ni autorización | Lock eliminado, recibo `GOLD_LOCK_RELEASED_CLAIM_PRESERVED` | **Se detiene** |
| ML | Nada en `audit/ml`, `authorizations/ml` ni `requests/recurrent/ml`; tablas `ml_*` vacías | — | **Se detiene** |

**Reutilización:** se aceptan como completadas las etapas cuyos 29 objetos coinciden con la generación y el SHA-256 fijados en `PINS`:
- claims y recibos de las 6 etapas;
- recibos de Recovery 02 y Recovery 03;
- entradas firmadas;
- `registry_reference.json` y `current.json`.

Además deben cumplirse estas condiciones:
- cada entrada firmada verifica con la clave Quality;
- `claim.input_sha256 == receipt.input_sha256 == sha256(entrada)`;
- BigQuery tiene 110 255 filas, con las etiquetas v02 y v01 que corresponden a cada tabla;
- los 5 jobs BigQuery están DONE;
- la versión nueva tiene los 101 Parquet;
- se emitieron exactamente las 25 autorizaciones previas;
- existen los 5 jobs y las 5 ejecuciones del workflow conocidos.

## Persistir

Persistir vuelve a ejecutar `reconciliar()` (solo lectura) con la autorización operativa BigQuery. La original venció a las 00:39Z y la de bigquery-02 vence a las 09:30Z, así que no se reutiliza ninguna de las dos.

**Nueva autorización operativa:** `recovery/persistir-04/bigquery_authorization_renovada.json` (más su `.sig`).
- Es idéntica a la original salvo `not_before_utc`, `expires_at_utc` y `authorization_id`.
- Su vigencia va desde el momento de la firma hasta el menor de: 90 min después, o el nuevo vencimiento IAM.

**Resultado oficial:** reproduce el informe de Recovery 03 (recibo `f51ddec2…`), reemplazando solo `authorization_sha256` por el hash de la nueva autorización. Ese es el informe que calculará persistir; el resto es determinista y está verificado contra el módulo real `persistencia_final_operativa_t22`.

**Bootstrap y adapter:** se usan los mismos v2 que en transferir, registro, etiquetas y reconciliar (`a3130919…` y `6651769a…`). No hay código remoto nuevo.

## Permisos

El script lee los 16 permisos reales de `renovacion_bloque4/`, todos vencidos a las 06:00Z, y escribe `inventario_permisos.json` con la condición actual y la nueva de cada uno.

- **Renovar (9), mismo alcance y nuevo vencimiento:**
  - BQControlRead, BQAudit, BQDataRead, BQRead, BQSubmit (sa-bvl-bigquery, para persistir);
  - OrchOperationsRead (workflow);
  - RelControlRead, RelAudit, ReleaseLock (sa-bvl-release, para liberar).
- **Retirar sin renovar (7, solo si están vencidos):**
  - GoldControlRead, GoldAudit, GoldCAS, GoldVersionCreate, GoldDataRead (sa-bvl-gold, transferir y registro ya hechos);
  - BQWrite (MERGE hecho);
  - BQLabel (etiquetas hechas).
- **ML:** `finish_ml` concede sus propios permisos temporales al iniciar ML y los retira al final, igual que en el Bloque 4.
- **Al cerrar:** se retiran los permisos de Recovery 02 (`retirar_recovery02`) y todos los renovados (`revoke`).

Los permisos de cada rol se leen por la API REST de IAM (`GET https://iam.googleapis.com/v1/<rol>`), no con `gcloud iam roles describe`. El helper `gc()` agrega `--project` a todo, y gcloud lo rechaza con los roles predefinidos `roles/...`; ese fue el fallo de la simulación de Quality de las 08:38Z. Ahora `url_rol()` acepta solo `roles/<id>` y `projects/bvl-analytics-2026/roles/<id>`.

Antes de renovar nada, el script comprueba que los 9 permisos renovados alcanzan cada objeto que persistir y liberar van a leer, crear o borrar. Si alguno queda fuera, se detiene y lo lista en `inventario_permisos.json`.

## Evidencia

- `docs/evidencias/cierre_bloque5/simulacion_checkpoint_real.json`: simulación contra el checkpoint real.
- `docs/evidencias/iam_reconciliar_limpieza/`: retiro del binding sobrante `F8Close002reconciliarRun` (antes y después).
- Pruebas: `tests/test_cierre_bloque5.py`.
