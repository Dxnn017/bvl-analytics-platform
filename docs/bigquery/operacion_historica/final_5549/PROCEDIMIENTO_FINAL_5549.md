# BVL — FINAL histórico 554.9.B (candidato no autorizado)

## Alcance y evidencias

Proyecto bvl-analytics-2026, región southamerica-west1. Batch bq_hist_20261128_067ad9ef. Base Git 75c2065e48d8cdccba126053ddfef2f1e8f88538; el candidato se vincula al commit hijo real. Inventario independiente: 2df02746a60c0aadf644fb4f63467271508f12b0d038b4520ac8f22b02dde563. Conciliación: 3bd72b445449b4fba40ed7a049896aefea951bb4508ec9596cd559adc5772cb0. Plan bloqueado: ef5c034b2e11fe25786bc23da7e398535d5c4b6594b6a44ca99bf31658ea0f9b. Reserva original: generación 1795928778892506. Las pruebas locales no constituyen autorización operativa.

**Nunca ejecutar el SQL manualmente.** Solo `final_5549.py` con autorización Quality firmada, clave P-256 acreditada, commit exacto y vigencia efectiva. El SQL previo bloqueado permanece intacto. La firma de FINAL no autoriza liberar la reserva. No se crean nuevas reservas, transferencias, cargas, consultas históricas, tablas o eventos. No se habilita consumo externo.

## Ratificación requerida antes de firmar

1. Quality acredita que STAGING no cambió desde la comparación integral y que todos los escritores respetan la reserva. Revisar logs de escrituras, incluyendo API Storage Write, DML, cargas y modificaciones de esquema. La evidencia histórica no conserva los etags de la comparación; no se puede inferir inmutabilidad solo de los conteos. Mantener exclusividad efectiva hasta la liberación. No repetir cargas ni consultas históricas.
2. Las tres tablas finales y las cuatro tablas de control v2 deben existir, vacías, con esquema/layout aprobado y sin filtro de partición obligatorio que impida los controles completos. No se ejecuta DDL; si alguna falta o difiere, detener y solicitar aprobación separada. El ejecutor verifica metadatos de las diez tablas y la reserva/current antes de presentar.
3. Ratificar el contrato `BVL-BQ-HISTORICAL-FINAL-5549-v2`, los límites, el SQL exacto y las condiciones IAM. La ventana Recovery anterior termina 2026-11-29T07:55:59Z; preparar una nueva ventana explícita de hasta 120 minutos, alineada con el candidato y la ventana efectiva del ejecutor. Tokens individuales de 900 segundos. La vigencia se verifica en cada operación; IAM debe impedir nuevas emisiones al vencimiento. Retirar permisos temporales de escritura después de FINAL.
4. Confirmar modalidad on-demand y compatibilidad efectiva con `maximumBytesBilled` y `scriptOptions.statementByteBudget`. Límite por sentencia 64 MiB, presupuesto del script 52 × 64 MiB = 3328 MiB; histórico contabilizado 222 MiB (incluye cota conservadora del fallo histórico); máximo propuesto 3550 MiB, inferior a 5120 MiB. No loops, SQL dinámico, DDL ni replay. El límite no se incrementa ante error. Los dry runs de scripts no validan todas las ramas; esta entrega no acredita ejecución real GoogleSQL ni IAM efectivo. Quality debe ratificar la sintaxis y los límites antes de habilitar la operación; si se exige dry run remoto, requiere autorización explícita separada y no se realiza con este instalador.
5. Firmar bytes exactos de `autorizacion_final_candidata.json` por KMS Quality. Devolver `.sig` y SHA-256. Un candidato sin firma no construye clientes cloud. El documento candidato incluye declaraciones que Quality debe comprobar antes de firmar; no son afirmaciones ya acreditadas.

## Uso después de recibir autorización FINAL, nunca antes

Desde el repositorio `~/bvl-analytics-platform`, con el entorno Python habitual y PYTHONPATH histórico/transaccional/incremental, exportar `PYTHONDONTWRITEBYTECODE=1`. No guardar firmas o credenciales en Git.

Variables de ejemplo (sustituir D por el directorio real de entrega; A y S por el JSON y firma exactos):

```bash
PY="$HOME/BigData_UPAO/bigdata_env/bin/python"
H=src/gold/bigquery/historico
MAT="$HOME/VALIDACION_FASE7_550/bq_hist_20261128_067ad9ef_mRAMsN"
Q="$HOME/AUTORIZACION_QUALITY_5546L_20261129T045253Z"
D="$HOME/ENTREGA_FINAL_5549B_<UTC>"
I="$D/inventario_independiente_5549.json"
A="$D/autorizacion_final_candidata.json"
S="$D/autorizacion_final_candidata.sig"
export PYTHONPATH="$PWD/$H:$PWD/src/gold/bigquery/transaccional:$PWD/src/gold/incremental:$PWD/src/gold/bigquery/incremental:$PWD"
export PYTHONDONTWRITEBYTECODE=1
```

Verificar SHA de firma contra el valor de Quality y `openssl dgst -sha256 -verify "$Q/quality_public_kms.pem" -signature "$S" "$A"`. Solo entonces ejecutar:

```bash
"$PY" -u "$H/final_5549.py" --modo ejecutar --directorio "$MAT" --originales "$Q" --inventario "$I" --autorizacion "$A" --firma "$S"
```

La única escritura BigQuery es un `jobs.insert` REST con ID determinista, parámetros STRING explícitos, límites y SQL firmado por referencia. Intención local exclusiva y persistente antes del POST. El 404 con intención existente es incierto: detener sin reenvío. Si se encuentra el job existente, recuperar sin presentar. Un fallo confirmado tampoco autoriza otro intento. No se usa `to_api_repr()` para acreditar estado. No se usa `jobs.query`, `load_table_from_uri`, `WRITE_TRUNCATE`, DDL, nueva reserva o transferencia. La transacción exige destino y ledger iniciales vacíos y valida igualdad en ambos sentidos antes del commit. Una ejecución manual externa puede ignorar controles del cliente; por ello la exclusividad y revocación IAM son requisitos indispensables.

## Verificación posterior

Sin nueva consulta SQL, mediante `sa-bvl-recovery`, recuperar padre, todos los hijos, transacción, COMMIT, diez INSERT, estado y presupuesto por hijo. El padre SCRIPT se excluye del doble conteo. Si algún hijo no acredita facturación, contabilizar conservadoramente 64 MiB. La ausencia de metadata transaccional, hijos, permisos, estado final o inconsistencia de facturación bloquea el cierre.

```bash
"$PY" -u "$H/final_5549.py" --modo verificar --directorio "$MAT" --originales "$Q" --inventario "$I" --autorizacion "$A" --firma "$S" --resultado "$D/verificacion_final_5549.json"
```

La verificación espera por GET el mismo job hasta DONE dentro de vigencia, no presenta otro. Compara todos los campos de las tablas finales contra el Parquet local acreditado (lectura `tabledata.list`, no SQL), exige 21,911 / 5,158 / 83,130, layout y etags estables; verifica 3 versiones, 3 historiales, 1 auditoría histórica COMPLETED y 0 batches incrementales. El informe conserva los jobs, identificador transaccional, contabilidad, etags y reserva. Si expira la autorización, detener y solicitar autorización de recuperación de solo lectura vinculada a la firma FINAL original; no firmar una nueva autorización de presentación ni reusar STAGING. Este ejecutor no incorpora todavía un contrato de renovación de verificación FINAL: se requiere ratificación específica si sucede. Si el script ya confirmó pero la lectura posterior falla, retener reserva y recuperar/verificar, no ejecutar otra transacción.

## Liberación independiente — solo después de verificar FINAL

Quality revisa independientemente el informe real, commit, metadata y contabilidad; confirma que no hay otros escritores/jobs activos. Revoca la escritura del ejecutor antes de liberar. Define una identidad de liberación separada, distinta de BigQuery, Recovery y Quality, y un operador OAuth independiente de Piero. No se presupone que exista esa cuenta. No compartir ADC ni credenciales.

Generar candidato de 30 minutos **después** de la verificación y usando los valores aprobados por Lizeth:

```bash
"$PY" "$H/final_5549.py" --modo candidato-liberacion --directorio "$MAT" --originales "$Q" --inventario "$I" --autorizacion "$A" --firma "$S" --resultado "$D/verificacion_final_5549.json" --liberacion "$D/autorizacion_liberacion_5549.json" --liberador "$SA_LIBERADORA_APROBADA" --operador-liberacion "$EMAIL_OPERADOR_INDEPENDIENTE"
```

Quality firma el nuevo JSON exacto mediante KMS (no reutilizar firma FINAL). El documento vincula el hash del informe posterior, hash de autorización FINAL, job, transacción, commit, identidad y generación de la reserva. El operador independiente debe disponer del mismo commit y evidencia local inmutable (conciliación, plan, snapshot, firma de continuidad I, inventario, autorización FINAL y verificación; para liberar no necesita leer de nuevo los Parquet). Verificar firma mediante OpenSSL y SHA de Quality; renovar IAM de Recovery solo para lectura si es necesario. Solo bajo autorización independiente expresa:

```bash
"$PY" -u "$H/final_5549.py" --modo liberar --directorio "$MAT" --originales "$Q" --inventario "$I" --autorizacion "$A" --firma "$S" --resultado "$D/verificacion_final_5549.json" --liberacion "$D/autorizacion_liberacion_5549.json" --firma-liberacion "$D/autorizacion_liberacion_5549.sig"
```

El ejecutor verifica identidad OAuth, firma, vigencia, inventario de hijos y padre, etags, current y lock, y solo después emite un DELETE con `if_generation_match=1795928778892506` y retry=None. Conserva intención y comprobante; no borra una generación nueva. Ante estado ambiguo, no repetir DELETE; Quality acredita resultado con logs y lectura. Revocar permisos de liberación y auditoría después del cierre. Limpieza STAGING y habilitación a consumidores son operaciones distintas, no incluidas.

## IAM propuesto, no aplicado

Ver `iam_final_5549.json`. Aplicar únicamente roles personalizados o bindings equivalentes al mínimo sobre los recursos exactos y ventana firmada. No roles Owner, Editor, BigQuery Admin, Storage Admin ni Object Admin. `bigquery.tables.updateData` no distingue INSERT de DELETE: se requiere exclusividad, SQL firmado, ejecutor acotado y revocación inmediata; no afirmar que IAM impide DELETE DML con esa misma permission. No conceder `storage.objects.delete` al ejecutor ni al auditor. Permisos de creación de tokens solo sobre las SA concretas, sin claves persistentes.

## Referencias oficiales

- https://cloud.google.com/bigquery/docs/multi-statement-queries
- https://cloud.google.com/bigquery/docs/transactions
- https://cloud.google.com/bigquery/docs/reference/rest/v2/Job (ScriptOptions y TransactionInfo)
- https://cloud.google.com/bigquery/docs/reference/rest/v2/jobs/list
- https://cloud.google.com/bigquery/docs/reference/rest/v2/jobs/insert
- https://cloud.google.com/bigquery/docs/writing-results
- https://cloud.google.com/storage/docs/request-preconditions

Estado: candidato implementado, comprobaciones locales de evidencia y sintaxis Python; sin ejecución ni pruebas reales cloud de FINAL, IAM, hijos SCRIPT o liberación.
