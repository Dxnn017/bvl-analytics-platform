# Fase 7 — Candidato histórico integrado, NO AUTORIZADO

Base de integración: `19252e83900540daf762fb9661499d4e00150217` (el commit de entrega se obtiene después de incorporar este documento y el orquestador). Gold publicado: `v01-gold-v3-20261128t175208z-067ad9ef`; procesador `b44e52c81163d820eb674a4c02409fd08aaa7955`; snapshot canónico `f308680381ab47131bcca8a42d77564e983b9e7d16eb3a17f564f66d8c8c2d4f`. Proyecto bvl-analytics-2026, región southamerica-west1. Tres productos, 110199 filas, 192 archivos oficiales, 140 columnas. 91 excepciones financieras excluidas, SAB DESCONOCIDA; hechos_empresa e impacto_hechos_valor bloqueados. No reprocesar Gold.

## Matriz IAM (diseño aprobado; efectivo pendiente)

| Etapa | Identidad | Recurso | Permisos |
|---|---|---|---|
| Impersonación | Operador aprobado por Lizeth | SA sa-bvl-bigquery@bvl-analytics-2026.iam.gserviceaccount.com | iam.serviceAccounts.getAccessToken; sin claves JSON |
| Lectura | SA | Gold versions de los tres productos, únicamente versión acreditada; Control referencias exactas | storage.objects.get |
| Carga | SA | bucket bvl26-gold-7f3a9c | storage.buckets.get |
| Transferencia | SA | bigquery_transfer/batch_id=<ID>/ | storage.objects.create, storage.objects.get; no update/delete/list |
| Reserva | SA | Control/locks/bigquery/gold_analytics.lock | storage.objects.create, storage.objects.get, storage.objects.delete solamente sobre lock |
| Jobs propios | SA | proyecto | bigquery.jobs.create; verificar recuperación y listado de hijos propios con identidad efectiva; sin jobs.listAll general |
| Inspección/conciliación | SA | datasets autorizados | bigquery.datasets.get, bigquery.tables.get, bigquery.tables.list, bigquery.tables.getData |
| Preparación/carga | SA | gold_analytics_staging | bigquery.tables.create, bigquery.tables.update, bigquery.tables.updateData |
| Control | SA | gold_analytics_control | bigquery.tables.create, bigquery.tables.update, bigquery.tables.updateData (acotar a tablas autorizadas; DML de inicialización con confirmación final) |
| Preparación DDL final | Lizeth o identidad de infraestructura autorizada | gold_analytics | bigquery.tables.create; bigquery.tables.get, bigquery.datasets.get; sin datos insertados |
| Confirmación final | SA, habilitación temporal Quality | gold_analytics | bigquery.tables.updateData; bigquery.tables.getData/get; revocar al finalizar |
| Firma | Quality independiente | KMS Quality y documentos de autorización | Identidad autorizada para firma; no se concede firma al ejecutor |
| Evidencia | Quality o identidad expresamente habilitada | prefijo audit/bigquery/historical/<attempt_id>/ | storage.objects.create/get (PROPUESTA adicional, pendiente) |
| Limpieza | Identidad separada | tablas/objetos temporales acreditados | bigquery.tables.delete y storage.objects.delete sólo sobre recursos temporales aprobados, pendiente de ratificación |
| Consumo | Matthew | gold_analytics | bigquery.tables.get/getData/list, bigquery.datasets.get y jobs.create si consulta, sólo tras aprobación |

Verificar IAM heredado y que no existan otros escritores capaces de sustituir archivos de transferencia o insertar en destinos/staging durante el intento. No conceder storage.objects.list al ejecutor, bigquery.tables.delete, permisos administrativos, eliminación Gold, ni roles generales. La creación de las tablas finales vacías es una tarea de infraestructura que se debe ratificar antes de la transacción. Identidad efectiva, prefijos y revocación deben quedar acreditados.

## Control oficial y rutas propuestas

El paquete `ENTREGA_PIERO_FASE7_GOLD_OFICIAL.zip`, SHA-256 `9fa1ed5dd22bca105b8bad6ca6f833b5ee81f07abd8067ee126fca38a7f5381d`, contiene `referencias_control.json` con URI, generación, tamaño y SHA-256 para cada objeto. Resolver por esas referencias, no por listado. Clave pública de publicación en `quality/quality_public_kms.pem`, pero su confianza y vinculación KMS requieren acreditación externa.

| Referencia oficial | URI exacta |
|---|---|
| current | `gs://bvl26-control-7f3a9c/version_registry/gold/current.json` |
| release | `gs://bvl26-control-7f3a9c/version_registry/gold/releases/version_id=v01-gold-v3-20261128t175208z-067ad9ef/release.json` |
| release_signature | `gs://bvl26-control-7f3a9c/version_registry/gold/releases/version_id=v01-gold-v3-20261128t175208z-067ad9ef/release.sig` |
| approval | `gs://bvl26-control-7f3a9c/approvals/gold/run_id=gold-correctivo-v3-20261128t175208z/attempt_id=gold-v3-20261128t175208z-067ad9ef/approval.json` |
| approval_signature | `gs://bvl26-control-7f3a9c/approvals/gold/run_id=gold-correctivo-v3-20261128t175208z/attempt_id=gold-v3-20261128t175208z-067ad9ef/approval.sig` |
| quality_report | `gs://bvl26-control-7f3a9c/audit/gold/run_id=gold-correctivo-v3-20261128t175208z/attempt_id=gold-v3-20261128t175208z-067ad9ef/quality_report.json` |
| publication_claim | `gs://bvl26-control-7f3a9c/approvals/gold/run_id=gold-correctivo-v3-20261128t175208z/attempt_id=gold-v3-20261128t175208z-067ad9ef/publication_claim.json` |
| actividad_sab_diaria/manifest | `gs://bvl26-control-7f3a9c/manifests/gold/actividad_sab_diaria/version_id=v01-gold-v3-20261128t175208z-067ad9ef/manifest.json` |
| actividad_sab_diaria/manifest_signature | `gs://bvl26-control-7f3a9c/manifests/gold/actividad_sab_diaria/version_id=v01-gold-v3-20261128t175208z-067ad9ef/manifest.sig` |
| empresa_trimestre/manifest | `gs://bvl26-control-7f3a9c/manifests/gold/empresa_trimestre/version_id=v01-gold-v3-20261128t175208z-067ad9ef/manifest.json` |
| empresa_trimestre/manifest_signature | `gs://bvl26-control-7f3a9c/manifests/gold/empresa_trimestre/version_id=v01-gold-v3-20261128t175208z-067ad9ef/manifest.sig` |
| mercado_valor_diario/manifest | `gs://bvl26-control-7f3a9c/manifests/gold/mercado_valor_diario/version_id=v01-gold-v3-20261128t175208z-067ad9ef/manifest.json` |
| mercado_valor_diario/manifest_signature | `gs://bvl26-control-7f3a9c/manifests/gold/mercado_valor_diario/version_id=v01-gold-v3-20261128t175208z-067ad9ef/manifest.sig` |

Reserva aprobada: `gs://bvl26-control-7f3a9c/locks/bigquery/gold_analytics.lock`. Transferencia aprobada: `gs://bvl26-gold-7f3a9c/bigquery_transfer/batch_id=<ID>/`.

Rutas nuevas propuestas, NO ratificadas, relativas a gs://bvl26-control-7f3a9c/:

- `authorizations/bigquery/historical/<attempt_id>/staging/authorization.json` y `authorization.sig`.
- `authorizations/bigquery/historical/<attempt_id>/final/authorization.json` y `authorization.sig`.
- `audit/bigquery/historical/<attempt_id>/transfer_inventory.json`, `reconciliation.json`, `execution_result.json`.

## Contrato de autorización candidato

`BVL-BQ-HISTORICAL-AUTHORIZATION-v1`, estructura exacta implementada en control_ejecucion_historica.validate_authorization: schema_version, phase (STAGING o FINAL), scope, not_before_utc, expires_at_utc, stage_evidence. Firma DER ECDSA-SHA256 de bytes exactos del JSON; clave pública fijada por huella de confianza externa. No firmar ejemplos sintéticos. Scope producido por expected_scope(snapshot, commit, batch, run, attempt): project, region, service_account, executor_commit (commit definitivo de ejecución), batch_id, run_id, attempt_id, gold_version, snapshot_sha256 (vincula las referencias e inventario originales), release_sha256, targets, staging, max_query_bytes=104857600, max_attempt_bytes=5368709120, max_load_jobs=3, automatic_retries=0, final_truncate=false. stage_evidence=null en STAGING. En FINAL contiene staging_authorization_sha256, transfer_inventory_sha256, reconciliation_sha256 (en este orquestador vincula conciliación, cargas y facturación) y lock_generation. Ratificar semántica y rutas con Quality. No usar SHA de un ejemplo ni autoautorizar un commit posterior.

## Secuencia supervisada y recuperación

1. Quality acredita identidad KMS, IAM efectivo, registro vigente y referencias por generación, proyecto/región, tres datasets vacíos. Ratifica tabla complementaria historical_batches_v2 y DDL final, ledger v2 y las dos autorizaciones. Crear tablas permanentes vacías antes de transacción, con esquemas, particiones DATE y clustering aprobados; no quitar ASSERT FALSE para pruebas locales. Adquirir reserva condicional de creación, fijar su generación y cuerpo. Verificar que todo escritor la respeta y que no hay otros escritores efectivos.
2. Verificar autorización STAGING, inventario oficial completo, generaciones y bytes. Copias locales exactas en raíz/producto/anio=YYYY/mes=M o trimestre=T/part-N.parquet. materializar_transferencia_local usa Spark local y preparador existente; convierte únicamente tres decimales SAB 34,2 a 31,2 con validación exacta y relectura local. No toca Gold remoto. No ejecutar con archivos sintéticos para acreditar fuentes oficiales.
3. Materializar objetos exclusivos por lote, con ifGenerationMatch=0. Registrar cada URI, generación, tamaño y SHA-256. Revalidar vigente y bytes antes/después de carga. Evitar que cualquier identidad pueda sustituir los objetos durante el uso. No comodines, no generaciones en URI BigQuery, no staging Gold.
4. Planificar tres cargas por producto, WRITE_EMPTY, PARQUET, esquema explícito, cero registros inválidos, ID determinista. Recuperar jobs por proyecto/ubicación/ID antes de reintentar; en caso ambiguo no lanzar otro job. Verificar configuración exacta y filas cargadas. No enviar jobs reales con los módulos candidatos.
5. Conciliar staging vs copia Gold acreditada, con preparador y conciliador histórico existente (conciliar_historico_completo_local, controles completos de calidad, particiones, esquema, indicadores, igualdad fila a fila y layout). La función evidencia_staging sólo vincula un resumen candidato: NO sustituye el conciliador ni certifica datos por recibir equal=true. Quality debe verificar el informe completo y su huella, los jobs y el inventario.
6. Obtener autorización FINAL firmada independiente, temporal, vinculada a la evidencia y generación de reserva. Confirmar los tres productos en una transacción, inicializar product_versions_v2 y version_history_v2 e insertar un histórico conjunto en historical_batches_v2; no simular un batch incremental. El generador anterior mantiene ASSERT FALSE. Mantener no DELETE, no WRITE_TRUNCATE. Verificar ledger, datos y destino, conservar evidencia y revocar IAM. No exponer tablas a Matthew hasta aprobación.
7. Ante error o interrupción, no liberar automáticamente reserva ni iniciar otro intento. Recuperar jobs por ID y configuración, estado de hijos, auditoría, transacción y tablas. Si falta información o hay conflicto, detener y conservar reserva. Si éxito y auditoría coinciden, conciliar antes de solicitar liberación; si fallo confirmado sin auditoría, solicitar revisión Quality antes de nuevo intento. Sólo eliminar lock por generación adquirida, sin jobs activos y estado confirmado. La liberación de lock ajeno está prohibida.
8. Retención staging satisfactorio 7 días, fallido 30 días; limpieza separada y aprobada, no afectar evidencias ni 91 excepciones financieras ni objetos Gold. Un escritor; tres jobs de carga; cero reintentos completos automáticos. 100 MiB por consulta y 5 GiB por intento. Dry run cuando sea aplicable, limitar bytes y contar hijos sin repetir padre SCRIPT. Los dry runs son aproximados para scripts y pueden omitir ramas; verificar política de límite para script completo y presupuestar antes de activar. No elevar límites automáticamente. Los controles posteriores no impiden por sí solos que se incurra en costo; si no se acredita el límite efectivo, no ejecutar.

## Alcance comprobable y bloqueos antes de ejecución

Orquestador local conecta snapshot oficial, autorización sintética de staging, materialización local (implementada, pendiente de probar con Parquet oficiales), transferencia/reserva mock, planificación y recuperación de tres cargas mock, vinculación de evidencia, autorización FINAL sintética, SQL bloqueado y decisión conservadora de recuperación. No es un ejecutor cloud habilitado. No hay envío de jobs, persistencia remota de auditoría, verificación real de IAM o KMS, ni validación GoogleSQL. No hay automatización de recuperación distribuida. Los adaptadores previos sólo aceptan Mock. La conciliación real y su integración en ejecución, revalidación remota de reserva/inventario, autorización de activación, DDL y control efectivo de costo deben cerrarse antes de ejecutar. No remover guardas ni convertir un resultado sintético en autorización. El alcance de la publicación es histórico inicial; futuras versiones incrementales requieren adaptación y pruebas independientes.

Referencias técnicas oficiales: https://cloud.google.com/bigquery/docs/transactions ; https://cloud.google.com/bigquery/docs/multi-statement-queries ; https://cloud.google.com/bigquery/docs/information-schema-jobs ; https://cloud.google.com/bigquery/docs/managing-jobs ; https://cloud.google.com/bigquery/docs/loading-data-cloud-storage-parquet .
