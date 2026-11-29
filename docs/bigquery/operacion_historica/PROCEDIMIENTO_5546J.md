# Procedimiento supervisado Fase 7 — 554.6.J

**Candidato, no autorización.** La revisión y pruebas locales no habilitan STAGING, FINAL ni liberación. Proyecto `bvl-analytics-2026`, región `southamerica-west1`, batch `bq_hist_20261128_067ad9ef`, Gold `v01-gold-v3-20261128t175208z-067ad9ef`. Mantener rama `analytics-piero` limpia y commit acordado. Fase 8 independiente.

## 1. Antes de cualquier escritura

Coordinar ventana de 60 minutos con Quality, verificar permisos temporales vigentes, identidad OAuth efectiva y disponibilidad de Recovery para contingencias. No reutilizar documentos vencidos ni firmar un commit anterior. Generar política, STAGING y ratificación externa para los mismos bytes/commit/run/attempt; recibir tres firmas y PEM acreditado; verificar con el verificador externo actualizado al HEAD y registrar aprobación expresa. No modificar constantes globales. Verificar snapshot/materialización (192 fuentes, 110199 filas, 9 objetos de transferencia, 7701966 bytes), vigencia del current, destinos y ausencia de intentos inciertos. Verificar reserva y journal existentes antes de iniciar; si hay conflicto, detenerse.

## 2. Reserva, transferencia y cargas supervisadas

El CLI `operacion_historica_supervisada.py --modo staging` agrupa estas operaciones; no separa automáticamente las fases en comandos. Ejecutar **solo después de aprobación expresa**, desde la raíz, con valores reales acordados:

```bash
PY="$HOME/BigData_UPAO/bigdata_env/bin/python"
H="src/gold/bigquery/historico"
export PYTHONDONTWRITEBYTECODE=1
export PYTHONPATH="$PWD/$H:$PWD/src/gold/bigquery/incremental:$PWD/src/gold/bigquery/transaccional:$PWD/src/gold/incremental:$PWD"
# Q, RUN, ATTEMPT definidos por la solicitud firmada y vigente.
MAT="$HOME/VALIDACION_FASE7_550/bq_hist_20261128_067ad9ef_mRAMsN"
"$PY" "$H/operacion_historica_supervisada.py" --modo staging \
  --directorio "$MAT" --run-id "$RUN" --attempt-id "$ATTEMPT" \
  --politica "$Q/politica_candidata.json" --politica-firma "$Q/politica_candidata.sig" \
  --ratificacion "$Q/ratificacion_quality_candidata.json" --ratificacion-firma "$Q/ratificacion_quality_candidata.sig" \
  --quality-key "$Q/quality_public_kms.pem" \
  --authorization "$Q/autorizacion_staging_candidata.json" --authorization-signature "$Q/autorizacion_staging_candidata.sig"
```

El ejecutor valida firmas, alcance y commit antes de ADC; usa identidad histórica y tokens de 900 s. Crea journal exclusivo `operacion_$ATTEMPT`, intención de reserva y lock condicional en `gs://bvl26-control-7f3a9c/locks/bigquery/gold_analytics.lock`. Registra generación, propietario y SHA. Transfiere 9 objetos a `bigquery_transfer/`, con evidencias por objeto y `transferencia_completa.json`; verifica inventario y current. No sobrescribir ni borrar. Tres cargas `PARQUET`/`WRITE_EMPTY` con IDs deterministas: actividad SAB 21911, empresa 5158, mercado 83130. Confirmar estado DONE, ausencia de errores, configuración y conteos. `WAITING_LOAD` o `WAITING_QUERY`: no reenvío automático; revisión humana del mismo intento antes de cualquier continuación. NotFound con intención, 412, expiración, error, pérdida de lock o respuesta incierta: detener y conservar todo. No crear otro intento para eludir el bloqueo.

## 3. Conciliación

Tras las 3 cargas confirmadas, el mismo CLI ejecuta 12 consultas previstas (calidad, particiones, esquema e indicadores por producto), igualdad complementaria con origen y facturación conocida. Límite 100 MiB/consulta, 5 GiB/intento, 3 cargas, cero reintentos automáticos. Conservar `conciliacion_integral.json`, `stage_evidence`, configuración y resultados, journal y referencias de transferencia. Resultado esperado: `STAGING_RECONCILIATION_PENDING_QUALITY`, 110199 filas y controles de igualdad/particiones/claves/esquema aprobados; no implica inventario independiente completo. Verificar jobs, hijos, errores, propietario, configuración, timestamps y facturación sin doble conteo antes de una aprobación independiente. El inventario mínimo de código (3 cargas + confirmación histórica) no es el plan completo: incluir los 12 IDs de consultas reales y distinguir confirmación FINAL todavía no presentada. No declarar conciliación integral por una lista incompleta o por facturación correcta solamente.

## 4. Recovery independiente

El modo `recuperacion` es diagnóstico local. El modo antiguo `recuperacion-cloud` usa `crear_sesion` y exige STAGING vigente: no usarlo para STAGING expirado. Para un intento real incierto, `sesion_recuperacion_independiente.py` requiere `--directorio`, `--run-id`, `--attempt-id`, `--raw-staging`, `--firma-staging`, `--raw-policy`, `--firma-policy`, `--raw-recovery`, `--firma-recovery`, `--raw-ratification`, `--firma-ratification`, `--pem-quality`, `--inventory-authorization`, `--inventory-signature`. Quality firma Recovery e Inventory vigentes vinculados al intento original, ratificación, journal, reserva, commit y ventana. Preservar documentos originales aun vencidos. Solo lectura; conservar lock. No usar esta ruta como mecanismo de reenvío. Jobs anidados, desconocidos, fuera de ventana o sin configuración verificable requieren revisión independiente. Los flags integrales siguen falsos por diseño hasta acreditación adicional.

## 5. FINAL y liberación

Revisión independiente de conciliación e inventario, autorización FINAL distinta y vigente. `generar-final` genera candidato sin firma; `preparar-final` exige firma y conserva `ASSERT FALSE`. No ejecutar transacción FINAL con el código actual. Liberación por identidad separada, aprobación explícita y seis condiciones del contrato, generación exacta como precondición; nunca por Recovery ni automáticamente. No borrar objetos/tablas para resolver incertidumbre.

## 6. Alcance de las pruebas 554.6.J

Pruebas semánticas originales conservadas y migradas a funciones pytest. Pruebas nuevas usan claves efímeras reales ECDSA, ancla y snapshot sustituidos solo en memoria, repositorio Git temporal, fixture de journal/lock y clientes SDK simulados. El cargador productivo de materialización se aísla en prueba de sesión; se comprueba por separado que rechaza fixture no oficial. No se acreditan firmas KMS, ADC real, IAM, ejecución remota ni materialización oficial. No se repiten 75 controles ni 12 Dry Run.
