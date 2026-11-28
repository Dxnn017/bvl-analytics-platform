# Operacion historica supervisada — Fase 7

## Alcance

Proyecto: bvl-analytics-2026.
Region: southamerica-west1.
Batch: bq_hist_20261128_067ad9ef.

Version Gold:
v01-gold-v3-20261128t175208z-067ad9ef.

Fuentes oficiales: 192 Parquet.
Registros: 110199.
Transferencia preparada: 9 Parquet.
Productos: 3.

## Estado de seguridad

La huella publica KMS fue acreditada por Lizeth.
Su ratificacion operativa sigue pendiente.

No activar produccion hasta acreditar:

- Separacion efectiva de responsabilidades IAM.
- Independencia operativa de Quality.
- Ratificacion de la clave.
- Politica externa firmada.
- Autorizacion STAGING firmada.
- Identidad efectiva del operador.
- Inventario de jobs y presupuesto controlados.

El hash del commit se establece en documentos externos.
No se incorpora el hash del propio commit dentro del codigo.

## Comando local

Desde la raiz del repositorio:

```bash
PYTHON_BIN="$HOME/BigData_UPAO/bigdata_env/bin/python"
HIST="src/gold/bigquery/historico"

export PYTHONDONTWRITEBYTECODE=1
export PYTHONPATH="$PWD/$HIST:$PWD/src/gold/bigquery/transaccional:$PWD/src/gold/incremental:$PWD"

"$PYTHON_BIN" "$HIST/operacion_historica_supervisada.py" \
    --modo prevalidar \
    --run-id historical_run_001 \
    --attempt-id historical_attempt_001
```

## Generar documentos candidatos

Ejecutar solo despues del commit definitivo y con Git limpio:

```bash
"$PYTHON_BIN" "$HIST/operacion_historica_supervisada.py" \
    --modo generar-candidatos \
    --run-id historical_run_001 \
    --attempt-id historical_attempt_001 \
    --destino "$HOME/BVL_QUALITY_CANDIDATOS_550" \
    --minutos 30
```

Los documentos no estan firmados ni autorizan operaciones.
Quality debe revisar alcance, vigencia, identidad y commit.

## Activacion STAGING

Comando candidato. No ejecutar mientras falte ratificacion:

```bash
Q="$HOME/BVL_QUALITY_APROBADO_550"

"$PYTHON_BIN" "$HIST/operacion_historica_supervisada.py" \
    --modo staging \
    --run-id historical_run_001 \
    --attempt-id historical_attempt_001 \
    --politica "$Q/politica.json" \
    --politica-firma "$Q/politica.sig" \
    --quality-key "$Q/quality_public_kms.pem" \
    --authorization "$Q/staging.json" \
    --authorization-signature "$Q/staging.sig"
```

Conservar las mismas identidades de run y attempt al recuperar.
No generar un nuevo intento para eludir un estado incierto.

## Recuperacion

```bash
"$PYTHON_BIN" "$HIST/operacion_historica_supervisada.py" \
    --modo recuperacion \
    --run-id historical_run_001 \
    --attempt-id historical_attempt_001
```

El diagnostico es local y no acredita el estado remoto.

Si una transferencia queda incompleta:
conservar la reserva, el journal y los objetos.
No repetir automaticamente la adquisicion.

Si un job tiene intencion persistente pero BigQuery devuelve
NotFound, detener el intento. No presentar otro job.

Si el job existe, verificar identidad, configuracion,
estado y resultados antes de continuar.

Si la autorizacion vence, no presentar nuevos jobs.
Coordinar con Quality la recuperacion supervisada.

## FINAL

La conciliacion debe acreditar los 110199 registros.

El modo generar-final prepara un documento sin firmar.
El modo preparar-final verifica una autorizacion FINAL
y produce un plan SQL candidato.

La confirmacion SQL conserva ASSERT FALSE.

Este candidato no permite ejecutar la transaccion FINAL.

Antes de habilitarla faltan la validacion GoogleSQL,
la revision independiente del inventario de jobs y el
cierre de los controles operativos de Quality.

## Liberacion segura de reserva

No existe liberacion automatica.

Antes de cualquier liberacion, el responsable autorizado
debe verificar independientemente:

1. Propiedad y generacion vigente de la reserva.
2. Identidad exacta del batch, run, attempt y version.
3. Inventario completo de jobs y jobs hijos.
4. Ausencia de jobs activos o resultados inciertos.
5. Conciliacion, auditoria y estado transaccional exactos.
6. Consumo total dentro de los limites.
7. Aprobacion explicita del cierre o aborto supervisado.

La eventual eliminacion de la reserva debe usar la
generacion adquirida como precondicion y limitarse
al objeto de lock autorizado.

No eliminar archivos Gold, transferencias o tablas
para resolver un resultado incierto.

## Limites

- 3 jobs de carga.
- 100 MiB por consulta.
- 5 GiB por intento.
- Sin reintentos automaticos de jobs.
- Sin WRITE_TRUNCATE sobre destinos finales.
- Impersonacion de 900 segundos.

## Evidencias

Las pruebas locales usan Parquet reales y servicios simulados.
No constituyen ejecucion autenticada en Google Cloud.
