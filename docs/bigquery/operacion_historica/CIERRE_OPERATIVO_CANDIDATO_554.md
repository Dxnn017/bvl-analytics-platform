# Cierre operativo candidato — Fase 7 — Paso 554

## Clasificacion

LOCAL_CANDIDATE_ONLY

Entrega para revision independiente Quality.
No constituye autorizacion de STAGING, FINAL ni RECOVERY real.

Commit base aceptado:

72a1186e33c5107a152598f0ad142f364b231df5

## Alcance

Exclusivamente BigQuery historico.

No se repiten los 75 controles locales del paso 553.
No se repiten los 12 Dry Run acreditados por infraestructura.
No se reprocesan los 110199 registros historicos.

## Ratificacion Quality

Se incorpora ratificacion externa firmada, vinculada a:

- Clave publica Quality acreditada.
- Referencia KMS version 1.
- Commit exacto del ejecutor.
- Huella SHA-256 de la politica operativa.
- Identidad operativa.
- Vigencia de ratificacion y politica.
- Presupuesto y restricciones operativas.

La ratificacion se verifica antes de obtener ADC
y durante las revalidaciones de la sesion historica.

Se conserva la autorizacion STAGING independiente.

QUALITY_KEY_SHA256_RATIFICADO permanece None.

No se activa globalmente la clave.
No se acepta un ancla de confianza elegida por el operador.

La separacion efectiva del firmante depende de IAM
y de la revision independiente Quality.

## Identidades

Ejecutor historico:

sa-bvl-bigquery@bvl-analytics-2026.iam.gserviceaccount.com

Recovery y auditoria candidata:

sa-bvl-recovery@bvl-analytics-2026.iam.gserviceaccount.com

El propietario historico de los jobs y la reserva
permanece asociado a sa-bvl-bigquery.

Recovery no puede presentar jobs ni liberar reservas.

La identidad liberadora debe ser independiente.

## Auditoria candidata

Se incorpora:

- Cliente auditor restringido.
- Listado paginado de jobs existentes.
- Consulta individual de jobs.
- Identificacion de jobs principales e hijos.
- Vinculacion de identidad auditora al alcance firmado.
- Revalidacion durante lectura paginada.
- Bloqueo de conciliacion ante jobs esperados no observados.

La ausencia de un job no demuestra que nunca fue presentado.

No se declara conciliacion remota integral definitiva.

## Presupuesto

Maximo por consulta: 104857600 bytes.
Maximo por intento: 5368709120 bytes.
Maximo de cargas historicas: 3.
Duracion de credenciales impersonadas: 900 segundos.
Reintentos automaticos de jobs: 0.

## Materializacion existente

110199 registros.
192 archivos Gold de origen.
9 archivos Parquet de transferencia.
3 productos historicos.

## Acreditaciones previas de infraestructura

- Dry Run historico: 12/12.
- Auditoria independiente observada: 3/3 jobs.
- Emision autenticada de credenciales: 2/2.
- Acceso efectivo a tres tablas Gold.
- Identidad sa-bvl-recovery creada.

Estas acreditaciones corresponden a los alcances
observados previamente por infraestructura.

No equivalen a una ejecucion historica integral posterior.

## Bloqueadores operativos pendientes

1. Verificacion positiva de firmas Quality autenticas.
2. Aprobacion del mecanismo de ratificacion externa.
3. Validacion de ADC e identidad efectiva del operador.
4. Permisos IAM minimos de Recovery y auditoria.
5. Ratificacion de los contratos RECOVERY e INVENTORY.
6. Integracion de autorizacion dinamica RECOVERY con
   las guardas estaticas que todavia permanecen.
7. Conciliacion completa de jobs e hijos reales,
   incluyendo atribucion al intento y facturacion.
8. Autorizacion STAGING firmada y vigente.
9. Autorizacion expresa de reserva, transferencia y cargas.

Los controles locales del paso 554 no acreditan
la ruta positiva de autenticacion cloud ni las firmas reales.

La integracion Workflows cloud permanece en paralelo,
fuera de la ruta critica acordada para STAGING manual.

## Guardas

ASSERT FALSE conservado.

execution_authorized = false
publication_authorized = false
release_authorized = false
automatic_release = false
automatic_retries = 0

No se ejecutaron cargas cloud.
No se obtuvieron nuevas credenciales reales.
No se firmaron documentos.
No se modificaron permisos IAM.
No se eliminaron reservas.
No se habilito FINAL.
