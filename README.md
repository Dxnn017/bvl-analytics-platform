# Análisis del comportamiento del mercado bursátil peruano mediante información financiera, bursátil y macroeconómica

Proyecto académico desarrollado para el curso de **Big Data y Analítica de Datos**, orientado al análisis del comportamiento del mercado bursátil peruano mediante la integración de información oficial de la **Superintendencia del Mercado de Valores (SMV)** y del **Banco Central de Reserva del Perú (BCRP)**.

La solución implementa un pipeline de datos basado en una arquitectura **Bronze – Silver – Gold**, utilizando **Hadoop HDFS, Apache Spark, PySpark y YARN**, con mecanismos de calidad, trazabilidad, integración, optimización y pruebas de escalabilidad.

---

## 1. Objetivo del proyecto

Construir un pipeline analítico que permita integrar información bursátil, financiera, empresarial, macroeconómica y hechos de importancia para apoyar el monitoreo de valores y empresas del mercado peruano.

La solución busca analizar aspectos como:

- evolución de la negociación bursátil;
- comportamiento de precios y retornos;
- volatilidad de los valores;
- contexto macroeconómico;
- situación financiera de las empresas;
- actividad de las Sociedades Agentes de Bolsa;
- relación entre hechos de importancia y comportamiento bursátil.

---

## 2. Fuentes de datos

Las fuentes utilizadas corresponden principalmente a información pública institucional.

| Fuente | Entidad | Contenido |
|---|---|---|
| Cotizaciones históricas | SMV | Precios, montos negociados y valores bursátiles |
| Montos intermediados por SAB | SMV | Compras, ventas y montos negociados por SAB |
| Principales cuentas financieras | SMV | Activos, pasivos, patrimonio, ingresos y utilidad |
| Valores inscritos | SMV | RUC, razón social, nemónico, ISIN y datos del instrumento |
| Hechos de importancia | SMV | Eventos empresariales y documentación asociada |
| Tipo de cambio | BCRP | Tipo de cambio interbancario |
| EMBIG Perú | BCRP | Indicador diario de riesgo país |

Los archivos originales se conservan en la zona Bronze para garantizar trazabilidad y reproducibilidad.

---

## 3. Arquitectura de la solución

La plataforma sigue el flujo:

```text
Fuentes oficiales
      ↓
Ingesta Batch
      ↓
Bronze / RAW
      ↓
Procesamiento y calidad
      ↓
Silver
      ↓
Integración
      ↓
Gold
      ↓
EDA y Modelado
      ↓
Consumo y visualización
```

### Bronze

Conserva los datos originales sin modificar.

Incluye mecanismos de:

- validación técnica;
- checksum;
- control de duplicados;
- cuarentena;
- auditoría de ingesta;
- conservación del dato fuente.

### Silver

Contiene datos limpios y normalizados en **Parquet con compresión Snappy**.

Los principales dominios son:

```text
silver/
├── mercado_diario/
├── macroeconomia/
├── finanzas_empresariales/
├── referencias_smv/
└── hechos_importancia/
```

En esta capa se realizan:

- tipado y normalización de fechas;
- tratamiento de nulos;
- deduplicación según granularidad;
- estandarización de categorías;
- validaciones de calidad;
- construcción del puente RUC–nemónico;
- resolución de identidad empresarial.

### Gold

La capa Gold genera cinco productos analíticos independientes según su granularidad:

```text
gold/
├── mercado/
│   ├── mercado_valor_diario/
│   └── actividad_sab_diaria/
├── empresas/
│   └── empresa_trimestre/
└── eventos/
    ├── hechos_empresa/
    └── impacto_hechos_valor/
```

| Producto Gold | Granularidad |
|---|---|
| `mercado_valor_diario` | valor + fecha |
| `actividad_sab_diaria` | fecha + código SAB |
| `empresa_trimestre` | RUC + ejercicio + trimestre |
| `hechos_empresa` | número de expediente |
| `impacto_hechos_valor` | número de expediente + nemónico |

Los productos Gold se almacenan en **HDFS utilizando Parquet + Snappy**.

---

## 4. Tecnologías utilizadas

- Python 3.11
- Apache Hadoop 3.3.6
- HDFS
- Apache Spark 3.5.1
- PySpark
- YARN
- Spark SQL
- Spark MLlib
- Parquet
- Snappy
- Git
- GitHub
- Debian 12
- VirtualBox

---

## 5. Estructura del repositorio

```text
bvl-analytics-platform/
├── config/
├── data/
│   └── sample/
├── docs/
│   ├── arquitectura/
│   ├── evidencias/
│   └── procedencia/
├── notebooks/
│   ├── eda/
│   └── model/
├── outputs/
│   ├── figures/
│   ├── performance/
│   └── quality/
├── scripts/
│   ├── analytics/
│   ├── evidencias/
│   ├── ingestion/
│   ├── integration/
│   ├── model/
│   ├── performance/
│   ├── processing/
│   ├── quality/
│   └── scalability/
├── src/
│   └── gold/
├── requirements.txt
└── README.md
```

---

## 6. Organización del Data Lake

La implementación principal utiliza el siguiente namespace en HDFS:

```text
/datalake/bvl/
├── bronze/
├── silver/
├── gold/
├── metadata/
└── quarantine/
```

### Bronze

```text
/datalake/bvl/bronze/
├── bcrp/
└── smv/
```

### Silver

```text
/datalake/bvl/silver/
├── mercado_diario/
├── macroeconomia/
├── finanzas_empresariales/
├── referencias_smv/
└── hechos_importancia/
```

### Gold

```text
/datalake/bvl/gold/
├── mercado/
├── empresas/
└── eventos/
```

---

## 7. Calidad de datos

Se implementaron validaciones de:

- completitud;
- unicidad;
- coherencia temporal;
- rangos válidos;
- duplicados;
- correspondencia empresarial;
- granularidad de las claves.

Algunos resultados obtenidos fueron:

- 831 pares RUC–nemónico únicos;
- 0 pares RUC–nemónico duplicados;
- 0 nemónicos asociados a más de un RUC;
- EMBIG con 100 % de completitud en fecha y valor;
- Tipo de Cambio con 100 % de completitud en fecha y 95.46 % en valor;
- cobertura temporal EMBIG–Cotizaciones: 100 %;
- cobertura temporal Tipo de Cambio–Cotizaciones: 99.59 %;
- 292 de 338 Hechos de Importancia con identidad empresarial resuelta;
- cobertura de identidad: 86.39 %.

Los registros sin correspondencia verificable se mantienen como casos sin puente y no se asignan mediante coincidencias aproximadas.

---

## 8. Optimización del rendimiento

Se evaluó el impacto del particionamiento temporal sobre el conjunto de Cotizaciones.

| Escenario | Mediana |
|---|---:|
| Parquet sin particionar | 0.5506 s |
| Parquet particionado por año y mes | 0.3343 s |

Resultado:

- reducción del tiempo: **39.27 %**;
- factor de aceleración: **1.65x**.

---

## 9. Prueba de escalabilidad

El pipeline fue probado utilizando réplicas del conjunto real exclusivamente para medir rendimiento.

| Escala | Registros | Tiempo |
|---:|---:|---:|
| 1x | 83,130 | 28.03 s |
| 10x | 831,300 | 358.37 s |
| 100x | 8,313,000 | 642.10 s |

Las tres pruebas se ejecutaron manteniendo:

```text
1 executor
1 core
512 MB executor
512 MB driver
```

Los datos replicados no son utilizados en el análisis exploratorio, entrenamiento del modelo ni conclusiones de negocio.

---

## 10. Análisis exploratorio

El análisis exploratorio permitió identificar:

### Evolución del monto negociado

El mayor monto mensual observado ocurrió en mayo de 2024:

```text
S/ 6,470,692,281.72
```

### Relación entre retorno y riesgo país

La correlación de Pearson entre el retorno promedio diario y el EMBIG Perú fue:

```text
-0.1876
```

lo que evidencia una relación negativa débil.

### Valores con mayor monto negociado

Entre los valores con mayor monto acumulado se encontraron:

```text
ENGEPEC1
BAP
ALICORC1
INRETC1
CVERDEC1
```

Las figuras generadas se encuentran en:

```text
outputs/figures/
```

---

## 11. Modelo base

Se implementó un modelo de **Regresión Logística con Spark MLlib** para clasificar si un valor presentará alta volatilidad en la siguiente jornada bursátil.

### División temporal

```text
Train: 2021–2024
Test : 2025
```

### Variables predictoras

- retorno actual;
- rango intradía;
- monto negociado;
- Tipo de Cambio;
- EMBIG Perú.

### Línea base técnica

```text
ROC-AUC = 0.5927
```

Métricas complementarias:

| Métrica | Resultado |
|---|---:|
| ROC-AUC | 0.5927 |
| F1 ponderado | 0.6844 |
| Accuracy | 0.7787 |
| Precision ponderada | 0.7758 |
| Recall ponderado | 0.7787 |

El resultado constituye una línea base para comparar mejoras posteriores mediante ingeniería de características, ajuste del umbral, tratamiento del desbalance y modelos de mayor capacidad.

---

## 12. Ejecución

### Verificar servicios

```bash
jps
```

Los principales procesos esperados son:

```text
NameNode
DataNode
SecondaryNameNode
ResourceManager
NodeManager
```

### Construcción de Gold

```bash
spark-submit \
  --master yarn \
  --driver-memory 512m \
  --executor-memory 512m \
  --executor-cores 1 \
  --num-executors 1 \
  src/gold/build_gold.py
```

### Análisis exploratorio

```bash
spark-submit \
  --master yarn \
  --driver-memory 512m \
  --executor-memory 512m \
  --executor-cores 1 \
  --num-executors 1 \
  scripts/analytics/eda_semana7.py
```

### Modelo base

```bash
spark-submit \
  --master yarn \
  --driver-memory 512m \
  --executor-memory 512m \
  --executor-cores 1 \
  --num-executors 1 \
  scripts/model/modelo_base_volatilidad.py
```

---

## 13. Seguridad y trazabilidad

En el entorno académico se implementaron:

- permisos HDFS;
- separación de zonas del Data Lake;
- checksum SHA-256;
- auditoría de ingesta;
- metadata de procesamiento;
- cuarentena;
- versionamiento mediante Git y GitHub.

Para un entorno productivo se plantea incorporar:

- autenticación centralizada;
- RBAC;
- principio de mínimo privilegio;
- cifrado en reposo;
- TLS para comunicaciones;
- gestor de secretos.

---

## 14. Estado actual

Actualmente se encuentran implementadas las siguientes etapas:

```text
[✓] Ingesta
[✓] Bronze
[✓] Calidad y limpieza
[✓] Silver
[✓] Integración empresarial
[✓] Gold
[✓] Optimización
[✓] Escalabilidad
[✓] Análisis exploratorio
[✓] Modelo base
[ ] Dashboard final
[ ] Modelos mejorados
```

---

## 15. Reproducibilidad

El repositorio conserva:

- scripts de ingesta y procesamiento;
- reglas de calidad;
- scripts de integración;
- construcción de Gold;
- benchmarks;
- pruebas de escalabilidad;
- evidencias de ejecución;
- resultados analíticos;
- código del modelo base.

Los datos de gran volumen no se almacenan directamente en GitHub. El repositorio contiene únicamente código, documentación, evidencias y archivos de muestra necesarios para reproducir el flujo.

---

## 16. Plataforma web, pipeline en GCP y modelo de riesgo

Plataforma académica que lleva las cotizaciones de la BVL por un pipeline de datos por capas
(**landing → Bronze → Silver → Quality → Gold**), entrena un **Random Forest con PySpark MLlib** que predice el
riesgo de movimiento de cada valor (BAJO / MEDIO / ALTO) y muestra todo en una web React con un asistente de IA.

**Web pública:** https://bvl-web-acyf37cj4a-tl.a.run.app

| Qué quieres hacer | Dónde |
|---|---|
| Ver el mercado, el riesgo del día y las predicciones | [La web](#la-web) |
| Subir un archivo y verlo recorrer el pipeline | [Cargar datos](#cargar-datos-archivo--pipeline-automático--web) |
| Preguntar qué significa un resultado | [Asistente](#asistente-de-interpretación-gemini) |
| Descargar cotizaciones oficiales de la BVL | [Datos de la BVL](#descargar-cotizaciones-oficiales-de-la-bvl) |
| Correrlo en tu PC | [Ejecutar en local](#ejecutar-en-local) |
| Publicar una versión nueva | [Desplegar](#desplegar-en-cloud-run-bvl-web) |
| Detalle técnico (contrato Gold–ML, etiqueta, auditoría) | [Documentación técnica](#documentación-técnica) |

#### La web

| Vista | Qué muestra |
|---|---|
| **Mercado** | KPIs de la última sesión (valores negociados, alzas/bajas, mayor alza y baja), precio, retorno y volatilidad 20 d por valor, y comparación antes vs. después de una carga. |
| **Analítica** | Actividad mensual y anual, distribución de retornos, riesgo vs. retorno, intermediarios SAB y ratios de empresas. |
| **Riesgo del día** | Clase de riesgo predicha y score de cada valor en una fecha de corte. |
| **Por valor** | Serie de un valor con su predicción en cada corte. |
| **Empresas** | Informes financieros trimestrales de los emisores. |
| **Predicciones** | Cada alerta contrastada con lo que pasó los 5 días siguientes; desempeño del modelo (precisión, recall, F1, lift) y cómo funciona. |
| **Cargar datos · Seguimiento** | Subida de un JSON de cotizaciones y su recorrido en vivo por el pipeline. |
| **✨ Asistente** (botón flotante) | Chat que explica la web y ayuda a interpretar los resultados con los datos actuales. |

Datos: copia de solo lectura del Gold oficial de BigQuery (`gold_analytics`, versión `v02-gold-t21-20261129`,
2021-01-04 → 2026-11-27) más las cotizaciones que se carguen desde la web. Modelo: `rf-bvl-gold-v3`
(entrenado hasta 2024-12-31 y evaluado después; F1 de la clase ALTO ≈ 0,63, lift ≈ 1,9).
El score es un indicador del modelo, no una probabilidad de pérdida ni una recomendación de inversión.

#### Cargar datos: archivo → pipeline automático → web

1. Abrir **Cargar datos** y elegir un JSON de cotizaciones SMV/BVL (o **Descargar archivo de ejemplo**).
2. **Validar**: revisa formato, columnas, fechas, duplicados y claves (no carga nada).
3. **Enviar y ejecutar el pipeline**: la web pasa a **Seguimiento** y muestra en vivo las 7 etapas
   (≈ 1 min): Landing (original sin sobrescribir) → Bronze (copia inmutable con SHA-256) → Silver (normalizado) →
   Quality (reglas) → Gold (snapshot nuevo = Gold vigente + lote) → ML (Random Forest, mismo corte de entrenamiento)
   → Web.
4. Al terminar, Mercado, Analítica, Riesgo del día y Predicciones ya incluyen el lote.

Reglas: una fila existente con precios distintos se cuenta como **corregida** y una igual como **sin cambio**
(no se duplica); el mismo archivo subido dos veces no se reprocesa; las fechas futuras se rechazan; los valores sin
ficha en Gold (RUC/ISIN) quedan en **cuarentena** y el resto del lote entra. Un lote a la vez (si hay otro en
proceso, la web pide esperar). Límite: 25 MB por archivo (un año completo de la BVL ocupa ≈ 11 MB).

Formato: `{"Resultado": [ ... ]}` con los campos `FechaCotizacion, Valor, Descripcion, FechaAnterior,
Cierre_Anterior, Cierre_Actual, Apertura_Actual, Maxima_Actual, Minima_Actual, Promedio_Actual, Monto_Negociado,
FechaRegistro` (fechas `dd/MM/yyyy`, montos en soles como en Gold).

Los lotes se guardan en `gs://bvl-analytics-2026-pipeline-web` y se recuperan solos si Cloud Run reinicia la
instancia (`backend/persistencia.py`). No se escribe en las tablas oficiales de BigQuery.
Código: `backend/pipeline_web.py`, `backend/orquestador_local.py`, `web/src/views/Lotes.jsx`.

#### Asistente de interpretación (Gemini)

Botón **✨ Asistente** abajo a la derecha. Responde en español preguntas como «¿qué valores debería mirar hoy?»,
«¿qué tan confiable es el modelo?» o «¿por qué BAP tiene esa clase de riesgo?». Antes de responder lee los datos
actuales con herramientas de **solo lectura** (riesgo del día, historial de un valor, desempeño del modelo, alertas
evaluadas, mercado, estado de cargas, búsqueda de nemónicos) e indica qué consultó. No recomienda comprar ni vender.

- Modelo `gemini-3.5-flash`, con `gemini-3.5-flash-lite` de respaldo si el principal está saturado.
- Límites (el link es público): 15 preguntas cada 10 min por persona y 400 al día.
- Clave: variable `GEMINI_API_KEY`. En local va en `.env.local` (ignorado por git):
  `GEMINI_API_KEY=<tu clave>`. **Nunca subir la clave al repositorio.**
- Código: `backend/asistente.py` (`POST /api/asistente`) y `web/src/components/Asistente.jsx`.

#### Descargar cotizaciones oficiales de la BVL

`scripts/ingestion/bvl_dataondemand.py` descarga las cotizaciones diarias de la API pública que usa
bvl.com.pe (`dataondemand.bvl.com.pe`) y las deja en el formato de **Cargar datos**, un archivo por mes, ya
validados y con `manifiesto.json` (fuente, filas, SHA-256). Verificado contra Gold: el 30/12/2025 cierre, cierre
anterior, apertura y monto coinciden exactamente.

```powershell
.\.venv\Scripts\python.exe -m scripts.ingestion.bvl_dataondemand --desde 2026-01-01 --hasta 2026-12-01 --salida outputs\bvl_2026
```

Los archivos (`outputs/bvl_*`, ignorados por git) se suben desde la web en orden cronológico. Fuente: Bolsa de
Valores de Lima.

#### Ejecutar en local

Requisitos: Python 3.12 con `.venv`, Java 17, Node 22+ y, en Windows, `.venv/hadoop` (winutils para Spark).

```powershell
cd "<carpeta del proyecto>\bvl-analytics-platform"
powershell -ExecutionPolicy Bypass -File .\pipeline_web.ps1            # http://localhost:8095 (-Limpiar vuelve a la base)
```

Pruebas:

```powershell
.\.venv\Scripts\python.exe -m pytest -q -p no:cacheprovider --basetemp "$env:TEMP\pytest-bvl"
cd web; npx vitest run; cd ..
```

(`-p no:cacheprovider --basetemp` evita errores de permisos de OneDrive.)

#### Desplegar en Cloud Run (bvl-web)

```powershell
# 1. Base: copia de Gold oficial + modelo (una vez, o cuando cambie Gold)
.\.venv\Scripts\python.exe -m backend.exportar_gold
.\.venv\Scripts\python.exe -m backend.ml_local --carpeta outputs/tmp/ml_gold_v02 --gold-dir outputs/tmp/gold_bigquery/v02-gold-t21-20261129
.\.venv\Scripts\python.exe -m backend.pipeline_web empaquetar ops/pipeline_web/base
# 2. Imagen
$IMG = "southamerica-west1-docker.pkg.dev/bvl-analytics-2026/bvl-app-images/bvl-pipeline:<tag>"
docker build -f Dockerfile.pipeline -t $IMG .
docker push $IMG                                   # anota el digest sha256 que imprime
# 3. Servicio (mismo link; conserva los lotes guardados)
.\.venv\Scripts\python.exe ops\pipeline_web\desplegar.py "<imagen>@sha256:<digest>" --servicio bvl-web --aplicar --publico --bucket bvl-analytics-2026-pipeline-web --epoca 1
```

- `--epoca <otro valor>` archiva en el bucket los lotes cargados y arranca con la base limpia (útil antes de una exposición).
- La clave de Gemini se toma de `.env.local` y no se imprime. El bucket se crea una vez con `ops/pipeline_web/crear_bucket.py`.
- Evidencia de despliegue e IAM: `docs/evidencias/web_unificada/`. Revisión anterior para volver atrás: `bvl-web-00014-nh6`.

### Documentación técnica

Lo que sigue documenta el pipeline ML, los modos del backend y la historia de integración del equipo.

### Riesgo BVL en Matt-core

Los tres productos Gold alimentan un pipeline PySpark MLlib. El generador entrega CSV sintéticos en `data/sample`; el adaptador GCP lee las tablas homónimas mediante el conector Spark–BigQuery. Ambas rutas usan las mismas ventanas, controles de clave, entrenamiento, predicción y evaluación. La publicación local usa SQLite y la remota usa una tabla intermedia y una transacción BigQuery. Streamlit lee los resultados publicados.

#### Ejecución local

Desde la raíz del repositorio, con Python 3.11 o 3.12, Java compatible con Spark 3.5 y el entorno virtual activo:

```bash
python -m pip install -r requirements.txt
python -m scripts.ingestion.muestra --lote 1
python -m scripts.processing.riesgo --env local --model outputs/tmp/rf-v1 --version rf-v1 --gold muestra1 muestra1 muestra1
python -m streamlit run app.py
```

En Windows, configurar `JAVA_HOME`, `HADOOP_HOME` y añadir su directorio `bin` con los componentes nativos de Hadoop al PATH del proceso. En esta máquina de desarrollo se utilizaron los binarios 3.3.5 en `.venv/hadoop/bin`. En PowerShell, antes de los comandos anteriores:

```powershell
.\.venv\Scripts\Activate.ps1
$env:HADOOP_HOME = (Resolve-Path .venv/hadoop).Path
$env:Path = "$env:HADOOP_HOME\bin;$env:Path"
$env:SPARK_HOME = (Resolve-Path .venv/Lib/site-packages/pyspark).Path
$env:SPARK_LOCAL_IP = '127.0.0.1'
$env:PYSPARK_PYTHON = (Get-Command python).Source
```

El primer entrenamiento requiere una ruta de modelo nueva. Conservar la correspondencia entre artefacto y `--version`. Para aplicar el snapshot corregido con el modelo ya entrenado:

```bash
python -m scripts.ingestion.muestra --lote 2 --dir outputs/tmp/lote2
python -m scripts.processing.riesgo --env local --load-model --data outputs/tmp/lote2 --model outputs/tmp/rf-v1 --version rf-v1 --gold muestra1 muestra1 muestra1
python -m pytest -q
```

Repetir el segundo comando registra otra ejecución con cero inserciones y actualizaciones. En la app, pulsar «↻ Actualizar datos» (o recargar) y seleccionar la última fecha para ver las nuevas cotizaciones. En la serie de SIM0, la corrección del 30 de mayo cambia el hash. `DATA_BACKEND=sample` es el valor predeterminado y `ML_DB` permite seleccionar otra base SQLite. Para una ubicación distinta, proporcionar también `--db` al pipeline.

#### Web de análisis (React) — interfaz principal

Un solo servidor, `backend.api` (FastAPI), sirve la web React compilada (`web/dist`) y toda la API: lecturas Gold en
BigQuery, analítica, ingesta con el contrato F8, seguimiento por `run_id` y resultados ML. Ninguna vista entrena,
predice ni escribe en Silver/Gold.

**Demo en un comando** (Windows; requiere `gcloud auth application-default login`, `.venv` y Node 22+):

```powershell
powershell -ExecutionPolicy Bypass -File .\demo.ps1          # http://localhost:8081
```

**Carga → pipeline automático → web, sobre Gold real** (puerto 8095, sin escribir en GCP):

```powershell
powershell -ExecutionPolicy Bypass -File .\pipeline_web.ps1            # -Limpiar vuelve al Gold original
```

En *Cargar datos*: **Descargar archivo de ejemplo** (JSON SMV con los valores activos de las últimas sesiones para la
sesión siguiente a la última de Gold) o tu propio JSON → **Validar** → **Enviar y ejecutar el pipeline**.
El lote recorre solo landing → Bronze → Silver → Quality → Gold (snapshot nuevo) → ML (Random Forest
de Spark MLlib, mismo corte de entrenamiento) → publicación; *Seguimiento* muestra cada etapa en vivo
(≈1–2 min) y al terminar Mercado (antes vs. después), Analítica, Riesgo del día y Predicciones ya
incluyen el lote. Base: copia de `gold_analytics` de `backend.exportar_gold` + modelo de `backend.ml_local`
(`backend/pipeline_web.py`, `BVL_WEB_PIPELINE=1`). Todo queda en `outputs\tmp\pipeline_web`.

**Publicado en internet** en el mismo link de `bvl-web` (ver [Desplegar](#desplegar-en-cloud-run-bvl-web)): una
instancia, un lote a la vez y lotes guardados en GCS.

Recorrido automático con datos sintéticos (puerto 8090):
`powershell -ExecutionPolicy Bypass -File .\demo_e2e.ps1` y subir `outputs\tmp\demo_e2e\cotizaciones_demo.json`.

`demo.ps1` compila la web si cambió, genera la primera vez las predicciones ML locales sobre Gold real
(`python -m backend.ml_local`), precarga la caché y abre el navegador. Equivale a:

```powershell
cd web; npm ci; npx vite build; cd ..
$env:BVL_LECTURAS="bigquery"; $env:BVL_ML_LOCAL="outputs/tmp/ml_gold_real"; python -m backend.api --port 8081
```

| Vista | Qué muestra | Fuente |
|---|---|---|
| Mercado | KPIs del día, OHLC, retorno, volatilidad 20 d, filtros de fecha y moneda, antes vs. después por `run_id`, HHI SAB | `GET /api/indicadores/mercado` |
| Analítica | Actividad y amplitud mensual, distribución de retornos por clase de riesgo, riesgo vs. retorno, SAB (ranking, comparación), empresas (rentabilidad, endeudamiento, evolución trimestral) | `GET /api/analitica/{mercado,sab,empresas}` |
| Riesgo del día · Por valor · Predicciones | Predicciones Spark MLlib, alertas y su seguimiento, desempeño frente al baseline, cómo funciona el modelo (importancias, métricas por clase) | `GET /api/{estado,resumen,serie,alertas,desempeno,corridas}` |
| Empresas | Informes financieros por empresa | `GET /api/empresas` |
| Cargar datos · Seguimiento | Prevalidación oficial F8, depósito en el landing, ciclo Validado → Recibido → Procesado → Publicado con los recibos oficiales; refresco automático al publicar | `POST /api/ingesta/*`, `GET /api/ingesta/estado/{id}` |
| Asistente | Chat de interpretación con herramientas de solo lectura sobre las mismas lecturas | `POST /api/asistente`, `GET /api/asistente/estado` |

Modos (`backend/config.py`): `BVL_ENV=local` = muestra sintética + orquestador local; `BVL_LECTURAS=bigquery` con
`BVL_ENV=local` = solo lectura de BigQuery (carga deshabilitada); `BVL_ENV=gcp` = landing GCS + seguimiento por
recibos (despliegue: `docs/despliegue/CLOUD_RUN_BACKEND.md`). `BVL_ML_LOCAL` muestra predicciones locales
etiquetadas «no publicado» hasta que el workflow publique las oficiales. Pruebas: `python -m pytest -q`
y `cd web && npm test`. Automatización de punta a punta: `docs/orquestacion/AUTOMATIZACION_E2E.md`;
job ML en Dataproc: `docs/ml/CONTRATO_ML_DATAPROC.md`; guion de la exposición: `docs/GUION_DEMO.md`.

#### Web de análisis (Streamlit)

Versión alternativa en Python con las mismas tres vistas y reglas.

La web solo **lee** resultados publicados: `ml_predicciones_riesgo`, `ml_corridas_registro` y las tablas Gold. Abrir una vista o cambiar un filtro nunca entrena ni predice. El código vive en `app.py` (presentación) y `scripts/integration/lectura.py` (adaptador con una interfaz común para los dos orígenes).

**1. Generar la muestra** (una vez; requiere el entorno Spark descrito arriba):

```bash
python -m scripts.ingestion.muestra --lote 1
python -m scripts.processing.riesgo --env local --model outputs/tmp/rf-v1 --version rf-v1 --gold muestra1 muestra1 muestra1
python -m scripts.ingestion.muestra --lote 2 --dir outputs/tmp/lote2
python -m scripts.processing.riesgo --env local --load-model --data outputs/tmp/lote2 --model outputs/tmp/rf-v1 --version rf-v1 --gold muestra1 muestra1 muestra1
```

**2. Abrir la web**

```bash
python -m scripts.integration.api                   # React (requiere npm run build en web/)
python -m streamlit run app.py                      # alternativa Streamlit
```

**3. Elegir el backend**

| Variable | Efecto |
|---|---|
| `DATA_BACKEND=sample` | SQLite del pipeline (`outputs/riesgo.sqlite` o `ML_DB`) + snapshot Gold CSV. Sin credenciales. En la barra lateral se elige el snapshot (lote 1 `data/sample`, lote 2 `outputs/tmp/lote2`, otros directorios de `outputs/tmp` o `GOLD_DIR`); por defecto se toma el más corto que cubre todos los cortes publicados y se avisa si el snapshot termina antes que las predicciones. |
| `DATA_BACKEND=bigquery` | `bvl-analytics-2026.gold_analytics`, región `southamerica-west1`, credenciales predeterminadas del entorno (ADC, p. ej. `gcloud auth application-default login`). Mismo código de presentación. Si BigQuery falla se muestra el error; no se cambia a la muestra. |

```powershell
$env:DATA_BACKEND = "bigquery"; python -m streamlit run app.py
```

No guardar claves ni `secrets.toml` en el repositorio. `.streamlit/config.toml` solo define el tema.

**Recorrido de la demo**: *Resumen del mercado* (última fecha seleccionada, valores evaluados, ALTO, HHI y tabla por score) → seleccionar una fila o «Analizar valor →» → *Análisis por valor* (precio y score alineados por fecha, monto, volatilidad y frecuencia) → «Ver seguimiento →» → *Seguimiento de alertas* (mayor |retorno| en los 5 días siguientes y resultado de la alerta).

Reglas que aplica la web:

- El cruce fija versión y horizonte y luego une `(nemonico, fecha_corte)` con `(nemonico, fecha)`; se valida una fila por valor y corte. No se rellenan días sin cotización: la línea de precio se corta en los días hábiles sin cierre.
- La etiqueta observada reutiliza `scripts/processing/etiqueta.py`, la misma definición que usa el pipeline: ALTO si algún |retorno diario| ≥ 2,5 % en (corte, corte + 5 días calendario]; umbral provisional visible en la interfaz. Sin horizonte completo o sin retornos → «Pendiente de evaluación», excluido de precisión, recall, F1 y soporte. Con el lote 2 y todo el periodo, el seguimiento reproduce la evaluación de `evaluacion.json` (346 cortes, soporte 73, F1 0,777). Las métricas registradas por el pipeline (prueba temporal y baseline) se muestran aparte.
- La proporción ALTO es conteo ALTO ÷ evaluados del mismo corte o periodo; no se promedian ratios, no se suman precios y los montos se muestran por día en su moneda (aviso si hay más de una).
- `actividad_sab_diaria` se agrega por fecha antes de usarla. Si el HHI falta, no es único o la cobertura SAB no es COMPLETA y trazable, se muestra «Sin dato de cobertura suficiente».
- En BigQuery cada lectura selecciona solo sus columnas y usa parámetros (`@version`, `@horizonte`, `@desde`, `@hasta`, `@fecha`, `@nemonico`). Los resultados se cachean 5 minutos; «↻ Actualizar datos» vacía la caché.

**Pruebas**

```bash
python -m pytest -q
```

`tests/test_app.py` recorre las pantallas con Streamlit AppTest (navegación, versión y fecha, pendientes, lote 2, corrección al refrescar y repetición idempotente); `tests/test_lectura.py` cubre el cruce, la etiqueta y la cobertura; `tests/test_bigquery_adapter.py` usa un cliente BigQuery simulado. Si la carpeta temporal del sistema no es accesible, añadir `--basetemp=<carpeta>`.

### Demo integral: App → Backend → Bronze → Silver → Gold → BigQuery → ML → App

#### Componentes

| Capa | Archivo | Rol |
|---|---|---|
| Backend (FastAPI) | `backend/api.py` | `POST /api/ingesta/cotizaciones-json`, `GET /api/ingesta/estado/{run_id}`, `GET /api/indicadores/mercado`, `GET /api/ml/predicciones`, `GET /api/ml/metricas` (+ `/api/ingesta/validar`, `/api/salud`; documentación en `/docs`). |
| Servicios reutilizables | `backend/servicios.py` | Misma lógica para FastAPI y Streamlit (en proceso o vía HTTP con `backend/cliente.py`). |
| Ingesta | `backend/validacion.py`, `backend/almacen.py`, `backend/orquestacion.py` | Valida el JSON SMV (`Resultado`), deposita el original sin sobrescritura en `gs://<BRONZE_LANDING_BUCKET>/<prefijo>/run_id=<run_id>/cotizaciones_<sha256>.json` (o carpeta local) y dispara `INGESTION_WORKFLOW_NAME` con `run_id`. |
| Orquestador local | `backend/orquestador_local.py` | Simula el workflow en modo `local`: Bronze → Silver → Quality → Gold (snapshot nuevo) → job ML con el mismo `run_id`/`attempt_id`. |
| Lecturas | `backend/consultas.py`, `backend/indicadores.py` | BigQuery con `maximum_bytes_billed`, columnas explícitas y parámetros; time travel para «antes vs. después». |
| App | `app_demo.py` | Pestañas: carga y trazabilidad, valor de negocio BVL, predicciones ML. Sin controles de publicación. |
| Workflow (plantilla) | `workflows/ingesta_cotizaciones.yaml` | Contrato del argumento y del batch Dataproc Serverless 2.2 (no desplegado). |

Estados por `run_id`: **EN_PROCESO** (workflow activo) · **RECHAZADO** (validación de entrada, Quality o falla, con motivo) · **PROCESADO** (Gold y ML en `ml_analytics_staging`) · **PUBLICADO** (corrida en `gold_analytics.ml_corridas_registro`). La App y el backend no escriben en Silver/Gold ni autorizan publicaciones: la publicación final la decide `ENABLE_FINAL_GOLD_WRITE` en el workflow/job ML (predeterminado `false`).

#### Variables de entorno

| Variable | Predeterminado | Uso |
|---|---|---|
| `BVL_ENV` | `local` | `local` (carpetas + SQLite + orquestador local) o `gcp` (GCS + Workflows + BigQuery). |
| `BRONZE_LANDING_BUCKET` / `BRONZE_LANDING_PREFIX` | — / `smv/cotizaciones/landing` | Landing autorizado (solo nombre del bucket). Obligatorio en `gcp`. |
| `INGESTION_WORKFLOW_NAME` / `WORKFLOW_REGION` | — / `southamerica-west1` | Workflow a ejecutar. Obligatorio en `gcp`. |
| `BQ_MAX_BYTES_BILLED` | `1000000000` | Tope por consulta (backend y adaptador `lectura.py`). |
| `ENABLE_FINAL_GOLD_WRITE` | `false` | Solo lo lee el job ML: `true` ⇒ MERGE en Gold y estado PUBLICADO; `false` ⇒ solo staging (PROCESADO). |
| `BVL_BACKEND_URL` | vacío | Si se define, Streamlit llama al backend por HTTP; si no, usa los servicios en proceso. |
| `BVL_LOCAL_ROOT`, `BVL_GOLD_BASE_DIR`, `ML_DB`, `ML_STAGING_DB` | `outputs/tmp/plataforma_local`, `data/sample`, `outputs/riesgo.sqlite`, `outputs/tmp/ml_staging.sqlite` | Rutas del modo local. |
| `LOCAL_ML_MODEL`, `LOCAL_ML_VERSION`, `LOCAL_ML_ENABLED`, `LOCAL_WORKFLOW_AUTORUN` | `outputs/tmp/rf-v1`, `rf-v1`, `true`, `true` | Job ML del orquestador local. Sin modelo, la etapa ML se omite y el lote queda PROCESADO. |

#### Pipeline ML alineado (Dataproc Serverless 2.2 LTS)

- `--run-id` / `--attempt-id` (o `BVL_RUN_ID` / `BVL_ATTEMPT_ID`): el workflow propaga el `run_id` de la ingesta; `ml_corridas_registro` tiene una fila por `(run_id, attempt_id)` y nunca se sobrescribe.
- Antes de iniciar Spark, `--gold` se compara con los metadatos oficiales (`scripts/processing/versiones_gold.py`): etiqueta `version_gold` de cada tabla en `gcp` (`GOLD_VERSION_LABEL`), `versiones_gold.json` del snapshot en local.
- Al entrenar, el modelo se guarda en `gs://bvl26-gold-7f3a9c/ml/modelos/<modelo_version>/<run_id>_attempt_<attempt_id>/` (local: `outputs/tmp/modelos/...` o una `--model` nueva) sin `overwrite()`.
- Staging en `bvl-analytics-2026.ml_analytics_staging` (`ml_pred_<run>_a<attempt>`, `ml_corridas_<run>_a<attempt>`), escritura `errorifexists`/`WRITE_EMPTY` y **sin borrado en `finally`**: expira por la política de 7 días del dataset.
- **Cambio de comportamiento local:** sin `ENABLE_FINAL_GOLD_WRITE=true`, `riesgo.py --env local` publica en `ML_STAGING_DB` y no en `outputs/riesgo.sqlite`. Para reproducir los pasos anteriores de este README, definir `$env:ENABLE_FINAL_GOLD_WRITE = "true"` (afecta solo a la SQLite local).
- `config/salidas_ml.sql` añade `attempt_id`, `metricas_json` y `modelo_uri` al registro (con `ALTER TABLE` de migración comentado).

Ejemplo documental de batch (no ejecutar sin autorización):

```bash
gcloud dataproc batches submit pyspark scripts/processing/riesgo.py --version=2.2 --project=bvl-analytics-2026 --region=southamerica-west1 --service-account=sa-bvl-ml@bvl-analytics-2026.iam.gserviceaccount.com --py-files=bvl.zip -- --env gcp --load-model --model "gs://bvl26-gold-7f3a9c/ml/modelos/rf-v1/<run_id>_attempt_<n>" --version rf-v1 --gold "$V_MERCADO" "$V_SAB" "$V_EMPRESA" --run-id "$RUN_ID" --attempt-id 1 --enable-final-gold-write false
```

#### Levantar la demo en local (PowerShell, desde la raíz)

```powershell
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
$env:HADOOP_HOME = (Resolve-Path .venv/hadoop).Path; $env:Path = "$env:HADOOP_HOME\bin;$env:Path"
$env:SPARK_HOME = (Resolve-Path .venv/Lib/site-packages/pyspark).Path; $env:SPARK_LOCAL_IP = '127.0.0.1'
$env:PYSPARK_PYTHON = (Get-Command python).Source
$env:BVL_ENV = "local"; $env:ENABLE_FINAL_GOLD_WRITE = "true"   # true solo en local para ver PUBLICADO
python -m scripts.ingestion.muestra --lote 1                      # una vez
python -m scripts.processing.riesgo --env local --model outputs/tmp/rf-v1 --version rf-v1 --gold muestra1 muestra1 muestra1   # una vez (ruta nueva)
python -m backend.api                                             # terminal 1 → http://127.0.0.1:8080/docs
```

```powershell
# terminal 2
.\.venv\Scripts\Activate.ps1
$env:BVL_BACKEND_URL = "http://127.0.0.1:8080"
python -m streamlit run app_demo.py                               # http://localhost:8501
```

En la pestaña 1, descargar «JSON de ejemplo» (o un JSON SMV real con valores presentes en Gold), validarlo, enviarlo y pulsar «↻ Actualizar estado» hasta ver PROCESADO/PUBLICADO; las pestañas 2 y 3 se vuelven a consultar al cambiar el estado. Para GCP: `BVL_ENV=gcp`, `BRONZE_LANDING_BUCKET`, `INGESTION_WORKFLOW_NAME` y ADC de `sa-bvl-app` (sin ejecutar aún: pendiente de autorización IAM).

Pruebas: `python -m pytest -q` (`tests/test_backend.py`, `tests/test_gcp_contratos.py`, `tests/test_app_demo.py` cubren carga válida, rechazo, seguimiento por `run_id`, refresco tras la ingesta y los contratos GCP con clientes simulados).

#### Contrato Gold–ML

El diccionario versionado en `config/diccionario_gold.csv` proviene del commit `2034a909` de Piero. Se consume una proyección de sus columnas. Los identificadores conservan su tipo cadena y los montos SAB su decimal original.

| Producto | Grano y organización física Gold | Uso en ML |
|---|---|---|
| mercado_valor_diario | nemonico, fecha · partición fecha · cluster nemonico | Una fila por valor y día, retorno Gold, rango, macro y monto individual. |
| actividad_sab_diaria | fecha, codigo_sab · partición fecha · cluster codigo_sab | Un HHI por fecha cuando todas las filas tienen cobertura completa, trazabilidad y el mismo HHI presente. |
| empresa_trimestre | id_registro · partición fecha_fin_trimestre · cluster id_registro, rpj | Por RUC, último trimestre apto cuyo cierre e ingesta ya ocurrieron. Si varias filas disponibles compiten en ese trimestre, los ratios quedan nulos. |

Las claves nulas o duplicadas interrumpen el proceso. La fecha de ingesta aproxima la disponibilidad en la plataforma. La reconstrucción histórica exacta requiere snapshots disponibles en cada corte. La frecuencia cuenta cierres válidos en 20 días calendario divididos entre 20, incluidos fines de semana. La volatilidad es la desviación estándar muestral del retorno Gold en esa ventana. Los primeros cortes pueden tener historia parcial. El modelo imputa faltantes con medianas aprendidas en entrenamiento. Los KPI visibles cuentan valores por fecha y presentan el HHI diario observado. Los ratios financieros se consumen por observación.

#### Etiqueta y evaluación

Para la demostración, el objetivo representa el mayor movimiento absoluto de un retorno diario Gold en los cinco días calendario siguientes. BAJO corresponde a menos de 1 %, MEDIO a entre 1 % inclusive y 2,5 % exclusivo, y ALTO a 2,5 % o más. Son umbrales de trabajo pendientes de validación de negocio. Solo se evalúan horizontes completos con al menos un retorno observado. La predicción sí incluye los cortes recientes sin etiqueta. Los rendimientos suministrados heredan el tratamiento de eventos corporativos de Gold.

`--split` fija el último día permitido para las etiquetas de entrenamiento. La evaluación comienza en fechas de observación posteriores. El bosque usa 24 árboles, profundidad máxima 5 y seed 42 configurable. El baseline asigna la clase más frecuente en entrenamiento. `outputs/performance/evaluacion.json` conserva matrices (filas reales, columnas predichas en orden 0, 1, 2), soporte, precisión, recall y F1 de ALTO. El score en [0, 1] es la esperanza de la clase dividida entre dos.

#### Publicación y auditoría

`config/salidas_ml.sql` define las dos salidas con sus nombres y tipos. La clave de predicción es (nemonico, fecha_corte, horizonte_dias, modelo_version). El SHA-256 cubre RUC y el vector ordenado antes de imputar, incluidos los nulos. La publicación reevalúa el snapshot para capturar cambios en ventanas históricas. Compara el hash y las tres versiones declaradas por el productor. Una versión global nueva actualiza también la procedencia de filas con iguales variables. Usar snapshots completos que conserven las claves vigentes. La eliminación de claves retiradas requiere una política de bajas del productor.

La clave de auditoría es run_id. La publicación de cambios y el registro de conteos se confirman en una transacción. Un reintento idéntico conserva el run_id original de cada predicción y agrega una corrida con cero cambios. La muestra no necesita credenciales.

#### Despliegue previsto en Dataproc y BigQuery

Usar un clúster existente Spark 3.5 en southamerica-west1 con el conector Spark–BigQuery compatible, cliente Python google-cloud-bigquery y ADC de la cuenta de ejecución. Aprovisionar previamente las dos tablas de salida con el DDL entregado. Empaquetar el directorio scripts como paquete Python importable (desde la raíz, `python -m zipfile -c bvl.zip scripts`). Usar versiones reales de origen, corte apropiado para el histórico y un prefijo GCS nuevo por modelo. Ejemplo documental para una futura ejecución autorizada:

```bash
gcloud dataproc jobs submit pyspark scripts/processing/riesgo.py --py-files=bvl.zip --project=bvl-analytics-2026 --region=southamerica-west1 --cluster="$CLUSTER" -- --env gcp --model "gs://$BUCKET/modelos/rf-v1" --version rf-v1 --split 2024-04-30 --gold "$V_MERCADO" "$V_SAB" "$V_EMPRESA"
```

Las actualizaciones usan el mismo comando con `--load-model`. Streamlit usa `DATA_BACKEND=bigquery` y ADC. El despliegue remoto queda pendiente de validación del equipo.

| Identidad | Acceso requerido |
|---|---|
| App | Crear jobs de consulta en el proyecto y leer las dos tablas ML, `mercado_valor_diario` y `actividad_sab_diaria` (solo lectura). |
| Cuenta del job Spark | Lectura de las tres Gold, sesiones de Storage Read en el proyecto, creación de jobs y lectura/escritura de las dos salidas. La tabla intermedia ml_stage por corrida requiere creación, escritura, lectura y eliminación en el dataset. Restringir el acceso al prefijo de modelos y a los artefactos del job en GCS. |
| Operador de clúster existente | Enviar y consultar jobs, usar el clúster designado y depositar el paquete de trabajo en el bucket de staging. |

Consultar las referencias de [Storage Read](https://docs.cloud.google.com/bigquery/docs/reference/storage), [roles BigQuery](https://docs.cloud.google.com/bigquery/docs/access-control) y [permisos Dataproc](https://docs.cloud.google.com/managed-spark/docs/concepts/iam/iam).

#### Recorrido de la exposición y recepción local

Abrir la aplicación React con el backend local desde la raíz del proyecto:

```powershell
cd web
npm.cmd run build
cd ..
$env:DATA_BACKEND = "sample"
.\.venv\Scripts\python -m scripts.integration.api
```

En http://127.0.0.1:8000, Inicio resume el corte, Mercado explora precios históricos y Empresas muestra informes Gold disponibles a esa fecha. Predicciones compara las alertas con los resultados posteriores y la línea base. El conector BigQuery usa las tablas del dataset configurado y consultas parametrizadas. La verificación de esta entrega se hace en local.

**Demostración verificable hoy.** En Cargar datos, descargar el CSV de práctica, validarlo y abrir Seguimiento. Repetir el mismo archivo conserva el identificador de recepción. Repetir una fila dentro del archivo provoca un rechazo con su número de registro. La vista previa grafica cierres del archivo. El panel principal consulta exclusivamente las fuentes Gold y ML publicadas.

La recepción conserva los bytes originales, SHA-256, hora UTC, tiempo de validación, errores y solicitud en SQLite. Por defecto se guarda en `outputs/tmp/recepcion`; `BVL_RECEPCION_DIR` permite elegir un directorio persistente. La demo HTTP escucha en loopback y admite archivos UTF-8 de hasta 16 MiB. Mantener la recepción local antes de habilitar autenticación de usuarios para cualquier despliegue compartido.

**Integración con el equipo de ingesta.** El lanzador de cotizaciones disponible en `origin/main:scripts/pipeline/ejecutar_incremental.sh` permite planificar. El formato de origen documentado es JSON SMV con un arreglo Resultado. Los CSV se validan y quedan en recepción. Con una bandeja local expresamente acordada, el operador puede configurar `BVL_BANDEJA_SMV_LOCAL` apuntando a un directorio existente. Al solicitar un JSON válido, se entrega el original atómicamente como `cotizaciones_<sha256>.json`. El receptor del equipo se encarga de ingresarlo por Bronze. Sin bandeja, la solicitud permanece registrada. La entrega no acredita ejecución.

Para seguimiento, `BVL_AUDITORIA_COTIZACIONES` apunta al directorio de confianza con las auditorías JSON del procesador de Daniela. La API vincula la ruta Bronze exacta con el SHA-256 del original y muestra el run del procesador, nuevas, corregidas, repetidas y sin cambios. Un informe de staging sigue figurando como staging. La interfaz actualiza solicitudes pendientes cada 15 segundos. No hay autorización remota ni estados deducidos del reloj.

**Para la demo integral pendiente:** acordar con Daniela el receptor autorizado y la correspondencia cuando Bronze informe un directorio o glob; con Quality, la evidencia de aprobación del lote; con Piero, la publicación Gold y sus versiones; y con Liz, la autorización de BigQuery. Correlacionar esas evidencias con la corrida ML antes de atribuir cambios en el panel a un archivo cargado. Hasta entonces, la prueba incremental Gold→ML de los lotes de muestra y la recepción web son demostraciones independientes.

---

## Autores
| Nombres y apellidos | Rol |
|---|---:|
| Mendoza Santos, Piero | Análisis de modelado |
| Nieve Viera, Daniela | Ingeniería de datos |
| Ramirez Castillo, Lizeth | Calidad y documentación |
| Tandaypan Segura, Matthew | Coordinación |
