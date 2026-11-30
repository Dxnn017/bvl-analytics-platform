"""Modelo base entrenado: Regresion Logistica Multinomial con el target oficial (etiqueta.py).

    python -m scripts.ml.modelo_base_logistica --data <dir Gold CSV> --split 2024-12-31

Mismo pipeline que el Random Forest de riesgo.py: mismas tablas Gold, mismas features (features()),
misma etiqueta BAJO/MEDIO/ALTO (horizonte 5 dias, ALTO >= 2,5 %), mismo corte temporal, misma
seleccion de variables activas e imputacion por mediana, mismas metricas (metrics()). Solo cambia el
clasificador: LogisticRegression(family="multinomial") con StandardScaler (necesario para un modelo
lineal; el RF no lo requiere). Solo local: no escribe en GCP ni modifica el modelo final.
"""
import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import Imputer, StandardScaler, VectorAssembler
from pyspark.sql import SparkSession, functions as F

from scripts.processing import riesgo
from scripts.processing.etiqueta import HORIZON, UMBRAL_ALTO, UMBRAL_MEDIO


def exactitud(m):
    total = sum(map(sum, m))
    return sum(m[i][i] for i in range(3)) / total if total else 0


def por_clase(m):
    out = {}
    for i, n in enumerate(("BAJO", "MEDIO", "ALTO")):
        tp, real, pred = m[i][i], sum(m[i]), sum(r[i] for r in m)
        p, r = (tp / pred if pred else 0), (tp / real if real else 0)
        out[n] = dict(precision=p, recall=r, f1=2 * p * r / (p + r) if p + r else 0, soporte=real)
    out["f1_macro"] = sum(out[n]["f1"] for n in ("BAJO", "MEDIO", "ALTO")) / 3
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", type=Path, required=True)
    ap.add_argument("--split", default="2024-12-31")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--salida", type=Path, default=Path("docs/evidencias/ml_modelo_base_logistica.json"))
    a = ap.parse_args()
    inicio = time.time()
    spark = (SparkSession.builder.appName("BVL modelo base LR").config("spark.sql.session.timeZone", "UTC")
             .config("spark.driver.memory", "4g").getOrCreate())
    args = argparse.Namespace(env="local", data=a.data, split=a.split)
    data = riesgo.features(*riesgo.inputs(spark, args)).cache()
    train = data.filter((F.date_add("fecha", HORIZON) <= F.lit(a.split)) & F.col("label").isNotNull())
    clases = {int(r.label): r["count"] for r in train.groupBy("label").count().collect()}
    presentes = train.select([F.count(c).alias(c) for c in riesgo.FEATURES]).first().asDict()
    activas = [c for c in riesgo.FEATURES if presentes[c] > 0]
    imputadas = [c + "_imputado" for c in activas]
    lr = LogisticRegression(family="multinomial", maxIter=100, regParam=0.0, elasticNetParam=0.0,
                            standardization=False, featuresCol="escaladas")
    modelo = Pipeline(stages=[Imputer(inputCols=activas, outputCols=imputadas, strategy="median"),
                              VectorAssembler(inputCols=imputadas, outputCol="features"),
                              StandardScaler(inputCol="features", outputCol="escaladas", withMean=True, withStd=True),
                              lr]).fit(train)
    test = modelo.transform(data.filter(F.col("fecha") > F.lit(a.split))).filter("label IS NOT NULL").cache()
    m = riesgo.metrics(test.groupBy("label", "prediction").count().collect())
    mayoritaria = max(clases, key=lambda k: (clases[k], -k))
    base = riesgo.metrics(test.withColumn("prediction", F.lit(float(mayoritaria))).groupBy("label", "prediction").count().collect())
    resumen = lambda x: {**x, "exactitud": exactitud(x["matriz"]), "por_clase": por_clase(x["matriz"])}
    lrm = modelo.stages[-1]
    reporte = dict(
        experimento="modelo_base_regresion_logistica_multinomial",
        generado_utc=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        datos=str(a.data), corte=a.split, horizonte_dias=HORIZON, umbrales=dict(medio=UMBRAL_MEDIO, alto=UMBRAL_ALTO),
        clases=["BAJO", "MEDIO", "ALTO"], features=activas,
        features_excluidas=[c for c in riesgo.FEATURES if c not in activas],
        filas_entrenamiento=train.count(), filas_prueba=test.count(),
        distribucion_entrenamiento={["BAJO", "MEDIO", "ALTO"][k]: v for k, v in sorted(clases.items())},
        algoritmo=dict(nombre="LogisticRegression", family="multinomial", maxIter=100, regParam=0.0,
                       escalado="StandardScaler(withMean, withStd)", imputacion="mediana",
                       iteraciones=lrm.summary.totalIterations if lrm.hasSummary else None),
        modelo_base_logistica=resumen(m), baseline_mayoritario=resumen(base),
        duracion_segundos=round(time.time() - inicio, 1), spark=spark.version)
    a.salida.parent.mkdir(parents=True, exist_ok=True)
    a.salida.write_text(json.dumps(reporte, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(json.dumps({k: reporte[k] for k in ("filas_entrenamiento", "filas_prueba", "distribucion_entrenamiento")}, indent=2))
    for nombre in ("modelo_base_logistica", "baseline_mayoritario"):
        x = reporte[nombre]
        print(nombre, "exactitud=%.4f f1_alto=%.4f precision_alto=%.4f recall_alto=%.4f f1_macro=%.4f"
              % (x["exactitud"], x["f1_alto"], x["precision_alto"], x["recall_alto"], x["por_clase"]["f1_macro"]))
        print("  matriz", x["matriz"])
    spark.stop()


if __name__ == "__main__":
    main()
