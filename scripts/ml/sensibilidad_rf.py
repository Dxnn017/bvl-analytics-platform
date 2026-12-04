"""Sensibilidad de hiperparametros del Random Forest con validacion temporal (sin tocar la prueba 2025).

    python -m scripts.ml.sensibilidad_rf --data <dir Gold CSV>

Mismo pipeline que riesgo.py (features, etiqueta oficial, variables activas, imputacion por mediana).
Particion SOLO dentro del periodo de entrenamiento del modelo final (etiquetas que cierran <= 2024-12-31):
- ajuste: etiquetas cuya ventana cierra <= 2023-12-31
- validacion: fechas de 2024 cuya ventana cierra <= 2024-12-31
El conjunto de prueba (fecha > 2024-12-31) no se usa. Imputer se ajusta solo con el subconjunto de ajuste.
"""
import argparse
import itertools
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.feature import Imputer, VectorAssembler
from pyspark.sql import SparkSession, functions as F

from scripts.processing import riesgo
from scripts.processing.etiqueta import HORIZON

ARBOLES = (12, 24, 48, 96)
PROFUNDIDAD = (3, 5, 8, 12)


def macro(m):
    f1 = []
    for i in range(3):
        tp, real, pred = m[i][i], sum(m[i]), sum(r[i] for r in m)
        p, r = (tp / pred if pred else 0), (tp / real if real else 0)
        f1.append(2 * p * r / (p + r) if p + r else 0)
    return sum(f1) / 3


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", type=Path, required=True)
    ap.add_argument("--fin-ajuste", default="2023-12-31")
    ap.add_argument("--fin-validacion", default="2024-12-31")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--salida", type=Path, default=Path("docs/evidencias/ml_sensibilidad_rf.json"))
    a = ap.parse_args()
    t0 = time.time()
    spark = (SparkSession.builder.appName("BVL sensibilidad RF").config("spark.sql.session.timeZone", "UTC")
             .config("spark.driver.memory", "4g").getOrCreate())
    data = riesgo.features(*riesgo.inputs(spark, argparse.Namespace(env="local", data=a.data, split=a.fin_validacion))).cache()
    lab = data.filter(F.col("label").isNotNull())
    ajuste = lab.filter(F.date_add("fecha", HORIZON) <= F.lit(a.fin_ajuste)).cache()
    valid = lab.filter((F.col("fecha") > F.lit(a.fin_ajuste)) & (F.date_add("fecha", HORIZON) <= F.lit(a.fin_validacion))).cache()
    presentes = ajuste.select([F.count(c).alias(c) for c in riesgo.FEATURES]).first().asDict()
    activas = [c for c in riesgo.FEATURES if presentes[c] > 0]
    imputadas = [c + "_imputado" for c in activas]
    filas = []
    for n, d in itertools.product(ARBOLES, PROFUNDIDAD):
        t = time.time()
        modelo = Pipeline(stages=[Imputer(inputCols=activas, outputCols=imputadas, strategy="median"),
                                  VectorAssembler(inputCols=imputadas, outputCol="features"),
                                  RandomForestClassifier(seed=a.seed, numTrees=n, maxDepth=d)]).fit(ajuste)
        m = riesgo.metrics(modelo.transform(valid).groupBy("label", "prediction").count().collect())
        mt = riesgo.metrics(modelo.transform(ajuste).groupBy("label", "prediction").count().collect())
        fila = dict(num_trees=n, max_depth=d, f1_alto_validacion=m["f1_alto"], f1_macro_validacion=macro(m["matriz"]),
                    recall_alto_validacion=m["recall_alto"], precision_alto_validacion=m["precision_alto"],
                    f1_alto_ajuste=mt["f1_alto"], brecha_f1_alto=mt["f1_alto"] - m["f1_alto"],
                    segundos=round(time.time() - t, 1))
        filas.append(fila)
        print("arboles=%3d prof=%2d  F1_ALTO val=%.4f macro=%.4f  ajuste=%.4f brecha=%+.4f  (%.0fs)"
              % (n, d, fila["f1_alto_validacion"], fila["f1_macro_validacion"], fila["f1_alto_ajuste"],
                 fila["brecha_f1_alto"], fila["segundos"]), flush=True)
    mejor = max(filas, key=lambda f: f["f1_alto_validacion"])
    elegido = next(f for f in filas if f["num_trees"] == 24 and f["max_depth"] == 5)
    reporte = dict(experimento="sensibilidad_hiperparametros_random_forest",
                   generado_utc=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), datos=str(a.data),
                   particion=dict(ajuste=f"ventana de etiqueta cierra <= {a.fin_ajuste}",
                                  validacion=f"{a.fin_ajuste} < fecha y ventana cierra <= {a.fin_validacion}",
                                  prueba_2025="no utilizada"),
                   filas_ajuste=ajuste.count(), filas_validacion=valid.count(), features=activas,
                   grilla=dict(num_trees=list(ARBOLES), max_depth=list(PROFUNDIDAD)), seed=a.seed,
                   resultados=filas, mejor_por_f1_alto=mejor, configuracion_elegida_24_5=elegido,
                   duracion_segundos=round(time.time() - t0, 1))
    a.salida.write_text(json.dumps(reporte, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print("MEJOR", mejor)
    print("ELEGIDA_24_5", elegido)
    spark.stop()


if __name__ == "__main__":
    main()
