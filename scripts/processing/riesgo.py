"""Pipeline común para snapshots locales y tablas Gold de BigQuery."""
import argparse
import csv
import json
import os
from pathlib import Path
from uuid import uuid4

from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.feature import Imputer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, Window, functions as F

from scripts.ingestion.muestra import TABLES, RATIOS
from scripts.integration.registro import persist, sufijo
from scripts.processing import versiones_gold
from scripts.processing.etiqueta import HORIZON, UMBRAL_ALTO, UMBRAL_MEDIO

PROYECTO = "bvl-analytics-2026"
DATASET = f"{PROYECTO}.gold_analytics"
STAGING = f"{PROYECTO}.ml_analytics_staging"
MODELOS_GCP = "gs://bvl26-gold-7f3a9c/ml/modelos"
MODELOS_LOCAL = "outputs/tmp/modelos"
FEATURES = ["retorno_diario_pct", "rango_intradia_pct", "dias_desde_cierre_anterior",
            "frecuencia_cotizacion_20d", "volatilidad_20d_pct", "monto_negociado",
            "tipo_cambio_venta", "embig_peru", "hhi_mercado_fecha", *RATIOS]
HORIZON = 5


def inputs(spark, args):
    if args.env == "local":
        with open("config/diccionario_gold.csv", encoding="utf8") as handle:
            dictionary = {(r["producto"], r["columna"]): r["spark_type"] for r in csv.DictReader(handle)}
    for table in TABLES:
        if args.env == "gcp":
            dataset = f"{getattr(args, 'project', PROYECTO)}.{getattr(args, 'gold_dataset', 'gold_analytics')}"
            yield spark.read.format("bigquery").option("table", f"{dataset}.{table}").load()
        else:
            path = args.data / f"{table}.csv"
            with path.open(encoding="utf8") as handle:
                names = next(csv.reader(handle))
            schema = ", ".join(f"{name} {dictionary[table, name]}" for name in names)
            yield spark.read.schema(schema).option("header", True).option("mode", "FAILFAST").csv(str(path.resolve()))


def unique(df, keys):
    invalid = df.groupBy(*keys).count().filter("count > 1 OR " + " OR ".join(f"{k} IS NULL" for k in keys))
    if invalid.take(1):
        raise ValueError(f"Clave Gold inválida: {keys}")


def features(market, sab, firms):
    unique(market, ["nemonico", "fecha"])
    unique(sab, ["fecha", "codigo_sab"])
    unique(firms, ["id_registro"])
    day = F.datediff("fecha", F.lit("1970-01-01"))
    order = Window.partitionBy("nemonico").orderBy(day)
    past = order.rangeBetween(-19, 0)
    future = order.rangeBetween(1, HORIZON)
    daily = sab.groupBy("fecha").agg(F.when(
        (F.count("hhi_diario") == F.count("*")) & (F.countDistinct("hhi_diario") == 1)
        & (F.min(F.when(F.expr("cobertura_completa AND trazabilidad_verificada AND estado_cobertura = 'COMPLETA'"), 1).otherwise(0)) == 1),
        F.max("hhi_diario")).alias("hhi_mercado_fecha"))
    market = (market.withColumn("frecuencia_cotizacion_20d", F.count(F.when(
        (F.col("precio_cierre") > 0) & (F.col("dias_desde_cierre_anterior").isNull() |
        (F.col("dias_desde_cierre_anterior") > 0)), 1)).over(past)/20)
        .withColumn("volatilidad_20d_pct", F.stddev_samp("retorno_diario_pct").over(past))
        .withColumn("movimiento_futuro", F.max(F.abs("retorno_diario_pct")).over(future))
        .withColumn("ultima_fecha", F.max("fecha").over(Window.partitionBy("nemonico")))
        .withColumn("label", F.when((F.date_add("fecha", HORIZON) <= F.col("ultima_fecha"))
                    & F.col("movimiento_futuro").isNotNull(),
                    F.when(F.col("movimiento_futuro") >= UMBRAL_ALTO, 2.0)
                     .when(F.col("movimiento_futuro") >= UMBRAL_MEDIO, 1.0).otherwise(0.0)))
        .join(daily, "fecha", "left"))
    firms = firms.filter("apto_kpi_general AND fecha_ingesta IS NOT NULL").select(
        F.col("ruc").alias("empresa_ruc"), "fecha_fin_trimestre", "fecha_ingesta", "id_registro", *RATIOS)
    joined = market.join(firms, (market.ruc == firms.empresa_ruc) &
                         (firms.fecha_fin_trimestre <= market.fecha) &
                         (firms.fecha_ingesta <= market.fecha), "left")
    by_key = Window.partitionBy("nemonico", "fecha")
    latest = joined.withColumn("period_rank", F.dense_rank().over(by_key.orderBy(
        F.col("fecha_fin_trimestre").desc()))).filter("period_rank = 1")
    latest = latest.withColumn("matches", F.count("id_registro").over(by_key))
    for ratio in RATIOS:
        latest = latest.withColumn(ratio, F.when(F.col("matches") == 1, F.col(ratio)))
    return latest.select("nemonico", "ruc", "fecha", "label", *FEATURES).dropDuplicates(["nemonico", "fecha"])


def metrics(counts):
    matrix = [[0]*3 for _ in range(3)]
    for row in counts:
        matrix[int(row.label)][int(row.prediction)] = row["count"]
    tp = matrix[2][2]
    actual, predicted = sum(matrix[2]), sum(r[2] for r in matrix)
    return dict(matriz=matrix, soporte_alto=actual, precision_alto=tp/predicted if predicted else 0,
                recall_alto=tp/actual if actual else 0, f1_alto=2*tp/(actual+predicted) if actual+predicted else 0)


def verificar_gold(args):
    """Detiene la corrida si --gold no coincide con las versiones oficiales (antes de leer datos)."""
    if args.env == "gcp":
        from google.cloud import bigquery
        client = bigquery.Client(project=args.project, location=args.region)
        oficiales = versiones_gold.oficiales_gcp(client, args.project, args.gold_dataset)
    else:
        oficiales = versiones_gold.oficiales_local(args.data)
    return versiones_gold.verificar(args.gold, oficiales)


def destino_modelo(args):
    """<raíz>/<modelo_version>/<run_id>_attempt_<attempt_id>/ — nunca una ruta ya usada."""
    sufijo(args.run_id, args.attempt_id)            # valida ambos identificadores
    raiz = args.models_root or (MODELOS_GCP if args.env == "gcp" else MODELOS_LOCAL)
    return f"{raiz.rstrip('/')}/{args.version}/{args.run_id}_attempt_{args.attempt_id}"


def run(spark, args):
    data = features(*inputs(spark, args)).cache()
    train = data.filter((F.date_add("fecha", HORIZON) <= F.lit(args.split)) & F.col("label").isNotNull())
    classes = train.groupBy("label").count().orderBy(F.desc("count"), "label").collect()
    if len(classes) != 3:
        raise ValueError("El entrenamiento requiere ejemplos de las tres clases")
    majority = classes[0].label
    # Una variable sin ningún valor en el entrenamiento no aporta y el Imputer no puede calcular su
    # mediana (p. ej. hhi_mercado_fecha si ninguna fecha tiene cobertura SAB COMPLETA): se excluye y se informa.
    presentes = train.select([F.count(c).alias(c) for c in FEATURES]).first().asDict()
    activas = [c for c in FEATURES if presentes[c] > 0]
    excluidas = [c for c in FEATURES if presentes[c] == 0]
    imputed = [f"{c}_imputado" for c in activas]
    pipeline = Pipeline(stages=[Imputer(inputCols=activas, outputCols=imputed, strategy="median"),
        VectorAssembler(inputCols=imputed, outputCol="features"),
        RandomForestClassifier(seed=args.seed, numTrees=24, maxDepth=5)])
    if args.load_model:
        from pyspark.ml import PipelineModel
        from pyspark.ml.util import JavaMLReader
        model = JavaMLReader(PipelineModel).load(args.model)
        activas = list(model.stages[0].getInputCols())     # las columnas las define el modelo guardado
    else:
        model = pipeline.fit(train.orderBy("fecha", "nemonico").coalesce(1))
        model.write().save(args.model)      # sin .overwrite(): falla si la ruta ya existe
    scored = model.transform(data.filter(F.col("fecha") > F.lit(args.split))).cache()
    test = scored.filter("label IS NOT NULL")
    model_metrics = metrics(test.groupBy("label", "prediction").count().collect())
    if not sum(map(sum, model_metrics["matriz"])):
        raise ValueError("Evaluación temporal vacía")
    baseline = metrics(test.withColumn("prediction", F.lit(majority)).groupBy("label", "prediction").count().collect())
    try:   # importancia de cada variable en el bosque (mismo orden que el VectorAssembler)
        pesos = model.stages[-1].featureImportances.toArray().tolist()
        importancias = sorted(({"feature": f, "importancia": float(w)} for f, w in zip(activas, pesos)),
                              key=lambda x: -x["importancia"])
    except (AttributeError, IndexError):
        importancias = []
    n_train = train.count()
    report = dict(seed=args.seed, corte=args.split, clase_baseline=majority, modelo=model_metrics, baseline=baseline,
                  run_id=args.run_id, attempt_id=args.attempt_id, modelo_uri=args.model,
                  features=activas, features_excluidas=[c for c in FEATURES if c not in activas] if args.load_model else excluidas,
                  importancias=importancias, filas_entrenamiento=n_train, horizonte_dias=HORIZON,
                  umbrales=dict(medio=UMBRAL_MEDIO, alto=UMBRAL_ALTO),
                  algoritmo=dict(nombre="RandomForestClassifier", num_trees=24, max_depth=5, imputacion="mediana"))
    print(json.dumps(report))
    if args.env == "local":
        path = Path(args.evaluacion)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report, indent=2), encoding="utf8")
    probs = vector_to_array("probability")
    run_id = args.run_id
    preds = scored.select("nemonico", "ruc", F.col("fecha").alias("fecha_corte"),
        F.lit(HORIZON).alias("horizonte_dias"), F.col("prediction").cast("int").alias("clase_predicha"),
        F.array(*map(F.lit, ["BAJO", "MEDIO", "ALTO"]))[F.col("prediction").cast("int")].alias("etiqueta_riesgo"),
        *[probs[i].alias(f"probabilidad_clase_{i}") for i in range(3)],
        ((probs[1]+2*probs[2])/2).alias("score_riesgo"), "frecuencia_cotizacion_20d",
        "volatilidad_20d_pct", "hhi_mercado_fecha", F.lit("RandomForest").alias("modelo_nombre"),
        F.lit(args.version).alias("modelo_version"), F.lit(run_id).alias("run_id"),
        *[F.lit(v).alias("version_gold_"+t) for t,v in zip(("mercado","sab","empresa"),args.gold)],
        F.sha2(F.to_json(F.struct("ruc", *FEATURES), {"ignoreNullFields":"false"}),256).alias("hash_features_entrada"),
        F.current_timestamp().alias("fecha_prediccion_utc"))
    if args.env == "gcp":
        return preds, report          # lo persiste ejecucion_ml (checkpoint + jobs BigQuery deterministas)
    persist(preds, args, run_id, report)


def parse_args(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument("--env", choices=["local","gcp"], default="local")
    p.add_argument("--data", type=Path, default=Path("data/sample"))
    p.add_argument("--db", default=os.getenv("ML_DB", "outputs/riesgo.sqlite"))
    p.add_argument("--staging-db", default=os.getenv("ML_STAGING_DB", "outputs/tmp/ml_staging.sqlite"))
    p.add_argument("--split", default="2024-04-30")
    p.add_argument("--evaluacion", default=os.getenv("ML_EVALUACION", "outputs/performance/evaluacion.json"),
                   help="Reporte de evaluación en local (no pisa el de la muestra si se indica otra ruta).")
    p.add_argument("--model", help="Modelo a cargar (--load-model). Al entrenar se calcula bajo --models-root; "
                                   "en local se admite una ruta explícita nueva.")
    p.add_argument("--models-root", default=os.getenv("ML_MODELS_URI"))
    p.add_argument("--version", required=True)
    p.add_argument("--gold", nargs=3, required=True)
    p.add_argument("--load-model", action="store_true")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--run-id", default=os.getenv("BVL_RUN_ID") or uuid4().hex)
    p.add_argument("--attempt-id", default=os.getenv("BVL_ATTEMPT_ID") or "1")
    p.add_argument("--project", default=os.getenv("GCP_PROJECT", PROYECTO))
    p.add_argument("--region", default=os.getenv("GCP_REGION", "southamerica-west1"))
    p.add_argument("--gold-dataset", default=os.getenv("GOLD_DATASET", "gold_analytics"))
    p.add_argument("--staging-dataset", default=os.getenv("ML_STAGING_DATASET", "ml_analytics_staging"))
    p.add_argument("--enable-final-gold-write", choices=["true", "false"],
                   default=os.getenv("ENABLE_FINAL_GOLD_WRITE", "false").strip().lower(),
                   help="Lo fija el workflow (variable ENABLE_FINAL_GOLD_WRITE); nunca la App.")
    p.add_argument("--verificador-quality", default=os.getenv("VERIFICADOR_QUALITY"),
                   help='Verificador de firma de Quality "paquete.modulo:funcion" (gcp: obligatorio).')
    args = p.parse_args(argv)
    if "." not in args.staging_dataset:
        args.staging_dataset = f"{args.project}.{args.staging_dataset}"
    args.publicar_final = args.enable_final_gold_write in ("1", "true", "yes", "si", "sí")
    if args.load_model and not args.model:
        p.error("--load-model requiere --model")
    if not args.load_model:
        if args.model and args.env == "gcp":
            p.error("En gcp el destino del modelo se calcula: <raíz>/<version>/<run_id>_attempt_<attempt_id>/")
        args.model = args.model or destino_modelo(args)
    if args.staging_dataset.split(".")[-1] != "ml_analytics_staging":
        p.error("El staging ML debe ser el dataset ml_analytics_staging.")
    return args


def main():
    args = parse_args()
    verificar_gold(args)
    if args.env == "gcp":
        return main_gcp(args)
    builder = SparkSession.builder.appName("BVL riesgo").config("spark.sql.session.timeZone","UTC")
    if args.env == "local":
        builder = builder.master("local[2]").config("spark.sql.shuffle.partitions","4")
    spark = builder.getOrCreate()
    try:
        run(spark,args)
    finally:
        spark.stop()


def main_gcp(args):
    """GCP: verifica la autorización Quality y el paquete ANTES de Spark; no repite intentos terminados y
    reanuda desde el último checkpoint (ver scripts/integration/ejecucion_ml.py)."""
    from scripts.integration import ejecucion_ml as E
    ejecucion = E.preparar(args)
    terminado = ejecucion.reclamar()
    if terminado:
        print(json.dumps(dict(terminado, nota="Intento ya completado: no se recalcula.")))
        return terminado
    rep = ejecucion.reporte()
    if rep is None and args.publicar_final:
        rep = ejecucion.derivar_de_checkpoint()    # publica el checkpoint autorizado: no recalcula
    if rep is None and ejecucion.modelo_guardado():
        args.load_model = True        # reanudación: el modelo de este intento ya se guardó; no se reentrena
    if rep is None:
        spark = SparkSession.builder.appName("BVL riesgo").config("spark.sql.session.timeZone", "UTC").getOrCreate()
        try:
            preds, report = run(spark, args)
            rep = ejecucion.guardar_predicciones(preds, report)
        finally:
            spark.stop()
    resultado = ejecucion.cargar_bigquery(rep)
    print(json.dumps(resultado))
    return resultado


if __name__ == "__main__":
    main()
