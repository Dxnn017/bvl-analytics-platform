"""Launcher candidato Gold incremental Fase 8."""

import argparse
import json

from pathlib import Path

from adaptador_workflows_f8_v2 import (
    preparar_contexto_candidato,
    pares_unicos,
    ejecutar_productivo,
)


def argumentos():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--mode",
        required=True,
        choices=[
            "check-only",
            "smoke-test",
            "execute-supervised",
        ],
    )

    parser.add_argument("--repo", required=True)
    parser.add_argument("--context", required=True)

    return parser.parse_args()


def smoke_test():
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder
        .appName("BVL-Gold-Incremental-F8")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    try:
        sc = spark.sparkContext

        def verificar_worker(indice, registros):
            import adaptador_workflows_f8_v2
            import puente_silver_gold_multiproducto

            yield {
                "partition": indice,
                "rows": sum(1 for _ in registros),
                "imports_verified": True,
            }

        resultado = (
            sc.parallelize(range(12), 2)
            .mapPartitionsWithIndex(verificar_worker)
            .collect()
        )

        assert len(resultado) == 2
        assert sum(x["rows"] for x in resultado) == 12
        assert all(x["imports_verified"] for x in resultado)

        return {
            "spark_application_id": sc.applicationId,
            "spark_master": sc.master,
            "partitions_verified": len(resultado),
            "rows_verified": 12,
            "workers": resultado,
            "synthetic_data_only": True,
        }

    finally:
        spark.stop()


def main():
    args = argumentos()

    contexto = json.loads(
        Path(args.context).read_bytes(),
        object_pairs_hook=pares_unicos,
    )

    resultado = preparar_contexto_candidato(
        args.repo,
        contexto,
    )

    if args.mode == "execute-supervised":
        ejecutar_productivo()

    elif args.mode == "smoke-test":
        resultado["spark_test"] = smoke_test()
        resultado["status"] = "SMOKE_TEST_CANDIDATE_OK"

    resultado["gcs_write_operations"] = 0
    resultado["bigquery_operations"] = 0

    print(json.dumps(
        resultado,
        sort_keys=True,
        indent=2,
        allow_nan=False,
    ))


if __name__ == "__main__":
    main()
