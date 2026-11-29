from pathlib import Path
from pyspark.sql import SparkSession, functions as F

from build_mercado_valor_diario import construir_gold as mercado
from build_actividad_sab_diaria import construir_gold as sab
from build_empresa_trimestre import construir_gold as empresa

from puente_silver_gold_multiproducto import (
    construir_candidatas_gold,
    MERCADO,
    SAB,
    EMPRESA,
)

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("BVL-Constructores-Reales-552")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.showConsoleProgress", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

raiz = Path.home() / "bvl_entregas/silver_20261109/silver"

persistidos = []


def materializar(df):
    resultado = df.localCheckpoint(eager=True)
    persistidos.append(resultado)
    return resultado


def cargar(ruta):
    return spark.read.parquet(str(raiz / ruta))


def modificar(df, campo, claves):
    fila = (
        df.filter(F.col(campo).isNotNull())
        .orderBy(*claves)
        .select(*claves)
        .first()
    )

    assert fila is not None, campo

    condicion = F.lit(True)

    for clave in claves:
        condicion = condicion & F.col(clave).eqNullSafe(
            F.lit(fila[clave])
        )

    assert df.filter(condicion).count() == 1

    return materializar(
        df.withColumn(
            campo,
            F.when(
                condicion,
                (F.col(campo) + F.lit(1)).cast(
                    df.schema[campo].dataType
                ),
            ).otherwise(F.col(campo)),
        )
    )


def construir(datos):
    return {
        MERCADO: materializar(
            mercado(
                datos["cotizaciones"],
                datos["tipo_cambio"],
                datos["embig"],
                datos["puente_ruc_nemonico"],
            )
        ),
        SAB: materializar(
            sab(datos["montos_sab"], None, None)
        ),
        EMPRESA: materializar(
            empresa(datos["principales_cuentas"])
        ),
    }


def diferencia(a, b):
    assert dict(a.dtypes) == dict(b.dtypes)
    columnas = a.columns

    return (
        a.select(*columnas)
        .exceptAll(b.select(*columnas)).count()
        + b.select(*columnas)
        .exceptAll(a.select(*columnas)).count()
    )


try:
    print("=== MUESTRAS SILVER ===", flush=True)

    cot = materializar(
        cargar("mercado_diario/cotizaciones")
        .filter(F.col("cierre_actual") > 0)
        .orderBy(F.desc("fecha_cotizacion"), "valor")
        .limit(100)
    )

    fechas = cot.select(
        F.col("fecha_cotizacion").alias("fecha")
    ).distinct()

    valores = cot.select(
        F.col("valor").alias("nemonico_valor")
    ).distinct()

    tc = materializar(
        cargar("macroeconomia/tipo_cambio")
        .join(fechas, "fecha", "left_semi")
    )

    embig = materializar(
        cargar("macroeconomia/embig")
        .join(fechas, "fecha", "left_semi")
    )

    puente = materializar(
        cargar("referencias_smv/puente_ruc_nemonico")
        .join(valores, "nemonico_valor", "left_semi")
    )

    sab_origen = cargar("mercado_diario/montos_sab")

    fechas_sab = (
        sab_origen.select("fecha_negociacion")
        .distinct()
        .orderBy(F.desc("fecha_negociacion"))
        .limit(2)
    )

    sab_muestra = materializar(
        sab_origen.join(
            fechas_sab,
            "fecha_negociacion",
            "left_semi",
        )
    )

    empresa_origen = cargar(
        "finanzas_empresariales/principales_cuentas"
    )

    grupos = ["rpj", "ejercicio", "trimestre_num"]

    grupos_muestra = (
        empresa_origen
        .filter(F.col("utilidad_neta").isNotNull())
        .select(*grupos)
        .distinct()
        .orderBy(*grupos)
        .limit(3)
    )

    empresa_muestra = materializar(
        empresa_origen.join(
            grupos_muestra, grupos, "left_semi"
        )
    )

    antes = {
        "cotizaciones": cot,
        "tipo_cambio": tc,
        "embig": embig,
        "puente_ruc_nemonico": puente,
        "montos_sab": sab_muestra,
        "principales_cuentas": empresa_muestra,
    }

    for nombre, df in antes.items():
        cantidad = df.count()
        assert cantidad <= 10000
        print("MUESTRA:", nombre, cantidad, flush=True)

    print("=== GOLD BASE REAL ===", flush=True)

    base = construir(antes)

    vigentes = dict(antes)

    vigentes["cotizaciones"] = modificar(
        cot,
        "cierre_actual",
        ["valor", "fecha_cotizacion"],
    )

    vigentes["montos_sab"] = modificar(
        sab_muestra,
        "MontoCompras",
        ["fecha_negociacion", "codigo_sab"],
    )

    vigentes["principales_cuentas"] = modificar(
        empresa_muestra,
        "utilidad_neta",
        ["id_registro"],
    )

    print("=== PUENTE REAL ===", flush=True)

    resultado = construir_candidatas_gold(
        antes,
        vigentes,
        base,
        version_silver_sab=None,
    )

    assert set(resultado["productos_afectados"]) == {
        MERCADO, SAB, EMPRESA
    }

    candidatos = {
        p: materializar(df)
        for p, df in resultado["candidatos"].items()
    }

    print("=== REFERENCIA ACOTADA ===", flush=True)

    referencia = construir(vigentes)

    controles = 0

    for producto in sorted(candidatos):

        candidato = candidatos[producto]
        filas = candidato.count()

        diferencias = diferencia(
            candidato, referencia[producto]
        )

        cambios = diferencia(
            base[producto], candidato
        )

        print(
            "PRODUCTO:", producto,
            "FILAS:", filas,
            "DIFERENCIAS_REFERENCIA:", diferencias,
            "DIFERENCIAS_BASE:", cambios,
            flush=True,
        )

        assert filas > 0, producto
        assert diferencias == 0, producto
        assert cambios > 0, producto
        assert filas == base[producto].count(), producto

        controles += 1

        print("CONSTRUCTOR_REAL_PASS:", producto)

    assert controles == 3
    assert resultado["publicacion_autorizada"] is False

    print("CONSTRUCTORES_REALES: 3/3")
    print("EQUIVALENCIA_INCREMENTAL: 3/3")
    print("MOCKS_UTILIZADOS: False")
    print("HISTORICO_REPROCESADO: False")
    print("QUALITY_VERIFICADO: False")
    print("PUBLICACION_AUTORIZADA: False")
    print("GCP_EJECUTADO: False")
    print("BIGQUERY_EJECUTADO: False")
    print("PUENTE_REAL_552_OK")

finally:
    for df in persistidos:
        df.unpersist()

    spark.stop()
