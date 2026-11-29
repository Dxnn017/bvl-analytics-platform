"""Recálculo incremental Gold mercado_valor_diario."""

from pyspark.sql import functions as F


CLAVES = ["nemonico", "fecha"]


def recalcular_mercado_valor(
    cotizaciones,
    tipo_cambio,
    embig,
    puente,
    gold_base,
    claves_afectadas,
):
    """Reemplaza únicamente las claves afectadas; no publica datos."""

    from build_mercado_valor_diario import construir_gold, validar_clave

    from build_mercado_valor_diario import validar_nemonico_canonico

    validar_nemonico_canonico(
        cotizaciones, "valor", ["fecha_cotizacion"], "cotizaciones"
    )

    validar_nemonico_canonico(
        gold_base, "nemonico", ["fecha"], "gold_base"
    )

    claves = claves_afectadas.select(
        F.upper(F.trim("nemonico")).alias("nemonico"),
        "fecha",
    ).distinct()

    validar_clave(claves, CLAVES, "claves afectadas")

    if "nemonico_original" not in gold_base.columns:
        gold_base = gold_base.withColumn(
            "nemonico_original", F.col("nemonico")
        )

    gold_base = gold_base.withColumn(
        "nemonico", F.upper(F.trim("nemonico"))
    )

    # Incluye las claves antiguas para admitir eliminaciones.
    cotizaciones_afectadas = cotizaciones.join(
        claves,
        (F.upper(F.trim(cotizaciones["valor"])) == claves["nemonico"])
        & (cotizaciones["fecha_cotizacion"] == claves["fecha"]),
        "left_semi",
    )

    recalculados = construir_gold(
        cotizaciones_afectadas,
        tipo_cambio,
        embig,
        puente,
    )

    columnas = gold_base.columns

    if set(recalculados.columns) != set(columnas):
        raise ValueError("Esquemas Gold incompatibles.")

    no_afectados = gold_base.join(
        claves,
        CLAVES,
        "left_anti",
    )

    # Evitar promociones implicitas de tipos durante la union.
    tipos_base = dict(gold_base.dtypes)
    tipos_nuevos = dict(recalculados.dtypes)

    for columna in columnas:
        esperado = tipos_base[columna]
        observado = tipos_nuevos[columna]

        if esperado == observado:
            continue

        print(
            f"CORRECTIVO_TIPO: {columna}: "
            f"{observado} -> {esperado}",
            flush=True,
        )

        def numerico(tipo):
            return (
                tipo in {
                    "tinyint", "smallint", "int",
                    "bigint", "float", "double"
                }
                or tipo.startswith("decimal(")
            )

        if not (numerico(esperado) and numerico(observado)):
            raise ValueError(
                f"Conversion no autorizada: {columna}: "
                f"{observado} -> {esperado}"
            )

        valor = F.col(columna)
        convertido = valor.cast(esperado)

        perdida = recalculados.filter(
            ~valor.eqNullSafe(convertido.cast(observado))
        ).limit(1).count()

        if perdida:
            raise ValueError(
                f"Conversion con perdida: {columna}"
            )

        recalculados = recalculados.withColumn(
            columna, convertido
        )

    if dict(recalculados.dtypes) != tipos_base:
        raise ValueError("Tipos Gold incompatibles antes de union")

    candidato = no_afectados.unionByName(
        recalculados.select(*columnas)
    )

    if dict(candidato.dtypes) != tipos_base:
        raise ValueError("Tipos Gold incompatibles despues de union")

    validar_clave(candidato, CLAVES, "Gold mercado candidato")

    return candidato
