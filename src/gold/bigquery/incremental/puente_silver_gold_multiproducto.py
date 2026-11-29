"""Integracion candidata Silver-Gold-BigQuery.

Solo DataFrames locales. No verifica firmas Quality
ni autoriza publicaciones o ejecuciones cloud.
"""

from pyspark.sql import functions as F

from actualizar_mercado_desde_silver import (
    actualizar_mercado_desde_silver,
)

from recalcular_actividad_sab import (
    recalcular_actividad_sab,
)

from recalcular_empresa_trimestre import (
    recalcular_empresa_trimestre,
    GRUPO_FINANCIERO,
)

from orquestador_incremental_local import (
    preparar_lote_multiproducto,
)

from preparador_carga_historica import exigir


MERCADO = "mercado_valor_diario"
SAB = "actividad_sab_diaria"
EMPRESA = "empresa_trimestre"

PRODUCTOS = {MERCADO, SAB, EMPRESA}

FUENTES_MERCADO = {
    "cotizaciones",
    "tipo_cambio",
    "embig",
    "puente_ruc_nemonico",
}

FUENTES = FUENTES_MERCADO | {
    "montos_sab",
    "principales_cuentas",
}


def cambios_silver(anterior, vigente):

    exigir(
        len(anterior.columns) == len(set(anterior.columns))
        and len(vigente.columns) == len(set(vigente.columns)),
        "Columnas Silver duplicadas",
    )

    exigir(
        dict(anterior.dtypes) == dict(vigente.dtypes),
        "Esquemas Silver incompatibles",
    )

    columnas = sorted(anterior.columns)

    a = anterior.select(*columnas)

    b = vigente.select(*columnas)

    return a.exceptAll(b).unionByName(b.exceptAll(a))


def validar_claves(datos, claves):

    exigir(
        set(claves) <= set(datos.columns),
        "Claves Silver ausentes",
    )

    condicion = F.lit(False)

    for clave in claves:
        condicion = condicion | F.col(clave).isNull()

    exigir(
        datos.filter(condicion).limit(1).count() == 0,
        "Claves Silver nulas",
    )

    exigir(
        datos.groupBy(*claves)
        .count()
        .filter(F.col("count") > 1)
        .limit(1).count() == 0,
        "Claves Silver duplicadas",
    )


def alinear_cotizaciones_t21(anterior, vigente):

    tipos_antes = dict(anterior.dtypes)
    tipos_vigentes = dict(vigente.dtypes)

    if tipos_antes == tipos_vigentes:
        return anterior

    adicionales = {
        "fuente": "string",
        "fecha_ingesta": "date",
        "moneda": "string",
        "descripcion_derivada": "boolean",
        "fecha_registro_derivada": "boolean",
    }

    exigir(
        set(tipos_vigentes) - set(tipos_antes)
        == set(adicionales),
        "Evolucion Silver no reconocida",
    )

    exigir(
        all(tipos_vigentes.get(c) == t
            for c, t in tipos_antes.items()),
        "Tipos historicos modificados",
    )

    exigir(
        all(tipos_vigentes[c] == t
            for c, t in adicionales.items()),
        "Tipos T21 incompatibles",
    )

    historico = vigente.filter(F.col("fuente") == "SMV")

    validar_claves(
        anterior, ["valor", "fecha_cotizacion"]
    )

    validar_claves(
        vigente, ["valor", "fecha_cotizacion"]
    )

    exigir(
        vigente.filter(
            F.col("fuente").isNull()
            | ~F.col("fuente").isin("SMV", "BVL")
        ).limit(1).count() == 0,
        "Procedencia Silver invalida",
    )

    columnas = anterior.columns

    exigir(
        anterior.select(*columnas)
        .exceptAll(historico.select(*columnas))
        .limit(1).count() == 0,
        "Historico SMV eliminado o modificado",
    )

    exigir(
        historico.select(*columnas)
        .exceptAll(anterior.select(*columnas))
        .limit(1).count() == 0,
        "Historico SMV alterado",
    )

    return historico.select(*vigente.columns)


def detectar_alcances(silver_antes, silver_vigente):

    exigir(
        set(silver_antes) == set(silver_vigente) == FUENTES,
        "Fuentes Silver incompletas o restringidas",
    )

    claves = {
        "montos_sab": [
            "fecha_negociacion",
            "codigo_sab",
        ],
        "principales_cuentas": [
            "id_registro",
        ],
    }

    for fuente, campos in claves.items():

        validar_claves(silver_antes[fuente], campos)

        validar_claves(silver_vigente[fuente], campos)

    afectados = {}

    for nombre in sorted(FUENTES):

        anterior = silver_antes[nombre]

        vigente = silver_vigente[nombre]

        if anterior is vigente:
            continue

        cambios = cambios_silver(anterior, vigente)

        if cambios.limit(1).count():

            afectados[nombre] = cambios

    productos = []

    fechas = None

    grupos = None

    if set(afectados) & FUENTES_MERCADO:

        productos.append(MERCADO)

    if "montos_sab" in afectados:

        productos.append(SAB)

        fechas = afectados["montos_sab"].select(
            F.col("fecha_negociacion").alias("fecha")
        ).distinct()

    if "principales_cuentas" in afectados:

        productos.append(EMPRESA)

        grupos = afectados["principales_cuentas"].select(
            *GRUPO_FINANCIERO
        ).distinct()

    return {
        "fuentes_afectadas": sorted(afectados),
        "productos_afectados": productos,
        "fechas_sab": fechas,
        "grupos_empresa": grupos,
        "publicacion_autorizada": False,
    }


def construir_candidatas_gold(
    silver_antes,
    silver_vigente,
    gold_base,
    *,
    version_silver_sab=None,
):

    exigir(
        set(gold_base) == PRODUCTOS,
        "Gold base incompleto",
    )

    silver_antes = dict(silver_antes)

    silver_antes["cotizaciones"] = alinear_cotizaciones_t21(
        silver_antes["cotizaciones"],
        silver_vigente["cotizaciones"],
    )

    alcance = detectar_alcances(
        silver_antes,
        silver_vigente,
    )

    candidatos = dict(gold_base)

    afectados = set(alcance["productos_afectados"])

    if MERCADO in afectados:

        resultado = actualizar_mercado_desde_silver(
            silver_antes["cotizaciones"],
            silver_vigente["cotizaciones"],
            silver_antes["tipo_cambio"],
            silver_vigente["tipo_cambio"],
            silver_antes["embig"],
            silver_vigente["embig"],
            silver_antes["puente_ruc_nemonico"],
            silver_vigente["puente_ruc_nemonico"],
            gold_base[MERCADO],
        )

        exigir(
            resultado["publicacion_autorizada"] is False,
            "Publicacion de mercado no permitida",
        )

        candidatos[MERCADO] = resultado["gold_candidato"]

    if SAB in afectados:

        candidatos[SAB] = recalcular_actividad_sab(
            silver_vigente["montos_sab"],
            gold_base[SAB],
            alcance["fechas_sab"],
            cobertura=None,
            version_silver=version_silver_sab,
        )

    if EMPRESA in afectados:

        candidatos[EMPRESA] = recalcular_empresa_trimestre(
            silver_vigente["principales_cuentas"],
            gold_base[EMPRESA],
            alcance["grupos_empresa"],
        )

    return {
        "candidatos": candidatos,
        "fuentes_afectadas": alcance["fuentes_afectadas"],
        "productos_afectados": alcance["productos_afectados"],
        "productos_restringidos_excluidos": [
            "hechos_empresa",
            "impacto_hechos_valor",
        ],
        "official_source_verified": False,
        "quality_authorization_verified": False,
        "publicacion_autorizada": False,
    }


def preparar_desde_silver_local(
    repo,
    destino,
    silver_antes,
    silver_vigente,
    gold_base,
    versiones,
    *,
    batch_id,
    run_id,
    max_rows=100000,
):

    from preparador_incremental import (
        cargar_contratos_incrementales,
    )

    from adaptador_detector_gold import validar_snapshot

    exigir(
        set(gold_base) == set(versiones) == PRODUCTOS,
        "Versiones Gold incompletas",
    )

    contratos = cargar_contratos_incrementales(repo)

    for producto in sorted(PRODUCTOS):

        validar_snapshot(
            producto,
            gold_base[producto],
            contratos[producto],
        )

    resultado = construir_candidatas_gold(
        silver_antes,
        silver_vigente,
        gold_base,
        version_silver_sab=versiones[SAB]["source_version"],
    )

    persistidos = []

    try:

        for producto in resultado["productos_afectados"]:

            datos = resultado["candidatos"][producto]

            if not datos.is_cached:

                datos.persist()

                persistidos.append(datos)

            datos.count()

        lote = preparar_lote_multiproducto(
            repo,
            destino,
            gold_base,
            resultado["candidatos"],
            versiones,
            batch_id=batch_id,
            run_id=run_id,
            max_rows=max_rows,
        )

        return {
            "status": "LOCAL_SILVER_GOLD_BQ_CANDIDATE",
            "fuentes_afectadas": resultado["fuentes_afectadas"],
            "productos_afectados": resultado["productos_afectados"],
            "lote": lote,
            "official_source_verified": False,
            "quality_authorization_verified": False,
            "publication_authorized": False,
            "execution_authorized": False,
        }

    finally:

        for datos in persistidos:

            datos.unpersist()


def exigir_operacion_productiva():

    raise PermissionError(
        "SILVER_GOLD_BIGQUERY_PRODUCTIVO_NO_AUTORIZADO"
    )
