"""Nucleo Spark incremental candidato Fase 8.

Recibe DataFrames previamente materializados.
No depende de rutas locales ni publica resultados.
"""

from pyspark.sql import DataFrame

from puente_silver_gold_multiproducto import (
    FUENTES,
    PRODUCTOS,
    validar_claves,
    construir_candidatas_gold,
)

from preparador_incremental import (
    cargar_contratos_incrementales,
)

from adaptador_detector_gold import validar_snapshot

from ejecucion_fisica_incremental_f8 import (
    CONTRATOS_SILVER_CANDIDATOS,
)


def exigir(condicion, mensaje):
    if not condicion:
        raise ValueError(mensaje)


def procesar_candidato(
    repo,
    silver_antes,
    silver_vigente,
    gold_base,
    *,
    version_silver_sab,
):

    exigir(
        set(silver_antes) == set(silver_vigente) == FUENTES,
        "Seis fuentes Silver obligatorias",
    )

    exigir(
        set(gold_base) == PRODUCTOS,
        "Tres productos Gold obligatorios",
    )

    exigir(
        isinstance(version_silver_sab, str)
        and bool(version_silver_sab.strip()),
        "Version Silver SAB obligatoria",
    )

    for conjunto in (
        silver_antes,
        silver_vigente,
        gold_base,
    ):
        for nombre, datos in conjunto.items():
            exigir(
                isinstance(datos, DataFrame),
                "DataFrame incompatible: " + nombre,
            )

    from puente_silver_gold_multiproducto import (
        alinear_cotizaciones_t21,
    )

    silver_antes = dict(silver_antes)

    silver_antes["cotizaciones"] = alinear_cotizaciones_t21(
        silver_antes["cotizaciones"],
        silver_vigente["cotizaciones"],
    )

    contratos = cargar_contratos_incrementales(repo)

    for producto in sorted(PRODUCTOS):
        validar_snapshot(
            producto,
            gold_base[producto],
            contratos[producto],
        )

    for nombre in sorted(FUENTES):

        claves = CONTRATOS_SILVER_CANDIDATOS[nombre]["keys"]

        anterior = silver_antes[nombre]
        vigente = silver_vigente[nombre]

        exigir(
            dict(anterior.dtypes) == dict(vigente.dtypes),
            "Esquema Silver incompatible: " + nombre,
        )

        validar_claves(anterior, claves)

        if anterior is not vigente:
            validar_claves(vigente, claves)

    resultado = construir_candidatas_gold(
        silver_antes,
        silver_vigente,
        gold_base,
        version_silver_sab=version_silver_sab,
    )

    afectados = set(resultado["productos_afectados"])

    exigir(
        afectados <= PRODUCTOS,
        "Producto fuera del alcance permitido",
    )

    exigir(
        resultado["publicacion_autorizada"] is False,
        "Publicacion inesperadamente autorizada",
    )

    conteos = {}

    for producto in sorted(afectados):

        candidato = resultado["candidatos"][producto]

        validar_snapshot(
            producto,
            candidato,
            contratos[producto],
        )

        conteos[producto] = candidato.count()

    return {
        "status": (
            "CANDIDATOS_SPARK_PREPARADOS"
            if afectados
            else "SIN_CAMBIOS_CANDIDATO"
        ),
        "candidatos": resultado["candidatos"],
        "fuentes_afectadas": resultado["fuentes_afectadas"],
        "productos_afectados": sorted(afectados),
        "candidate_row_counts": conteos,
        "official_source_verified": False,
        "quality_authorization_verified": False,
        "execution_authorized": False,
        "publication_authorized": False,
        "bigquery_committed": False,
        "visible_as_production": False,
    }


def ejecutar_productivo(*args, **kwargs):
    raise PermissionError(
        "GOLD_DISTRIBUIDO_F8_NO_AUTORIZADO"
    )
