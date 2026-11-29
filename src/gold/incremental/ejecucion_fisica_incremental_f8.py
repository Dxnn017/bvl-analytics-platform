"""Puente fisico Silver-Gold incremental candidato.

Opera exclusivamente sobre archivos locales.
No acredita publicaciones oficiales.
No ejecuta trabajos cloud.
"""

import hashlib
import json

from pathlib import Path

from materializacion_fisica_silver_f8 import (
    exigir,
    escribir_exclusivo,
)

from vinculacion_criptografica_f8 import (
    FUENTES,
    DEPENDENCIAS,
    PRODUCTOS,
    validar_snapshot_fuente,
    leer_documento,
)

from trazabilidad_carga_historica import (
    huella_documento,
)


CONTRATOS_SILVER_CANDIDATOS = {
    "cotizaciones": {
        "product": "mercado_diario/cotizaciones",
        "keys": ["valor", "fecha_cotizacion"],
    },
    "tipo_cambio": {
        "product": "macroeconomia/tipo_cambio",
        "keys": ["fecha"],
    },
    "embig": {
        "product": "macroeconomia/embig",
        "keys": ["fecha"],
    },
    "puente_ruc_nemonico": {
        "product": "referencias_smv/puente_ruc_nemonico",
        "keys": ["nemonico_valor"],
    },
    "montos_sab": {
        "product": "mercado_diario/montos_sab",
        "keys": ["codigo_sab", "fecha_negociacion"],
    },
    "principales_cuentas": {
        "product":
            "finanzas_empresariales/principales_cuentas",
        "keys": ["id_registro"],
    },
}


def sha(datos):

    return hashlib.sha256(datos).hexdigest()


def validar_contratos_candidatos(contratos):

    exigir(
        set(contratos) == FUENTES,
        "Contratos Silver incompletos",
    )

    for nombre, contrato in contratos.items():

        esperado = CONTRATOS_SILVER_CANDIDATOS[nombre]

        exigir(
            contrato["product"]
            == esperado["product"],
            "Producto Silver incompatible: " + nombre,
        )

        exigir(
            set(contrato["keys"])
            == set(esperado["keys"]),
            "Clave Silver incompatible: " + nombre,
        )

        exigir(
            isinstance(contrato["types"], dict)
            and bool(contrato["types"])
            and set(contrato["keys"])
            <= set(contrato["types"]),
            "Tipos Silver incompletos",
        )


def ruta_verificada(ruta, raiz):

    original = Path(ruta)

    exigir(
        original.is_absolute()
        and not original.is_symlink(),
        "Ruta local incompatible",
    )

    ruta = original.resolve(strict=True)

    exigir(
        ruta.is_relative_to(raiz),
        "Ruta fuera del laboratorio",
    )

    return ruta


def validar_continuidad_candidata(
    fuentes,
    versiones,
    dependencias_base,
):

    exigir(
        set(fuentes) == FUENTES,
        "Seis fuentes Silver obligatorias",
    )

    exigir(
        set(versiones)
        == set(dependencias_base)
        == PRODUCTOS,
        "Tres productos Gold obligatorios",
    )

    resultado = {}

    for producto, nombres in DEPENDENCIAS.items():

        base = dependencias_base[producto]

        version = versiones[producto]

        exigir(
            base["gold_version"]
            == version["previous_gold_version"]
            == version["current_gold_version"],
            "Version Gold base incompatible",
        )

        exigir(
            version["new_gold_version"]
            != version["previous_gold_version"],
            "Version candidata sin avance",
        )

        exigir(
            set(base["silver_sources"])
            == nombres,
            "Dependencias Gold base incompletas",
        )

        for nombre in nombres:

            exigir(
                set(fuentes[nombre])
                == {"before", "current"},
                "Snapshots Silver incompletos",
            )

            anterior = fuentes[nombre]["before"]

            validar_snapshot_fuente(anterior)

            validar_snapshot_fuente(
                fuentes[nombre]["current"]
            )

            exigir(
                base["silver_sources"][nombre]
                == anterior,
                "Silver anterior incompatible con Gold base: "
                + nombre,
            )

        resultado[producto] = {
            "gold_version":
                base["gold_version"],
            "silver_before_sha256":
                huella_documento({
                    n: fuentes[n]["before"]
                    for n in sorted(nombres)
                }),
            "dependencies_sha256":
                huella_documento({
                    n: fuentes[n]
                    for n in sorted(nombres)
                }),
        }

    return {
        "products": resultado,
        "declared_continuity_verified": True,
        "official_gold_base_verified": False,
        "previous_quality_verified": False,
        "execution_authorized": False,
    }


def verificar_materializacion(
    informe,
    fuentes,
    raiz,
):

    raiz = Path(raiz).resolve(strict=True)

    exigir(
        informe["sources_count"] == 6
        and informe["snapshots_count"] == 12
        and set(informe["sources"]) == FUENTES,
        "Integracion fisica incompleta",
    )

    exigir(
        informe["silver_sources_sha256"]
        == huella_documento(fuentes),
        "Fuentes fisicas no vinculadas",
    )

    exigir(
        informe["physical_integrity_verified"]
        is True
        and informe["execution_authorized"] is False,
        "Informe fisico incompatible",
    )

    rutas = {
        "before": {},
        "current": {},
    }

    filas_totales = 0

    for nombre in sorted(FUENTES):

        for estado in ("before", "current"):

            snapshot = fuentes[nombre][estado]

            registro = informe["sources"][nombre][estado]

            exigir(
                registro["snapshot_sha256"]
                == huella_documento(snapshot),
                "Snapshot fisico incompatible",
            )

            ruta_evidencia = ruta_verificada(
                registro["evidence_path"],
                raiz,
            )

            raw = ruta_evidencia.read_bytes()

            exigir(
                sha(raw) == registro["evidence_sha256"],
                "Evidencia fisica alterada",
            )

            evidencia = leer_documento(raw)

            exigir(
                evidencia["version_id"]
                == snapshot["version_id"]
                == registro["version_id"],
                "Version fisica incompatible",
            )

            exigir(
                evidencia["manifest"]
                == snapshot["manifest"],
                "Manifest fisico incompatible",
            )

            exigir(
                evidencia["physical_integrity_verified"]
                is True
                and evidencia["global_keys_verified"]
                is True,
                "Validaciones fisicas incompletas",
            )

            exigir(
                evidencia["records_count"]
                == registro["records_count"]
                and evidencia["files_count"]
                == registro["files_count"]
                == len(snapshot["files"]),
                "Conteos fisicos incompatibles",
            )

            refs = [
                a["source"]
                for a in evidencia["files"]
            ]

            exigir(
                sorted(refs, key=lambda x: x["uri"])
                == sorted(
                    snapshot["files"],
                    key=lambda x: x["uri"],
                ),
                "Inventario fisico incompatible",
            )

            directorio = ruta_verificada(
                evidencia["spark_parquet_path"],
                raiz,
            )

            exigir(
                str(directorio)
                == registro["spark_parquet_path"]
                == informe[
                    "silver_" + estado
                ][nombre],
                "Ruta Spark incompatible",
            )

            archivos_esperados = set()
            filas = 0

            for archivo in evidencia["files"]:

                original = ruta_verificada(
                    archivo["original_path"],
                    raiz,
                )

                normalizado = ruta_verificada(
                    archivo["normalized_path"],
                    raiz,
                )

                exigir(
                    normalizado.parent == directorio,
                    "Parquet fuera de directorio",
                )

                exigir(
                    sha(original.read_bytes())
                    == archivo["source"]["sha256"],
                    "Original Silver alterado",
                )

                exigir(
                    normalizado.stat().st_size
                    == archivo["normalized_size_bytes"],
                    "Tamano Parquet alterado",
                )

                exigir(
                    sha(normalizado.read_bytes())
                    == archivo["normalized_sha256"],
                    "Parquet normalizado alterado",
                )

                exigir(
                    normalizado not in archivos_esperados,
                    "Parquet normalizado duplicado",
                )

                archivos_esperados.add(normalizado)

                filas += archivo["rows"]

            exigir(
                set(directorio.iterdir())
                == archivos_esperados,
                "Archivos locales adicionales o ausentes",
            )

            exigir(
                filas == evidencia["records_count"],
                "Conteo de materializacion incompatible",
            )

            filas_totales += filas

            rutas[estado][nombre] = str(directorio)

    exigir(
        filas_totales == informe["records_count"],
        "Conteo agregado incompatible",
    )

    return rutas


def preparar_versiones_vinculadas(
    versiones,
    fuentes,
):

    exigir(
        set(versiones) == PRODUCTOS,
        "Versiones Gold incompletas",
    )

    salida = {}

    for producto, nombres in DEPENDENCIAS.items():

        version = dict(versiones[producto])

        version["source_manifest_sha256"] = (
            huella_documento({
                nombre: fuentes[nombre]
                for nombre in sorted(nombres)
            })
        )

        salida[producto] = version

    return salida


def ejecutar_local(
    spark,
    repo,
    destino,
    informe_fisico,
    fuentes,
    contratos,
    gold_base_paths,
    versiones,
    dependencias_base,
    *,
    raiz_laboratorio,
    batch_id,
    run_id,
    max_rows=100000,
):

    from puente_silver_gold_multiproducto import (
        preparar_desde_silver_local,
    )

    exigir(
        type(max_rows) is int
        and max_rows > 0,
        "Limite de filas incompatible",
    )

    raiz = Path(
        raiz_laboratorio
    ).resolve(strict=True)

    laboratorio = (
        Path.home() / "VALIDACION_FASE8_556"
    ).resolve(strict=True)

    exigir(
        raiz.is_relative_to(laboratorio),
        "Laboratorio no autorizado",
    )

    destino = Path(destino)

    exigir(
        destino.is_absolute()
        and not destino.exists()
        and destino.parent.resolve(strict=True)
        .is_relative_to(raiz),
        "Destino incompatible",
    )

    validar_contratos_candidatos(contratos)

    continuidad = validar_continuidad_candidata(
        fuentes,
        versiones,
        dependencias_base,
    )

    rutas = verificar_materializacion(
        informe_fisico,
        fuentes,
        raiz,
    )

    exigir(
        set(gold_base_paths) == PRODUCTOS,
        "Gold base incompleto",
    )

    base = {
        nombre: spark.read.parquet(
            str(ruta_verificada(ruta, raiz))
        )
        for nombre, ruta in gold_base_paths.items()
    }

    silver = {
        estado: {
            nombre: spark.read.parquet(ruta)
            for nombre, ruta in valores.items()
        }
        for estado, valores in rutas.items()
    }

    for estado, valores in silver.items():

        for nombre, datos in valores.items():

            exigir(
                datos.count()
                == informe_fisico["sources"]
                [nombre][estado]["records_count"],
                "Conteo Spark incompatible",
            )

    versiones_vinculadas = (
        preparar_versiones_vinculadas(
            versiones,
            fuentes,
        )
    )

    resultado = preparar_desde_silver_local(
        repo,
        destino,
        silver["before"],
        silver["current"],
        base,
        versiones_vinculadas,
        batch_id=batch_id,
        run_id=run_id,
        max_rows=max_rows,
    )

    exigir(
        resultado["execution_authorized"]
        is False
        and resultado["publication_authorized"]
        is False,
        "Resultado inesperadamente autorizado",
    )

    evidencia = {
        "schema_version":
            "BVL-F8-PHYSICAL-GOLD-EXECUTION-CANDIDATE-v1",
        "batch_id": batch_id,
        "run_id": run_id,
        "physical_report_sha256":
            huella_documento(informe_fisico),
        "continuity": continuidad,
        "result": resultado,
        "sab_coverage_policy":
            "NO_IMPUTATION_EXISTING_CONSTRUCTOR",
        "official_source_verified": False,
        "quality_authorization_verified": False,
        "official_gold_base_verified": False,
        "execution_authorized": False,
        "publication_authorized": False,
    }

    escribir_exclusivo(
        destino / "ejecucion_fisica.json",
        json.dumps(
            evidencia,
            indent=2,
            sort_keys=True,
            ensure_ascii=False,
            allow_nan=False,
        ).encode(),
    )

    return evidencia


def ejecutar_productivo():

    raise PermissionError(
        "EJECUCION_F8_NO_AUTORIZADA"
    )
