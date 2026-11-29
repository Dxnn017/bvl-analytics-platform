"""Acreditacion candidata de fuentes Silver vigentes.

Solo lectura GCS.
No concede autorizacion productiva.
No publica Gold.
"""

import hashlib
import json

from pathlib import Path

from flujo_silver_gold_v03 import leer_verificado

from vinculacion_criptografica_f8 import (
    DEPENDENCIAS,
    FUENTES,
    validar_snapshot_fuente,
    validar_bytes_referencia,
    verificar_fuente_vigente_v03,
    leer_documento,
    QUALITY_KEY_SHA256_ACREDITADO,
)

from trazabilidad_carga_historica import (
    huella_documento,
)

from validar_particiones_silver import (
    validar_particiones_uri,
)

from control_concurrencia_gcs import (
    verificar_generaciones_vigentes,
)

from materializacion_fisica_silver_f8 import (
    exigir,
    validar_inventario,
    escribir_exclusivo,
)

from autorizacion_gold_quality_v03 import (
    validar_autorizacion,
)


CONTROL = "gs://bvl26-control-7f3a9c/"


def sha(datos):

    return hashlib.sha256(datos).hexdigest()


def producto_destino(fuente):

    productos = [
        producto
        for producto, dependencias
        in DEPENDENCIAS.items()
        if fuente in dependencias
    ]

    exigir(
        len(productos) == 1,
        "Dependencia Gold incompatible",
    )

    return productos[0]


def recuperar_documentos(
    cliente,
    snapshot,
    contrato,
):

    validar_snapshot_fuente(snapshot)

    documentos = {}

    for campo in (
        "manifest",
        "manifest_signature",
        "quality_authorization",
        "quality_signature",
    ):

        ref = snapshot[campo]

        exigir(
            ref["uri"].startswith(CONTROL)
            and "/staging/" not in ref["uri"],
            "Documento fuera de Control",
        )

        raw = leer_verificado(
            cliente,
            ref,
        )

        validar_bytes_referencia(ref, raw)

        documentos[campo] = raw

    manifest = leer_documento(
        documentos["manifest"]
    )

    auth = leer_documento(
        documentos["quality_authorization"]
    )

    exigir(
        isinstance(auth, dict)
        and isinstance(manifest, dict),
        "Documentos incompatibles",
    )

    exigir(
        auth["product"]
        == manifest["product"]
        == contrato["product"],
        "Producto Silver incompatible",
    )

    exigir(
        auth["version_id"]
        == manifest["version_id"]
        == snapshot["version_id"],
        "Version incompatible",
    )

    for campo in (
        "manifest",
        "manifest_signature",
    ):

        exigir(
            auth[campo] == snapshot[campo],
            "Referencia de autorizacion incompatible",
        )

    for campo in (
        "run_id",
        "attempt_id",
        "batch_id",
        "processor_commit",
    ):

        exigir(
            auth[campo] == manifest[campo],
            "Identidad Silver incompatible: " + campo,
        )

    validar_inventario(snapshot, manifest)

    return documentos, manifest, auth


def verificar_fuente_actual(
    cliente,
    nombre,
    snapshot,
    contrato,
    pem_quality,
):

    exigir(
        nombre in FUENTES,
        "Fuente no reconocida",
    )

    exigir(
        sha(pem_quality)
        == QUALITY_KEY_SHA256_ACREDITADO,
        "Clave Quality incompatible",
    )

    documentos, manifest, auth = recuperar_documentos(
        cliente,
        snapshot,
        contrato,
    )

    particiones = {}

    prefijo = (
        manifest["version_prefix"]
        .rstrip("/") + "/"
    )

    for archivo in manifest["files"]:

        particiones[archivo["uri"]] = (
            validar_particiones_uri(
                archivo["uri"],
                prefijo,
                manifest["partition_columns"],
            )
        )

    producto_gold = producto_destino(nombre)

    resultado = verificar_fuente_vigente_v03(
        cliente,
        snapshot,
        documentos["quality_authorization"],
        documentos["quality_signature"],
        pem_quality,
        producto_gold,
        contrato["types"],
        contrato["keys"],
        particiones,
    )

    exigir(
        resultado["snapshot_sha256"]
        == huella_documento(snapshot),
        "Snapshot recuperado incompatible",
    )

    validacion = resultado["validation"]

    exigir(
        validacion["product"]
        == contrato["product"]
        and validacion["version_id"]
        == snapshot["version_id"],
        "Identidad fisica incompatible",
    )

    exigir(
        validacion["filas_validadas"]
        == manifest["records_count"]
        and validacion["archivos_parquet_verificados"]
        == manifest["files_count"],
        "Inventario fisico incompatible",
    )

    exigir(
        validacion["esquema_fisico_verificado"]
        is True,
        "Esquema no acreditado",
    )

    exigir(
        resultado["execution_authorized"]
        is False,
        "Autorizacion inesperada",
    )

    registros = [auth["current"]]

    if auth["joint_marker"] is not None:

        from verificar_conjunto_silver_v03 import (
            verificar_conjunto_silver,
        )

        conjunto = verificar_conjunto_silver(
            cliente,
            auth,
            pem_quality,
        )

        exigir(
            conjunto["marcador_firmado_verificado"]
            is True,
            "Marcador conjunto no acreditado",
        )

        registros = conjunto["registros_conjuntos"]

    verificar_generaciones_vigentes(
        cliente,
        registros,
    )

    return {
        "source": nombre,
        "silver_product": contrato["product"],
        "gold_product": producto_gold,
        "version_id": snapshot["version_id"],
        "snapshot_sha256":
            huella_documento(snapshot),
        "contract_sha256":
            huella_documento(contrato),
        "authorization_sha256":
            sha(documentos["quality_authorization"]),
        "signature_sha256":
            sha(documentos["quality_signature"]),
        "records_count": manifest["records_count"],
        "files_count": manifest["files_count"],
        "current_refs": registros,
        "physical_validation": validacion,
        "quality_document_verified": True,
        "current_registry_verified": True,
        "execution_authorized": False,
        "publication_authorized": False,
    }


def verificar_seis_vigentes(
    cliente,
    fuentes,
    contratos,
    pem_quality,
    destino,
):

    exigir(
        set(fuentes) == set(contratos) == FUENTES,
        "Seis fuentes obligatorias",
    )

    destino = Path(destino)

    exigir(
        destino.is_absolute()
        and destino.parent.is_dir()
        and not destino.exists(),
        "Destino de evidencia incompatible",
    )

    resultados = {}
    registros = {}

    for nombre in sorted(FUENTES):

        exigir(
            set(fuentes[nombre])
            == {"before", "current"},
            "Snapshots incompletos",
        )

        resultado = verificar_fuente_actual(
            cliente,
            nombre,
            fuentes[nombre]["current"],
            contratos[nombre],
            pem_quality,
        )

        resultados[nombre] = resultado

        for ref in resultado["current_refs"]:

            uri = ref["uri"]

            if uri in registros:

                exigir(
                    registros[uri] == ref,
                    "Registry con generaciones incompatibles",
                )

            registros[uri] = ref

    # Revalidar las autorizaciones al finalizar
    # el conjunto completo de seis fuentes.

    for nombre in sorted(FUENTES):

        snapshot = fuentes[nombre]["current"]

        raw = leer_verificado(
            cliente,
            snapshot["quality_authorization"],
        )

        firma = leer_verificado(
            cliente,
            snapshot["quality_signature"],
        )

        auth = leer_documento(raw)

        validar_autorizacion(
            raw,
            firma,
            pem_quality,
            producto_destino(nombre),
            {
                campo: auth[campo]
                for campo in (
                    "current",
                    "manifest",
                    "manifest_signature",
                )
            },
        )

        exigir(
            auth["current"] in
            resultados[nombre]["current_refs"],
            "Registry final incompatible",
        )

    verificar_generaciones_vigentes(
        cliente,
        list(registros.values()),
    )

    informe = {
        "schema_version":
            "BVL-F8-CURRENT-SILVER-VALIDATION-CANDIDATE-v1",
        "sources_count": len(resultados),
        "sources": resultados,
        "silver_sources_sha256":
            huella_documento(fuentes),
        "contracts_sha256":
            huella_documento(contratos),
        "quality_key_sha256":
            sha(pem_quality),
        "current_refs":
            list(registros.values()),
        "current_sources_verified": True,
        "previous_sources_verified": False,
        "gold_base_verified": False,
        "execution_authorized": False,
        "publication_authorized": False,
        "automatic_retries": 0,
    }

    escribir_exclusivo(
        destino,
        json.dumps(
            informe,
            sort_keys=True,
            indent=2,
            ensure_ascii=False,
            allow_nan=False,
        ).encode(),
    )

    return informe


def ejecutar_productivo():

    raise PermissionError(
        "ACREDITACION_SILVER_F8_NO_AUTORIZADA"
    )
