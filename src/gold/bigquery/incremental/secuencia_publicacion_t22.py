"""Secuencia supervisada candidata de publicacion Gold."""

from transferencia_fisica_t22 import (
    preparar_transferencia,
    _transferir_archivo_supervisado,
)

from manifest_publicacion_t22 import construir_manifest

from versionado_publicacion_t22 import VERSION_HISTORICA


def _preparar_publicacion_supervisada(
    cliente,
    carpeta,
    inventario,
    parametros,
    verificar_autorizacion,
):
    version = parametros["mercado_new_version"]

    if parametros["mercado_previous_version"] != VERSION_HISTORICA:
        raise ValueError("Version anterior incompatible")

    if version == VERSION_HISTORICA:
        raise ValueError("Version historica protegida")

    plan = preparar_transferencia(
        carpeta, inventario, version
    )

    referencias = []

    try:
        verificar_autorizacion(parametros, plan)

        for entrada in plan["files"]:

            def autorizar_archivo(archivo):
                verificar_autorizacion(
                    parametros, plan
                )

                if archivo != entrada:
                    raise ValueError(
                        "Archivo fuera del alcance"
                    )

            referencia = _transferir_archivo_supervisado(
                cliente,
                carpeta,
                entrada,
                autorizar_archivo,
            )

            referencias.append(referencia)

        manifest = construir_manifest(
            plan, referencias, parametros
        )

        verificar_autorizacion(parametros, plan)

    except Exception as error:
        return {
            "status": "BLOCK_AND_RECOVER",
            "error_type": type(error).__name__,
            "verified_files": len(referencias),
            "verified_references": referencias,
            "automatic_retry": False,
            "publication_authorized": False,
            "registry_updated": False,
            "visible_as_production": False,
            "ml_execution_allowed": False,
        }

    return {
        "status": "PHYSICAL_PUBLICATION_CANDIDATE",
        "manifest": manifest,
        "verified_files": len(referencias),
        "publication_authorized": False,
        "registry_updated": False,
        "visible_as_production": False,
        "ml_execution_allowed": False,
    }


def publicar_productivo(*args, **kwargs):
    raise PermissionError(
        "PENDING_INDEPENDENT_PUBLICATION_AUTHORIZATION"
    )
