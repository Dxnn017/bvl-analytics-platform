"""Vinculacion candidata de fuentes, contexto y versiones.

No concede autorizacion operativa.
No firma documentos.
No ejecuta servicios cloud.
"""

import hashlib
import json
import re

from datetime import datetime, timezone

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec

from politica_operativa_quality import (
    QUALITY_KEY_SHA256_ACREDITADO,
)

from preparador_incremental import validar_identidad

from trazabilidad_carga_historica import (
    validar_version,
    validar_sha,
    huella_documento,
)

from operacion_incremental_candidata import (
    cargar_contrato,
    validar_contexto,
)


FUENTES = {
    "cotizaciones",
    "tipo_cambio",
    "embig",
    "puente_ruc_nemonico",
    "montos_sab",
    "principales_cuentas",
}

DEPENDENCIAS = {
    "mercado_valor_diario": {
        "cotizaciones",
        "tipo_cambio",
        "embig",
        "puente_ruc_nemonico",
    },
    "actividad_sab_diaria": {"montos_sab"},
    "empresa_trimestre": {"principales_cuentas"},
}

PRODUCTOS = set(DEPENDENCIAS)

SCHEMA = "BVL-F8-EXECUTION-SCOPE-CANDIDATE-v1"


def exigir(condicion, mensaje):

    if not condicion:
        raise ValueError(mensaje)


def sha(datos):

    return hashlib.sha256(datos).hexdigest()


def pares_unicos(pares):

    salida = {}

    for clave, valor in pares:
        exigir(clave not in salida, "JSON duplicado")
        salida[clave] = valor

    return salida


def constante_invalida(valor):

    raise ValueError("Constante JSON invalida: " + valor)


def leer_documento(raw):

    return json.loads(
        raw,
        object_pairs_hook=pares_unicos,
        parse_constant=constante_invalida,
    )


def validar_referencia(ref):

    exigir(
        isinstance(ref, dict)
        and set(ref) == {
            "uri",
            "generation",
            "size_bytes",
            "sha256",
        },
        "Referencia incompleta",
    )

    exigir(
        isinstance(ref["uri"], str)
        and ref["uri"].startswith("gs://")
        and not any(
            c in ref["uri"] for c in ("*", "#", "\n", "\r")
        ),
        "URI incompatible",
    )

    exigir(
        isinstance(ref["generation"], str)
        and re.fullmatch(
            r"[1-9][0-9]*", ref["generation"]
        ) is not None,
        "Generacion invalida",
    )

    exigir(
        type(ref["size_bytes"]) is int
        and ref["size_bytes"] > 0,
        "Tamano incompatible",
    )

    validar_sha(ref["sha256"])


def validar_bytes_referencia(ref, contenido):

    validar_referencia(ref)

    exigir(
        len(contenido) == ref["size_bytes"],
        "Tamano alterado",
    )

    exigir(
        sha(contenido) == ref["sha256"],
        "Contenido alterado",
    )


def validar_snapshot_fuente(snapshot):

    exigir(
        set(snapshot) == {
            "version_id",
            "manifest",
            "manifest_signature",
            "quality_authorization",
            "quality_signature",
            "files",
        },
        "Snapshot Silver incompatible",
    )

    validar_version(snapshot["version_id"])

    for campo in (
        "manifest",
        "manifest_signature",
        "quality_authorization",
        "quality_signature",
    ):
        validar_referencia(snapshot[campo])

    archivos = snapshot["files"]

    exigir(
        isinstance(archivos, list) and archivos,
        "Inventario Silver vacio",
    )

    uris = set()

    for archivo in archivos:

        validar_referencia(archivo)

        exigir(
            archivo["uri"] not in uris,
            "Archivo Silver duplicado",
        )

        uris.add(archivo["uri"])


def construir_alcance(
    repo,
    contexto,
    batch_id,
    commit,
    fuentes,
    versiones,
):

    contexto = validar_contexto(
        contexto,
        cargar_contrato(repo),
    )

    validar_identidad(batch_id)
    validar_identidad(contexto["run_id"])
    validar_identidad(contexto["attempt_id"])

    exigir(
        isinstance(commit, str)
        and re.fullmatch(r"[a-f0-9]{40}", commit),
        "Commit incompatible",
    )

    exigir(
        set(fuentes) == FUENTES,
        "Seis fuentes Silver obligatorias",
    )

    exigir(
        set(versiones) == PRODUCTOS,
        "Tres productos Gold obligatorios",
    )

    for nombre, fuente in fuentes.items():

        exigir(
            set(fuente) == {"before", "current"},
            "Snapshots anterior y vigente obligatorios",
        )

        for snapshot in fuente.values():
            validar_snapshot_fuente(snapshot)

        if (
            fuente["before"]["version_id"]
            == fuente["current"]["version_id"]
        ):
            exigir(
                fuente["before"] == fuente["current"],
                "Version Silver reutilizada con identidad distinta",
            )

    dependencias_sha = {}

    for producto in sorted(PRODUCTOS):

        version = versiones[producto]

        exigir(
            set(version) == {
                "previous_gold_version",
                "new_gold_version",
                "current_gold_version",
            },
            "Versiones Gold incompatibles",
        )

        for valor in version.values():
            validar_version(valor)

        exigir(
            version["previous_gold_version"]
            == version["current_gold_version"],
            "Continuidad Gold incompatible",
        )

        exigir(
            version["previous_gold_version"]
            != version["new_gold_version"],
            "Version candidata sin avance",
        )

        dependencias_sha[producto] = huella_documento({
            nombre: fuentes[nombre]
            for nombre in sorted(DEPENDENCIAS[producto])
        })

    return {
        "schema_version": SCHEMA,
        "project": "bvl-analytics-2026",
        "region": "southamerica-west1",
        "executor_commit": commit,
        "context": contexto,
        "batch_id": batch_id,
        "silver_sources": fuentes,
        "gold_versions": versiones,
        "dependencies_sha256": dependencias_sha,
        "automatic_retries": 0,
        "execution_authorized": False,
        "publication_authorized": False,
    }


def verificar_firma_alcance(
    raw,
    firma_der,
    pem_quality,
    alcance_esperado,
    *,
    now=None,
):

    exigir(
        sha(pem_quality)
        == QUALITY_KEY_SHA256_ACREDITADO,
        "Clave Quality no acreditada",
    )

    publica = serialization.load_pem_public_key(
        pem_quality
    )

    exigir(
        isinstance(publica, ec.EllipticCurvePublicKey)
        and isinstance(publica.curve, ec.SECP256R1),
        "Clave Quality incompatible",
    )

    publica.verify(
        firma_der,
        raw,
        ec.ECDSA(hashes.SHA256()),
    )

    documento = leer_documento(raw)

    exigir(
        set(documento) == {
            "schema_version",
            "scope",
            "not_before_utc",
            "expires_at_utc",
        },
        "Documento Quality incompatible",
    )

    exigir(
        documento["schema_version"]
        == "BVL-F8-SIGNED-SCOPE-CANDIDATE-v1",
        "Contrato firmado incompatible",
    )

    exigir(
        huella_documento(documento["scope"])
        == huella_documento(alcance_esperado),
        "Alcance firmado incompatible",
    )

    def utc(valor):

        exigir(
            isinstance(valor, str)
            and valor.endswith("Z"),
            "Fecha UTC incompatible",
        )

        return datetime.fromisoformat(
            valor[:-1] + "+00:00"
        )

    instante = now or datetime.now(timezone.utc)

    exigir(
        instante.tzinfo is not None
        and utc(documento["not_before_utc"])
        <= instante
        < utc(documento["expires_at_utc"]),
        "Firma fuera de vigencia",
    )

    return {
        "execution_scope_sha256":
            huella_documento(alcance_esperado),
        "signed_document_sha256": sha(raw),
        "signature_sha256": sha(firma_der),
        "quality_key_sha256": sha(pem_quality),
        "signature_verified": True,
        "quality_policy_ratified": False,
        "official_source_verified": False,
        "execution_authorized": False,
        "publication_authorized": False,
    }


def verificar_fuente_vigente_v03(
    cliente,
    snapshot,
    autorizacion_bytes,
    firma_der,
    pem_quality,
    producto_gold,
    tipos_esperados,
    claves,
    particiones_por_uri,
):

    from flujo_silver_gold_v03 import (
        preparar_silver_v03_con_parquet,
    )

    validar_snapshot_fuente(snapshot)

    exigir(
        sha(pem_quality)
        == QUALITY_KEY_SHA256_ACREDITADO,
        "Clave Quality incompatible",
    )

    validar_bytes_referencia(
        snapshot["quality_authorization"],
        autorizacion_bytes,
    )

    validar_bytes_referencia(
        snapshot["quality_signature"],
        firma_der,
    )

    autorizacion = leer_documento(
        autorizacion_bytes
    )

    exigir(
        autorizacion["version_id"]
        == snapshot["version_id"],
        "Version Silver incompatible",
    )

    exigir(
        autorizacion["manifest"] == snapshot["manifest"]
        and autorizacion["manifest_signature"]
        == snapshot["manifest_signature"],
        "Manifest no vinculado",
    )

    resultado = preparar_silver_v03_con_parquet(
        cliente,
        autorizacion_bytes,
        firma_der,
        pem_quality,
        producto_gold,
        tipos_esperados,
        claves,
        particiones_por_uri,
    )

    exigir(
        resultado["version_id"]
        == snapshot["version_id"],
        "Version recuperada incompatible",
    )

    exigir(
        resultado["consumo_productivo_autorizado"]
        is False,
        "Consumo no autorizado",
    )

    # Comparar el inventario firmado con el alcance.
    from flujo_silver_gold_v03 import leer_verificado

    manifest = leer_documento(
        leer_verificado(cliente, snapshot["manifest"])
    )

    inventario = [
        {
            campo: archivo[campo]
            for campo in (
                "uri", "generation", "size_bytes", "sha256"
            )
        }
        for archivo in manifest["files"]
    ]

    exigir(
        sorted(inventario, key=lambda x: x["uri"])
        == sorted(snapshot["files"], key=lambda x: x["uri"]),
        "Inventario Silver incompatible",
    )

    return {
        "validation": resultado,
        "snapshot_sha256": huella_documento(snapshot),
        "execution_authorized": False,
    }


def parametros_ledger(alcance, evidencia):

    contexto = alcance["context"]

    exigir(
        evidencia["batch_id"] == alcance["batch_id"]
        and evidencia["run_id"] == contexto["run_id"],
        "Batch fuera del contexto",
    )

    producto = evidencia["product"]

    exigir(
        producto in PRODUCTOS,
        "Producto incompatible",
    )

    version = alcance["gold_versions"][producto]

    for campo in (
        "previous_gold_version",
        "new_gold_version",
    ):
        exigir(
            evidencia[campo] == version[campo],
            "Version fuera del alcance",
        )

    exigir(
        evidencia["source_manifest_sha256"]
        == alcance["dependencies_sha256"][producto],
        "Dependencias Silver no vinculadas",
    )

    return {
        "attempt_id": contexto["attempt_id"],
        "execution_scope_sha256":
            huella_documento(alcance),
    }


def construir_salida(
    alcance,
    documento_lote,
):

    informe = documento_lote["report"]

    exigir(
        huella_documento(informe)
        == documento_lote["report_sha256"],
        "Informe incremental alterado",
    )

    exigir(
        informe["batch_id"] == alcance["batch_id"]
        and informe["run_id"]
        == alcance["context"]["run_id"],
        "Informe fuera del contexto",
    )

    exigir(
        set(informe["products"]) == PRODUCTOS,
        "Informe multiproducto incompleto",
    )

    exigir(
        informe["execution_authorized"] is False,
        "Informe no autorizado",
    )

    versiones = {}
    evidencias = []
    afectados = []

    for producto, datos in informe["products"].items():

        version = alcance["gold_versions"][producto]

        exigir(
            all(
                datos["versions"].get(campo) == valor
                for campo, valor in version.items()
            ),
            "Version de informe incompatible",
        )

        cantidad = datos["records_count"]

        exigir(
            type(cantidad) is int and cantidad >= 0,
            "Conteo incompatible",
        )

        if cantidad:

            evidencia = datos["batch_evidence"]

            parametros_ledger(alcance, evidencia)

            exigir(
                huella_documento(evidencia)
                == datos["batch_evidence_sha256"],
                "Evidencia del batch alterada",
            )

            afectados.append(producto)

            evidencias.append({
                "product": producto,
                "evidence_sha256":
                    datos["batch_evidence_sha256"],
                "transfer": datos["transfer"],
            })

        versiones[producto] = {
            "previous_version":
                version["previous_gold_version"],
            "candidate_version": (
                version["new_gold_version"]
                if cantidad
                else version["previous_gold_version"]
            ),
            "resulting_official_version": None,
            "records_count": cantidad,
            "version_advance_authorized": False,
        }

    return {
        "schema_version":
            "BVL-F8-GOLD-BIGQUERY-OUTPUT-CANDIDATE-v2",
        **alcance["context"],
        "batch_id": alcance["batch_id"],
        "stage": "GOLD_DATAPROC",
        "status": (
            "LOCAL_CANDIDATE_READY"
            if afectados else "LOCAL_NO_CHANGES"
        ),
        "affected_products": sorted(afectados),
        "resulting_versions": versiones,
        "evidence_refs": evidencias,
        "report_sha256":
            documento_lote["report_sha256"],
        "execution_scope_sha256":
            huella_documento(alcance),
        "recovery": {
            "state": "NOT_SUBMITTED",
            "automatic_retry_allowed": False,
            "unknown_state_policy":
                "PRESERVE_LOCK_AND_RECONCILE",
        },
        "error_code": None,
        "quality_authorization_verified": False,
        "historical_initialization_verified": False,
        "execution_authorized": False,
        "publication_authorized": False,
    }


def ejecutar_productivo():

    raise PermissionError(
        "VINCULACION_F8_NO_RATIFICADA"
    )
