"""Publicacion supervisada Gold T22 por etapas autorizadas."""

import argparse
import hashlib
import json
from pathlib import Path
from datetime import datetime, timezone

from autorizacion_bigquery_t21 import validar_firma

from ejecutor_bigquery_operativo_t22 import (
    commit_actual,
)

from ejecutor_bigquery_operativo_t22 import (
    verificar_identidad as verificar_identidad_bq,
)

from ejecutor_exclusion_t22 import (
    verificar_identidad as verificar_identidad_gold,
)

from seguridad_operativa_t22 import (
    preparar_exclusion,
    canonico,
)

from exclusion_gold_t22 import verificar_exclusion

from secuencia_publicacion_t22 import (
    _preparar_publicacion_supervisada,
)

from publicacion_definitiva_t22 import (
    preparar_registro_definitivo,
)

from registro_gold_t22 import (
    _persistir_registro_supervisado,
)

from publicacion_gold_t22 import (
    _actualizar_etiqueta_supervisada,
)

PROJECT = "bvl-analytics-2026"
REGION = "southamerica-west1"

GOLD = (
    "sa-bvl-gold@" + PROJECT
    + ".iam.gserviceaccount.com"
)

BQ = (
    "sa-bvl-bigquery@" + PROJECT
    + ".iam.gserviceaccount.com"
)

REGISTRY = (
    "gs://bvl26-control-7f3a9c/"
    "version_registry/gold/current.json"
)

FASES = {
    "transferir": GOLD,
    "registro": GOLD,
    "etiquetas": BQ,
}

CONTEOS = {
    "mercado_valor_diario": 83186,
    "actividad_sab_diaria": 21911,
    "empresa_trimestre": 5158,
}


def exigir(condicion, mensaje):
    if not condicion:
        raise PermissionError(mensaje)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def utc(valor):
    fecha = datetime.fromisoformat(
        valor.replace("Z", "+00:00")
    )

    exigir(
        fecha.utcoffset() is not None
        and fecha.utcoffset().total_seconds() == 0,
        "Fecha no UTC",
    )

    return fecha


def contexto(fase, raw, commit):
    datos = json.loads(raw)
    p = datos["parametros"]

    return {
        "schema_version":
            "BVL-T22-GOLD-PUBLICATION-AUTHORIZATION-v1",
        "phase": fase,
        "project": PROJECT,
        "region": REGION,
        "service_account": FASES[fase],
        "executor_commit": commit,
        "run_id": p["run_id"],
        "attempt_id": p["attempt_id"],
        "batch_id": p["batch_id"],
        "previous_version_id":
            p["mercado_previous_version"],
        "new_version_id":
            p["mercado_new_version"],
        "affected_products": ["mercado_valor_diario"],
        "payload_sha256": sha(raw),
        "expected_counts": CONTEOS,
        "insertions": 56,
        "updates": 0,
        "deletions": 0,
        "automatic_retries": 0,
        "automatic_release": False,
        "delete_authorized": False,
        "truncate_authorized": False,
        "ml_execution_allowed": False,
    }


def verificar_autorizacion(
    fase, raw, auth_raw, firma, pem, commit
):
    esperado = contexto(fase, raw, commit)

    doc = validar_firma(auth_raw, firma, pem)

    for campo, valor in esperado.items():
        exigir(
            doc[campo] == valor,
            "Autorizacion incompatible: " + campo,
        )

    exigir(
        doc["publication_authorized"] is True
        and doc["quality_approved"] is True
        and bool(doc["authorization_id"]),
        "Publicacion no autorizada",
    )

    ahora = datetime.now(timezone.utc)

    exigir(
        utc(doc["not_before_utc"])
        <= ahora
        < utc(doc["expires_at_utc"]),
        "Autorizacion fuera de vigencia",
    )

    return doc


def leer_referencia(cliente, ref, vigente=False):
    uri = ref["uri"]

    exigir(
        uri.startswith((
            "gs://bvl26-control-7f3a9c/",
            "gs://bvl26-gold-7f3a9c/",
        )),
        "Bucket no autorizado",
    )

    bucket, objeto = uri[5:].split("/", 1)
    generacion = int(ref["generation"])

    exigir(generacion > 0, "Generation requerida")

    blob = cliente.bucket(bucket).blob(
        objeto,
        generation=None if vigente else generacion,
    )

    raw = blob.download_as_bytes(
        if_generation_match=generacion,
        retry=None,
        timeout=60,
    )

    exigir(
        sha(raw) == ref["sha256"]
        and len(raw) == ref["size_bytes"],
        "Objeto incompatible",
    )

    return raw


def validar_exclusion(cliente, datos):
    p = datos["parametros"]
    ex = datos["exclusion"]

    plan = preparar_exclusion(p)

    refs = ex["references"]
    lock = ex["lock_document"]
    claim = ex["claim_document"]

    for campo in (
        "run_id", "attempt_id", "batch_id",
    ):
        exigir(
            p[campo] == lock[campo] == claim[campo],
            "Exclusion incompatible",
        )

    exigir(
        refs["lock"]["uri"] == plan["active_lock_uri"]
        and refs["claim"]["uri"]
            == plan["persistent_claim_uri"]
        and claim["lock"] == refs["lock"]
        and lock["authorization_sha256"]
            == claim["authorization_sha256"]
        and lock["claim_authorization_sha256"]
            == claim["claim_authorization_sha256"],
        "Reserva o claim incompatibles",
    )

    exigir(
        verificar_exclusion(
            cliente, refs["lock"], lock
        ) is True,
        "Lock no vigente",
    )

    exigir(
        verificar_exclusion(
            cliente, refs["claim"], claim
        ) is True,
        "Claim no vigente",
    )


def validar_resultado_bq(datos):
    p = datos["parametros"]
    resultado = datos["bigquery_result"]

    exigir(
        resultado["status"] ==
            "SEQUENCE_VALIDATED_CANDIDATE",
        "BigQuery no reconciliado",
    )

    for campo in (
        "run_id", "attempt_id", "batch_id"
    ):
        exigir(
            resultado[campo] == p[campo],
            "Resultado BigQuery incompatible",
        )

    evidencias = resultado["evidence"]

    exigir(
        set(evidencias) == {
            "load", "precheck", "merge",
            "reconcile", "commit",
        },
        "Evidencias BigQuery incompletas",
    )

    exigir(
        evidencias["commit"]["status"] ==
            "COMMIT_EVIDENCE_VALIDATED",
        "Commit BigQuery no acreditado",
    )


def verificar_archivos(cliente, manifest):
    import io
    import pyarrow.parquet as pq

    prefix = manifest["version_prefix"].rstrip("/") + "/"

    refs = {}

    def recorrer(valor):
        if isinstance(valor, dict):
            if (
                isinstance(valor.get("uri"), str)
                and valor["uri"].startswith(prefix)
                and valor["uri"].endswith(".parquet")
            ):
                uri = valor["uri"]

                exigir(
                    uri not in refs
                    or refs[uri] == valor,
                    "Referencia fisica contradictoria",
                )

                refs[uri] = valor

            for contenido in valor.values():
                recorrer(contenido)

        elif isinstance(valor, list):
            for contenido in valor:
                recorrer(contenido)

    recorrer(manifest)

    exigir(len(refs) == 101, "Inventario incompatible")

    filas = 0
    bytes_total = 0

    for ref in refs.values():
        raw = leer_referencia(
            cliente, ref, vigente=True
        )

        filas += pq.ParquetFile(
            io.BytesIO(raw)
        ).metadata.num_rows

        bytes_total += len(raw)

    exigir(
        filas == 83186
        and bytes_total == 7653088,
        "Contenido fisico incompatible",
    )

    bucket, objeto = prefix[5:].split("/", 1)

    observados = {
        f"gs://{bucket}/{blob.name}"
        for blob in cliente.list_blobs(
            bucket,
            prefix=objeto,
            retry=None,
            timeout=60,
        )
        if blob.name.endswith(".parquet")
    }

    exigir(
        observados == set(refs),
        "Inventario GCS distinto del manifest",
    )


def ejecutar(fase, raw, auth_raw, firma, pem):
    from google.auth.compute_engine import Credentials
    from google.auth.transport.requests import Request
    from google.cloud import storage, bigquery

    commit = commit_actual()
    datos = json.loads(raw)
    p = datos["parametros"]

    verificar_autorizacion(
        fase, raw, auth_raw, firma, pem, commit
    )

    identidad = (
        verificar_identidad_bq
        if fase == "etiquetas"
        else verificar_identidad_gold
    )

    identidad()

    credenciales = Credentials(
        scopes=[
            "https://www.googleapis.com/auth/cloud-platform"
        ]
    )

    credenciales.refresh(Request())

    exigir(
        credenciales.service_account_email
            == FASES[fase],
        "Credencial operativa incompatible",
    )

    gcs = storage.Client(
        project=PROJECT,
        credentials=credenciales,
    )

    def guardia(*args):
        verificar_autorizacion(
            fase, raw, auth_raw,
            firma, pem, commit
        )

        identidad()

        validar_exclusion(gcs, datos)
        validar_resultado_bq(datos)

    guardia()

    if fase == "transferir":

        resultado = _preparar_publicacion_supervisada(
            gcs,
            Path(datos["carpeta"]),
            datos["inventario"],
            p,
            guardia,
        )

    elif fase == "registro":

        anterior_ref = datos["previous_registry"]

        exigir(
            anterior_ref["uri"] == REGISTRY,
            "Registro anterior incompatible",
        )

        anterior = json.loads(
            leer_referencia(
                gcs, anterior_ref, vigente=True
            )
        )

        manifest_raw = leer_referencia(
            gcs, datos["manifest"]
        )

        manifest_sig = leer_referencia(
            gcs, datos["manifest_signature"]
        )

        manifest = validar_firma(
            manifest_raw, manifest_sig, pem
        )

        release_raw = leer_referencia(
            gcs, datos["release"]
        )

        release_sig = leer_referencia(
            gcs, datos["release_signature"]
        )

        release = validar_firma(
            release_raw, release_sig, pem
        )

        for campo in (
            "run_id", "attempt_id", "batch_id"
        ):
            exigir(
                release[campo] == p[campo],
                "Release incompatible",
            )

        exigir(
            release["version_id"]
                == p["mercado_new_version"],
            "Version release incompatible",
        )

        verificar_archivos(gcs, manifest)

        candidato = preparar_registro_definitivo(
            anterior,
            p,
            manifest,
            datos["manifest"],
            datos["manifest_signature"],
            datos["release"],
            datos["release_signature"],
        )["registry"]

        nuevo = datos["new_registry"]

        # Quality debe aprobar el registro exacto.
        exigir(
            nuevo["quality_approved"] is True,
            "Registro no aprobado",
        )

        candidato["quality_approved"] = True

        utc(nuevo["registered_at_utc"])

        candidato["registered_at_utc"] = (
            nuevo["registered_at_utc"]
        )

        exigir(
            nuevo == candidato,
            "Registro propuesto distinto del autorizado",
        )

        exigir(
            sha(canonico(nuevo))
                == datos["new_registry_sha256"],
            "Huella registro incompatible",
        )

        referencia = _persistir_registro_supervisado(
            gcs,
            anterior,
            nuevo,
            p,
            int(anterior_ref["generation"]),
            anterior_ref["sha256"],
            guardia,
        )

        resultado = {
            "status": "REGISTRY_CAS_VERIFIED",
            "registry": referencia,
            "registry_updated": True,
        }

    else:

        ref = datos["registry"]

        exigir(
            ref["uri"] == REGISTRY,
            "Registro incompatible",
        )

        registro = json.loads(
            leer_referencia(
                gcs, ref, vigente=True
            )
        )

        exigir(
            registro["quality_approved"] is True
            and registro["version_id"]
                == p["mercado_new_version"],
            "Registro Gold no vigente",
        )

        for campo in (
            "run_id", "attempt_id", "batch_id"
        ):
            exigir(
                registro[campo] == p[campo],
                "Registro de otro intento",
            )

        exigir(
            {
                nombre: producto["records_count"]
                for nombre, producto
                in registro["products"].items()
            } == CONTEOS,
            "Conteos incompatibles",
        )

        cliente = bigquery.Client(
            project=PROJECT,
            location=REGION,
            credentials=credenciales,
        )

        def guardia_etiqueta(*args):
            guardia()

            leer_referencia(
                gcs, ref, vigente=True
            )

        etiquetas = _actualizar_etiqueta_supervisada(
            cliente, p, guardia_etiqueta
        )

        resultado = {
            "status": "BIGQUERY_LABELS_VERIFIED",
            "labels": etiquetas,
        }

    return {
        **resultado,
        "phase": fase,
        "run_id": p["run_id"],
        "attempt_id": p["attempt_id"],
        "batch_id": p["batch_id"],
        "authorization_sha256": sha(auth_raw),
        "executor_commit": commit,
        "automatic_release": False,
        "visible_as_production": False,
        "ml_execution_allowed": False,
    }


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--fase", choices=FASES, required=True
    )

    parser.add_argument("--datos", required=True)
    parser.add_argument("--autorizacion")
    parser.add_argument("--firma")
    parser.add_argument("--pem")

    parser.add_argument(
        "--ejecutar", action="store_true"
    )

    args = parser.parse_args()

    raw = Path(args.datos).read_bytes()

    if not args.ejecutar:

        resultado = {
            **contexto(
                args.fase, raw, commit_actual()
            ),
            "authorization_id": None,
            "not_before_utc": None,
            "expires_at_utc": None,
            "quality_approved": False,
            "publication_authorized": False,
        }

    else:
        try:
            resultado = ejecutar(
                args.fase,
                raw,
                Path(args.autorizacion).read_bytes(),
                Path(args.firma).read_bytes(),
                Path(args.pem).read_bytes(),
            )
        except Exception as error:
            resultado = {
                "status": "BLOCK_AND_RECOVER",
                "phase": args.fase,
                "error_type": type(error).__name__,
                "message": str(error),
                "automatic_retry": False,
                "automatic_release": False,
                "ml_execution_allowed": False,
            }

    print(json.dumps(
        resultado, indent=2, default=str
    ))

    if resultado.get("status") == "BLOCK_AND_RECOVER":
        raise SystemExit(2)


if __name__ == "__main__":
    main()
