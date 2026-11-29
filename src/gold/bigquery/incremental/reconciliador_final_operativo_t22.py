"""Reconciliacion Gold T22 de solo lectura."""

import argparse
import hashlib
import json
from pathlib import Path

from google.cloud import bigquery, storage
from google.auth.compute_engine import Credentials
from google.auth.transport.requests import Request

import ejecutor_bigquery_operativo_t22 as operativo
import ejecutor_publicacion_operativo_t22 as publicacion

from autorizacion_bigquery_t21 import (
    validar_firma,
    verificar_autorizacion,
)

from ejecutor_bigquery_t21 import (
    job_id,
    recuperar_job,
)

from carga_bigquery_t21 import validar_resultado_carga

from validadores_bigquery_t22 import (
    verificar_job_final,
    validar_consulta_final,
    validar_merge_final,
    validar_commit_independiente,
)

from versionado_publicacion_t22 import versiones_esperadas

from resultado_final_t22 import (
    CONTEOS,
    construir_resultado_candidato,
    CONTROLES,
)

def exigir(condicion, mensaje):
    if not condicion:
        raise PermissionError(mensaje)

def sha(raw):
    return hashlib.sha256(raw).hexdigest()

def reconciliar(
    datos, auth_raw, firma, pem,
    registro_ref,
):

    commit = operativo.commit_actual()

    contexto, consultas, configs = operativo.preparar(
        datos, commit
    )

    autorizacion = validar_firma(
        auth_raw, firma, pem
    )

    exigir(
        autorizacion["operational_payload_sha256"]
        == contexto["operational_payload_sha256"],
        "Payload no autorizado",
    )

    verificar_autorizacion(
        auth_raw, firma, pem, contexto
    )

    operativo.verificar_identidad()

    credenciales = Credentials(
        scopes=[
            "https://www.googleapis.com/auth/cloud-platform"
        ]
    )

    credenciales.refresh(Request())

    exigir(
        credenciales.service_account_email
        == operativo.IDENTITY,
        "Identidad incompatible",
    )

    bq = bigquery.Client(
        project=operativo.PROJECT,
        location=operativo.REGION,
        credentials=credenciales,
    )

    gcs = storage.Client(
        project=operativo.PROJECT,
        credentials=credenciales,
    )

    p = datos["parametros"]

    publicacion.validar_exclusion(gcs, datos)

    evidencias = {}

    # Recuperar jobs existentes.
    # No presentar nuevas consultas ni cargas.

    for operacion in (
        "load", "precheck", "merge",
        "reconcile", "verify_commit",
    ):

        jid = job_id(p, operacion)

        job = recuperar_job(bq, jid)

        exigir(
            job is not None,
            "Job no encontrado: " + operacion,
        )

        verificar_job_final(
            job, p, operacion, configs[operacion]
        )

        if operacion == "load":

            evidencia = validar_resultado_carga(job)

            exigir(
                evidencia["loaded_rows"] == 56,
                "Carga incompatible",
            )

        elif operacion == "merge":

            evidencia = validar_merge_final(
                job, p, configs[operacion]
            )

            exigir(
                evidencia["verified"] is True,
                "Merge incompatible",
            )

        elif operacion == "verify_commit":

            filas = list(job.result(
                retry=None,
                job_retry=None,
                timeout=60,
            ))

            exigir(
                len(filas) == 1,
                "Commit ambiguo",
            )

            fila = filas[0]

            evidencia = validar_commit_independiente(
                p,
                fila["ledger"],
                fila["versiones"],
                fila["bindings"],
                fila["grupos"],
            )

            exigir(
                evidencia["status"]
                == "COMMIT_EVIDENCE_VALIDATED",
                "Commit incompatible",
            )

        else:

            evidencia = validar_consulta_final(
                job, p, operacion,
                configs[operacion],
            )

            exigir(
                evidencia["verified"] is True,
                "Reconciliacion incompatible",
            )

        evidencias[operacion] = {
            "job_id": jid,
            "result": evidencia,
        }

    # Comprobar registro vigente y firmas Quality.

    exigir(
        registro_ref["uri"] == publicacion.REGISTRY,
        "Registro incompatible",
    )

    registro = json.loads(
        publicacion.leer_referencia(
            gcs, registro_ref, vigente=True
        )
    )

    exigir(
        registro["quality_approved"] is True,
        "Registro no aprobado",
    )

    for campo in (
        "run_id", "attempt_id", "batch_id"
    ):
        exigir(
            registro[campo] == p[campo],
            "Registro fuera del alcance",
        )

    esperado = versiones_esperadas(p)

    exigir(
        set(registro["products"]) == set(esperado),
        "Productos incompatibles",
    )

    mercado = registro["products"][
        "mercado_valor_diario"
    ]

    manifest = validar_firma(
        publicacion.leer_referencia(
            gcs, mercado["manifest"]
        ),
        publicacion.leer_referencia(
            gcs, mercado["manifest_signature"]
        ),
        pem,
    )

    release = validar_firma(
        publicacion.leer_referencia(
            gcs, registro["release"]
        ),
        publicacion.leer_referencia(
            gcs, registro["release_signature"]
        ),
        pem,
    )

    for doc in (manifest, release):

        for campo in (
            "run_id", "attempt_id", "batch_id"
        ):
            exigir(
                doc[campo] == p[campo],
                "Documento firmado incompatible",
            )

        exigir(
            doc["version_id"]
            == p["mercado_new_version"],
            "Version firmada incompatible",
        )

    publicacion.verificar_archivos(
        gcs, manifest
    )

    conteos = {}
    etiquetas = {}
    versiones = {}

    for producto, version in esperado.items():

        tabla = bq.get_table(
            f"{operativo.PROJECT}.gold_analytics.{producto}",
            retry=None,
            timeout=60,
        )

        etiquetas[producto] = (
            tabla.labels or {}
        ).get("version_gold")

        conteos[producto] = tabla.num_rows

        versiones[producto] = registro[
            "products"
        ][producto]["version_id"]

        exigir(
            etiquetas[producto] == version
            and versiones[producto] == version,
            "Version incompatible: " + producto,
        )

        exigir(
            registro["products"][producto]["records_count"]
            == CONTEOS[producto],
            "Conteo registro incompatible",
        )

    exigir(
        conteos == CONTEOS,
        "Conteos BigQuery incompatibles",
    )

    publicacion.validar_exclusion(gcs, datos)

    publicacion.leer_referencia(
        gcs, registro_ref, vigente=True
    )

    return {
        "status": "FINAL_READONLY_REVIEW_READY",
        "run_id": p["run_id"],
        "attempt_id": p["attempt_id"],
        "batch_id": p["batch_id"],
        "executor_commit": commit,
        "authorization_sha256": sha(auth_raw),
        "registry": registro_ref,
        "job_evidence": evidencias,
        "table_metadata_counts": conteos,
        "versions": versiones,
        "labels": etiquetas,
        "total_rows": sum(conteos.values()),
        "physical_inventory_verified": True,
        "cloud_writes": False,
        "official_result_published": False,
        "automatic_release": False,
        "visible_as_production": False,
        "ml_execution_allowed": False,
    }


def main():

    parser = argparse.ArgumentParser()

    for campo in (
        "datos", "autorizacion", "firma",
        "pem", "registro",
    ):
        parser.add_argument(
            "--" + campo, required=True
        )

    args = parser.parse_args()

    try:

        resultado = reconciliar(
            json.loads(Path(args.datos).read_bytes()),
            Path(args.autorizacion).read_bytes(),
            Path(args.firma).read_bytes(),
            Path(args.pem).read_bytes(),
            json.loads(Path(args.registro).read_bytes()),
        )

    except Exception as error:

        print(json.dumps({
            "status": "BLOCK_AND_RECOVER",
            "error_type": type(error).__name__,
            "message": str(error),
            "automatic_retry": False,
            "automatic_release": False,
            "ml_execution_allowed": False,
        }, indent=2))

        raise SystemExit(2)

    print(json.dumps(
        resultado, indent=2, default=str
    ))


if __name__ == "__main__":
    main()
