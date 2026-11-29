"""Persistencia supervisada del resultado oficial Gold."""

import argparse
import hashlib
import json
from pathlib import Path
from datetime import datetime, timezone

from autorizacion_bigquery_t21 import validar_firma
from resultado_final_t22 import rutas_resultado, CONTEOS

import ejecutor_bigquery_operativo_t22 as operativo
import reconciliador_final_operativo_t22 as reconciliador


def exigir(condicion, mensaje):
    if not condicion:
        raise PermissionError(mensaje)


def canonico(doc):
    return json.dumps(
        doc, sort_keys=True, separators=(",", ":"),
        ensure_ascii=False, allow_nan=False, default=str,
    ).encode("utf-8")


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def contexto(datos, informe):
    p = datos["parametros"]

    exigir(
        informe["status"] == "FINAL_READONLY_REVIEW_READY"
        and informe["physical_inventory_verified"] is True
        and informe["table_metadata_counts"] == CONTEOS
        and informe["total_rows"] == 110255,
        "Reconciliacion incompatible",
    )

    for campo in ("run_id", "attempt_id", "batch_id"):
        exigir(
            informe[campo] == p[campo],
            "Contexto incompatible",
        )

    return {
        "schema_version": "BVL-T22-GOLD-FINAL-RESULT-v1",
        "project": operativo.PROJECT,
        "region": operativo.REGION,
        "service_account": operativo.IDENTITY,
        "run_id": p["run_id"],
        "attempt_id": p["attempt_id"],
        "batch_id": p["batch_id"],
        "executor_commit": informe["executor_commit"],
        "reconciliation_sha256": sha(canonico(informe)),
        "result_uri": rutas_resultado(p)["final_uri"],
        "previous_gold_version": p["mercado_previous_version"],
        "applied_gold_version": p["mercado_new_version"],
        "counts": CONTEOS,
        "total_gold_rows": 110255,
        "insertions": 56,
        "updates": 0,
        "deletions": 0,
        "automatic_release": False,
        "automatic_retry": False,
        "ml_execution_allowed": False,
    }


def verificar(datos, informe, raw, firma, pem):
    doc = validar_firma(raw, firma, pem)

    for campo, valor in contexto(datos, informe).items():
        exigir(
            doc[campo] == valor,
            "Resultado firmado incompatible: " + campo,
        )

    exigir(
        doc["status"] == "PUBLISHED"
        and doc["publication_authorized"] is True
        and doc["quality_verified"] is True
        and doc["bigquery_committed"] is True
        and doc["reconciliation_verified"] is True
        and doc["visible_as_production"] is True,
        "Resultado oficial no autorizado",
    )

    ahora = datetime.now(timezone.utc)

    inicio = datetime.fromisoformat(
        doc["not_before_utc"].replace("Z", "+00:00")
    )

    fin = datetime.fromisoformat(
        doc["expires_at_utc"].replace("Z", "+00:00")
    )

    exigir(
        inicio <= ahora < fin,
        "Autorizacion fuera de vigencia",
    )

    return doc


def crear_exclusivo(cliente, uri, raw, content_type):
    bucket, objeto = uri[5:].split("/", 1)

    recurso = cliente.bucket(bucket)
    blob = recurso.blob(objeto)

    blob.upload_from_string(
        raw,
        content_type=content_type,
        if_generation_match=0,
        retry=None,
        timeout=60,
    )

    generation = int(blob.generation)

    fijado = recurso.blob(
        objeto, generation=generation
    )

    observado = fijado.download_as_bytes(
        if_generation_match=generation,
        retry=None,
        timeout=60,
    )

    exigir(
        observado == raw,
        "Contenido persistido incompatible",
    )

    return {
        "uri": uri,
        "generation": str(generation),
        "sha256": sha(raw),
        "size_bytes": len(raw),
    }


def main():
    parser = argparse.ArgumentParser()

    for campo in (
        "datos", "autorizacion", "firma",
        "pem", "registro",
    ):
        parser.add_argument("--" + campo, required=True)

    parser.add_argument("--resultado")
    parser.add_argument("--resultado-firma")
    parser.add_argument("--persistir", action="store_true")

    args = parser.parse_args()

    datos = json.loads(Path(args.datos).read_bytes())
    auth = Path(args.autorizacion).read_bytes()
    auth_sig = Path(args.firma).read_bytes()
    pem = Path(args.pem).read_bytes()
    registro = json.loads(Path(args.registro).read_bytes())

    informe = reconciliador.reconciliar(
        datos, auth, auth_sig, pem, registro
    )

    if not args.persistir:
        print(json.dumps({
            **contexto(datos, informe),
            "status": "PENDING_FINAL_QUALITY_SIGNATURE",
            "publication_authorized": False,
        }, indent=2))

        return

    raw = Path(args.resultado).read_bytes()
    firma = Path(args.resultado_firma).read_bytes()

    doc = verificar(datos, informe, raw, firma, pem)

    operativo.verificar_identidad()

    from google.auth.compute_engine import Credentials
    from google.auth.transport.requests import Request
    from google.cloud import storage

    credenciales = Credentials(
        scopes=[
            "https://www.googleapis.com/auth/cloud-platform"
        ]
    )

    credenciales.refresh(Request())

    exigir(
        credenciales.service_account_email == operativo.IDENTITY,
        "Identidad incompatible",
    )

    cliente = storage.Client(
        project=operativo.PROJECT,
        credentials=credenciales,
    )

    uri = doc["result_uri"]

    referencia_firma = crear_exclusivo(
        cliente, uri + ".sig", firma,
        "application/octet-stream",
    )

    # Revalidar antes de crear el resultado oficial.
    informe = reconciliador.reconciliar(
        datos, auth, auth_sig, pem, registro
    )

    verificar(datos, informe, raw, firma, pem)

    referencia_resultado = crear_exclusivo(
        cliente, uri, raw, "application/json"
    )

    print(json.dumps({
        "status": "SIGNED_FINAL_RESULT_PERSISTED",
        "result": referencia_resultado,
        "signature": referencia_firma,
        "automatic_release": False,
        "ml_execution_allowed": False,
    }, indent=2))


if __name__ == "__main__":
    main()
