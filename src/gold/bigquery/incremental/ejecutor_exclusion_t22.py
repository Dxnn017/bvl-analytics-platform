"""Exclusion Gold T22 con autorizaciones Quality independientes."""

import argparse
import hashlib
import json
from pathlib import Path
from datetime import datetime, timezone

from autorizacion_bigquery_t21 import validar_firma
from seguridad_operativa_t22 import preparar_exclusion
from exclusion_gold_t22 import _adquirir_exclusion_supervisada

PROJECT = "bvl-analytics-2026"
REGION = "southamerica-west1"

IDENTIDAD = (
    "sa-bvl-gold@bvl-analytics-2026.iam.gserviceaccount.com"
)


def exigir(condicion, mensaje):
    if not condicion:
        raise PermissionError(mensaje)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def fecha_utc(valor):
    fecha = datetime.fromisoformat(
        valor.replace("Z", "+00:00")
    )

    exigir(
        fecha.utcoffset() is not None
        and fecha.utcoffset().total_seconds() == 0,
        "Fecha no UTC",
    )

    return fecha


def verificar_documento(doc, schema, permiso):
    exigir(
        doc["schema_version"] == schema,
        "Contrato incompatible",
    )

    exigir(
        doc["project"] == PROJECT
        and doc["region"] == REGION
        and doc["service_account"] == IDENTIDAD,
        "Identidad incompatible",
    )

    exigir(
        doc[permiso] is True
        and doc["affected_products"] == ["mercado_valor_diario"]
        and type(doc["if_generation_match"]) is int
        and doc["if_generation_match"] == 0
        and type(doc["automatic_retries"]) is int
        and doc["automatic_retries"] == 0
        and doc["automatic_release"] is False,
        "Alcance incompatible",
    )

    for campo in (
        "run_id", "attempt_id", "batch_id",
        "authorization_id", "executor_commit",
    ):
        exigir(
            isinstance(doc[campo], str)
            and bool(doc[campo].strip()),
            "Campo pendiente: " + campo,
        )

    ahora = datetime.now(timezone.utc)

    exigir(
        fecha_utc(doc["not_before_utc"])
        <= ahora
        < fecha_utc(doc["expires_at_utc"]),
        "Autorizacion fuera de vigencia",
    )


def verificar_autorizaciones(
    reserva_raw, reserva_sig,
    claim_raw, claim_sig,
    pem, commit,
):
    reserva = validar_firma(
        reserva_raw, reserva_sig, pem
    )

    claim = validar_firma(
        claim_raw, claim_sig, pem
    )

    verificar_documento(
        reserva,
        "BVL-T22-GOLD-RESERVATION-AUTHORIZATION-v1",
        "reservation_authorized",
    )

    verificar_documento(
        claim,
        "BVL-T22-GOLD-CLAIM-AUTHORIZATION-v1",
        "claim_authorized",
    )

    exigir(
        reserva["delete_authorized"] is False
        and claim["claim_delete_allowed"] is False,
        "Eliminacion prohibida",
    )

    for campo in (
        "run_id", "attempt_id", "batch_id",
        "executor_commit",
    ):
        exigir(
            reserva[campo] == claim[campo],
            "Contexto incompatible: " + campo,
        )

    exigir(
        reserva["executor_commit"] == commit,
        "Commit no autorizado",
    )

    exigir(
        claim["reservation_authorization_sha256"]
        == sha(reserva_raw),
        "Claim no vinculado a la autorizacion de reserva",
    )

    plan = preparar_exclusion(reserva)

    exigir(
        reserva["active_lock_uri"]
        == claim["active_lock_uri"]
        == plan["active_lock_uri"]
        and claim["persistent_claim_uri"]
        == plan["persistent_claim_uri"],
        "Rutas incompatibles",
    )

    return {
        "contexto": {
            campo: reserva[campo]
            for campo in (
                "run_id", "attempt_id", "batch_id"
            )
        },
        "reservation_authorization_sha256": sha(reserva_raw),
        "claim_authorization_sha256": sha(claim_raw),
        "plan": plan,
    }


def verificar_identidad():
    from urllib.request import (
        Request, build_opener, ProxyHandler
    )

    opener = build_opener(ProxyHandler({}))

    def metadata(ruta):
        solicitud = Request(
            "http://169.254.169.254/computeMetadata/v1/" + ruta,
            headers={"Metadata-Flavor": "Google"},
        )

        with opener.open(solicitud, timeout=5) as respuesta:
            exigir(
                respuesta.headers.get("Metadata-Flavor") == "Google",
                "Metadata incompatible",
            )
            return respuesta.read().decode().strip()

    exigir(
        metadata("project/project-id") == PROJECT,
        "Proyecto operativo incompatible",
    )

    exigir(
        metadata("instance/service-accounts/default/email")
        == IDENTIDAD,
        "Cuenta operativa incompatible",
    )


def ejecutar(
    reserva_raw, reserva_sig,
    claim_raw, claim_sig,
    pem, commit,
):
    validado = verificar_autorizaciones(
        reserva_raw, reserva_sig,
        claim_raw, claim_sig, pem, commit,
    )

    verificar_identidad()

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
        credenciales.service_account_email == IDENTIDAD,
        "Credencial operativa incompatible",
    )

    cliente = storage.Client(
        project=PROJECT,
        credentials=credenciales,
    )

    def guardia(contexto, huella, plan):
        actual = verificar_autorizaciones(
            reserva_raw, reserva_sig,
            claim_raw, claim_sig,
            pem, commit,
        )

        verificar_identidad()

        exigir(
            contexto == actual["contexto"]
            and huella
            == actual["reservation_authorization_sha256"]
            and plan == actual["plan"],
            "Autorizacion operativa alterada",
        )

    return _adquirir_exclusion_supervisada(
        cliente,
        validado["contexto"],
        validado["reservation_authorization_sha256"],
        claim_authorization_sha256=(
            validado["claim_authorization_sha256"]
        ),
        verificar_autorizacion_operativa=guardia,
    )


def main():
    parser = argparse.ArgumentParser()

    for campo in (
        "reserva", "reserva-sig",
        "claim", "claim-sig",
        "pem", "commit",
    ):
        parser.add_argument(
            "--" + campo, required=True
        )

    parser.add_argument(
        "--adquirir", action="store_true"
    )

    args = parser.parse_args()

    datos = (
        Path(args.reserva).read_bytes(),
        Path(args.reserva_sig).read_bytes(),
        Path(args.claim).read_bytes(),
        Path(args.claim_sig).read_bytes(),
        Path(args.pem).read_bytes(),
        args.commit,
    )

    if args.adquirir:
        resultado = ejecutar(*datos)
    else:
        resultado = verificar_autorizaciones(*datos)
        resultado["status"] = "SIGNATURES_VERIFIED"
        resultado["cloud_writes"] = False

    print(json.dumps(resultado, indent=2))

    if resultado["status"] == "BLOCK_AND_RECOVER":
        raise SystemExit(2)


if __name__ == "__main__":
    main()
