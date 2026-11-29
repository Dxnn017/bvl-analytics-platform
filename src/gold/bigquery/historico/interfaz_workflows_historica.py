"""Adaptador local de salida historica para Workflows.

No realiza operaciones cloud ni concede autorizaciones.
"""

import argparse
import hashlib
import json

from pathlib import Path

from control_ejecucion_historica import (
    PROJECT,
    REGION,
    digest,
    ident,
    pin,
    require,
)

from autorizacion_recuperacion_independiente import leer

from sesion_cloud_historica import (
    escribir_exclusivo,
)

SCHEMA = (
    "BVL-BQ-HISTORICAL-WORKFLOWS-CANDIDATE-v1"
)

CONTRATO_SHA256 = "cb733ae8a9c99041911661357624975c1fbb4b0631065f231d322ab1282e3967"

RUTA_CONTRATO = Path(
    "docs/bigquery/operacion_historica/workflows/"
    "contrato_workflows_historico_candidato.json"
)


def sha(datos):

    return hashlib.sha256(datos).hexdigest()


def cargar_contrato(repo):

    raw = (
        Path(repo) / RUTA_CONTRATO
    ).read_bytes()

    require(
        sha(raw) == CONTRATO_SHA256,
        "Contrato Workflows alterado",
    )

    contrato = leer(raw)

    require(
        contrato["schema_version"] == SCHEMA
        and contrato["project"] == PROJECT
        and contrato["region"] == REGION
        and contrato["status"]
        == "CANDIDATO_NO_RATIFICADO",
        "Contrato Workflows incompatible",
    )

    require(
        contrato["automatic_retries"] == 0,
        "Reintentos incompatibles",
    )

    for campo in (
        "automatic_submission",
        "automatic_release",
        "execution_authorized",
        "publication_authorized",
        "historical_initialization_verified",
    ):

        require(
            contrato[campo] is False,
            "Guarda contractual incompatible",
        )

    return contrato


def validar_contexto(contexto, contrato):

    require(
        set(contexto)
        == set(contrato["required_context"]),
        "Contexto Workflows incompleto",
    )

    for campo in (
        "batch_id",
        "run_id",
        "attempt_id",
    ):

        ident(contexto[campo])

    pin(contexto["execution_scope_sha256"])

    return contexto


def laboratorio():

    return (
        Path.home() / "VALIDACION_FASE8_551"
    ).resolve(strict=True)


def ruta_entrada(valor):

    ruta = Path(valor)

    require(
        ruta.is_absolute()
        and not ruta.is_symlink(),
        "Ruta de evidencia incompatible",
    )

    ruta = ruta.resolve(strict=True)

    require(
        ruta.is_relative_to(laboratorio())
        and ruta.is_file()
        and ruta.suffix == ".json",
        "Evidencia fuera del laboratorio",
    )

    return ruta


def verificar_guardas(informe):

    for campo in (
        "execution_authorized",
        "publication_authorized",
        "release_authorized",
        "final_authorized",
        "automatic_retry",
        "automatic_release",
        "automatic_submission",
    ):

        if campo in informe:

            require(
                informe[campo] is False,
                "Autorizacion incompatible: " + campo,
            )

    if "automatic_retries" in informe:

        require(
            informe["automatic_retries"] == 0,
            "Reintentos incompatibles",
        )


def extraer_contexto(informe):

    scope = informe.get("scope")

    if isinstance(scope, dict):

        # Evidencia integrada de inventario.
        if "original_scope_sha256" in scope:

            huella = scope["original_scope_sha256"]

        else:

            huella = digest(scope)

            for campo in (
                "scope_sha256",
                "execution_scope_sha256",
            ):

                if campo in informe:

                    require(
                        informe[campo] == huella,
                        "Huella de alcance incompatible",
                    )

        return {
            "batch_id": scope["batch_id"],
            "run_id": scope["run_id"],
            "attempt_id": scope["attempt_id"],
            "execution_scope_sha256": huella,
        }

    return {
        campo: informe[campo]
        for campo in (
            "batch_id",
            "run_id",
            "attempt_id",
            "execution_scope_sha256",
        )
    }


def adaptar(repo, contexto, evidencia_path):

    contrato = cargar_contrato(repo)

    contexto = validar_contexto(
        contexto,
        contrato,
    )

    ruta = ruta_entrada(evidencia_path)

    raw = ruta.read_bytes()

    documento = leer(raw)

    require(
        set(documento) == {
            "report",
            "report_sha256",
        },
        "Sobre de evidencia incompatible",
    )

    informe = documento["report"]

    require(
        digest(informe)
        == documento["report_sha256"],
        "Huella interna de evidencia alterada",
    )

    verificar_guardas(informe)

    require(
        extraer_contexto(informe) == contexto,
        "Evidencia de otro intento",
    )

    estado = informe["status"]

    require(
        isinstance(estado, str),
        "Estado incompatible",
    )

    accion = contrato["state_actions"].get(
        estado,
        contrato["unknown_state_action"],
    )

    reconocido = (
        estado in contrato["state_actions"]
    )

    return {
        "schema_version": SCHEMA,
        "contract_sha256": CONTRATO_SHA256,
        "project": PROJECT,
        "region": REGION,
        "stage": "BIGQUERY_HISTORICAL",
        "context": contexto,
        "status": estado if reconocido else (
            "UNKNOWN_STATE"
        ),
        "source_status": estado,
        "workflow_action": accion,
        "evidence_refs": [{
            "path": str(ruta),
            "sha256": sha(raw),
            "size_bytes": len(raw),
            "report_sha256":
                documento["report_sha256"],
        }],
        "historical_initialization_verified": False,
        "quality_authorization_verified": False,
        "remote_job_inventory_verified": False,
        "google_sql_engine_validated": False,
        "execution_authorized": False,
        "publication_authorized": False,
        "release_authorized": False,
        "automatic_submission": False,
        "automatic_release": False,
        "automatic_retries": 0,
        "preserve_existing_lock": True,
        "error_code": (
            None if reconocido
            else "UNRECOGNIZED_HISTORICAL_STATE"
        ),
    }


def persistir(destino, salida):

    ruta = Path(destino)

    require(
        ruta.is_absolute()
        and not ruta.is_symlink(),
        "Destino incompatible",
    )

    ruta = ruta.resolve()

    require(
        ruta.is_relative_to(laboratorio())
        and ruta.parent.is_dir()
        and ruta.suffix == ".json"
        and not ruta.exists(),
        "Destino no autorizado o existente",
    )

    verificar_guardas(salida)

    escribir_exclusivo(
        ruta,
        {
            "report": salida,
            "report_sha256": digest(salida),
        },
    )

    datos = ruta.read_bytes()

    return {
        **salida,
        "output_ref": {
            "path": str(ruta),
            "sha256": sha(datos),
            "size_bytes": len(datos),
        },
    }


def main():

    parser = argparse.ArgumentParser(
        description=__doc__,
    )

    parser.add_argument(
        "--repo",
        type=Path,
        default=Path.cwd(),
    )

    parser.add_argument(
        "--context",
        type=Path,
        required=True,
    )

    parser.add_argument(
        "--evidence",
        type=Path,
        required=True,
    )

    parser.add_argument(
        "--output",
        type=Path,
        required=True,
    )

    args = parser.parse_args()

    contexto = leer(
        ruta_entrada(args.context).read_bytes()
    )

    salida = adaptar(
        args.repo,
        contexto,
        args.evidence,
    )

    resultado = persistir(
        args.output,
        salida,
    )

    print(json.dumps(
        resultado,
        indent=2,
        ensure_ascii=False,
    ))


if __name__ == "__main__":

    main()
