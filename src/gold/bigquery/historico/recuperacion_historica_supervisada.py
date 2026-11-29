"""Recuperacion historica supervisada, sin reenvio ni liberacion.

Contrato candidato no ratificado.
La sesion real exige las autorizaciones Quality existentes.
"""

import hashlib
import json
import re

from datetime import datetime, timezone
from pathlib import Path

from control_ejecucion_historica import (
    PROJECT,
    REGION,
    ACCOUNT,
    digest,
    require,
    unique,
)

from puente_transferencia_reserva import LOCK

from sesion_cloud_historica import escribir_exclusivo


CONTRATO_SHA256 = (
    "63353e8c52502a9dc19933fb4c4ed55cc"
    "85de33ba968b5a38e26ab349665daa5"
)

RUTA_CONTRATO = Path(
    "docs/bigquery/operacion_historica/"
    "contrato_recuperacion/contrato_recuperacion.json"
)

CONDICIONES = {
    "terminal_state_verified",
    "all_jobs_reconciled",
    "lock_owner_verified",
    "generation_match_required",
    "independent_quality_approval_required",
    "execution_evidence_required",
}


def sha(datos):

    return hashlib.sha256(datos).hexdigest()


def cargar_contrato_recuperacion(repo):

    raw = (
        Path(repo) / RUTA_CONTRATO
    ).read_bytes()

    require(
        sha(raw) == CONTRATO_SHA256,
        "Contrato de recuperacion alterado",
    )

    contrato = json.loads(
        raw,
        object_pairs_hook=unique,
    )

    require(
        contrato["schema_version"]
        == "BVL-BQ-LOCK-RECOVERY-v1"
        and contrato["status"]
        == "CANDIDATO_NO_RATIFICADO",
        "Contrato incompatible",
    )

    require(
        contrato["project"] == PROJECT
        and contrato["region"] == REGION
        and contrato["lock_uri"] == LOCK,
        "Alcance de recuperacion incompatible",
    )

    require(
        set(contrato["release_conditions"])
        == CONDICIONES
        and all(
            valor is True
            for valor in
            contrato["release_conditions"].values()
        ),
        "Condiciones de liberacion incompletas",
    )

    for campo in (
        "automatic_release",
        "release_on_unknown_state",
        "executor_can_release",
        "execution_authorized",
    ):

        require(
            contrato[campo] is False,
            "Guarda contractual alterada",
        )

    require(
        contrato["separate_release_identity_required"]
        is True,
        "Separacion de identidades obligatoria",
    )

    return contrato


def clasificar_job(raw, job_id, configuracion):

    require(
        raw["jobReference"] == {
            "projectId": PROJECT,
            "location": REGION,
            "jobId": job_id,
        },
        "Identidad remota incompatible",
    )

    require(
        isinstance(configuracion, dict)
        and bool(configuracion),
        "Configuracion esperada ausente",
    )

    tipos = set(configuracion) & {"load", "query"}

    require(
        len(tipos) == 1,
        "Tipo de job incompatible",
    )

    for tipo in tipos:

        esperado = configuracion[tipo]

        observado = raw["configuration"][tipo]

        require(
            isinstance(esperado, dict)
            and bool(esperado)
            and all(
                observado.get(k) == v
                for k, v in esperado.items()
            ),
            "Configuracion remota distinta",
        )

    estado = raw["status"]["state"]

    require(
        estado in ("PENDING", "RUNNING", "DONE"),
        "Estado remoto desconocido",
    )

    if estado != "DONE":

        resultado = "RUNNING"

    elif raw["status"].get("errorResult") or (
        raw["status"].get("errors")
    ):

        resultado = "FAILED"

    else:

        resultado = "SUCCEEDED"

    return {
        "job_id": job_id,
        "state": resultado,
        "configuration_verified": True,
        "terminal": estado == "DONE",
        "job_sha256": digest(raw),
        "raw": raw,
    }


def evaluar_liberacion(
    condiciones,
    *,
    identidad_ejecutora,
    identidad_liberadora,
):

    require(
        set(condiciones) == CONDICIONES,
        "Condiciones incompletas",
    )

    identidad_separada = (
        isinstance(identidad_liberadora, str)
        and bool(identidad_liberadora.strip())
        and identidad_liberadora != identidad_ejecutora
        and identidad_ejecutora == ACCOUNT
    )

    faltantes = sorted(
        campo
        for campo, valor in condiciones.items()
        if valor is not True
    )

    elegible_revision = (
        not faltantes and identidad_separada
    )

    return {
        "decision": (
            "REQUEST_INDEPENDENT_SUPERVISED_REVIEW"
            if elegible_revision
            else "STOP_RETAIN_LOCK_REVIEW"
        ),
        "missing_conditions": faltantes,
        "separate_identity_declared":
            identidad_separada,
        "release_identity_authenticated": False,
        "automatic_release": False,
        "automatic_retry": False,
        "executor_can_release": False,
        "release_authorized": False,
        "execution_authorized": False,
    }


def recuperar_jobs_registrados(sesion):

    from google.api_core.exceptions import NotFound

    cargar_contrato_recuperacion(sesion.repo)

    sesion.revalidar()

    sesion.renovar_credenciales()

    journal = sesion.journal

    require(
        journal.is_dir(),
        "Journal de recuperacion ausente",
    )

    ruta_reserva = journal / "reserva.json"

    require(
        ruta_reserva.is_file(),
        "Reserva no acreditada; conservar estado",
    )

    raw_reserva = ruta_reserva.read_bytes()

    token = json.loads(
        raw_reserva,
        object_pairs_hook=unique,
    )

    require(
        token["uri"] == LOCK
        and re.fullmatch(
            r"[1-9][0-9]*",
            str(token["generation"]),
        ),
        "Referencia de reserva incompatible",
    )

    sesion.verificar_reserva(token)

    jobs = {}

    marcadores = sorted(
        journal.glob("*.intent.json")
    )

    for marcador in marcadores:

        sesion.revalidar()

        sesion.renovar_credenciales()

        intencion = json.loads(
            marcador.read_bytes(),
            object_pairs_hook=unique,
        )

        jid = intencion["job_id"]

        require(
            isinstance(jid, str)
            and re.fullmatch(
                r"bvl_hist_[a-f0-9]{64}",
                jid,
            )
            and marcador.name
            == jid + ".intent.json",
            "Identidad de intencion incompatible",
        )

        require(
            intencion["scope_sha256"]
            == sesion.contexto["scope_sha256"],
            "Intencion de otro alcance",
        )

        require(
            jid not in jobs,
            "Job duplicado",
        )

        configuracion = intencion.get(
            "configuration"
        )

        # Si el journal no conserva configuracion
        # verificable, bloquear sin inventar datos.
        if not configuracion:

            jobs[jid] = {
                "job_id": jid,
                "state": "UNKNOWN",
                "reason":
                    "EXPECTED_CONFIGURATION_UNAVAILABLE",
                "terminal": False,
            }

            continue

        try:

            job = sesion.bq.get_job(
                jid,
                project=PROJECT,
                location=REGION,
                retry=None,
                timeout=60,
            )

        except NotFound:

            jobs[jid] = {
                "job_id": jid,
                "state": "UNKNOWN",
                "reason": "JOB_NOT_FOUND_NO_RESUBMISSION",
                "terminal": False,
            }

            continue

        except Exception as exc:

            jobs[jid] = {
                "job_id": jid,
                "state": "UNKNOWN",
                "reason": type(exc).__name__,
                "terminal": False,
            }

            continue

        try:

            jobs[jid] = clasificar_job(
                job.to_api_repr(),
                jid,
                configuracion,
            )

        except (ValueError, KeyError, TypeError):

            jobs[jid] = {
                "job_id": jid,
                "state": "UNKNOWN",
                "reason": "JOB_IDENTITY_OR_CONFIG_MISMATCH",
                "terminal": False,
            }

    # Confirmar que la reserva sigue perteneciendo
    # al mismo intento tras las lecturas.
    sesion.revalidar()

    sesion.verificar_reserva(token)

    terminales = bool(jobs) and all(
        job["terminal"] is True
        for job in jobs.values()
    )

    informe = {
        "schema_version":
            "BVL-BQ-HISTORICAL-RECOVERY-CANDIDATE-v1",
        "contract_sha256": CONTRATO_SHA256,
        "project": PROJECT,
        "region": REGION,
        "stage": "BIGQUERY_HISTORICAL_RECOVERY",
        "batch_id": sesion.scope["batch_id"],
        "run_id": sesion.scope["run_id"],
        "attempt_id": sesion.scope["attempt_id"],
        "execution_scope_sha256":
            sesion.contexto["scope_sha256"],
        "observed_at_utc":
            datetime.now(timezone.utc).isoformat(),
        "status": "STOP_RETAIN_LOCK_REVIEW",
        "lock": token,
        "lock_owner_verified": True,
        "generation_match_verified": True,
        "journaled_jobs": jobs,
        "journaled_jobs_count": len(jobs),
        "journaled_jobs_terminal": terminales,
        # El journal no demuestra ausencia de
        # otros jobs o hijos remotos.
        "independent_job_inventory_verified": False,
        "all_jobs_reconciled": False,
        "terminal_state_verified": False,
        "independent_quality_approval_verified": False,
        "automatic_retry": False,
        "automatic_release": False,
        "executor_can_release": False,
        "release_authorized": False,
        "execution_authorized": False,
        "publication_authorized": False,
    }

    huella = digest(informe)

    ruta = journal / (
        "recuperacion_cloud_" + huella + ".json"
    )

    escribir_exclusivo(
        ruta,
        {
            "report": informe,
            "report_sha256": huella,
        },
    )

    return {
        "schema_version": informe["schema_version"],
        "stage": informe["stage"],
        "status": informe["status"],
        "batch_id": informe["batch_id"],
        "run_id": informe["run_id"],
        "attempt_id": informe["attempt_id"],
        "execution_scope_sha256":
            informe["execution_scope_sha256"],
        "journaled_jobs_count": len(jobs),
        "journaled_jobs_terminal": terminales,
        "independent_job_inventory_verified": False,
        "evidence_refs": [{
            "path": str(ruta),
            "sha256": sha(ruta.read_bytes()),
            "size_bytes": ruta.stat().st_size,
        }],
        "automatic_retry": False,
        "automatic_release": False,
        "release_authorized": False,
        "execution_authorized": False,
        "publication_authorized": False,
    }


def liberar_reserva(*args, **kwargs):

    raise PermissionError(
        "EJECUTOR_NO_PUEDE_LIBERAR_RESERVA"
    )
