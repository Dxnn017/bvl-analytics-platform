"""Comando supervisado de la carga historica BVL.

Mantiene separadas la preparacion local, las autorizaciones
Quality, la ejecucion STAGING y la confirmacion FINAL.
"""

import argparse
import json
import subprocess

from datetime import datetime, timezone, timedelta
from pathlib import Path

import politica_operativa_quality as quality

from control_ejecucion_historica import (
    expected_scope,
    digest,
    require,
    validate_authorization,
)

from sesion_cloud_historica import (
    SesionHistorica,
    cargar_materializacion,
    escribir_exclusivo,
    BATCH,
)

from orquestador_historico_local import (
    cargar_contratos_exactos,
    planificar_staging,
)

from puente_transferencia_reserva import (
    plan_fuentes,
)

from consultas_cloud_historicas import (
    preparar_consultas,
)

from conciliacion_cloud_integral import (
    ConciliacionCloudIntegral,
)


DEFAULT_DIRECTORIO = (
    Path.home()
    / "VALIDACION_FASE7_550"
    / "bq_hist_20261128_067ad9ef_mRAMsN"
)


def git_commit(repo, exigir_limpio=True):

    commit = subprocess.check_output(
        ["git", "rev-parse", "HEAD"],
        cwd=repo,
        text=True,
    ).strip()

    if exigir_limpio:

        estado = subprocess.check_output(
            ["git", "status", "--porcelain",
             "--untracked-files=no"],
            cwd=repo,
            text=True,
        )

        require(
            not estado.strip(),
            "Repositorio operativo alterado"
        )

    return commit


def fecha(valor):

    return valor.isoformat(
        timespec="seconds"
    ).replace("+00:00", "Z")


def vigencia(minutos):

    require(
        type(minutos) is int
        and 1 <= minutos <= 60,
        "Vigencia candidata incompatible"
    )

    now = datetime.now(timezone.utc)

    return (
        fecha(now),
        fecha(now + timedelta(minutes=minutos)),
    )


def generar_candidatos(
    repo,
    directorio,
    destino,
    run_id,
    attempt_id,
    minutos,
):

    commit = git_commit(repo)

    _, snapshot, objetos = (
        cargar_materializacion(directorio)
    )

    scope = expected_scope(
        snapshot,
        commit,
        BATCH,
        run_id,
        attempt_id,
    )

    inicio, fin = vigencia(minutos)

    politica = {
        "schema_version":
            "BVL-BQ-OPERATING-POLICY-v1",
        "purpose":
            "HISTORICAL_EXECUTOR_RATIFICATION",
        "scope": quality.alcance_politica(commit),
        "not_before_utc": inicio,
        "expires_at_utc": fin,
    }

    autorizacion = {
        "schema_version":
            "BVL-BQ-HISTORICAL-AUTHORIZATION-v1",
        "phase": "STAGING",
        "scope": scope,
        "not_before_utc": inicio,
        "expires_at_utc": fin,
        "stage_evidence": None,
    }

    destino = Path(destino)

    destino.mkdir(
        mode=0o700,
        parents=True,
        exist_ok=False,
    )

    escribir_exclusivo(
        destino / "politica_candidata.json",
        politica,
    )

    escribir_exclusivo(
        destino / "autorizacion_staging_candidata.json",
        autorizacion,
    )

    escribir_exclusivo(
        destino / "solicitud_quality.json",
        {
            "status": "UNSIGNED_CANDIDATES",
            "executor_commit": commit,
            "scope_sha256": digest(scope),
            "snapshot_sha256": digest(snapshot),
            "materialized_rows": 110199,
            "materialized_files": len(objetos),
            "quality_key_candidate_sha256":
                quality.QUALITY_KEY_SHA256_ACREDITADO,
            "quality_kms_reference":
                quality.QUALITY_KMS_REFERENCE,
            "signature_present": False,
            "execution_authorized": False,
            "final_authorized": False,
        },
    )

    return {
        "status": "UNSIGNED_CANDIDATES_CREATED",
        "directory": str(destino),
        "executor_commit": commit,
        "execution_authorized": False,
    }


def prevalidar(
    repo,
    directorio,
    run_id,
    attempt_id,
):

    _, snapshot, objetos = (
        cargar_materializacion(directorio)
    )

    contratos = cargar_contratos_exactos(repo)

    commit = git_commit(
        repo,
        exigir_limpio=False,
    )

    scope = expected_scope(
        snapshot,
        commit,
        BATCH,
        run_id,
        attempt_id,
    )

    contexto = {
        "scope": scope,
        "scope_sha256": digest(scope),
        "source_files": plan_fuentes(snapshot),
        "execution_authorized": False,
    }

    # Generaciones ficticias solo para prevalidacion local.
    inventario = [
        {
            "uri": r["uri"],
            "sha256": r["sha256"],
            "size_bytes": r["size_bytes"],
            "generation": str(i + 1),
        }
        for i, r in enumerate(objetos)
    ]

    staging = planificar_staging(
        contexto,
        contratos,
        inventario,
    )

    consultas = preparar_consultas(
        repo,
        contexto,
        staging,
    )

    return {
        "status": "LOCAL_PREFLIGHT_ONLY",
        "base_commit": commit,
        "source_files": 192,
        "source_rows": 110199,
        "transfer_files": len(objetos),
        "load_jobs": len(staging["plans"]),
        "query_jobs": sum(
            len(c) for c in consultas.values()
        ),
        "scope_sha256": digest(scope),
        "quality_key_accredited":
            quality.QUALITY_KEY_SHA256_ACREDITADO,
        "quality_key_operationally_ratified":
            quality.QUALITY_KEY_SHA256_RATIFICADO
            is not None,
        "execution_authorized": False,
        "remote_operations": False,
    }


def crear_sesion(args):

    # Verificar la guarda antes de obtener credenciales.
    require(
        quality.QUALITY_KEY_SHA256_RATIFICADO
        == quality.QUALITY_KEY_SHA256_ACREDITADO,
        "QUALITY_OPERATIVE_RATIFICATION_PENDING"
    )

    repo = Path.cwd()

    commit = git_commit(repo)

    _, snapshot, _ = cargar_materializacion(
        args.directorio
    )

    scope = expected_scope(
        snapshot,
        commit,
        BATCH,
        args.run_id,
        args.attempt_id,
    )

    politica = quality.validar_politica_operativa(
        args.politica,
        args.politica_firma,
        args.quality_key,
        commit=commit,
    )

    key = Path(args.quality_key).read_bytes()

    raw = Path(args.authorization).read_bytes()

    signature = Path(
        args.authorization_signature
    ).read_bytes()

    validate_authorization(
        raw,
        signature,
        key,
        politica["quality_key_sha256"],
        scope,
        "STAGING",
        datetime.now(timezone.utc),
    )

    import google.auth

    credenciales, _ = google.auth.default(
        scopes=[
            "https://www.googleapis.com/auth/cloud-platform",
            "openid",
            "https://www.googleapis.com/auth/userinfo.email",
        ]
    )

    return SesionHistorica(
        raiz_repo=repo,
        directorio=args.directorio,
        run_id=args.run_id,
        attempt_id=args.attempt_id,
        authorization=raw,
        signature=signature,
        quality_key=key,
        source_credentials=credenciales,
        politica_path=args.politica,
        politica_signature_path=args.politica_firma,
        politica_key_path=args.quality_key,
    )


def staging_supervisado(args):

    sesion = crear_sesion(args)

    if not sesion.journal.exists():

        sesion.transferir_nuevo_intento()

    else:

        require(
            (
                sesion.journal
                / "transferencia_completa.json"
            ).is_file(),
            "TRANSFERENCIA_INCIERTA_REQUIERE_REVISION"
        )

    resultados = sesion.cargar_productos()

    require(
        bool(resultados),
        "Resultado de cargas ausente"
    )

    if (
        len(resultados) != 3
        or not all(
            r["confirmed"] is True
            for r in resultados.values()
        )
    ):

        return {
            "status": "WAITING_LOAD",
            "jobs": resultados,
            "automatic_retry": False,
            "automatic_release": False,
            "final_authorized": False,
        }

    return ConciliacionCloudIntegral(
        sesion
    ).ejecutar()


def preparar_final(args):

    require(
        args.final_authorization is not None
        and args.final_signature is not None,
        "Autorizacion FINAL firmada requerida"
    )

    sesion = crear_sesion(args)

    resultado = ConciliacionCloudIntegral(
        sesion
    ).preparar_confirmacion_candidata(
        args.final_authorization.read_bytes(),
        args.final_signature.read_bytes(),
    )

    require(
        resultado["sql"].startswith("ASSERT FALSE")
        and resultado["execution_authorized"] is False,
        "Guarda FINAL incompatible"
    )

    return resultado


def candidato_final(args):

    # Los resultados de staging deben provenir de una
    # sesion autenticada y autorizada.
    sesion = crear_sesion(args)

    sesion.revalidar()

    carpeta = sesion.journal

    documento = json.loads(
        (
            carpeta
            / "conciliacion_integral.json"
        ).read_bytes()
    )

    require(
        documento["scope"] == sesion.scope
        and documento["policy_sha256"]
        == sesion.policy_sha256,
        "Conciliacion de otra sesion"
    )

    require(
        documento["status"]
        == "STAGING_RECONCILIATION_PENDING_QUALITY",
        "Conciliacion no disponible"
    )

    sesion.verificar_transferencia(
        documento["transferencia"]
    )

    evidencia = documento["stage_evidence"]

    require(
        set(evidencia) == {
            "staging_authorization_sha256",
            "transfer_inventory_sha256",
            "reconciliation_sha256",
            "lock_generation",
        },
        "Evidencia candidata incompleta"
    )

    inicio, fin = vigencia(args.minutos)

    candidato = {
        "schema_version":
            "BVL-BQ-HISTORICAL-AUTHORIZATION-v1",
        "phase": "FINAL",
        "scope": sesion.scope,
        "not_before_utc": inicio,
        "expires_at_utc": fin,
        "stage_evidence": evidencia,
    }

    destino = args.destino

    destino.mkdir(
        mode=0o700,
        parents=True,
        exist_ok=False,
    )

    escribir_exclusivo(
        destino / "autorizacion_final_candidata.json",
        candidato,
    )

    escribir_exclusivo(
        destino / "revision_quality_requerida.json",
        {
            "status": "UNSIGNED_FINAL_CANDIDATE",
            "independent_job_inventory_verified": False,
            "requires_independent_reconciliation_review":
                True,
            "signature_present": False,
            "execution_authorized": False,
        },
    )

    return {
        "status": "UNSIGNED_FINAL_CANDIDATE_CREATED",
        "directory": str(destino),
        "execution_authorized": False,
    }


def diagnostico_recuperacion(args):

    # Diagnostico exclusivamente local. No consulta GCP.
    _, snapshot, _ = cargar_materializacion(
        args.directorio
    )

    scope = expected_scope(
        snapshot,
        git_commit(
            Path.cwd(),
            exigir_limpio=False,
        ),
        BATCH,
        args.run_id,
        args.attempt_id,
    )

    journal = (
        args.directorio
        / ("operacion_" + scope["attempt_id"])
    )

    archivos = sorted(
        p.name for p in journal.iterdir()
        if p.is_file()
    ) if journal.is_dir() else []

    return {
        "status": "LOCAL_RECOVERY_REVIEW_ONLY",
        "attempt_id": scope["attempt_id"],
        "journal_exists": journal.is_dir(),
        "journal_files": archivos,
        "transfer_manifest_available":
            "transferencia_completa.json" in archivos,
        "reconciliation_available":
            "conciliacion_integral.json" in archivos,
        "final_plan_available":
            "confirmacion_final_candidata.json" in archivos,
        "remote_job_state_verified": False,
        "lock_ownership_verified": False,
        "automatic_retry": False,
        "automatic_release": False,
        "release_authorized": False,
        "execution_authorized": False,
    }


def argumentos():

    parser = argparse.ArgumentParser(
        description=__doc__,
    )

    parser.add_argument(
        "--modo",
        required=True,
        choices=[
            "prevalidar",
            "generar-candidatos",
            "staging",
            "generar-final",
            "preparar-final",
            "recuperacion",
            "recuperacion-cloud",
        ],
    )

    parser.add_argument(
        "--directorio",
        type=Path,
        default=DEFAULT_DIRECTORIO,
    )

    parser.add_argument("--run-id", required=True)

    parser.add_argument("--attempt-id", required=True)

    parser.add_argument("--destino", type=Path)

    parser.add_argument(
        "--minutos",
        type=int,
        default=30,
    )

    for nombre in (
        "politica",
        "politica-firma",
        "quality-key",
        "authorization",
        "authorization-signature",
        "final-authorization",
        "final-signature",
    ):

        parser.add_argument(
            "--" + nombre,
            type=Path,
        )

    return parser.parse_args()


def main():

    args = argumentos()

    repo = Path.cwd()

    if args.modo == "prevalidar":

        resultado = prevalidar(
            repo,
            args.directorio,
            args.run_id,
            args.attempt_id,
        )

    elif args.modo == "generar-candidatos":

        require(
            args.destino is not None,
            "Destino obligatorio"
        )

        resultado = generar_candidatos(
            repo,
            args.directorio,
            args.destino,
            args.run_id,
            args.attempt_id,
            args.minutos,
        )

    elif args.modo == "recuperacion":

        resultado = diagnostico_recuperacion(args)

    else:

        require(
            all(
                p is not None
                for p in (
                    args.politica,
                    args.politica_firma,
                    args.quality_key,
                    args.authorization,
                    args.authorization_signature,
                )
            ),
            "Documentos firmados obligatorios"
        )

        if args.modo == "recuperacion-cloud":

            from recuperacion_historica_supervisada import (
                recuperar_jobs_registrados,
            )

            resultado = recuperar_jobs_registrados(
                crear_sesion(args)
            )

        elif args.modo == "staging":

            resultado = staging_supervisado(args)

        elif args.modo == "generar-final":

            require(
                args.destino is not None,
                "Destino obligatorio"
            )

            resultado = candidato_final(args)

        else:

            resultado = preparar_final(args)

    print(
        json.dumps(
            resultado,
            indent=2,
            ensure_ascii=False,
            default=str,
        )
    )


if __name__ == "__main__":

    main()
