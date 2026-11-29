"""Sesion candidata RECOVERY_READ_ONLY.

No depende de una autorizacion STAGING actualmente vigente.
No presenta jobs, no adquiere ni libera reservas.
"""

import argparse
import hashlib
import json
import re
import subprocess

from datetime import datetime, timezone, timedelta
from pathlib import Path

import autorizacion_recuperacion_independiente as auth
import politica_operativa_quality as quality

from control_ejecucion_historica import (
    PROJECT,
    REGION,
    ACCOUNT,
    digest,
    ident,
    require,
)

from identidad_operativa import (
    TOKEN_LIFETIME,
    SCOPES,
    validar_identidad_fuente,
)

from puente_transferencia_reserva import (
    LOCK,
    canon,
)

from sesion_cloud_historica import (
    BATCH,
    cargar_materializacion,
)

from recuperacion_historica_supervisada import (
    recuperar_jobs_registrados,
)


def sha(datos):

    return hashlib.sha256(datos).hexdigest()


def comprobar_ratificacion():

    if auth.RECOVERY_CONTRACT_RATIFIED is not True:

        raise PermissionError(
            "RECOVERY_CONTRACT_NOT_RATIFIED"
        )

    if (
        quality.QUALITY_KEY_SHA256_RATIFICADO is None
        or quality.QUALITY_KEY_SHA256_RATIFICADO
        != quality.QUALITY_KEY_SHA256_ACREDITADO
    ):

        raise PermissionError(
            "QUALITY_KEY_NOT_RATIFIED"
        )


def commit_operativo(repo):

    commit = subprocess.check_output(
        ["git", "rev-parse", "HEAD"],
        cwd=repo,
        text=True,
    ).strip()

    require(
        re.fullmatch(
            r"[a-f0-9]{40}", commit
        ) is not None,
        "Commit incompatible",
    )

    estado = subprocess.check_output(
        [
            "git", "status", "--porcelain",
            "--untracked-files=no",
        ],
        cwd=repo,
        text=True,
    )

    require(
        not estado.strip(),
        "Repositorio operativo alterado",
    )

    return commit


def inventario_journal(journal):

    journal = Path(journal)

    require(
        journal.is_dir()
        and not journal.is_symlink()
        and journal.resolve() == journal,
        "Journal incompatible",
    )

    referencias = []

    for ruta in sorted(journal.iterdir()):

        require(
            ruta.is_file()
            and not ruta.is_symlink(),
            "Entrada no canonica en journal",
        )

        # Excluir solo salidas de recuperacion.
        # No forman parte del inventario historico
        # que debe firmar Quality.
        if re.fullmatch(
            r"(?:recuperacion_cloud|inventario_recovery)_[a-f0-9]{64}\.json",
            ruta.name,
        ):

            continue

        datos = ruta.read_bytes()

        require(
            bool(datos),
            "Evidencia vacia",
        )

        referencias.append({
            "file": ruta.name,
            "sha256": sha(datos),
            "size_bytes": len(datos),
        })

    require(
        any(
            r["file"] == "reserva.json"
            for r in referencias
        ),
        "Evidencia de reserva ausente",
    )

    return {
        "files": referencias,
        "inventory_sha256": digest(referencias),
    }


def verificar_cuerpo_reserva(scope, token, datos):

    require(
        token["uri"] == LOCK,
        "URI de reserva incompatible",
    )

    esperado = canon({
        "batch_id": scope["batch_id"],
        "run_id": scope["run_id"],
        "attempt_id": scope["attempt_id"],
        "version": scope["gold_version"],
        "service_account": ACCOUNT,
    })

    require(
        datos == esperado
        and sha(datos) == token["sha256"],
        "Propietario o contenido de reserva distinto",
    )


class LectorJobs:

    """Interfaz restringida a consultas de jobs existentes."""

    def __init__(self, cliente, sesion):

        self._cliente = cliente
        self._sesion = sesion

    def get_job(
        self,
        job_id,
        *,
        project,
        location,
        retry=None,
        timeout=60,
    ):

        require(
            project == PROJECT
            and location == REGION
            and retry is None,
            "Consulta fuera del alcance RECOVERY",
        )

        require(
            re.fullmatch(
                r"bvl_hist_[a-f0-9]{64}",
                job_id,
            ) is not None,
            "Job fuera del espacio historico",
        )

        marcador = (
            self._sesion.journal
            / (job_id + ".intent.json")
        )

        require(
            marcador.is_file()
            and not marcador.is_symlink(),
            "Job no registrado",
        )

        self._sesion.revalidar()

        self._sesion.renovar_credenciales()

        resultado = self._cliente.get_job(
            job_id,
            project=PROJECT,
            location=REGION,
            retry=None,
            timeout=timeout,
        )

        self._sesion.revalidar()

        return resultado


class SesionRecuperacion:

    def __init__(
        self,
        *,
        repo,
        directorio,
        run_id,
        attempt_id,
        documentos,
    ):

        # Guarda anterior a toda credencial o cliente.
        comprobar_ratificacion()

        self.repo = Path(repo).resolve(strict=True)

        self.commit = commit_operativo(self.repo)

        self.raiz, self.snapshot, _ = (
            cargar_materializacion(directorio)
        )

        self.run_id = ident(run_id)

        self.attempt_id = ident(attempt_id)

        self.journal = (
            self.raiz
            / ("operacion_" + self.attempt_id)
        )

        self.documentos = {
            k: bytes(v)
            for k, v in documentos.items()
        }

        require(
            set(self.documentos) == {
                "raw_staging",
                "firma_staging",
                "raw_policy",
                "firma_policy",
                "raw_recovery",
                "firma_recovery",
                "pem_quality",
            },
            "Documentos RECOVERY incompletos",
        )

        self.inventario = inventario_journal(
            self.journal
        )

        self.token = auth.leer(
            (
                self.journal / "reserva.json"
            ).read_bytes()
        )

        evidencia = self.verificar_autorizaciones()

        self.scope = evidencia["original_scope"]

        require(
            self.scope["batch_id"] == BATCH
            and self.scope["run_id"] == self.run_id
            and self.scope["attempt_id"]
            == self.attempt_id,
            "Identidad de intento incompatible",
        )

        self.recovery_scope_sha256 = (
            evidencia["recovery_scope_sha256"]
        )

        # Mantener el scope original para recuperar
        # los identificadores deterministicos existentes.
        self.contexto = {
            "scope": self.scope,
            "scope_sha256": digest(self.scope),
            "execution_authorized": False,
        }

        self.revalidar()

        import google.auth

        from google.auth import impersonated_credentials

        from google.cloud import storage, bigquery

        fuente, _ = google.auth.default(
            scopes=[
                "https://www.googleapis.com/auth/cloud-platform",
                "openid",
                "https://www.googleapis.com/auth/userinfo.email",
            ]
        )

        validar_identidad_fuente(fuente)

        self._credenciales = (
            impersonated_credentials.Credentials(
                source_credentials=fuente,
                target_principal=ACCOUNT,
                target_scopes=list(SCOPES),
                lifetime=TOKEN_LIFETIME,
            )
        )

        require(
            self._credenciales.service_account_email
            == ACCOUNT,
            "Identidad impersonada incompatible",
        )

        self._storage = storage.Client(
            project=PROJECT,
            credentials=self._credenciales,
        )

        cliente_bq = bigquery.Client(
            project=PROJECT,
            location=REGION,
            credentials=self._credenciales,
        )

        self.bq = LectorJobs(
            cliente_bq,
            self,
        )

    def verificar_autorizaciones(self):

        return auth.verificar_autorizacion(
            self.repo,
            snapshot=self.snapshot,
            recovery_commit=self.commit,
            token=self.token,
            journal_inventory_sha256=(
                self.inventario["inventory_sha256"]
            ),
            **self.documentos,
        )

    def revalidar(self):

        comprobar_ratificacion()

        require(
            commit_operativo(self.repo)
            == self.commit,
            "Commit RECOVERY modificado",
        )

        require(
            inventario_journal(self.journal)
            == self.inventario,
            "Inventario historico modificado",
        )

        evidencia = self.verificar_autorizaciones()

        require(
            evidencia["recovery_scope_sha256"]
            == self.recovery_scope_sha256
            and evidencia["original_scope"]
            == self.scope,
            "Autorizacion RECOVERY sustituida",
        )

    def renovar_credenciales(self):

        from google.auth.transport.requests import Request

        self.revalidar()

        cred = self._credenciales

        require(
            cred.service_account_email == ACCOUNT,
            "Identidad RECOVERY incompatible",
        )

        def utc_expiry(valor):

            if valor is None:

                return None

            if valor.tzinfo is None:

                return valor.replace(
                    tzinfo=timezone.utc
                )

            return valor

        vencimiento = utc_expiry(cred.expiry)

        renovar = (
            not cred.valid
            or vencimiento is None
            or vencimiento <= (
                datetime.now(timezone.utc)
                + timedelta(seconds=120)
            )
        )

        if renovar:

            cred.refresh(Request())

        vencimiento = utc_expiry(cred.expiry)

        require(
            cred.valid
            and vencimiento is not None
            and vencimiento > datetime.now(timezone.utc)
            and cred.service_account_email == ACCOUNT,
            "Credencial RECOVERY no confirmada",
        )

        self.revalidar()

        return {
            "renewed": renovar,
            "service_account": ACCOUNT,
            "automatic_job_retry": False,
        }

    def verificar_reserva(self, token):

        self.revalidar()

        self.renovar_credenciales()

        require(
            token == self.token,
            "Reserva fuera del alcance firmado",
        )

        bucket = self._storage.bucket(
            "bvl26-control-7f3a9c"
        )

        nombre = (
            "locks/bigquery/gold_analytics.lock"
        )

        generacion = int(token["generation"])

        # Comprobar la generacion vigente,
        # no solamente una version antigua.
        actual = bucket.blob(nombre)

        actual.reload(
            retry=None,
            timeout=60,
        )

        require(
            int(actual.generation) == generacion,
            "Generacion vigente distinta",
        )

        datos = actual.download_as_bytes(
            if_generation_match=generacion,
            retry=None,
            timeout=60,
        )

        verificar_cuerpo_reserva(
            self.scope,
            token,
            datos,
        )

        # Segunda comprobacion del objeto vigente.
        posterior = bucket.blob(nombre)

        posterior.reload(
            retry=None,
            timeout=60,
        )

        require(
            int(posterior.generation) == generacion,
            "Reserva modificada durante recuperacion",
        )

        self.revalidar()

    def recuperar(self):

        self.revalidar()

        resultado = recuperar_jobs_registrados(
            self
        )

        return {
            **resultado,
            "authorization_mode":
                "RECOVERY_READ_ONLY",
            "recovery_scope_sha256":
                self.recovery_scope_sha256,
            "original_staging_currently_required":
                False,
            "independent_job_inventory_verified":
                False,
            "execution_authorized": False,
            "publication_authorized": False,
            "release_authorized": False,
        }

    def liberar_reserva(self, *args, **kwargs):

        raise PermissionError(
            "RECOVERY_CANNOT_RELEASE_LOCK"
        )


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
        "--directorio",
        type=Path,
        required=True,
    )

    parser.add_argument(
        "--run-id",
        required=True,
    )

    parser.add_argument(
        "--attempt-id",
        required=True,
    )

    for nombre in (
        "raw_staging",
        "firma_staging",
        "raw_policy",
        "firma_policy",
        "raw_recovery",
        "firma_recovery",
        "pem_quality",
    ):

        parser.add_argument(
            "--" + nombre.replace("_", "-"),
            dest=nombre,
            type=Path,
            required=True,
        )

    args = parser.parse_args()

    comprobar_ratificacion()

    documentos = {
        k: getattr(args, k).read_bytes()
        for k in (
            "raw_staging",
            "firma_staging",
            "raw_policy",
            "firma_policy",
            "raw_recovery",
            "firma_recovery",
            "pem_quality",
        )
    }

    sesion = SesionRecuperacion(
        repo=args.repo,
        directorio=args.directorio,
        run_id=args.run_id,
        attempt_id=args.attempt_id,
        documentos=documentos,
    )

    print(json.dumps(
        sesion.recuperar(),
        indent=2,
        ensure_ascii=False,
    ))


if __name__ == "__main__":

    main()
