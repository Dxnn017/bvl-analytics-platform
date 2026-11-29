"""Identidad independiente de recuperacion y auditoria.

No presenta jobs ni adquiere o elimina reservas.
"""

from datetime import datetime, timezone

from control_ejecucion_historica import (
    PROJECT,
    REGION,
    ACCOUNT,
    require,
)

RECOVERY_ACCOUNT = (
    "sa-bvl-recovery@"
    "bvl-analytics-2026.iam.gserviceaccount.com"
)

TOKEN_LIFETIME = 900

SCOPES = (
    "https://www.googleapis.com/auth/cloud-platform",
)


def verificar_identidad(credenciales):

    require(
        credenciales.service_account_email
        == RECOVERY_ACCOUNT,
        "Identidad independiente incompatible",
    )

    require(
        RECOVERY_ACCOUNT != ACCOUNT,
        "Recovery no puede ser ejecutor historico",
    )


def crear_credenciales(fuente, revalidar):

    from google.auth import (
        impersonated_credentials,
    )

    revalidar()

    credenciales = (
        impersonated_credentials.Credentials(
            source_credentials=fuente,
            target_principal=RECOVERY_ACCOUNT,
            target_scopes=list(SCOPES),
            lifetime=TOKEN_LIFETIME,
        )
    )

    verificar_identidad(
        credenciales
    )

    revalidar()

    return credenciales


class AuditorJobs:

    """Interfaz limitada a lectura de metadatos."""

    def __init__(
        self,
        cliente,
        credenciales,
        sesion,
    ):

        verificar_identidad(
            credenciales
        )

        require(
            cliente.project == PROJECT,
            "Proyecto auditor incompatible",
        )

        self._cliente = cliente
        self._credenciales = credenciales
        self._sesion = sesion

    def _prevalidar(self):

        from google.auth import (
            impersonated_credentials,
        )

        self._sesion.revalidar()

        require(
            isinstance(
                self._credenciales,
                impersonated_credentials.Credentials,
            ),
            "Credenciales impersonadas obligatorias",
        )

        verificar_identidad(
            self._credenciales
        )

        require(
            self._credenciales
            is self._sesion._credenciales,
            "Credenciales distintas de sesion Recovery",
        )

        require(
            self._cliente._credentials
            is self._credenciales,
            "Cliente auditor con otra credencial",
        )

        self._sesion.renovar_credenciales()

        verificar_identidad(
            self._credenciales
        )

        require(
            self._credenciales.valid
            and self._credenciales.expiry is not None,
            "Credencial auditora no vigente",
        )

        expiracion = self._credenciales.expiry

        if expiracion.tzinfo is None:

            expiracion = expiracion.replace(
                tzinfo=timezone.utc
            )

        require(
            expiracion > datetime.now(timezone.utc),
            "Credencial auditora expirada",
        )

        self._sesion.revalidar()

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
            "Lectura fuera del alcance auditor",
        )

        self._prevalidar()

        resultado = self._cliente.get_job(
            job_id,
            project=PROJECT,
            location=REGION,
            retry=None,
            timeout=timeout,
        )

        self._sesion.revalidar()

        return resultado

    def list_jobs(
        self,
        **kwargs,
    ):

        require(
            (
                (
                    kwargs.get("parent_job") is None
                    and kwargs.get("all_users") is True
                )
                or
                (
                    isinstance(
                        kwargs.get("parent_job"), str
                    )
                    and bool(kwargs["parent_job"])
                    and kwargs.get("all_users") is not True
                )
            )
            and kwargs.get("retry") is None,
            "Listado auditor incompatible",
        )

        require(
            kwargs.get("min_creation_time")
            is not None
            and kwargs.get("max_creation_time")
            is not None,
            "Ventana auditora obligatoria",
        )

        self._prevalidar()

        iterator = self._cliente.list_jobs(
            project=PROJECT,
            **kwargs,
        )

        auditor = self

        class Listado:

            @property
            def pages(self):

                paginas = iter(iterator.pages)

                while True:

                    auditor._prevalidar()

                    try:

                        pagina = next(paginas)

                    except StopIteration:

                        break

                    auditor._sesion.revalidar()

                    yield pagina

                auditor._sesion.revalidar()

        return Listado()
