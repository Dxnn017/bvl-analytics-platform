"""Identidad operativa candidata.
No habilita operaciones cloud sin activacion formal.
"""

from datetime import datetime, timezone

from control_ejecucion_historica import (
    PROJECT,
    REGION,
    ACCOUNT,
    QUERY_LIMIT,
    ATTEMPT_LIMIT,
    expected_scope,
    validate_authorization,
    require,
)

from orquestador_historico_local import SNAPSHOT
from control_ejecucion_historica import digest

SCOPES = (
    "https://www.googleapis.com/auth/cloud-platform",
)

TOKEN_LIFETIME = 900

# Pendiente de ratificacion e integracion operativa.
OPERACION_HABILITADA = False


def validar_alcance(
    snapshot,
    scope,
    commit,
    batch_id,
    run_id,
    attempt_id,
):

    require(
        digest(snapshot) == SNAPSHOT,
        "Snapshot Gold no acreditado"
    )

    esperado = expected_scope(
        snapshot,
        commit,
        batch_id,
        run_id,
        attempt_id,
    )

    require(
        scope == esperado,
        "Alcance operativo incompatible"
    )

    require(
        scope["service_account"] == ACCOUNT,
        "Cuenta de servicio incompatible"
    )

    require(
        scope["project"] == PROJECT
        and scope["region"] == REGION,
        "Proyecto o region incompatible"
    )

    require(
        scope["max_query_bytes"] == QUERY_LIMIT
        and scope["max_attempt_bytes"] == ATTEMPT_LIMIT,
        "Presupuesto incompatible"
    )

    return esperado


# Identidad reportada en la acreditacion fisica.
# Su habilitacion operativa requiere ratificacion independiente.
OPERADOR_ACREDITADO = "pieroalexismendozasantos@gmail.com"


def validar_identidad_fuente(credenciales):

    import requests

    from google.oauth2.credentials import Credentials
    from google.auth.transport.requests import Request

    require(
        isinstance(credenciales, Credentials),
        "Se requieren credenciales OAuth de usuario",
    )

    credenciales.refresh(Request())

    require(
        credenciales.valid
        and bool(credenciales.token),
        "Credencial OAuth no vigente",
    )

    # UserInfo no recibe el encabezado de cuota.
    # El ADC original conserva su proyecto de cuota.
    with requests.Session() as sesion:

        respuesta = sesion.get(
            "https://openidconnect.googleapis.com/v1/userinfo",
            headers={
                "Authorization":
                    "Bearer " + credenciales.token
            },
            timeout=30,
            allow_redirects=False,
        )

        require(
            respuesta.status_code == 200,
            "No fue posible acreditar identidad OAuth: HTTP "
            + str(respuesta.status_code),
        )

        identidad = respuesta.json()

    require(
        isinstance(identidad, dict),
        "Respuesta OAuth incompatible",
    )

    require(
        isinstance(identidad.get("sub"), str)
        and bool(identidad["sub"].strip()),
        "Identificador OAuth sub invalido",
    )

    require(
        identidad.get("email")
        == OPERADOR_ACREDITADO,
        "Identidad OAuth distinta del operador autorizado",
    )

    require(
        identidad.get("email_verified") is True,
        "Correo OAuth no verificado",
    )

    return True


def preparar_identidad(
    *,
    snapshot,
    scope,
    commit,
    batch_id,
    run_id,
    attempt_id,
    authorization,
    signature,
    quality_key,
    trusted_key_sha256,
    source_credentials,
):

    alcance = validar_alcance(
        snapshot,
        scope,
        commit,
        batch_id,
        run_id,
        attempt_id,
    )

    evidencia = validate_authorization(
        authorization,
        signature,
        quality_key,
        trusted_key_sha256,
        alcance,
        "STAGING",
        datetime.now(timezone.utc),
    )

    validar_identidad_fuente(source_credentials)

    return {
        "project": PROJECT,
        "region": REGION,
        "service_account": ACCOUNT,
        "target_scopes": list(SCOPES),
        "token_lifetime_seconds": TOKEN_LIFETIME,
        "authorization_sha256":
            evidencia["authorization_sha256"],
        "execution_authorized": False,
    }


def construir_clientes(
    *,
    source_credentials,
    **parametros,
):

    preparar_identidad(
        source_credentials=source_credentials,
        **parametros,
    )

    # Bloqueo deliberado: no emitir tokens ni
    # construir clientes autenticados todavia.
    if not OPERACION_HABILITADA:
        raise PermissionError(
            "ACTIVACION_OPERATIVA_PENDIENTE"
        )

    from google.auth import impersonated_credentials
    from google.cloud import storage, bigquery

    credenciales = impersonated_credentials.Credentials(
        source_credentials=source_credentials,
        target_principal=ACCOUNT,
        target_scopes=list(SCOPES),
        lifetime=TOKEN_LIFETIME,
    )

    require(
        credenciales.service_account_email == ACCOUNT,
        "Identidad impersonada incompatible"
    )

    return (
        storage.Client(
            project=PROJECT,
            credentials=credenciales,
        ),
        bigquery.Client(
            project=PROJECT,
            location=REGION,
            credentials=credenciales,
        ),
    )
