from pathlib import Path

from copy import deepcopy

from unittest.mock import Mock, patch

from datetime import (
    datetime,
    timezone,
    timedelta,
)

import recuperacion_historica_supervisada as r

from sesion_cloud_historica import SesionHistorica

from control_ejecucion_historica import (
    ACCOUNT,
    PROJECT,
    REGION,
)

repo = Path.cwd()

controles = []


def aprobar(nombre):

    controles.append(nombre)

    print(nombre, "PASS")


contrato = r.cargar_contrato_recuperacion(repo)

assert len(contrato["release_conditions"]) == 6

aprobar("CONTRATO_ORIGINAL_EXACTO")


condiciones = {
    c: True for c in r.CONDICIONES
}

for campo in sorted(condiciones):

    resultado = r.evaluar_liberacion(
        {
            **condiciones,
            campo: False,
        },
        identidad_ejecutora=ACCOUNT,
        identidad_liberadora="SYNTHETIC_SEPARATE_IDENTITY",
    )

    assert resultado["decision"] == (
        "STOP_RETAIN_LOCK_REVIEW"
    )

    assert resultado["release_authorized"] is False

    aprobar("CONDICION_OBLIGATORIA_" + campo)


resultado = r.evaluar_liberacion(
    condiciones,
    identidad_ejecutora=ACCOUNT,
    identidad_liberadora=ACCOUNT,
)

assert resultado["decision"] == (
    "STOP_RETAIN_LOCK_REVIEW"
)

aprobar("MISMA_IDENTIDAD_BLOQUEADA")


resultado = r.evaluar_liberacion(
    condiciones,
    identidad_ejecutora=ACCOUNT,
    identidad_liberadora="SYNTHETIC_SEPARATE_IDENTITY",
)

assert resultado["decision"] == (
    "REQUEST_INDEPENDENT_SUPERVISED_REVIEW"
)

assert resultado["release_authorized"] is False

aprobar("REVISION_NO_EQUIVALE_A_LIBERACION")


try:

    r.liberar_reserva()

except PermissionError:

    aprobar("EJECUTOR_LIBERACION_BLOQUEADA")

else:

    raise AssertionError("Guarda de liberacion ausente")


jid = "bvl_hist_" + "a" * 64

config = {
    "load": {
        "writeDisposition": "WRITE_EMPTY"
    }
}

job = {
    "jobReference": {
        "projectId": PROJECT,
        "location": REGION,
        "jobId": jid,
    },
    "configuration": config,
    "status": {"state": "DONE"},
}

assert r.clasificar_job(
    job, jid, config
)["state"] == "SUCCEEDED"

aprobar("JOB_TERMINAL_IDENTIFICADO")


activo = deepcopy(job)

activo["status"]["state"] = "RUNNING"

assert r.clasificar_job(
    activo, jid, config
)["terminal"] is False

aprobar("JOB_ACTIVO_NO_TERMINAL")


alterado = deepcopy(job)

alterado["jobReference"]["location"] = "otra-region"

try:

    r.clasificar_job(
        alterado, jid, config
    )

except ValueError:

    aprobar("JOB_AJENO_RECHAZADO")

else:

    raise AssertionError("Job ajeno aceptado")


# Pruebas nuevas de renovacion.
# No se emiten tokens ni se consultan servicios.

sesion = Mock()

cred = Mock()

cred.service_account_email = ACCOUNT

cred.valid = True

cred.expiry = (
    datetime.now(timezone.utc)
    + timedelta(seconds=600)
)

sesion._credenciales = cred

resultado = SesionHistorica.renovar_credenciales(
    sesion
)

assert resultado["renewed"] is False

cred.refresh.assert_not_called()

aprobar("CREDENCIAL_VIGENTE_NO_RENOVADA")


cred.expiry = (
    datetime.now(timezone.utc)
    + timedelta(seconds=30)
)

def renovar(request):

    cred.expiry = (
        datetime.now(timezone.utc)
        + timedelta(seconds=900)
    )

cred.refresh.side_effect = renovar

with patch(
    "google.auth.transport.requests.Request"
):

    resultado = SesionHistorica.renovar_credenciales(
        sesion
    )

assert resultado["renewed"] is True

cred.refresh.assert_called_once()

aprobar("RENOVACION_CONTROLADA_SIMULADA")


cred.expiry = datetime.now(timezone.utc)

cred.refresh.side_effect = RuntimeError(
    "RENOVACION_FALLIDA"
)

with patch(
    "google.auth.transport.requests.Request"
):

    try:

        SesionHistorica.renovar_credenciales(
            sesion
        )

    except RuntimeError:

        aprobar("FALLO_RENOVACION_PROPAGADO")

    else:

        raise AssertionError("Fallo ocultado")


cred.service_account_email = "otra-identidad"

try:

    SesionHistorica.renovar_credenciales(
        sesion
    )

except ValueError:

    aprobar("IDENTIDAD_RENOVACION_AJENA_BLOQUEADA")

else:

    raise AssertionError("Identidad incompatible")


assert len(controles) == 17

print("CONTROLES_NUEVOS: 17/17")
print("RENOVACION_REAL_EJECUTADA: False")
print("RECUPERACION_CLOUD_EJECUTADA: False")
print("RESERVA_ELIMINADA: False")
print("QUALITY_RATIFICADO: False")
print("RECUPERACION_SUPERVISADA_552_OK")
