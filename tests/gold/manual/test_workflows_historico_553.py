"""Pruebas nuevas de compatibilidad contractual local."""

import json
import sys
import tempfile
import subprocess

from copy import deepcopy
from pathlib import Path

import interfaz_workflows_historica as m

from control_ejecucion_historica import digest


repo = Path.cwd()

lab = Path.home() / "VALIDACION_FASE8_551"

evidencia = (
    lab
    / "plan_google_sql_553_srl5ck_9"
    / "plan_validacion_google_sql.json"
)

documento = json.loads(
    evidencia.read_bytes()
)

assert documento["report_sha256"] == (
    digest(documento["report"])
)

contexto = m.extraer_contexto(
    documento["report"]
)

raiz = Path(tempfile.mkdtemp(
    prefix="workflows_historico_553_",
    dir=lab,
))

controles = []


def aprobar(nombre):

    controles.append(nombre)

    print(nombre, "PASS")


def rechazar(nombre, fn):

    try:

        fn()

    except (
        ValueError,
        PermissionError,
        FileExistsError,
    ):

        aprobar(nombre)

    else:

        raise AssertionError(nombre)


def guardar(nombre, informe):

    ruta = raiz / nombre

    ruta.write_text(json.dumps({
        "report": informe,
        "report_sha256": digest(informe),
    }))

    return ruta


contrato = m.cargar_contrato(repo)

aprobar("CONTRATO_WORKFLOWS_INTEGRIDAD")


salida = m.adaptar(
    repo,
    contexto,
    evidencia,
)

assert salida["workflow_action"] == (
    "WAIT_QUALITY_AUTHORIZATION"
)

aprobar("PLAN_SQL_REAL_LOCAL_ADAPTADO")


assert salida["context"] == contexto

aprobar("CONTEXTO_HISTORICO_PRESERVADO")


for estado, accion in (
    contrato["state_actions"].items()
):

    informe = {
        **contexto,
        "status": estado,
        "execution_authorized": False,
        "publication_authorized": False,
    }

    ruta = guardar(
        estado + ".json",
        informe,
    )

    salida_estado = m.adaptar(
        repo,
        contexto,
        ruta,
    )

    assert salida_estado["workflow_action"] == accion

    assert salida_estado[
        "execution_authorized"
    ] is False

aprobar("MAPEO_ESTADOS_7_DE_7")


desconocido = guardar(
    "desconocido.json",
    {
        **contexto,
        "status": "UNEXPECTED_REMOTE_STATUS",
    },
)

assert m.adaptar(
    repo,
    contexto,
    desconocido,
)["workflow_action"] == (
    "STOP_RETAIN_LOCK_REVIEW"
)

aprobar("ESTADO_DESCONOCIDO_BLOQUEADO")


rechazar(
    "ATTEMPT_AJENO_RECHAZADO",
    lambda: m.adaptar(
        repo,
        {
            **contexto,
            "attempt_id": "otro_intento",
        },
        evidencia,
    ),
)


alterado = deepcopy(documento)

alterado["report"]["historical_rows"] = 1

ruta_alterada = raiz / "alterado.json"

ruta_alterada.write_text(
    json.dumps(alterado)
)

rechazar(
    "EVIDENCIA_ALTERADA_RECHAZADA",
    lambda: m.adaptar(
        repo,
        contexto,
        ruta_alterada,
    ),
)


autorizado = guardar(
    "autorizacion_incompatible.json",
    {
        **contexto,
        "status": "WAITING_LOAD",
        "execution_authorized": True,
    },
)

rechazar(
    "AUTORIZACION_INYECTADA_RECHAZADA",
    lambda: m.adaptar(
        repo,
        contexto,
        autorizado,
    ),
)


context_path = raiz / "contexto.json"

context_path.write_text(
    json.dumps(contexto)
)

destino = raiz / "salida_workflows.json"

cli = (
    repo
    / "src/gold/bigquery/historico"
    / "interfaz_workflows_historica.py"
)

resultado = subprocess.run(
    [
        sys.executable,
        str(cli),
        "--repo",
        str(repo),
        "--context",
        str(context_path),
        "--evidence",
        str(evidencia),
        "--output",
        str(destino),
    ],
    capture_output=True,
    text=True,
)

assert resultado.returncode == 0, resultado.stderr

respuesta = json.loads(
    resultado.stdout
)

assert respuesta["workflow_action"] == (
    "WAIT_QUALITY_AUTHORIZATION"
)

aprobar("CLI_WORKFLOWS_LOCAL_EJECUTABLE")


assert respuesta["output_ref"]["sha256"] == (
    m.sha(destino.read_bytes())
)

persistido = json.loads(
    destino.read_bytes()
)

assert persistido["report_sha256"] == (
    digest(persistido["report"])
)

aprobar("SALIDA_PERSISTENTE_VERIFICABLE")


rechazar(
    "SOBRESCRITURA_BLOQUEADA",
    lambda: m.persistir(
        destino,
        salida,
    ),
)


assert respuesta["automatic_retries"] == 0

for campo in (
    "automatic_submission",
    "automatic_release",
    "execution_authorized",
    "publication_authorized",
    "release_authorized",
    "historical_initialization_verified",
):

    assert respuesta[campo] is False

aprobar("GUARDAS_WORKFLOWS_CONSERVADAS")


assert len(controles) == 12

print("DIRECTORIO_EVIDENCIA:", raiz)
print("CONTROLES_WORKFLOWS: 12/12")
print("WORKFLOWS_CLOUD_EJECUTADO: False")
print("BIGQUERY_EJECUTADO: False")
print("JOBS_PRESENTADOS: 0")
print("WORKFLOWS_HISTORICO_553_OK")
