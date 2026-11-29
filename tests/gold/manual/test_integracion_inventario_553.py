"""Pruebas nuevas de vinculacion y persistencia.

Sin autenticacion real, firmas ni servicios cloud.
"""

import tempfile

from copy import deepcopy

from datetime import datetime, timezone

from pathlib import Path

from unittest.mock import Mock

import integracion_inventario_recovery as m

from control_ejecucion_historica import (
    PROJECT,
    REGION,
    ACCOUNT,
    digest,
)

from sesion_recuperacion_independiente import (
    inventario_journal,
)

from puente_transferencia_reserva import LOCK


def test_controles_553():
    controles = []


    def aprobar(nombre):

        controles.append(nombre)

        print(nombre, "PASS")


    def rechazar(nombre, fn):

        try:

            fn()

        except (ValueError, PermissionError, FileExistsError):

            aprobar(nombre)

        else:

            raise AssertionError(nombre)


    scope = {
        "project": PROJECT,
        "region": REGION,
        "service_account": ACCOUNT,
        "batch_id": "batch_553",
        "run_id": "run_553",
        "attempt_id": "attempt_553",
    }

    token = {
        "uri": LOCK,
        "generation": "12345",
        "sha256": "a" * 64,
    }

    ids = m.ids_minimos(scope)

    assert len(ids) == 4

    alcance = m.construir_alcance(
        scope,
        "b" * 64,
        "c" * 64,
        token,
        ids,
        "2026-11-28T18:00:00Z",
        "2026-11-28T22:00:00Z",
    )

    assert alcance["original_scope_sha256"] == (
        digest(scope)
    )

    assert alcance["expected_job_ids"] == sorted(ids)

    aprobar("ALCANCE_INVENTARIO_VINCULADO")


    now = datetime(
        2026, 11, 28, 23, 0,
        tzinfo=timezone.utc,
    )

    documento = {
        "schema_version": m.SCHEMA,
        "purpose": m.PURPOSE,
        "scope": alcance,
        "not_before_utc": "2026-11-28T22:30:00Z",
        "expires_at_utc": "2026-11-28T23:30:00Z",
    }

    m.validar_documento(
        documento,
        alcance,
        now,
    )

    aprobar("AUTORIZACION_INVENTARIO_SEMANTICA_VALIDA")


    for campo, valor in (
        ("window_start_utc", "2026-11-28T19:00:00Z"),
        ("attempt_id", "otro_intento"),
        ("expected_job_ids", []),
        ("lock_generation", "99999"),
    ):

        otro = deepcopy(documento)

        otro["scope"][campo] = valor

        rechazar(
            "ALTERACION_" + campo.upper(),
            lambda: m.validar_documento(
                otro,
                alcance,
                now,
            ),
        )


    m.evaluar_plan(
        scope,
        ids,
        set(),
    )

    aprobar("PLAN_MINIMO_VINCULADO")


    rechazar(
        "PLAN_MINIMO_INCOMPLETO",
        lambda: m.evaluar_plan(
            scope,
            set(),
            set(),
        ),
    )


    rechazar(
        "JOURNAL_FUERA_PLAN_BLOQUEADO",
        lambda: m.evaluar_plan(
            scope,
            ids,
            {"job_no_previsto"},
        ),
    )


    sesion = Mock()
    cliente = Mock()

    rechazar(
        "AUDITOR_NO_VINCULADO_BLOQUEADO",
        lambda: m.integrar_inventario(
            sesion,
            cliente,
            raw_authorization=b"",
            signature=b"",
            pem_quality=b"",
        ),
    )

    assert not cliente.mock_calls
    sesion.revalidar.assert_called_once_with()
    assert sesion.mock_calls == [__import__("unittest.mock", fromlist=["call"]).call.revalidar()]


    with tempfile.TemporaryDirectory() as tmp:

        journal = Path(tmp).resolve()

        (journal / "reserva.json").write_bytes(
            b"reserva sintetica"
        )

        original = inventario_journal(
            journal
        )

        evidencia = {
            "scope": alcance,
            "status": "STOP_RETAIN_LOCK_REVIEW",
            "independent_job_inventory_verified": False,
            "automatic_release": False,
            "release_authorized": False,
            "execution_authorized": False,
        }

        resultado = m.persistir(
            journal,
            evidencia,
        )

        ref = resultado["evidence_refs"][0]

        ruta = Path(ref["path"])

        assert ref["sha256"] == m.sha(
            ruta.read_bytes()
        )

        assert ref["size_bytes"] == (
            ruta.stat().st_size
        )

        aprobar("EVIDENCIA_PERSISTENTE_VERIFICABLE")


        assert inventario_journal(journal) == original

        aprobar("INVENTARIO_ORIGINAL_PRESERVADO")


        rechazar(
            "EVIDENCIA_NO_SOBRESCRIBIBLE",
            lambda: m.persistir(
                journal,
                evidencia,
            ),
        )


        rechazar(
            "LIBERACION_INCOMPATIBLE_BLOQUEADA",
            lambda: m.persistir(
                journal,
                {
                    **evidencia,
                    "release_authorized": True,
                },
            ),
        )


    assert len(controles) == 14

    print("CONTROLES_INTEGRACION_INVENTARIO: 14/14")
    print("FIRMAS_QUALITY_VERIFICADAS: False")
    print("IDENTIDAD_AUDITORA_AUTENTICADA: False")
    print("INVENTARIO_CLOUD_REAL: False")
    print("RESERVA_ELIMINADA: False")
    print("INTEGRACION_INVENTARIO_553_OK")
