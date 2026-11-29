"""Pruebas nuevas de semantica RECOVERY.

Sin firmas sinteticas ni operaciones cloud.
"""

from pathlib import Path

from datetime import datetime, timezone
from copy import deepcopy

import autorizacion_recuperacion_independiente as r

from control_ejecucion_historica import (
    PROJECT,
    REGION,
    ACCOUNT,
    digest,
)

from puente_transferencia_reserva import LOCK


def test_controles_553(monkeypatch):
    repo = Path.cwd()

    now = datetime(
        2026, 11, 28, 23, 0,
        tzinfo=timezone.utc,
    )

    controles = []


    def aprobar(nombre):

        controles.append(nombre)

        print(nombre, "PASS")


    def rechazar(nombre, funcion):

        try:

            funcion()

        except (ValueError, PermissionError):

            aprobar(nombre)

        else:

            raise AssertionError(nombre)


    contrato = r.cargar_contrato(repo)

    assert contrato["purpose"] == "RECOVERY_READ_ONLY"

    aprobar("CONTRATO_RECOVERY_INTEGRIDAD")


    staging = {
        "not_before_utc": "2026-11-28T19:00:00Z",
        "expires_at_utc": "2026-11-28T20:00:00Z",
    }

    politica = {
        "not_before_utc": "2026-11-28T18:30:00Z",
        "expires_at_utc": "2026-11-28T19:45:00Z",
    }

    instante = r.instante_historico(
        staging,
        politica,
        now,
    )

    assert instante.isoformat() == (
        "2026-11-28T19:00:00+00:00"
    )

    aprobar("STAGING_VENCIDO_INTERVALO_HISTORICO_VALIDO")


    rechazar(
        "DOCUMENTOS_SIN_VIGENCIA_COMUN",
        lambda: r.instante_historico(
            staging,
            {
                "not_before_utc": "2026-11-28T21:00:00Z",
                "expires_at_utc": "2026-11-28T22:00:00Z",
            },
            now,
        ),
    )


    rechazar(
        "INTERVALO_INVERTIDO_BLOQUEADO",
        lambda: r.intervalo({
            "not_before_utc": "2026-11-28T22:00:00Z",
            "expires_at_utc": "2026-11-28T21:00:00Z",
        }),
    )


    original = {
        "project": PROJECT,
        "region": REGION,
        "service_account": ACCOUNT,
        "executor_commit": "a" * 40,
        "batch_id": "batch_553",
        "run_id": "run_553",
        "attempt_id": "attempt_553",
        "snapshot_sha256": "b" * 64,
    }

    token = {
        "uri": LOCK,
        "generation": "12345",
        "sha256": "c" * 64,
    }


    def scope(t=token):

        return r.construir_scope(
            repo,
            original,
            "d" * 40,
            b"staging fixture",
            b"policy fixture",
            t,
            "e" * 64,
            "f" * 64,
        )


    esperado = scope()

    assert esperado["original_quality_ratification_sha256"] == "f" * 64
    assert esperado["attempt_id"] == (
        original["attempt_id"]
    )

    assert esperado["original_execution_scope_sha256"] == (
        digest(original)
    )

    assert esperado["original_executor_commit"] != (
        esperado["recovery_executor_commit"]
    )

    aprobar("INTENTO_ORIGINAL_Y_COMMITS_VINCULADOS")


    rechazar(
        "GENERACION_INVALIDA_BLOQUEADA",
        lambda: scope({
            **token,
            "generation": "0",
        }),
    )


    documento = {
        "schema_version": r.SCHEMA,
        "purpose": r.PURPOSE,
        "scope": esperado,
        "not_before_utc": "2026-11-28T22:30:00Z",
        "expires_at_utc": "2026-11-28T23:30:00Z",
    }

    r.validar_documento_recovery(
        documento,
        esperado,
        now,
    )

    aprobar("RECOVERY_VIGENTE_SEMANTICA_VALIDA")


    rechazar(
        "RECOVERY_VENCIDO_BLOQUEADO",
        lambda: r.validar_documento_recovery(
            {
                **documento,
                "expires_at_utc":
                    "2026-11-28T23:00:00Z",
            },
            esperado,
            now,
        ),
    )


    rechazar(
        "RECOVERY_PREMATURO_BLOQUEADO",
        lambda: r.validar_documento_recovery(
            {
                **documento,
                "not_before_utc":
                    "2026-11-28T23:10:00Z",
            },
            esperado,
            now,
        ),
    )


    for campo, valor in (
        ("attempt_id", "otro_intento"),
        ("lock_generation", "12346"),
        ("journal_inventory_sha256", "f" * 64),
        ("recovery_executor_commit", "f" * 40),
    ):

        alterado = deepcopy(documento)

        alterado["scope"][campo] = valor

        rechazar(
            "ALTERACION_" + campo.upper(),
            lambda: r.validar_documento_recovery(
                alterado,
                esperado,
                now,
            ),
        )


    rechazar(
        "PROPOSITO_STAGING_RECHAZADO",
        lambda: r.validar_documento_recovery(
            {
                **documento,
                "purpose": "STAGING",
            },
            esperado,
            now,
        ),
    )


    rechazar(
        "JSON_DUPLICADO_BLOQUEADO",
        lambda: r.leer(
            b'{"purpose":"RECOVERY","purpose":"STAGING"}'
        ),
    )


    from ratificacion_quality_externa import commit_limpio
    # Aislar únicamente la precondición Git en esta prueba negativa.
    import ratificacion_quality_externa as rat_fixture
    commit_fixture = __import__("subprocess").check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    monkeypatch.setattr(rat_fixture, "commit_limpio", lambda repo: commit_fixture)
    rechazar(
        "CLAVE_QUALITY_NO_ACREDITADA_BLOQUEADA",
        lambda: r.verificar_autorizacion(
            repo,
            snapshot={},
            recovery_commit=r.quality.alcance_politica(
                __import__("subprocess").check_output(["git", "rev-parse", "HEAD"], text=True).strip()
            )["executor_commit"],
            raw_staging=b"",
            firma_staging=b"",
            raw_policy=b"",
            firma_policy=b"",
            raw_ratification=b"",
            firma_ratification=b"",
            raw_recovery=b"",
            firma_recovery=b"",
            pem_quality=b"",
            token=token,
            journal_inventory_sha256="e" * 64,
        ),
    )


    assert len(controles) == 16

    print("CONTROLES_RECOVERY_AUTH: 16/16")
    print("FIRMA_QUALITY_REAL_VERIFICADA: False")
    print("DOCUMENTOS_FIRMADOS: False")
    print("RECOVERY_CONTRACT_RATIFIED: False")
    print("CLOUD_EJECUTADO: False")
    print("AUTORIZACION_RECOVERY_553_OK")
