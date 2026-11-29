"""Controles nuevos exclusivos de la sesion RECOVERY."""

import tempfile

from pathlib import Path

from unittest.mock import Mock, patch

from control_ejecucion_historica import (
    PROJECT,
    REGION,
    ACCOUNT,
)

from puente_transferencia_reserva import (
    LOCK,
    canon,
)

import sesion_recuperacion_independiente as r


def test_controles_553(tmp_path, monkeypatch):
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


    monkeypatch.setattr(r, "commit_operativo", lambda repo: "d" * 40)
    monkeypatch.setattr(r, "cargar_materializacion", lambda directorio: (tmp_path, {}, []))
    with patch("google.auth.default") as adc:
        rechazar(
            "SESION_DOCUMENTOS_INCOMPLETOS_BLOQUEADA",
            lambda: r.SesionRecuperacion(
                repo=Path.cwd(),
                directorio=tmp_path,
                run_id="run_553",
                attempt_id="attempt_553",
                documentos={},
            ),
        )
        adc.assert_not_called()


    with tempfile.TemporaryDirectory() as tmp:

        journal = Path(tmp).resolve()

        reserva = journal / "reserva.json"

        reserva.write_bytes(b"fixture reserva")

        jid = "bvl_hist_" + "a" * 64

        marcador = journal / (
            jid + ".intent.json"
        )

        marcador.write_bytes(b"fixture intent")

        inv = r.inventario_journal(journal)

        assert len(inv["files"]) == 2

        assert inv == r.inventario_journal(journal)

        aprobar("INVENTARIO_JOURNAL_DETERMINISTA")

        salida = journal / (
            "recuperacion_cloud_"
            + "b" * 64
            + ".json"
        )

        salida.write_bytes(b"fixture salida")

        assert inv == r.inventario_journal(journal)

        aprobar("EVIDENCIA_NUEVA_NO_ALTERA_INVENTARIO_ORIGINAL")

        marcador.write_bytes(b"fixture alterado")

        assert inv != r.inventario_journal(journal)

        aprobar("ALTERACION_JOURNAL_DETECTADA")

        enlace = journal / "enlace.json"

        enlace.symlink_to(reserva)

        rechazar(
            "JOURNAL_SIMBOLICO_BLOQUEADO",
            lambda: r.inventario_journal(journal),
        )

        enlace.unlink()

        sesion = Mock()

        sesion.journal = journal

        cliente = Mock()

        lector = r.LectorJobs(
            cliente,
            sesion,
        )

        lector.get_job(
            jid,
            project=PROJECT,
            location=REGION,
        )

        cliente.get_job.assert_called_once_with(
            jid,
            project=PROJECT,
            location=REGION,
            retry=None,
            timeout=60,
        )

        aprobar("LECTOR_JOB_EXISTENTE")

        rechazar(
            "JOB_NO_REGISTRADO_BLOQUEADO",
            lambda: lector.get_job(
                "bvl_hist_" + "c" * 64,
                project=PROJECT,
                location=REGION,
            ),
        )

        rechazar(
            "PROYECTO_AJENO_BLOQUEADO",
            lambda: lector.get_job(
                jid,
                project="otro-proyecto",
                location=REGION,
            ),
        )

        rechazar(
            "REINTENTO_SDK_EXPLICITO_BLOQUEADO",
            lambda: lector.get_job(
                jid,
                project=PROJECT,
                location=REGION,
                retry=True,
            ),
        )

        assert not hasattr(
            lector,
            "load_table_from_uri",
        )

        assert not hasattr(
            lector,
            "query",
        )

        assert not hasattr(
            lector,
            "cancel_job",
        )

        aprobar("LECTOR_SIN_METODOS_MUTACION")

        assert cliente.get_job.call_count == 1


    scope = {
        "batch_id": "batch_553",
        "run_id": "run_553",
        "attempt_id": "attempt_553",
        "gold_version": "v01-gold-test",
    }

    cuerpo = canon({
        "batch_id": scope["batch_id"],
        "run_id": scope["run_id"],
        "attempt_id": scope["attempt_id"],
        "version": scope["gold_version"],
        "service_account": ACCOUNT,
    })

    token = {
        "uri": LOCK,
        "generation": "12345",
        "sha256": r.sha(cuerpo),
    }

    r.verificar_cuerpo_reserva(
        scope,
        token,
        cuerpo,
    )

    aprobar("PROPIETARIO_RESERVA_VINCULADO")

    rechazar(
        "RESERVA_AJENA_BLOQUEADA",
        lambda: r.verificar_cuerpo_reserva(
            scope,
            token,
            b"reserva ajena",
        ),
    )

    rechazar(
        "LIBERACION_DESDE_RECOVERY_BLOQUEADA",
        lambda: r.SesionRecuperacion.liberar_reserva(
            None
        ),
    )

    assert len(controles) == 13

    print("CONTROLES_SESION_RECOVERY: 13/13")
    print("CREDENCIALES_REALES_OBTENIDAS: False")
    print("RECUPERACION_CLOUD_EJECUTADA: False")
    print("JOBS_PRESENTADOS: 0")
    print("RESERVA_ELIMINADA: False")
    print("SESION_RECOVERY_553_OK")
