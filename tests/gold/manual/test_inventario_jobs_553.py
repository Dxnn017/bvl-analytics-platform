"""Pruebas nuevas de inventario independiente.
No utiliza clientes cloud reales.
"""

from copy import deepcopy

from datetime import datetime, timezone

from unittest.mock import Mock

import inventario_independiente_jobs as m

from control_ejecucion_historica import (
    ACCOUNT,
    PROJECT,
    REGION,
)


def test_controles_553():
    controles = []


    def aprobar(nombre):

        controles.append(nombre)

        print(nombre, "PASS")


    def rechazar(nombre, fn):

        try:

            fn()

        except ValueError:

            aprobar(nombre)

        else:

            raise AssertionError(nombre)


    def consulta(
        jid,
        *,
        parent=None,
        children=0,
        script=False,
        billed=1000,
        estado="DONE",
    ):

        estadisticas = {
            "numChildJobs": str(children),
            "query": {
                "statementType":
                    "SCRIPT" if script else "SELECT",
                "totalBytesBilled": str(billed),
            },
        }

        if parent is not None:

            estadisticas["parentJobId"] = parent

        return {
            "jobReference": {
                "projectId": PROJECT,
                "location": REGION,
                "jobId": jid,
            },
            "userEmail": ACCOUNT,
            "configuration": {
                "query": {
                    "useLegacySql": False,
                },
            },
            "statistics": estadisticas,
            "status": {"state": estado},
        }


    p = consulta(
        "parent",
        script=True,
        children=2,
        billed=3000,
    )

    a = consulta(
        "child_a",
        parent="parent",
        billed=1000,
    )

    b = consulta(
        "child_b",
        parent="parent",
        billed=2000,
    )

    registros = [
        m.normalizar_job(raw)
        for raw in (p, a, b)
    ]

    assert registros[0]["kind"] == "SCRIPT"

    assert registros[1]["parent"] == "parent"

    aprobar("PADRE_E_HIJOS_NORMALIZADOS")


    def conciliar(
        filas=registros,
        expected=("parent",),
        journal=("parent",),
        completo=True,
    ):

        return m.conciliar_inventario(
            filas,
            expected,
            journal,
            independent_listing_complete=completo,
        )


    resultado = conciliar()

    assert resultado["billing_reconciled"] is True

    assert resultado["bytes_billed"] == 3000

    assert resultado["release_authorized"] is False

    aprobar("FACTURACION_HIJOS_SIN_DOBLE_CONTEO")


    assert not conciliar(
        registros[:2]
    )["billing_reconciled"]

    aprobar("HIJO_FALTANTE_BLOQUEADO")


    activo = deepcopy(registros)

    activo[1]["done"] = False

    assert not conciliar(
        activo
    )["billing_reconciled"]

    aprobar("JOB_ACTIVO_BLOQUEADO")


    assert not conciliar(
        completo=False
    )["billing_reconciled"]

    aprobar("LISTADO_INCOMPLETO_BLOQUEADO")


    assert conciliar(
        journal=("parent", "otro")
    )["missing_journal_jobs"] == ["otro"]

    aprobar("JOB_JOURNAL_AUSENTE_DETECTADO")


    assert conciliar(
        journal=()
    )["remote_jobs_without_journal"] == ["parent"]

    aprobar("JOB_REMOTO_SIN_JOURNAL_DETECTADO")


    assert conciliar(
        expected=("otro",)
    )["unexpected_parent_jobs"] == ["parent"]

    aprobar("JOB_FUERA_DEL_PLAN_DETECTADO")


    rechazar(
        "JOBS_DUPLICADOS_BLOQUEADOS",
        lambda: conciliar(
            registros + registros
        ),
    )


    ajeno = deepcopy(a)

    ajeno["userEmail"] = "otra-cuenta"

    rechazar(
        "PROPIETARIO_AJENO_BLOQUEADO",
        lambda: m.normalizar_job(ajeno),
    )


    # Comprobar consumo de todas las paginas,
    # listado por padre y recuperacion individual.

    cliente = Mock()

    sesion = Mock()

    sesion.contexto = {
        "scope_sha256": "a" * 64
    }

    sesion.token = {
        "generation": "1"
    }


    def job(raw):

        resultado = Mock()

        resultado.to_api_repr.return_value = raw

        return resultado


    def listar(**kwargs):

        iterator = Mock()

        if kwargs.get("parent_job") == "parent":

            iterator.pages = [
                [job(a)],
                [job(b)],
            ]

        else:

            iterator.pages = [
                [job(p)],
                [],
            ]

        return iterator


    cliente.list_jobs.side_effect = listar

    cliente.get_job.side_effect = (
        lambda jid, **kwargs: job({
            "parent": p,
            "child_a": a,
            "child_b": b,
        }[jid])
    )

    lector = m.InventarioRemoto(
        cliente,
        sesion,
    )

    informe = lector.observar(
        inicio=datetime(
            2026, 11, 28, 0, 0,
            tzinfo=timezone.utc,
        ),
        fin=datetime(
            2026, 11, 28, 1, 0,
            tzinfo=timezone.utc,
        ),
        expected_ids={"parent"},
        journal_ids={"parent"},
    )

    assert cliente.list_jobs.call_count == 2

    assert cliente.get_job.call_count == 3

    assert informe["observed_jobs"] == 3

    assert informe["billing_reconciled"] is True

    aprobar("LISTADO_PAGINADO_PADRE_E_HIJOS")


    assert informe["status"] == (
        "STOP_RETAIN_LOCK_REVIEW"
    )

    assert informe["independent_job_inventory_verified"] is False

    assert informe["release_authorized"] is False

    aprobar("INVENTARIO_NO_AUTORIZA_LIBERACION")


    cliente.query.assert_not_called()

    cliente.load_table_from_uri.assert_not_called()

    cliente.cancel_job.assert_not_called()

    aprobar("SOLO_LECTURA_SIN_NUEVOS_JOBS")


    assert len(controles) == 13

    print("CONTROLES_INVENTARIO: 13/13")
    print("INVENTARIO_CLOUD_REAL: False")
    print("JOBS_PRESENTADOS: 0")
    print("RESERVA_ELIMINADA: False")
    print("INVENTARIO_JOBS_553_OK")
