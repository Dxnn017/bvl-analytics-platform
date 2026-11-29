"""Inventario candidato de jobs remotos e hijos.

Solo lectura de metadatos.
No presenta consultas, cargas ni cancelaciones.
No autoriza liberacion de reserva.
"""

import re

from datetime import datetime, timezone

from control_ejecucion_historica import (
    PROJECT,
    REGION,
    ACCOUNT,
    digest,
    require,
    billing_total,
    job_id,
)


def entero(valor):

    require(
        type(valor) in (int, str)
        and re.fullmatch(
            r"[0-9]+",
            str(valor),
        ) is not None,
        "Entero remoto incompatible",
    )

    return int(valor)


def identidad_job(raw):

    ref = raw["jobReference"]

    require(
        ref["projectId"] == PROJECT
        and ref["location"] == REGION
        and isinstance(ref["jobId"], str)
        and bool(ref["jobId"]),
        "Identidad de job incompatible",
    )

    return ref["jobId"]


def normalizar_job(raw):

    jid = identidad_job(raw)

    estado = raw["status"]["state"]

    require(
        estado in ("PENDING", "RUNNING", "DONE"),
        "Estado remoto desconocido",
    )

    config = raw["configuration"]

    stats = raw["statistics"]

    clases = set(config) & {
        "load", "query", "copy", "extract"
    }

    require(
        len(clases) == 1,
        "Tipo de job ambiguo",
    )

    tipo = next(iter(clases))

    require(
        tipo in ("load", "query"),
        "Tipo de job no autorizado",
    )

    cantidad_hijos = entero(
        stats.get("numChildJobs", "0")
    )

    parent = stats.get("parentJobId")

    if parent is not None:

        require(
            isinstance(parent, str)
            and bool(parent),
            "Identidad de padre invalida",
        )

    if tipo == "load":

        clase = "LOAD"

        facturados = 0

        require(
            cantidad_hijos == 0,
            "Carga con hijos incompatible",
        )

    else:

        query = stats.get("query", {})

        es_script = (
            query.get("statementType") == "SCRIPT"
            or cantidad_hijos > 0
        )

        clase = (
            "SCRIPT" if es_script else "QUERY"
        )

        valor = query.get("totalBytesBilled")

        if valor is None:

            valor = stats.get("totalBytesBilled")

        facturados = (
            entero(valor)
            if valor is not None
            else None
        )

    require(
        raw.get("user_email", raw.get("userEmail"))
        == ACCOUNT,
        "Identidad ejecutora no acreditada",
    )

    return {
        "id": jid,
        "parent": parent,
        "kind": clase,
        "done": estado == "DONE",
        "bytes_billed": facturados,
        "child_count": cantidad_hijos,
    }


def conciliar_inventario(
    registros,
    expected_ids,
    journal_ids,
    *,
    independent_listing_complete,
):

    ids = [r["id"] for r in registros]

    require(
        len(ids) == len(set(ids)),
        "Jobs duplicados",
    )

    expected_ids = set(expected_ids)

    journal_ids = set(journal_ids)

    principales = {
        r["id"]
        for r in registros
        if r["parent"] is None
    }

    faltantes = sorted(
        journal_ids - principales
    )

    no_previstos = sorted(
        principales - expected_ids
    )

    sin_journal = sorted(
        principales - journal_ids
    )

    esperados_no_observados = sorted(
        expected_ids - principales
    )

    resultado = {
        "schema_version":
            "BVL-BQ-INDEPENDENT-JOB-INVENTORY-CANDIDATE-v1",
        "status": "STOP_RETAIN_LOCK_REVIEW",
        "missing_journal_jobs": faltantes,
        "unexpected_parent_jobs": no_previstos,
        "remote_jobs_without_journal": sin_journal,
        "expected_jobs_not_observed":
            esperados_no_observados,
        "observed_jobs": len(registros),
        "listing_complete_declared":
            independent_listing_complete is True,
        "all_observed_jobs_terminal":
            bool(registros)
            and all(
                r["done"] is True
                for r in registros
            ),
        "billing_reconciled": False,
        "nested_script_billing_supported": False,
        "bytes_billed": None,
        "independent_job_inventory_verified": False,
        "all_jobs_reconciled": False,
        "automatic_retry": False,
        "automatic_release": False,
        "release_authorized": False,
        "execution_authorized": False,
    }

    if (
        independent_listing_complete is not True
        or not registros
        or faltantes
        or esperados_no_observados
        or no_previstos
        or sin_journal
    ):

        return resultado

    try:

        total = billing_total(registros)

    except (
        ValueError,
        KeyError,
        TypeError,
    ):

        return resultado

    resultado["billing_reconciled"] = True

    resultado["bytes_billed"] = total

    # Facturacion correcta no demuestra que
    # la ejecucion historica haya finalizado.
    # Se requiere evidencia independiente adicional.

    return resultado


def identificadores_previstos(
    scope,
    operaciones,
):

    require(
        bool(operaciones)
        and len(operaciones)
        == len(set(operaciones)),
        "Operaciones previstas incompatibles",
    )

    return {
        job_id(scope, operacion)
        for operacion in operaciones
    }


class InventarioRemoto:

    """Lector candidato basado en jobs.list y jobs.get."""

    def __init__(
        self,
        cliente,
        sesion,
    ):

        self._cliente = cliente

        self._sesion = sesion

    def _prevalidar(self):

        self._sesion.revalidar()

        self._sesion.renovar_credenciales()

    def _listar(
        self,
        *,
        inicio,
        fin,
        parent=None,
    ):

        self._prevalidar()

        parametros = {
            "all_users": True,
            "min_creation_time": inicio,
            "max_creation_time": fin,
            "page_size": 100,
            "retry": None,
            "timeout": 60,
        }

        if parent is not None:

            parametros.pop("all_users")

            parametros["parent_job"] = parent

        iterator = self._cliente.list_jobs(
            **parametros
        )

        resultado = []

        vistos = set()

        # Consumir todas las paginas.
        # No declarar completo un listado truncado.
        for pagina in iterator.pages:

            self._sesion.revalidar()

            for job in pagina:

                raw = metadatos_job(job)

                ref = raw["jobReference"]

                clave = (
                    ref["projectId"],
                    ref["location"],
                    ref["jobId"],
                )

                require(
                    clave not in vistos,
                    "Job duplicado entre paginas",
                )

                vistos.add(clave)

                resultado.append(raw)

                require(
                    len(resultado) <= 10000,
                    "Limite documental excedido",
                )

        self._sesion.revalidar()

        return resultado

    def _obtener(self, jid):

        self._prevalidar()

        job = self._cliente.get_job(
            jid,
            project=PROJECT,
            location=REGION,
            retry=None,
            timeout=60,
        )

        raw = metadatos_job(job)

        require(
            identidad_job(raw) == jid,
            "Job recuperado distinto",
        )

        self._sesion.revalidar()

        return raw

    def observar(
        self,
        *,
        inicio,
        fin,
        expected_ids,
        journal_ids,
    ):

        require(
            inicio.tzinfo is not None
            and fin.tzinfo is not None
            and inicio < fin
            <= datetime.now(timezone.utc),
            "Ventana de inventario incompatible",
        )

        expected_ids = set(expected_ids)

        journal_ids = set(journal_ids)

        self._sesion.verificar_reserva(
            self._sesion.token
        )

        listado = self._listar(
            inicio=inicio,
            fin=fin,
        )

        seleccion = {}

        candidatos = set(expected_ids) | journal_ids

        otros_jobs_cuenta = []

        for raw in listado:

            ref = raw["jobReference"]

            if (
                ref["projectId"] != PROJECT
                or ref["location"] != REGION
            ):

                continue

            jid = ref["jobId"]

            propietario = raw.get(
                "user_email",
                raw.get("userEmail"),
            )

            # Seleccionar IDs conocidos o jobs
            # atribuibles a la cuenta operativa.
            if jid in candidatos:

                seleccion[jid] = self._obtener(jid)

            elif propietario == ACCOUNT:

                otros_jobs_cuenta.append(jid)

        # Los trabajos desconocidos de la misma cuenta
        # requieren atribucion independiente.
        # No se asume que pertenecen al intento.
        hijos = {}

        pendientes = list(seleccion.items())

        visitados = set()

        while pendientes:

            jid, raw = pendientes.pop(0)

            require(
                jid not in visitados,
                "Ciclo o duplicado en jerarquia",
            )

            visitados.add(jid)

            require(
                len(visitados) <= 10000,
                "Limite de inventario excedido",
            )

            n = entero(
                raw["statistics"].get(
                    "numChildJobs",
                    "0",
                )
            )

            tipo = (
                raw["statistics"]
                .get("query", {})
                .get("statementType")
            )

            if n == 0 and tipo != "SCRIPT":

                continue

            listado_hijos = self._listar(
                inicio=inicio,
                fin=fin,
                parent=jid,
            )

            require(
                len(listado_hijos) == n,
                "Inventario de hijos incompleto",
            )

            for hijo in listado_hijos:

                hid = identidad_job(hijo)

                require(
                    hid not in hijos
                    and hid not in seleccion,
                    "Hijo duplicado",
                )

                completo = self._obtener(hid)

                require(
                    completo["statistics"].get(
                        "parentJobId"
                    ) == jid,
                    "Hijo de otro padre",
                )

                hijos[hid] = completo

                pendientes.append(
                    (hid, completo)
                )

        observados = {
            **seleccion,
            **hijos,
        }

        otros_jobs_cuenta = sorted(
            set(otros_jobs_cuenta)
            - set(hijos)
        )

        registros = [
            normalizar_job(raw)
            for raw in observados.values()
        ]

        self._sesion.verificar_reserva(
            self._sesion.token
        )

        informe = conciliar_inventario(
            registros,
            expected_ids,
            journal_ids,
            independent_listing_complete=(
                not otros_jobs_cuenta
            ),
        )

        informe.update({
            "project": PROJECT,
            "region": REGION,
            "window_start": inicio.isoformat(),
            "window_end": fin.isoformat(),
            "scope_sha256":
                self._sesion.contexto["scope_sha256"],
            "unattributed_account_jobs":
                sorted(otros_jobs_cuenta),
            "records": registros,
            "remote_job_metadata_sha256":
                digest(observados),
            "remote_job_metadata":
                observados,
            "observed_job_errors": {
                jid: raw.get("status", {}).get(
                    "errorResult"
                )
                for jid, raw in observados.items()
                if raw.get("status", {}).get(
                    "errorResult"
                ) is not None
            },
            "remote_listing_completed": True,
            "release_authorized": False,
        })

        return informe


def ejecutar_productivo(*args, **kwargs):

    raise PermissionError(
        "INVENTARIO_OPERATIVO_NO_RATIFICADO"
    )


def metadatos_job(job):
    from copy import deepcopy

    raw = deepcopy(job.to_api_repr())

    propiedades = getattr(job, "_properties", {})

    if isinstance(propiedades, dict):
        for campo, valor in propiedades.items():
            if campo not in raw:
                raw[campo] = deepcopy(valor)

    require(
        isinstance(raw.get("jobReference"), dict),
        "Referencia remota ausente",
    )

    return raw
