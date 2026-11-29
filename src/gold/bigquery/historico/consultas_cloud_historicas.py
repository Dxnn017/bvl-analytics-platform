"""Consultas historicas supervisadas sobre BigQuery staging.

No autoriza operaciones ni confirma tablas permanentes.
"""

import json
from cargas_historicas_rest import recuperar_carga, verificar_conteo, metadata_job

from pathlib import Path

from google.cloud import bigquery

from google.api_core.exceptions import NotFound

from control_ejecucion_historica import (
    PROJECT,
    REGION,
    PRODUCTS,
    digest,
    require,
    job_id,
    billing_total,
    next_query_cap,
)

from sesion_cloud_historica import (
    escribir_exclusivo,
    sha,
)

from orquestador_historico_local import (
    planificar_staging,
)


CONSULTAS = {
    "calidad": "01_calidad.sql",
    "particiones": "02_particiones.sql",
    "esquema": "03_esquema.sql",
    "indicadores": "04_indicadores.sql",
}


def preparar_consultas(repo, contexto, staging):

    require(
        digest(contexto["scope"])
        == contexto["scope_sha256"]
        == staging["scope_sha256"],
        "Alcance incompatible"
    )

    require(
        set(staging["plans"]) == set(PRODUCTS),
        "Planes incompletos"
    )

    salida = {}

    scope = contexto["scope"]

    for producto in PRODUCTS:

        plan = staging["plans"][producto]

        destino = plan["staging"]

        esperado = (
            PROJECT
            + ".gold_analytics_staging."
            + producto
            + "_hist_"
            + scope["batch_id"]
        )

        require(
            destino == esperado
            and destino in scope["staging"],
            "Tabla staging incompatible"
        )

        tabla = destino.split(".")[-1]

        carpeta = (
            Path(repo)
            / "docs/bigquery/validacion_historica"
            / producto
        )

        salida[producto] = {}

        for tipo, archivo in CONSULTAS.items():

            original = (
                carpeta / archivo
            ).read_text(encoding="utf-8")

            sql = original.replace(
                f"`{PROJECT}.gold_analytics.{producto}`",
                f"`{destino}`",
            )

            sql = sql.replace(
                f"`{PROJECT}.gold_analytics.INFORMATION_SCHEMA.COLUMNS`",
                f"`{PROJECT}.gold_analytics_staging.INFORMATION_SCHEMA.COLUMNS`",
            )

            sql = sql.replace(
                f"table_name = '{producto}'",
                f"table_name = '{tabla}'",
            )

            require(
                sql != original,
                "Consulta no adaptada"
            )

            require(
                f"`{PROJECT}.gold_analytics."
                not in sql,
                "Referencia permanente prohibida"
            )

            sentencias = [
                linea
                for linea in sql.splitlines()
                if linea.strip()
                and not linea.lstrip().startswith("--")
            ]

            cuerpo = "\n".join(sentencias).strip()

            require(
                cuerpo.upper().startswith(
                    ("SELECT", "WITH")
                ),
                "Consulta no admitida"
            )

            require(
                cuerpo.count(";") == 1
                and cuerpo.endswith(";"),
                "Consulta multiple prohibida"
            )

            salida[producto][tipo] = {
                "product": producto,
                "kind": tipo,
                "table": destino,
                "sql": sql,
                "sql_sha256": sha(sql.encode()),
                "job_id": job_id(
                    scope,
                    "query_" + producto + "_" + tipo,
                ),
            }

    return salida


def registro_facturacion(job, raw=None):

    raw = job.to_api_repr() if raw is None else raw

    ref = raw["jobReference"]

    require(
        ref["projectId"] == PROJECT
        and ref["location"] == REGION,
        "Job fuera de alcance"
    )

    require(
        raw["status"]["state"] == "DONE"
        and not raw["status"].get("errorResult")
        and not raw["status"].get("errors"),
        "Job no confirmado"
    )

    estadisticas = raw["statistics"]

    require(
        not estadisticas.get("parentJobId")
        and int(estadisticas.get("numChildJobs", 0)) == 0,
        "Job compuesto no admitido"
    )

    configuracion = raw["configuration"]

    if "load" in configuracion:

        tipo = "LOAD"
        bytes_facturados = 0

    else:

        require(
            "query" in configuracion,
            "Tipo de job incompatible"
        )

        query = estadisticas["query"]

        require(
            query.get("statementType") == "SELECT",
            "Consulta no SELECT"
        )

        require(
            "totalBytesBilled" in query,
            "Facturacion no acreditada"
        )

        tipo = "QUERY"

        bytes_facturados = int(
            query["totalBytesBilled"]
        )

    registro = {
        "id": ref["jobId"],
        "parent": None,
        "kind": tipo,
        "done": True,
        "bytes_billed": bytes_facturados,
        "child_count": 0,
    }

    billing_total([registro])

    return registro


class ConsultasHistoricas:

    def __init__(self, sesion):

        self.sesion = sesion

        sesion.revalidar()

        self.transferencia = json.loads(
            (
                sesion.journal
                / "transferencia_completa.json"
            ).read_bytes()
        )

        inventario = (
            sesion.verificar_transferencia(
                self.transferencia
            )
        )

        self.staging = planificar_staging(
            sesion.contexto,
            sesion.contratos,
            inventario,
        )

        self.planes = preparar_consultas(
            sesion.repo,
            sesion.contexto,
            self.staging,
        )
        if hasattr(sesion, 'planes_reconciliacion'):
            self.planes = sesion.planes_reconciliacion(self.staging)

    def verificar(self):

        if getattr(self.sesion, 'solo_recuperacion', False):
            self.sesion.renovar_credenciales()
            self.sesion.verificar_reserva(self.transferencia['lock'])
            self.sesion.verificar_current()
            self.sesion.revalidar()
        else:
            self.sesion.revalidar()
            self.sesion.verificar_transferencia(self.transferencia)

    def recuperar(self, jid):

        self.verificar()

        return self.sesion.bq.get_job(
            jid,
            project=PROJECT,
            location=REGION,
            retry=None,
            timeout=60,
        )

    def facturacion_conocida(self):

        registros = []

        for producto in PRODUCTS:

            # Recuperar la carga sin invocar un metodo
            # que pudiera presentar un nuevo job.
            jid = self.staging[
                "plans"
            ][producto]["load_job_id"]

            job = self.recuperar(jid)

            config = self.staging['load_configs'][producto]
            raw = recuperar_carga(self.sesion, job, jid, config)
            verificar_conteo(raw, self.staging['plans'][producto]['rows'], config, self.transferencia['inventory'])
            registros.append(registro_facturacion(job, raw))

        for producto in PRODUCTS:

            for plan in self.planes[
                producto
            ].values():

                marcador = (
                    self.sesion.journal
                    / (
                        plan["job_id"]
                        + ".query.intent.json"
                    )
                )

                try:

                    job = self.recuperar(
                        plan["job_id"]
                    )

                except NotFound:

                    require(
                        not marcador.exists(),
                        "Consulta incierta: detener intento"
                    )

                    continue

                raw = self.validar_query(job, plan)

                registros.append(registro_facturacion(job, raw))

        if hasattr(self.sesion, 'fallo_acreditado'):
            registros.append(self.sesion.fallo_acreditado()[1])
        billing_total(registros)

        return registros

    def validar_query(self, job, plan):

        raw = metadata_job(self.sesion, plan["job_id"])

        require(
            raw["jobReference"] == {
                "projectId": PROJECT,
                "location": REGION,
                "jobId": plan["job_id"],
            },
            "Identidad de consulta incompatible"
        )

        config = raw["configuration"]["query"]

        require(
            config["query"] == plan["sql"]
            and config.get("useLegacySql") is False
            and config.get("useQueryCache") is False,
            "Configuracion de consulta incompatible"
        )

        if "parameters" in plan:
            from reconciliacion_5548G import verificar_parametros
            verificar_parametros(config, plan["parameters"])

        limite = int(
            config["maximumBytesBilled"]
        )

        require(
            0 < limite
            <= self.sesion.scope["max_query_bytes"],
            "Limite de consulta incompatible"
        )

        marcador = (
            self.sesion.journal
            / (plan["job_id"] + ".query.intent.json")
        )

        require(
            marcador.is_file(),
            "Consulta sin intencion acreditada"
        )

        intencion = json.loads(
            marcador.read_bytes()
        )

        require(
            intencion == self.intencion(plan, limite),
            "Intencion de consulta conflictiva"
        )

        return raw

    def intencion(self, plan, limite):
        result = {"job_id": plan["job_id"], "sql_sha256": plan["sql_sha256"],
                  "scope_sha256": self.sesion.contexto["scope_sha256"],
                  "maximum_bytes_billed": limite}
        if "parameters" in plan:
            result["parameters"] = plan["parameters"]
            result["continuity_authorization_sha256"] = getattr(self.sesion, "intenciones_autorizacion_sha256", sha(self.sesion._raw_cont))
        return result

    def ejecutar(self, producto, tipo):

        self.verificar()

        plan = self.planes[producto][tipo]

        jid = plan["job_id"]

        marcador = (
            self.sesion.journal
            / (jid + ".query.intent.json")
        )

        try:

            job = self.recuperar(jid)

        except NotFound:

            require(not getattr(self.sesion, 'solo_recuperacion', False), 'JOB_EXISTENTE_AUSENTE_NO_REPRESENTAR: '+jid)
            require(
                not marcador.exists(),
                "Consulta incierta: no representar"
            )

            facturacion = (
                self.facturacion_conocida()
            )

            limite = next_query_cap(
                facturacion
            )

            config = bigquery.QueryJobConfig(
                dry_run=True,
                use_query_cache=False,
                use_legacy_sql=False,
                maximum_bytes_billed=limite,
            )

            if "parameters" in plan:
                config.query_parameters = [
                    bigquery.ScalarQueryParameter(p["name"], "INT64", int(p["parameterValue"]["value"]))
                    for p in plan["parameters"]
                ]
                from reconciliacion_5548G import verificar_parametros
                verificar_parametros(config.to_api_repr()["query"], plan["parameters"])
            self.verificar()

            estimacion = self.sesion.bq.query(
                plan["sql"],
                job_config=config,
                project=PROJECT,
                location=REGION,
                retry=None,
                job_retry=None,
                timeout=60,
            )

            require(
                estimacion.total_bytes_processed
                is not None
                and estimacion.total_bytes_processed
                <= limite,
                "Dry run excede el limite"
            )

            escribir_exclusivo(
                marcador,
                self.intencion(plan, limite),
            )

            config.dry_run = False

            self.verificar()

            job = self.sesion.bq.query(
                plan["sql"],
                job_id=jid,
                job_config=config,
                **({"api_method": bigquery.enums.QueryApiMethod.INSERT} if "parameters" in plan else {}),
                project=PROJECT,
                location=REGION,
                retry=None,
                job_retry=None,
                timeout=60,
            )

        raw = self.validar_query(job, plan)

        if raw["status"]["state"] != "DONE":

            return {
                "job_id": jid,
                "status": raw["status"]["state"],
                "confirmed": False,
            }

        registro = registro_facturacion(job, raw)

        self.verificar()

        filas = [
            dict(fila.items())
            for fila in job.result(
                retry=None,
                job_retry=None,
                timeout=60,
            )
        ]

        self.verificar()

        if getattr(self.sesion, 'solo_recuperacion', False):
            print('QUERY_RECOVERED_ONLY', producto, tipo, jid, flush=True)
        return {
            "job_id": jid,
            "status": "DONE",
            "confirmed": True,
            "rows": filas,
            "billing": registro,
            "sql_sha256": plan["sql_sha256"],
        }
