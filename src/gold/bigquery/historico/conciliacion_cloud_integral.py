"""Conciliacion integral de staging historico.

Calcula perfiles independientes desde Parquet materializados
y vincula resultados de consultas y comparacion de filas.

No presenta confirmaciones FINAL ni autoriza publicaciones.
"""

import json
import math

from collections import defaultdict
from decimal import Decimal, localcontext, ROUND_HALF_UP
from pathlib import Path

from control_ejecucion_historica import (
    PRODUCTS,
    PROJECT,
    REGION,
    require,
    digest,
    billing_total,
)

from cargas_historicas_rest import recuperar_carga, verificar_conteo

from ejecutor_historico_candidato import (
    ROWS,
    PART,
)

from preparador_carga_historica import (
    cargar_contratos,
)

from igualdad_cloud_historica import (
    leer_parquet_local,
    IgualdadHistorica,
)

from consultas_cloud_historicas import (
    ConsultasHistoricas,
    registro_facturacion,
)

from adaptador_conciliacion_historica import (
    normalizar_resultados_originales,
)

from orquestador_historico_local import (
    conciliar_staging_integral,
    evidencia_staging_integral,
)

from sesion_cloud_historica import (
    escribir_exclusivo,
)


def perfil_origen(
    producto,
    filas,
    contrato,
    snapshot,
):

    gold = contrato["gold"]

    particiones = gold[
        "source_partition_columns"
    ]

    fecha = PART[producto]

    grupos = defaultdict(list)

    for fila in filas:

        clave = tuple(
            fila[c] for c in particiones
        )

        require(
            all(type(v) is int for v in clave),
            "Particion local incompatible"
        )

        require(
            fila[fecha] is not None,
            "Fecha de particion inexistente"
        )

        grupos[clave].append(fila[fecha])

    distribucion = []

    for clave, fechas in sorted(grupos.items()):

        distribucion.append({
            **dict(zip(particiones, clave)),
            "registros": len(fechas),
            "fecha_minima": min(fechas).isoformat(),
            "fecha_maxima": max(fechas).isoformat(),
        })

    perfil = {
        "registros": len(filas)
    }

    for campo in gold["columns"]:

        nombre = campo["name"]

        tipo = campo["bigquery_type"]

        if tipo not in (
            "INT64",
            "NUMERIC",
            "FLOAT64",
        ):

            continue

        valores = [
            f[nombre]
            for f in filas
            if f[nombre] is not None
        ]

        cantidad = len(valores)

        perfil["presentes__" + nombre] = cantidad

        perfil["nulos__" + nombre] = (
            len(filas) - cantidad
        )

        minimo = None
        maximo = None
        promedio = None

        if valores:

            minimo = min(valores)
            maximo = max(valores)

            if tipo == "FLOAT64":

                require(
                    all(
                        math.isfinite(v)
                        for v in valores
                    ),
                    "Perfil local no finito"
                )

                promedio = (
                    math.fsum(valores)
                    / cantidad
                )

            else:

                with localcontext() as ctx:

                    ctx.prec = 100

                    promedio = (
                        sum(
                            Decimal(v)
                            for v in valores
                        )
                        / Decimal(cantidad)
                    ).quantize(
                        Decimal("1e-38"),
                        rounding=ROUND_HALF_UP,
                    )

                promedio = format(
                    promedio, "f"
                )

                if tipo == "NUMERIC":

                    minimo = format(minimo, "f")
                    maximo = format(maximo, "f")

        perfil["min__" + nombre] = minimo
        perfil["max__" + nombre] = maximo
        perfil["avg__" + nombre] = promedio

    require(
        len(filas) == ROWS[producto],
        "Conteo de origen incompatible"
    )

    return {
        "product": producto,
        "version_id": snapshot["version_id"],
        "manifest_sha256":
            snapshot["origenes_candidatos"][
                producto
            ]["manifest"]["sha256"],
        "gold_contract_sha256":
            contrato["sha256"],
        "records_count": len(filas),
        "particiones": distribucion,
        "indicadores": perfil,
    }


def preparar_origenes(
    raiz,
    snapshot,
    propuestos,
    staging,
    contratos,
):

    origenes = {}

    for producto in PRODUCTS:

        schema = staging["plans"][
            producto
        ]["schema"]

        filas = list(
            leer_parquet_local(
                raiz,
                producto,
                propuestos,
                schema,
            )
        )

        origenes[producto] = perfil_origen(
            producto,
            filas,
            contratos[producto],
            snapshot,
        )

        del filas

    return origenes


def normalizar_consultas(
    respuestas,
    contrato,
):

    require(
        set(respuestas) == {
            "calidad",
            "particiones",
            "esquema",
            "indicadores",
        },
        "Consultas incompletas"
    )

    for respuesta in respuestas.values():

        require(
            respuesta["confirmed"] is True
            and respuesta["status"] == "DONE",
            "Consulta no confirmada"
        )

    calidad = respuestas["calidad"]["rows"]

    indicadores = respuestas[
        "indicadores"
    ]["rows"]

    require(
        len(calidad) == len(indicadores) == 1,
        "Resultado agregado incompatible"
    )

    return normalizar_resultados_originales(
        {
            "calidad": calidad[0],
            "indicadores": indicadores[0],
            "particiones":
                respuestas["particiones"]["rows"],
            "esquema":
                respuestas["esquema"]["rows"],
        },
        contrato,
    )


class ConciliacionCloudIntegral:

    def __init__(self, sesion):

        self.sesion = sesion

        self.consultas = ConsultasHistoricas(
            sesion
        )

        _, self.contratos = cargar_contratos(
            sesion.repo
        )

        require(
            all(
                self.contratos[p]["gold"]
                == sesion.contratos[p]
                for p in PRODUCTS
            ),
            "Contratos distintos"
        )

    def ejecutar(self):

        sesion = self.sesion

        consultas = self.consultas

        consultas.verificar()

        staging = consultas.staging

        origenes = preparar_origenes(
            sesion.raiz,
            sesion.snapshot,
            sesion.propuestos,
            staging,
            self.contratos,
        )

        resultados = {}

        respuestas_jobs = {}

        for producto in PRODUCTS:

            respuestas = {}

            for tipo in consultas.planes[
                producto
            ]:

                respuesta = consultas.ejecutar(
                    producto,
                    tipo,
                )

                if not respuesta["confirmed"]:

                    return {
                        "status": "WAITING_QUERY",
                        "product": producto,
                        "query": tipo,
                        "job_id":
                            respuesta["job_id"],
                        "final_authorized": False,
                    }

                respuestas[tipo] = respuesta

                respuestas_jobs[
                    respuesta["job_id"]
                ] = {
                    "billing":
                        respuesta["billing"],
                    "sql_sha256":
                        respuesta["sql_sha256"],
                }

            resultados[producto] = (
                normalizar_consultas(
                    respuestas,
                    self.contratos[producto],
                )
            )

        complementarios = (
            IgualdadHistorica(
                consultas
            ).verificar_lote()
        )

        cargas = {}

        for producto in PRODUCTS:

            jid = staging["plans"][
                producto
            ]["load_job_id"]

            job = consultas.recuperar(jid)

            raw_fact = recuperar_carga(sesion, job, jid, staging["load_configs"][producto])
            registro = registro_facturacion(job, raw_fact)

            require(
                registro["id"] == jid,
                "Job recuperado incompatible"
            )

            config = staging['load_configs'][producto]
            raw_carga = raw_fact
            verificar_conteo(raw_carga, ROWS[producto], config, consultas.transferencia['inventory'])
            cargas[producto] = raw_carga

        facturacion = (
            consultas.facturacion_conocida()
        )

        ids_esperados = {
            staging["plans"][p]["load_job_id"]
            for p in PRODUCTS
        } | set(respuestas_jobs)

        fallo = None
        if hasattr(sesion, 'fallo_acreditado'):
            fallo, registro_fallo = sesion.fallo_acreditado()
            ids_esperados.add(registro_fallo['id'])
        require(
            len(facturacion) == (16 if fallo is not None else 15)
            and {j["id"] for j in facturacion} == ids_esperados,
            "Inventario conocido incompleto"
        )

        facturacion = sorted(
            facturacion,
            key=lambda j: j["id"],
        )

        conciliacion = (
            conciliar_staging_integral(
                sesion.contexto,
                staging,
                origenes,
                resultados,
                complementarios,
                self.contratos,
            )
        )

        evidencia = evidencia_staging_integral(
            sesion.contexto,
            staging,
            cargas,
            consultas.transferencia["inventory"],
            consultas.transferencia["lock"],
            facturacion,
            origenes,
            resultados,
            complementarios,
            self.contratos,
        )

        consultas.verificar()

        if getattr(sesion, 'solo_recuperacion', False):
            sesion.verificar_transferencia(consultas.transferencia)
            sesion.revalidar()
        documento = {
            "status":
                "STAGING_RECONCILIATION_PENDING_QUALITY",
            "policy_sha256":
                sesion.policy_sha256,
            "scope":
                sesion.scope,
            "scope_sha256":
                sesion.contexto["scope_sha256"],
            "staging":
                staging,
            "transferencia":
                consultas.transferencia,
            "origenes":
                origenes,
            "resultados":
                resultados,
            "complementarios":
                complementarios,
            "cargas":
                cargas,
            "query_jobs":
                respuestas_jobs,
            "facturacion":
                facturacion,
            "bytes_billed":
                billing_total(facturacion),
            "conciliacion":
                conciliacion,
            "stage_evidence":
                evidencia,
            "independent_job_inventory_verified":
                False,
            "final_authorized":
                False,
        }

        if fallo is not None:
            documento['failed_query_preserved'] = fallo
            documento['billing_includes_failed_query'] = True
            documento['bytes_billed_is_conservative_upper_bound'] = fallo['billing_is_upper_bound']
        if hasattr(sesion, '_raw_cont'):
            from sesion_cloud_historica import sha
            documento['continuity_authorization_sha256'] = sha(sesion._raw_cont)
            documento['continuity_signature_sha256'] = sha(sesion._sig_cont)
            documento['continuation_executor_commit'] = sesion.commit
            if getattr(sesion, 'solo_recuperacion', False):
                documento['original_query_authorization_sha256'] = sesion.intenciones_autorizacion_sha256
                documento['new_query_jobs'] = 0
                documento['new_load_jobs'] = 0

        ruta = (
            sesion.journal
            / "conciliacion_integral.json"
        )

        if ruta.exists():

            require(
                json.loads(ruta.read_bytes())
                == documento,
                "Conciliacion persistente distinta"
            )

        else:

            escribir_exclusivo(
                ruta,
                documento,
            )

        return documento

    def preparar_confirmacion_candidata(
        self,
        authorization,
        signature,
    ):
        """Prepara FINAL, sin presentar un job transaccional."""

        from datetime import datetime, timezone

        from orquestador_historico_local import (
            preparar_final_integral,
        )

        sesion = self.sesion

        self.consultas.verificar()

        documento = json.loads(
            (
                sesion.journal
                / "conciliacion_integral.json"
            ).read_bytes()
        )

        require(
            documento["status"]
            == "STAGING_RECONCILIATION_PENDING_QUALITY",
            "Conciliacion no disponible"
        )

        require(
            documento["scope"] == sesion.scope
            and documento["scope_sha256"]
            == sesion.contexto["scope_sha256"]
            and documento["policy_sha256"]
            == sesion.policy_sha256,
            "Conciliacion de otra sesion"
        )

        require(
            documento["final_authorized"] is False,
            "Estado de autorizacion incompatible"
        )

        transferencia = documento["transferencia"]

        inventario = sesion.verificar_transferencia(
            transferencia
        )

        require(
            transferencia == self.consultas.transferencia,
            "Transferencia sustituida"
        )

        facturacion = sorted(
            self.consultas.facturacion_conocida(),
            key=lambda j: j["id"],
        )

        require(
            facturacion == documento["facturacion"],
            "Facturacion modificada"
        )

        plan = preparar_final_integral(
            sesion.contexto,
            documento["staging"],
            documento["cargas"],
            inventario,
            transferencia["lock"],
            facturacion,
            documento["origenes"],
            documento["resultados"],
            documento["complementarios"],
            self.contratos,
            sesion.contratos,
            authorization,
            signature,
            sesion.quality_key,
            sesion.trusted_quality_sha256,
            datetime.now(timezone.utc),
        )

        require(
            plan["stage_evidence"]
            == documento["stage_evidence"],
            "Evidencia FINAL incompatible"
        )

        require(
            plan["sql"].startswith("ASSERT FALSE")
            and plan["execution_authorized"] is False,
            "Guarda FINAL incompatible"
        )

        self.consultas.verificar()

        plan["independent_job_inventory_verified"] = False

        plan["production_execution_blocked"] = True

        plan["policy_sha256"] = sesion.policy_sha256

        destino = (
            sesion.journal
            / "confirmacion_final_candidata.json"
        )

        if destino.exists():

            require(
                json.loads(destino.read_bytes()) == plan,
                "Plan FINAL persistente incompatible"
            )

        else:

            escribir_exclusivo(destino, plan)

        return plan
