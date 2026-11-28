"""Prueba local del cierre historico.

Los jobs y las firmas son simulados.
No utiliza credenciales productivas.
"""

import json

from copy import deepcopy
from datetime import datetime, timezone, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock

from cryptography.exceptions import InvalidSignature

from cryptography.hazmat.primitives import (
    hashes,
    serialization,
)

from cryptography.hazmat.primitives.asymmetric import ec

from google.cloud import bigquery
from google.api_core.exceptions import NotFound

from control_ejecucion_historica import (
    PRODUCTS,
    PROJECT,
    REGION,
    canonical,
    digest,
    billing_total,
)

from sesion_cloud_historica import (
    cargar_materializacion,
    BATCH,
    sha,
)

from puente_transferencia_reserva import (
    LOCK,
    canon,
)

from preparador_carga_historica import (
    cargar_contratos,
)

from orquestador_historico_local import (
    cargar_contratos_exactos,
    preparar_contexto,
    planificar_staging,
    evidencia_staging_integral,
    preparar_final_integral,
    evaluar_recuperacion_integral,
)

from ejecutor_historico_candidato import ROWS

from adaptador_conciliacion_historica import (
    esquema_calidad,
)

from consultas_cloud_historicas import (
    ConsultasHistoricas,
    preparar_consultas,
)

from igualdad_cloud_historica import (
    comparar_registros,
    leer_parquet_local,
    layout_tabla,
)

from conciliacion_cloud_integral import (
    preparar_origenes,
    normalizar_consultas,
)


repo = Path.cwd()

directorio = (
    Path.home()
    / "VALIDACION_FASE7_550"
    / "bq_hist_20261128_067ad9ef_mRAMsN"
)

raiz, snapshot, propuestos = (
    cargar_materializacion(directorio)
)

gold = cargar_contratos_exactos(repo)

_, contratos = cargar_contratos(repo)

now = datetime.now(timezone.utc)

privada = ec.generate_private_key(
    ec.SECP256R1()
)

publica = privada.public_key().public_bytes(
    serialization.Encoding.PEM,
    serialization.PublicFormat.SubjectPublicKeyInfo,
)

key_sha = sha(publica)


def fecha(valor):

    return valor.isoformat().replace(
        "+00:00",
        "Z",
    )


def firmar(documento):

    raw = canonical(documento)

    firma = privada.sign(
        raw,
        ec.ECDSA(hashes.SHA256()),
    )

    return raw, firma


def rechazar(fn):

    try:

        fn()

    except (
        ValueError,
        PermissionError,
        InvalidSignature,
    ):

        return

    raise AssertionError(
        "Condicion invalida aceptada"
    )


from control_ejecucion_historica import expected_scope

scope = expected_scope(
    snapshot,
    "34fa023d3622cfbafb51cb0ff17045e0af1b0154",
    BATCH,
    "test_cierre",
    "attempt_cierre",
)

autorizacion = {
    "schema_version":
        "BVL-BQ-HISTORICAL-AUTHORIZATION-v1",
    "phase": "STAGING",
    "scope": scope,
    "not_before_utc":
        fecha(now - timedelta(minutes=1)),
    "expires_at_utc":
        fecha(now + timedelta(minutes=30)),
    "stage_evidence": None,
}

raw_staging, sig_staging = firmar(
    autorizacion
)

contexto = preparar_contexto(
    snapshot,
    scope["executor_commit"],
    BATCH,
    scope["run_id"],
    scope["attempt_id"],
    raw_staging,
    sig_staging,
    publica,
    key_sha,
    now,
)

# Inventario exclusivamente local de prueba.
inventario = [
    {
        "uri": r["uri"],
        "sha256": r["sha256"],
        "size_bytes": r["size_bytes"],
        "generation": str(i + 1),
    }
    for i, r in enumerate(propuestos)
]

staging = planificar_staging(
    contexto,
    gold,
    inventario,
)

planes = preparar_consultas(
    repo,
    contexto,
    staging,
)

cuerpo_lock = canon({
    "batch_id": BATCH,
    "run_id": scope["run_id"],
    "attempt_id": scope["attempt_id"],
    "version": scope["gold_version"],
    "service_account": scope["service_account"],
})

token = {
    "uri": LOCK,
    "generation": "1000",
    "sha256": sha(cuerpo_lock),
    "size_bytes": len(cuerpo_lock),
}

cargas = {}

jobs = {}

for producto in PRODUCTS:

    jid = staging["plans"][
        producto
    ]["load_job_id"]

    raw = {
        "jobReference": {
            "projectId": PROJECT,
            "location": REGION,
            "jobId": jid,
        },
        "configuration":
            staging["load_configs"][producto],
        "status": {
            "state": "DONE",
        },
        "statistics": {
            "load": {
                "outputRows":
                    str(ROWS[producto]),
            },
        },
    }

    cargas[producto] = raw

    job = Mock()

    job.to_api_repr.return_value = raw

    jobs[jid] = job

print("=== EJECUTOR FUNCIONAL DE CONSULTAS ===")

with TemporaryDirectory() as temporal:

    sesion = Mock()

    sesion.repo = repo

    sesion.scope = scope

    sesion.contexto = contexto

    sesion.journal = Path(temporal)

    consultas = ConsultasHistoricas.__new__(
        ConsultasHistoricas
    )

    consultas.sesion = sesion

    consultas.staging = staging

    consultas.planes = planes

    consultas.transferencia = {
        "inventory": inventario,
        "lock": token,
    }

    def recuperar(jid, **kwargs):

        if jid not in jobs:

            raise NotFound("Job de prueba ausente")

        return jobs[jid]

    sesion.bq.get_job.side_effect = recuperar

    presentaciones = []

    dry_runs = []

    def consultar(
        sql,
        *,
        job_config,
        job_id=None,
        **kwargs,
    ):

        assert kwargs["project"] == PROJECT

        assert kwargs["location"] == REGION

        assert kwargs["retry"] is None

        assert kwargs["job_retry"] is None

        if job_config.dry_run:

            dry_runs.append(sql)

            estimacion = Mock()

            estimacion.total_bytes_processed = (
                10485760
            )

            return estimacion

        presentaciones.append(job_id)

        job = Mock()

        job.state = "DONE"

        job.to_api_repr.return_value = {
            "jobReference": {
                "projectId": PROJECT,
                "location": REGION,
                "jobId": job_id,
            },
            "configuration": {
                "query": {
                    "query": sql,
                    "useLegacySql": False,
                    "useQueryCache": False,
                    "maximumBytesBilled":
                        str(
                            job_config.maximum_bytes_billed
                        ),
                },
            },
            "status": {
                "state": "DONE",
            },
            "statistics": {
                "query": {
                    "statementType": "SELECT",
                    "totalBytesBilled": "10485760",
                },
            },
        }

        job.result.return_value = [
            {"resultado_simulado": 1}
        ]

        jobs[job_id] = job

        return job

    sesion.bq.query.side_effect = consultar

    for producto in PRODUCTS:

        for tipo in planes[producto]:

            resultado = consultas.ejecutar(
                producto,
                tipo,
            )

            assert resultado["confirmed"]

    assert len(presentaciones) == 12

    assert len(dry_runs) == 12

    print("PRESENTACIONES_SIMULADAS: 12/12")

    for producto in PRODUCTS:

        for tipo in planes[producto]:

            recuperado = consultas.ejecutar(
                producto,
                tipo,
            )

            assert recuperado["confirmed"]

    assert len(presentaciones) == 12

    assert len(dry_runs) == 12

    print("RECUPERACIONES_SIN_DUPLICIDAD: 12/12")

    facturacion = sorted(
        consultas.facturacion_conocida(),
        key=lambda r: r["id"],
    )

    assert len(facturacion) == 15

    assert billing_total(facturacion) == (
        125829120
    )

    print("FACTURACION_SIMULADA_VALIDADA: PASS")

    # Job anteriormente presentado, ahora ausente.
    producto = PRODUCTS[0]

    tipo = next(iter(planes[producto]))

    jid = planes[producto][tipo]["job_id"]

    anterior = jobs.pop(jid)

    rechazar(
        lambda: consultas.ejecutar(
            producto, tipo
        )
    )

    assert len(presentaciones) == 12

    jobs[jid] = anterior

    print("CONSULTA_INCIERTA_BLOQUEADA: PASS")

print("=== VINCULACION DE EVIDENCIA FINAL ===")

origenes = preparar_origenes(
    raiz,
    snapshot,
    propuestos,
    staging,
    contratos,
)

resultados = {}

complementarios = {}

for producto in PRODUCTS:

    contrato = contratos[producto]

    origen = origenes[producto]

    plan = staging["plans"][producto]

    total = ROWS[producto]

    calidad = {
        k: 0
        for k in esquema_calidad(contrato)
    }

    calidad.update({
        "producto": producto,
        "registros_esperados": total,
        "registros_observados": total,
        "controles_aprobados": True,
    })

    esquema = []

    for i, c in enumerate(
        contrato["gold"]["columns"],
        start=1,
    ):

        nullable = (
            "YES" if c["nullable"] else "NO"
        )

        esquema.append({
            "columna": c["name"],
            "posicion_esperada": i,
            "posicion_observada": i,
            "tipo_esperado":
                c["bigquery_type"],
            "tipo_observado":
                c["bigquery_type"],
            "nullable_esperado": nullable,
            "nullable_observado": nullable,
            "estado": "OK",
        })

    datos = {
        "calidad": [calidad],
        "esquema": esquema,
        "particiones": origen["particiones"],
        "indicadores": [origen["indicadores"]],
    }

    resultados[producto] = (
        normalizar_consultas(
            {
                tipo: {
                    "confirmed": True,
                    "status": "DONE",
                    "rows": filas,
                }
                for tipo, filas in datos.items()
            },
            contrato,
        )
    )

    schema = plan["schema"]

    filas = list(
        leer_parquet_local(
            raiz,
            producto,
            propuestos,
            schema,
        )
    )

    igualdad = comparar_registros(
        producto,
        schema,
        iter(filas),
        reversed(filas),
    )

    tabla = bigquery.Table(
        plan["staging"],
        schema=[
            bigquery.SchemaField.from_api_repr(c)
            for c in schema
        ],
    )

    tabla.time_partitioning = (
        bigquery.TimePartitioning(
            type_="DAY",
            field=plan["partition"],
        )
    )

    tabla.clustering_fields = list(
        plan["clustering"]
    )

    complementarios[producto] = {
        "igualdad": igualdad,
        "layout": layout_tabla(
            producto,
            tabla,
            plan,
        ),
    }

    del filas

evidencia = evidencia_staging_integral(
    contexto,
    staging,
    cargas,
    inventario,
    token,
    facturacion,
    origenes,
    resultados,
    complementarios,
    contratos,
)

assert len(evidencia) == 4

final = deepcopy(autorizacion)

final["phase"] = "FINAL"

final["stage_evidence"] = evidencia

raw_final, sig_final = firmar(final)


def preparar(
    raw=raw_final,
    firma=sig_final,
    billing=facturacion,
    lock=token,
):

    return preparar_final_integral(
        contexto,
        staging,
        cargas,
        inventario,
        lock,
        billing,
        origenes,
        resultados,
        complementarios,
        contratos,
        gold,
        raw,
        firma,
        publica,
        key_sha,
        now,
    )


plan = preparar()

assert plan["execution_authorized"] is False

assert plan["remote_results_verified"] is False

assert plan["sql"].startswith("ASSERT FALSE")

assert len(plan["parameters"]) == 9

assert plan["stage_evidence"] == evidencia

assert "BEGIN TRANSACTION" in plan["sql"]

assert "COMMIT TRANSACTION" in plan["sql"]

assert "ROLLBACK TRANSACTION" in plan["sql"]

assert "REPLAY_NOOP" in plan["sql"]

config = bigquery.QueryJobConfig(
    use_legacy_sql=False,
    use_query_cache=False,
    maximum_bytes_billed=(
        plan["maximum_bytes_billed"]
    ),
    query_parameters=[
        bigquery.ScalarQueryParameter(
            nombre,
            "STRING",
            valor,
        )
        for nombre, valor in
        plan["parameters"].items()
    ],
)

assert len(config.query_parameters) == 9

print("PLAN_FINAL_FIRMADO_LOCALMENTE: PASS")
print("PARAMETROS_SDK_FINAL: 9/9")
print("GUARDA_SQL_FINAL: PASS")

rechazar(
    lambda: preparar(
        raw=raw_staging,
        firma=sig_staging,
    )
)

print("AUTORIZACION_STAGING_COMO_FINAL_RECHAZADA: PASS")

rechazar(
    lambda: preparar(
        raw=raw_final + b" ",
    )
)

print("FIRMA_FINAL_ALTERADA_RECHAZADA: PASS")

lock_alterado = dict(
    token,
    generation="1001",
)

rechazar(
    lambda: preparar(
        lock=lock_alterado,
    )
)

print("RESERVA_FINAL_DISTINTA_RECHAZADA: PASS")

billing_alterado = deepcopy(facturacion)

query = next(
    j for j in billing_alterado
    if j["kind"] == "QUERY"
)

query["bytes_billed"] += 1

rechazar(
    lambda: preparar(
        billing=billing_alterado,
    )
)

print("FACTURACION_FINAL_ALTERADA_RECHAZADA: PASS")

vencida = deepcopy(final)

vencida["expires_at_utc"] = fecha(
    now - timedelta(seconds=1)
)

raw, firma = firmar(vencida)

rechazar(
    lambda: preparar(
        raw=raw,
        firma=firma,
    )
)

print("FINAL_VENCIDA_RECHAZADA: PASS")

recuperacion = evaluar_recuperacion_integral(
    job_state="SUCCEEDED",
    audit_state="EXACT",
    lock_owned=True,
    jobs_active=False,
    facturacion=facturacion,
    inventario_jobs_completo=False,
)

assert recuperacion["decision"] == (
    "STOP_RETAIN_LOCK_REVIEW"
)

assert recuperacion["automatic_release"] is False

assert recuperacion["automatic_retry"] is False

print("INVENTARIO_INCOMPLETO_BLOQUEADO: PASS")

print("BLOQUE_2_VALIDACION_LOCAL_OK")
print("CONFIRMACION_PRODUCTIVA_EJECUTADA: False")
print("SQL_FINAL_DESBLOQUEADO: False")
print("GCP_EJECUTADO: False")
print("BIGQUERY_EJECUTADO: False")
