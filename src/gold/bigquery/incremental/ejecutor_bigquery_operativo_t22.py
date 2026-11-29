"""Ejecucion supervisada Gold T22 con autorizacion Quality."""

import argparse
import hashlib
import json
import re
import subprocess
from pathlib import Path

from google.cloud import bigquery, storage
from google.auth.compute_engine import Credentials
from google.auth.transport.requests import Request

from autorizacion_bigquery_t21 import (
    validar_firma,
    verificar_autorizacion,
    PROJECT,
    REGION,
    IDENTITY,
)

from ejecutor_integrado_t22 import (
    preparar_ejecucion,
    verificar_exclusion_integrada,
    construir_configuraciones,
    validar_configuraciones_firmadas,
    huella,
)

from reconciliacion_t21 import (
    consulta_previa,
    consulta_posterior,
)

from verificacion_operativa_t22 import (
    preparar_configuracion_commit,
)

from secuencia_bigquery_t22 import (
    _ejecutar_secuencia_supervisada,
)

REPO = Path(__file__).resolve().parents[4]

SQL_PATH = (
    REPO / "docs/bigquery/integracion_workflows_f8/"
    "sql_multiproducto/"
    "merge_mercado_t22_preservacion_bloqueado.sql"
)

COLUMNAS = """
nemonico fecha descripcion fecha_anterior
precio_anterior precio_cierre precio_apertura
precio_maximo precio_minimo precio_promedio
monto_negociado fuente tipo_cambio_venta
embig_peru ruc razon_social codigo_isin
tipo_valor moneda_referencia fecha_inscripcion
precio_anterior_valido precio_cierre_valido
rango_intradia_valido tipo_cambio_disponible
embig_disponible empresa_vinculada
inscripcion_compatible monto_negociado_valido
monto_negociado_positivo retorno_calculable
variacion_precio retorno_diario_pct
rango_intradia rango_intradia_pct anio mes
trimestre dias_desde_cierre_anterior
macro_disponible nemonico_original
""".split()

# La lista efectiva de columnas se extrae del MERGE
# versionado y se exige el total oficial de 41.

def exigir(condicion, mensaje):
    if not condicion:
        raise PermissionError(mensaje)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def commit_actual():
    marcador = REPO / ".bvl-release-commit"

    if marcador.is_file():
        commit = marcador.read_text().strip()

        exigir(
            re.fullmatch(r"[0-9a-f]{40}", commit)
            is not None,
            "Release de contenedor incompatible",
        )

        return commit

    exigir(
        not subprocess.check_output(
            ["git", "status", "--porcelain"],
            cwd=REPO,
            text=True,
        ).strip(),
        "Repositorio no limpio",
    )

    return subprocess.check_output(
        ["git", "rev-parse", "HEAD"],
        cwd=REPO,
        text=True,
    ).strip()


def sql_operativo():
    raw = SQL_PATH.read_bytes()

    texto = raw.decode("utf-8")

    patron = (
        r"(?im)^ASSERT\s+FALSE\s+AS\s*"
        r"'EJECUCION OPERATIVA NO AUTORIZADA';"
    )

    operativo, cantidad = re.subn(
        patron, "", texto
    )

    exigir(
        cantidad == 1,
        "Bloqueo SQL original incompatible",
    )

    columnas = re.findall(
        r"T\.`([^`]+)`\s+IS DISTINCT FROM\s+S\.`\1`",
        texto,
    )

    columnas = list(dict.fromkeys(columnas))

    exigir(
        len(columnas) == 41,
        "Esquema oficial distinto de 41 columnas",
    )

    exigir(
        set(COLUMNAS).issubset(columnas),
        "Columnas oficiales incompatibles",
    )

    return operativo, columnas, sha(raw)


def configurar(sql, parametros, limite):
    nombres = set(
        re.findall(
            r"(?<!@)@([A-Za-z_]\w*)", sql
        )
    )

    exigir(
        nombres.issubset(parametros),
        "Parametros SQL incompletos",
    )

    return bigquery.QueryJobConfig(
        use_legacy_sql=False,
        use_query_cache=False,
        maximum_bytes_billed=limite,
        query_parameters=[
            bigquery.ScalarQueryParameter(
                campo,
                "INT64"
                if type(parametros[campo]) is int
                else "STRING",
                parametros[campo],
            )
            for campo in sorted(nombres)
        ],
    )


def preparar(datos, commit):
    p = datos["parametros"]
    referencia = datos["referencia"]
    evento = datos["evento"]
    exclusion = datos["exclusion"]

    limite = datos["maximum_bytes_billed"]

    exigir(
        type(limite) is int and limite > 0,
        "Limite BigQuery requerido",
    )

    exigir(
        p["mercado_expected_rows"] == 56,
        "Cantidad T22 incompatible",
    )

    exigir(
        p["mercado_previous_version"]
        == "v01-gold-v3-20261128t175208z-067ad9ef",
        "Version historica incompatible",
    )

    exigir(
        evento["project_id"] == PROJECT
        and evento["region"] == REGION,
        "Proyecto o region incompatible",
    )

    for campo in ("run_id", "attempt_id"):
        exigir(
            p[campo] == evento[campo],
            "Contexto incompatible",
        )

    merge, columnas, sql_original_sha = sql_operativo()

    consultas = {}

    for operacion, sql in (
        ("precheck", consulta_previa()),
        ("merge", merge),
        ("reconcile", consulta_posterior(columnas)),
    ):
        consultas[operacion] = (
            sql, configurar(sql, p, limite)
        )

    sql_commit, config_commit = (
        preparar_configuracion_commit(p, limite)
    )

    raw_commit = config_commit.to_api_repr()
    raw_commit["query"]["query"] = sql_commit

    configuraciones = construir_configuraciones(
        p, referencia, consultas, raw_commit
    )

    contexto = {
        "run_id": p["run_id"],
        "attempt_id": p["attempt_id"],
        "batch_id": p["batch_id"],
        "execution_scope_sha256":
            p["execution_scope_sha256"],
        "executor_commit": commit,
        "sql_sha256": huella({
            op: configuraciones[op]["query"]["query"]
            for op in sorted(configuraciones)
            if op != "load"
        }),
        "transfer_sha256":
            p["mercado_transfer_sha256"],
        "gold_approval_sha256":
            datos["gold_approval_sha256"],
        "jobs_configuration_sha256":
            huella(configuraciones),
        "reservation_authorization_sha256":
            exclusion["lock_document"][
                "authorization_sha256"
            ],
        "claim_authorization_sha256":
            exclusion["claim_document"][
                "claim_authorization_sha256"
            ],
        "active_lock": exclusion["references"]["lock"],
        "persistent_claim": exclusion["references"]["claim"],
    }

    vinculacion = {
        "datos": datos,
        "configuraciones": configuraciones,
        "executor_commit": commit,
        "original_sql_sha256": sql_original_sha,
    }

    contexto["operational_payload_sha256"] = (
        huella(vinculacion)
    )

    return contexto, consultas, configuraciones


def verificar_identidad():
    from urllib.request import (
        Request as URLRequest,
        build_opener,
        ProxyHandler,
    )

    opener = build_opener(ProxyHandler({}))

    def metadata(ruta):
        solicitud = URLRequest(
            "http://169.254.169.254/"
            "computeMetadata/v1/" + ruta,
            headers={"Metadata-Flavor": "Google"},
        )

        with opener.open(
            solicitud, timeout=5
        ) as respuesta:
            exigir(
                respuesta.headers.get(
                    "Metadata-Flavor"
                ) == "Google",
                "Metadata incompatible",
            )
            return respuesta.read().decode().strip()

    exigir(
        metadata("project/project-id") == PROJECT,
        "Proyecto operativo incompatible",
    )

    exigir(
        metadata(
            "instance/service-accounts/default/email"
        ) == IDENTITY,
        "Cuenta BigQuery incompatible",
    )


def ejecutar(
    datos, autorizacion_raw, firma, pem,
    quality_raw, quality_sig,
):
    commit = commit_actual()

    contexto, consultas, configuraciones = preparar(
        datos, commit
    )

    autorizacion = validar_firma(
        autorizacion_raw, firma, pem
    )

    exigir(
        autorizacion["operational_payload_sha256"]
        == contexto["operational_payload_sha256"],
        "Solicitud operativa no autorizada",
    )

    verificar_autorizacion(
        autorizacion_raw, firma, pem, contexto
    )

    quality = validar_firma(
        quality_raw, quality_sig, pem
    )

    exigir(
        sha(quality_raw)
        == contexto["gold_approval_sha256"],
        "Aprobacion Quality incompatible",
    )

    # Contrato adicional que debe ratificar Quality.
    exigir(
        quality["schema_version"]
        == "BVL-T22-GOLD-BIGQUERY-QUALITY-v1"
        and quality["quality_approved"] is True
        and quality["records_count"] == 56,
        "Contrato Quality incompatible",
    )

    for campo in (
        "run_id", "attempt_id", "batch_id",
        "execution_scope_sha256",
    ):
        exigir(
            quality[campo] == contexto[campo],
            "Quality fuera del alcance",
        )

    exigir(
        quality["transfer_sha256"]
        == contexto["transfer_sha256"],
        "Transferencia no aprobada",
    )

    verificar_identidad()

    credenciales = Credentials(
        scopes=[
            "https://www.googleapis.com/auth/cloud-platform"
        ]
    )

    credenciales.refresh(Request())

    exigir(
        credenciales.service_account_email == IDENTITY,
        "Credenciales incompatibles",
    )

    gcs = storage.Client(
        project=PROJECT,
        credentials=credenciales,
    )

    bq = bigquery.Client(
        project=PROJECT,
        location=REGION,
        credentials=credenciales,
    )

    p = datos["parametros"]
    evento = datos["evento"]
    ref = datos["referencia"]
    exclusion = datos["exclusion"]

    def verificar(parametros, operacion, raw):
        verificar_identidad()

        exigir(
            parametros == p,
            "Parametros alterados",
        )

        exigir(
            operacion in configuraciones
            and raw == configuraciones[operacion],
            "Configuracion no autorizada",
        )

        preparacion = preparar_ejecucion(
            evento,
            p,
            autorizacion_raw,
            firma,
            pem,
            contexto,
        )

        validar_configuraciones_firmadas(
            configuraciones, contexto
        )

        verificar_exclusion_integrada(
            gcs, preparacion, exclusion
        )

    def autorizar_carga(parametros, referencia, raw):
        exigir(
            referencia == ref,
            "Referencia staging alterada",
        )

        verificar(parametros, "load", raw)

    # Verificacion inicial antes de presentar jobs.

    verificar(p, "load", configuraciones["load"])

    resultado = _ejecutar_secuencia_supervisada(
        gcs,
        bq,
        p,
        ref,
        consultas,
        autorizar_carga,
        verificar,
        datos["maximum_bytes_billed"],
    )

    return {
        **resultado,
        "run_id": p["run_id"],
        "attempt_id": p["attempt_id"],
        "batch_id": p["batch_id"],
        "executor_commit": commit,
        "authorization_sha256": sha(autorizacion_raw),
        "operational_payload_sha256":
            contexto["operational_payload_sha256"],
        "visible_as_production": False,
        "ml_execution_allowed": False,
        "automatic_release": False,
    }


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--datos", required=True)
    parser.add_argument("--autorizacion")
    parser.add_argument("--firma")
    parser.add_argument("--pem")
    parser.add_argument("--quality")
    parser.add_argument("--quality-firma")
    parser.add_argument(
        "--ejecutar", action="store_true"
    )

    args = parser.parse_args()

    datos = json.loads(
        Path(args.datos).read_bytes()
    )

    if not args.ejecutar:
        contexto, _, configuraciones = preparar(
            datos, commit_actual()
        )

        resultado = {
            "status": "READY_FOR_QUALITY_REVIEW",
            "context": contexto,
            "configurations": configuraciones,
            "cloud_writes": False,
        }

    else:
        try:
            resultado = ejecutar(
                datos,
                Path(args.autorizacion).read_bytes(),
                Path(args.firma).read_bytes(),
                Path(args.pem).read_bytes(),
                Path(args.quality).read_bytes(),
                Path(args.quality_firma).read_bytes(),
            )
        except Exception as exc:
            resultado = {
                "status": "BLOCK_AND_RECOVER",
                "error_type": type(exc).__name__,
                "message": str(exc),
                "automatic_retry": False,
                "automatic_release": False,
                "visible_as_production": False,
                "ml_execution_allowed": False,
            }

    print(json.dumps(
        resultado, indent=2, default=str
    ))

    if resultado["status"] == "BLOCK_AND_RECOVER":
        raise SystemExit(2)


if __name__ == "__main__":
    main()
