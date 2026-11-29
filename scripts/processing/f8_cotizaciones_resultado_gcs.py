"""Recibo F8 Silver de solo staging. No firma ni publica versiones oficiales.

Crea UN resultado inmutable en Control: .../attempt_id=.../result.json.
No declara éxito hasta verificar por generación el mismo contenido escrito.
"""
from __future__ import annotations

import hashlib
import json
import re

CONTROL = "bvl26-control-7f3a9c"
SILVER = "bvl26-silver-7f3a9c"
RUN_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{7,90}$")
STATES = {"SIN_CAMBIOS", "STAGING_VALIDADO_NO_PUBLICADO", "BLOQUEADO_CORRECCIONES"}
SCHEMA = "BVL-F8-SILVER-COTIZACIONES-RESULTADO-CANDIDATO-v1"
MAX_RESULT_BYTES = 512 * 1024


class ResultadoNoAcreditado(ValueError):
    pass


def must(condition, reason):
    if not condition:
        raise ResultadoNoAcreditado(reason)


def expected_paths(run_id, attempt_id):
    must(isinstance(run_id, str) and RUN_RE.fullmatch(run_id) is not None,
         "run_id invalido")
    must(run_id != "bvl-bronze-inicial-20261125-001", "run_id historico bloqueado")
    must(isinstance(attempt_id, str) and RUN_RE.fullmatch(attempt_id) is not None,
         "attempt_id invalido")
    base = (f"gs://{CONTROL}/audit/silver/cotizaciones/"
            f"run_id={run_id}/attempt_id={attempt_id}/")
    stage = (f"gs://{SILVER}/staging/mercado_diario/cotizaciones/"
             f"run_id={run_id}/attempt_id={attempt_id}")
    return base, stage


def serialize_result(run_id, attempt_id, audit_prefix, stage_uri, report):
    """Valida estructura y produce JSON determinista. No opera con GCP."""
    expected_audit, expected_stage = expected_paths(run_id, attempt_id)
    must(audit_prefix == expected_audit, "audit_prefix fuera del intento")
    must(stage_uri.rstrip("/") == expected_stage, "staging fuera del intento")
    must(type(report) is dict and report.get("run") == run_id,
         "reporte sin run_id vinculado")
    estado = report.get("estado")
    must(estado in STATES, "estado no terminal permitido")
    must(report.get("publicado") is not True, "reporte no puede publicar")
    current = report.get("current")
    must(isinstance(current, str) and
         current.startswith(f"gs://{SILVER}/versions/mercado_diario/cotizaciones/version=") and
         "/../" not in current and "/./" not in current and "?" not in current,
         "Silver origen no es version oficial inmutable")
    if estado == "STAGING_VALIDADO_NO_PUBLICADO":
        must(report.get("stage") == expected_stage, "stage no coincide con intento")
        parts = report.get("particiones")
        must(type(parts) is list and bool(parts), "sin particiones validadas")
        for item in parts:
            must(type(item) is dict and isinstance(item.get("staging"), str)
                 and item["staging"].startswith(expected_stage + "/anio=")
                 and type(item.get("filas_staging")) is int and item["filas_staging"] > 0,
                 "particion staged invalida")
    else:
        must(not report.get("stage"), "estado sin cambios/bloqueado no puede declarar stage")
    dataset = report.get('dataset', 'smv/cotizaciones')
    must(dataset in ('smv/cotizaciones', 'bvl/cotizaciones'), 'dataset no ratificable')
    payload = {
        "schema_version": SCHEMA,
        "dataset": dataset,
        "silver_product": "mercado_diario/cotizaciones",
        "run_id": run_id,
        "attempt_id": attempt_id,
        "estado": estado,
        "publicado": False,
        "publicacion_quality_pendiente": estado == "STAGING_VALIDADO_NO_PUBLICADO",
        "audit_uri": expected_audit + "result.json",
        "stage_uri": expected_stage + "/" if estado == "STAGING_VALIDADO_NO_PUBLICADO" else None,
        "reporte_incremental": report,
    }
    try:
        raw = json.dumps(payload, sort_keys=True, separators=(",", ":"),
                         ensure_ascii=False, allow_nan=False).encode("utf-8")
    except (TypeError, ValueError, UnicodeError) as exc:
        raise ResultadoNoAcreditado("reporte no serializable") from exc
    must(len(raw) <= MAX_RESULT_BYTES, "reporte excede limite de tamano")
    return payload, raw


def persist_result(client, *, run_id, attempt_id, audit_prefix, stage_uri, report):
    """Create-only, verifica byte-a-byte por generación, falla cerrado.

    `client` es un google.cloud.storage.Client, o sustituto de pruebas offline.
    No firma: el consumidor Workflows/Quality debe verificar el recibo y su contexto.
    """
    payload, raw = serialize_result(run_id, attempt_id, audit_prefix, stage_uri, report)
    object_name = payload["audit_uri"].split(f"gs://{CONTROL}/", 1)[1]
    bucket = client.bucket(CONTROL)
    blob = bucket.blob(object_name)
    # Prohibir reintentos que puedan crear una segunda versión de la misma prueba.
    blob.upload_from_string(raw, content_type="application/json",
                            if_generation_match=0, retry=None)
    blob.reload(retry=None)
    gen = blob.generation
    must(gen is not None and str(gen).isdigit() and int(gen) > 0,
         "GCS no informo generacion")
    pinned = bucket.blob(object_name, generation=int(gen))
    received = pinned.download_as_bytes(if_generation_match=int(gen), retry=None)
    must(received == raw, "resultado persistido distinto del reporte")
    latest = bucket.blob(object_name)
    latest.reload(retry=None)
    must(str(latest.generation) == str(gen), "resultado cambio tras lectura")
    return {
        "run_id": run_id,
        "attempt_id": attempt_id,
        "estado": payload["estado"],
        "publicado": False,
        "audit_uri": payload["audit_uri"],
        "audit_generation": str(gen),
        "audit_sha256": hashlib.sha256(raw).hexdigest(),
        "stage_uri": payload["stage_uri"],
    }


def serialize_failure(run_id, attempt_id, audit_prefix, stage_uri, *, current, dataset, error):
    """Recibo de fallo informativo, INDEPENDIENTE de result.json.

    No concede un nuevo intento; Quality debe conciliar el lock y claim
    originales. Los errores no incluyen datos Bronze ni contenido sensible.
    """
    expected_audit, expected_stage = expected_paths(run_id, attempt_id)
    must(audit_prefix == expected_audit and stage_uri.rstrip('/') == expected_stage,
         'Intento de fallo fuera del alcance')
    must(dataset in ('bvl/cotizaciones', 'smv/cotizaciones'), 'Dataset invalido')
    must(type(current) is str and current.startswith(
        f'gs://{SILVER}/versions/mercado_diario/cotizaciones/version='),
        'Referencia Silver no oficial')
    must(isinstance(error, (Exception, SystemExit)), 'Error ausente')
    message = str(error).splitlines()[0][:200]
    base = f'gs://{CONTROL}/locks/recurrent/silver/cotizaciones/run_id={run_id}/'
    payload = {
        'schema_version': 'BVL-F8-ATTEMPT-FAILURE-CANDIDATO-v1',
        'estado': 'FALLO', 'publicado': False, 'requiere_conciliacion_quality': True,
        'run_id': run_id, 'attempt_id': attempt_id, 'dataset': dataset,
        'silver_version_uri': current,
        'audit_uri': expected_audit + 'failure.json',
        'stage_uri': expected_stage + '/',
        'active_lock_uri': base + 'active.json',
        'persistent_claim_uri': base + f'attempt_id={attempt_id}/claim.json',
        'error_type': type(error).__name__,
        'error_summary': message,
        'error_sha256': hashlib.sha256(str(error).encode('utf-8', errors='replace')).hexdigest(),
        'retries_automaticos': 0,
        'cleanup_automatico': False,
    }
    raw = json.dumps(payload, sort_keys=True, separators=(',', ':'),
                     ensure_ascii=False, allow_nan=False).encode('utf-8')
    must(len(raw) <= MAX_RESULT_BYTES, 'Recibo de fallo excesivo')
    return payload, raw


def persist_failure(client, *, run_id, attempt_id, audit_prefix, stage_uri,
                    current, dataset, error):
    """Create-only + verify generation. NO modifica active/claim/current ni stage.

    Si failure.json ya existe, falla cerrado (nunca se sobrescribe).
    El llamador mantiene el error original y deja la recuperacion a Quality.
    """
    payload, raw = serialize_failure(run_id, attempt_id, audit_prefix, stage_uri,
                                     current=current, dataset=dataset, error=error)
    name = payload['audit_uri'].split(f'gs://{CONTROL}/', 1)[1]
    bucket = client.bucket(CONTROL)
    blob = bucket.blob(name)
    blob.upload_from_string(raw, content_type='application/json',
                            if_generation_match=0, retry=None)
    blob.reload(retry=None)
    generation = blob.generation
    must(generation is not None and str(generation).isdigit() and int(generation) > 0,
         'Recibo sin generacion')
    verified = bucket.blob(name, generation=int(generation)).download_as_bytes(
        if_generation_match=int(generation), retry=None)
    must(verified == raw, 'Recibo de fallo no corresponde a bytes escritos')
    latest = bucket.blob(name)
    latest.reload(retry=None)
    must(str(latest.generation) == str(generation), 'Recibo de fallo cambiado')
    return {'estado': 'FALLO', 'publicado': False, 'requiere_conciliacion_quality': True,
            'audit_uri': payload['audit_uri'], 'audit_generation': str(generation),
            'audit_sha256': hashlib.sha256(raw).hexdigest(),
            'run_id': run_id, 'attempt_id': attempt_id}
