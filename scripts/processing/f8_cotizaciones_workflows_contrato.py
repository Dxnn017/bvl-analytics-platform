#!/usr/bin/env python3
"""Contrato offline F8 Cotizaciones -> Workflows/Dataproc. NO inicia GCP ni autoriza ejecución.

La verificación criptográfica real de current/manifest/Quality, la persistencia de auditoría,
y la publicación no están implementadas aquí: las debe validar el mecanismo firmado Quality.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
from datetime import date
from pathlib import Path

SCHEMA = "BVL-F8-COTIZACIONES-WORKFLOWS-CANDIDATO-v1"
BRONZE = "bvl26-bronze-7f3a9c"
SILVER = "bvl26-silver-7f3a9c"
CONTROL = "bvl26-control-7f3a9c"
DATASET = "smv/cotizaciones"  # valor historico por defecto
DATASETS = frozenset({"smv/cotizaciones", "bvl/cotizaciones"})
PRODUCT = "mercado_diario/cotizaciones"
PROJECT = "bvl-analytics-2026"
REGION = "southamerica-west1"
SA = "sa-bvl-silver@bvl-analytics-2026.iam.gserviceaccount.com"
REGISTRY = f"gs://{CONTROL}/version_registry/silver/{PRODUCT}/current.json"
RUN_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{7,90}$")
SHA_PATTERN = re.compile(r"^[0-9a-f]{64}$")
VERSION_PATTERN = re.compile(r"^v[0-9A-Za-z_-]{3,160}$")

class InvalidContext(ValueError):
    pass

def require(ok: bool, reason: str) -> None:
    if not ok:
        raise InvalidContext(reason)

def obj(value, name):
    require(type(value) is dict, f"{name}: objeto requerido")
    return value

def sha(value, name):
    require(isinstance(value, str) and SHA_PATTERN.fullmatch(value) is not None,
            f"{name}: SHA-256 incorrecto")
    return value

def generation(value, name):
    require(type(value) in (int, str) and str(value).isascii() and str(value).isdecimal()
            and int(value) > 0, f"{name}: generación incorrecta")
    return str(value)

def path_parts(uri, bucket):
    require(isinstance(uri, str) and uri.startswith(f"gs://{bucket}/"), "bucket GCS no autorizado")
    path = uri[len(f"gs://{bucket}/"):]
    require(bool(path) and "\\" not in path and "?" not in path and "#" not in path,
            "ruta GCS inválida")
    require(all(p not in ("", ".", "..") for p in path.rstrip("/").split("/")),
            "ruta GCS ambigua")
    return path

def validate(context):
    c = obj(context, "contexto")
    require(c.get("schema_version") == SCHEMA, "schema_version no reconocido")
    run, attempt = c.get("run_id"), c.get("attempt_id")
    require(isinstance(run, str) and RUN_PATTERN.fullmatch(run) is not None,
            "run_id inválido")
    require(run != "bvl-bronze-inicial-20261125-001", "run_id histórico prohibido")
    require(isinstance(attempt, str) and RUN_PATTERN.fullmatch(attempt) is not None,
            "attempt_id inválido")
    dataset = c.get("dataset")
    require(isinstance(dataset, str) and dataset in DATASETS, "dataset fuera de alcance")
    day = c.get("ingestion_date")
    require(type(day) is str, "ingestion_date requerido")
    try:
        require(date.fromisoformat(day).isoformat() == day, "fecha inválida")
    except ValueError as exc:
        raise InvalidContext("fecha inválida") from exc
    b = obj(c.get("bronze"), "bronze")
    inputs = b.get("input_uris")
    require(isinstance(inputs, list) and 0 < len(inputs) <= 1000 and
            len(inputs) == len(set(x for x in inputs if isinstance(x, str))),
            "inventario Bronze inválido o duplicado")
    prefix = f"{dataset}/run_id={run}/"
    for uri in inputs:
        p = path_parts(uri, BRONZE)
        require(p.startswith(prefix) and p.endswith(".json") and not p.startswith("landing/"),
                "entrada no oficial o fuera del lote")
    expected_manifest = (f"gs://{CONTROL}/manifests/bronze/{dataset}/"
                         f"run_id={run}/manifest.json")
    require(b.get("manifest_uri") == expected_manifest, "manifest Bronze fuera del run")
    generation(b.get("manifest_generation"), "Bronze manifest")
    sha(b.get("manifest_sha256"), "Bronze manifest")

    s = obj(c.get("silver"), "silver")
    require(s.get("registry_uri") == REGISTRY, "registro Silver no oficial")
    generation(s.get("registry_generation"), "Silver registro")
    sha(s.get("registry_sha256"), "Silver registro")
    ver = s.get("version")
    require(isinstance(ver, str) and VERSION_PATTERN.fullmatch(ver) is not None,
            "versión Silver inválida")
    expected_version = f"gs://{SILVER}/versions/{PRODUCT}/version={ver}/"
    require(s.get("version_uri") == expected_version, "directorio Silver no versionado")
    smuri = s.get("manifest_uri")
    require(isinstance(smuri, str), "manifest Silver requerido")
    silver_prefix = f"gs://{SILVER}/versions/{PRODUCT}/version={ver}/"
    control_prefix = f"gs://{CONTROL}/manifests/silver/"
    require(smuri.startswith(silver_prefix) or smuri.startswith(control_prefix),
            "manifest Silver fuera de rutas conocidas")
    bucket = SILVER if smuri.startswith(silver_prefix) else CONTROL
    path_parts(smuri, bucket)
    require(smuri.endswith(".json"), "manifest Silver inválido")
    generation(s.get("manifest_generation"), "Silver manifest")
    sha(s.get("manifest_sha256"), "Silver manifest")

    stage = (f"gs://{SILVER}/staging/{PRODUCT}/"
             f"run_id={run}/attempt_id={attempt}/")
    audit = (f"gs://{CONTROL}/audit/silver/cotizaciones/"
             f"run_id={run}/attempt_id={attempt}/")
    require(c.get("stage_uri") == stage, "staging fuera del intento")
    require(c.get("audit_prefix") == audit, "auditoría fuera del intento")
    # El evento Quality F8 es una referencia externa al contrato historico.
    # Si existe, solo se acepta la ruta de eventos aprobados y se exige pin.
    quality = c.get('quality_context')
    if quality is not None:
        quality = obj(quality, 'quality_context')
        quri = quality.get('uri')
        qpath = path_parts(quri, CONTROL)
        require(qpath.startswith('events/approved/') and qpath.endswith('.json'),
                'quality_context fuera de eventos aprobados')
        generation(quality.get('generation'), 'quality_context generation')
        sha(quality.get('sha256'), 'quality_context sha256')
    # Cierre recurrente: presencia y formato de las referencias firmadas.
    qa = c.get('quality_authorization')
    if qa is not None:
        qa = obj(qa, 'quality_authorization')
        expected_auth = (f'gs://{CONTROL}/authorizations/recurrent/silver/cotizaciones/'
                         f'run_id={run}/attempt_id={attempt}/')
        require(set(qa) == {'uri', 'generation', 'sha256', 'signature_uri',
                             'signature_generation', 'signature_sha256'},
                'referencias Quality incompletas')
        require(qa['uri'] == expected_auth + 'authorization.json' and
                qa['signature_uri'] == expected_auth + 'authorization.sig',
                'autorizacion Quality fuera del intento')
        for k in ('generation', 'signature_generation'):
            generation(qa[k], k)
        for k in ('sha256', 'signature_sha256'):
            sha(qa[k], k)
        require(isinstance(c.get('event_id'), str) and RUN_PATTERN.fullmatch(c['event_id']) is not None,
                'event_id requerido')
        release = obj(c.get('release'), 'release')
        require(set(release) == {'commit','manifest_uri','generation','sha256'},
                'release incompleto')
        require(isinstance(release['commit'], str) and
                re.fullmatch(r'[a-f0-9]{40}', release['commit']) is not None,
                'commit release inválido')
        path_parts(release['manifest_uri'], CONTROL)
        generation(release['generation'], 'release generation')
        sha(release['sha256'], 'release sha256')
        require(quality is not None, 'quality_context aprobado requerido')
    return c

def plan(context):
    c = validate(context)
    b, s = c["bronze"], c["silver"]
    args = ["--bronze", *b["input_uris"],
            "--ingestion-date", c["ingestion_date"],
            "--run-id", c["run_id"],
            "--attempt-id", c["attempt_id"],
            "--bronze-manifest-uri", b["manifest_uri"],
            "--bronze-manifest-generation", str(b["manifest_generation"]),
            "--bronze-manifest-sha256", b["manifest_sha256"],
            "--current", s["version_uri"],
            "--stage-root", c["stage_uri"],
            "--audit-prefix", c["audit_prefix"]]
    quality = c.get('quality_context')
    if quality:
        args += ['--f8-context-uri', quality['uri'],
                 '--f8-context-generation', str(quality['generation']),
                 '--f8-context-sha256', quality['sha256']]
    qa = c.get('quality_authorization')
    if qa:
        args.extend([
            '--quality-authorization-uri', qa['uri'],
            '--quality-authorization-generation', str(qa['generation']),
            '--quality-authorization-sha256', qa['sha256'],
            '--quality-signature-uri', qa['signature_uri'],
            '--quality-signature-generation', str(qa['signature_generation']),
            '--quality-signature-sha256', qa['signature_sha256'],
            '--silver-registry-generation', str(s['registry_generation']),
            '--silver-registry-sha256', s['registry_sha256'],
            '--silver-manifest-uri', s['manifest_uri'],
            '--silver-manifest-generation', str(s['manifest_generation']),
            '--silver-manifest-sha256', s['manifest_sha256']])
    return {
        "schema_version": SCHEMA,
        "dataset": c["dataset"],
        "estado": "CANDIDATO_NO_AUTORIZA_EJECUCION",
        "ready_for_cloud": False,
        "project": PROJECT,
        "region": REGION,
        "runtime": "2.2 LTS (validar versión exacta del release)",
        "service_account": SA,
        "entrypoint": "scripts/processing/cotizaciones_incremental_desde_bronze.py",
        "py_files": ["scripts/ingestion/prevalidar_cotizaciones_lote.py",
                     "scripts/processing/cotizaciones_gcs_f8_io.py",
                     "scripts/processing/f8_cotizaciones_resultado_gcs.py",
                     "scripts/processing/f8_cotizaciones_preclaim_candidato.py",
                     "scripts/processing/f8_cotizaciones_workflows_contrato.py",
                     "scripts/processing/f8_quality_verifier.py",
                     "scripts/processing/f8_silver_provenance_v2.py",
                     "scripts/processing/f8_silver_mixed_contract.py"],
        "files": ["scripts/processing/f8_quality_trust_candidato.json (SOLO ratificado Quality)"],
        "python_dependencies": ["pyspark (runtime Dataproc)", "google-cloud-storage",
                                "google-cloud-kms", "cryptography"],
        "job_args_candidate": args,
        "verified_refs_required_by_quality": {
            "silver_registry": {
                "uri": s["registry_uri"], "generation": str(s["registry_generation"]),
                "sha256": s["registry_sha256"]},
            "silver_manifest": {
                "uri": s["manifest_uri"], "generation": str(s["manifest_generation"]),
                "sha256": s["manifest_sha256"]},
            "bronze_manifest": {
                "uri": b["manifest_uri"], "generation": str(b["manifest_generation"]),
                "sha256": b["manifest_sha256"]}
        },
        "stage_uri": c["stage_uri"], "audit_prefix": c["audit_prefix"],
        "audit_result_uri": c["audit_prefix"] + "result.json",
        "active_lock_v3_uri": (f"gs://{CONTROL}/locks/recurrent/silver/cotizaciones/"
                               f"run_id={c['run_id']}/active.json"),
        "persistent_claim_v3_uri": (f"gs://{CONTROL}/locks/recurrent/silver/cotizaciones/"
                                    f"run_id={c['run_id']}/attempt_id={c['attempt_id']}/claim.json"),
        "exclusion_contract": "BVL-F8-EXCLUSION-CONTRACT-v3",
        "audit_result_schema": "BVL-F8-SILVER-COTIZACIONES-RESULTADO-CANDIDATO-v1",
        "workflow_result_rule": "Confirmar job + leer result.json por generacion y SHA; fallo sin recibo = FALLO",
        "output_states_candidate": ["SIN_CAMBIOS", "STAGING_VALIDADO_NO_PUBLICADO",
                                    "BLOQUEADO_CORRECCIONES", "FALLO"],
        "quality_release_required": True,
        "publication_allowed": False,
        "pending": ["Ratificar comprobaciones F6 oficiales con Quality (registro no tiene firma independiente)",
                    "Ratificación oficial trust Quality, KMS y exclusión V3 en IAM",
                    "Liberación supervisada de active.json, reconciliación previa y aprobación independiente (Quality)",
                    "Validación semántica de aprobación Quality histórica (Quality)",
                    "Acreditar el quality_context firmado y las referencias de evento aprobado",
                    "validar recepción, integridad y generacion del resultado en GCS real",
                    "empaquetado/acreditación SHA del entrypoint y py-files para Dataproc"],
    }

def parse_local_result(run_id, output, returncode):
    """Interpretación candidata de logs; NO es confirmación de Workflows ni GCS."""
    require(type(output) is str and type(returncode) is int, "salida inválida")
    markers = [line[10:] for line in output.splitlines() if line.startswith("F8_RESULT|")]
    if not markers:
        return {"run_id": run_id, "estado": "FALLO", "codigo_propuesto": 50,
                "publicado": False, "motivo": "SIN_RESULTADO_F8"}
    require(len(markers) == 1, "marcadores F8 repetidos")
    payload = json.loads(markers[0])
    require(type(payload) is dict and payload.get("run_id") == run_id,
            "resultado para otro run_id")
    status = payload.get("estado")
    require(status in {"SIN_CAMBIOS", "STAGING_VALIDADO_NO_PUBLICADO",
                       "BLOQUEADO_CORRECCIONES"}, "estado no reconocido")
    require(payload.get("publicado") is False, "publicación no autorizada")
    if status == "BLOQUEADO_CORRECCIONES" and returncode != 0:
        proposed = 20
    elif status in ("SIN_CAMBIOS", "STAGING_VALIDADO_NO_PUBLICADO") and returncode == 0:
        proposed = 0
    else:
        return {"run_id": run_id, "estado": "FALLO", "codigo_propuesto": 50,
                "publicado": False, "motivo": "RESULTADO_Y_EXIT_NO_COINCIDEN"}
    return {"run_id": run_id, "estado": status, "codigo_propuesto": proposed,
            "publicado": False, "resultado_local": payload}

def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--context", required=True, type=Path, help="JSON de contexto de prueba local; no autorización")
    args = ap.parse_args(argv)
    context = json.loads(args.context.read_text(encoding="utf-8"))
    print(json.dumps(plan(context), ensure_ascii=False, indent=2, sort_keys=True))

if __name__ == "__main__":
    main()
