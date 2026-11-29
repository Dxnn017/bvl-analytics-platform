"""Preparador CANDIDATO del contexto de `bvl-incremental-f8` a partir del lote Bronze (sin GCP en pruebas).

Estado: CANDIDATO, no desplegado. Toma un run_id ya promovido a Bronze y, si Quality dejó sus
referencias firmadas para ese intento, construye el contexto `BVL-F8-COTIZACIONES-WORKFLOWS-CANDIDATO-v1`
y obtiene los job_args con `plan()` de pipeline-daniela (sin reescribir su lógica). No firma, no
autoriza y no inicia Dataproc: devuelve el argumento {mode, batch_id, job_args} que el workflow
orquestador pasa a `bvl-incremental-f8`. Si falta algo, devuelve PENDIENTE_* con lo que falta.

Rutas (todas observadas en la ejecución supervisada real del 2026-11-29 o en el contrato F8):
- Bronze manifest:  gs://<control>/manifests/bronze/<dataset>/run_id=<run>/manifest.json
- Registro Silver:  gs://<control>/version_registry/silver/mercado_diario/cotizaciones/current.json
- Contexto Quality: gs://<control>/events/approved/f8/supervised/silver/run_id=<run>/attempt_id=<att>/execution_context.json
- Autorización:     gs://<control>/authorizations/recurrent/silver/cotizaciones/run_id=<run>/attempt_id=<att>/authorization.json|.sig
"""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone

from scripts.processing import f8_cotizaciones_workflows_contrato as F8

CONTROL, SILVER = F8.CONTROL, F8.SILVER
PRODUCTO = F8.PRODUCT
REGISTRO = f"version_registry/silver/{PRODUCTO}/current.json"


def intento_para(ahora: datetime | None = None) -> str:
    """attempt_id como en el run real (silver-bvl-<UTC>Z); el batch_id de Dataproc es su versión en minúsculas."""
    return f"silver-bvl-{(ahora or datetime.now(timezone.utc)):%Y%m%dT%H%M%SZ}"


def dataset_de(run_id: str) -> str:
    for d in sorted(F8.DATASETS):
        if run_id.startswith(d.replace("/", "-") + "-"):
            return d
    raise ValueError("El run_id no indica el dataset (smv-cotizaciones-… o bvl-cotizaciones-…).")


def _ref(client, bucket, name):
    """(documento, {uri, generation, sha256}) o (None, None)."""
    blob = client.bucket(bucket).get_blob(name)
    if blob is None:
        return None, None
    raw = blob.download_as_bytes()
    return json.loads(raw), dict(uri=f"gs://{bucket}/{name}", generation=str(blob.generation),
                                 sha256=hashlib.sha256(raw).hexdigest())


def _existe(client, bucket, name):
    blob = client.bucket(bucket).get_blob(name)
    if blob is None:
        return None
    raw = blob.download_as_bytes()
    return dict(uri=f"gs://{bucket}/{name}", generation=str(blob.generation), sha256=hashlib.sha256(raw).hexdigest())


def preparar(client, *, run_id: str, attempt_id: str, ingestion_date: str | None = None,
             release: dict | None = None) -> dict:
    dataset = dataset_de(run_id)
    faltan = []
    man, man_ref = _ref(client, CONTROL, f"manifests/bronze/{dataset}/run_id={run_id}/manifest.json")
    if man is None:
        return dict(estado="PENDIENTE_BRONZE", run_id=run_id, faltan=["manifest Bronze"])
    if not (man.get("status") == "BRONZE_COMPLETADO" and man.get("quality_approved") is True
            and man.get("silver_consumption_allowed") is True):
        return dict(estado="PENDIENTE_QUALITY_BRONZE", run_id=run_id, faltan=["aprobación Quality del lote Bronze"])
    reg, reg_ref = _ref(client, CONTROL, REGISTRO)
    if reg is None:
        return dict(estado="PENDIENTE_SILVER_REGISTRO", run_id=run_id, faltan=["registro Silver current.json"])
    version = reg.get("version_id") or reg.get("version") or reg.get("current_version")
    smuri = reg.get("manifest_uri") or f"gs://{CONTROL}/manifests/silver/{PRODUCTO}/version_id={version}/manifest.json"
    sm_bucket, sm_name = smuri[5:].split("/", 1)
    sm_ref = _existe(client, sm_bucket, sm_name)
    if sm_ref is None:
        faltan.append("manifest Silver vigente")
    base = f"run_id={run_id}/attempt_id={attempt_id}/"
    qctx, qctx_ref = _ref(client, CONTROL, f"events/approved/f8/supervised/silver/{base}execution_context.json")
    auth = _existe(client, CONTROL, f"authorizations/recurrent/silver/cotizaciones/{base}authorization.json")
    sig = _existe(client, CONTROL, f"authorizations/recurrent/silver/cotizaciones/{base}authorization.sig")
    if qctx is None:
        faltan.append("contexto Quality aprobado (execution_context.json)")
    if auth is None or sig is None:
        faltan.append("autorización Quality firmada (authorization.json + .sig)")
    rel = None
    if release and release.get("manifest_uri"):
        rb, rn = release["manifest_uri"][5:].split("/", 1)
        r = _existe(client, rb, rn)
        rel = dict(commit=release.get("commit"), manifest_uri=r["uri"], generation=r["generation"], sha256=r["sha256"]) if r else None
    if rel is None:
        faltan.append("release Silver fijado (commit + manifest)")
    if faltan:
        return dict(estado="PENDIENTE_QUALITY_SILVER", run_id=run_id, attempt_id=attempt_id, faltan=faltan)

    contexto = dict(
        schema_version=F8.SCHEMA, run_id=run_id, attempt_id=attempt_id, dataset=dataset,
        ingestion_date=ingestion_date or datetime.now(timezone.utc).date().isoformat(),
        bronze=dict(input_uris=[f["uri"] for f in man["files"]], manifest_uri=man_ref["uri"],
                    manifest_generation=man_ref["generation"], manifest_sha256=man_ref["sha256"]),
        silver=dict(registry_uri=F8.REGISTRY, registry_generation=reg_ref["generation"], registry_sha256=reg_ref["sha256"],
                    version=version, version_uri=f"gs://{SILVER}/versions/{PRODUCTO}/version={version}/",
                    manifest_uri=sm_ref["uri"], manifest_generation=sm_ref["generation"], manifest_sha256=sm_ref["sha256"]),
        stage_uri=f"gs://{SILVER}/staging/{PRODUCTO}/{base}",
        audit_prefix=f"gs://{CONTROL}/audit/silver/cotizaciones/{base}",
        quality_context=qctx_ref, event_id=qctx.get("event_id"),
        quality_authorization=dict(uri=auth["uri"], generation=auth["generation"], sha256=auth["sha256"],
                                   signature_uri=sig["uri"], signature_generation=sig["generation"], signature_sha256=sig["sha256"]),
        release=rel)
    try:
        p = F8.plan(contexto)                  # validación + job_args del contrato de Daniela
    except F8.InvalidContext as exc:
        return dict(estado="CONTEXTO_INVALIDO", run_id=run_id, attempt_id=attempt_id, motivo=str(exc))
    return dict(estado="LISTO", run_id=run_id, attempt_id=attempt_id,
                argumento_f8=dict(mode="SILVER_STAGING", batch_id=attempt_id.lower(), job_args=p["job_args_candidate"]),
                audit_result_uri=p["audit_result_uri"], stage_uri=p["stage_uri"])


def solicitar_autorizacion(client, *, run_id: str, attempt_id: str, ahora: datetime | None = None) -> dict:
    """Deja (create-only) la solicitud que el proceso recurrente de Quality atiende para ESTE run/intento.
    Ruta candidata, a ratificar con Quality: requests/recurrent/silver/cotizaciones/run_id=/attempt_id=/request.json."""
    dataset = dataset_de(run_id)
    man, man_ref = _ref(client, CONTROL, f"manifests/bronze/{dataset}/run_id={run_id}/manifest.json")
    if man is None:
        return dict(estado="PENDIENTE_BRONZE", run_id=run_id)
    name = f"requests/recurrent/silver/cotizaciones/run_id={run_id}/attempt_id={attempt_id}/request.json"
    doc = dict(schema_version="BVL-F8-SOLICITUD-AUTORIZACION-CANDIDATO-v1", run_id=run_id, attempt_id=attempt_id,
               dataset=dataset, bronze_manifest=man_ref, solicitado_utc=(ahora or datetime.now(timezone.utc)).isoformat(),
               solicitante="bvl-ingesta-e2e", nota="Solicitud; no autoriza. Quality emite authorization.json/.sig.")
    raw = json.dumps(doc, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    blob = client.bucket(CONTROL).blob(name)
    try:
        blob.upload_from_string(raw, content_type="application/json", if_generation_match=0)
        return dict(estado="SOLICITADA", uri=f"gs://{CONTROL}/{name}", generation=str(blob.generation))
    except Exception as exc:  # noqa: BLE001 - 412: ya solicitada (reintento)
        if getattr(exc, "code", None) != 412 and type(exc).__name__ != "PreconditionFailed":
            raise
        return dict(estado="YA_SOLICITADA", uri=f"gs://{CONTROL}/{name}")


def resultado_silver(client, *, run_id: str, attempt_id: str) -> dict:
    """Recibo oficial del intento (result.json / failure.json); None si aún no existe."""
    base = f"audit/silver/cotizaciones/run_id={run_id}/attempt_id={attempt_id}/"
    for archivo in ("result.json", "failure.json"):
        doc, ref = _ref(client, CONTROL, base + archivo)
        if doc is not None:
            rep = doc.get("reporte_incremental") or {}
            return dict(estado=doc.get("estado"), publicado=False, recibo=ref,
                        conteos={k: rep.get(k) for k in ("filas_lote", "nuevas", "corregidas", "sin_cambio", "repetidas_lote")
                                 if rep.get(k) is not None})
    return dict(estado="SIN_RECIBO")
