"""Promotor CANDIDATO landing → Bronze oficial para cotizaciones (propuesta para pipeline-daniela).

Estado: CANDIDATO, no desplegado. Lo ejecuta la orquestación con su propia cuenta de servicio,
nunca la App. Completa el eslabón que falta entre `recibir_cotizaciones_landing.recibir_lote`
(la web deja el original en landing/<fuente>/ sin run_id) y `bvl-incremental-f8`, que exige un
lote Bronze oficial con manifiesto (ver `cotizaciones_gcs_f8_io.verify_context`).

Qué hace, todo create-only (if_generation_match=0) y verificado por generación + SHA-256:
1. Lee el objeto del landing fijado por generación y comprueba su SHA-256.
2. Repite la prevalidación oficial (`prevalidar_cotizaciones_lote.validate_bytes`).
3. Reserva el run_id en un claim (reintentos idempotentes: mismo preflight → mismo run_id).
   Convención observada en el run real F8: <fuente>-<fecha_lote>-<sha10>-<UTCts>Z.
4. Copia el original a gs://<bronze>/<fuente>/run_id=<run>/cotizaciones_<origen>_<YYYYMMDD>.json.
5. Escribe gs://<control>/manifests/bronze/<fuente>/run_id=<run>/manifest.json con el esquema que
   valida Silver (run_id, dataset, status, quality_approved, silver_consumption_allowed, files[]).
   `quality_approved`/`silver_consumption_allowed` son true SOLO si se fija una política recurrente
   aprobada por Quality (uri + generación + SHA) vigente para el dataset y el lote cumple sus límites;
   si no, status BRONZE_PENDIENTE_QUALITY y ambos false. Este módulo no firma ni aprueba nada.
6. Escribe el índice gs://<control>/index/landing/preflight_id=<id>.json → {run_id, manifest...},
   que la web lee (RUN_INDEX_URI_TEMPLATE) para seguir el lote sin intervención manual.
"""
from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timezone

from scripts.ingestion.prevalidar_cotizaciones_lote import InvalidBatch, validate_bytes

BRONZE = "bvl26-bronze-7f3a9c"
CONTROL = "bvl26-control-7f3a9c"
DATASETS = ("smv/cotizaciones", "bvl/cotizaciones")
RUN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{7,90}$")
HEX = re.compile(r"^[0-9a-f]{64}$")
SCHEMA_MANIFEST = "BVL-BRONZE-MANIFEST-RECURRENTE-CANDIDATO-v1"
SCHEMA_INDICE = "BVL-INDICE-LANDING-RUN-CANDIDATO-v1"
SCHEMA_POLITICA = "BVL-QUALITY-POLITICA-RECURRENTE-COTIZACIONES-v1"


class PromocionInvalida(ValueError):
    pass


def must(ok, motivo):
    if not ok:
        raise PromocionInvalida(motivo)


def _split(uri):
    must(isinstance(uri, str) and uri.startswith("gs://") and "/" in uri[5:], "URI GCS inválida")
    bucket, name = uri[5:].split("/", 1)
    must(bool(name) and "\\" not in name and "?" not in name and "#" not in name
         and all(p not in ("", ".", "..") for p in name.split("/")), "Objeto GCS no canónico")
    return bucket, name


def _gen(valor):
    must(type(valor) in (int, str) and str(valor).isdecimal() and int(valor) > 0, "Generación inválida")
    return int(valor)


def leer_fijado(client, uri, generation, sha256=None):
    """Bytes del objeto en la generación indicada; falla si cambió o si el SHA no coincide."""
    bucket, name = _split(uri)
    gen = _gen(generation)
    raw = client.bucket(bucket).blob(name, generation=gen).download_as_bytes(if_generation_match=gen)
    if sha256 is not None:
        must(isinstance(sha256, str) and HEX.fullmatch(sha256) is not None, "SHA-256 inválido")
        must(hashlib.sha256(raw).hexdigest() == sha256, "SHA-256 del objeto no coincide")
    return raw


def _leer_json(client, bucket, name):
    blob = client.bucket(bucket).get_blob(name)
    if blob is None:
        return None, None
    return json.loads(blob.download_as_bytes()), str(blob.generation)


def _crear(client, bucket, name, datos: bytes, content_type="application/json"):
    """Create-only. Si ya existe con el MISMO contenido (reintento) se acepta; si difiere, falla cerrado."""
    blob = client.bucket(bucket).blob(name)
    try:
        blob.upload_from_string(datos, content_type=content_type, if_generation_match=0)
        return str(blob.generation), False
    except Exception as exc:  # noqa: BLE001 - 412 PreconditionFailed
        if getattr(exc, "code", None) != 412 and type(exc).__name__ != "PreconditionFailed":
            raise
    existente = client.bucket(bucket).get_blob(name)
    must(existente is not None and existente.download_as_bytes() == datos,
         f"gs://{bucket}/{name} ya existe con contenido distinto")
    return str(existente.generation), True


def _json_bytes(doc):
    return json.dumps(doc, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")


def evaluar_politica(client, politica: dict | None, dataset: str, tam: int, registros: int, ahora: datetime):
    """(aprobado, detalle). La política la emite y fija Quality; aquí solo se aplican sus límites."""
    if not politica:
        return False, "Sin política recurrente de Quality fijada: el lote queda pendiente de aprobación."
    raw = leer_fijado(client, politica["uri"], politica["generation"], politica["sha256"])
    doc = json.loads(raw)
    must(doc.get("schema_version") == SCHEMA_POLITICA, "Política Quality con esquema desconocido")
    if doc.get("estado") != "APROBADA":
        return False, "La política recurrente no está APROBADA por Quality."
    if dataset not in (doc.get("datasets") or []):
        return False, f"La política no cubre {dataset}."
    vence = doc.get("vigente_hasta_utc")
    if not vence or datetime.fromisoformat(vence.replace("Z", "+00:00")) <= ahora:
        return False, "La política recurrente está vencida."
    if tam > int(doc.get("max_bytes_por_lote", 0)) or registros > int(doc.get("max_registros_por_lote", 0)):
        return False, "El lote excede los límites de la política recurrente."
    return True, f"Controles automáticos de la política {politica['uri']} cumplidos."


def promover(client, *, landing_uri: str, landing_generation, sha256: str | None = None,
             politica: dict | None = None, ahora: datetime | None = None,
             bronze=BRONZE, control=CONTROL) -> dict:
    ahora = ahora or datetime.now(timezone.utc)
    lb, ln = _split(landing_uri)
    must(lb == bronze and ln.startswith("landing/") and ln.endswith(".json"), "El objeto no está en el landing autorizado")
    raw = leer_fijado(client, landing_uri, landing_generation, sha256)
    sha = hashlib.sha256(raw).hexdigest()
    try:
        pre = validate_bytes(raw, filename=ln.rsplit("/", 1)[-1])
    except InvalidBatch as exc:
        raise PromocionInvalida(f"Prevalidación oficial rechazó el lote: {exc}") from exc
    dataset, pid = pre["fuente"], pre["preflight_id"]
    must(dataset in DATASETS and ln.startswith(f"landing/{dataset}/"), "Landing no coincide con la fuente real del contenido")

    indice_name = f"index/landing/preflight_id={pid}.json"
    indice, gen_ind = _leer_json(client, control, indice_name)
    if indice is not None:                                  # ya promovido: idempotente
        return dict(indice, estado="YA_PROMOVIDO", indice_uri=f"gs://{control}/{indice_name}", indice_generation=gen_ind)

    fecha = pre["fecha_max"].replace("-", "")
    claim_name = f"index/landing/preflight_id={pid}.claim.json"
    run_propuesto = f"{dataset.replace('/', '-')}-{fecha}-{sha[:10]}-{ahora:%Y%m%dT%H%M%SZ}"
    must(RUN.fullmatch(run_propuesto) is not None, "run_id generado inválido")
    claim = dict(schema_version=SCHEMA_INDICE, preflight_id=pid, run_id=run_propuesto, sha256=sha, creado_utc=ahora.isoformat())
    try:
        _crear(client, control, claim_name, _json_bytes(claim))
        run_id = run_propuesto
    except PromocionInvalida:                               # reintento: reutiliza el run_id reservado
        previo, _ = _leer_json(client, control, claim_name)
        must(previo is not None and previo.get("sha256") == sha, "Claim existente para otro contenido")
        run_id = previo["run_id"]

    origen = dataset.split("/", 1)[0]
    bronze_name = f"{dataset}/run_id={run_id}/cotizaciones_{origen}_{fecha}.json"
    bronze_gen, _ = _crear(client, bronze, bronze_name, raw)
    bronze_uri = f"gs://{bronze}/{bronze_name}"

    aprobado, detalle = evaluar_politica(client, politica, dataset, len(raw), pre["registros_recibidos"], ahora)
    manifest = dict(
        schema_version=SCHEMA_MANIFEST, run_id=run_id, dataset=dataset,
        status="BRONZE_COMPLETADO" if aprobado else "BRONZE_PENDIENTE_QUALITY",
        quality_approved=aprobado, silver_consumption_allowed=aprobado,
        files=[dict(uri=bronze_uri, generation=bronze_gen, sha256=sha, size_bytes=len(raw))],
        origen=dict(landing_uri=landing_uri, landing_generation=str(_gen(landing_generation)), preflight_id=pid,
                    prevalidacion={k: pre[k] for k in ("registros_recibidos", "claves_unicas_en_lote",
                                                       "duplicados_identicos_en_lote", "fecha_min", "fecha_max")}),
        politica_quality=dict(politica) if politica else None, control_quality=detalle,
        controles=["sha256_landing_fijado", "prevalidacion_oficial_f8", "create_only", "fuente_coincide_con_landing"],
        creado_utc=ahora.isoformat(), publicado=False)
    manifest_name = f"manifests/bronze/{dataset}/run_id={run_id}/manifest.json"
    manifest_bytes = _json_bytes(manifest)
    manifest_gen, _ = _crear(client, control, manifest_name, manifest_bytes)
    indice = dict(schema_version=SCHEMA_INDICE, preflight_id=pid, run_id=run_id, attempt_id=None, dataset=dataset,
                  bronze_uri=bronze_uri, bronze_generation=bronze_gen, status=manifest["status"],
                  quality_approved=aprobado, manifest_uri=f"gs://{control}/{manifest_name}",
                  manifest_generation=manifest_gen, manifest_sha256=hashlib.sha256(manifest_bytes).hexdigest(),
                  registros_recibidos=pre["registros_recibidos"], creado_utc=ahora.isoformat())
    gen_ind, _ = _crear(client, control, indice_name, _json_bytes(indice))   # punto de confirmación
    return dict(indice, estado="PROMOVIDO", indice_uri=f"gs://{control}/{indice_name}", indice_generation=gen_ind,
                control_quality=detalle)
