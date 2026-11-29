"""Promotor CANDIDATO landing → Bronze oficial para cotizaciones (propuesta para pipeline-daniela, v2).

Estado: CANDIDATO, no desplegado. Lo ejecuta la orquestación con su cuenta de servicio, nunca la App.
Completa el eslabón entre `recibir_cotizaciones_landing.recibir_lote` (la web deja el original en
landing/<fuente>/ sin run_id) y `bvl-incremental-f8`, que exige un lote Bronze oficial con manifiesto
(ver `cotizaciones_gcs_f8_io.verify_context`).

Correcciones v2 (revisión de Daniela y Liz, 2026-11-29):
- Candidato y manifiesto oficial SEPARADOS, ambos inmutables:
    manifests/bronze/<fuente>/run_id=<run>/candidate.json   siempre, nunca aprobado
    manifests/bronze/<fuente>/run_id=<run>/manifest.json    SOLO tras verificar la aprobación de Quality
  Nada se "actualiza": el oficial es un objeto nuevo que fija (uri + generación + SHA) el candidato.
- Reintentos idempotentes: el claim reserva run_id y `creado_utc`; todo documento se reconstruye solo
  con datos del claim y del contenido fijado, así que un reintento tras un fallo parcial produce los
  mismos bytes y el create-only lo acepta (contenido distinto → falla cerrado).
- `quality_approved=true` NO sale de que un JSON diga «APROBADA»: exige la política recurrente fijada
  (uri + generación + SHA) Y su firma, verificadas por el verificador de Quality (`verificador`, p. ej.
  sobre `f8_quality_verifier`/KMS), vinculada a emisor, versión y vigencia. Sin verificador → pendiente.
- El índice preflight → run_id es solo de IDENTIDAD (sin attempt_id ni estado): los intentos y estados
  se leen de los recibos de auditoría (Silver/Gold), que son los que cambian.
"""
from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timezone
from typing import Callable

from scripts.ingestion.prevalidar_cotizaciones_lote import InvalidBatch, validate_bytes

BRONZE = "bvl26-bronze-7f3a9c"
CONTROL = "bvl26-control-7f3a9c"
DATASETS = ("smv/cotizaciones", "bvl/cotizaciones")
RUN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{7,90}$")
HEX = re.compile(r"^[0-9a-f]{64}$")
SCHEMA_CANDIDATO = "BVL-BRONZE-CANDIDATE-CANDIDATO-v2"
SCHEMA_MANIFEST = "BVL-BRONZE-MANIFEST-RECURRENTE-CANDIDATO-v2"
SCHEMA_INDICE = "BVL-INDICE-LANDING-RUN-CANDIDATO-v2"
SCHEMA_POLITICA = "BVL-QUALITY-POLITICA-RECURRENTE-COTIZACIONES-v1"
Verificador = Callable[[bytes, bytes, dict], bool]     # (política, firma, política parseada) → firma válida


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


def _leer(client, bucket, name):
    blob = client.bucket(bucket).get_blob(name)
    if blob is None:
        return None, None
    raw = blob.download_as_bytes()
    return raw, str(blob.generation)


def _crear(client, bucket, name, datos: bytes, content_type="application/json"):
    """Create-only. Si ya existe con el MISMO contenido (reintento) se acepta; si difiere, falla cerrado."""
    blob = client.bucket(bucket).blob(name)
    try:
        blob.upload_from_string(datos, content_type=content_type, if_generation_match=0)
        return str(blob.generation)
    except Exception as exc:  # noqa: BLE001 - 412 PreconditionFailed
        if getattr(exc, "code", None) != 412 and type(exc).__name__ != "PreconditionFailed":
            raise
    raw, gen = _leer(client, bucket, name)
    must(raw == datos, f"gs://{bucket}/{name} ya existe con contenido distinto (no se sobrescribe)")
    return gen


def _bytes(doc):
    return json.dumps(doc, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")


def _ref(bucket, name, gen, raw):
    return dict(uri=f"gs://{bucket}/{name}", generation=str(gen), sha256=hashlib.sha256(raw).hexdigest())


def _rutas(dataset, run_id):
    base = f"manifests/bronze/{dataset}/run_id={run_id}/"
    return base + "candidate.json", base + "manifest.json"


# ------------------------------------------------------------------ aprobación Quality

def evaluar_politica(client, politica: dict | None, dataset: str, tam: int, registros: int, momento: datetime,
                     verificador: Verificador | None):
    """(aprobado, detalle, refs). Aprueba SOLO con política fijada + firma verificada por Quality."""
    if not politica:
        return False, "Sin política recurrente de Quality fijada: el lote queda como candidato.", None
    must(all(politica.get(k) for k in ("uri", "generation", "sha256", "signature_uri", "signature_generation",
                                        "signature_sha256")), "Referencia de política incompleta (falta su firma fijada)")
    raw = leer_fijado(client, politica["uri"], politica["generation"], politica["sha256"])
    firma = leer_fijado(client, politica["signature_uri"], politica["signature_generation"], politica["signature_sha256"])
    doc = json.loads(raw)
    must(doc.get("schema_version") == SCHEMA_POLITICA, "Política Quality con esquema desconocido")
    refs = {k: politica[k] for k in ("uri", "generation", "sha256", "signature_uri", "signature_generation", "signature_sha256")}
    if verificador is None:
        return False, "Firma de la política no verificada (sin verificador Quality configurado).", refs
    if verificador(raw, firma, doc) is not True:
        return False, "La firma de la política recurrente no es válida.", refs
    if doc.get("estado") != "APROBADA" or not doc.get("emitida_por") or not doc.get("version"):
        return False, "La política no está APROBADA o no declara emisor y versión.", refs
    if dataset not in (doc.get("datasets") or []):
        return False, f"La política no cubre {dataset}.", refs
    desde, hasta = doc.get("vigente_desde_utc"), doc.get("vigente_hasta_utc")
    try:
        vigente = datetime.fromisoformat(desde.replace("Z", "+00:00")) <= momento < datetime.fromisoformat(hasta.replace("Z", "+00:00"))
    except (AttributeError, ValueError):
        vigente = False
    if not vigente:
        return False, "La política recurrente no estaba vigente al recibir el lote.", refs
    if tam > int(doc.get("max_bytes_por_lote", 0)) or registros > int(doc.get("max_registros_por_lote", 0)):
        return False, "El lote excede los límites de la política recurrente.", refs
    return True, f"Política {doc['version']} de {doc['emitida_por']} verificada y vigente; controles cumplidos.", refs


def emitir_manifest_oficial(client, *, run_id: str, politica: dict | None, verificador: Verificador | None,
                            control=CONTROL) -> dict:
    """Crea el manifest.json oficial a partir del candidato fijado, SOLO si Quality lo aprueba.
    Determinista: mismos candidato + política → mismos bytes (reintentos seguros)."""
    must(RUN.fullmatch(run_id or "") is not None, "run_id inválido")
    dataset = next((d for d in DATASETS if run_id.startswith(d.replace("/", "-") + "-")), None)
    must(dataset is not None, "El run_id no indica el dataset")
    cand_name, man_name = _rutas(dataset, run_id)
    existente, gen_man = _leer(client, control, man_name)
    if existente is not None:
        return dict(estado="BRONZE_COMPLETADO", run_id=run_id, manifest=_ref(control, man_name, gen_man, existente))
    cand_raw, cand_gen = _leer(client, control, cand_name)
    must(cand_raw is not None, "No existe el candidato Bronze de ese run_id")
    cand = json.loads(cand_raw)
    momento = datetime.fromisoformat(cand["creado_utc"])
    tam, registros = cand["files"][0]["size_bytes"], cand["origen"]["prevalidacion"]["registros_recibidos"]
    aprobado, detalle, refs = evaluar_politica(client, politica, dataset, tam, registros, momento, verificador)
    if not aprobado:
        return dict(estado="BRONZE_PENDIENTE_QUALITY", run_id=run_id, detalle=detalle,
                    candidato=_ref(control, cand_name, cand_gen, cand_raw))
    manifest = dict(schema_version=SCHEMA_MANIFEST, run_id=run_id, dataset=dataset, status="BRONZE_COMPLETADO",
                    quality_approved=True, silver_consumption_allowed=True, files=cand["files"],
                    candidato=_ref(control, cand_name, cand_gen, cand_raw), politica_quality=refs,
                    control_quality=detalle, creado_utc=cand["creado_utc"], publicado=False)
    raw = _bytes(manifest)
    gen = _crear(client, control, man_name, raw)
    return dict(estado="BRONZE_COMPLETADO", run_id=run_id, manifest=_ref(control, man_name, gen, raw), detalle=detalle)


# ------------------------------------------------------------------ promoción

def promover(client, *, landing_uri: str, landing_generation, sha256: str | None = None,
             politica: dict | None = None, verificador: Verificador | None = None, ahora: datetime | None = None,
             bronze=BRONZE, control=CONTROL) -> dict:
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

    # 1. Claim: reserva run_id y creado_utc (base de todos los documentos → reintentos con bytes idénticos).
    claim_name = f"index/landing/preflight_id={pid}.claim.json"
    previo, _ = _leer(client, control, claim_name)
    if previo is None:
        ahora = (ahora or datetime.now(timezone.utc)).replace(microsecond=0)
        run_id = f"{dataset.replace('/', '-')}-{pre['fecha_max'].replace('-', '')}-{sha[:10]}-{ahora:%Y%m%dT%H%M%SZ}"
        must(RUN.fullmatch(run_id) is not None, "run_id generado inválido")
        claim = dict(schema_version=SCHEMA_INDICE, preflight_id=pid, run_id=run_id, sha256=sha, creado_utc=ahora.isoformat())
        try:
            _crear(client, control, claim_name, _bytes(claim))
        except PromocionInvalida:
            claim = None
        if claim is None:                                   # otra ejecución ganó la carrera
            previo, _ = _leer(client, control, claim_name)
    if previo is not None:
        claim = json.loads(previo)
        must(claim.get("sha256") == sha, "Claim existente para otro contenido")
    run_id, creado = claim["run_id"], claim["creado_utc"]

    # 2. Original en Bronze oficial (create-only; reintento con los mismos bytes se acepta).
    origen = dataset.split("/", 1)[0]
    bronze_name = f"{dataset}/run_id={run_id}/cotizaciones_{origen}_{pre['fecha_max'].replace('-', '')}.json"
    bronze_gen = _crear(client, bronze, bronze_name, raw)
    bronze_uri = f"gs://{bronze}/{bronze_name}"

    # 3. Candidato inmutable (nunca aprobado), solo con datos del claim y del contenido fijado.
    cand_name, _ = _rutas(dataset, run_id)
    candidato = dict(
        schema_version=SCHEMA_CANDIDATO, run_id=run_id, dataset=dataset, status="BRONZE_CANDIDATO",
        quality_approved=False, silver_consumption_allowed=False,
        files=[dict(uri=bronze_uri, generation=bronze_gen, sha256=sha, size_bytes=len(raw))],
        origen=dict(landing_uri=landing_uri, landing_generation=str(_gen(landing_generation)), preflight_id=pid,
                    prevalidacion={k: pre[k] for k in ("registros_recibidos", "claves_unicas_en_lote",
                                                       "duplicados_identicos_en_lote", "fecha_min", "fecha_max",
                                                       "monedas_bvl")}),
        controles=["sha256_landing_fijado", "prevalidacion_oficial_f8", "create_only", "fuente_coincide_con_landing"],
        creado_utc=creado, publicado=False)
    cand_raw = _bytes(candidato)
    cand_gen = _crear(client, control, cand_name, cand_raw)

    # 4. Índice de identidad (sin intentos ni estado: esos viven en los recibos de auditoría).
    indice = dict(schema_version=SCHEMA_INDICE, preflight_id=pid, run_id=run_id, dataset=dataset,
                  bronze_uri=bronze_uri, bronze_generation=bronze_gen, candidato=_ref(control, cand_name, cand_gen, cand_raw),
                  registros_recibidos=pre["registros_recibidos"], creado_utc=creado)
    indice_name = f"index/landing/preflight_id={pid}.json"
    gen_ind = _crear(client, control, indice_name, _bytes(indice))

    # 5. Manifest oficial solo si Quality lo aprueba (si no, queda el candidato y se aprueba después).
    oficial = emitir_manifest_oficial(client, run_id=run_id, politica=politica, verificador=verificador, control=control)
    return dict(indice, estado="PROMOVIDO", indice_uri=f"gs://{control}/{indice_name}", indice_generation=gen_ind,
                status=oficial["estado"], quality_approved=oficial["estado"] == "BRONZE_COMPLETADO",
                manifest=oficial.get("manifest"), control_quality=oficial.get("detalle"))
