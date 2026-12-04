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


def intento(etapa: str, ahora: datetime | None = None) -> str:
    """Intentos distintos por etapa bajo el MISMO run_id: silver-bvl-…, gold-bvl-…, ml-bvl-… (autorizaciones separadas)."""
    if etapa not in ("silver", "gold", "ml"):
        raise ValueError("Etapa desconocida")
    return f"{etapa}-bvl-{(ahora or datetime.now(timezone.utc)):%Y%m%dT%H%M%SZ}"


def _pinned_json(client, uri: str):
    bucket, name = uri[5:].split("/", 1)
    doc, ref = _ref(client, bucket, name)
    return doc, ref


def _leer_fijado(client, uri: str):
    """(raw, doc, {uri, generation, sha256}) leyendo los bytes FIJADOS a la generación observada; (None,)*3 si no existe."""
    raw, _, ref = _leer_bytes(client, uri)
    return (None, None, None) if raw is None else (raw, json.loads(raw), ref)


def _firma_quality(client, uri_doc: str, uri_firma: str, raw: bytes, doc: dict, verificador) -> tuple[list, dict | None]:
    """Acredita el control de Quality: firma presente y verificada (verificador(raw, firma, doc) is True)."""
    if verificador is None:
        return ["sin verificador de firma Quality configurado (VERIFICADOR_QUALITY)"], None
    firma, _, sig_ref = _leer_bytes(client, uri_firma)
    if firma is None:
        return ["falta la firma de Quality"], None
    try:
        valido = verificador(raw, firma, doc) is True
    except Exception as exc:  # noqa: BLE001 - un verificador que falla nunca aprueba
        return [f"error del verificador Quality: {type(exc).__name__}"], sig_ref
    return ([] if valido else ["firma de Quality inválida"]), sig_ref


def _leer_bytes(client, uri: str):
    bucket, name = uri[5:].split("/", 1)
    blob = client.bucket(bucket).get_blob(name)
    if blob is None:
        return None, None, None
    gen = blob.generation
    raw = client.bucket(bucket).blob(name, generation=gen).download_as_bytes(if_generation_match=gen)
    return raw, None, dict(uri=uri, generation=str(gen), sha256=hashlib.sha256(raw).hexdigest())


def verificar_publicacion_silver(client, *, run_id: str, plantilla: str, verificador=None) -> dict:
    """Publicación Silver OFICIAL de Quality para el run. Acredita el control, no solo la existencia:
    - recibo (uri de la plantilla) con este run_id exacto, publicado True, emitido por Quality y una versión Silver;
    - esa versión es la vigente en el registro Silver;
    - firma `<recibo>.sig` verificada con el verificador de Quality (VERIFICADOR_QUALITY).
    Devuelve las referencias fijadas (generación + SHA) del recibo, la firma y el registro."""
    if not plantilla:
        return dict(estado="SIN_CONFIGURAR", motivo="Falta la ruta del recibo de publicación Silver (a ratificar con Quality).")
    uri = plantilla.replace("{run_id}", run_id)
    raw, doc, ref = _leer_fijado(client, uri)
    if doc is None:
        return dict(estado="PENDIENTE", motivo="Sin recibo de publicación Silver para este run_id.")
    version = doc.get("silver_version") or doc.get("version_id")
    fallas = [m for ok, m in ((doc.get("run_id") == run_id, "run_id distinto"),
                              (doc.get("publicado") is True, "publicado no es true"),
                              (bool(doc.get("emitida_por")), "sin emitida_por (Quality)"),
                              (isinstance(version, str) and version.startswith("v"), "sin versión Silver válida")) if not ok]
    reg, reg_ref = _ref(client, CONTROL, REGISTRO)
    vigente = (reg or {}).get("version_id") or (reg or {}).get("version")
    if not fallas and vigente != version:
        fallas.append("la versión publicada no es la vigente en el registro Silver")
    fallas_firma, sig_ref = _firma_quality(client, uri, uri + ".sig", raw, doc, verificador)
    fallas += fallas_firma
    if fallas:
        return dict(estado="NO_VERIFICADO", motivo="; ".join(fallas), recibo=ref, firma=sig_ref)
    return dict(estado="VERIFICADO", run_id=run_id, silver_version=version, recibo=ref, firma=sig_ref, registro=reg_ref,
                emitida_por=doc.get("emitida_por"))


GOLD_PLANTILLA = f"gs://{CONTROL}/audit/gold/run_id={{run_id}}/resultado_run.json"
GOLD_EXIGIDOS = ("quality_verified", "bigquery_committed", "reconciliation_verified", "visible_as_production")


def estado_bronze(client, *, run_id: str) -> dict:
    """Para reanudar: ¿Quality ya aprobó el Bronze de este run (existe el manifest oficial)?"""
    dataset = dataset_de(run_id)
    base = f"manifests/bronze/{dataset}/run_id={run_id}/"
    man = _existe(client, CONTROL, base + "manifest.json")
    if man is not None:
        return dict(estado="BRONZE_COMPLETADO", run_id=run_id, quality_approved=True, manifest=man)
    cand = _existe(client, CONTROL, base + "candidate.json")
    return dict(estado="BRONZE_PENDIENTE_QUALITY" if cand else "SIN_BRONZE", run_id=run_id, quality_approved=False, candidato=cand)


def ultimo_intento_silver(client, *, run_id: str) -> dict:
    """Último recibo Silver del run (cualquier intento), para NO repetir Silver al reanudar.
    result.json prevalece sobre failure.json del mismo intento; entre intentos, el de mayor generación."""
    base = f"audit/silver/cotizaciones/run_id={run_id}/"
    intentos = sorted({b.name[len(base):].split("/", 1)[0].removeprefix("attempt_id=")
                       for b in client.list_blobs(CONTROL, prefix=base) if b.name[len(base):].startswith("attempt_id=")})
    recibos = []
    for att in intentos:
        r = resultado_silver(client, run_id=run_id, attempt_id=att)
        if r["estado"] != "SIN_RECIBO":
            recibos.append(dict(r, attempt_id=att))
    if not recibos:
        return dict(estado="SIN_INTENTOS", run_id=run_id)
    ultimo = max(recibos, key=lambda x: int(x["recibo"]["generation"]))
    return dict(ultimo, run_id=run_id, intentos=len(recibos))


GOLD_PRODUCTOS = ("mercado_valor_diario", "actividad_sab_diaria", "empresa_trimestre")


def _fallas_etiquetas(rep: dict, aplicada, etiquetas: dict) -> list:
    """Las TRES etiquetas version_gold deben coincidir con lo que declara el resultado final de Gold.
    Regla de Gold T22 (versiones_esperadas/verificar_etiquetas de Piero): solo el producto del lote
    (`product`, hoy mercado_valor_diario) recibe la versión aplicada; los otros dos conservan
    `previous_gold_version`. Si el resultado declara versiones por producto (applied_versions o
    candidate_versions), se exigen exactamente esas."""
    producto = rep.get("product") or "mercado_valor_diario"
    if producto not in GOLD_PRODUCTOS:
        return [f"producto Gold desconocido: {producto}"]
    if not isinstance(aplicada, str) or not aplicada:
        return ["sin applied_gold_version"]
    declaradas = rep.get("applied_versions") or rep.get("candidate_versions")
    if isinstance(declaradas, dict):
        esperado = {p: declaradas.get(p) for p in GOLD_PRODUCTOS}
        if esperado[producto] != aplicada:
            return [f"applied_gold_version no coincide con la versión declarada para {producto}"]
    else:
        anterior = rep.get("previous_gold_version")
        if not isinstance(anterior, str) or not anterior:
            return ["sin previous_gold_version ni versiones por producto para verificar las tres etiquetas"]
        esperado = {p: (aplicada if p == producto else anterior) for p in GOLD_PRODUCTOS}
    return [f"etiqueta version_gold de {p} = {etiquetas.get(p)!r}, se esperaba {v!r}"
            for p, v in esperado.items() if etiquetas.get(p) != v]


def verificar_resultado_gold(client, *, run_id: str, attempt_id: str | None, etiquetas: dict, plantilla: str = GOLD_PLANTILLA) -> dict:
    """Resultado FINAL de Gold leído del archivo create-only (no del valor que devuelva el workflow:
    caller_supplied_status_trusted=false). Exige status PUBLISHED, run_id y attempt_id exactos, booleanos
    `is True` y que las etiquetas version_gold de los TRES productos coincidan con el resultado
    (_fallas_etiquetas)."""
    doc, ref = _pinned_json(client, plantilla.replace("{run_id}", run_id))
    if doc is None:
        return dict(estado="PENDIENTE", motivo="Sin resultado final de Gold para este run_id.")
    rep = doc.get("report", doc)
    aplicada = rep.get("applied_gold_version")
    # Sin attempt_id (reanudación): se acepta el intento que declara el resultado final create-only,
    # siempre que sea un intento Gold; el resto de las reglas no cambia.
    attempt_ok = rep.get("attempt_id") == attempt_id if attempt_id else str(rep.get("attempt_id", "")).startswith("gold-")
    attempt_id = attempt_id or rep.get("attempt_id")
    fallas = [m for ok, m in ((rep.get("run_id") == run_id, "run_id distinto"),
                              (attempt_ok, "attempt_id distinto"),
                              (rep.get("status") == "PUBLISHED", "status no es PUBLISHED")) if not ok]
    fallas += [f"{k} no es true" for k in GOLD_EXIGIDOS if rep.get(k) is not True]
    fallas += _fallas_etiquetas(rep, aplicada, etiquetas)
    if fallas:
        return dict(estado="NO_VERIFICADO", motivo="; ".join(fallas), resultado=ref)
    return dict(estado="VERIFICADO", run_id=run_id, attempt_id=attempt_id, applied_gold_version=aplicada,
                versiones_gold=etiquetas, resultado=ref, ml_execution_allowed=rep.get("ml_execution_allowed") is True,
                metrics=rep.get("metrics") or {})


def verificar_autorizacion_ml(client, *, run_id: str, attempt_id: str, verificador=None,
                              ahora: datetime | None = None) -> dict:
    """ML requiere autorización SEPARADA de Quality para (run_id, intento ML). Acredita el control, no solo la
    existencia de authorization.json/.sig:
    - run_id y attempt_id exactos, etapa "ml", decision "AUTORIZADA", emitida_por, vigente (valida_hasta);
    - enable_final_gold_write es false (el workflow nunca publica; la publicación final es otra autorización);
    - `solicitud.sha256` = SHA de la solicitud create-only de este intento (que fija resultado Gold y paquete ML);
    - firma authorization.sig verificada con el verificador de Quality (VERIFICADOR_QUALITY)."""
    base = f"gs://{CONTROL}/authorizations/ml/run_id={run_id}/attempt_id={attempt_id}/"
    raw, doc, ref = _leer_fijado(client, base + "authorization.json")
    if doc is None:
        return dict(estado="PENDIENTE_AUTORIZACION_ML", run_id=run_id, attempt_id=attempt_id)
    _, sol_ref = _ref(client, CONTROL, f"requests/recurrent/ml/run_id={run_id}/attempt_id={attempt_id}/request.json")
    ahora = ahora or datetime.now(timezone.utc)
    try:
        vigente = datetime.fromisoformat(str(doc.get("valida_hasta")).replace("Z", "+00:00")) > ahora
    except ValueError:
        vigente = False
    fallas = [m for ok, m in (
        (doc.get("run_id") == run_id, "run_id distinto"),
        (doc.get("attempt_id") == attempt_id, "attempt_id distinto"),
        (doc.get("etapa") == "ml", "etapa no es ml"),
        (doc.get("decision") == "AUTORIZADA", "decision no es AUTORIZADA"),
        (bool(doc.get("emitida_por")), "sin emitida_por (Quality)"),
        (vigente, "autorización vencida o sin valida_hasta"),
        (doc.get("enable_final_gold_write") is False, "enable_final_gold_write debe ser false"),
        (sol_ref is not None, "no existe la solicitud ML de este intento"),
        (sol_ref is not None and (doc.get("solicitud") or {}).get("sha256") == sol_ref["sha256"],
         "la autorización no corresponde a la solicitud (sha256)")) if not ok]
    fallas_firma, sig_ref = _firma_quality(client, base + "authorization.json", base + "authorization.sig", raw, doc, verificador)
    fallas += fallas_firma
    if fallas:
        return dict(estado="NO_AUTORIZADO", motivo="; ".join(fallas), run_id=run_id, attempt_id=attempt_id,
                    authorization=ref, signature=sig_ref)
    return dict(estado="AUTORIZADO_VERIFICADO", run_id=run_id, attempt_id=attempt_id, authorization=ref,
                signature=sig_ref, solicitud=sol_ref, emitida_por=doc.get("emitida_por"))


def paquete_ml_desde_manifiesto(client, manifiesto_uri: str) -> dict:
    """Fija el paquete ML desde su MANIFIESTO_RELEASE_ML.json publicado (generación + SHA): commit, SHA de los
    archivos y de CADA módulo. El ejecutor compara esos SHA con el código que realmente ejecuta."""
    raw, doc, ref = _leer_fijado(client, manifiesto_uri)
    if doc is None or not isinstance(doc.get("modulos"), dict):
        raise ValueError(f"Manifiesto del paquete ML inválido o inexistente: {manifiesto_uri}")
    return dict(commit=doc.get("commit"), manifiesto=ref, archivos=doc.get("archivos"), modulos=doc["modulos"])


def modelo_para_solicitud(client, *, run_id: str, attempt_id: str, modelo_uri: str, version: str) -> dict:
    """Fija el modelo exacto en la solicitud: carga (uri + huella de todos sus objetos) o entrenamiento
    (destino calculado como en el ejecutor)."""
    from scripts.integration.ejecucion_ml import destino_modelo, huella_objetos
    if modelo_uri:
        huella = huella_objetos(client, modelo_uri)
        if not huella["objetos"]:
            raise ValueError(f"El modelo no existe en GCS: {modelo_uri}")
        return dict(modo="carga", uri=modelo_uri.rstrip("/"), version=version, huella=huella)
    return dict(modo="entrenamiento", version=version, uri_destino=destino_modelo(version, run_id, attempt_id))


def checkpoint_para_publicacion(client, *, run_id: str, intento_procesamiento: str) -> dict:
    """Fija el checkpoint de staging que se autoriza a publicar: result.json y reporte.json del intento de
    procesamiento (generación + SHA) y la huella actual de su Parquet, que debe coincidir con la registrada."""
    from scripts.integration.ejecucion_ml import huella_objetos
    base = f"gs://{CONTROL}/audit/ml/run_id={run_id}/attempt_id={intento_procesamiento}/"
    _, res, rref = _leer_fijado(client, base + "result.json")
    _, chk, pref = _leer_fijado(client, base + "reporte.json")
    if res is None or chk is None:
        raise ValueError("El intento de procesamiento no tiene checkpoint completo (result.json y reporte.json).")
    if res.get("estado") != "PROCESADO" or res.get("run_id") != run_id:
        raise ValueError("El intento de procesamiento no terminó en PROCESADO para este run_id.")
    huella = huella_objetos(client, chk["predicciones_uri"])
    registrada = chk.get("huella_predicciones") or {}
    if (huella["objetos"], huella["sha256"]) != (registrada.get("objetos"), registrada.get("sha256")):
        raise ValueError("El Parquet de predicciones cambió desde el procesamiento.")
    return dict(attempt_id=intento_procesamiento, result=rref, reporte=pref, predicciones=huella)


def solicitar_autorizacion_ml(client, *, run_id: str, attempt_id: str, gold: dict, paquete: dict | None,
                              ahora: datetime | None = None, publicar: bool = False, modelo: dict | None = None,
                              checkpoint: dict | None = None) -> dict:
    """Solicitud create-only para que Quality autorice ESTE intento ML (el resultado Gold no autoriza ML:
    ml_requires_separate_authorization). Fija el resultado Gold verificado, sus versiones y el paquete ML.
    La autorización debe citar el sha256 de esta solicitud (verificar_autorizacion_ml)."""
    if gold.get("estado") != "VERIFICADO":
        return dict(estado="GOLD_NO_VERIFICADO", run_id=run_id)
    if not isinstance((paquete or {}).get("modulos"), dict):
        return dict(estado="PAQUETE_ML_SIN_FIJAR", run_id=run_id, motivo="La solicitud debe fijar paquete_ml.modulos.")
    if publicar and not (checkpoint or {}).get("attempt_id"):
        return dict(estado="CHECKPOINT_SIN_FIJAR", run_id=run_id, motivo="La publicación debe fijar el checkpoint autorizado.")
    if not publicar and (modelo or {}).get("modo") not in ("carga", "entrenamiento"):
        return dict(estado="MODELO_SIN_FIJAR", run_id=run_id, motivo="El procesamiento debe fijar el modelo exacto.")
    name = f"requests/recurrent/ml/run_id={run_id}/attempt_id={attempt_id}/request.json"
    doc = dict(schema_version="BVL-F8-SOLICITUD-AUTORIZACION-ML-CANDIDATO-v1", run_id=run_id, attempt_id=attempt_id,
               gold_resultado=gold.get("resultado"), gold_attempt_id=gold.get("attempt_id"),
               versiones_gold=gold.get("versiones_gold"), paquete_ml=paquete,
               **(dict(checkpoint_autorizado=checkpoint) if publicar else dict(modelo=modelo)),
               etapa="ml_publicacion" if publicar else "ml", enable_final_gold_write=publicar, solicitado_utc=(ahora or datetime.now(timezone.utc)).isoformat(),
               solicitante="bvl-ingesta-e2e", nota="Solicitud; no autoriza. Quality emite authorization.json/.sig.")
    raw = json.dumps(doc, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    blob = client.bucket(CONTROL).blob(name)
    try:
        blob.upload_from_string(raw, content_type="application/json", if_generation_match=0)
        return dict(estado="SOLICITADA", uri=f"gs://{CONTROL}/{name}", generation=str(blob.generation),
                    sha256=hashlib.sha256(raw).hexdigest())
    except Exception as exc:  # noqa: BLE001 - 412: ya solicitada (reanudación)
        if getattr(exc, "code", None) != 412 and type(exc).__name__ != "PreconditionFailed":
            raise
        return dict(estado="YA_SOLICITADA", uri=f"gs://{CONTROL}/{name}")


def ultimo_intento_ml(client, *, run_id: str) -> dict:
    """Intento ML ya solicitado para el run (el de mayor generación): al reanudar se reutiliza, de modo que
    la autorización que Quality emitió para él sigue valiendo y el batch Dataproc (mismo batchId) no se duplica."""
    base = f"requests/recurrent/ml/run_id={run_id}/"
    solicitudes = [b for b in client.list_blobs(CONTROL, prefix=base)
                   if b.name.endswith("/request.json") and b.name[len(base):].startswith("attempt_id=")]
    if not solicitudes:
        return dict(estado="SIN_INTENTOS", run_id=run_id)
    ultima = max(solicitudes, key=lambda b: int(b.generation))
    att = ultima.name[len(base):].split("/", 1)[0].removeprefix("attempt_id=")
    return dict(estado="SOLICITADO", run_id=run_id, attempt_id=att, intentos=len(solicitudes))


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
