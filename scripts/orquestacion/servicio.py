"""Servicio HTTP CANDIDATO de orquestación (Cloud Run privado, cuenta sa-bvl-orchestrator).

    uvicorn scripts.orquestacion.servicio:app --port 8090

Lo llama SOLO el workflow `bvl-ingesta-e2e` con token OIDC (Cloud Run sin acceso público). La
App web no lo invoca ni comparte su identidad. Endpoints:
    POST /promover           {landing_uri, landing_generation, sha256?}   → promotor landing → Bronze
    POST /solicitar-autorizacion {run_id, attempt_id}                      → solicitud para el proceso recurrente de Quality
    POST /preparar-f8        {run_id, attempt_id}                          → argumento de bvl-incremental-f8
    GET  /resultado-silver   ?run_id=&attempt_id=                          → recibo oficial Silver
    GET  /estado-bronze · /ultimo-intento-silver · /verificar-gold · /ultimo-intento-ml  (reanudación)
    POST /solicitar-autorizacion-ml {run_id, attempt_id}                   → solicitud ML (Gold re-verificado)
    GET  /verificar-autorizacion-ml ?run_id=&attempt_id=                   → authorization.json/.sig de Quality
Configuración por entorno (nunca desde la App):
    POLITICA_QUALITY_REF     JSON {"uri","generation","sha256"} de la política recurrente aprobada por Quality
    RELEASE_SILVER_REF       JSON {"commit","manifest_uri"} del release Silver ratificado
    VERIFICADOR_QUALITY      "paquete.modulo:funcion" que verifica la firma de la política (Quality)
    SILVER_PUBLICACION_URI_TEMPLATE, GOLD_RESULT_URI_TEMPLATE  rutas de los recibos oficiales con {run_id}
    ML_PAQUETE_MANIFIESTO_URI  gs://…/ml/codigo/commit=<commit>/MANIFIESTO_RELEASE_ML.json (fija el paquete en la solicitud)
"""
from __future__ import annotations

import json
import os

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from scripts.orquestacion import preparar_f8 as P
from scripts.orquestacion import promotor_landing_bronze as PR

app = FastAPI(title="BVL · orquestación candidata", version="0.1")
_cliente = {"st": None}


def storage():
    if _cliente["st"] is None:
        from google.cloud import storage as gcs
        _cliente["st"] = gcs.Client(project=os.getenv("GCP_PROJECT", "bvl-analytics-2026"))
    return _cliente["st"]


def _ref_env(nombre):
    valor = os.getenv(nombre)
    return json.loads(valor) if valor else None


class Promocion(BaseModel):
    landing_uri: str
    landing_generation: str
    sha256: str | None = None


class Intento(BaseModel):
    run_id: str
    attempt_id: str


@app.post("/promover")
def promover(p: Promocion):
    try:
        return PR.promover(storage(), landing_uri=p.landing_uri, landing_generation=p.landing_generation,
                           sha256=p.sha256, politica=_ref_env("POLITICA_QUALITY_REF"), verificador=verificador_quality())
    except PR.PromocionInvalida as exc:
        return JSONResponse(dict(estado="RECHAZADO", motivo=str(exc)), status_code=422)


@app.post("/solicitar-autorizacion")
def solicitar(i: Intento):
    return P.solicitar_autorizacion(storage(), run_id=i.run_id, attempt_id=i.attempt_id)


@app.post("/preparar-f8")
def preparar(i: Intento):
    try:
        return P.preparar(storage(), run_id=i.run_id, attempt_id=i.attempt_id, release=_ref_env("RELEASE_SILVER_REF"))
    except ValueError as exc:
        return JSONResponse(dict(estado="CONTEXTO_INVALIDO", motivo=str(exc)), status_code=422)


@app.get("/resultado-silver")
def resultado_silver(run_id: str, attempt_id: str):
    return P.resultado_silver(storage(), run_id=run_id, attempt_id=attempt_id)


@app.post("/emitir-manifest-oficial")
def emitir(i: Intento):
    """Reintento de aprobación Bronze cuando Quality ya fijó y firmó la política (el candidato no cambia)."""
    return PR.emitir_manifest_oficial(storage(), run_id=i.run_id, politica=_ref_env("POLITICA_QUALITY_REF"),
                                      verificador=verificador_quality())


@app.get("/verificar-publicacion-silver")
def publicacion_silver(run_id: str):
    return P.verificar_publicacion_silver(storage(), run_id=run_id, plantilla=os.getenv("SILVER_PUBLICACION_URI_TEMPLATE", ""),
                                          verificador=verificador_quality())


def etiquetas_gold():
    from google.cloud import bigquery
    bq = bigquery.Client(project=os.getenv("GCP_PROJECT", "bvl-analytics-2026"))
    return {t: (bq.get_table(f"{bq.project}.gold_analytics.{t}").labels or {}).get("version_gold")
            for t in ("mercado_valor_diario", "actividad_sab_diaria", "empresa_trimestre")}


@app.get("/estado-bronze")
def estado_bronze(run_id: str):
    return P.estado_bronze(storage(), run_id=run_id)


@app.get("/ultimo-intento-silver")
def ultimo_intento_silver(run_id: str):
    return P.ultimo_intento_silver(storage(), run_id=run_id)


@app.get("/verificar-gold")
def verificar_gold(run_id: str, attempt_id: str | None = None):
    return P.verificar_resultado_gold(storage(), run_id=run_id, attempt_id=attempt_id, etiquetas=etiquetas_gold(),
                                      plantilla=os.getenv("GOLD_RESULT_URI_TEMPLATE", P.GOLD_PLANTILLA))


@app.get("/ultimo-intento-ml")
def ultimo_intento_ml(run_id: str):
    return P.ultimo_intento_ml(storage(), run_id=run_id)


class IntentoML(Intento):
    publicar: bool = False
    modelo_uri: str = ""            # vacío = entrenamiento inicial (destino calculado)
    modelo_version: str = ""
    intento_procesamiento: str = ""  # solo publicación: intento cuyo checkpoint se autoriza a publicar


@app.post("/solicitar-autorizacion-ml")
def solicitar_ml(i: IntentoML):
    """Re-verifica Gold aquí (no confía en lo que mande el workflow) y deja la solicitud ML create-only, con el
    paquete fijado desde su manifiesto publicado (ML_PAQUETE_MANIFIESTO_URI). publicar=true pide la
    autorización de PUBLICACIÓN final (otro intento; el workflow solo pide procesamiento)."""
    gold = verificar_gold(i.run_id)
    uri = os.getenv("ML_PAQUETE_MANIFIESTO_URI", "")
    if not uri:
        return JSONResponse(dict(estado="SIN_CONFIGURAR", motivo="Falta ML_PAQUETE_MANIFIESTO_URI."), status_code=422)
    try:
        paquete = P.paquete_ml_desde_manifiesto(storage(), uri)
    except ValueError as exc:
        return JSONResponse(dict(estado="PAQUETE_ML_INVALIDO", motivo=str(exc)), status_code=422)
    try:
        if i.publicar:
            fijado = dict(checkpoint=P.checkpoint_para_publicacion(storage(), run_id=i.run_id,
                                                                   intento_procesamiento=i.intento_procesamiento))
        else:
            fijado = dict(modelo=P.modelo_para_solicitud(storage(), run_id=i.run_id, attempt_id=i.attempt_id,
                                                         modelo_uri=i.modelo_uri, version=i.modelo_version))
    except ValueError as exc:
        return JSONResponse(dict(estado="NO_FIJABLE", motivo=str(exc)), status_code=422)
    return P.solicitar_autorizacion_ml(storage(), run_id=i.run_id, attempt_id=i.attempt_id, gold=gold,
                                       paquete=paquete, publicar=i.publicar, **fijado)


@app.get("/verificar-autorizacion-ml")
def autorizacion_ml(run_id: str, attempt_id: str):
    return P.verificar_autorizacion_ml(storage(), run_id=run_id, attempt_id=attempt_id, verificador=verificador_quality())


def verificador_quality():
    """Verificador de la firma de la política recurrente, provisto y ratificado por Quality (p. ej. sobre
    f8_quality_verifier / KMS). Se conecta SIN tocar este código con la variable
    VERIFICADOR_QUALITY = "paquete.modulo:funcion", donde funcion(politica_bytes, firma_bytes, politica_dict) -> bool
    devuelve True solo si la firma es válida. Sin la variable, ningún lote se aprueba automáticamente."""
    ruta = os.getenv("VERIFICADOR_QUALITY", "").strip()
    if not ruta:
        return None
    import importlib
    modulo, _, funcion = ruta.partition(":")
    verificar = getattr(importlib.import_module(modulo), funcion or "verificar")
    return lambda raw, firma, doc: verificar(raw, firma, doc) is True


@app.get("/salud")
def salud():
    return dict(ok=True, politica_configurada=bool(os.getenv("POLITICA_QUALITY_REF")),
                verificador_quality_configurado=bool(os.getenv("VERIFICADOR_QUALITY")),
                release_configurado=bool(os.getenv("RELEASE_SILVER_REF")),
                recibo_silver_configurado=bool(os.getenv("SILVER_PUBLICACION_URI_TEMPLATE")),
                promocion_automatica_habilitada=bool(os.getenv("POLITICA_QUALITY_REF") and os.getenv("VERIFICADOR_QUALITY")))
