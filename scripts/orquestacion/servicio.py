"""Servicio HTTP CANDIDATO de orquestación (Cloud Run privado, cuenta sa-bvl-orchestrator).

    uvicorn scripts.orquestacion.servicio:app --port 8090

Lo llama SOLO el workflow `bvl-ingesta-e2e` con token OIDC (Cloud Run sin acceso público). La
App web no lo invoca ni comparte su identidad. Endpoints:
    POST /promover           {landing_uri, landing_generation, sha256?}   → promotor landing → Bronze
    POST /solicitar-autorizacion {run_id, attempt_id}                      → solicitud para el proceso recurrente de Quality
    POST /preparar-f8        {run_id, attempt_id}                          → argumento de bvl-incremental-f8
    GET  /resultado-silver   ?run_id=&attempt_id=                          → recibo oficial Silver
Configuración por entorno (nunca desde la App):
    POLITICA_QUALITY_REF     JSON {"uri","generation","sha256"} de la política recurrente aprobada por Quality
    RELEASE_SILVER_REF       JSON {"commit","manifest_uri"} del release Silver ratificado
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
                           sha256=p.sha256, politica=_ref_env("POLITICA_QUALITY_REF"))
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


@app.get("/salud")
def salud():
    return dict(ok=True, politica_configurada=bool(os.getenv("POLITICA_QUALITY_REF")),
                release_configurado=bool(os.getenv("RELEASE_SILVER_REF")))
