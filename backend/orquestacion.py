"""Disparo y consulta del workflow de ingesta.

- `WorkflowsGCP`: Cloud Workflows (`google-cloud-workflows`), workflow `INGESTION_WORKFLOW_NAME`.
- `WorkflowsLocal`: mismo contrato; registra la ejecución en SQLite y lanza el orquestador
  local (`python -m backend.orquestador_local`) como proceso aparte, igual que Workflows es
  un servicio aparte del backend.

Contrato del argumento (JSON): run_id, attempt_id, landing_uri, sha256, nombre_archivo,
solicitado_utc, origen. El backend no envía ENABLE_FINAL_GOLD_WRITE: la publicación final la
decide la configuración del propio workflow/job ML, nunca la App.
Estados normalizados: QUEUED, ACTIVE, SUCCEEDED, FAILED, CANCELLED, UNAVAILABLE.
"""
from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from backend.config import RAIZ, Config


def ahora() -> str:
    return datetime.now(timezone.utc).isoformat()


class WorkflowsLocal:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.db = Path(cfg.raiz_local) / "workflows.sqlite"

    def _con(self):
        self.db.parent.mkdir(parents=True, exist_ok=True)
        con = sqlite3.connect(self.db, timeout=15)
        con.row_factory = sqlite3.Row
        con.execute("""CREATE TABLE IF NOT EXISTS ejecuciones (
            nombre TEXT PRIMARY KEY, run_id TEXT, argumento TEXT, estado TEXT, paso TEXT,
            resultado TEXT, error TEXT, creado TEXT, actualizado TEXT)""")
        return con

    def iniciar(self, argumento: dict) -> str:
        nombre = f"local/workflows/ingesta-cotizaciones/executions/{uuid4().hex}"
        with self._con() as con:
            con.execute("INSERT INTO ejecuciones VALUES (?,?,?,?,?,?,?,?,?)",
                        (nombre, argumento["run_id"], json.dumps(argumento), "QUEUED", "RECIBIDO",
                         None, None, ahora(), ahora()))
        if self.cfg.workflow_local_autorun:
            log = Path(self.cfg.raiz_local) / "logs" / f"{argumento['run_id']}.log"
            log.parent.mkdir(parents=True, exist_ok=True)
            with log.open("ab") as salida:
                subprocess.Popen([sys.executable, "-m", "backend.orquestador_local", "--ejecucion", nombre],
                                 cwd=RAIZ, stdout=salida, stderr=subprocess.STDOUT, env=dict(os.environ),
                                 creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        return nombre

    def actualizar(self, nombre: str, estado: str | None = None, paso: str | None = None,
                   resultado: dict | None = None, error: str | None = None) -> None:
        with self._con() as con:
            con.execute("UPDATE ejecuciones SET estado=COALESCE(?,estado), paso=COALESCE(?,paso), "
                        "resultado=COALESCE(?,resultado), error=COALESCE(?,error), actualizado=? WHERE nombre=?",
                        (estado, paso, json.dumps(resultado) if resultado is not None else None, error,
                         ahora(), nombre))

    def argumento(self, nombre: str) -> dict:
        with self._con() as con:
            fila = con.execute("SELECT argumento FROM ejecuciones WHERE nombre=?", (nombre,)).fetchone()
        if not fila:
            raise KeyError(nombre)
        return json.loads(fila["argumento"])

    def en_curso(self, minutos: int = 30) -> str | None:
        """run_id de una ejecución en cola o activa (reciente); None si el orquestador está libre."""
        from datetime import timedelta
        limite = (datetime.now(timezone.utc) - timedelta(minutes=minutos)).isoformat()
        with self._con() as con:
            fila = con.execute("SELECT run_id FROM ejecuciones WHERE estado IN ('QUEUED','ACTIVE') AND actualizado > ? "
                               "ORDER BY creado DESC LIMIT 1", (limite,)).fetchone()
        return fila["run_id"] if fila else None

    def estado(self, nombre: str) -> dict:
        with self._con() as con:
            fila = con.execute("SELECT * FROM ejecuciones WHERE nombre=?", (nombre,)).fetchone()
        if not fila:
            return dict(estado="UNAVAILABLE", paso=None, resultado=None, error="Ejecución no encontrada.")
        return dict(estado=fila["estado"], paso=fila["paso"], error=fila["error"], actualizado=fila["actualizado"],
                    resultado=json.loads(fila["resultado"]) if fila["resultado"] else None)


class WorkflowsGCP:
    def __init__(self, cfg: Config, cliente=None):
        self.cfg, self._cliente = cfg, cliente

    @property
    def cliente(self):
        if self._cliente is None:
            from google.cloud.workflows import executions_v1
            self._cliente = executions_v1.ExecutionsClient()
        return self._cliente

    def iniciar(self, argumento: dict) -> str:
        from google.cloud.workflows.executions_v1 import Execution
        padre = f"projects/{self.cfg.proyecto}/locations/{self.cfg.workflow_region}/workflows/{self.cfg.workflow_nombre}"
        ejecucion = Execution(argument=json.dumps(argumento),
                              labels={"solicitud": str(argumento.get("run_id") or argumento.get("preflight_id")).lower()[:63], "origen": "bvl-app"})
        return self.cliente.create_execution(parent=padre, execution=ejecucion).name

    def estado(self, nombre: str) -> dict:
        e = self.cliente.get_execution(name=nombre)
        estado = getattr(e.state, "name", str(e.state))
        resultado = None
        if getattr(e, "result", None):
            try:
                resultado = json.loads(e.result)
            except ValueError:
                resultado = {"valor": e.result}
        error = None
        if getattr(e, "error", None) and (e.error.payload or e.error.context):
            error = e.error.payload or e.error.context
        fin = getattr(e, "end_time", None)
        return dict(estado=estado, paso=None, resultado=resultado, error=error,
                    actualizado=fin.isoformat() if fin else None)


def crear(cfg: Config, cliente=None):
    return WorkflowsGCP(cfg, cliente) if cfg.es_gcp else WorkflowsLocal(cfg)
