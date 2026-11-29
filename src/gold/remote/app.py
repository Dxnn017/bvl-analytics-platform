"""Entrada HTTP del ejecutor remoto Gold."""

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os

from entrada_workflow_t22 import (
    validar_entrada,
    ejecutar_workflow,
)


from ejecutor_integrado_t22 import (
    preparar_ejecucion,
    verificar_exclusion_integrada,
    invocar_bigquery_supervisado,
    preparar_cierre_integrado,
    publicar_cierre_integrado,
)


PROJECT = "bvl-analytics-2026"
REGION = "southamerica-west1"


def procesar_solicitud(evento):
    if not isinstance(evento, dict):
        raise ValueError("Entrada invalida")

    if evento.get("project_id") != PROJECT:
        raise ValueError("Proyecto incompatible")

    if evento.get("region") != REGION:
        raise ValueError("Region incompatible")

    validar_entrada(evento)

    resultado = ejecutar_workflow(evento)

    if resultado.get("status") != "EJECUCION_NO_AUTORIZADA":
        raise RuntimeError("Estado operativo no habilitado")

    return resultado


class Handler(BaseHTTPRequestHandler):

    def responder(self, codigo, documento):
        raw = json.dumps(
            documento, allow_nan=False
        ).encode()

        self.send_response(codigo)
        self.send_header(
            "Content-Type", "application/json"
        )
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        if self.path == "/health":
            self.responder(200, {
                "status": "READY",
                "production_enabled": False,
            })
        else:
            self.responder(404, {"status": "NOT_FOUND"})

    def do_POST(self):
        if self.path != "/execute":
            self.responder(404, {"status": "NOT_FOUND"})
            return

        try:
            longitud = int(
                self.headers.get("Content-Length", "0")
            )

            if not 0 < longitud <= 1048576:
                raise ValueError("Longitud incompatible")

            evento = json.loads(
                self.rfile.read(longitud)
            )

            resultado = procesar_solicitud(evento)

            self.responder(200, resultado)

        except (ValueError, KeyError, TypeError):
            self.responder(400, {
                "status": "INVALID_REQUEST",
                "visible_as_production": False,
                "ml_execution_allowed": False,
            })

        except Exception:
            self.responder(500, {
                "status": "BLOCK_AND_RECOVER",
                "automatic_retry": False,
                "visible_as_production": False,
                "ml_execution_allowed": False,
            })


def main():
    puerto = int(os.environ.get("PORT", "8080"))

    servidor = ThreadingHTTPServer(
        ("0.0.0.0", puerto), Handler
    )

    servidor.serve_forever()


if __name__ == "__main__":
    main()
