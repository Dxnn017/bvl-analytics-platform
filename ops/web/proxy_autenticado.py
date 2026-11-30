"""Proxy local autenticado hacia bvl-web privado (Cloud Run), para pruebas de cuentas autorizadas.

    python ops/web/proxy_autenticado.py [--puerto 8095]   ->  abrir http://localhost:8095

Añade a cada peticion un ID token de la cuenta local (ADC). No cambia la politica IAM del servicio:
bvl-web sigue privado y las solicitudes anonimas siguen rechazadas.
"""
import argparse
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import google.auth
import requests
from google.auth.transport.requests import Request

DESTINO = 'https://bvl-web-acyf37cj4a-tl.a.run.app'
_cred = {'c': None, 't': 0}
SALTAR = {'host', 'content-length', 'transfer-encoding', 'connection', 'content-encoding'}


def token():
    if not _cred['c'] or time.time() - _cred['t'] > 1800:
        c, _ = google.auth.default()
        c.refresh(Request())
        _cred.update(c=c, t=time.time())
    return _cred['c'].id_token


class Proxy(BaseHTTPRequestHandler):
    def _pasar(self):
        cuerpo = self.rfile.read(int(self.headers.get('Content-Length') or 0)) or None
        cab = {k: v for k, v in self.headers.items() if k.lower() not in SALTAR}
        cab['Authorization'] = 'Bearer ' + token()
        r = requests.request(self.command, DESTINO + self.path, headers=cab, data=cuerpo, timeout=120,
                             allow_redirects=False)
        self.send_response(r.status_code)
        for k, v in r.headers.items():
            if k.lower() not in SALTAR:
                self.send_header(k, v)
        self.send_header('Content-Length', str(len(r.content)))
        self.end_headers()
        self.wfile.write(r.content)

    do_GET = do_POST = do_PUT = do_DELETE = do_PATCH = _pasar

    def log_message(self, *a):
        pass


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('--puerto', type=int, default=8095)
    p = ap.parse_args().puerto
    print(f'Proxy autenticado: http://localhost:{p}  ->  {DESTINO}', flush=True)
    ThreadingHTTPServer(('127.0.0.1', p), Proxy).serve_forever()
