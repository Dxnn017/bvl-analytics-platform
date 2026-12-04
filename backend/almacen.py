"""Almacén de objetos del mecanismo de ingesta autorizado (landing previo a Bronze).

Dos implementaciones con la misma interfaz:
- `AlmacenLocal`: carpeta `<BVL_LOCAL_ROOT>/landing/`.
- `AlmacenGCS`: `gs://<BRONZE_LANDING_BUCKET>/` con `if_generation_match=0`.

Todas las escrituras son de solo creación: un objeto existente nunca se sobrescribe.
Disposición bajo el prefijo configurado:
    <prefijo>/run_id=<run_id>/cotizaciones_<sha256>.json   original inmutable
    <prefijo>/_control/run_id=<run_id>.json                manifiesto de la solicitud
    <prefijo>/_control/sha256=<sha256>.json                índice para idempotencia
"""
from __future__ import annotations

import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile


class ObjetoExistente(Exception):
    """El objeto ya existe; no se sobrescribe."""


class AlmacenLocal:
    def __init__(self, raiz: Path):
        self.raiz = Path(raiz)

    def uri(self, ruta: str) -> str:
        return str((self.raiz / ruta).resolve())

    def crear(self, ruta: str, datos: bytes, tipo: str = "application/json", metadatos: dict | None = None) -> str:
        destino = self.raiz / ruta
        destino.parent.mkdir(parents=True, exist_ok=True)
        with NamedTemporaryFile(dir=destino.parent, suffix=".part", delete=False) as tmp:
            temporal = Path(tmp.name)
            tmp.write(datos)
            tmp.flush()
            os.fsync(tmp.fileno())
        try:
            os.link(temporal, destino)          # atómico y falla si existe
        except FileExistsError as exc:
            raise ObjetoExistente(ruta) from exc
        finally:
            temporal.unlink(missing_ok=True)
        return self.uri(ruta)

    def leer(self, ruta: str) -> bytes | None:
        p = self.raiz / ruta
        return p.read_bytes() if p.is_file() else None

    def listar(self, prefijo: str) -> list[dict]:
        base = self.raiz / prefijo
        carpeta = base if prefijo.endswith("/") else base.parent
        if not carpeta.is_dir():
            return []
        from datetime import datetime, timezone
        return [dict(uri=str(p.resolve()), nombre=p.name, generation=str(p.stat().st_mtime_ns),
                     creado=datetime.fromtimestamp(p.stat().st_mtime, timezone.utc).isoformat())
                for p in sorted(carpeta.iterdir()) if p.is_file() and str(p).startswith(str(base))]


class AlmacenGCS:
    def __init__(self, bucket: str, proyecto: str, cliente=None):
        self.bucket_nombre, self.proyecto, self._cliente = bucket, proyecto, cliente

    @property
    def bucket(self):
        if self._cliente is None:
            from google.cloud import storage
            self._cliente = storage.Client(project=self.proyecto)
        return self._cliente.bucket(self.bucket_nombre)

    def uri(self, ruta: str) -> str:
        return f"gs://{self.bucket_nombre}/{ruta}"

    @property
    def cliente(self):
        """google.cloud.storage.Client (lo usa recibir_cotizaciones_landing.recibir_lote)."""
        self.bucket                      # inicializa el cliente si hace falta
        return self._cliente

    def generacion(self, ruta: str) -> str | None:
        blob = self.bucket.get_blob(ruta)
        return str(blob.generation) if blob is not None else None

    def listar(self, prefijo: str) -> list[dict]:
        return [dict(uri=self.uri(b.name), nombre=b.name.rsplit("/", 1)[-1], generation=str(b.generation),
                     creado=b.time_created.isoformat() if getattr(b, "time_created", None) else None)
                for b in self._cliente_listar(prefijo)]

    def _cliente_listar(self, prefijo):
        self.bucket
        return list(self._cliente.list_blobs(self.bucket_nombre, prefix=prefijo))

    def crear(self, ruta: str, datos: bytes, tipo: str = "application/json", metadatos: dict | None = None) -> str:
        from google.api_core.exceptions import PreconditionFailed
        blob = self.bucket.blob(ruta)
        if metadatos:
            blob.metadata = {k: str(v) for k, v in metadatos.items()}
        try:
            blob.upload_from_string(datos, content_type=tipo, if_generation_match=0)
        except PreconditionFailed as exc:
            raise ObjetoExistente(ruta) from exc
        return self.uri(ruta)

    def leer(self, ruta: str) -> bytes | None:
        from google.api_core.exceptions import NotFound
        try:
            return self.bucket.blob(ruta).download_as_bytes()
        except NotFound:
            return None


def leer_json(almacen, ruta: str) -> dict | None:
    datos = almacen.leer(ruta)
    return json.loads(datos) if datos is not None else None
