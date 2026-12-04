"""Persistencia del modo pipeline web (Cloud Run): el estado de los lotes sobrevive a reinicios.

El contenedor procesa los lotes en BVL_LOCAL_ROOT (/tmp, memoria de la instancia). Al terminar cada
ejecución el orquestador guarda ese estado en GCS (`gs://BVL_PIPELINE_BUCKET/BVL_PIPELINE_PREFIX/estado.tar.gz`)
y, al arrancar, `servir` lo restaura. Así Gold, predicciones, Bronze/Silver y el seguimiento de cada
lote quedan en la historia aunque Cloud Run escale a cero.

- Sin BVL_PIPELINE_BUCKET no hace nada (modo local de escritorio).
- Solo se restaura si el estado se generó sobre la misma base (versión de Gold + modelo): una base nueva
  empieza limpia y el estado anterior se conserva en GCS con otro nombre (`estado-<base>.tar.gz`).
- Antes de guardar se depuran snapshots Gold viejos: se conservan el vigente y el anterior a él.
"""
from __future__ import annotations

import io
import json
import os
import shutil
import tarfile
import time
from pathlib import Path

MARCA = ".guardando"
EXCLUIR = {MARCA, "entorno.json"}


def _cfg():
    bucket = os.getenv("BVL_PIPELINE_BUCKET", "").strip()
    prefijo = os.getenv("BVL_PIPELINE_PREFIX", "pipeline_web").strip("/")
    return (bucket, prefijo) if bucket else (None, None)


def activa() -> bool:
    return _cfg()[0] is not None


def _blob(nombre: str):
    from google.cloud import storage
    bucket, prefijo = _cfg()
    return storage.Client().bucket(bucket).blob(f"{prefijo}/{nombre}")


def depurar(raiz: Path) -> list[str]:
    """Borra snapshots Gold que ya no son el vigente ni el anterior al vigente (ocupan memoria en /tmp)."""
    gold = Path(raiz) / "gold"
    actual = gold / "ACTUAL.json"
    if not actual.is_file():
        return []
    vigente = Path(json.loads(actual.read_text(encoding="utf-8"))["dir"]).name
    conservar = {vigente}
    hist = gold / "historial.jsonl"
    if hist.is_file():
        for linea in hist.read_text(encoding="utf-8").splitlines():
            h = json.loads(linea) if linea.strip() else None
            if h and Path(h["despues"]).name == vigente:
                conservar.add(Path(h["antes"]).name)
    borrados = []
    for d in gold.iterdir():
        if d.is_dir() and d.name not in conservar:
            shutil.rmtree(d, ignore_errors=True)
            borrados.append(d.name)
    return borrados


def ocupado(raiz: Path, minutos: int = 5) -> bool:
    """True mientras otro proceso está guardando el estado (no se aceptan lotes nuevos)."""
    m = Path(raiz) / MARCA
    return m.is_file() and time.time() - m.stat().st_mtime < minutos * 60


def guardar(raiz: Path, base_id: str) -> dict | None:
    """Empaqueta BVL_LOCAL_ROOT y lo sube a GCS. Devuelve un resumen o None si la persistencia está apagada."""
    if not activa():
        return None
    raiz = Path(raiz)
    marca = raiz / MARCA
    marca.write_text(str(time.time()), encoding="utf-8")
    try:
        borrados = depurar(raiz)
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w:gz", compresslevel=6) as tar:
            for p in sorted(raiz.rglob("*")):
                rel = p.relative_to(raiz)
                if p.is_file() and rel.parts[0] not in EXCLUIR and not p.name.endswith((".part", "-journal")):
                    tar.add(p, arcname=str(rel).replace(os.sep, "/"))
        blob = _blob("estado.tar.gz")
        blob.metadata = dict(base_id=base_id, guardado=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))
        blob.upload_from_string(buf.getvalue(), content_type="application/gzip")
        return dict(bytes=buf.tell(), base_id=base_id, depurados=borrados)
    finally:
        marca.unlink(missing_ok=True)


def restaurar(raiz: Path, base_id: str) -> str:
    """Restaura el último estado guardado en GCS si corresponde a la misma base. Devuelve qué hizo."""
    if not activa():
        return "persistencia apagada (sin BVL_PIPELINE_BUCKET)"
    raiz = Path(raiz)
    blob = _blob("estado.tar.gz")
    if not blob.exists():
        return "sin estado previo en GCS: arranca con la base"
    blob.reload()
    previo = (blob.metadata or {}).get("base_id")
    if previo != base_id:
        # Base nueva (otro Gold/modelo): no se mezcla; el estado anterior queda archivado en GCS.
        destino = blob.bucket.blob(blob.name.replace("estado.tar.gz", f"estado-{previo or 'sin_base'}.tar.gz"))
        blob.bucket.copy_blob(blob, blob.bucket, destino.name)
        blob.delete()
        return f"estado de otra base ({previo}) archivado como {destino.name}; arranca con la base {base_id}"
    datos = blob.download_as_bytes()
    if raiz.exists():
        shutil.rmtree(raiz)
    raiz.mkdir(parents=True)
    with tarfile.open(fileobj=io.BytesIO(datos), mode="r:gz") as tar:
        tar.extractall(raiz, filter="data")
    return f"estado restaurado desde GCS ({len(datos) // 1024} KiB, base {base_id})"


def reiniciar(base_id: str) -> str:
    """Archiva el estado actual en GCS (no lo borra) para que la próxima instancia arranque con la base."""
    if not activa():
        return "persistencia apagada"
    blob = _blob("estado.tar.gz")
    if not blob.exists():
        return "no había estado guardado"
    sello = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    blob.bucket.copy_blob(blob, blob.bucket, blob.name.replace("estado.tar.gz", f"archivo/estado-{sello}.tar.gz"))
    blob.delete()
    return f"estado archivado como archivo/estado-{sello}.tar.gz"
