"""Empaqueta el job ML (riesgo.py) para Dataproc Serverless 2.2, sin subir nada a GCP.

    python -m scripts.ml.empaquetar_dataproc            # → outputs/tmp/release_ml/

Genera:
- `riesgo_main.py`   entrypoint (mainPythonFileUri): solo llama a scripts.processing.riesgo.main().
- `bvl_ml.zip`       py-files (pythonFileUris) con los módulos que importa el job. ZIP determinista
                     (fechas fijas y orden estable): el mismo código produce el mismo SHA-256.
- `MANIFIESTO_RELEASE_ML.json`  commit, archivos, SHA-256 y la ruta GCS de destino sugerida.
La subida a gs://bvl26-gold-7f3a9c/ml/codigo/commit=<commit>/ la hace quien tenga permiso
(sa-bvl-ml o infraestructura); el workflow fija esos URIs por variables de entorno.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import zipfile
from datetime import datetime, timezone
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[2]
MODULOS = (
    "scripts/__init__.py",
    "scripts/processing/__init__.py",
    "scripts/processing/riesgo.py",
    "scripts/processing/etiqueta.py",
    "scripts/processing/versiones_gold.py",
    "scripts/integration/__init__.py",
    "scripts/integration/registro.py",
    "scripts/ingestion/__init__.py",
    "scripts/ingestion/muestra.py",
)
ENTRYPOINT = '"""Entrypoint Dataproc Serverless del modelo de riesgo BVL (Spark MLlib)."""\n' \
             "from scripts.processing.riesgo import main\n\nif __name__ == \"__main__\":\n    main()\n"
FECHA_FIJA = (2026, 1, 1, 0, 0, 0)
DESTINO_GCS = "gs://bvl26-gold-7f3a9c/ml/codigo"


def _sha(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


def _bytes(modulo: str) -> bytes:
    """Fin de línea LF: el SHA del paquete no depende de core.autocrlf (Windows) ni del sistema."""
    return (RAIZ / modulo).read_bytes().replace(b"\r\n", b"\n")


def _commit() -> str | None:
    try:
        return subprocess.run(["git", "rev-parse", "HEAD"], cwd=RAIZ, capture_output=True, text=True, check=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def empaquetar(destino: Path | None = None) -> dict:
    destino = Path(destino or RAIZ / "outputs/tmp/release_ml")
    destino.mkdir(parents=True, exist_ok=True)
    faltan = [m for m in MODULOS if not (RAIZ / m).is_file()]
    if faltan:
        raise FileNotFoundError(f"Faltan módulos para el paquete: {faltan}")
    zip_path, main_path = destino / "bvl_ml.zip", destino / "riesgo_main.py"
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as z:
        for m in sorted(MODULOS):
            info = zipfile.ZipInfo(m, date_time=FECHA_FIJA)
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = 0o644 << 16
            z.writestr(info, _bytes(m))
    main_path.write_text(ENTRYPOINT, encoding="utf-8", newline="\n")
    commit = _commit()
    base = f"{DESTINO_GCS}/commit={commit or 'SIN_COMMIT'}"
    man = dict(schema_version="BVL-ML-RELEASE-v1", commit=commit, creado_utc=datetime.now(timezone.utc).isoformat(),
               runtime="Dataproc Serverless 2.2", service_account="sa-bvl-ml@bvl-analytics-2026.iam.gserviceaccount.com",
               archivos={p.name: dict(sha256=_sha(p), bytes=p.stat().st_size) for p in (zip_path, main_path)},
               modulos={m: hashlib.sha256(_bytes(m)).hexdigest() for m in MODULOS},
               gcs=dict(main_python_file_uri=f"{base}/riesgo_main.py", python_file_uris=[f"{base}/bvl_ml.zip"]),
               dependencias_runtime=["pyspark 3.5 (runtime 2.2)", "spark-bigquery connector (incluido en 2.2)",
                                     "google-cloud-bigquery (verificar en la imagen; si falta, imagen propia)"])
    (destino / "MANIFIESTO_RELEASE_ML.json").write_text(json.dumps(man, indent=2, ensure_ascii=False), encoding="utf-8")
    return dict(man, carpeta=str(destino))


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--destino", type=Path)
    info = empaquetar(p.parse_args().destino)
    print(json.dumps({k: info[k] for k in ("commit", "archivos", "gcs", "carpeta")}, indent=2, ensure_ascii=False))
    print(f"\nSubida (la ejecuta quien tenga permiso):\n  gcloud storage cp {info['carpeta']}/riesgo_main.py {info['carpeta']}/bvl_ml.zip "
          f"{info['carpeta']}/MANIFIESTO_RELEASE_ML.json {info['gcs']['main_python_file_uri'].rsplit('/', 1)[0]}/")


if __name__ == "__main__":
    main()
