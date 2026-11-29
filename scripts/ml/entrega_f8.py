"""ZIP definitivo de la entrega ML de la Fase 8 (sin tocar GCP).

    python -m scripts.ml.entrega_f8          # → outputs/entrega_f8_ml/ENTREGA_F8_ML_<commit>.zip

Se niega a generar si hay cambios sin commit en los archivos entregados: el ZIP debe corresponder
exactamente al commit publicado. Incluye el paquete Dataproc (determinista), contratos, workflow,
evidencias y SHA256SUMS.txt.
"""
from __future__ import annotations

import hashlib
import subprocess
import zipfile
from pathlib import Path

from scripts.ml.empaquetar_dataproc import MODULOS, RAIZ, empaquetar

ENTREGADOS = (
    "docs/ml/ENTREGA_F8_ML.md",
    "docs/ml/CONTRATO_ML_DATAPROC.md",
    "config/contrato_gold_ml_v1.json",
    "config/salidas_ml.sql",
    "workflows/bvl_ingesta_e2e.yaml",
    "scripts/orquestacion/preparar_f8.py",
    "scripts/orquestacion/servicio.py",
    "docs/orquestacion/AUTOMATIZACION_E2E.md",
    "docs/evidencias/pytest.txt",
    "docs/evidencias/ml_scoring_gold_real.json",
    "docs/evidencias/ml_scoring_gold_real.txt",
    "tests/test_ejecucion_ml.py",
    "tests/test_orquestacion.py",
)


def _git(*args) -> str:
    return subprocess.run(["git", *args], cwd=RAIZ, capture_output=True, text=True, check=True).stdout.strip()


def main():
    sucios = _git("status", "--porcelain", "--", *ENTREGADOS, *MODULOS)
    if sucios:
        raise SystemExit(f"Hay cambios sin commit en archivos entregados; haz commit y push antes:\n{sucios}")
    commit = _git("rev-parse", "HEAD")
    remoto = _git("branch", "-r", "--contains", commit)
    info = empaquetar()
    release = Path(info["carpeta"])
    salida = RAIZ / "outputs/entrega_f8_ml"
    salida.mkdir(parents=True, exist_ok=True)
    zip_path = salida / f"ENTREGA_F8_ML_{commit[:7]}.zip"
    archivos = {f"release_ml/{p.name}": p for p in sorted(release.iterdir()) if p.is_file()}
    archivos.update({r: RAIZ / r for r in ENTREGADOS})
    sumas = "".join(f"{hashlib.sha256(p.read_bytes()).hexdigest()}  {n}\n" for n, p in sorted(archivos.items()))
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as z:
        for nombre, p in sorted(archivos.items()):
            z.write(p, nombre)
        z.writestr("SHA256SUMS.txt", sumas)
        z.writestr("COMMIT.txt", f"{commit}\nrama remota que lo contiene: {remoto or 'NINGUNA (falta push)'}\n")
    print(f"commit       {commit}\nen remoto    {remoto or 'NO: haz git push antes de enviar'}")
    print(f"zip          {zip_path}\nzip sha256   {hashlib.sha256(zip_path.read_bytes()).hexdigest()}")
    for n, d in info["archivos"].items():
        print(f"{n:<14}{d['sha256']}")
    print(f"gcs destino  {info['gcs']['main_python_file_uri'].rsplit('/', 1)[0]}/")


if __name__ == "__main__":
    main()
