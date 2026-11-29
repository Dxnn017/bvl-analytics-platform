"""Predicciones ML LOCALES sobre Gold real, mientras el job oficial (Dataproc + Quality) no publica.

    python -m backend.ml_local                    # exporta Gold (solo lectura) + entrena/evalúa con Spark local
    $env:BVL_ML_LOCAL="outputs/tmp/ml_gold_real"; python -m backend.api   # la web muestra esas predicciones

Qué hace:
1. `backend.exportar_gold`: copia de solo lectura de las tablas Gold de BigQuery a CSV locales.
2. `scripts.processing.riesgo --env local`: el MISMO pipeline Spark MLlib que corre en Dataproc,
   con corte temporal (entrena hasta --split, evalúa después) y resultados en SQLite local.
3. Escribe `manifiesto.json` con rutas, versión Gold, run_id y métricas.
No escribe en BigQuery ni en GCS: la publicación oficial sigue siendo del workflow con Quality.
La web etiqueta estas predicciones como «ML local · no publicado».
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from backend.config import RAIZ
from scripts.integration import api as W
from scripts.integration import lectura as L

DIR_DEFECTO = "outputs/tmp/ml_gold_real"


# ------------------------------------------------------------------ lectura para la web

class FuenteMLLocal(L.MuestraLocal):
    """Predicciones del pipeline local sobre una copia de Gold real (no sintética, no publicada)."""
    backend = "ml_local"
    sintetico = False

    def __init__(self, manifiesto: dict):
        super().__init__(db=manifiesto["db"], gold_dir=manifiesto["gold_dir"])
        self.manifiesto = manifiesto

    def evaluacion_pipeline(self):
        p = Path(self.manifiesto["evaluacion"])
        return json.loads(p.read_text(encoding="utf8")) if p.is_file() else None


def leer_manifiesto(carpeta: str | Path) -> dict | None:
    p = Path(carpeta)
    p = p if p.is_absolute() else RAIZ / p
    m = p / "manifiesto.json"
    return json.loads(m.read_text(encoding="utf-8")) if m.is_file() else None


class ServicioMLLocal(W.Servicio):
    """Lecturas de la web React con las predicciones locales (el mercado sigue saliendo de BigQuery)."""

    def __init__(self, carpeta: str | Path):
        super().__init__("sample")
        self.carpeta = carpeta
        self._fuente = None

    def refrescar(self):
        self._fuente = None

    def fuente(self, snapshot: str | None = None):
        man = leer_manifiesto(self.carpeta)
        if man is None:
            raise L.MuestraNoGenerada(f"No hay predicciones locales en {self.carpeta}. Ejecuta: python -m backend.ml_local")
        if self._fuente is None or self._fuente.manifiesto != man:
            self._fuente = FuenteMLLocal(man)
        ev = self._fuente.evaluacion_pipeline() or {}
        info = dict(backend="ml_local", sintetico=False, origen="ML local",
                    detalle=f"Gold {man['version_gold']} (copia de BigQuery del {str(man['gold_exportado_utc'])[:10]}) · "
                            f"modelo {man['modelo_version']} · run_id {man['run_id']} · no publicado",
                    ml_local=dict(run_id=man["run_id"], modelo_version=man["modelo_version"], version_gold=man["version_gold"],
                                  split=man["split"], creado_utc=man["creado_utc"], metricas=man.get("metricas"),
                                  features_excluidas=man.get("features_excluidas", []),
                                  features=ev.get("features") or man.get("features"), importancias=ev.get("importancias", []),
                                  filas_entrenamiento=ev.get("filas_entrenamiento"), algoritmo=ev.get("algoritmo"),
                                  horizonte_dias=ev.get("horizonte_dias"), umbrales=ev.get("umbrales")))
        return self._fuente, info


# ------------------------------------------------------------------ ejecución

def _entorno_spark() -> dict:
    env = dict(os.environ, PYTHONIOENCODING="utf-8", ENABLE_FINAL_GOLD_WRITE="true")
    hadoop = RAIZ / ".venv/hadoop"
    if os.name == "nt" and hadoop.is_dir() and not env.get("HADOOP_HOME"):
        env["HADOOP_HOME"] = str(hadoop)
        env["PATH"] = f"{hadoop / 'bin'}{os.pathsep}{env.get('PATH', '')}"
    return env


def ejecutar(carpeta: str = DIR_DEFECTO, split: str = "2024-12-31", version_modelo: str = "rf-bvl-gold-v3",
             gold_dir: str | None = None, run_id: str | None = None) -> dict:
    from backend import exportar_gold
    salida = (RAIZ / carpeta).resolve()
    salida.mkdir(parents=True, exist_ok=True)
    if gold_dir:
        gold = Path(gold_dir).resolve()
        origen = json.loads((gold / "origen.json").read_text(encoding="utf-8"))
    else:
        origen = exportar_gold.exportar()
        gold = Path(origen["carpeta"])
    versiones = json.loads((gold / "versiones_gold.json").read_text(encoding="utf-8"))
    run_id = run_id or f"local-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"
    db, staging, evaluacion = salida / f"riesgo_{run_id}.sqlite", salida / "ml_staging.sqlite", salida / f"evaluacion_{run_id}.json"
    cmd = [sys.executable, "-m", "scripts.processing.riesgo", "--env", "local", "--data", str(gold), "--split", split,
           "--version", version_modelo, "--gold", *[versiones[t] for t in exportar_gold.TABLAS], "--run-id", run_id,
           "--attempt-id", "1", "--models-root", str(salida / "modelos"), "--db", str(db), "--staging-db", str(staging),
           "--evaluacion", str(evaluacion)]
    r = subprocess.run(cmd, cwd=RAIZ, env=_entorno_spark(), capture_output=True, text=True, encoding="utf-8", errors="replace")
    if r.returncode != 0:
        raise RuntimeError(f"El pipeline ML local falló:\n{r.stderr[-3000:]}")
    rep = json.loads(evaluacion.read_text(encoding="utf-8"))
    man = dict(run_id=run_id, modelo_version=version_modelo, split=split, db=str(db), evaluacion=str(evaluacion),
               gold_dir=str(gold), version_gold=versiones["mercado_valor_diario"], gold_exportado_utc=origen.get("exportado_utc"),
               modelo_uri=rep.get("modelo_uri"), features=rep.get("features"), features_excluidas=rep.get("features_excluidas"),
               metricas=dict(modelo=rep["modelo"], baseline=rep["baseline"], clase_baseline=rep["clase_baseline"]),
               creado_utc=datetime.now(timezone.utc).isoformat(), publicado=False,
               nota="Predicciones locales sobre una copia de Gold real; no publicadas en BigQuery.")
    (salida / "manifiesto.json").write_text(json.dumps(man, indent=2, ensure_ascii=False), encoding="utf-8")
    return man


def main():
    p = argparse.ArgumentParser(description="ML local sobre Gold real (sin escrituras en GCP)")
    p.add_argument("--carpeta", default=DIR_DEFECTO)
    p.add_argument("--split", default="2024-12-31", help="Último día de entrenamiento; se evalúa después")
    p.add_argument("--version-modelo", default="rf-bvl-gold-v3")
    p.add_argument("--gold-dir", help="Reutiliza una copia ya exportada (carpeta con origen.json)")
    a = p.parse_args()
    man = ejecutar(a.carpeta, a.split, a.version_modelo, a.gold_dir)
    m = man["metricas"]["modelo"]
    print(json.dumps(dict(run_id=man["run_id"], precision_alto=m["precision_alto"], recall_alto=m["recall_alto"],
                          f1_alto=m["f1_alto"], features_excluidas=man["features_excluidas"], manifiesto=str(Path(a.carpeta) / "manifiesto.json")),
                     indent=2, ensure_ascii=False))
    print(f"\nPara verlo en la web:  $env:BVL_ML_LOCAL=\"{a.carpeta}\"; python -m backend.api")


if __name__ == "__main__":
    main()
