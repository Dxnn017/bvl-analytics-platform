"""Pipeline automatizado de punta a punta desde la web (modo local, sobre una copia de Gold REAL).

    python -m backend.pipeline_web preparar      # crea el entorno aislado (outputs/tmp/pipeline_web)
    .\\pipeline_web.ps1                           # lo prepara y levanta la web en http://localhost:8095

Flujo al subir un JSON en «Cargar datos»:
    landing (create-only) → BRONZE (copia inmutable, SHA-256) → SILVER (normalizado) → QUALITY (reglas)
    → GOLD (snapshot nuevo = Gold vigente + lote) → ML (Random Forest de Spark MLlib ya entrenado,
    mismo corte temporal) → publicación en la base ML local → la web lee el Gold y las predicciones nuevas.

Todo ocurre en `BVL_LOCAL_ROOT`; no escribe en BigQuery. En Cloud Run (BVL_PIPELINE_BUCKET) el estado
se guarda en GCS al terminar cada lote y se restaura al arrancar (`backend.persistencia`). La base es la copia de solo lectura
de `gold_analytics` exportada por `backend.exportar_gold` y el modelo/predicciones de `backend.ml_local`.
"""
from __future__ import annotations

import argparse
import json
import shutil
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

from backend.config import RAIZ, Config
from backend.consultas import ConsultasLocal
from scripts.integration import api as W
from scripts.integration import lectura as L

DIR_DEFECTO = RAIZ / "outputs/tmp/pipeline_web"
# Modelo + predicciones de backend.ml_local sobre la copia más reciente de Gold oficial (v02 incluye el 27/11/2026).
ML_DEFECTO = next((d for d in (RAIZ / "outputs/tmp/ml_gold_v02", RAIZ / "outputs/tmp/ml_gold_real")
                   if (d / "manifiesto.json").is_file()), RAIZ / "outputs/tmp/ml_gold_real")
FERIADOS = {(1, 1), (5, 1), (6, 29), (7, 28), (7, 29), (8, 30), (10, 8), (11, 1), (12, 8), (12, 25)}


# ------------------------------------------------------------------ lecturas de la web

class FuentePipeline(L.MuestraLocal):
    """Gold vigente del orquestador local + base ML publicada por el propio pipeline."""
    backend = "pipeline_local"

    def __init__(self, db, gold_dir, real: bool):
        super().__init__(db=db, gold_dir=gold_dir)
        self.sintetico = not real


class ServicioPipelineLocal(W.Servicio):
    """Lecturas de la web React en el modo pipeline: siempre el último snapshot Gold publicado."""

    def __init__(self, cfg: Config):
        super().__init__("sample")
        self.cfg = cfg

    def refrescar(self):   # las lecturas locales ya siguen al snapshot vigente (ACTUAL.json)
        pass

    def fuente(self, snapshot: str | None = None):
        consultas = ConsultasLocal(self.cfg)
        gold = consultas.gold_actual()
        real = gold_real(self.cfg)
        hist = consultas.historial()
        f = FuentePipeline(self.cfg.ml_db, gold, real)
        detalle = (f"Gold {'real (copia de BigQuery)' if real else 'sintético'} · snapshot {gold.name}"
                   f" · {len(hist)} ingesta(s) procesada(s) desde la web")
        return f, dict(backend="pipeline_local", sintetico=not real, origen="Pipeline local", detalle=detalle,
                       snapshot=gold.name, ingestas=len(hist))


def gold_real(cfg: Config) -> bool:
    return (Path(cfg.gold_base_dir) / "origen.json").is_file()


# ------------------------------------------------------------------ archivo de ejemplo

def siguiente_sesion(ultima: date, hoy: date | None = None) -> date | None:
    """Día hábil siguiente a la última sesión Gold (sin fines de semana ni feriados fijos de Perú)."""
    d = ultima + timedelta(days=1)
    while d.weekday() >= 5 or (d.month, d.day) in FERIADOS:
        d += timedelta(days=1)
    return d if d <= (hoy or date.today()) else None


def ejemplo(cfg: Config, n: int = 150, min_sesiones: int = 8) -> tuple[bytes, dict]:
    """JSON SMV (`Resultado`) para la sesión siguiente a la última de Gold, con los valores activos.

    Incluye los valores que cotizaron en al menos `min_sesiones` de las últimas 20 (≈ una sesión típica de la
    BVL, ~100 valores): así «Riesgo del día» y los KPI de la sesión nueva no quedan con pocos valores.

    Los precios parten del último cierre real de cada valor y se mueven según su volatilidad de 20 días
    (semilla fija por fecha): es un lote de PRUEBA del flujo, no una cotización publicada por la BVL.
    """
    gold = ConsultasLocal(cfg).gold_actual()
    m = pd.read_csv(gold / "mercado_valor_diario.csv", dtype={"nemonico": str},
                    usecols=lambda c: c in ("nemonico", "fecha", "descripcion", "precio_cierre", "monto_negociado",
                                            "retorno_diario_pct"))
    m["fecha"] = pd.to_datetime(m["fecha"])
    ultima = m["fecha"].max().date()
    nueva = siguiente_sesion(ultima)
    if nueva is None:
        raise ValueError(f"Gold ya llega a {ultima}: no hay una sesión siguiente que no sea futura.")
    sesiones = sorted(m["fecha"].unique())[-20:]
    rec = m[m["fecha"].isin(sesiones) & (m["precio_cierre"] > 0) & (m["monto_negociado"] > 0)]
    act = rec.groupby("nemonico").agg(dias=("fecha", "nunique"), monto=("monto_negociado", "median"))
    act = act[act["dias"] >= min(min_sesiones, int(act["dias"].max()))]
    top = act.sort_values(["dias", "monto"], ascending=False).head(n).index.tolist()
    rng = np.random.default_rng(int(nueva.strftime("%Y%m%d")))
    resultado = []
    for nem in top:
        h = m[(m["nemonico"] == nem) & (m["precio_cierre"] > 0)].sort_values("fecha")   # último cierre válido
        u = h.iloc[-1]
        vol = float(np.nanstd(h["retorno_diario_pct"].tail(20))) if h["retorno_diario_pct"].tail(20).notna().any() else 1.0
        ret = float(np.clip(rng.normal(0, min(vol or 1.0, 4.0)), -8, 8)) / 100
        ant = float(u["precio_cierre"])
        cierre = round(ant * (1 + ret), 4)
        apertura = round(ant * (1 + ret * rng.uniform(0, 0.6)), 4)
        maximo = round(max(cierre, apertura, ant) * (1 + abs(rng.normal(0, 0.004))), 4)
        minimo = round(min(cierre, apertura, ant) * (1 - abs(rng.normal(0, 0.004))), 4)
        montos = h["monto_negociado"][h["monto_negociado"] > 0].tail(20)
        monto = round(float(montos.median() if len(montos) else 1000.0) * rng.uniform(0.6, 1.5), 2)
        desc = u.get("descripcion")
        f, fa = nueva.strftime("%d/%m/%Y"), u["fecha"].strftime("%d/%m/%Y")
        resultado.append({"FechaCotizacion": f"{f} 00:00:00", "Valor": nem,
                          "Descripcion": desc if isinstance(desc, str) and desc.strip() else nem,
                          "FechaAnterior": f"{fa} 00:00:00", "Cierre_Anterior": ant, "Cierre_Actual": cierre,
                          "Apertura_Actual": apertura, "Maxima_Actual": maximo, "Minima_Actual": minimo,
                          "Promedio_Actual": round((maximo + minimo) / 2, 4), "Monto_Negociado": monto,
                          "FechaRegistro": f"{f} 18:00:00"})
    info = dict(fecha=nueva.isoformat(), ultima_gold=ultima.isoformat(), valores=top,
                nombre=f"cotizaciones_{nueva:%Y%m%d}.json")
    # allow_nan=False: el contrato SMV rechaza NaN/Infinity; si algo se colara, falla aquí y no en la web.
    return json.dumps({"Resultado": resultado}, ensure_ascii=False, indent=2, allow_nan=False).encode("utf-8"), info


# ------------------------------------------------------------------ preparación del entorno

def _gold_base() -> Path | None:
    raiz = RAIZ / "outputs/tmp/gold_bigquery"
    cands = sorted((d for d in raiz.iterdir() if (d / "origen.json").is_file()), key=lambda d: d.stat().st_mtime) \
        if raiz.is_dir() else []
    return cands[-1] if cands else None


def _manifiesto(ml_dir: Path) -> dict | None:
    """Manifiesto de backend.ml_local; las rutas relativas (imagen de Cloud Run) se resuelven contra ml_dir."""
    p = Path(ml_dir) / "manifiesto.json"
    if not p.is_file():
        return None
    man = json.loads(p.read_text(encoding="utf-8"))
    for k in ("db", "evaluacion", "modelo_uri", "gold_dir"):
        if man.get(k) and not Path(man[k]).is_absolute():
            man[k] = str((Path(ml_dir) / man[k]).resolve())
    return man


def empaquetar(destino: Path, ml_dir: Path = ML_DEFECTO) -> Path:
    """Base portátil para la imagen: destino/gold (copia Gold real) y destino/ml (modelo, base ML, evaluación)."""
    man = _manifiesto(ml_dir)
    if man is None:
        raise SystemExit(f"Falta {ml_dir}/manifiesto.json: ejecuta python -m backend.ml_local")
    destino = Path(destino)
    if destino.exists():
        shutil.rmtree(destino)
    shutil.copytree(man["gold_dir"], destino / "gold")
    (destino / "ml").mkdir(parents=True)
    shutil.copytree(man["modelo_uri"], destino / "ml/modelo")
    shutil.copy2(man["db"], destino / "ml/riesgo.sqlite")
    shutil.copy2(man["evaluacion"], destino / "ml/evaluacion.json")
    port = dict(man, db="riesgo.sqlite", evaluacion="evaluacion.json", modelo_uri="modelo", gold_dir="../gold")
    (destino / "ml/manifiesto.json").write_text(json.dumps(port, indent=2, ensure_ascii=False), encoding="utf-8")
    return destino


def base_id(man: dict | None, gold: Path) -> str:
    """Identifica la base (versión Gold + corrida del modelo): el estado guardado solo se restaura sobre la misma."""
    v = json.loads((Path(gold) / "versiones_gold.json").read_text(encoding="utf-8")) if (Path(gold) / "versiones_gold.json").is_file() else {}
    # BVL_PIPELINE_EPOCA: cambiarla al desplegar archiva en GCS los lotes guardados y arranca con la base limpia.
    import os
    return (f"{v.get('mercado_valor_diario', Path(gold).name)}__{(man or {}).get('run_id', 'sin-modelo')}"
            f"__{os.getenv('BVL_PIPELINE_EPOCA', '1')}")


def preparar(destino: Path = DIR_DEFECTO, limpiar: bool = False, ml_dir: Path = ML_DEFECTO) -> dict:
    """Entorno aislado: carpeta de la plataforma + base ML sembrada con la corrida local sobre Gold real.

    Devuelve las variables de entorno con las que arrancar `python -m backend.api`.
    """
    destino = Path(destino)
    if limpiar and destino.exists():
        shutil.rmtree(destino)
    destino.mkdir(parents=True, exist_ok=True)
    man = _manifiesto(ml_dir)
    gold = Path(man["gold_dir"]) if man and Path(man["gold_dir"]).is_dir() else _gold_base()
    env = dict(BVL_ENV="local", BVL_LECTURAS="local", BVL_WEB_PIPELINE="1", BVL_LOCAL_ROOT=str(destino),
               ML_DB=str(destino / "riesgo.sqlite"), ML_STAGING_DB=str(destino / "ml_staging.sqlite"),
               ML_EVALUACION=str(destino / "evaluacion.json"), ENABLE_FINAL_GOLD_WRITE="true",
               BVL_PRECALENTAR="0", LOCAL_WORKFLOW_AUTORUN="true")
    if (RAIZ / ".venv/hadoop/bin").is_dir():      # Spark local en Windows (winutils)
        env["HADOOP_HOME"] = str(RAIZ / ".venv/hadoop")
    if gold is None:          # sin copia de Gold real: muestra sintética del repositorio
        env["BVL_GOLD_BASE_DIR"] = str(RAIZ / "data/sample")
        modelo = RAIZ / "outputs/tmp/e2e/modelos/rf-e2e/e2etrain_attempt_1"
        if modelo.exists():
            env.update(LOCAL_ML_MODEL=str(modelo), LOCAL_ML_VERSION="rf-e2e")
        semilla_db, semilla_ev = RAIZ / "outputs/riesgo.sqlite", None
    else:
        env["BVL_GOLD_BASE_DIR"] = str(gold)
        semilla_db = Path(man["db"]) if man else None
        semilla_ev = Path(man["evaluacion"]) if man else None
        env["BVL_PIPELINE_BASE_ID"] = base_id(man, gold)
        if man and Path(man.get("modelo_uri") or "").exists():
            env.update(LOCAL_ML_MODEL=man["modelo_uri"], LOCAL_ML_VERSION=man["modelo_version"], LOCAL_ML_SPLIT=man["split"])
        else:
            env["LOCAL_ML_ENABLED"] = "false"
    if not (destino / "riesgo.sqlite").exists() and semilla_db and semilla_db.is_file():
        shutil.copy2(semilla_db, destino / "riesgo.sqlite")
    if not (destino / "evaluacion.json").exists() and semilla_ev and semilla_ev.is_file():
        shutil.copy2(semilla_ev, destino / "evaluacion.json")
    (destino / "entorno.json").write_text(json.dumps(env, indent=2), encoding="utf-8")
    return env


def main():
    import os
    p = argparse.ArgumentParser(description="Pipeline automatizado desde la web (local, Gold real)")
    sub = p.add_subparsers(dest="cmd", required=True)
    a = sub.add_parser("preparar")
    a.add_argument("--carpeta", default=str(DIR_DEFECTO))
    a.add_argument("--limpiar", action="store_true", help="Borra el entorno y vuelve al Gold original")
    a.add_argument("--formato", choices=["json", "ps1"], default="json")
    e = sub.add_parser("empaquetar", help="Base portátil (Gold + modelo) para la imagen de Cloud Run")
    e.add_argument("destino")
    s = sub.add_parser("servir", help="Prepara el entorno y levanta backend.api (contenedor de Cloud Run)")
    s.add_argument("--base", default=os.getenv("BVL_PIPELINE_BASE", "/app/pipeline_base"))
    s.add_argument("--carpeta", default=os.getenv("BVL_LOCAL_ROOT", "/tmp/pipeline_web"))
    r = sub.add_parser("reiniciar", help="Archiva en GCS los lotes guardados: la próxima instancia arranca con la base")
    r.add_argument("--base", default=os.getenv("BVL_PIPELINE_BASE", "/app/pipeline_base"))
    args = p.parse_args()
    if args.cmd == "reiniciar":
        from backend import persistencia
        print(persistencia.reiniciar(""))
        return
    if args.cmd == "empaquetar":
        print(empaquetar(Path(args.destino)))
        return
    if args.cmd == "servir":
        from backend import persistencia
        ml_dir = Path(args.base) / "ml"
        man = _manifiesto(ml_dir)
        print("[pipeline_web]", persistencia.restaurar(Path(args.carpeta), base_id(man, Path(man["gold_dir"]))), flush=True)
        os.environ.update(preparar(Path(args.carpeta), ml_dir=ml_dir))
        import uvicorn
        from backend.api import app
        uvicorn.run(app, host="0.0.0.0", port=int(os.getenv("PORT", "8080")), log_level="info")
        return
    env = preparar(Path(args.carpeta), args.limpiar)
    if args.formato == "ps1":
        print("\n".join(f"$env:{k} = '{v}'" for k, v in env.items()))
    else:
        print(json.dumps(env, indent=2))


if __name__ == "__main__":
    main()
