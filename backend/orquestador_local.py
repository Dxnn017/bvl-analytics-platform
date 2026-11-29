"""Orquestador local: simula el Cloud Workflow de ingesta para la demo sin GCP.

Corre como proceso aparte del backend (igual que Workflows), lo lanza `WorkflowsLocal`:
    python -m backend.orquestador_local --ejecucion <nombre>

Etapas, todas bajo BVL_LOCAL_ROOT (outputs/tmp/plataforma_local):
1. BRONZE   copia inmutable `bronze/smv/cotizaciones/cotizaciones_<sha256>.json` (verifica SHA-256).
2. SILVER   registros normalizados en `silver/cotizaciones/run_id=<run_id>/cotizaciones.csv`.
3. QUALITY  reglas de entrada + valores sin ficha Gold (RUC/ISIN) ⇒ RECHAZADO con motivo.
4. GOLD     snapshot nuevo `gold/<run_id>/` = Gold vigente + filas nuevas/corregidas; el
            retorno proviene de la fuente (Cierre_Actual / Cierre_Anterior − 1). Actualiza
            `gold/ACTUAL.json` y `gold/historial.jsonl` (antes/después).
5. ML       `scripts.processing.riesgo --env local --load-model` con el mismo run_id/attempt_id.
            Publica en la SQLite final solo si ENABLE_FINAL_GOLD_WRITE=true; si no, en staging.
            Se omite si no existe el modelo (LOCAL_ML_MODEL) o LOCAL_ML_ENABLED=false.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import shutil
import subprocess
import sys
from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd

from backend.config import RAIZ, Config, _bool, cargar
from backend.consultas import ConsultasLocal
from backend.orquestacion import WorkflowsLocal
from backend.validacion import registros, validar_json

TABLAS = ("mercado_valor_diario", "actividad_sab_diaria", "empresa_trimestre")
ESTATICAS = ("ruc", "codigo_isin", "moneda_referencia", "nemonico_original", "tipo_cambio_venta", "embig_peru",
             "razon_social", "tipo_valor", "descripcion")
PRECIOS = ("precio_anterior", "precio_cierre", "precio_apertura", "precio_maximo", "precio_minimo",
           "precio_promedio", "monto_negociado")


class Rechazo(Exception):
    def __init__(self, fase, motivo):
        super().__init__(motivo)
        self.fase, self.motivo = fase, motivo


def _versiones(carpeta: Path) -> dict:
    p = carpeta / "versiones_gold.json"
    return json.loads(p.read_text(encoding="utf-8")) if p.is_file() else {t: "muestra1" for t in TABLAS}


def construir_gold(base: Path, destino: Path, filas: list[dict], run_id: str) -> dict:
    """Gold vigente + filas del lote. Devuelve conteos; no toca `base`."""
    mercado = pd.read_csv(base / "mercado_valor_diario.csv", dtype={"nemonico": str, "ruc": str, "codigo_isin": str})
    conocidos = set(mercado["nemonico"])
    sin_ficha = sorted({f["nemonico"] for f in filas} - conocidos)
    if sin_ficha:
        raise Rechazo("QUALITY", "Valores sin ficha en Gold (RUC/ISIN no vinculados): " + ", ".join(sin_ficha[:10]))
    hoy = date.today().isoformat()
    if "fecha_ingesta" not in mercado:
        mercado["fecha_ingesta"] = pd.NA
    clave = mercado.set_index(["nemonico", "fecha"]).index
    nuevas = corregidas = sin_cambio = 0
    nuevas_filas, afectados = [], set()
    for f in filas:
        fila = dict(fecha=f["fecha"], nemonico=f["nemonico"], **{k: f[k] for k in PRECIOS})
        ant = f["precio_anterior"]
        fila["retorno_diario_pct"] = (f["precio_cierre"] / ant - 1) * 100 if ant else None
        if ant and f["precio_maximo"] is not None and f["precio_minimo"] is not None:
            fila["rango_intradia_pct"] = 100 * (f["precio_maximo"] - f["precio_minimo"]) / ant
        fila["fecha_ingesta"] = hoy
        if (f["nemonico"], f["fecha"]) in clave:
            i = mercado.index[(mercado["nemonico"] == f["nemonico"]) & (mercado["fecha"] == f["fecha"])][0]
            iguales = all(pd.notna(mercado.at[i, k]) and fila[k] is not None and abs(float(mercado.at[i, k]) - fila[k]) < 1e-9
                          for k in ("precio_cierre", "monto_negociado") if k in mercado)
            if iguales:
                sin_cambio += 1
                continue
            for k, v in fila.items():
                if k in mercado:
                    mercado.at[i, k] = v
            corregidas += 1
        else:
            previo = mercado[(mercado["nemonico"] == f["nemonico"]) & (mercado["fecha"] < f["fecha"])]
            plantilla = (previo.sort_values("fecha").iloc[-1] if len(previo)
                         else mercado[mercado["nemonico"] == f["nemonico"]].iloc[0])
            for k in ESTATICAS:
                if k in mercado and k not in fila:
                    fila[k] = plantilla[k] if k != "descripcion" or f.get("descripcion") is None else f["descripcion"]
            nuevas_filas.append(fila)
            nuevas += 1
        afectados.add(f["nemonico"])
    if nuevas_filas:
        mercado = pd.concat([mercado, pd.DataFrame(nuevas_filas)], ignore_index=True)
    if not (nuevas or corregidas):
        return dict(nuevas=0, corregidas=0, sin_cambio=sin_cambio, snapshot=None)
    mercado = mercado.sort_values(["nemonico", "fecha"]).reset_index(drop=True)
    if "dias_desde_cierre_anterior" in mercado:
        # Entero nullable: el CSV debe conservar "3" y no "3.0" (Spark lo lee como int en FAILFAST).
        mercado["dias_desde_cierre_anterior"] = pd.to_numeric(mercado["dias_desde_cierre_anterior"]).astype("Int64")
        for nem in afectados:
            sel = mercado["nemonico"] == nem
            dias = pd.to_datetime(mercado.loc[sel, "fecha"]).diff().dt.days
            mercado.loc[sel, "dias_desde_cierre_anterior"] = dias.astype("Int64")
    tmp = destino.with_name(destino.name + ".part")
    shutil.rmtree(tmp, ignore_errors=True)
    tmp.mkdir(parents=True)
    mercado.to_csv(tmp / "mercado_valor_diario.csv", index=False, quoting=csv.QUOTE_MINIMAL)
    for t in TABLAS[1:]:
        shutil.copy2(base / f"{t}.csv", tmp / f"{t}.csv")
    versiones = dict(_versiones(base), mercado_valor_diario=f"local-{run_id[:12]}")
    (tmp / "versiones_gold.json").write_text(json.dumps(versiones, indent=2), encoding="utf-8")
    if destino.exists():
        raise FileExistsError(f"El snapshot {destino} ya existe; no se sobrescribe.")
    tmp.rename(destino)
    return dict(nuevas=nuevas, corregidas=corregidas, sin_cambio=sin_cambio, snapshot=str(destino),
                versiones=versiones)


def ejecutar(nombre: str, cfg: Config | None = None) -> dict:
    cfg = cfg or cargar()
    wf = WorkflowsLocal(cfg)
    arg = wf.argumento(nombre)
    run_id, attempt = arg["run_id"], str(arg.get("attempt_id", "1"))
    raiz = Path(cfg.raiz_local)
    etapas = []

    def paso(etapa):
        wf.actualizar(nombre, estado="ACTIVE", paso=etapa)

    def ok(etapa, **detalle):
        etapas.append(dict(etapa=etapa, estado="OK", **detalle))

    try:
        paso("BRONZE")
        contenido = Path(arg["landing_uri"]).read_bytes()
        sha = hashlib.sha256(contenido).hexdigest()
        if sha != arg["sha256"]:
            raise Rechazo("BRONZE", "El original en landing no coincide con su SHA-256 declarado.")
        bronze = raiz / "bronze/smv/cotizaciones" / f"cotizaciones_{sha}.json"
        bronze.parent.mkdir(parents=True, exist_ok=True)
        if not bronze.exists():
            shutil.copy2(arg["landing_uri"], bronze)
        ok("BRONZE", ruta=str(bronze))

        paso("SILVER")
        informe = validar_json(contenido, arg.get("nombre_archivo") or "lote.json", cfg.limite_bytes)
        if not informe["valido"]:
            raise Rechazo("QUALITY", "; ".join(informe["errores"]))
        filas = registros(contenido)
        silver = raiz / f"silver/cotizaciones/run_id={run_id}/cotizaciones.csv"
        silver.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(filas).to_csv(silver, index=False)
        ok("SILVER", ruta=str(silver), filas=len(filas))

        paso("QUALITY")
        futuras = sorted({f["fecha"] for f in filas if f["fecha"] > date.today().isoformat()})
        if futuras:
            raise Rechazo("QUALITY", "Cotizaciones con fecha futura: " + ", ".join(futuras[:5]))
        consultas = ConsultasLocal(cfg)
        base = consultas.gold_actual()
        destino = raiz / "gold" / run_id
        paso("GOLD")
        gold = construir_gold(base, destino, filas, run_id)       # puede rechazar por Quality
        ok("QUALITY", reglas=["contrato SMV", "clave valor+fecha única", "fechas no futuras", "valor con ficha Gold"])
        if gold["snapshot"] is None:
            ok("GOLD", detalle="Sin cambios respecto de Gold vigente", sin_cambio=gold["sin_cambio"])
            wf.actualizar(nombre, estado="SUCCEEDED", paso="GOLD",
                          resultado=dict(estado="PROCESADO", fase="GOLD_SIN_CAMBIOS", etapas=etapas, **gold))
            return wf.estado(nombre)
        ahora = datetime.now(timezone.utc).isoformat()
        (raiz / "gold").mkdir(parents=True, exist_ok=True)
        actual_tmp = raiz / "gold" / "ACTUAL.json.part"
        actual_tmp.write_text(json.dumps(dict(dir=gold["snapshot"], run_id=run_id, creado=ahora)), encoding="utf-8")
        os.replace(actual_tmp, raiz / "gold" / "ACTUAL.json")
        with (raiz / "gold" / "historial.jsonl").open("a", encoding="utf-8") as h:
            h.write(json.dumps(dict(run_id=run_id, antes=str(base), despues=gold["snapshot"], creado=ahora)) + "\n")
        ok("GOLD", snapshot=gold["snapshot"], nuevas=gold["nuevas"], corregidas=gold["corregidas"],
           sin_cambio=gold["sin_cambio"])

        paso("ML")
        fase = "GOLD"
        modelo = Path(os.getenv("LOCAL_ML_MODEL") or RAIZ / "outputs/tmp/rf-v1")
        if not _bool(os.getenv("LOCAL_ML_ENABLED"), True) or not modelo.exists():
            etapas.append(dict(etapa="ML", estado="OMITIDO",
                               detalle=f"Modelo no disponible en {modelo} o LOCAL_ML_ENABLED=false."))
        else:
            v = gold["versiones"]
            cmd = [sys.executable, "-m", "scripts.processing.riesgo", "--env", "local", "--load-model",
                   "--data", gold["snapshot"], "--model", str(modelo),
                   "--version", os.getenv("LOCAL_ML_VERSION", "rf-v1"),
                   "--gold", v["mercado_valor_diario"], v["actividad_sab_diaria"], v["empresa_trimestre"],
                   "--run-id", run_id, "--attempt-id", attempt, "--db", str(cfg.ml_db),
                   "--staging-db", str(cfg.ml_staging_db)]
            r = subprocess.run(cmd, cwd=RAIZ, capture_output=True, text=True, timeout=1800, env=dict(os.environ))
            if r.returncode != 0:
                raise RuntimeError("Job ML falló: " + (r.stderr or r.stdout)[-1500:])
            fase = "ML_PUBLICADO" if cfg.enable_final_gold_write else "ML_STAGING"
            ok("ML", destino="final" if cfg.enable_final_gold_write else "staging", attempt_id=attempt)
        wf.actualizar(nombre, estado="SUCCEEDED", paso=fase,
                      resultado=dict(estado="PROCESADO", fase=fase, etapas=etapas,
                                     **{k: gold[k] for k in ("nuevas", "corregidas", "sin_cambio", "snapshot")}))
    except Rechazo as exc:
        etapas.append(dict(etapa=exc.fase, estado="RECHAZADO", motivo=exc.motivo))
        wf.actualizar(nombre, estado="SUCCEEDED", paso=exc.fase,
                      resultado=dict(estado="RECHAZADO", fase=exc.fase, motivo=exc.motivo, etapas=etapas))
    except Exception as exc:  # noqa: BLE001 - la falla queda registrada en la ejecución
        etapas.append(dict(etapa="ERROR", estado="FALLIDO", motivo=str(exc)))
        wf.actualizar(nombre, estado="FAILED", error=str(exc)[-2000:],
                      resultado=dict(estado="RECHAZADO", fase="WORKFLOW", motivo=str(exc)[-2000:], etapas=etapas))
    return wf.estado(nombre)


def main():
    p = argparse.ArgumentParser(description="Orquestador local de ingesta (simula Cloud Workflows)")
    p.add_argument("--ejecucion", required=True)
    print(json.dumps(ejecutar(p.parse_args().ejecucion), default=str))


if __name__ == "__main__":
    main()
