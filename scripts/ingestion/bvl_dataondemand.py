#!/usr/bin/env python3
"""Descarga cotizaciones diarias OFICIALES de la BVL y las deja en el formato SMV que acepta «Cargar datos».

Fuente: API pública que usa www.bvl.com.pe (ficha de cada emisor):
    https://dataondemand.bvl.com.pe/v1/issuers/stock/{nemonico}?startDate=AAAA-MM-DD&endDate=AAAA-MM-DD
(ambos límites son EXCLUSIVOS). Verificado contra Gold oficial: el 30/12/2025 cierre, cierre anterior,
apertura y monto (solAmountNegotiated) coinciden exactamente para VOLCABC1, ALICORC1, BAP y SCCO.

    python -m scripts.ingestion.bvl_dataondemand --desde 2026-01-01 --hasta 2026-12-02 --salida outputs/bvl_2026

Escribe un JSON por mes (`cotizaciones_bvl_AAAAMM.json`, `{"Resultado": [...]}` con los 12 campos SMV),
valida cada archivo con la misma prevalidación de la web y deja `manifiesto.json` (fuente, filas, SHA-256).
No escribe en GCP: los archivos se suben a mano desde la web para que recorran el pipeline.
Mapeo: date→FechaCotizacion, yesterday→FechaAnterior, yesterdayClose→Cierre_Anterior, close→Cierre_Actual,
open/high/low/average→Apertura/Maxima/Minima/Promedio, solAmountNegotiated→Monto_Negociado (soles, como Gold).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import time
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests

API = "https://dataondemand.bvl.com.pe/v1/issuers/stock/{}"
CABECERAS = {"User-Agent": "Mozilla/5.0 (bvl-analytics academico)", "Accept": "application/json",
             "Referer": "https://www.bvl.com.pe/"}


def _f(d: str) -> str:
    return datetime.strptime(d[:10], "%Y-%m-%d").strftime("%d/%m/%Y")


def nemonicos_gold(gold_csv: Path, desde_actividad: str) -> tuple[list[str], dict]:
    """Valores de Gold con cotización desde `desde_actividad` y su descripción (para el campo Descripcion)."""
    g = pd.read_csv(gold_csv, usecols=["nemonico", "fecha", "descripcion", "precio_cierre"], dtype={"nemonico": str})
    act = g[(g["fecha"] >= desde_actividad) & (g["precio_cierre"] > 0)]
    desc = (g.dropna(subset=["descripcion"]).sort_values("fecha").groupby("nemonico")["descripcion"].last().to_dict())
    return sorted(act["nemonico"].dropna().unique()), desc


def descargar(nem: str, desde: date, hasta: date, sesion: requests.Session) -> list[dict]:
    p = dict(startDate=(desde - timedelta(days=1)).isoformat(), endDate=(hasta + timedelta(days=1)).isoformat())
    for intento in range(3):
        try:
            r = sesion.get(API.format(nem), params=p, headers=CABECERAS, timeout=60)
            if r.status_code == 404:
                return []
            r.raise_for_status()
            return r.json() or []
        except (requests.RequestException, ValueError):
            time.sleep(2 * (intento + 1))
    raise RuntimeError(f"No se pudo descargar {nem} tras 3 intentos")


def a_smv(x: dict, descripcion: str | None) -> dict | None:
    """Fila de la API → fila SMV. Se descarta si falta el cierre o el cierre anterior (no se inventan)."""
    if x.get("close") in (None, 0) or x.get("yesterdayClose") in (None, 0) or not x.get("yesterday"):
        return None
    cierre = x["close"]
    num = lambda k: x[k] if x.get(k) is not None else cierre      # sin negociación intradía: el cierre
    return {"FechaCotizacion": f"{_f(x['date'])} 00:00:00", "Valor": x["nemonico"],
            "Descripcion": descripcion or x["nemonico"], "FechaAnterior": f"{_f(x['yesterday'])} 00:00:00",
            "Cierre_Anterior": x["yesterdayClose"], "Cierre_Actual": cierre, "Apertura_Actual": num("open"),
            "Maxima_Actual": num("high"), "Minima_Actual": num("low"), "Promedio_Actual": num("average"),
            "Monto_Negociado": round(float(x.get("solAmountNegotiated") or 0.0), 6),
            "FechaRegistro": f"{_f(x['date'])} 00:00:00"}


def main():
    ap = argparse.ArgumentParser(description="Cotizaciones BVL (dataondemand) → JSON SMV para «Cargar datos»")
    ap.add_argument("--desde", required=True, help="AAAA-MM-DD (incluido)")
    ap.add_argument("--hasta", default=date.today().isoformat(), help="AAAA-MM-DD (incluido)")
    ap.add_argument("--salida", default="outputs/bvl_dataondemand")
    ap.add_argument("--gold", default="ops/pipeline_web/base/gold/mercado_valor_diario.csv",
                    help="Gold base: define qué valores descargar (solo los que tienen ficha RUC/ISIN)")
    ap.add_argument("--actividad-desde", default="2025-01-01", help="Valores con cotización en Gold desde esta fecha")
    ap.add_argument("--nemonicos", help="Lista separada por comas (por defecto, los activos en Gold)")
    ap.add_argument("--pausa", type=float, default=0.4, help="Segundos entre consultas (respeto al servidor)")
    a = ap.parse_args()
    desde, hasta = date.fromisoformat(a.desde), date.fromisoformat(a.hasta)
    noms, desc = nemonicos_gold(Path(a.gold), a.actividad_desde)
    if a.nemonicos:
        noms = [n.strip() for n in a.nemonicos.split(",") if n.strip()]
    salida = Path(a.salida)
    salida.mkdir(parents=True, exist_ok=True)
    por_mes, sin_datos, descartadas = defaultdict(list), [], 0
    with requests.Session() as s:
        for i, nem in enumerate(noms, 1):
            filas = descargar(nem, desde, hasta, s)
            utiles = [f for f in (a_smv(x, desc.get(nem)) for x in filas if desde.isoformat() <= x["date"][:10] <= hasta.isoformat()) if f]
            descartadas += len(filas) - len(utiles)
            if not utiles:
                sin_datos.append(nem)
            for f in utiles:
                d = datetime.strptime(f["FechaCotizacion"][:10], "%d/%m/%Y")
                por_mes[f"{d:%Y%m}"].append(f)
            if i % 25 == 0:
                print(f"  {i}/{len(noms)} valores consultados", flush=True)
            time.sleep(a.pausa)
    from backend.validacion import validar_json
    archivos = []
    for mes in sorted(por_mes):
        filas = sorted(por_mes[mes], key=lambda f: (f["FechaCotizacion"][6:10] + f["FechaCotizacion"][3:5] + f["FechaCotizacion"][:2], f["Valor"]))
        cuerpo = json.dumps({"Resultado": filas}, ensure_ascii=False, indent=1, allow_nan=False).encode("utf-8")
        nombre = f"cotizaciones_bvl_{mes}.json"
        (salida / nombre).write_bytes(cuerpo)
        v = validar_json(cuerpo, nombre)
        sesiones = sorted({f["FechaCotizacion"][:10] for f in filas})
        archivos.append(dict(archivo=nombre, filas=len(filas), sesiones=len(sesiones), valores=len({f["Valor"] for f in filas}),
                             primera=sesiones[0], ultima=sesiones[-1], bytes=len(cuerpo),
                             sha256=hashlib.sha256(cuerpo).hexdigest(), valido=v["valido"], errores=v["errores"][:3]))
        print(f"{nombre}: {len(filas)} filas, {len(sesiones)} sesiones, válido={v['valido']} {v['errores'][:1]}")
    man = dict(fuente=API.format("{nemonico}"), consultado_utc=datetime.now(timezone.utc).isoformat(),
               desde=a.desde, hasta=a.hasta, valores_consultados=len(noms), valores_sin_datos=sin_datos,
               filas_descartadas_sin_cierre=descartadas, archivos=archivos,
               nota="Datos públicos de la Bolsa de Valores de Lima; formato SMV para la carga web.")
    (salida / "manifiesto.json").write_text(json.dumps(man, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps({k: man[k] for k in ("valores_consultados", "filas_descartadas_sin_cierre")}, ensure_ascii=False),
          "| sin datos:", len(sin_datos), "| salida:", salida)


if __name__ == "__main__":
    main()
