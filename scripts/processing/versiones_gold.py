"""Verificación de las versiones Gold declaradas (`--gold`) contra los metadatos oficiales.

- gcp: etiqueta `GOLD_VERSION_LABEL` (predeterminada `version_gold`) de cada tabla en
  `<proyecto>.<dataset Gold>`; se lee con `client.get_table` (metadatos, sin escanear datos).
- local: `versiones_gold.json` del snapshot. Si falta, se acepta con advertencia para no
  romper snapshots generados antes de este control (la muestra nueva siempre lo escribe).
Cualquier diferencia detiene el pipeline antes de leer datos o entrenar.
"""
from __future__ import annotations

import json
import os
from pathlib import Path

TABLAS = ("mercado_valor_diario", "actividad_sab_diaria", "empresa_trimestre")


class VersionGoldError(ValueError):
    pass


def oficiales_gcp(client, proyecto: str, dataset: str, etiqueta: str | None = None) -> dict:
    etiqueta = etiqueta or os.getenv("GOLD_VERSION_LABEL", "version_gold")
    out = {}
    for t in TABLAS:
        tabla = client.get_table(f"{proyecto}.{dataset}.{t}")
        valor = (tabla.labels or {}).get(etiqueta)
        if not valor:
            raise VersionGoldError(f"La tabla {dataset}.{t} no declara la etiqueta oficial '{etiqueta}'.")
        out[t] = valor
    return out


def oficiales_local(carpeta: Path) -> dict | None:
    p = Path(carpeta) / "versiones_gold.json"
    return json.loads(p.read_text(encoding="utf-8")) if p.is_file() else None


def verificar(declaradas, oficiales: dict | None) -> dict:
    declaradas = dict(zip(TABLAS, declaradas))
    if oficiales is None:
        print("ADVERTENCIA: snapshot sin versiones_gold.json; versiones declaradas sin verificar.")
        return declaradas
    distintas = {t: (declaradas[t], oficiales.get(t)) for t in TABLAS
                 if str(declaradas[t]).lower() != str(oficiales.get(t, "")).lower()}
    if distintas:
        detalle = ", ".join(f"{t}: declarada {d} ≠ oficial {o}" for t, (d, o) in distintas.items())
        raise VersionGoldError(f"Versiones Gold no coinciden con los metadatos oficiales ({detalle}).")
    return declaradas
