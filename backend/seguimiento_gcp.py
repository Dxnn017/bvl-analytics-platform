"""Seguimiento de un lote en GCP leyendo SOLO los recibos oficiales (lectura, sin escrituras).

Contratos que se respetan:
- Landing (pipeline-daniela, recibir_cotizaciones_landing): el objeto en
  gs://<bronze>/landing/<fuente>/... con su `generation` acredita la RECEPCIÓN; no hay run_id.
- Asignación de run_id: la hace la orquestación aprobada por Quality. Si publica un índice
  (RUN_INDEX_URI_TEMPLATE con {preflight_id}) con {"run_id", "attempt_id"}, se usa.
- Silver F8 (f8_cotizaciones_resultado_gcs): gs://<control>/audit/silver/cotizaciones/
  run_id=<run>/attempt_id=<attempt>/result.json (SIN_CAMBIOS | STAGING_VALIDADO_NO_PUBLICADO |
  BLOQUEADO_CORRECCIONES) o failure.json (FALLO). Siempre `publicado: false`.
- Gold incremental (analytics-piero, resultado_run.json): `status`, `metrics`,
  `previous_gold_version`, `applied_gold_version`, `bigquery_committed`, `visible_as_production`.
  "No mostrar los datos como productivos mientras bigquery_committed y visible_as_production
  sean false" → PUBLICADO exige ambos y que applied_gold_version coincida con la etiqueta
  `version_gold` vigente en BigQuery.
"""
from __future__ import annotations

import json
import re

RECIBIDO, EN_PROCESO, PROCESADO, SIN_CAMBIOS, RECHAZADO, PUBLICADO = (
    "RECIBIDO", "EN_PROCESO", "PROCESADO", "SIN_CAMBIOS", "RECHAZADO", "PUBLICADO")
PREFLIGHT = re.compile(r"^(smv|bvl)-cotizaciones-[0-9a-f]{16}$")
RUN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{7,90}$")
SILVER_ESTADOS = {
    "SIN_CAMBIOS": (SIN_CAMBIOS, "El lote no trae cotizaciones nuevas ni corregidas frente a Silver."),
    "STAGING_VALIDADO_NO_PUBLICADO": (PROCESADO, "Silver validó el lote en staging; falta la publicación autorizada por Quality."),
    "BLOQUEADO_CORRECCIONES": (RECHAZADO, "El lote corrige cotizaciones existentes y quedó bloqueado para revisión de Quality."),
    "FALLO": (RECHAZADO, "El procesamiento Silver falló; requiere conciliación de Quality."),
}


def _gs(uri: str) -> tuple[str, str]:
    if not isinstance(uri, str) or not uri.startswith("gs://") or "/" not in uri[5:]:
        raise ValueError(f"URI GCS inválida: {uri}")
    bucket, objeto = uri[5:].split("/", 1)
    return bucket, objeto


class SeguimientoGCP:
    def __init__(self, cfg, storage_client=None, bigquery_client=None):
        self.cfg, self._st, self._bq = cfg, storage_client, bigquery_client

    # ------------------------------------------------------------- clientes perezosos
    @property
    def st(self):
        if self._st is None:
            from google.cloud import storage
            self._st = storage.Client(project=self.cfg.proyecto)
        return self._st

    @property
    def bq(self):
        if self._bq is None:
            from google.cloud import bigquery
            self._bq = bigquery.Client(project=self.cfg.proyecto, location=self.cfg.region)
        return self._bq

    def _leer(self, uri: str) -> tuple[dict | None, str | None]:
        """(json, generación) o (None, None) si no existe. Los 403 se propagan con mensaje claro."""
        bucket, objeto = _gs(uri)
        blob = self.st.bucket(bucket).get_blob(objeto)
        if blob is None:
            return None, None
        return json.loads(blob.download_as_bytes()), str(blob.generation)

    def _existe(self, uri: str) -> str | None:
        bucket, objeto = _gs(uri)
        blob = self.st.bucket(bucket).get_blob(objeto)
        return str(blob.generation) if blob is not None else None

    # ------------------------------------------------------------- etapas
    def run_desde_preflight(self, preflight_id: str) -> dict | None:
        if not self.cfg.run_index_template:
            return None
        datos, gen = self._leer(self.cfg.run_index_template.format(preflight_id=preflight_id))
        if not datos or not RUN.match(str(datos.get("run_id", ""))):
            return None
        return dict(run_id=datos["run_id"], indice_generation=gen, dataset=datos.get("dataset"),
                    bronze_uri=datos.get("bronze_uri"))

    def silver(self, run_id: str, attempt_id: str | None = None) -> dict | None:
        """Último recibo Silver del run (result.json tiene prioridad sobre failure.json del mismo intento)."""
        base = f"audit/silver/cotizaciones/run_id={run_id}/"
        if attempt_id:
            intentos = [attempt_id]
        else:
            nombres = {b.name for b in self.st.list_blobs(self.cfg.control_bucket, prefix=base)}
            intentos = sorted({n[len(base):].split("/", 1)[0].removeprefix("attempt_id=")
                               for n in nombres if n[len(base):].startswith("attempt_id=")})
        recibos = []
        for att in intentos:
            for archivo in ("result.json", "failure.json"):
                uri = f"gs://{self.cfg.control_bucket}/{base}attempt_id={att}/{archivo}"
                datos, gen = self._leer(uri)
                if datos is not None:
                    recibos.append(dict(datos, attempt_id=att, uri=uri, generation=gen))
                    break
        if not recibos:
            return None
        r = max(recibos, key=lambda x: int(x["generation"] or 0))
        rep = r.get("reporte_incremental") or {}
        conteos = {k: rep.get(k) for k in ("filas_lote", "repetidas_lote", "nuevas", "sin_cambio", "corregidas", "silver_antes")
                   if rep.get(k) is not None}
        return dict(estado_oficial=r.get("estado"), attempt_id=r["attempt_id"], uri=r["uri"], generation=r["generation"],
                    publicado=False, publicacion_quality_pendiente=bool(r.get("publicacion_quality_pendiente")),
                    conteos=conteos, error=r.get("error_summary"), particiones=len(rep.get("particiones") or []),
                    silver_origen=rep.get("current") or r.get("silver_version_uri"))

    def version_gold_vigente(self) -> str | None:
        tabla = self.bq.get_table(f"{self.cfg.proyecto}.{self.cfg.dataset_gold}.mercado_valor_diario")
        return (tabla.labels or {}).get("version_gold")

    def gold(self, run_id: str) -> dict | None:
        if not self.cfg.gold_result_template:
            return None
        doc, gen = self._leer(self.cfg.gold_result_template.format(run_id=run_id))
        if doc is None:
            return None
        rep = doc.get("report", doc)
        if rep.get("run_id") != run_id:                     # coincidencia EXACTA (ausente también es distinto)
            raise ValueError("El resultado Gold no declara este run_id exacto.")
        vigente = self.version_gold_vigente()
        aplicada = rep.get("applied_gold_version")
        estrictos = {k: rep.get(k) is True for k in ("quality_verified", "bigquery_committed",
                                                     "reconciliation_verified", "visible_as_production")}
        confirmado = rep.get("status") == "PUBLISHED" and all(estrictos.values()) \
            and aplicada is not None and aplicada == vigente
        return dict(status=rep.get("status"), metrics=rep.get("metrics") or {}, product=rep.get("product"),
                    attempt_id=rep.get("attempt_id"), previous_gold_version=rep.get("previous_gold_version"),
                    applied_gold_version=aplicada, candidate_gold_version=rep.get("candidate_gold_version"),
                    version_gold_bigquery=vigente, publicado_confirmado=confirmado, generation=gen, **estrictos)

    # ------------------------------------------------------------- estado consolidado
    def estado(self, seguimiento_id: str, landing_uri: str | None = None) -> dict:
        """Estado de un lote por preflight_id (subida desde la web) o por run_id oficial."""
        etapas, run, attempt, idx = [], None, None, None
        landing_gen = self._existe(landing_uri) if landing_uri else None
        if PREFLIGHT.match(seguimiento_id):
            if landing_uri:
                etapas.append(dict(etapa="LANDING", estado="OK" if landing_gen else "PENDIENTE",
                                   detalle=f"generación {landing_gen}" if landing_gen else "Objeto no encontrado en el landing."))
            idx = self.run_desde_preflight(seguimiento_id)
            if idx:
                run, attempt = idx["run_id"], None          # el índice es solo identidad; los intentos salen de los recibos
                if idx.get("dataset") and not self._existe(
                        f"gs://{self.cfg.control_bucket}/manifests/bronze/{idx['dataset']}/run_id={run}/manifest.json"):
                    etapas.append(dict(etapa="BRONZE", estado="OK", detalle=f"run_id {run} · candidato {idx.get('bronze_uri') or ''}"))
                    etapas.append(dict(etapa="QUALITY_BRONZE", estado="PENDIENTE",
                                       detalle="El lote está en Bronze como candidato; espera la aprobación verificada de Quality."))
                    return dict(estado=EN_PROCESO, fase="BRONZE_PENDIENTE_QUALITY", run_id=run, etapas=etapas,
                                silver=None, gold=None, motivo=None)
        elif RUN.match(seguimiento_id):
            run = seguimiento_id
        else:
            raise ValueError("Identificador inválido: usa el preflight_id de la carga o el run_id oficial.")

        if run is None:
            etapas.append(dict(etapa="BRONZE", estado="PENDIENTE",
                               detalle="Esperando que la orquestación aprobada por Quality promueva el lote a Bronze y asigne el run_id."))
            return dict(estado=RECIBIDO if landing_gen else EN_PROCESO, fase="LANDING_RECIBIDO_PENDIENTE_BRONZE",
                        run_id=None, etapas=etapas, silver=None, gold=None,
                        motivo=None if self.cfg.run_index_template else
                        "La orquestación aún no publica la relación preflight_id → run_id (RUN_INDEX_URI_TEMPLATE).")
        etapas.append(dict(etapa="BRONZE", estado="OK", detalle=f"run_id {run}"))
        s = self.silver(run, attempt)
        if s is None:
            etapas.append(dict(etapa="SILVER", estado="PENDIENTE", detalle="Sin recibo result.json/failure.json todavía."))
            return dict(estado=EN_PROCESO, fase="SILVER", run_id=run, etapas=etapas, silver=None, gold=None, motivo=None)
        estado_s, texto = SILVER_ESTADOS.get(s["estado_oficial"], (EN_PROCESO, "Estado Silver no reconocido."))
        etapas.append(dict(etapa="QUALITY_SILVER", estado="OK" if estado_s in (PROCESADO, SIN_CAMBIOS) else
                           ("RECHAZADO" if estado_s == RECHAZADO else "PENDIENTE"), detalle=texto))
        etapas.append(dict(etapa="SILVER", estado=s["estado_oficial"], detalle=texto, conteos=s["conteos"]))
        if estado_s in (RECHAZADO, SIN_CAMBIOS):
            return dict(estado=estado_s, fase=f"SILVER_{s['estado_oficial']}", run_id=run, etapas=etapas, silver=s, gold=None,
                        motivo=s.get("error") or (texto if estado_s == RECHAZADO else None))
        g = self.gold(run)
        if g is None:
            etapas.append(dict(etapa="GOLD", estado="PENDIENTE", detalle="Sin reporte Gold incremental para este run_id."))
            return dict(estado=PROCESADO, fase="SILVER_STAGING_PENDIENTE_PUBLICACION", run_id=run, etapas=etapas,
                        silver=s, gold=None, motivo=None)
        etapas.append(dict(etapa="GOLD", estado=g["status"], detalle=f"versión aplicada {g['applied_gold_version'] or '—'}",
                           conteos=g["metrics"]))
        etapas.append(dict(etapa="BIGQUERY", estado="OK" if g["publicado_confirmado"] else "PENDIENTE",
                           detalle=f"version_gold vigente {g['version_gold_bigquery'] or '—'}"))
        return dict(estado=PUBLICADO if g["publicado_confirmado"] else PROCESADO,
                    fase="GOLD_PUBLICADO_BIGQUERY" if g["publicado_confirmado"] else f"GOLD_{g['status']}",
                    run_id=run, etapas=etapas, silver=s, gold=g, motivo=None)
