"""Configuración del backend: todo se lee de variables de entorno.

Modo `BVL_ENV=local` (predeterminado): landing en una carpeta local, orquestador local que
simula Cloud Workflows y lecturas desde snapshots Gold CSV + SQLite del pipeline.
Modo `BVL_ENV=gcp`: landing en `gs://<BRONZE_LANDING_BUCKET>/<BRONZE_LANDING_PREFIX>`,
ejecución de `INGESTION_WORKFLOW_NAME` con google-cloud-workflows y lecturas BigQuery con
`maximum_bytes_billed`.

El backend nunca escribe en Silver ni en Gold y no autoriza publicaciones:
`ENABLE_FINAL_GOLD_WRITE` solo se informa; lo aplica el job ML del workflow.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]


def _bool(valor: str | None, defecto: bool = False) -> bool:
    if valor is None or valor.strip() == "":
        return defecto
    return valor.strip().lower() in ("1", "true", "si", "sí", "yes", "on")


def _ruta(valor: str | None, defecto: Path) -> Path:
    p = Path(valor) if valor else defecto
    return p if p.is_absolute() else (RAIZ / p)


class ErrorConfiguracion(ValueError):
    """Configuración incompleta o inválida (respuesta 503)."""


@dataclass(frozen=True)
class Config:
    env: str = "local"
    lecturas: str = "local"          # local | bigquery (BVL_LECTURAS)
    proyecto: str = "bvl-analytics-2026"
    region: str = "southamerica-west1"
    dataset_gold: str = "gold_analytics"
    dataset_staging_ml: str = "ml_analytics_staging"
    # Ingesta
    bronze_landing_bucket: str | None = None
    bronze_landing_prefix: str = "landing/{fuente}"   # recibir_cotizaciones_landing exige landing/<fuente>/...
    workflow_nombre: str | None = None
    workflow_region: str = "southamerica-west1"
    # Gobierno (solo informativo en el backend)
    enable_final_gold_write: bool = False
    # BigQuery
    bq_max_bytes_billed: int = 1_000_000_000
    # Local
    raiz_local: Path = field(default_factory=lambda: RAIZ / "outputs/tmp/plataforma_local")
    gold_base_dir: Path = field(default_factory=lambda: RAIZ / "data/sample")
    ml_db: Path = field(default_factory=lambda: RAIZ / "outputs/riesgo.sqlite")
    ml_staging_db: Path = field(default_factory=lambda: RAIZ / "outputs/tmp/ml_staging.sqlite")
    workflow_local_autorun: bool = True
    limite_bytes: int = 25 * 1024 * 1024   # mismo tope que la prevalidación oficial F8
    ml_local: str | None = None          # carpeta de backend.ml_local (predicciones locales no publicadas)
    ingesta_apagada: bool = False        # BVL_INGESTA_DESHABILITADA=1: carga manual apagada por gobierno (Quality)
    web_pipeline: bool = False           # BVL_WEB_PIPELINE=1: la web lee el Gold y el ML que publica el pipeline local
    # Contratos F8 (rama pipeline-daniela) y Gold incremental (rama analytics-piero)
    control_bucket: str = "bvl26-control-7f3a9c"
    run_index_template: str | None = None    # gs://.../preflight_id={preflight_id}.json → {"run_id", "attempt_id"}
    gold_result_template: str | None = None  # gs://.../run_id={run_id}/resultado_run.json (reporte Gold incremental)

    @property
    def es_gcp(self) -> bool:
        return self.env == "gcp"

    @property
    def lee_bigquery(self) -> bool:
        return self.lecturas == "bigquery"

    @property
    def ingesta_habilitada(self) -> bool:
        """Modo mixto (BVL_ENV=local + BVL_LECTURAS=bigquery) = solo lectura: no se mezcla Gold local con BigQuery."""
        if self.ingesta_apagada:
            return False
        return self.es_gcp or not self.lee_bigquery

    def tabla(self, nombre: str, dataset: str | None = None) -> str:
        return f"`{self.proyecto}.{dataset or self.dataset_gold}.{nombre}`"

    def validar_ingesta(self) -> None:
        if self.ingesta_apagada:
            raise ErrorConfiguracion("Carga manual deshabilitada por gobierno de datos (BVL_INGESTA_DESHABILITADA=1): "
                                     "la web es de solo lectura sobre Gold y ML oficiales.")
        if not self.ingesta_habilitada:
            raise ErrorConfiguracion("Carga deshabilitada: el backend está en modo solo lectura BigQuery "
                                     "(BVL_LECTURAS=bigquery con BVL_ENV=local). La ingesta se habilita con "
                                     "BVL_ENV=gcp y BRONZE_LANDING_BUCKET (INGESTION_WORKFLOW_NAME es opcional).")
        if not self.es_gcp:
            return
        if not self.bronze_landing_bucket:
            raise ErrorConfiguracion("Modo gcp sin configurar: BRONZE_LANDING_BUCKET")
        if self.workflow_nombre and self.workflow_nombre.rsplit("/", 1)[-1].startswith("bvl-incremental-f8"):
            raise ErrorConfiguracion("INGESTION_WORKFLOW_NAME no puede ser bvl-incremental-f8: ese workflow exige job_args "
                                     "con manifests Bronze y la autorización firmada de Quality, que la app no genera. "
                                     "Configura el workflow de ingesta controlada que recibe la referencia del landing, "
                                     "o déjalo vacío si la orquestación se dispara desde el landing.")
        if self.bronze_landing_bucket.startswith("gs://") or "/" in self.bronze_landing_bucket:
            raise ErrorConfiguracion("BRONZE_LANDING_BUCKET es solo el nombre del bucket, sin gs:// ni rutas.")

    def publico(self) -> dict:
        """Resumen seguro para mostrar en la app (sin credenciales)."""
        return dict(env=self.env, lecturas=self.lecturas, ingesta_habilitada=self.ingesta_habilitada,
                    proyecto=self.proyecto, region=self.region,
                    dataset_gold=f"{self.proyecto}.{self.dataset_gold}",
                    dataset_staging_ml=f"{self.proyecto}.{self.dataset_staging_ml}",
                    landing=(f"gs://{self.bronze_landing_bucket}/{self.bronze_landing_prefix}" if self.es_gcp
                             else str(self.raiz_local / "landing" / self.bronze_landing_prefix)),
                    workflow=self.workflow_nombre if self.es_gcp else "orquestador_local",
                    enable_final_gold_write=self.enable_final_gold_write,
                    bq_max_bytes_billed=self.bq_max_bytes_billed, ml_local=bool(self.ml_local),
                    web_pipeline=self.web_pipeline and not self.es_gcp,
                    gold_real=(Path(self.gold_base_dir) / "origen.json").is_file() if not self.lee_bigquery else True,
                    limite_mib=self.limite_bytes // (1024 * 1024))


def cargar(entorno: dict | None = None) -> Config:
    e = os.environ if entorno is None else entorno
    env = (e.get("BVL_ENV") or "local").strip().lower()
    if env not in ("local", "gcp"):
        raise ErrorConfiguracion(f"BVL_ENV='{env}' no es válido. Usa 'local' o 'gcp'.")
    lecturas = (e.get("BVL_LECTURAS") or ("bigquery" if env == "gcp" else "local")).strip().lower()
    if lecturas not in ("local", "bigquery"):
        raise ErrorConfiguracion(f"BVL_LECTURAS='{lecturas}' no es válido. Usa 'local' o 'bigquery'.")
    if env == "gcp" and lecturas != "bigquery":
        raise ErrorConfiguracion("Con BVL_ENV=gcp las lecturas son siempre BigQuery.")
    try:
        max_bytes = int(e.get("BQ_MAX_BYTES_BILLED") or 1_000_000_000)
    except ValueError as exc:
        raise ErrorConfiguracion("BQ_MAX_BYTES_BILLED debe ser un entero de bytes.") from exc
    if max_bytes <= 0:
        raise ErrorConfiguracion("BQ_MAX_BYTES_BILLED debe ser positivo.")
    return Config(
        env=env,
        lecturas=lecturas,
        proyecto=e.get("GCP_PROJECT") or "bvl-analytics-2026",
        region=e.get("GCP_REGION") or "southamerica-west1",
        dataset_gold=e.get("GOLD_DATASET") or "gold_analytics",
        dataset_staging_ml=e.get("ML_STAGING_DATASET") or "ml_analytics_staging",
        bronze_landing_bucket=e.get("BRONZE_LANDING_BUCKET") or None,
        bronze_landing_prefix=(e.get("BRONZE_LANDING_PREFIX") or "landing/{fuente}").strip("/"),
        workflow_nombre=e.get("INGESTION_WORKFLOW_NAME") or None,
        workflow_region=e.get("WORKFLOW_REGION") or e.get("GCP_REGION") or "southamerica-west1",
        enable_final_gold_write=_bool(e.get("ENABLE_FINAL_GOLD_WRITE"), False),
        bq_max_bytes_billed=max_bytes,
        raiz_local=_ruta(e.get("BVL_LOCAL_ROOT"), RAIZ / "outputs/tmp/plataforma_local"),
        gold_base_dir=_ruta(e.get("BVL_GOLD_BASE_DIR"), RAIZ / "data/sample"),
        ml_db=_ruta(e.get("ML_DB"), RAIZ / "outputs/riesgo.sqlite"),
        ml_staging_db=_ruta(e.get("ML_STAGING_DB"), RAIZ / "outputs/tmp/ml_staging.sqlite"),
        workflow_local_autorun=_bool(e.get("LOCAL_WORKFLOW_AUTORUN"), True),
        ml_local=(e.get("BVL_ML_LOCAL") or "").strip() or None,
        ingesta_apagada=_bool(e.get("BVL_INGESTA_DESHABILITADA"), False),
        web_pipeline=_bool(e.get("BVL_WEB_PIPELINE"), False),
        control_bucket=e.get("CONTROL_BUCKET") or "bvl26-control-7f3a9c",
        # Por defecto, el índice que escribe el promotor candidato (scripts/orquestacion/promotor_landing_bronze.py).
        run_index_template=(e.get("RUN_INDEX_URI_TEMPLATE") or "").strip()
        or f"gs://{e.get('CONTROL_BUCKET') or 'bvl26-control-7f3a9c'}/index/landing/preflight_id={{preflight_id}}.json",
        # Ruta del resultado final confirmado de Gold (propuesta de Piero, create-only; pendiente de ratificar por Liz).
        gold_result_template=(e.get("GOLD_RESULT_URI_TEMPLATE") or "").strip()
        or f"gs://{e.get('CONTROL_BUCKET') or 'bvl26-control-7f3a9c'}/audit/gold/run_id={{run_id}}/resultado_run.json",
    )
