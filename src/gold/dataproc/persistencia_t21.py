"""Persistencia exclusiva de candidatos Gold T21."""

import hashlib
import json
import re
from pathlib import Path

BUCKET = "bvl26-gold-7f3a9c"


def exigir(condicion, mensaje):
    if not condicion:
        raise ValueError(mensaje)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def prefijo_staging(plan):
    for campo in ("run_id", "batch_id", "attempt_id"):
        exigir(
            re.fullmatch(
                r"[A-Za-z0-9][A-Za-z0-9_-]{0,159}",
                plan[campo],
            ) is not None,
            "Identificador incompatible: " + campo,
        )

    return (
        "staging/incremental_fase8/"
        f"run_id={plan['run_id']}/"
        f"attempt_id={plan['attempt_id']}/"
        f"batch_id={plan['batch_id']}/"
    )


def persistir_candidato(cliente, destino, plan, resultado):
    informe = resultado["report"]

    exigir(
        informe["status"] == "LOCAL_STAGING_READY",
        "Candidato no preparado",
    )

    exigir(
        informe["metrics"] == {
            "rows_before": 83130,
            "rows_after_candidate": 83186,
            "inserted": 56,
            "updated": 0,
            "unchanged": 83130,
            "deleted": 0,
            "affected_keys": 56,
        },
        "Balance incompatible",
    )

    prefijo = prefijo_staging(plan)

    exigir(
        plan["staging_prefix"]
        == f"gs://{BUCKET}/{prefijo}",
        "Destino no autorizado",
    )

    raiz = Path(destino).resolve()

    parquets = sorted(raiz.rglob("*.parquet"))

    exigir(
        len(parquets) == 1,
        "Se esperaba un unico delta Parquet",
    )

    import pyarrow.parquet as pq

    parquet = parquets[0]
    tabla = pq.ParquetFile(parquet)

    exigir(
        tabla.metadata.num_rows == 56,
        "Delta incompatible",
    )

    datos = tabla.read()

    exigir(
        set(datos.column("operation").to_pylist())
        == {"UPSERT"},
        "Operaciones incompatibles",
    )

    bucket = cliente.bucket(BUCKET)

    informes = list(raiz.rglob("resultado_run.json"))

    exigir(
        len(informes) == 1,
        "Informe incremental ausente o ambiguo",
    )

    raw_informe = informes[0].read_bytes()

    exigir(
        json.loads(raw_informe) == resultado,
        "Informe incremental incompatible",
    )

    def subir(nombre, raw, content_type):
        blob = bucket.blob(prefijo + nombre)

        blob.upload_from_string(
            raw,
            content_type=content_type,
            if_generation_match=0,
            retry=None,
        )

        gen = int(blob.generation)

        verificado = bucket.blob(
            blob.name, generation=gen
        ).download_as_bytes(
            if_generation_match=gen,
            retry=None,
        )

        exigir(
            verificado == raw,
            "Contenido remoto incompatible",
        )

        return {
            "uri": f"gs://{BUCKET}/{blob.name}",
            "generation": str(gen),
            "size_bytes": len(raw),
            "sha256": sha(raw),
        }

    exigir(
        not list(cliente.list_blobs(
            BUCKET,
            prefix=prefijo,
            max_results=1,
        )),
        "Staging existente: reconciliar antes de continuar",
    )

    delta = subir(
        "mercado_valor_diario.parquet",
        parquet.read_bytes(),
        "application/octet-stream",
    )

    referencia_informe = subir(
        "resultado_run_candidato.json",
        raw_informe,
        "application/json",
    )

    manifest = {
        "schema_version": "BVL-T21-GOLD-CANDIDATE-v1",
        "status": "GOLD_STAGING_READY",
        "product": "mercado_valor_diario",
        "run_id": plan["run_id"],
        "attempt_id": plan["attempt_id"],
        "batch_id": plan["batch_id"],
        "versions": plan["versiones"],
        "metrics": informe["metrics"],
        "report_sha256": resultado["report_sha256"],
        "report_ref": referencia_informe,
        "files": [{**delta, "records_count": 56}],
        "quality_approved": False,
        "publication_authorized": False,
        "bigquery_committed": False,
        "visible_as_production": False,
        "automatic_retries": 0,
    }

    raw = json.dumps(
        manifest,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode()

    referencia = subir(
        "manifest_candidato.json",
        raw,
        "application/json",
    )

    return {
        "manifest": manifest,
        "manifest_ref": referencia,
    }
