"""Entrega controlada de entradas firmadas a los ejecutores."""

import os
import sys
import json
import hashlib
import subprocess
import tempfile
from pathlib import Path
from datetime import datetime, timezone

from google.cloud import storage
from autorizacion_bigquery_t21 import validar_firma
import ejecutor_bigquery_operativo_t22 as bq
import ejecutor_exclusion_t22 as gold

def exigir(condicion, mensaje):
    if not condicion:
        raise PermissionError(mensaje)

def sha(raw):
    return hashlib.sha256(raw).hexdigest()

stage = sys.argv[1]

config = {
    "exclusion": (
        "ejecutor_exclusion_t22.py",
        ["reserva", "reserva-sig", "claim", "claim-sig"],
        ["--adquirir"],
    ),
    "bigquery": (
        "ejecutor_bigquery_operativo_t22.py",
        ["datos", "autorizacion", "firma", "quality", "quality-firma"],
        ["--ejecutar"],
    ),
    "transferir": (
        "ejecutor_publicacion_operativo_t22.py",
        ["datos", "autorizacion", "firma"],
        ["--fase", "transferir", "--ejecutar"],
    ),
    "registro": (
        "ejecutor_publicacion_operativo_t22.py",
        ["datos", "autorizacion", "firma"],
        ["--fase", "registro", "--ejecutar"],
    ),
    "etiquetas": (
        "ejecutor_publicacion_operativo_t22.py",
        ["datos", "autorizacion", "firma"],
        ["--fase", "etiquetas", "--ejecutar"],
    ),
    "reconciliar": (
        "reconciliador_final_operativo_t22.py",
        ["datos", "autorizacion", "firma", "registro"],
        [],
    ),
    "persistir": (
        "persistencia_final_operativa_t22.py",
        ["datos", "autorizacion", "firma", "registro",
         "resultado", "resultado-firma"],
        ["--persistir"],
    ),
}

script, campos, extras = config[stage]

es_gold = stage in ("exclusion", "transferir", "registro")

identidad = gold.IDENTIDAD if es_gold else bq.IDENTITY

(gold.verificar_identidad if es_gold
 else bq.verificar_identidad)()

cliente = storage.Client(project="bvl-analytics-2026")

def descargar(ref):
    uri = ref["uri"]

    exigir(
        uri.startswith((
            "gs://bvl26-control-7f3a9c/",
            "gs://bvl26-gold-7f3a9c/",
        )),
        "Bucket incompatible",
    )

    bucket, nombre = uri[5:].split("/", 1)
    gen = int(ref["generation"])

    exigir(gen > 0, "Generation requerida")

    raw = cliente.bucket(bucket).blob(
        nombre, generation=gen
    ).download_as_bytes(
        if_generation_match=gen,
        retry=None,
        timeout=60,
    )

    exigir(
        sha(raw) == ref["sha256"]
        and len(raw) == ref["size_bytes"],
        "Objeto incompatible",
    )

    return raw

def referencia(variable):
    return json.loads(os.environ[variable])

pem = descargar(referencia("BVL_PEM_REF"))

raw = descargar(referencia("BVL_STAGE_REF"))
sig = descargar(referencia("BVL_STAGE_SIG_REF"))

doc = validar_firma(raw, sig, pem)

exigir(
    doc["schema_version"] == "BVL-T22-JOB-INPUT-v1"
    and doc["stage"] == stage
    and doc["service_account"] == identidad
    and doc["executor_commit"] == bq.commit_actual()
    and doc["stage_authorized"] is True,
    "Entrada no autorizada",
)

for campo in ("run_id", "attempt_id", "batch_id"):
    exigir(
        doc[campo] == os.environ["BVL_" + campo.upper()],
        "Contexto incompatible",
    )

ahora = datetime.now(timezone.utc)

inicio = datetime.fromisoformat(
    doc["not_before_utc"].replace("Z", "+00:00")
)

fin = datetime.fromisoformat(
    doc["expires_at_utc"].replace("Z", "+00:00")
)

exigir(inicio <= ahora < fin, "Autorizacion vencida")

exigir(
    set(doc["files"]) == set(campos),
    "Entradas incompletas o inesperadas",
)

with tempfile.TemporaryDirectory() as temporal:

    raiz = Path(temporal)

    (raiz / "quality.pem").write_bytes(pem)

    comando = [
        sys.executable,
        "/app/src/gold/bigquery/incremental/" + script,
        "--pem", str(raiz / "quality.pem"),
    ]

    for campo in campos:
        ruta = raiz / campo
        ruta.write_bytes(descargar(doc["files"][campo]))
        comando.extend(["--" + campo, str(ruta)])

    if stage == "exclusion":
        comando.extend(["--commit", bq.commit_actual()])
        alcance = json.loads((raiz / "reserva").read_bytes())
    else:
        datos = json.loads((raiz / "datos").read_bytes())
        alcance = datos["parametros"]

    for campo in ("run_id", "attempt_id", "batch_id"):
        exigir(
            alcance[campo] == doc[campo],
            "Documento de otro intento",
        )

    if stage == "transferir":

        fisico = Path("/tmp/bvl-t22/physical")
        fisico.mkdir(parents=True, exist_ok=False)

        exigir(
            datos["carpeta"] == str(fisico),
            "Carpeta firmada incompatible",
        )

        archivos = doc["physical_files"]

        exigir(len(archivos) == 101, "Inventario incompatible")

        for entrada in archivos:
            relativo = Path(entrada["relative_path"])

            exigir(
                not relativo.is_absolute()
                and ".." not in relativo.parts
                and relativo.suffix == ".parquet",
                "Ruta fisica incompatible",
            )

            ruta = fisico / relativo
            ruta.parent.mkdir(parents=True, exist_ok=True)

            with ruta.open("xb") as f:
                f.write(descargar(entrada["reference"]))

    # Claim exclusivo de la etapa. No permite reejecucion
    # automatica tras un fallo parcial.

    for campo in ("run_id", "attempt_id"):
        valor = doc[campo]
        exigir(
            bool(valor) and all(
                c.isascii() and (c.isalnum() or c in "_-")
                for c in valor
            ),
            "Identificador incompatible",
        )

    prefijo = (
        f"audit/gold/run_id={doc['run_id']}/"
        f"attempt_id={doc['attempt_id']}/remote_jobs/{stage}"
    )

    def crear(nombre, contenido):
        blob = cliente.bucket(
            "bvl26-control-7f3a9c"
        ).blob(prefijo + "/" + nombre)

        blob.upload_from_string(
            contenido,
            content_type="application/json",
            if_generation_match=0,
            retry=None,
            timeout=60,
        )

        observado = blob.download_as_bytes(
            if_generation_match=int(blob.generation),
            retry=None,
            timeout=60,
        )

        exigir(observado == contenido, "Evidencia incompatible")

    exigir(
        datetime.now(timezone.utc) < fin,
        "Autorizacion vencida",
    )

    crear("claim.json", json.dumps({
        "stage": stage,
        "input_sha256": sha(raw),
        "executor_commit": bq.commit_actual(),
        "run_id": doc["run_id"],
        "attempt_id": doc["attempt_id"],
        "batch_id": doc["batch_id"],
    }, sort_keys=True).encode())

    proceso = subprocess.run(
        comando + extras,
        capture_output=True,
        text=True,
        check=False,
    )

    if proceso.stderr:
        print(proceso.stderr, file=sys.stderr)

    if proceso.returncode != 0:
        raise SystemExit(proceso.returncode)

    resultado = json.loads(proceso.stdout)

    exigir(
        resultado.get("status")
        not in (None, "BLOCK_AND_RECOVER",
                "EJECUCION_NO_AUTORIZADA"),
        "Etapa no completada",
    )

    crear("receipt.json", json.dumps({
        "stage": stage,
        "input_sha256": sha(raw),
        "result": resultado,
        "quality_review_required": True,
    }, sort_keys=True).encode())

    print(json.dumps(resultado))
