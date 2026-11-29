"""Launcher incremental T21 supervisado, sin publicacion."""

import argparse
import hashlib
import json
import tempfile
from pathlib import Path
from datetime import datetime, timezone

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec

from ejecutor_incremental_t21 import (
    ejecutar_incremental_t21,
    HUELLA_QUALITY,
)
from lectura_fisica_t21 import cargar_snapshot
from persistencia_t21 import persistir_candidato
from launcher_correctivo_supervisado import metadata_google, verificar_contexto_cloud
from vinculacion_criptografica_f8 import leer_documento


def exigir(condicion, mensaje):
    if not condicion:
        raise ValueError(mensaje)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def leer_ref(cliente, ref):
    bucket, objeto = ref["uri"][5:].split("/", 1)

    exigir(
        bucket == "bvl26-control-7f3a9c",
        "Bucket de control incompatible",
    )

    gen = int(ref["generation"])

    blob = cliente.bucket(bucket).blob(
        objeto, generation=gen
    )

    raw = blob.download_as_bytes(
        if_generation_match=gen,
        retry=None,
    )

    exigir(
        len(raw) == ref["size_bytes"]
        and sha(raw) == ref["sha256"],
        "Referencia alterada",
    )

    return raw


def main():
    parser = argparse.ArgumentParser()

    for campo in (
        "plan", "signature", "pem", "package",
    ):
        parser.add_argument(
            "--" + campo, required=True
        )

    args = parser.parse_args()

    raw = Path(args.plan).read_bytes()
    pem = Path(args.pem).read_bytes()
    firma = Path(args.signature).read_bytes()

    exigir(
        sha(pem) == HUELLA_QUALITY,
        "Clave Quality incompatible",
    )

    clave = serialization.load_pem_public_key(pem)

    exigir(
        isinstance(clave, ec.EllipticCurvePublicKey)
        and isinstance(clave.curve, ec.SECP256R1),
        "Clave incompatible",
    )

    clave.verify(
        firma, raw, ec.ECDSA(hashes.SHA256())
    )

    plan = leer_documento(raw)

    exigir(
        plan["schema_version"]
        == "BVL-T21-GOLD-STAGING-AUTHORIZATION-v1"
        and plan["staging_authorized"] is True
        and plan["publication_authorized"] is False
        and plan["bigquery_authorized"] is False
        and plan["automatic_retries"] == 0,
        "Alcance no autorizado",
    )

    ahora = datetime.now(timezone.utc)

    def utc(valor):
        return datetime.fromisoformat(
            valor.replace("Z", "+00:00")
        )

    exigir(
        utc(plan["not_before_utc"])
        <= ahora
        < utc(plan["expires_at_utc"]),
        "Autorizacion fuera de vigencia",
    )

    paquete = Path(args.package).resolve()

    exigir(
        sha(paquete.read_bytes())
        == plan["package_sha256"]
        and sha(Path(__file__).read_bytes())
        == plan["launcher_sha256"],
        "Artefacto no autorizado",
    )

    exigir(
        metadata_google("project/project-id")
        == "bvl-analytics-2026"
        and metadata_google(
            "instance/service-accounts/default/email"
        )
        == "sa-bvl-gold@bvl-analytics-2026.iam.gserviceaccount.com",
        "Identidad cloud incompatible",
    )

    from google.cloud import storage
    from pyspark.sql import SparkSession
    from pyspark.sql.types import StructType
    from zipfile import ZipFile

    credenciales, contexto_cloud = verificar_contexto_cloud({
        "batch_id": plan["dataproc_batch_id"],
    })

    cliente = storage.Client(
        project="bvl-analytics-2026",
        credentials=credenciales,
    )

    def verificar_reserva():
        for campo in ("active_lock", "persistent_claim"):
            ref = plan[campo]
            raw_reserva = leer_ref(cliente, ref)

            bucket, objeto = ref["uri"][5:].split("/", 1)

            actual = cliente.bucket(bucket).blob(objeto)
            actual.reload(retry=None)

            exigir(
                str(actual.generation) == str(ref["generation"]),
                "Reserva o claim modificados: " + campo,
            )

            documento = leer_documento(raw_reserva)

            exigir(
                documento["run_id"] == plan["run_id"]
                and documento["attempt_id"] == plan["attempt_id"],
                "Reserva fuera del contexto: " + campo,
            )

    verificar_reserva()


    from f8_silver_provenance_v2 import require_gold_consumption

    acreditacion = require_gold_consumption(
        cliente,
        plan["silver_context"],
        leer_ref(cliente, plan["registry"]),
        leer_ref(
            cliente,
            plan["snapshots"]["cotizaciones_vigente"]["manifest"],
        ),
        pem,
        trusted_sha=HUELLA_QUALITY,
    )

    exigir(
        acreditacion["gold_consumption_allowed"] is True
        and acreditacion["mixed"] is True
        and acreditacion["records_count"] == 83186
        and acreditacion["files_count"] == 61
        and acreditacion["rows_by_source"] == {
            "SMV": 83130, "BVL": 56
        },
        "Acreditacion Silver T21 incompatible",
    )

    verificar_reserva()

    spark = SparkSession.builder.appName(
        "BVL-Gold-Incremental-T21"
    ).getOrCreate()

    try:
        spark.sparkContext.addPyFile(str(paquete))

        with tempfile.TemporaryDirectory() as tmp:
            raiz = Path(tmp)
            destino = raiz / "salida"
            destino.mkdir()

            with ZipFile(paquete) as z:
                for nombre in z.namelist():
                    if nombre.startswith(("docs/", "config/")):
                        exigir(
                            ".." not in Path(nombre).parts,
                            "Ruta insegura",
                        )
                        z.extract(nombre, raiz)

            def cargar(nombre):
                spec = plan["snapshots"][nombre]

                manifest = leer_documento(
                    leer_ref(cliente, spec["manifest"])
                )

                df = cargar_snapshot(
                    spark,
                    manifest["files"],
                    StructType.fromJson(spec["schema"]),
                ).persist()

                exigir(
                    df.count() == spec["records_count"],
                    "Conteo incompatible: " + nombre,
                )

                return df

            anteriores = {
                "cotizaciones": cargar("cotizaciones_antes"),
                "tipo_cambio": cargar("tipo_cambio"),
                "embig": cargar("embig"),
                "puente_ruc_nemonico": cargar("puente"),
            }

            vigentes = dict(anteriores)
            vigentes["cotizaciones"] = cargar(
                "cotizaciones_vigente"
            )

            base = cargar("gold_base")

            resultado = ejecutar_incremental_t21(
                cliente=cliente,
                contexto=plan["silver_context"],
                registry_raw=leer_ref(
                    cliente, plan["registry"]
                ),
                manifest_raw=leer_ref(
                    cliente,
                    plan["snapshots"][
                        "cotizaciones_vigente"
                    ]["manifest"],
                ),
                pem=pem,
                raiz=raiz,
                destino=destino,
                silver_antes=anteriores,
                silver_vigente=vigentes,
                gold_base=base,
                versiones=plan["versiones"],
                batch_id=plan["batch_id"],
                run_id=plan["run_id"],
            )

            print(json.dumps(
                resultado, indent=2, default=str
            ))


            verificar_reserva()

            evidencia = persistir_candidato(
                cliente, destino, plan, resultado
            )

            print(json.dumps(
                evidencia, indent=2, allow_nan=False
            ))

            print("T21_DATAPROC_STAGING_OK")


    finally:
        spark.stop()
        cliente.close()


if __name__ == "__main__":
    main()
