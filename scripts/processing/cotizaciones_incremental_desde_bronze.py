#!/usr/bin/env python3
"""Prepara SOLO particiones Silver afectadas por cotizaciones nuevas o corregidas.

No modifica Silver vigente. Las entradas pueden ser JSON Bronze oficiales o Parquet Silver
(normalizado) para reproducir pruebas historicas con datos reales. Genera staging, auditoria
y manifest para publicacion manual controlada.
"""
import argparse
import hashlib
import json
import subprocess
from datetime import datetime, timezone
from functools import reduce
from pathlib import Path
from uuid import uuid4
from pyspark.sql.types import DateType, TimestampType, StringType

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
try:
    from scripts.processing.cotizaciones_gcs_f8_io import verify_context, exists_prefix, fingerprint_prefix
except ModuleNotFoundError:
    from cotizaciones_gcs_f8_io import verify_context, exists_prefix, fingerprint_prefix

try:
    from scripts.processing.f8_cotizaciones_resultado_gcs import persist_result, persist_failure
except ModuleNotFoundError:
    from f8_cotizaciones_resultado_gcs import persist_result, persist_failure

try:
    from scripts.processing.f8_cotizaciones_preclaim_candidato import (
        verify_silver_and_quality, snapshot_silver_create_only, require_quality_fresh, PreclaimNoRatificado)
except ModuleNotFoundError:
    from f8_cotizaciones_preclaim_candidato import (
        verify_silver_and_quality, snapshot_silver_create_only, require_quality_fresh, PreclaimNoRatificado)

try:
    from scripts.processing.cotizaciones_gcs_f8_io import (
        read_pinned, strict_document, CONTROL)
except ModuleNotFoundError:
    from cotizaciones_gcs_f8_io import read_pinned, strict_document, CONTROL

KEYS = ["fecha_cotizacion", "valor"]
PARTS = ["anio", "mes"]
DEFAULT_CURRENT = "/datalake/bvl/silver/mercado_diario/cotizaciones"
STAGE_ROOT = "/datalake/bvl/staging/cotizaciones_incremental"


def hdfs(*args, check=True):
    p = subprocess.run(["hdfs", "dfs", *map(str, args)], text=True, capture_output=True)
    if check and p.returncode != 0:
        raise RuntimeError(f"hdfs dfs {' '.join(map(str, args))}: {p.stderr.strip()}")
    return p


_GCS_CLIENT = None

def gcs_client():
    global _GCS_CLIENT
    if _GCS_CLIENT is None:
        from google.cloud import storage
        _GCS_CLIENT = storage.Client(project='bvl-analytics-2026')
    return _GCS_CLIENT

def staging_exists(path):
    if path.startswith('gs://'):
        return exists_prefix(gcs_client(), path)
    return hdfs('-test', '-e', path, check=False).returncode == 0

def fingerprint(path):
    if path.startswith('gs://'):
        return fingerprint_prefix(gcs_client(), path)
    """Detecta cambios entre preparacion y publicacion por listado de archivos/bytes/mtime."""
    if hdfs("-test", "-e", path, check=False).returncode != 0:
        return None
    raw = hdfs("-ls", "-R", path).stdout
    lines = []
    for line in raw.splitlines():
        fields = line.split()
        if len(fields) >= 8 and fields[0].startswith("-"):
            lines.append("|".join([fields[4], fields[5], fields[6], fields[-1]]))
    return hashlib.sha256("\n".join(sorted(lines)).encode("utf-8")).hexdigest()


def load_bronze(spark, paths, when, verified_documents=None, dataset="smv/cotizaciones"):
    if dataset not in ("smv/cotizaciones", "bvl/cotizaciones"):
        raise RuntimeError("Fuente Bronze no reconocida")
    if verified_documents is None:
        wrappers = spark.read.option("multiLine", "true").json(paths)
    else:
        # Spark NO debe reabrir gs:// por nombre luego de verificar SHA/generacion.
        # RDD distribuye los mismos bytes comprobados en read_pinned.
        if set(paths) != {uri for uri, _ in verified_documents} or len(paths) != len(verified_documents):
            raise RuntimeError("Bronze verificado no coincide con entradas del job")
        lines = [raw.decode("utf-8") for _, raw in verified_documents]
        wrappers = spark.read.json(spark.sparkContext.parallelize(
            lines, min(len(lines), max(1, spark.sparkContext.defaultParallelism))))
    if "Resultado" not in wrappers.columns:
        raise RuntimeError("Los JSON nuevos deben contener el array 'Resultado'")
    raw = wrappers.select(F.explode(F.col("Resultado")).alias("row")).select("row.*")
    expected = ["FechaCotizacion", "Valor", "Descripcion", "FechaAnterior",
                "Cierre_Anterior", "Cierre_Actual", "Apertura_Actual", "Maxima_Actual",
                "Minima_Actual", "Promedio_Actual", "Monto_Negociado", "FechaRegistro"]
    missing = [c for c in expected if c not in raw.columns]
    if missing:
        raise RuntimeError(f"Bronze: faltan columnas {missing}")
    if dataset == 'bvl/cotizaciones' and 'Moneda' not in raw.columns:
        raise RuntimeError('Bronze BVL: moneda ausente; prohibido perder divisa')
    columns = [
        F.col("FechaCotizacion").alias("fecha_cotizacion_raw"),
        F.col("Valor").alias("valor"),
        F.col("Descripcion").alias("descripcion"),
        F.col("FechaAnterior").alias("fecha_anterior_raw"),
        # Conservar cifras como texto fuente hasta conocer el tipo REAL de Silver.
        F.col("Cierre_Anterior").cast("string").alias("cierre_anterior"),
        F.col("Cierre_Actual").cast("string").alias("cierre_actual"),
        F.col("Apertura_Actual").cast("string").alias("apertura_actual"),
        F.col("Maxima_Actual").cast("string").alias("maxima_actual"),
        F.col("Minima_Actual").cast("string").alias("minima_actual"),
        F.col("Promedio_Actual").cast("string").alias("promedio_actual"),
        F.col("Monto_Negociado").cast("string").alias("monto_negociado"),
        F.col("FechaRegistro").alias("fecha_registro_raw")
    ]
    if dataset == 'bvl/cotizaciones':
        columns.append(F.col('Moneda').alias('Moneda'))
    df = (raw.select(*columns).withColumn("fecha_cotizacion", F.to_date(F.substring("fecha_cotizacion_raw", 1, 10), "dd/MM/yyyy"))
     .withColumn("fecha_anterior", F.to_date(F.substring("fecha_anterior_raw", 1, 10), "dd/MM/yyyy"))
     .withColumn("valor", F.trim("valor"))
     .withColumn("descripcion", F.trim("descripcion"))
     .withColumn("anio", F.year("fecha_cotizacion"))
     .withColumn("mes", F.month("fecha_cotizacion"))
     .withColumn("fuente", F.lit('BVL' if dataset == 'bvl/cotizaciones' else 'SMV'))
     .withColumn("fecha_ingesta", F.to_date(F.lit(when))))
    if dataset == 'bvl/cotizaciones':
        # Extensión aditiva únicamente para BVL. No se imputan monedas históricas.
        currency = (F.when(F.col('Moneda') == 'S/', F.lit('PEN'))
                    .when(F.col('Moneda') == 'US$', F.lit('USD')))
        # Moneda se toma del JSON BVL ya verificado por generación/SHA/Quality.
        df = df.withColumn('moneda', currency)
        df = (df.withColumn('descripcion_derivada', F.lit(True))
                .withColumn('fecha_registro_derivada', F.lit(True)))
    return df



# El Silver real (Parquet fijado por Quality) define el contrato de columnas/tipos.
# Estos campos BVL son extension aditiva; nunca se imputan precios historicos.
_LINEAGE = {
    'fuente': ('string', 'SMV'),
    'fecha_ingesta': ('date', None),
    'moneda': ('string', None),
    'descripcion_derivada': ('boolean', False),
    'fecha_registro_derivada': ('boolean', False),
}
_RAW_INPUT_ONLY = frozenset({'fecha_cotizacion_raw', 'fecha_anterior_raw',
                              'fecha_registro_raw', 'Moneda'})
_NUMERIC = frozenset({'apertura_actual', 'cierre_actual', 'cierre_anterior',
                      'maxima_actual', 'minima_actual', 'promedio_actual',
                      'monto_negociado'})
_POSTCLAIM_AUDIT = None  # un driver/un intento. No es persistencia ni capacidad Quality.


def align_to_official_silver(old, new, *, dataset):
    """Alinea TODO el lote con old.schema (real, leido de Parquet). Fail closed.

    Nunca modifica current.json ni el DataFrame historico original. Conserva las
    columnas del contrato historico y agrega solo extensiones de procedencia.
    """
    if dataset not in ('bvl/cotizaciones', 'smv/cotizaciones'):
        raise RuntimeError('Dataset de alineacion no autorizado')
    historic = {f.name: f.dataType for f in old.schema.fields}
    required = {'fecha_cotizacion', 'valor', 'fecha_registro'} | _NUMERIC
    if not required.issubset(historic):
        raise RuntimeError('Silver historico incompatible: columnas requeridas ausentes: '
                           + str(sorted(required - set(historic))))
    if 'fecha_registro_raw' not in new.columns and 'fecha_registro' not in new.columns:
        raise RuntimeError('Nuevo lote no contiene fecha de registro verificable')
    if 'fecha_registro' not in new.columns:
        target = historic['fecha_registro']
        src = F.trim(F.col('fecha_registro_raw'))
        if isinstance(target, DateType):
            expression = F.to_date(F.substring(src, 1, 10), 'dd/MM/yyyy')
        elif isinstance(target, TimestampType):
            # Solo para una version historica TIMESTAMP: preservar hora y AM/PM.
            normalized = F.regexp_replace(
                F.regexp_replace(src, r'(?i)\s+a\.\s*m\.?$', ' AM'),
                r'(?i)\s+p\.\s*m\.?$', ' PM')
            expression = F.coalesce(
                F.to_timestamp(normalized, 'dd/MM/yyyy hh:mm:ss a'),
                F.to_timestamp(normalized, 'dd/MM/yyyy HH:mm:ss'))
        else:
            raise RuntimeError('Tipo historico de fecha_registro no soportado: '
                               + target.simpleString())
        new = new.withColumn('fecha_registro', expression)
    if ('fecha_registro_raw' in new.columns and
        new.filter(F.col('fecha_registro_raw').isNotNull() &
                   F.col('fecha_registro').isNull()).limit(1).count()):
        raise RuntimeError('FechaRegistro BVL no convertible al tipo historico')

    # old es una vista, no un destino. Solo se incorporan metadatos conocidos.
    for name, (dtype, default) in _LINEAGE.items():
        if name in new.columns and name not in old.columns:
            old = old.withColumn(name, F.lit(default).cast(dtype))
        if name in old.columns and name not in new.columns:
            if name == 'fuente':
                new = new.withColumn(name, F.lit('BVL' if dataset == 'bvl/cotizaciones' else 'SMV'))
            elif name == 'fecha_ingesta':
                raise RuntimeError('Falta fecha_ingesta del lote')
            else:
                new = new.withColumn(name, F.lit(default).cast(dtype))
    unexpected = set(new.columns) - set(old.columns) - _RAW_INPUT_ONLY
    if unexpected:
        raise RuntimeError('Nuevo lote trae columnas no acreditadas: ' + str(sorted(unexpected)))
    missing = set(old.columns) - set(new.columns)
    if missing:
        raise RuntimeError('No se permite rellenar columnas historicas desconocidas: '
                           + str(sorted(missing)))

    # F6 guarda date para FechaRegistro y puede guardar string para montos.
    # No inferir la clase de la columna por nombre: usar exactamente los Parquet oficiales.
    for field in old.schema.fields:
        name = field.name
        origin = F.col(name)
        if new.schema[name].dataType != field.dataType:
            # Los valores numericos se validaron ya en la prevalidacion Bronze.
            if name in _NUMERIC or name in {'anio','mes'} or name in _LINEAGE:
                if new.filter(origin.isNotNull() & origin.cast(field.dataType).isNull()).limit(1).count():
                    raise RuntimeError(f'Conversión con pérdida o NULL en {name}')
                new = new.withColumn(name, origin.cast(field.dataType))
            else:
                raise RuntimeError(f'Tipo historico de {name} incompatible: '
                                   f'{new.schema[name].dataType.simpleString()} -> '
                                   f'{field.dataType.simpleString()}')
    new = new.select(*old.columns)
    if new.schema != old.schema:
        # Esquemas Parquet podrían diferir en metadata/nullable: se verifican
        # estrictamente nombres, orden y tipos, no solo el nombre simple.
        for a, b in zip(old.schema.fields, new.schema.fields):
            if a.name != b.name or a.dataType != b.dataType:
                raise RuntimeError('Desalineacion del esquema Silver: ' + a.name)
    if dataset == 'bvl/cotizaciones':
        for name in ('fuente', 'moneda', 'descripcion_derivada', 'fecha_registro_derivada'):
            if name not in new.columns:
                raise RuntimeError('Linaje BVL perdido: ' + name)
        if new.filter((F.col('fuente') != 'BVL') |
                      F.col('moneda').isNull() |
                      (~F.col('descripcion_derivada')) |
                      (~F.col('fecha_registro_derivada'))).limit(1).count():
            raise RuntimeError('Linaje/moneda BVL no preservados')
    return old, new

def count_duplicate_keys(df):
    return df.groupBy(*KEYS).count().filter(F.col("count") > 1).limit(1).count()


def validate_keys(df, label):
    invalid = df.filter(F.col(KEYS[0]).isNull() | F.col(KEYS[1]).isNull() |
                        (F.trim(F.col(KEYS[1])) == "")).limit(1).count()
    if invalid:
        raise RuntimeError(f"{label}: clave nula/vacia. Revisar quarantine antes de seguir")


def payload_cols(df):
    # fecha_ingesta es solo linaje: no representa un cambio bursatil.
    return [c for c in df.columns if c not in KEYS + ["fecha_ingesta"]]


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    source = ap.add_mutually_exclusive_group(required=True)
    source.add_argument("--bronze", nargs="+", help="Archivo(s), directorio(s) o glob(s) JSON de Bronze HDFS")
    source.add_argument("--incoming-parquet", help="Lote ya normalizado, para pruebas y reutilizacion")
    ap.add_argument("--ingestion-date", help="Fecha YYYY-MM-DD requerida con --bronze")
    ap.add_argument('--run-id', help='Identificador oficial asignado por Workflows')
    ap.add_argument('--bronze-manifest-uri')
    ap.add_argument('--bronze-manifest-generation')
    ap.add_argument('--bronze-manifest-sha256')
    ap.add_argument('--attempt-id', help='Intento F8 registrado por Workflows')
    ap.add_argument('--audit-prefix', help='Prefijo create-only Quality Control')
    # Contexto fijado, aprobado y firmado por Quality para el lote recurrente.
    ap.add_argument('--f8-context-uri')
    ap.add_argument('--f8-context-generation')
    ap.add_argument('--f8-context-sha256')
    # Quality F8: referencias de autorización firmada fijadas por Workflows.
    for option in ('quality-authorization-uri','quality-authorization-generation',
                   'quality-authorization-sha256','quality-signature-uri',
                   'quality-signature-generation','quality-signature-sha256',
                   'silver-registry-generation','silver-registry-sha256',
                   'silver-manifest-uri','silver-manifest-generation',
                   'silver-manifest-sha256'):
        ap.add_argument('--'+option)
    ap.add_argument("--current", default=DEFAULT_CURRENT)
    ap.add_argument("--stage-root", default=STAGE_ROOT)
    ap.add_argument("--allow-corrections", action="store_true",
                    help="Autorizar reemplazo de registros con igual fecha+valor, con auditoria")
    ap.add_argument("--audit-dir", default="outputs/quality/incremental")
    args = ap.parse_args()
    if args.bronze and not args.ingestion_date:
        ap.error("Con --bronze debes indicar --ingestion-date YYYY-MM-DD")
    if args.ingestion_date:
        datetime.strptime(args.ingestion_date, "%Y-%m-%d")
    current = args.current.rstrip("/")
    stage_root = args.stage_root.rstrip("/")
    if current == stage_root or current.startswith(stage_root + "/") or stage_root.startswith(current + "/"):
        raise SystemExit("ERROR: la ruta staging no puede solaparse con Silver vigente")
    gcs_mode = current.startswith('gs://') or stage_root.startswith('gs://')
    if gcs_mode:
        # Obligatorio ANTES de cualquier lectura Bronze y ANTES de SparkSession.
        # No usar SparkFiles.get: aún no existe un SparkContext.
        from f8_quality_verifier import (load_quality_trust_pre_spark,
                                         preflight_cloud_dependencies)
        load_quality_trust_pre_spark()
        preflight_cloud_dependencies()
        if not args.attempt_id or not __import__('re').fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]{7,90}', args.attempt_id):
            raise SystemExit('ERROR: attempt_id F8 requerido')
        expected_audit = (f'gs://bvl26-control-7f3a9c/audit/silver/cotizaciones/'
                          f'run_id={args.run_id}/attempt_id={args.attempt_id}/')
        if args.audit_prefix != expected_audit:
            raise SystemExit('ERROR: prefijo auditoria fuera de run_id/attempt_id')
        expected_stage = (f'gs://bvl26-silver-7f3a9c/staging/mercado_diario/cotizaciones/'
                          f'run_id={args.run_id}/attempt_id={args.attempt_id}')
        if stage_root != expected_stage:
            raise SystemExit('ERROR: staging F8 fuera de run_id/attempt_id autorizado')
        if not current.startswith('gs://bvl26-silver-7f3a9c/versions/mercado_diario/cotizaciones/version='):
            raise SystemExit('ERROR: Silver vigente debe ser version inmutable')
        if not (args.bronze and args.run_id and args.bronze_manifest_uri and
                args.bronze_manifest_generation and args.bronze_manifest_sha256):
            raise SystemExit('ERROR: GCS requiere Bronze, run_id y manifest fijado con generacion+SHA')
        verified, pinned_documents = verify_context(
            gcs_client(), run_id=args.run_id, bronze_inputs=args.bronze,
            bronze_manifest_uri=args.bronze_manifest_uri,
            bronze_manifest_generation=args.bronze_manifest_generation,
            bronze_manifest_sha256=args.bronze_manifest_sha256,
            silver_current=current, stage_root=stage_root, return_payloads=True)
        # La prevalidación Bronze NO autoriza ejecución ni Stage Silver.
        # El contexto debe provenir de Control y coincidir exactamente con CLI.
        if not (args.f8_context_uri and args.f8_context_generation and
                args.f8_context_sha256):
            raise SystemExit('QUALITY_F8: contexto firmado y fijado requerido')
        context_uri = args.f8_context_uri
        if not context_uri.startswith('gs://bvl26-control-7f3a9c/events/approved/'):
            raise SystemExit('QUALITY_F8: contexto fuera de eventos aprobados')
        context_raw = read_pinned(gcs_client(), context_uri,
                                  args.f8_context_generation,
                                  args.f8_context_sha256, CONTROL)
        context = strict_document(context_raw)
        bronze_spec = context.get('bronze', {}) if type(context) is dict else {}
        silver_spec = context.get('silver', {}) if type(context) is dict else {}
        cli_matches = (context.get('dataset') == verified.get('dataset') and
                       context.get('run_id') == args.run_id and
                       context.get('attempt_id') == args.attempt_id and
                       context.get('ingestion_date') == args.ingestion_date and
                       context.get('stage_uri', '').rstrip('/') == stage_root and
                       context.get('audit_prefix') == args.audit_prefix and
                       bronze_spec.get('input_uris') == args.bronze and
                       bronze_spec.get('manifest_uri') == args.bronze_manifest_uri and
                       str(bronze_spec.get('manifest_generation')) == str(args.bronze_manifest_generation) and
                       bronze_spec.get('manifest_sha256') == args.bronze_manifest_sha256 and
                       silver_spec.get('version_uri', '').rstrip('/') == current)
        if not cli_matches:
            raise SystemExit('QUALITY_F8: contexto no coincide con argumentos')
        # Bind estricto de argumentos de Workflows al contexto acreditado.
        qa = context.get('quality_authorization') if type(context) is dict else None
        required_refs = {
            'quality_authorization_uri': ('uri', qa),
            'quality_authorization_generation': ('generation', qa),
            'quality_authorization_sha256': ('sha256', qa),
            'quality_signature_uri': ('signature_uri', qa),
            'quality_signature_generation': ('signature_generation', qa),
            'quality_signature_sha256': ('signature_sha256', qa),
            'silver_registry_generation': ('registry_generation', silver_spec),
            'silver_registry_sha256': ('registry_sha256', silver_spec),
            'silver_manifest_uri': ('manifest_uri', silver_spec),
            'silver_manifest_generation': ('manifest_generation', silver_spec),
            'silver_manifest_sha256': ('manifest_sha256', silver_spec),
        }
        for attr, (key, obj) in required_refs.items():
            actual = getattr(args, attr)
            if not (type(obj) is dict and actual is not None and
                    str(actual) == str(obj.get(key))):
                raise SystemExit('QUALITY_F8: referencia CLI no coincide: ' + attr)
        from f8_cotizaciones_workflows_contrato import validate as validate_f8_context
        validate_f8_context(context)
        if args.allow_corrections:
            raise SystemExit('QUALITY_F8: correcciones prohibidas en recurrente')
        # El verificador de firma y autorizacion recurrente sera provisto
        # mediante release separado de Quality. AUSENCIA => BLOQUEADO.
        from f8_quality_verifier import verify_f8_recurrent_authorization
        certification = verify_silver_and_quality(
            gcs_client(), context, quality_verifier=(
                lambda c, registry_raw, manifest_raw:
                    verify_f8_recurrent_authorization(
                        gcs_client(), c, registry_raw, manifest_raw, context_raw)))
        # Claim ya adquirido por Quality: un fallo posterior requiere conciliacion.
        global _POSTCLAIM_AUDIT
        _POSTCLAIM_AUDIT = dict(run_id=args.run_id, attempt_id=args.attempt_id,
                                audit_prefix=args.audit_prefix, stage_uri=stage_root,
                                current=current, dataset=verified['dataset'],
                                result_written=False)
        # No reutilizar staging de un intento previo, ni siquiera parcialmente.
        if staging_exists(stage_root):
            raise SystemExit('QUALITY_F8: staging del intento ya existe; requiere conciliacion')
        # NINGUNA escritura GCS ocurre antes de pasar Quality.
        silver_snapshot = snapshot_silver_create_only(gcs_client(), certification, context)
        print('F8_PREFLIGHT|' + json.dumps(verified, sort_keys=True))
        run = args.run_id
    else:
        if not current.startswith('/datalake/bvl/') or not stage_root.startswith('/datalake/bvl/staging/'):
            raise SystemExit('ERROR: las rutas deben pertenecer a /datalake/bvl/ y staging controlado')
        if args.run_id or args.bronze_manifest_uri or args.bronze_manifest_generation or args.bronze_manifest_sha256:
            raise SystemExit('ERROR: referencias Workflows solo con rutas GCS')
        run = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S') + '_' + uuid4().hex[:8]
    spark = (SparkSession.builder.appName("BVL-Cotizaciones-Stage-Meses-Afectados")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.parquet.compression.codec", "snappy")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        old = spark.read.parquet(silver_snapshot if gcs_mode else current)
        if args.bronze:
            new = load_bronze(spark, args.bronze, args.ingestion_date,
                              verified_documents=pinned_documents if gcs_mode else None,
                              dataset=verified['dataset'] if gcs_mode else 'smv/cotizaciones')
        else:
            new = spark.read.parquet(args.incoming_parquet)
        old, new = align_to_official_silver(old, new,
            dataset=verified['dataset'] if gcs_mode else 'smv/cotizaciones')
        for name, df in [("Silver actual", old), ("Nuevo lote", new)]:
            validate_keys(df, name)
        if count_duplicate_keys(old):
            raise RuntimeError("Silver actual ya contiene claves duplicadas")
        raw_new_count = new.count()
        if raw_new_count == 0:
            raise RuntimeError("Lote vacio: no se realizo ninguna modificacion")
        # Conflicto en un mismo lote: si dos filas de la misma fecha/valor discrepan,
        # no elegir arbitrariamente una version.
        payload = payload_cols(new)
        hashed = new.withColumn("_payload", F.sha2(F.to_json(F.struct(*[F.col(c) for c in payload]),
                              {"ignoreNullFields": "false"}), 256))
        conflicts = (hashed.groupBy(*KEYS).agg(F.countDistinct("_payload").alias("n"))
                     .filter("n > 1").limit(1).count())
        if conflicts:
            raise RuntimeError("Lote con versiones conflictivas por fecha+valor; se requiere conciliacion")
        clean = new.dropDuplicates(KEYS)
        deduped = clean.count()
        existing_keys = old.select(*KEYS)
        added = clean.join(existing_keys, KEYS, "left_anti")
        new_count = added.count()
        common = clean.alias("n").join(old.alias("o"), KEYS, "inner")
        diff = reduce(lambda x, y: x | y,
                      [~F.col(f"n.`{c}`").eqNullSafe(F.col(f"o.`{c}`")) for c in payload], F.lit(False))
        modified_keys = common.filter(diff).select(*KEYS).distinct()
        modified_count = modified_keys.count()
        same_count = deduped - new_count - modified_count
        report = {"run": run, "dataset": verified["dataset"] if gcs_mode else "smv/cotizaciones", "fecha_utc": datetime.now(timezone.utc).isoformat(),
                  "current": current, "fuente": args.bronze or args.incoming_parquet,
                  "filas_lote": raw_new_count, "filas_lote_unicas": deduped,
                  "repetidas_lote": raw_new_count - deduped,
                  "nuevas": new_count, "sin_cambio": same_count,
                  "corregidas": modified_count, "silver_antes": old.count(),
                  "politica_correcciones": "ACEPTADAS" if args.allow_corrections else "BLOQUEADAS"}
        output_dir = Path(args.audit_dir)
        output_dir.mkdir(parents=True, exist_ok=True)
        audit_path = output_dir / f"cotizaciones_{run}.json"
        def save_audit():
            audit_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
            if gcs_mode:
                # Recibo durable antes de comunicar el estado a Workflows.
                receipt = persist_result(
                    gcs_client(), run_id=run, attempt_id=args.attempt_id,
                    audit_prefix=args.audit_prefix, stage_uri=stage_root,
                    report=report)
                if _POSTCLAIM_AUDIT is not None:
                    _POSTCLAIM_AUDIT['result_written'] = True
                print('F8_RESULT|' + json.dumps(receipt, sort_keys=True), flush=True)
        print("\n========== AUDITORIA INCREMENTAL COTIZACIONES ==========")
        for k in ("silver_antes", "filas_lote", "repetidas_lote", "nuevas", "sin_cambio", "corregidas"):
            print(f"{k}: {report[k]}")
        if modified_count and not args.allow_corrections:
            report["estado"] = "BLOQUEADO_CORRECCIONES"
            save_audit()
            if not gcs_mode:
                print('F8_RESULT|' + json.dumps({'run_id': run,
                      'estado': 'BLOQUEADO_CORRECCIONES', 'publicado': False}, sort_keys=True))
            print(f"AUDITORIA|{audit_path}")
            raise RuntimeError("Se encontraron correcciones: auditar y repetir con --allow-corrections si procede")
        if new_count + modified_count == 0:
            report["estado"] = "SIN_CAMBIOS"
            report["silver_despues_esperado"] = report["silver_antes"]
            save_audit()
            print("SIN_CAMBIOS|0 particiones modificadas; Silver vigente intacto")
            if not gcs_mode:
                print('F8_RESULT|' + json.dumps({'run_id': run, 'estado': 'SIN_CAMBIOS',
                      'publicado': False, 'auditoria_local': str(audit_path)}, sort_keys=True))
            print(f"AUDITORIA|{audit_path}")
            return
        changed_keys = added.select(*KEYS).unionByName(modified_keys).distinct()
        updates = clean.join(changed_keys, KEYS, "inner")
        partitions = sorted([(int(r["anio"]), int(r["mes"])) for r in
                             updates.select(*PARTS).distinct().collect()])
        if not partitions or any(y < 1900 or m < 1 or m > 12 for y, m in partitions):
            raise RuntimeError("Fechas invalidas: no es posible determinar particiones")
        stage = stage_root if gcs_mode else f"{stage_root}/run_{run}"
        # En GCS, input_silver/ contiene el snapshot de lectura fijado.
        # Solo comprobamos ausencia previa en todos los destinos de salida.
        if gcs_mode:
            if any(staging_exists(f"{stage}/anio={y}/mes={m}") for y, m in partitions):
                raise RuntimeError("Ya hay particiones staged para este intento")
        elif staging_exists(stage):
            raise RuntimeError("La ruta staging ya existe")
        report.update(stage=stage, estado="PREPARANDO", particiones=[])
        for y, m in partitions:
            active_part = f"{current}/anio={y}/mes={m}"
            stage_part = f"{stage}/anio={y}/mes={m}"
            before_fingerprint = fingerprint(active_part)
            historical = old.filter((F.col("anio") == y) & (F.col("mes") == m))
            incoming_part = updates.filter((F.col("anio") == y) & (F.col("mes") == m))
            historical_untouched = historical.join(changed_keys, KEYS, "left_anti")
            final_part = historical_untouched.unionByName(incoming_part)
            expected_count = final_part.count()
            expected_keys = final_part.select(*KEYS).distinct().count()
            if expected_count != expected_keys:
                raise RuntimeError(f"Particion {y}/{m} contiene claves duplicadas")
            # Verificación repetida de vigencia y referencias inmediatamente antes de escribir.
            if gcs_mode:
                require_quality_fresh(gcs_client(), certification, context)
            # Leer de Silver actual, escribir en otra ruta independiente: no hay overwrite sobre input.
            (final_part.drop(*PARTS).write.mode("errorifexists")
             .option("compression", "snappy").parquet(stage_part))
            persisted = spark.read.parquet(stage_part)
            got = persisted.count()
            got_keys = persisted.select(*KEYS).distinct().count()
            if got != expected_count or got_keys != expected_count:
                raise RuntimeError(f"Staging invalido {y}/{m}: {got}/{got_keys}, esperado {expected_count}")
            if fingerprint(active_part) != before_fingerprint:
                raise RuntimeError(f"Particion Silver {y}/{m} cambio durante el stage; abortar y reconstruir")
            report["particiones"].append({"anio": y, "mes": m,
                "destino": active_part, "staging": stage_part,
                "fingerprint_original": before_fingerprint,
                "fingerprint_staging": fingerprint(stage_part), "filas_staging": got})
            print(f"PARTICION_STAGE|{y}|{m}|{got}|{stage_part}")
        report["silver_despues_esperado"] = report["silver_antes"] + new_count
        report["estado"] = "STAGING_VALIDADO_NO_PUBLICADO"
        save_audit()
        print(f"STAGING_VALIDADO|{stage}")
        print(f"MANIFEST|{audit_path}")
        print(f"PARTICIONES_AFECTADAS|{len(partitions)}")
        print("SILVER_OFICIAL|SIN_CAMBIOS")
        if not gcs_mode:
            print('F8_RESULT|' + json.dumps({'run_id': run,
                  'estado': 'STAGING_VALIDADO_NO_PUBLICADO',
                  'stage': stage, 'particiones_afectadas': len(partitions),
                  'publicado': False, 'auditoria_local': str(audit_path)}, sort_keys=True))
    finally:
        spark.stop()


def guarded_main():
    """Captura fallos tras reclamar un intento; no libera locks ni reintenta."""
    try:
        return main()
    except (Exception, SystemExit) as error:
        claimed = _POSTCLAIM_AUDIT
        if claimed and not claimed['result_written']:
            try:
                receipt = persist_failure(
                    gcs_client(), run_id=claimed['run_id'],
                    attempt_id=claimed['attempt_id'],
                    audit_prefix=claimed['audit_prefix'],
                    stage_uri=claimed['stage_uri'], current=claimed['current'],
                    dataset=claimed['dataset'], error=error)
                print('F8_FAILURE|' + json.dumps(receipt, sort_keys=True), flush=True)
            except Exception as audit_error:
                # El fallo original siempre manda. Quality inspecciona active/claim
                # por generacion; ninguna limpieza o retry se intenta aqui.
                print('F8_FAILURE_AUDIT_UNAVAILABLE|'
                      + type(audit_error).__name__, flush=True)
            print('F8_QUALITY_RECOVERY_REQUIRED|locks_y_claim_intactos', flush=True)
        raise


if __name__ == "__main__":
    guarded_main()
