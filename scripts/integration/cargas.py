"""Recepción local previa a Bronze. Una solicitud nunca modifica Gold."""
import csv
import hashlib
import io
import json
import os
import sqlite3
import time
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from uuid import uuid4
from tempfile import NamedTemporaryFile

LIMITE = 16 * 1024 * 1024
CAMPOS = ("FechaCotizacion", "Valor", "Descripcion", "FechaAnterior", "Cierre_Anterior",
          "Cierre_Actual", "Apertura_Actual", "Maxima_Actual", "Minima_Actual",
          "Promedio_Actual", "Monto_Negociado", "FechaRegistro")


def conexion():
    carpeta = Path(os.getenv("BVL_RECEPCION_DIR", "outputs/tmp/recepcion"))
    carpeta.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(carpeta / "recepcion.sqlite", timeout=15)
    db.row_factory = sqlite3.Row
    db.execute("""CREATE TABLE IF NOT EXISTS cargas (
        run_id TEXT PRIMARY KEY, sha TEXT UNIQUE, nombre TEXT, creado TEXT,
        estado TEXT, informe TEXT, original BLOB, solicitado TEXT)""")
    return db


def filas(texto, nombre):
    if nombre.lower().endswith(".csv"):
        reader = csv.DictReader(io.StringIO(texto), strict=True)
        if not reader.fieldnames or len(set(reader.fieldnames)) != len(reader.fieldnames):
            raise ValueError("Revisa los encabezados del CSV.")
        if not set(CAMPOS) <= set(reader.fieldnames):
            raise ValueError("Faltan columnas: " + ", ".join(sorted(set(CAMPOS)-set(reader.fieldnames))))
        yield from reader
    elif nombre.lower().endswith(".json"):
        doc = json.loads(texto)
        for grupo in doc if isinstance(doc, list) else [doc]:
            if not isinstance(grupo, dict) or not isinstance(grupo.get("Resultado"), list):
                raise ValueError("El JSON de la SMV requiere la lista Resultado.")
            yield from grupo["Resultado"]
    else:
        raise ValueError("Selecciona un archivo .json de la SMV o un CSV con sus columnas.")


def numero(valor):
    importe = Decimal(str(valor))
    if not importe.is_finite() or importe < 0 or importe.adjusted() > 20:
        raise ValueError("hay un precio o monto inválido")
    return importe


def validar(contenido, nombre):
    inicio = time.monotonic()
    errores, claves, serie = [], set(), {}
    recibidos = rechazados = duplicados = 0
    try:
        for pos, fila in enumerate(filas(contenido.decode("utf-8-sig"), nombre), 1):
            recibidos += 1
            try:
                if not isinstance(fila, dict) or not set(CAMPOS) <= fila.keys() or None in fila:
                    raise ValueError("la estructura difiere del contrato")
                valor = fila["Valor"]
                if not isinstance(valor, str) or not valor.strip():
                    raise ValueError("falta el código del valor")
                fecha = datetime.strptime(str(fila["FechaCotizacion"])[:10], "%d/%m/%Y").date()
                for campo in ("FechaAnterior", "FechaRegistro"):
                    if fila[campo]:
                        otra = datetime.strptime(str(fila[campo])[:10], "%d/%m/%Y").date()
                        if campo == "FechaAnterior" and otra >= fecha:
                            raise ValueError("la fecha anterior debe preceder la cotización")
                precios = {k: numero(fila[k]) for k in CAMPOS[4:11] if fila[k] not in ("", None)}
                if "Cierre_Actual" not in precios or precios["Cierre_Actual"] <= 0:
                    raise ValueError("falta un cierre positivo")
                if precios.get("Minima_Actual", 0) > precios.get("Maxima_Actual", Decimal("Infinity")):
                    raise ValueError("el mínimo supera al máximo")
                clave = (valor.strip(), fecha.isoformat())
                if clave in claves:
                    duplicados += 1
                    raise ValueError("el valor y la fecha se repiten")
                claves.add(clave)
                serie.setdefault(clave[0], []).append([clave[1],float(precios["Cierre_Actual"])])
            except (ValueError, InvalidOperation) as exc:
                rechazados += 1
                if len(errores) < 10:
                    errores.append(f"Registro {pos}: {exc}")
        if not recibidos:
            raise ValueError("El archivo no contiene cotizaciones.")
    except (ValueError, csv.Error, RecursionError) as exc:
        errores.append(str(exc))
    return dict(recibidos=recibidos, rechazados=rechazados, duplicados=duplicados, errores=errores,
                duracion_ms=round(1000*(time.monotonic()-inicio)), valores=len(serie),
                muestra={} if errores else {v: sorted(serie[v])[-90:] for v in sorted(serie)[:15]})


def ficha(row):
    return dict(run_id=row["run_id"], sha256=row["sha"], nombre=row["nombre"], creado=row["creado"],
                solicitado=row["solicitado"], estado=row["estado"], **json.loads(row["informe"]))


def ficha(row):
    resultado = {k:row[k] for k in ("run_id","sha","nombre","creado","estado","solicitado")}
    resultado["informe"] = json.loads(row["informe"])
    return resultado


def recibir(contenido, nombre):
    sha = hashlib.sha256(contenido).hexdigest()
    informe = validar(contenido, nombre)
    ahora = datetime.now(timezone.utc).isoformat()
    with conexion() as db:
        cur = db.execute("INSERT OR IGNORE INTO cargas VALUES (?,?,?,?,?,?,?,NULL)",
                         (uuid4().hex, sha, nombre, ahora, "Rechazado" if informe["errores"] else "Validado",
                          json.dumps(informe), contenido))
        return dict(ficha(db.execute("SELECT * FROM cargas WHERE sha=?", (sha,)).fetchone()),
                    repetido=cur.rowcount == 0)


def auditorias_silver():
    """Relaciona auditorías del procesador de Daniela con el original inmutable en Bronze."""
    directorio = os.getenv("BVL_AUDITORIA_COTIZACIONES")
    informes = {}
    if not directorio:
        return informes
    for path in sorted(Path(directorio).glob("cotizaciones_*.json")):
        try:
            informe = json.loads(path.read_text(encoding="utf-8-sig"))
            fuente = str(informe["fuente"])
            nombre = fuente.rsplit("/",1)[-1]
            sha = nombre.removeprefix("cotizaciones_").removesuffix(".json")
            if (not fuente.startswith("/datalake/bvl/bronze/smv/cotizaciones/")
                    or nombre != f"cotizaciones_{sha}.json" or len(sha)!=64
                    or any(c not in "0123456789abcdef" for c in sha)):
                continue
            if informe["estado"] not in ("SIN_CAMBIOS","BLOQUEADO_CORRECCIONES","STAGING_VALIDADO_NO_PUBLICADO"):
                continue
            evidencia = {k:informe[k] for k in ("run","estado","fecha_utc","filas_lote","nuevas","corregidas","repetidas_lote","sin_cambio")}
            if sha not in informes or evidencia["fecha_utc"] > informes[sha]["fecha_utc"]:
                informes[sha] = evidencia
        except (ValueError, KeyError, TypeError, OSError):
            continue
    return informes


def listar():
    auditorias = auditorias_silver()
    with conexion() as db:
        return [dict(ficha(r), silver=auditorias.get(r["sha"])) for r in db.execute("SELECT run_id,sha,nombre,creado,estado,informe,solicitado "
                                             "FROM cargas ORDER BY creado DESC LIMIT 50")]


def entregar_original(row, carpeta):
    """Entrega atómica a una bandeja LOCAL previamente acordada con Ingesta."""
    destino = Path(carpeta)
    if not destino.is_absolute() or str(destino).startswith(("//", chr(92)*2)) or not destino.is_dir():
        raise ValueError("Configura una bandeja local existente para el receptor de Ingesta.")
    final = destino / f"cotizaciones_{row['sha']}.json"
    with NamedTemporaryFile(dir=destino, suffix=".part", delete=False) as tmp:
        temporal = Path(tmp.name)
        try:
            tmp.write(row["original"])
            tmp.flush()
            os.fsync(tmp.fileno())
        except BaseException:
            tmp.close()
            temporal.unlink(missing_ok=True)
            raise
    try:
        try:
            os.link(temporal, final)
        except FileExistsError:
            if hashlib.sha256(final.read_bytes()).hexdigest() != row["sha"]:
                raise ValueError("El archivo existente en la bandeja tiene un contenido distinto.")
    finally:
        temporal.unlink(missing_ok=True)


def solicitar(run_id):
    with conexion() as db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT * FROM cargas WHERE run_id=?", (run_id,)).fetchone()
        if not row or row["estado"] == "Rechazado":
            raise ValueError("Solo se puede solicitar un lote validado.")
        bandeja = os.getenv("BVL_BANDEJA_SMV_LOCAL")
        estado = row["estado"]
        if bandeja and row["nombre"].lower().endswith(".json") and estado != "Entregado":
            try:
                entregar_original(row,bandeja)
            except OSError as exc:
                raise ValueError(f"Falló la entrega en la bandeja local: {exc}") from exc
            estado = "Entregado"
        elif estado == "Validado":
            estado = "Solicitado"
        db.execute("UPDATE cargas SET estado=?, solicitado=COALESCE(solicitado,?) WHERE run_id=?",
                   (estado,datetime.now(timezone.utc).isoformat(),run_id))
        return ficha(db.execute("SELECT * FROM cargas WHERE run_id=?", (run_id,)).fetchone())
