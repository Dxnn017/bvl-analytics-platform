"""Ejecución ML en GCP: autorización Quality verificada, paquete vinculado, sin duplicados y recuperable.

Lo usa `scripts/processing/riesgo.py` con `--env gcp` ANTES de iniciar Spark:

1. Autorización (procesamiento o publicación) verificada criptográficamente dentro del ejecutor:
   `authorizations/ml/run_id=<run>/attempt_id=<att>/authorization.json` + `.sig`, leídos fijados a su
   generación; la firma la valida el verificador de Quality (`--verificador-quality` / VERIFICADOR_QUALITY =
   "paquete.modulo:funcion", funcion(raw, firma, doc) -> True). Sin verificador o con firma inválida: no corre.
   Procesamiento: etapa "ml", enable_final_gold_write false. Publicación: etapa "ml_publicacion", true.
2. Vinculación del paquete: la autorización cita el sha256 de la solicitud create-only
   (`requests/recurrent/ml/.../request.json`) y esa solicitud fija `paquete_ml.modulos` (SHA-256 de cada
   módulo, fin de línea LF). El ejecutor calcula el SHA de los módulos que REALMENTE está ejecutando y se
   detiene si difieren. También exige que `--gold` sea exactamente `versiones_gold` de la solicitud.
   Modelo exacto: la solicitud fija `modelo` = {modo: carga, uri, huella} (huella de TODOS los objetos del
   modelo en GCS: nombre, generación, tamaño, crc32c) o {modo: entrenamiento, uri_destino}; el ejecutor
   recalcula la huella antes de cargar y se detiene si difiere.
   Publicación: la solicitud fija `checkpoint_autorizado` (result.json y reporte.json del intento de
   procesamiento por generación + SHA, y la huella del Parquet). La publicación NO recalcula: verifica ese
   checkpoint exacto y publica ese Parquet.
3. Sin duplicados y con recuperación persistente:
   - claim create-only `audit/ml/run_id=/attempt_id=/claim.json`: un intento pertenece a UNA autorización;
   - si existe `result.json` (create-only), la corrida ya terminó: se devuelve sin recalcular;
   - checkpoint `reporte.json` (create-only) con la carpeta Parquet de predicciones: al reanudar no se recalcula;
   - cada job BigQuery lleva un job_id determinista (`bvl_ml_<run>_a<att>_<paso>`): si ya existe (409), se
     recupera con get_job y se espera su resultado, nunca se lanza dos veces. Un job terminado con error
     exige un intento nuevo (y una autorización nueva).
"""
from __future__ import annotations

import hashlib
import importlib
import json
import os
import uuid
from datetime import datetime, timezone

from scripts.integration import registro as R
from scripts.processing.versiones_gold import TABLAS

CONTROL = "bvl26-control-7f3a9c"
GOLD_BUCKET = "bvl26-gold-7f3a9c"
MODELOS_GCP = f"gs://{GOLD_BUCKET}/ml/modelos"
# Módulos del paquete Dataproc (los mismos que empaqueta scripts/ml/empaquetar_dataproc.py).
MODULOS = (
    "scripts/__init__.py",
    "scripts/processing/__init__.py",
    "scripts/processing/riesgo.py",
    "scripts/processing/etiqueta.py",
    "scripts/processing/versiones_gold.py",
    "scripts/integration/__init__.py",
    "scripts/integration/registro.py",
    "scripts/integration/ejecucion_ml.py",
    "scripts/ingestion/__init__.py",
    "scripts/ingestion/muestra.py",
)


class EjecucionRechazada(RuntimeError):
    """La corrida no puede ejecutarse (autorización, paquete o intento incompatibles). Nunca se reintenta sola."""


def _canon(doc) -> bytes:
    return json.dumps(doc, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _es_412(exc) -> bool:
    return getattr(exc, "code", None) == 412 or type(exc).__name__ == "PreconditionFailed"


def _es_409(exc) -> bool:
    return getattr(exc, "code", None) == 409 or type(exc).__name__ == "Conflict"


# --------------------------------------------------------------------------- GCS fijado
def leer(st, bucket: str, name: str):
    """(bytes, {uri, generation, sha256}) leyendo la generación observada; (None, None) si no existe."""
    blob = st.bucket(bucket).get_blob(name)
    if blob is None:
        return None, None
    gen = blob.generation
    raw = st.bucket(bucket).blob(name, generation=gen).download_as_bytes(if_generation_match=gen)
    return raw, dict(uri=f"gs://{bucket}/{name}", generation=str(gen), sha256=_sha(raw))


def crear(st, bucket: str, name: str, doc) -> bool:
    """Create-only. True si lo creó; False si ya existía (412)."""
    try:
        st.bucket(bucket).blob(name).upload_from_string(_canon(doc), content_type="application/json",
                                                          if_generation_match=0)
        return True
    except Exception as exc:  # noqa: BLE001
        if not _es_412(exc):
            raise
        return False


def huella_objetos(st, uri: str) -> dict:
    """Huella exacta de los objetos bajo un prefijo gs:// (nombre relativo, generación, tamaño, crc32c).
    Cualquier objeto añadido, quitado o reescrito cambia el sha256."""
    bucket, pref = uri[5:].split("/", 1)
    pref = pref.rstrip("/") + "/"
    objs = sorted([b.name[len(pref):], str(b.generation), int(b.size or 0), getattr(b, "crc32c", None)]
                  for b in st.list_blobs(bucket, prefix=pref))
    return dict(uri=uri.rstrip("/"), objetos=len(objs), sha256=_sha(_canon(objs)))


def destino_modelo(version: str, run_id: str, attempt_id: str, raiz: str = MODELOS_GCP) -> str:
    """Igual que riesgo.destino_modelo: <raíz>/<version>/<run_id>_attempt_<attempt_id>."""
    return f"{raiz.rstrip('/')}/{version}/{run_id}_attempt_{attempt_id}"


def _misma_huella(a: dict | None, b: dict | None) -> bool:
    return bool(a and b) and (a.get("uri"), a.get("objetos"), a.get("sha256")) == (b.get("uri"), b.get("objetos"), b.get("sha256"))


def _mismo_ref(a: dict | None, b: dict | None) -> bool:
    return bool(a and b) and (a.get("uri"), str(a.get("generation")), a.get("sha256")) == \
        (b.get("uri"), str(b.get("generation")), b.get("sha256"))


def verificar_modelo(st, sol: dict, *, modelo_uri: str, cargar: bool) -> tuple[list, dict | None]:
    """Procesamiento: el modelo que se va a usar es EXACTAMENTE el de la solicitud firmada."""
    modelo = sol.get("modelo") or {}
    uri = str(modelo_uri or "").rstrip("/")
    if cargar:
        if modelo.get("modo") != "carga" or str(modelo.get("uri", "")).rstrip("/") != uri:
            return ["el modelo a cargar no es el de la solicitud"], None
        actual = huella_objetos(st, uri)
        if not actual["objetos"] or not _misma_huella(actual, modelo.get("huella")):
            return ["la huella del modelo no coincide con la autorizada (objetos añadidos, quitados o reescritos)"], actual
        return [], dict(modelo, huella=actual)
    if modelo.get("modo") != "entrenamiento" or str(modelo.get("uri_destino", "")).rstrip("/") != uri:
        return ["el destino de entrenamiento no es el de la solicitud"], None
    return [], dict(modelo)


def verificar_checkpoint(st, sol: dict, *, run_id: str) -> tuple[list, dict | None]:
    """Publicación: el checkpoint de staging a publicar es EXACTAMENTE el autorizado (sin recalcular)."""
    cp = sol.get("checkpoint_autorizado") or {}
    att = cp.get("attempt_id")
    if not att:
        return ["la solicitud de publicación no fija checkpoint_autorizado"], None
    base = f"audit/ml/run_id={run_id}/attempt_id={att}/"
    rraw, rref = leer(st, CONTROL, base + "result.json")
    praw, pref = leer(st, CONTROL, base + "reporte.json")
    if rraw is None or praw is None:
        return ["no existe el checkpoint del intento de procesamiento autorizado"], None
    res, chk = json.loads(rraw), json.loads(praw)
    actual = huella_objetos(st, chk.get("predicciones_uri", "gs://x/x"))
    fallas = [m for ok, m in (
        (_mismo_ref(rref, cp.get("result")), "result.json del procesamiento cambió o no es el autorizado"),
        (_mismo_ref(pref, cp.get("reporte")), "reporte.json del procesamiento cambió o no es el autorizado"),
        (res.get("run_id") == run_id and res.get("estado") == R.PROCESADO, "el procesamiento autorizado no terminó en PROCESADO"),
        (res.get("predicciones_uri") == chk.get("predicciones_uri"), "result y reporte apuntan a predicciones distintas"),
        (_misma_huella(actual, cp.get("predicciones")) and _misma_huella(actual, chk.get("huella_predicciones")),
         "el Parquet de predicciones no coincide con el autorizado")) if not ok]
    return fallas, dict(attempt_id=att, result=rref, reporte=pref, predicciones=actual, documento=chk)


# --------------------------------------------------------------------------- verificador y paquete
def cargar_verificador(ruta: str | None):
    ruta = (ruta or os.getenv("VERIFICADOR_QUALITY", "")).strip()
    if not ruta:
        return None
    modulo, _, funcion = ruta.partition(":")
    verificar = getattr(importlib.import_module(modulo), funcion or "verificar")
    return lambda raw, firma, doc: verificar(raw, firma, doc) is True


def hashes_en_ejecucion(modulos=MODULOS) -> dict:
    """SHA-256 (LF) del código que el proceso está ejecutando, leído con el loader de cada módulo
    (funciona igual desde bvl_ml.zip en Dataproc que desde el árbol local)."""
    out = {}
    for ruta in modulos:
        nombre = ruta[:-3].replace("/", ".").removesuffix(".__init__")
        mod = importlib.import_module(nombre)
        datos = mod.__loader__.get_data(mod.__file__)
        out[ruta] = _sha(datos.replace(b"\r\n", b"\n"))
    return out


# --------------------------------------------------------------------------- 1 + 2: autorización y paquete
def verificar_autorizacion(st, *, run_id: str, attempt_id: str, final: bool, gold: list, verificador,
                           modulos: dict | None = None, ahora: datetime | None = None,
                           modelo_uri: str = "", cargar_modelo: bool = False) -> dict:
    base = f"authorizations/ml/run_id={run_id}/attempt_id={attempt_id}/"
    raw, ref = leer(st, CONTROL, base + "authorization.json")
    if raw is None:
        raise EjecucionRechazada(f"Sin autorización Quality para {run_id}/{attempt_id}.")
    if verificador is None:
        raise EjecucionRechazada("Sin verificador de firma Quality (VERIFICADOR_QUALITY): no se ejecuta.")
    firma, sig_ref = leer(st, CONTROL, base + "authorization.sig")
    if firma is None:
        raise EjecucionRechazada("Falta authorization.sig.")
    doc = json.loads(raw)
    try:
        firma_ok = verificador(raw, firma, doc) is True
    except Exception as exc:  # noqa: BLE001 - un verificador que falla nunca aprueba
        raise EjecucionRechazada(f"Error del verificador Quality: {type(exc).__name__}") from exc
    if not firma_ok:
        raise EjecucionRechazada("Firma Quality inválida.")
    sraw, sol_ref = leer(st, CONTROL, f"requests/recurrent/ml/run_id={run_id}/attempt_id={attempt_id}/request.json")
    sol = json.loads(sraw) if sraw is not None else {}
    ahora = ahora or datetime.now(timezone.utc)
    try:
        vigente = datetime.fromisoformat(str(doc.get("valida_hasta")).replace("Z", "+00:00")) > ahora
    except ValueError:
        vigente = False
    etapa = "ml_publicacion" if final else "ml"
    paquete = sol.get("paquete_ml") or {}
    declaradas = dict(zip(TABLAS, gold))
    fallas = [m for ok, m in (
        (doc.get("run_id") == run_id and doc.get("attempt_id") == attempt_id, "run_id/attempt_id distintos"),
        (doc.get("etapa") == etapa, f"etapa no es {etapa}"),
        (doc.get("decision") == "AUTORIZADA", "decision no es AUTORIZADA"),
        (bool(doc.get("emitida_por")), "sin emitida_por"),
        (vigente, "autorización vencida o sin valida_hasta"),
        (doc.get("enable_final_gold_write") is final, f"enable_final_gold_write debe ser {str(final).lower()}"),
        (sol_ref is not None, "no existe la solicitud ML de este intento"),
        (sol_ref is not None and (doc.get("solicitud") or {}).get("sha256") == sol_ref["sha256"],
         "la autorización no corresponde a la solicitud (sha256)"),
        (sol.get("run_id") == run_id and sol.get("attempt_id") == attempt_id, "solicitud de otro intento"),
        (sol.get("enable_final_gold_write") is final, "la solicitud no coincide con el modo de escritura"),
        (sol.get("versiones_gold") == declaradas, "--gold no coincide con versiones_gold de la solicitud"),
        (isinstance(paquete.get("modulos"), dict), "la solicitud no fija paquete_ml.modulos")) if not ok]
    if not fallas:
        ejecutando = modulos if modulos is not None else hashes_en_ejecucion()
        distintos = sorted(m for m in set(ejecutando) | set(paquete["modulos"])
                           if ejecutando.get(m) != paquete["modulos"].get(m))
        if distintos:
            fallas.append(f"el código en ejecución no es el paquete autorizado ({', '.join(distintos)})")
    modelo = checkpoint = None
    if not fallas and final:
        extra, checkpoint = verificar_checkpoint(st, sol, run_id=run_id)
        fallas += extra
    elif not fallas:
        extra, modelo = verificar_modelo(st, sol, modelo_uri=modelo_uri, cargar=cargar_modelo)
        fallas += extra
    if fallas:
        raise EjecucionRechazada("Autorización ML no acreditada: " + "; ".join(fallas))
    return dict(autorizacion=ref, firma=sig_ref, solicitud=sol_ref, paquete=paquete, etapa=etapa,
                emitida_por=doc.get("emitida_por"), modelo=modelo, checkpoint=checkpoint)


# --------------------------------------------------------------------------- 3: intento único y recuperable
class Ejecucion:
    """Estado persistente de UN intento ML en gs://<control>/audit/ml/run_id=/attempt_id=/."""

    def __init__(self, st, bq, args, ctx: dict):
        self.st, self.bq, self.args, self.ctx = st, bq, args, ctx
        self.run_id, self.attempt_id = args.run_id, str(args.attempt_id)
        self.suf = R.sufijo(self.run_id, self.attempt_id)
        self.base = f"audit/ml/run_id={self.run_id}/attempt_id={self.attempt_id}/"
        self.final = bool(args.publicar_final)

    # -- claim y resultado
    def reclamar(self) -> dict | None:
        """Devuelve el result.json si el intento ya terminó; si no, reclama el intento (o lo recupera)."""
        raw, ref = leer(self.st, CONTROL, self.base + "result.json")
        if raw is not None:
            return dict(json.loads(raw), recibo=ref, reutilizado=True)
        claim = dict(schema_version="BVL-ML-CLAIM-v1", run_id=self.run_id, attempt_id=self.attempt_id,
                     autorizacion_sha256=self.ctx["autorizacion"]["sha256"], solicitud_sha256=self.ctx["solicitud"]["sha256"],
                     etapa=self.ctx["etapa"], enable_final_gold_write=self.final, modelo_uri=str(self.args.model or ""),
                     versiones_gold=dict(zip(TABLAS, self.args.gold)), modelo_version=self.args.version,
                     modelo_huella=((self.ctx.get("modelo") or {}).get("huella") or {}).get("sha256"),
                     checkpoint_reporte_sha256=((self.ctx.get("checkpoint") or {}).get("reporte") or {}).get("sha256"))
        if not crear(self.st, CONTROL, self.base + "claim.json", claim):
            previo = json.loads(leer(self.st, CONTROL, self.base + "claim.json")[0])
            if previo != claim:
                raise EjecucionRechazada("El intento ya fue reclamado con otra autorización o parámetros; usa un intento nuevo.")
        return None

    # -- modelo de ESTE intento ya guardado (entrenamiento inicial interrumpido)
    def modelo_guardado(self) -> bool:
        """True si el modelo de este intento ya está completo en GCS (metadata/ y stages/): al reanudar se
        carga en lugar de reentrenar (save sin overwrite fallaría). La ruta incluye run_id y attempt_id."""
        uri = str(self.args.model or "")
        if self.args.load_model or not uri.startswith(f"gs://{GOLD_BUCKET}/"):
            return False
        prefijo = uri[len(f"gs://{GOLD_BUCKET}/"):].rstrip("/") + "/"
        return all(any(True for _ in self.st.list_blobs(GOLD_BUCKET, prefix=prefijo + sub, max_results=1))
                   for sub in ("metadata/", "stages/"))

    # -- checkpoint de predicciones
    def reporte(self) -> dict | None:
        raw, _ = leer(self.st, CONTROL, self.base + "reporte.json")
        return json.loads(raw) if raw is not None else None

    def guardar_predicciones(self, preds, report: dict) -> dict:
        """Escribe las predicciones en una carpeta Parquet NUEVA (sin sobrescribir) y fija el checkpoint.
        Si otro proceso fijó antes su checkpoint, gana el suyo (create-only)."""
        carpeta = f"gs://{GOLD_BUCKET}/ml/staging/run_id={self.run_id}/attempt_id={self.attempt_id}/escritura={uuid.uuid4().hex}"
        preds.write.mode("errorifexists").parquet(carpeta)
        log = R.audit(self.args, self.run_id, report)
        doc = dict(schema_version="BVL-ML-REPORTE-v1", predicciones_uri=carpeta, columnas=list(preds.columns),
                   huella_predicciones=huella_objetos(self.st, carpeta), modelo=self._modelo_final(), log=log,
                   reporte=report)
        crear(self.st, CONTROL, self.base + "reporte.json", doc)
        return self.reporte()

    def _modelo_final(self) -> dict | None:
        """Modelo realmente usado: el autorizado (carga) o el recién entrenado, con su huella exacta."""
        uri = str(self.args.model or "")
        if not uri.startswith("gs://"):
            return None
        return dict((self.ctx.get("modelo") or {}), huella=huella_objetos(self.st, uri))

    def derivar_de_checkpoint(self) -> dict:
        """Publicación: el reporte de ESTE intento es el del checkpoint autorizado (mismo Parquet, mismas
        métricas); solo cambian attempt_id y estado. Create-only: los reintentos usan el mismo."""
        cp = self.ctx["checkpoint"]
        chk = cp["documento"]
        log = dict(chk["log"], attempt_id=self.attempt_id, estado=R.PUBLICADO,
                   fecha_ejecucion_utc=datetime.now(timezone.utc).isoformat())
        doc = dict(schema_version="BVL-ML-REPORTE-v1", predicciones_uri=chk["predicciones_uri"],
                   columnas=chk["columnas"], huella_predicciones=cp["predicciones"], modelo=chk.get("modelo"),
                   log=log, reporte=chk["reporte"],
                   checkpoint_autorizado=dict(attempt_id=cp["attempt_id"], result=cp["result"], reporte=cp["reporte"]))
        crear(self.st, CONTROL, self.base + "reporte.json", doc)
        return self.reporte()

    # -- jobs BigQuery deterministas
    def job_id(self, paso: str) -> str:
        return f"bvl_ml_{self.suf}_{paso}"

    def job(self, paso: str, lanzar):
        """Lanza el job con job_id determinista o, si ya existe (409), lo recupera; espera y devuelve su resultado."""
        jid = self.job_id(paso)
        try:
            job = lanzar(jid)
        except Exception as exc:  # noqa: BLE001
            if not _es_409(exc):
                raise
            job = self.bq.get_job(jid, location=self.args.region)
        filas = job.result()
        if getattr(job, "errors", None):
            raise RuntimeError(f"El job {jid} terminó con errores: usa un intento nuevo. {job.errors}")
        return filas

    def cargar_bigquery(self, rep: dict) -> dict:
        from google.cloud import bigquery
        a = self.args
        gold = f"{a.project}.{a.gold_dataset}"
        stage = f"{a.staging_dataset}.ml_pred_{self.suf}"
        target, registry = f"`{gold}.{R.PRED}`", f"`{gold}.{R.RUN}`"
        self.job("carga_predicciones", lambda jid: self.bq.load_table_from_uri(
            rep["predicciones_uri"] + "/*.parquet", stage, job_id=jid, location=a.region,
            job_config=bigquery.LoadJobConfig(source_format=bigquery.SourceFormat.PARQUET,
                                              write_disposition="WRITE_EMPTY", create_disposition="CREATE_IF_NEEDED")))
        log, cols = rep["log"], rep["columnas"]
        on = " AND ".join(f"t.{k}=s.{k}" for k in R.KEY)
        diff = " OR ".join(f"t.{k} IS DISTINCT FROM s.{k}" for k in R.COMPARE)
        params = [bigquery.ScalarQueryParameter(k, "FLOAT64" if isinstance(v, float) else
                  "TIMESTAMP" if k == "fecha_ejecucion_utc" else "STRING", v) for k, v in log.items()]
        conteos = (f"SELECT {','.join('@' + k for k in log)},MIN(s.fecha_corte),MAX(s.fecha_corte),COUNT(*),"
                   f"COUNTIF(t.nemonico IS NULL),COUNTIF(t.nemonico IS NOT NULL AND ({diff})),"
                   f"COUNTIF(t.clase_predicha != s.clase_predicha AND ({diff})) "
                   f"FROM `{stage}` s LEFT JOIN {target} t ON {on}")
        cfg = bigquery.QueryJobConfig(query_parameters=params)
        if self.final:
            sets = ",".join(f"{k}=s.{k}" for k in cols if k not in R.KEY)
            sql = f"""
            BEGIN TRANSACTION;
            INSERT INTO {registry} ({','.join(log)},{','.join(R.COUNT_COLS)})
            {conteos};
            MERGE {target} t USING `{stage}` s ON {on}
            WHEN MATCHED AND ({diff}) THEN UPDATE SET {sets}
            WHEN NOT MATCHED THEN INSERT ({','.join(cols)}) VALUES ({','.join('s.' + c for c in cols)});
            COMMIT TRANSACTION;
            """
            self.job("publicacion", lambda jid: self.bq.query(sql, job_config=cfg, job_id=jid, location=a.region))
            destino = f"{gold}.{R.RUN}"
        else:
            fila = list(self.job("conteos", lambda jid: self.bq.query(conteos, job_config=cfg, job_id=jid,
                                                                      location=a.region)))[0]
            valores = dict(zip((*log, *R.COUNT_COLS), fila.values()))
            valores = {k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in valores.items()}
            destino = f"{a.staging_dataset}.ml_corridas_{self.suf}"
            self.job("registro", lambda jid: self.bq.load_table_from_json(
                [valores], destino, job_id=jid, location=a.region, job_config=bigquery.LoadJobConfig(
                    schema=[bigquery.SchemaField(n, t) for n, t in R.REGISTRY_SCHEMA],
                    write_disposition="WRITE_EMPTY", create_disposition="CREATE_IF_NEEDED")))
        resultado = dict(schema_version="BVL-ML-RESULTADO-v1", run_id=self.run_id, attempt_id=self.attempt_id,
                         estado=log["estado"], staging=stage, registro=destino,
                         jobs=[self.job_id(p) for p in (("carga_predicciones", "publicacion") if self.final
                                                        else ("carga_predicciones", "conteos", "registro"))],
                         autorizacion=self.ctx["autorizacion"], solicitud=self.ctx["solicitud"],
                         paquete_commit=self.ctx["paquete"].get("commit"), predicciones_uri=rep["predicciones_uri"],
                         huella_predicciones=rep.get("huella_predicciones"), modelo=rep.get("modelo"),
                         checkpoint_autorizado=rep.get("checkpoint_autorizado"))
        crear(self.st, CONTROL, self.base + "result.json", resultado)
        return dict(json.loads(leer(self.st, CONTROL, self.base + "result.json")[0]), reutilizado=False)


def preparar(args, st=None, bq=None, verificador=None, modulos=None, ahora=None) -> Ejecucion:
    """Verifica autorización + paquete y reclama el intento. Lanza EjecucionRechazada si no procede."""
    if st is None:
        from google.cloud import storage
        st = storage.Client(project=args.project)
    if bq is None:
        from google.cloud import bigquery
        bq = bigquery.Client(project=args.project, location=args.region)
    verificador = verificador if verificador is not None else cargar_verificador(getattr(args, "verificador_quality", None))
    ctx = verificar_autorizacion(st, run_id=args.run_id, attempt_id=str(args.attempt_id), final=bool(args.publicar_final),
                                 gold=list(args.gold), verificador=verificador, modulos=modulos, ahora=ahora,
                                 modelo_uri=str(args.model or ""), cargar_modelo=bool(args.load_model))
    return Ejecucion(st, bq, args, ctx)
