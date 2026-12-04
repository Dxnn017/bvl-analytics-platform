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
exigir(doc['bootstrap_sha256']==sha(sys.orig_argv[sys.orig_argv.index('-c')+1].encode()), 'Bootstrap no autorizado')
ADAPTER = '"""Suplemento de transporte F8 v2. No presenta otros jobs ni cambia SQL firmado.\n\nCambios frente a cierre_productivo_002/adapter.py (solo transporte):\n- get_job ya no espera: evita el ciclo get_job -> esperar -> result -> reload -> get_job (RecursionError).\n- La espera es un sondeo con reload() y plazo; reload() pasa por get_job, que ya no espera.\n- Los Jobs devueltos exponen la vista remota completa (status, statistics): corrige KeyError \'status\'.\nnormalizar() y aplicar_inventario() quedan identicos.\n"""\nimport copy, hashlib, inspect, json, re, runpy, sys, time, types\nfrom pathlib import Path\n\nESPERA_MAX_S = 900\nSONDEO_S = 3\n\n\ndef normalizar(raw, esperado, proyecto):\n    c=copy.deepcopy(raw)\n    tipo=\'query\' if \'query\' in esperado else \'load\'\n    if \'jobType\' in c and \'jobType\' not in esperado:\n        if c.pop(\'jobType\')!=tipo.upper(): raise ValueError(\'Tipo remoto diferente\')\n    if \'dryRun\' in c and \'dryRun\' not in esperado:\n        if c.pop(\'dryRun\') is not False: raise ValueError(\'dryRun incompatible\')\n    sec=c[tipo]; exp=esperado[tipo]\n    defaults=({\'priority\':\'INTERACTIVE\',\'createDisposition\':\'CREATE_IF_NEEDED\'} if tipo==\'query\' else\n              {\'sourceUris\':[], \'allowJaggedRows\':False,\'allowQuotedNewlines\':False,\'skipLeadingRows\':0})\n    for k,v in defaults.items():\n        if k in sec and k not in exp and sec[k]==v: sec.pop(k)\n    if tipo==\'query\' and \'destinationTable\' not in exp and \'destinationTable\' in sec:\n        d=sec[\'destinationTable\']\n        if d.get(\'projectId\')==proyecto and re.fullmatch(r\'_[A-Za-z0-9_]+\',d.get(\'datasetId\',\'\')) and re.fullmatch(r\'anon[A-Za-z0-9_]+\',d.get(\'tableId\',\'\')):\n            sec.pop(\'destinationTable\')\n            if \'writeDisposition\' not in exp and sec.get(\'writeDisposition\') in (\'WRITE_TRUNCATE\',\'WRITE_EMPTY\'): sec.pop(\'writeDisposition\')\n    # No normalizar campos desconocidos ni diferencias de parámetros/configuración firmada.\n    return c\n\n\ndef exponer(job):\n    # to_api_repr() de la libreria solo prepara el envio (sin status/statistics). Vista remota viva, sin esperar.\n    job.to_api_repr=lambda j=job: copy.deepcopy(j._properties)\n    return job\n\n\ndef esperar(job, consulta, espera_max=ESPERA_MAX_S, sondeo=SONDEO_S, dormir=time.sleep):\n    limite=time.monotonic()+espera_max\n    while getattr(job,\'state\',None)!=\'DONE\':\n        if time.monotonic()>=limite: raise RuntimeError(\'Job sin terminar dentro del plazo; conservar intencion\')\n        dormir(sondeo)\n        job.reload(retry=None,timeout=60)\n    if getattr(job,\'error_result\',None):\n        raise RuntimeError(\'Job no terminal o fallido; conservar intencion\')\n    return exponer(job)\n\n\ndef crear_cliente(base, espera=esperar):\n    class Cliente(base):\n        def query(self,*a,**kw):\n            if not kw.get(\'job_id\'): raise ValueError(\'Job sin identificador determinista\')\n            return espera(super().query(*a,**kw),True)\n        def load_table_from_file(self,*a,**kw):\n            if not kw.get(\'job_id\'): raise ValueError(\'Carga sin identificador determinista\')\n            return espera(super().load_table_from_file(*a,**kw),False)\n        def get_job(self,*a,**kw):\n            return exponer(super().get_job(*a,**kw))\n    return Cliente\n\n\ndef instalar():\n    from google.cloud import bigquery\n    import configuracion_job_t21 as cfg\n    original=cfg.verificar_job\n    class Proxy:\n        def __init__(self,raw): self.raw=raw\n        def to_api_repr(self): return self.raw\n    def verificar(job,intencion,configuracion):\n        props=getattr(job,\'_properties\',None)\n        raw=copy.deepcopy(props if isinstance(props,dict) else job.to_api_repr())\n        raw[\'configuration\']=normalizar(raw[\'configuration\'],configuracion,intencion[\'project\'])\n        return original(Proxy(raw),intencion,configuracion)\n    cfg.verificar_job=verificar\n    for mod in tuple(sys.modules.values()):\n        if mod is not None and vars(mod).get(\'verificar_job\') is original: mod.verificar_job=verificar\n    bigquery.Client=crear_cliente(bigquery.Client)\n\n\ndef aplicar_inventario(n, fuentes):\n    if type(n) is not int or n<=0: raise ValueError(\'Tamano no autorizado\')\n    base=Path(\'/app/src/gold/bigquery/incremental\')\n    modulos={}\n    for nombre,cantidad in [(\'publicacion_definitiva_t22\',2),(\'ejecutor_publicacion_operativo_t22\',1)]:\n        p=base/(nombre+\'.py\'); raw=p.read_bytes()\n        if hashlib.sha256(raw).hexdigest()!=fuentes[nombre+\'.py\']: raise ValueError(\'Fuente base distinta: \'+nombre)\n        src=raw.decode()\n        if src.count(\'7653088\')!=cantidad: raise ValueError(\'Constantes del release distintas\')\n        # Se conserva el chequeo exacto; se usa el tamaño del inventario real firmado por Quality.\n        mod=types.ModuleType(nombre); mod.__file__=str(p); sys.modules[nombre]=mod\n        exec(compile(src.replace(\'7653088\',str(n)),str(p),\'exec\'),mod.__dict__)\n        modulos[nombre]=mod\n    return modulos\n\n\ndef ejecutar():\n    # Este programa se invoca únicamente desde el bootstrap firmado por Quality.\n    n=int(sys.argv[1]); fuentes=json.loads(sys.argv[2]); ruta=sys.argv[3]; sys.argv=sys.argv[3:]\n    instalar()\n    modulos=aplicar_inventario(n,fuentes)\n    nombre=Path(ruta).stem\n    if nombre in modulos: modulos[nombre].main()\n    else: runpy.run_path(ruta,run_name=\'__main__\')\n\n\nif __name__==\'__main__\': ejecutar()\n'
exigir(doc['adapter_source_sha256']==sha(ADAPTER.encode()), 'Suplemento no autorizado')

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

    comando = [sys.executable, '-c', ADAPTER, str(doc['inventory_bytes']), json.dumps(doc['source_hashes']), *comando[1:]]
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
