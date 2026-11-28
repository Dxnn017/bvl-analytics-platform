"""Entrada documental Gold oficial, solo local. No concede permisos."""
import json
import hashlib
import re
from datetime import datetime
from pathlib import Path
from zipfile import ZipFile
from verificar_firma_quality import verificar_firma_ecdsa

CURRENT = "gs://bvl26-control-7f3a9c/version_registry/gold/current.json"
CONTROL = "gs://bvl26-control-7f3a9c/"
VERSION = "v01-gold-v3-20261128t175208z-067ad9ef"
COMMIT = "b44e52c81163d820eb674a4c02409fd08aaa7955"
PRODUCTOS = {
    "mercado_valor_diario": (83130, 100, 41),
    "actividad_sab_diaria": (21911, 70, 41),
    "empresa_trimestre": (5158, 22, 58),
}
BLOQUEADOS = {"hechos_empresa", "impacto_hechos_valor"}

def exigir(ok, mensaje):
    if not ok:
        raise ValueError(mensaje)

def sha(b):
    return hashlib.sha256(b).hexdigest()

def pares(p):
    d = {}
    for k,v in p:
        exigir(k not in d, "JSON duplicado")
        d[k] = v
    return d

def leer(b):
    def invalido(x):
        raise ValueError("Constante JSON incompatible")
    return json.loads(b, object_pairs_hook=pares, parse_constant=invalido)

def referencia(r, prefijo):
    exigir(type(r) is dict and set(r)=={"uri","generation","sha256","size_bytes"}, "Pin incompleto")
    u=r["uri"]
    exigir(isinstance(u,str) and u.startswith(prefijo) and all(x not in u for x in "*?[]#\\\r\n") and all(x not in ("",".","..") for x in u[len(prefijo):].split("/")), "URI incompatible")
    exigir(isinstance(r["generation"],str) and re.fullmatch("[1-9][0-9]*",r["generation"]), "Generacion incompatible")
    exigir(isinstance(r["sha256"],str) and re.fullmatch("[a-f0-9]{64}",r["sha256"]), "Hash incompatible")
    exigir(type(r["size_bytes"]) is int and r["size_bytes"]>0, "Tamano incompatible")
    return r

def bytes_pin(b,r,prefijo=CONTROL):
    referencia(r,prefijo)
    exigir(len(b)==r["size_bytes"] and sha(b)==r["sha256"], "Bytes incompatibles")

def validar_documentos(d, contratos, current_pin, clave, huella_clave):
    """d: mapa de archivos exportados; pins y clave deben venir de Quality.
    Esta funcion valida una fotografia inicial, no su vigencia remota."""
    exigir(sha(clave)==huella_clave, "Clave PEM incompatible")
    exigir(d["quality/quality_public_kms.pem"]==clave, "Clave incluida incompatible")
    refs=leer(d["referencias_control.json"])
    exigir(refs["current"]==current_pin==leer(d["control/current_ref.json"]), "Pin global incompatible")
    exigir(current_pin["uri"]==CURRENT, "Registro no global")
    bytes_pin(d["control/current.json"],current_pin)
    c=leer(d["control/current.json"])
    r=leer(d["control/release.json"])
    a=leer(d["quality/approval.json"])
    for obj,sv,estado in [
        (c,"BVL-GOLD-INTERNAL-REGISTRY-v1","GOLD_CURRENT_INTERNAL"),
        (r,"BVL-GOLD-INTERNAL-RELEASE-v1","GOLD_INTERNAL_RELEASE_READY"),
        (a,"BVL-GOLD-PUBLICATION-APPROVAL-v1","QUALITY_APPROVED_FOR_INTERNAL_GOLD")]:
        exigir(obj["schema_version"]==sv and obj["status"]==estado, "Contrato o estado incompatible")
        exigir(obj["project_id"]=="bvl-analytics-2026" and obj["version_id"]==VERSION, "Proyecto/version incompatible")
        exigir(obj["quality_approved"] is True and obj["bigquery_authorized"] is False and obj["events_authorized"] is False, "Alcance incompatible")
        exigir(set(obj["blocked_products"])==BLOQUEADOS and set(obj["products"])==set(PRODUCTOS), "Productos incompatibles")
    exigir(c["previous_version_id"] is None, "No es carga inicial")
    exigir(r["processor_commit"]==a["processor_commit"]==COMMIT, "Commit incompatible")
    for k in ("run_id","attempt_id","batch_id","version_id","project_id"):
        exigir(c[k]==r[k]==a[k], "Identidad incompatible: "+k)
    exigir(r["batch_uuid"]==a["batch_uuid"], "UUID incompatible")
    exigir(c["products"]==r["products"]==refs["products"], "Activacion conjunta incompatible")
    exigir(c["release"]==refs["release"] and c["release_signature"]==refs["release_signature"], "Referencia release incompatible")
    rp=CONTROL+"version_registry/gold/releases/version_id="+VERSION+"/"
    exigir(refs["release"]["uri"]==rp+"release.json" and refs["release_signature"]["uri"]==rp+"release.sig", "Ruta release incompatible")
    for k in ("approval","approval_signature","publication_claim","quality_report"):
        exigir(r[k]==refs[k], "Referencia incompatible: "+k)
        referencia(r[k],CONTROL)
    for nombre,ref,sig,sigref in [
        ("control/release.json",refs["release"],"control/release.sig",refs["release_signature"]),
        ("quality/approval.json",refs["approval"],"quality/approval.sig",refs["approval_signature"])]:
        bytes_pin(d[nombre],ref); bytes_pin(d[sig],sigref)
        verificar_firma_ecdsa(d[nombre],d[sig],clave)
    exigir(a["publication_authorized"] is True and a["registry_mode"]=="GLOBAL_ONLY" and a["registry_activation_required"] is True and a["overwrite_allowed"] is False and a["delete_allowed"] is False and a["preserve_staging"] is True, "Aprobacion incompatible")
    exigir(a["region"]=="southamerica-west1", "Region incompatible")
    def instante(x):
        return datetime.fromisoformat(x.replace("Z","+00:00"))
    exigir(instante(a["not_before_utc"]) <= instante(r["created_at_utc"]) <= instante(c["registered_at_utc"]) <= instante(a["expires_at_utc"]), "Cronologia de publicacion incompatible")
    for obj in (r,a):
        exigir(obj["financial_exclusions"]==91 and obj["sab_coverage"]=="DESCONOCIDA" and obj["total_files"]==192 and obj["total_records"]==110199 and obj["global_current_uri"]==CURRENT, "Totales o alcance incompatible")
    exigir(a["plan_sha256"]==sha(d["evidencias/plan_original.json"]), "Plan incompatible")
    origenes={}; inventario=[]; productos={}
    for p,(filas,nfiles,ncols) in PRODUCTOS.items():
        pr=r["products"][p]
        pref=f"gs://bvl26-gold-7f3a9c/versions/{p}/version={VERSION}/"
        exigir(pr["version_id"]==VERSION and pr["version_prefix"]==pref, "Prefijo incompatible")
        exigir(pr["records_count"]==filas and pr["files_count"]==nfiles and a["products"][p]=={"records_count":filas,"files_count":nfiles}, "Conteo incompatible")
        mp=f"manifests/{p}/manifest"
        mpre=CONTROL+f"manifests/gold/{p}/version_id={VERSION}/"
        exigir(pr["manifest"]["uri"]==mpre+"manifest.json" and pr["manifest_signature"]["uri"]==mpre+"manifest.sig", "Ruta manifest incompatible")
        bytes_pin(d[mp+".json"],pr["manifest"])
        bytes_pin(d[mp+".sig"],pr["manifest_signature"])
        verificar_firma_ecdsa(d[mp+".json"],d[mp+".sig"],clave)
        m=leer(d[mp+".json"])
        exigir(m["schema_version"]=="BVL-GOLD-INTERNAL-MANIFEST-v1" and m["status"]=="GOLD_INTERNAL_PUBLISHED" and m["publication_scope"]=="INTERNAL_GOLD_ONLY" and m["registry_activation_required"] is True and m["registry_uri"]==CURRENT, "Manifest incompatible")
        exigir(instante(a["not_before_utc"]) <= instante(m["published_at_utc"]) <= instante(r["created_at_utc"]), "Cronologia manifest incompatible")
        exigir(m["product"]==p and m["version_prefix"]==pref and m["previous_version_id"] is None, "Identidad manifest incompatible")
        for k in ("version_id","processor_commit","project_id","run_id","attempt_id","batch_id","batch_uuid","approval","approval_signature","quality_report","publication_claim"):
            exigir(m[k]==r[k], "Manifest no vinculado: "+k)
        exigir(m["quality_approved"] is True and m["bigquery_authorized"] is False and m["events_authorized"] is False, "Alcance manifest incompatible")
        exigir(m["financial_exclusions"]==(91 if p=="empresa_trimestre" else None) and m["sab_coverage"]==("DESCONOCIDA" if p=="actividad_sab_diaria" else None), "Politica producto incompatible")
        cb=contratos[p]
        exigir(cb==d[f"contratos_salida/{p}.json"] and sha(cb)==m["output_contract_sha256"], "Contrato local distinto")
        co=leer(cb)
        exigir(co["product"]==p and m["schema"]==co["columns"] and len(m["schema"])==ncols and m["business_keys"]==co["business_keys"] and m["partition_columns"]==co["source_partition_columns"], "Esquema incompatible")
        files=[]
        for f in m["files"]:
            pin={k:f[k] for k in ("uri","generation","sha256","size_bytes")}
            referencia(pin,pref)
            suf=pin["uri"][len(pref):]
            periodo=r"trimestre=[1-4]" if p=="empresa_trimestre" else r"mes=(?:[1-9]|1[0-2])"
            exigir(re.fullmatch(r"anio=[0-9]{4}/"+periodo+r"/part-[0-9]+\.parquet",suf), "Particion o archivo incompatible")
            exigir(type(f["records_count"]) is int and f["records_count"]>0, "Filas archivo incompatibles")
            exigir(f["integrity_method"]=="GENERATION_PINNED_GCS_REWRITE_CRC32C_AND_SIZE" and re.fullmatch(r"[A-Za-z0-9+/]{6}==",f["crc32c"]), "Integridad archivo incompatible")
            files.append({**pin,"records_count":f["records_count"],"crc32c":f["crc32c"],"integrity_method":f["integrity_method"]})
        exigir(len(files)==m["files_count"]==nfiles and sum(f["records_count"] for f in files)==m["records_count"]==filas and sum(f["size_bytes"] for f in files)==m["bytes_total"]==pr["bytes_total"], "Inventario incompatible")
        inventario.extend(dict(f,product=p) for f in files)
        origenes[p]={"version_id":VERSION,"manifest":pr["manifest"],"manifest_signature":pr["manifest_signature"],"current_registry":current_pin}
        productos[p]={"files":files,"rows":filas,"columns":ncols,"contract_sha256":sha(cb)}
    i=leer(d["inventario_oficial_192.json"])
    exigir(i["version_id"]==VERSION and i["files_count"]==192 and i["records_count"]==110199 and i["provenance"]=="signed_official_manifests", "Inventario externo incompatible")
    exigir(len({f["uri"] for f in inventario})==192 and sorted(i["files"],key=lambda f:f["uri"])==sorted(inventario,key=lambda f:f["uri"]), "Inventario externo distinto")
    return {"status":"LOCAL_DOCUMENTARY_CANDIDATE","version_id":VERSION,"processor_commit":COMMIT,"products":productos,"origenes_candidatos":origenes,"release":refs["release"],"release_signature":refs["release_signature"],"pending_remote_references":{k:refs[k] for k in ("quality_report","publication_claim")},"remote_current_verified":False,"physical_files_verified":False,"kms_identity_verified":False,"execution_authorized":False,"bigquery_write_authorized":False,"publication_authorized":False}

def cargar_paquete(ruta, expected_sha, contratos, current_pin, clave, huella_clave):
    b=Path(ruta).read_bytes()
    exigir(sha(b)==expected_sha,"ZIP incompatible")
    with ZipFile(ruta) as z:
        nombres=z.namelist()
        exigir(len(nombres)==len(set(nombres)) and z.testzip() is None,"ZIP invalido")
        d={n:z.read(n) for n in nombres}
    pins={}
    for line in d["SHA256SUMS.txt"].decode().splitlines():
        h,n=line.split("  ",1)
        exigir(n not in pins and n!="SHA256SUMS.txt" and sha(d[n])==h,"Hash interno incompatible")
        pins[n]=h
    exigir(set(pins)==set(d)-{"SHA256SUMS.txt"},"Inventario ZIP incompleto")
    return validar_documentos(d,contratos,current_pin,clave,huella_clave)

def exigir_autorizacion_operativa(*args,**kwargs):
    raise PermissionError("BigQuery no autorizado")
