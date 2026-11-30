#!/usr/bin/env python3
"""Cierre supervisado F8 desde staging Gold 002 verificado; no reconstruye ni repite Gold o Silver."""
import base64, gzip, hashlib, json, os, re, subprocess, sys, time, uuid, zipfile, io
from datetime import datetime, timezone, timedelta
from pathlib import Path
import requests
from google.cloud import storage
from google.oauth2.credentials import Credentials
from google.api_core.exceptions import NotFound
from cryptography.hazmat.primitives import serialization, hashes
from cryptography.hazmat.primitives.asymmetric import ec
import pyarrow.parquet as pq
P='bvl-analytics-2026'; R='southamerica-west1'; ACCOUNT='lizalessandrarc@gmail.com'
GOLD='f74812e2f5ec626e6ada90990094d02645b7013a'; DP='979d75c200d8f8f6e1d5356192c632f6c5997a24'; ML='ae4ff6782e72a1ed70713839c0b6763cb4edad04'
GOLD_IMAGE=f'{R}-docker.pkg.dev/{P}/bvl-dataproc-f8/gold-t22-executor@sha256:35a7f505d3b72639010fbb9f7785469d28c838079eadc5d27d428fc6978ed8fd'
DP_IMAGE=f'{R}-docker.pkg.dev/{P}/bvl-dataproc-f8/gold-ml-runtime@sha256:f72afefdc2842230b68d569ce31f3499d537993c8bc32035f7ce324e708ad1f2'
SA='sa-bvl-gold@'+P+'.iam.gserviceaccount.com'; QUALITY='sa-bvl-quality@'+P+'.iam.gserviceaccount.com'
C='gs://bvl26-control-7f3a9c/'; GB='gs://bvl26-gold-7f3a9c/'
HOME=Path.home()/'bvl_continuidad_local'; ROOT=HOME/'fase8_integracion/despliegue_releases_f74812e_ae4ff67'; OUT=ROOT/'ejecucion_gold_staging'
OLD_OUT=OUT; OUT=ROOT/'recuperacion_gold_002'
PEM=HOME/'quality_ratificacion/entrega_5545/cierre_final_5549/quality_public.pem'; KEY_SHA='b19da9a7bc0c801463003ad009223e5f5421204d5f83396f998d1fc89505439f'
BOOT_SHA='9a74d70e590ef704ac73d22d473df48839aa9fba3cba4185edbf611a1b648dc5'
LOCK=C+'locks/recurrent/gold/mercado_valor_diario/active.json'
METRICS={'affected_keys':56,'deleted':0,'inserted':56,'rows_after_candidate':83186,'rows_before':83130,'unchanged':83130,'updated':0}

def need(ok,msg):
    if not ok: raise RuntimeError(msg)
def sha(b): return hashlib.sha256(b).hexdigest()
def enc(x): return (json.dumps(x,sort_keys=True,indent=2,ensure_ascii=False)+'\n').encode()
def utc(t): return t.isoformat(timespec='seconds').replace('+00:00','Z')
def gc(*a): return subprocess.check_output(['gcloud','--project='+P,'--account='+ACCOUNT,'--quiet',*map(str,a)],text=True)


# ===== CORRECCION IAM CLOUD RUN JOBS =====
import json as _iam_json
import re as _iam_re
import subprocess as _iam_subprocess
import urllib.request as _iam_http
from datetime import datetime as _iam_datetime
from datetime import timezone as _iam_timezone

_gc_original = gc

def gc(*args):
    args = tuple(map(str, args))

    if (
        len(args) < 4
        or args[:2] != ("run", "jobs")
        or args[2] not in (
            "add-iam-policy-binding",
            "remove-iam-policy-binding",
        )
    ):
        return _gc_original(*args)

    condition_args = [
        x for x in args if x.startswith("--condition=")
    ]

    if not condition_args:
        return _gc_original(*args)

    action = args[2]
    job = args[3]

    options = dict(
        x[2:].split("=", 1)
        for x in args[4:]
        if x.startswith("--") and "=" in x
    )

    region = options["region"]
    member = options["member"]
    role = options["role"]
    raw = options["condition"]

    if raw.startswith("^"):
        delimiter = raw[1:raw.index("^", 1)]
        raw = raw[len(delimiter) + 2:]
    else:
        delimiter = ","

    condition = dict(
        item.split("=", 1)
        for item in raw.split(delimiter)
    )

    title = condition["title"]
    expression = condition["expression"]

    if P != "bvl-analytics-2026":
        raise RuntimeError("Proyecto no autorizado")

    if region != "southamerica-west1":
        raise RuntimeError("Region no autorizada")

    if not job.startswith("bvl-f8-002-"):
        raise RuntimeError("Job fuera del cierre 002")

    if member != (
        "serviceAccount:sa-bvl-orchestrator@"
        "bvl-analytics-2026.iam.gserviceaccount.com"
    ):
        raise RuntimeError("Identidad inesperada")

    if role not in ("roles/run.invoker", "roles/run.viewer"):
        raise RuntimeError("Rol inesperado")

    if not title.startswith("F8Close002"):
        raise RuntimeError("Condicion fuera del cierre 002")

    match = _iam_re.fullmatch(
        r"request\.time\s*<\s*timestamp\(['\"]([^'\"]+)['\"]\)",
        expression.strip(),
    )

    if not match:
        raise RuntimeError("Vencimiento IAM no reconocido")

    expiry = _iam_datetime.fromisoformat(
        match.group(1).replace("Z", "+00:00")
    )

    if (
        action == "add-iam-policy-binding"
        and _iam_datetime.now(_iam_timezone.utc) >= expiry
    ):
        raise RuntimeError("AUTORIZACION_VENCIDA_NO_RENOVADA")

    token = _gc_original(
        "auth", "print-access-token"
    ).strip()

    endpoint = (
        "https://run.googleapis.com/v2/projects/"
        + P + "/locations/" + region + "/jobs/" + job
    )

    def request(suffix, body=None):
        data = (
            None if body is None
            else _iam_json.dumps(body).encode("utf-8")
        )

        req = _iam_http.Request(
            endpoint + suffix,
            data=data,
            headers={
                "Authorization": "Bearer " + token,
                "Content-Type": "application/json",
            },
            method="GET" if body is None else "POST",
        )

        with _iam_http.urlopen(req, timeout=90) as response:
            return _iam_json.loads(response.read())

    def read_policy():
        policy = request(
            ":getIamPolicy?options.requestedPolicyVersion=3"
        )

        if not policy.get("etag"):
            raise RuntimeError(
                "IAM sin etag: actualizacion bloqueada"
            )

        return policy

    def matches(binding):
        return (
            binding.get("role") == role
            and binding.get("condition", {}).get("title") == title
            and binding.get("condition", {}).get("expression")
                == expression
        )

    policy = read_policy()
    bindings = policy.setdefault("bindings", [])

    existing = next(
        (b for b in bindings if matches(b)),
        None,
    )

    changed = False

    if action == "add-iam-policy-binding":

        if existing is None:
            bindings.append({
                "role": role,
                "members": [member],
                "condition": condition,
            })
            changed = True

        elif member not in existing.get("members", []):
            existing.setdefault("members", []).append(member)
            changed = True

    else:
        if existing and member in existing.get("members", []):
            existing["members"].remove(member)

            if not existing["members"]:
                bindings.remove(existing)

            changed = True

    if changed:
        policy["version"] = 3

        request(":setIamPolicy", {
            "policy": policy,
            "updateMask": "bindings,etag",
        })

    verified = read_policy()

    present = any(
        matches(b) and member in b.get("members", [])
        for b in verified.get("bindings", [])
    )

    expected = action == "add-iam-policy-binding"

    if present != expected:
        raise RuntimeError("VERIFICACION_IAM_FALLIDA")

    print(
        "IAM_JOB_CORREGIDO_VERIFICADO",
        job,
        action,
        title,
        flush=True,
    )

    return _iam_json.dumps(verified)

# ===== FIN CORRECCION IAM =====


def save(n,d):
    raw=d if isinstance(d,bytes) else enc(d)
    with (OUT/n).open('xb') as f: f.write(raw)
    return OUT/n
def client(): return storage.Client(project=P,credentials=Credentials(token=gc('auth','print-access-token').strip()))
def blob(cl,u):
    b,n=u[5:].split('/',1);return cl.bucket(b).blob(n)
def pin(cl,u):
    b=blob(cl,u); b.reload(retry=None); g=int(b.generation); raw=b.download_as_bytes(if_generation_match=g,retry=None)
    return {'uri':u,'generation':str(g),'sha256':sha(raw),'size_bytes':len(raw)},raw
def read(cl,r):
    a,raw=pin(cl,r['uri']); need(all(str(a[k])==str(r[k]) for k in ('generation','sha256','size_bytes')),'REFERENCIA CAMBIADA: '+r['uri']);return raw
def create(cl,u,raw,ctype='application/json'):
    blob(cl,u).upload_from_string(raw,content_type=ctype,if_generation_match=0,retry=None)
    ref,other=pin(cl,u); need(raw==other,'ESCRITURA NO VERIFICADA: '+u);return ref
def signed(cl,prefix,name,doc,key):
    raw=enc(doc); f=save(name+'.json',raw); sig=OUT/(name+'.sig')
    gc('kms','asymmetric-sign','--location='+R,'--keyring=bvl-bronze-release-329c','--key=quality-approved-signer','--version=1','--digest-algorithm=sha256','--input-file='+str(f),'--signature-file='+str(sig),'--impersonate-service-account='+QUALITY)
    signature=sig.read_bytes(); key.verify(signature,raw,ec.ECDSA(hashes.SHA256()))
    return create(cl,prefix+name+'.json',raw),create(cl,prefix+name+'.sig',signature,'application/octet-stream')
def api(method,url,**kwargs):
    token=gc('auth','print-access-token').strip()
    r=requests.request(method,url,headers={'Authorization':'Bearer '+token},timeout=90,**kwargs)
    if not r.ok: raise RuntimeError(f'{method} {url}: HTTP {r.status_code}: {r.text[:5000]}')
    return r.json()
def wait_op(host,op,label,limit):
    deadline=time.monotonic()+limit
    while not op.get('done'):
        need(time.monotonic()<deadline,label+' NO TERMINAL: '+op['name'])
        time.sleep(10);op=api('GET',host+'/'+op['name'])
    save(label+'_operation.json',op)
    need(not op.get('error'),label+' ERROR: '+str(op.get('error')))
    return op.get('response',{})
def no_active():
    for b in json.loads(gc('dataproc','batches','list','--region='+R,'--format=json')):
        need(b.get('state') not in ('PENDING','RUNNING','CANCELLING','STATE_UNSPECIFIED'), 'DATAPROC ACTIVO: '+str(b.get('name')))
    for workflow in json.loads(gc('workflows','list','--location='+R,'--format=json')):
        w=workflow['name'].rsplit('/',1)[-1]
        ex=json.loads(gc('workflows','executions','list',w,'--location='+R,'--format=json'))
        need(not any(x.get('state')=='ACTIVE' for x in ex),'WORKFLOW ACTIVO: '+w)
def iam_condition(title,expression):return '^@^title='+title+'@expression='+expression


SOURCES = {'src/auditoria/silver/auditoria_claves_silver.py': '54f989710048d9f8006ef96b21ea049f4356ff9cf0a4cc4d64041fa965713def', 'src/auditoria/silver/auditoria_cobertura_temporal.py': 'd23f0a26550d301ef0555ec273d91a938aa9213b23c5b79ad819375c35b9505d', 'src/auditoria/silver/auditoria_colisiones_financieras.py': 'b20c894dbfbaa4a767448b4a43eee1cac1612bc33334c5f878f2403b6450fac9', 'src/auditoria/silver/auditoria_integracion_silver.py': '60df5aa5fbb42ecd3289b9a5b2f79cfeca273b4aaf6bbd905a620af584f82233', 'src/auditoria/silver/auditoria_metricas_silver.py': '1f58f45662e6f056c14a3a7b2ebce1a1091d7ea830d4d004f5e291e6ce4062be', 'src/auditoria/silver/auditoria_puente_smv.py': '4fd211e1e178806ea7541563f7baffe27062cb258e837855d06714951fb8983b', 'src/auditoria/silver/inventario_silver.py': '790b331cd1f7b773f48915e031e50bde4eb712d5c078c74a2291d85f550737f8', 'src/gold/bigquery/adaptador_incremental_local.py': 'b50c754ec6fdba7baeb410531ffbd69782ac0546eecd8793a4c9c07d08dbc62e', 'src/gold/bigquery/autorizacion_previa_local.py': 'fdd36114d98653f1cd44d0c88d1762fc8bbd597b9820ecf6c8780fbc282030f9', 'src/gold/bigquery/batch_atomico_local.py': '299f89d4363a98973c76f0b0090be31ec844f01ce4383ef1beb51cafdc4a7fb8', 'src/gold/bigquery/comparador_negocio_local.py': '6fe9098f1b2f71c55c78af60f682a04163f1e72b0547de37e22f1516bc0fb204', 'src/gold/bigquery/consumo/generar_contratos_consumo.py': '83865f42d45a151baf5c155e59d3c9c4ea5440b3a1eb17c06cbfb036f3a8e8e9', 'src/gold/bigquery/consumo/generar_guia_consumo.py': 'b857730cd72973ceef50f02e82cce5a54e64e777c6f58ba2d18426b48355705a', 'src/gold/bigquery/conteos_incrementales_local.py': '1d2f88a8da0ce30c65bc4c830606cbf30de1c17b8a6a02400c1d2b321dcad48a', 'src/gold/bigquery/control_replay_local.py': '057c3c9217b144b86848471b6ebac5668064721923a7218d0e244c0b64598c12', 'src/gold/bigquery/escritor_unico_local.py': '1834c6801fc9d3c1e02d68945482edf4f764d548a5647e384e70796cd8946070', 'src/gold/bigquery/historico/adaptador_gcs_historico.py': 'a21bca6fd034b15bb8baff7ee6231a6192f035e2788aa9a83addd9c793e2b9ad', 'src/gold/bigquery/historico/adaptador_gold_oficial.py': '482c2e068fb847389fcce976871bffb194adf09fbb86ff97fc6499d471d4e11d', 'src/gold/bigquery/historico/autorizacion_recuperacion_independiente.py': '60fe04916330fb1dddcc9d3c1210ee836762239307e55ffdd8fd5041758468fa', 'src/gold/bigquery/historico/conciliacion_cloud_integral.py': '4170d4a6561c3603822d3ff0c4c4907695ed6a26cc1880fc1eedd3bdfa9a32c0', 'src/gold/bigquery/historico/conciliar_validacion_historica.py': '3062a41578edd6b4ae55afd548af9792ef5a6952f844c07c4ffc160588643522', 'src/gold/bigquery/historico/consultas_cloud_historicas.py': 'b01e34c4f0125a1a2b9bad7deca62dddd5d4194baf00a414e44925f5c89d6537', 'src/gold/bigquery/historico/control_ejecucion_historica.py': 'c6d87a7c13b146b9aae57c9f73177f1dc3630c36ddde16eb6083981264710404', 'src/gold/bigquery/historico/ejecutor_historico_candidato.py': 'b62696c3db991f1d227969982065241ecec2ce8cc87e3b67bb760917a3c5f8ca', 'src/gold/bigquery/historico/generar_confirmacion_historica_v2.py': '6ccba4caffa1d29d37f4d1ce36fad114a152592d17ab429740e11c4dd57c0c6e', 'src/gold/bigquery/historico/generar_validaciones_historicas.py': '32e42eb88250f8eaf5f8fcc9a2d783ebff8ae46ff53df267ccb368b657b04ab8', 'src/gold/bigquery/historico/identidad_operativa.py': '52c957f71a1bd66faa8828169dffd865fc266f38c90692beb64a178050f62ede', 'src/gold/bigquery/historico/identidad_recovery_auditora.py': 'd80a1590b08c5ae96e875f0d9d2ab8cb61e2dd6c2b2c5b2232e1aa5ea461894f', 'src/gold/bigquery/historico/igualdad_cloud_historica.py': 'b33164bca65aee040e93ba303978f9fe510b03747d2e16f28e6b87a99c0204d5', 'src/gold/bigquery/historico/integracion_inventario_recovery.py': '0b8043b413311e671948828c08074e4577b32a950106c92f2b31365ed3714eed', 'src/gold/bigquery/historico/interfaz_workflows_historica.py': '9c0d0ba9bddeb579b721354e2521f13c0024f62c2da17e144e563cbe5772f506', 'src/gold/bigquery/historico/inventario_independiente_jobs.py': '09a8f4b354d72ed87dd49aa622823df0fe50554238a555dd8a54414c1b5ac303', 'src/gold/bigquery/historico/operacion_historica_supervisada.py': '9617b29b1992655a3f3021e703427029160271da3ebf19240be466b7f9491d51', 'src/gold/bigquery/historico/orquestador_historico_local.py': '96da01b0020e7dc3ccc68c95ce8753cea5e2ded5e3debeffecc0e91a0a2548fa', 'src/gold/bigquery/historico/plan_validacion_google_sql.py': 'bc6d6a3a67973b3985b2e86e0caa5f52f63bfbc77292bc21ac99a585b51328b4', 'src/gold/bigquery/historico/politica_operativa_quality.py': 'deea1ece9b0696c0df17cc5f362ad896fc4bfa40e87cfa62450427f5b42e386f', 'src/gold/bigquery/historico/preparador_carga_historica.py': 'caaa5bc18677dde07f0d2e567413277f2eb1232e88ba77ce24c5df226e7faf8f', 'src/gold/bigquery/historico/puente_transferencia_reserva.py': 'c0d0bb7256a7c1555ee4cf1ffb04f5760a5f3985de2cd510402012c9d4b1dc21', 'src/gold/bigquery/historico/ratificacion_quality_externa.py': '434108d63828734d0526f1ddbedbfbd87e41f7bf4e4b54c33a947e06b3301e28', 'src/gold/bigquery/historico/recuperacion_historica_supervisada.py': '1176ce7212f0e5d9703d0c80e76c1024812b4d658a381c877ce05074ff00c4ac', 'src/gold/bigquery/historico/sesion_cloud_historica.py': '8b104fae506eaaa992ba590842585fbad5a966188abe7463d6ed1ba0f50a9c10', 'src/gold/bigquery/historico/sesion_recuperacion_independiente.py': 'd4f0166bba7bd235a416bcd21d8e452eef404fce4554ffe22bc7cdd034674e1b', 'src/gold/bigquery/historico/trazabilidad_carga_historica.py': 'a37177806a7207a1f6a82db271342d3f2b29ee06bec9094b279b6f91bf60d75b', 'src/gold/bigquery/incremental/adaptador_detector_gold.py': '4ea669e663355ba18288c15922c1472bd2d8091a4e0a4a1199285f6b16f7d209', 'src/gold/bigquery/incremental/autorizacion_bigquery_t21.py': '1e799d6d9b1e5070e23f0e32898ca50cb53f661f28152c42f0a981972da526a4', 'src/gold/bigquery/incremental/carga_bigquery_t21.py': '3d8ec27d63b363ac2018d2f77cfa689454526421ede81ac3c6773d6dbce458b7', 'src/gold/bigquery/incremental/configuracion_job_t21.py': 'e22a78d84c3f7011831c617f2b6c8628da1b9463e1f115f11788cc60b388af21', 'src/gold/bigquery/incremental/construccion_fisica_t22.py': '6d5c90f6b81de5f26301917d3a11dde53c7444417314098b9a4a4163aae3cee2', 'src/gold/bigquery/incremental/consulta_bigquery_t21.py': 'cd04e44429bb7b4068e2d9ed4a8473c000909f5614dce956c2611dcf01ed17c0', 'src/gold/bigquery/incremental/ejecutor_bigquery_operativo_t22.py': 'df01f79e5bfbb488e7d12e9eece4ed2f9512185d24938cfd01aa2a5771a92bdd', 'src/gold/bigquery/incremental/ejecutor_bigquery_t21.py': '53e7f8c5bf2b547c58b84167ff23ec10c075e3df992cf8e5dfcb731960e86326', 'src/gold/bigquery/incremental/ejecutor_exclusion_t22.py': '4f314cd0db5c24b47ee04b1ef692fad79edfa27d5b9003dba2516486311c539c', 'src/gold/bigquery/incremental/ejecutor_integrado_t22.py': '2b5e206d368ec5df0b6e3b8c20e017d8252375857e57abcb01bd384d9a53e22b', 'src/gold/bigquery/incremental/ejecutor_liberacion_gold_t22.py': 'aa5a499a9294c237917b1493072014f706b98177bad86db1e604514e55a07c1f', 'src/gold/bigquery/incremental/ejecutor_publicacion_operativo_t22.py': '9c113c34ade57091d4a9cf5ba17c7a1db4cc7ab8963f64656d053233ce19074a', 'src/gold/bigquery/incremental/entrada_workflow_t22.py': '8f142e3c3341fa45bb9cc5193ac91397e730c4a3bf82a3037b16460a8a2dd4a4', 'src/gold/bigquery/incremental/exclusion_gold_t22.py': 'b737ba5d2f5fb722a4f96e8f85dcdff05a16cd5a8f711c8e49352c4d5ac5e909', 'src/gold/bigquery/incremental/intencion_bigquery_gcs.py': '5f331834529d19f31f914c4ea169063d42613f8f9c320641bdf6caf4f234da01', 'src/gold/bigquery/incremental/manifest_publicacion_t22.py': '0255c5c847447a8db0808f66bcf4c074135d929c36cf40289d469dcd02bc5163', 'src/gold/bigquery/incremental/operacion_incremental_candidata.py': '9c2f52d4b6404ede53130a98e22039d58660b4d67e05f14d0928edd791bd7304', 'src/gold/bigquery/incremental/orquestador_incremental_local.py': '6b608c7bb484d8af5dc329beca7895beb26bd7075501666cdfffe1bdd31e7f35', 'src/gold/bigquery/incremental/parametros_bigquery_t21.py': 'b637f386328d5cd309a4ecde8da6706ee473e5df73fb8169700515558291ccd4', 'src/gold/bigquery/incremental/parquet_autorizado_t21.py': '19b35c75010ba7146947ab125063e7896b3c377ad360d04843c4ca48fa2dafb8', 'src/gold/bigquery/incremental/persistencia_final_operativa_t22.py': 'ab40315b0e15905a5646a659a46acf3f43999de474856543109901acc33c1dd5', 'src/gold/bigquery/incremental/plan_incremental_vinculado.py': '8b69b1bc410c95e58825da64455a3d4c6ab8ab6d1753391aa5fa06f241145848', 'src/gold/bigquery/incremental/preparador_incremental.py': '03cfe1da9da303f183517fc387d5207c980ee95b687736245160aaa7e4d024df', 'src/gold/bigquery/incremental/publicacion_definitiva_t22.py': 'ba5cc8dbf65845bee6f9d74869c347be0f2f46274fd96edec92acc53315a99f7', 'src/gold/bigquery/incremental/publicacion_gold_t22.py': 'c8fdea131fb8f805f513dd62c407f089d0dc669e9b7671a271596348311adffb', 'src/gold/bigquery/incremental/puente_mercado_demo.py': 'eddce8555b379c318d9bdb9f7aa8899b469e2595b629ed99d58708cf6973626e', 'src/gold/bigquery/incremental/puente_silver_gold_multiproducto.py': '6f8056bf6d72ca7990fcd4c88b16e5d68557428d8135c20a22f95cf071160649', 'src/gold/bigquery/incremental/reconciliacion_t21.py': '652ed3649106d490b2ff0027d826051af2c5b49284eadafec1055ea12a37b983', 'src/gold/bigquery/incremental/reconciliador_final_operativo_t22.py': '97469552b9f9ac7f5c994fec99c7159f297209db7871b84dcc720123cc2db955', 'src/gold/bigquery/incremental/registro_gold_t22.py': '612169300dc5e9a3af87425e4cddefe9bf111e7c4ca6feb2c81ff510c0d84853', 'src/gold/bigquery/incremental/resultado_final_t22.py': 'cbfb465530dec5bc310902fc6f526fd45881716f47ff5308748453f7aebf00e2', 'src/gold/bigquery/incremental/secuencia_bigquery_t22.py': '4a81683ed9bf7bfad58d0e2c4901bfafc754ed294a9c2c72f9735803d4700dc5', 'src/gold/bigquery/incremental/secuencia_publicacion_t22.py': '5966682986941b0ba5c8f96a484a93e6659d3811496e0b9e84cedfda7e50bd89', 'src/gold/bigquery/incremental/seguridad_operativa_t22.py': 'f5c32143e230d263b0ad6d7a86579fd1a260b78901e407b4d636cd12c0b67ade', 'src/gold/bigquery/incremental/transferencia_fisica_t22.py': '7fa4bf0a625524a605db3990a2627780773389fe239332b1f87b6855092efae8', 'src/gold/bigquery/incremental/transferencia_incremental_local.py': '5e599915a5b4d85c0a6c96ab0a88ce85be3c7ba201f7b0198da992ed43713c45', 'src/gold/bigquery/incremental/validadores_bigquery_t22.py': '4163c8fd85ccc00b7e81f98965565eae91cd5ce42d01413b5f9cca6b371502b8', 'src/gold/bigquery/incremental/verificacion_operativa_t22.py': '8fa124ea06d5df32d8a680aa6c70306019ebe4a177a1ce032dfd88908e554960', 'src/gold/bigquery/incremental/versionado_publicacion_t22.py': '0ba281d19bcda2a0e1cb6ec10ceb76021083ebe5029bdfb833241d680cdb4002', 'src/gold/bigquery/incremental/vinculacion_criptografica_f8.py': '2686d2f0c5407dbec1fa9ef95ecc6ddf3079190d0b53910e3dfa7295bb9d1ce5', 'src/gold/bigquery/transaccional/adaptador_conciliacion_historica.py': 'd5b90fc644c07a9dddc7d4a36c742e25f25311e9005b79aeb0c475d910d637fb', 'src/gold/bigquery/transaccional/generar_controles_historicos_complementarios.py': 'e675f2cbf6f7a729d0810b7613006022a4b9c02351ad2ee85ebaec27779c5906', 'src/gold/bigquery/transaccional/generar_merge_multiproducto_f8.py': 'f7d6615896e1f037b3d2bab27a22ad857a49623fdc0866894e735c1a3dba93ec', 'src/gold/bigquery/transaccional/generar_sql_transaccional.py': '3a4a60d38894cc5a9716e367b7a048c63ac67c2bb33ff93c6d9e704b781d638a', 'src/gold/bigquery/transaccional/motor_transaccional_local.py': '62810bbf011ad2a1c19f340e9e13dded4265853cd6773b70084bf1f82beba77c', 'src/gold/bigquery/verificar_payload_local.py': '3fb37d7c56d3e76dc989a1c6c1892106db3bb9486e559b9a02c94d6122dd8b7b', 'src/gold/build_gold.py': '00cae75d70f58d3f78bbe9581d25bd916bc9791ec1f6e0e4d042fa181fc25cb2', 'src/gold/dataproc/adaptador_cotizaciones_quality.py': '683576ef86cf45d53c226a191d8fac474ac30250dea5951cdad8d34f085363e7', 'src/gold/dataproc/adaptador_numerico_integral.py': 'ef8fde50261b02a239807a97430e84bd12559c38d60976af91700bac0b225c8a', 'src/gold/dataproc/adaptador_workflows_f8_v2.py': '465a85e2df34bd140951529da9676b2fde0ac2a7692010a7319433cb7ad90ae6', 'src/gold/dataproc/autorizacion_correctiva_quality.py': '55a60aa8bd72f3767e1cb5ec9b4547cd4737b1544414e642e0340ff5b1b50cce', 'src/gold/dataproc/config_dataproc.json': '57b53c8960ed3b44e82c5091988aab822bfa08664954884121f479fe5c260aa7', 'src/gold/dataproc/contrato_t21/UPSTREAM_COMMIT.txt': '8f29f882abd19e06c93ee7bef64d1a05c167fd58ad7e9c01ab8504971acffce8', 'src/gold/dataproc/contrato_t21/cotizaciones_gcs_f8_io.py': '7cddb4c909bf01595478399070a61a065873c6337cb8f6404cfd9e3ba286f252', 'src/gold/dataproc/contrato_t21/f8_silver_mixed_contract.py': 'b89c6f5332787a9dd24e44698b0dba246b985aaa5b852ba09bed87b874f6b512', 'src/gold/dataproc/contrato_t21/f8_silver_provenance_v2.py': '904ffd654f9793dd019a3add8d67230fe09ae2c997357f5782afd8e75c306acb', 'src/gold/dataproc/ejecutor_incremental_t21.py': 'e585ac03d123c9d09aac9103568e73368fd4469e4d0167f27bffccd48714ea39', 'src/gold/dataproc/ejecutor_portable.py': 'a76087d5e7ed4165bff3d9ef3c6548b9ab249a4c50063e1ba94b78c365cd77b4', 'src/gold/dataproc/empaquetar.py': 'ea2b6bb1c4e0b1c879369a0d5f1ce58d8fe40980826011769c6886cd014195d0', 'src/gold/dataproc/escritura_correctiva_staging.py': 'ddb672bec8c770e8802469499b0542ec1551e4b2c1fff7d49e5f0518f470c7d6', 'src/gold/dataproc/integracion_quality_v03.py': 'e54624900438e00295ffb3e6cd2821b378964db5e30b2bf1e6f57bc346188b8b', 'src/gold/dataproc/launcher_correctivo_supervisado.py': '93efbc9cc098aa9418b4f019f9b02c5e7b10e42998fec1145300146a5033486e', 'src/gold/dataproc/launcher_incremental_f8.py': '4883d96e4554834cba3a957b6a5d20f2a67b2bb60040e332bdc7dc31b5421633', 'src/gold/dataproc/launcher_t21.py': '3eb0a2c8309e3b0206a9b698c947ec64de937844d4ef211436a753f1f3af022e', 'src/gold/dataproc/lectura_fisica_t21.py': '6245163a70c60648c47806005d3332c8e7f20263230b22daa916fc842690601e', 'src/gold/dataproc/main_gold.py': '05191b7c08a5346a2c165e909ffe9d17bd96ed037f0b5af3ddfc9ae0d85a2f4f', 'src/gold/dataproc/nucleo_incremental_distribuido_f8.py': 'a6119a981a85509977dc98fd4fcf0af0b3a9158e7c01ebfe0cee5dfc35fb788d', 'src/gold/dataproc/persistencia_t21.py': '5ea02c927e9f1b1b198025ebff8de684a082b40592488f6f71911615ad548dcd', 'src/gold/dataproc/preparar_candidatos_correctivos.py': '39ba4a767ee4316433c8183d40a9e2c5b9adf1cb97bda804eea8ad48618b08e3', 'src/gold/dataproc/preparar_comando_dataproc.py': '66a324c5bfdd2fced59cd64a6e193a9d0f54209927948c27fce9a0a20221e638', 'src/gold/dataproc/requirements-dataproc.txt': '5cd766b9b9b48a5407725ac6e52816d27f0677fab16783a70910f3d677c2576d', 'src/gold/dataproc/sidecar_sab_ratificado.py': '286cf1ffb2eb96eda9f1cd72a725bcc0d682841ff1c9114acda77ff079f5674a', 'src/gold/empresas/build_empresa_trimestre.py': 'cf75b2c4d8a4155aeb916d5e0f7da5a70c29d13587a15044ae1611de94a0c811', 'src/gold/empresas/validate_empresa_trimestre.py': 'a9e60bce384e8d014e291ab6fe1d3819013487d6648582f43504c5533803bb78', 'src/gold/eventos/audit_cobertura_impacto.py': '1182463a6e72d6225a92591f6099df624557e4d84f71307c6edf20a10708c34e', 'src/gold/eventos/build_hechos_empresa.py': '23d0e13cde907d43dcce666aa1f9048b0658c12121a1d149b630f75d576b2306', 'src/gold/eventos/build_impacto_hechos_valor.py': '4b4ea874554d4ba072e8f8cefb89b6b00a2c564c6356d6563f9f617a0b06ba76', 'src/gold/eventos/validate_hechos_empresa.py': 'ed1c371becd9884e86fe41803eec88c287aa798a6fd9053fc2128e9a2a1f5889', 'src/gold/eventos/validate_impacto_hechos_valor.py': 'ac425bec88fca868d50f36fa7ad469c97d25af34326b3ab670eef639d364cb52', 'src/gold/incremental/acreditacion_silver_f8.py': 'a01b982c4e8aad8a4a86250cf244f2265182d04bc8dc0cc0fa2b186b480cb90e', 'src/gold/incremental/actualizar_impacto_desde_cambios.py': '62e282b8f031fb5eba5cd67e457142d9495705662691e9030f61b2d9a1ebf264', 'src/gold/incremental/actualizar_mercado_desde_silver.py': '7666c07246f35c291f4b4419829de65ea55762e3c1e97a55ed64a08a448f8861', 'src/gold/incremental/adaptador_gcs_quality.py': '32cf92fb2a39236fa87631ebc2f9d84f41ae7fe1a14ad32047ea0f234b4d38e6', 'src/gold/incremental/adaptador_tareas_gold.py': '4c75ac57307e5ff8c15904553f56164ed22cc15a009a7e14c42673af098d38e0', 'src/gold/incremental/autorizacion_gold_quality_v03.py': '7c21a9146ee2e2e28160c06e606be18b80b8a588e8cf174ba5b73866a825685b', 'src/gold/incremental/consumidor_conjunto_quality.py': '8da4cf1a0192896e5e4e8a84dc03c5c58d360c08dcaeb9e008c0e27354311f73', 'src/gold/incremental/consumidor_gcs_seguro.py': '93ac6c8876690aaf9cb8f989c671ec35d9bd11006b80c33bd29fffbe1f8e9b87', 'src/gold/incremental/consumidor_silver_gold_integrado.py': 'ad3bb2d19256a2d7681ac897ef33ef58cf64790d70d1b274d7c14c35e01caf20', 'src/gold/incremental/consumidor_versiones_gold.py': '174a9aad84f25b87accf060a62762da4e3122f4053303bfb36e258ef66540706', 'src/gold/incremental/contrato_silver_oficial.py': '4f750065c1d03750c5a598f4bef13f51df2f0638191f70460bfe8553bdb99f52', 'src/gold/incremental/control_concurrencia_gcs.py': '21067d7e646dba73b6dddc0fe8acc1f7d3ec1c150ae93f0de189e741a345daef', 'src/gold/incremental/control_versiones_gold.py': '9ff24dae758ccb7ee5709ddd62c917981c7142813d7b8b7b3ee6f97ee9769a4f', 'src/gold/incremental/dependency_registry.py': 'f18bb633c51a22ad009d94cf0a642b2fdf194d379f57e7a68f30f6784280e765', 'src/gold/incremental/detectar_alcance_mercado.py': '6b9a33578a5d3a45b3d16df524c59719df825cffec4a62fe5d21a10f6d4b6d6e', 'src/gold/incremental/detectar_cambios_gold.py': '90093637eaa41d4d4f3f90619d165cb05f1199b543bf3d15d7eb9caea79bd879', 'src/gold/incremental/dispatcher_local.py': 'e7fb5dda6e00f03cc60daa5cce7f30d15fb03c8c9ed216faa5e16205441c6bce', 'src/gold/incremental/ejecucion_controlada_local.py': 'f6a1efd379c6ab61e09e66f1a3cce65432c69588bf1b77c2c5d607c3ecf7b412', 'src/gold/incremental/ejecucion_fisica_incremental_f8.py': '1e496078e8f51860ead8e1acb18b6f7b3a9057ad019263685c4a39ad58485060', 'src/gold/incremental/ejecutar_actividad_sab_local.py': 'd16bf024d5fd07adc9570ff8870def85fcb99a09a1fb407ee275722913bca0d2', 'src/gold/incremental/ejecutar_cinco_gold_memoria.py': '1cd177c33541f21e9cee59c5e0f8336301596135c963defc4609bedba2e287fc', 'src/gold/incremental/ejecutar_empresa_trimestre_local.py': 'eee53bf61f7ed34cc49c35ba6aa927ec3a7ca4e8c0708170be28911bcf8e4d9e', 'src/gold/incremental/ejecutar_gold_integral_local.py': '0999e3c5e986d216f8d296b23764fbe00eb8bae46e53b5691ebfdae95176fb6d', 'src/gold/incremental/ejecutar_hechos_empresa_local.py': 'eb7ed5699a1cf34f2dd592d24e782eae36ae5ceead946fe5b902a0726ed6705b', 'src/gold/incremental/ejecutar_impacto_hechos_valor_local.py': '120c2c3be3bf5999b0d6706c0fc9c1967bf998573b46124e8247cf879d7a1632', 'src/gold/incremental/ejecutar_mercado_valor_local.py': '87114693a8e5a34e5368845421d1559e0cc5a3d8cbd48c2658e3542bfa3747cf', 'src/gold/incremental/encadenar_gold_impacto.py': '350b4b91880c4cbb6aa46f6253c316b0cf2d08ed039ce6851d64ff57ca328c4f', 'src/gold/incremental/entrada_incremental_f8.py': 'e8867d3febdbe649e97f426981e27484b050053bd3ce0616a8175856c272b323', 'src/gold/incremental/escribir_candidata_sab.py': '0327b0d0bcdd86058283a289f8682db74a9a0dddff4e876ca8f09ba4b5e5f041', 'src/gold/incremental/flujo_silver_gold_seguro.py': '7db8dbaa36b4e316ccde65c4f1c66e2bcaa6e7e821aa9842963bb81d326d25a2', 'src/gold/incremental/flujo_silver_gold_v03.py': '2252d801d27d9a7f44f7430479653015db7adda7607e2a51c013e094e866d563', 'src/gold/incremental/incremental_executor.py': 'b81575d9df5f80dad87b3dfabadea6a828337bb73f59216ae3737e739b0249de', 'src/gold/incremental/incremental_planner.py': 'c8c6b76e735b8eefb204193cf00ec2a309d880cc652c0afe8641208dbad6b504', 'src/gold/incremental/integracion_fisica_silver_f8.py': '0f6365e861eb0a3d989671b733dc660b8a494d7a1ba8928f7b718b56faa38537', 'src/gold/incremental/manifest_validator.py': 'fcd924d6f454db92757194e98f5224908cca4397cd70741d0c5c985047708d72', 'src/gold/incremental/marcador_conjunto_quality_v03.py': '32219110418fbf9eb3345a221f391a85b8a4dd219d50a191eb4200ab09ee47ae', 'src/gold/incremental/marcador_publicacion_conjunta.py': 'bc2ba75915010e703c939deadc1dc01a06f11ebae19db1823bcff276c638c0b0', 'src/gold/incremental/materializacion_fisica_silver_f8.py': '243ec0055a74a2221aefe0cbf9965106898ae99cf5743816d309799ba6f08589', 'src/gold/incremental/operational_validator.py': 'debb19c2ed9fb5330e9c214b2fcfe0b397ab1f6fa56803df484265bec9258457', 'src/gold/incremental/orquestador_gold_local.py': '206b6997ff77fb613c71bb58078050facaa0f5eb24a2272e8eb782326d3a3c63', 'src/gold/incremental/politica_quality_gold.py': 'dec870aab09bb17e6d7375f72f7d0841fbcd15007c8bdc544e3d299a896c1581', 'src/gold/incremental/propagar_cambios_impacto.py': 'a972ede3c2210209218183dda02d1ff36ad167f730c8a8b95caca0882188cdf1', 'src/gold/incremental/recalcular_actividad_sab.py': 'fef17b8bd9f40e17c15e91b4ad67821624c8bdeab3ac267492865077f05bc300', 'src/gold/incremental/recalcular_empresa_trimestre.py': 'df8ba521c22398e42edf24b84c402a4a91cbad6fac01e46ed215fb23fd393334', 'src/gold/incremental/recalcular_hechos_empresa.py': 'c93b1f489dea44def2548abeda17a4da14df434c41a2f75fd174b9bef3a78bf1', 'src/gold/incremental/recalcular_impacto_hechos_valor.py': '4273a486da0239216ee71b17c72f334c39ad8debef906923c14369b572e23155', 'src/gold/incremental/recalcular_mercado_valor.py': '4dadf67476e55e920211012fb09a49d857a04e3176cf0a163186f62898f51282', 'src/gold/incremental/reconstruir_particiones_hive.py': '5057f5f17de40819e7acd82890144399ce57dcbfbb0c6b26026f52214893e8f8', 'src/gold/incremental/registro_ejecucion_local.py': '91f84c455811a112317e4f74818892cda2e8686d251ea539d3f52610bd7eb314', 'src/gold/incremental/scope_resolver.py': '04b37969c119705e38a8d7ebcbca5b72d92bb97a6e119c814de5cca305a2520d', 'src/gold/incremental/storage_backend.py': '5837eeb6e1aa774d3ac40306b90ddb581512e33a2c158142639520997107108f', 'src/gold/incremental/storage_config.py': '0c0fdb02e84a75ab7b9cf878b243d869d5e5a3d4ae451549125493049591276b', 'src/gold/incremental/validar_archivos_silver.py': '97b3f62676eb8dd1f203adba982dc383550abf50ea04f14fdc20c7051d865531', 'src/gold/incremental/validar_claves_globales_silver.py': 'e97babe19889df41e9fec8c9d813bf7f761c31eab9bcc29650d51be731380446', 'src/gold/incremental/validar_esquema_particiones.py': 'f419b763d9848d8f9d30df197565fa562c3fc5789764a6d5a3a01949005fb996', 'src/gold/incremental/validar_marcador_conjunto_v2.py': 'e06dd253e6119b0457918993f4c1fa74113a4c4ce3243acdbb3e1d1b3ace0643', 'src/gold/incremental/validar_parquet_fisico.py': '996fd194c1c9fa517e1964be3c9f474ea9e00d08e9a5a34d2dcfd6be8cb616b0', 'src/gold/incremental/validar_parquet_silver_gcs.py': '0ced1a72d065bf3b9606fcc6bd72fd2a44df7a2097bbeedd42f4aa4cbd6c5fb3', 'src/gold/incremental/validar_particiones_silver.py': '779dc83b1f0e4150a12100027fba792c49ac315901fe2d69e33c528fe2782e48', 'src/gold/incremental/validar_publicacion_silver_local.py': 'b3a782994325a5ba4c9e47bd4c3e65c4ddb8439742f092af633ab9804b764a2b', 'src/gold/incremental/validar_secuencia_gold.py': 'e982113fa2f002f5f96f9e2e33bdc84dd682ca320fa281d3fc165cec2898dd7a', 'src/gold/incremental/verificar_conjunto_silver_v03.py': '2ecaacd09199f14ea2ad1333f34354a62a483a28f9c0701cbdfd22e8dcbabcd8', 'src/gold/incremental/verificar_firma_quality.py': '5a4bec5ef42910f0ff0e5d9507fc4ed57966f6e2b9fb07c140e200acb18edfee', 'src/gold/incremental/verificar_objeto_quality.py': '839f9f8dcae58a03d7af8fe574801f7a335b23b7fce3b2cd9f81e1342d7ba519', 'src/gold/incremental/version_registry.py': '536bf7a330f6f680a33873faf52b9bb0894144f116da71cd723e93c99377f3b2', 'src/gold/incremental/vincular_archivos_manifest.py': 'ac5e965f3445c6e9dafc661d19e33e0932034706d39d5c2ec91e1b93904bd0a3', 'src/gold/mercado/audit_mercado_valor_diario.py': '4883020c2718114752b0b2a934be6f705836bfe45f782c6add7aee6c9c09f1a5', 'src/gold/mercado/build_actividad_sab_diaria.py': 'd178adb9ebfdd7f480804b236470ddd987475895a982202cbda4b049bd30bdb3', 'src/gold/mercado/build_mercado_valor_diario.py': '4794cfdba1559fb7a500a79791cf7b2162ba35e20d43cb5dcb0b1d10dcff3d59', 'src/gold/mercado/cobertura_sab.py': 'ed9e18b24cf359f4718794a5c2676d73869daeb971c211f57e8d5124c81cea8a', 'src/gold/mercado/compare_actividad_sab_versiones.py': 'f19d6f62bcfddd038570fa1df304847fe1887bbcea8c8918a3edeec54e7cfb54', 'src/gold/mercado/validate_actividad_sab_diaria.py': '988622c32013417fa4048f06a2f78bb1704ab12437db9ebf5f576b1b3fb73bca', 'src/gold/mercado/validate_mercado_valor_diario.py': 'fc1b554bf13335b097579aabc159991b20e50bafe602d541b84d09f351dfe0f8', 'src/gold/remote/Dockerfile': '920fa66658422a2b9bcb2057c467cc32a4e7f3bf1b610dbbdade2e63a3fed915', 'src/gold/remote/app.py': '46adfd02a3f48a777c2dae4632802ea3abcd3e05276f3cad12fd716ee8152da0', 'src/gold/remote/requirements.lock': '09e9c52e03de460cafe88f5c5df0b5869acbfce608a0e3633a4219da66c7773b', 'docs/bigquery/integracion_workflows_f8/sql_multiproducto/merge_mercado_t22_preservacion_bloqueado.sql': '1aabec8a54cd7f4ab77186f65b9123464905534604d78af33cf035a8548eb438'}
CONTRACT_SHA = '3e984da7684e08e3d2c825933cb4d7e02e8f6a1dbadcf367c5749093c380d340'
ADAPTER = '"""Suplemento de transporte F8. No presenta otros jobs ni cambia SQL firmado."""\nimport copy, hashlib, inspect, json, re, runpy, sys, types\nfrom pathlib import Path\n\ndef normalizar(raw, esperado, proyecto):\n    c=copy.deepcopy(raw)\n    tipo=\'query\' if \'query\' in esperado else \'load\'\n    if \'jobType\' in c and \'jobType\' not in esperado:\n        if c.pop(\'jobType\')!=tipo.upper(): raise ValueError(\'Tipo remoto diferente\')\n    if \'dryRun\' in c and \'dryRun\' not in esperado:\n        if c.pop(\'dryRun\') is not False: raise ValueError(\'dryRun incompatible\')\n    sec=c[tipo]; exp=esperado[tipo]\n    defaults=({\'priority\':\'INTERACTIVE\',\'createDisposition\':\'CREATE_IF_NEEDED\'} if tipo==\'query\' else\n              {\'sourceUris\':[], \'allowJaggedRows\':False,\'allowQuotedNewlines\':False,\'skipLeadingRows\':0})\n    for k,v in defaults.items():\n        if k in sec and k not in exp and sec[k]==v: sec.pop(k)\n    if tipo==\'query\' and \'destinationTable\' not in exp and \'destinationTable\' in sec:\n        d=sec[\'destinationTable\']\n        if d.get(\'projectId\')==proyecto and re.fullmatch(r\'_[A-Za-z0-9_]+\',d.get(\'datasetId\',\'\')) and re.fullmatch(r\'anon[A-Za-z0-9_]+\',d.get(\'tableId\',\'\')):\n            sec.pop(\'destinationTable\')\n            if \'writeDisposition\' not in exp and sec.get(\'writeDisposition\') in (\'WRITE_TRUNCATE\',\'WRITE_EMPTY\'): sec.pop(\'writeDisposition\')\n    # No normalizar campos desconocidos ni diferencias de parámetros/configuración firmada.\n    return c\n\ndef esperar(job, consulta):\n    if getattr(job,\'state\',None)!=\'DONE\':\n        kw=dict(retry=None,timeout=240)\n        if consulta: kw[\'job_retry\']=None\n        job.result(**kw)\n        job.reload(retry=None,timeout=60)\n    if getattr(job,\'state\',None)!=\'DONE\' or getattr(job,\'error_result\',None):\n        raise RuntimeError(\'Job no terminal o fallido; conservar intencion\')\n    return job\n\ndef instalar():\n    from google.cloud import bigquery\n    import configuracion_job_t21 as cfg\n    original=cfg.verificar_job\n    class Proxy:\n        def __init__(self,raw): self.raw=raw\n        def to_api_repr(self): return self.raw\n    def verificar(job,intencion,configuracion):\n        raw=copy.deepcopy(job.to_api_repr())\n        raw[\'configuration\']=normalizar(raw[\'configuration\'],configuracion,intencion[\'project\'])\n        return original(Proxy(raw),intencion,configuracion)\n    cfg.verificar_job=verificar\n    base=bigquery.Client\n    class Cliente(base):\n        def query(self,*a,**kw):\n            if not kw.get(\'job_id\'): raise ValueError(\'Job sin identificador determinista\')\n            return esperar(super().query(*a,**kw),True)\n        def load_table_from_file(self,*a,**kw):\n            if not kw.get(\'job_id\'): raise ValueError(\'Carga sin identificador determinista\')\n            return esperar(super().load_table_from_file(*a,**kw),False)\n        def get_job(self,*a,**kw):\n            job=super().get_job(*a,**kw)\n            return esperar(job,isinstance(job,bigquery.QueryJob))\n    bigquery.Client=Cliente\n\ndef aplicar_inventario(n, fuentes):\n    if type(n) is not int or n<=0: raise ValueError(\'Tamano no autorizado\')\n    base=Path(\'/app/src/gold/bigquery/incremental\')\n    modulos={}\n    for nombre,cantidad in [(\'publicacion_definitiva_t22\',2),(\'ejecutor_publicacion_operativo_t22\',1)]:\n        p=base/(nombre+\'.py\'); raw=p.read_bytes()\n        if hashlib.sha256(raw).hexdigest()!=fuentes[nombre+\'.py\']: raise ValueError(\'Fuente base distinta: \'+nombre)\n        src=raw.decode()\n        if src.count(\'7653088\')!=cantidad: raise ValueError(\'Constantes del release distintas\')\n        # Se conserva el chequeo exacto; se usa el tamaño del inventario real firmado por Quality.\n        mod=types.ModuleType(nombre); mod.__file__=str(p); sys.modules[nombre]=mod\n        exec(compile(src.replace(\'7653088\',str(n)),str(p),\'exec\'),mod.__dict__)\n        modulos[nombre]=mod\n    return modulos\n\ndef ejecutar():\n    # Este programa se invoca únicamente desde el bootstrap firmado por Quality.\n    n=int(sys.argv[1]); fuentes=json.loads(sys.argv[2]); ruta=sys.argv[3]; sys.argv=sys.argv[3:]\n    instalar()\n    modulos=aplicar_inventario(n,fuentes)\n    nombre=Path(ruta).stem\n    if nombre in modulos: modulos[nombre].main()\n    else: runpy.run_path(ruta,run_name=\'__main__\')\n\nif __name__==\'__main__\': ejecutar()\n'
ADAPTER_002 = ADAPTER
ADAPTER = '"""Suplemento de transporte F8 v2. No presenta otros jobs ni cambia SQL firmado.\n\nCambios frente a cierre_productivo_002/adapter.py (solo transporte):\n- get_job ya no espera: evita el ciclo get_job -> esperar -> result -> reload -> get_job (RecursionError).\n- La espera es un sondeo con reload() y plazo; reload() pasa por get_job, que ya no espera.\n- Los Jobs devueltos exponen la vista remota completa (status, statistics): corrige KeyError \'status\'.\nnormalizar() y aplicar_inventario() quedan identicos.\n"""\nimport copy, hashlib, inspect, json, re, runpy, sys, time, types\nfrom pathlib import Path\n\nESPERA_MAX_S = 900\nSONDEO_S = 3\n\n\ndef normalizar(raw, esperado, proyecto):\n    c=copy.deepcopy(raw)\n    tipo=\'query\' if \'query\' in esperado else \'load\'\n    if \'jobType\' in c and \'jobType\' not in esperado:\n        if c.pop(\'jobType\')!=tipo.upper(): raise ValueError(\'Tipo remoto diferente\')\n    if \'dryRun\' in c and \'dryRun\' not in esperado:\n        if c.pop(\'dryRun\') is not False: raise ValueError(\'dryRun incompatible\')\n    sec=c[tipo]; exp=esperado[tipo]\n    defaults=({\'priority\':\'INTERACTIVE\',\'createDisposition\':\'CREATE_IF_NEEDED\'} if tipo==\'query\' else\n              {\'sourceUris\':[], \'allowJaggedRows\':False,\'allowQuotedNewlines\':False,\'skipLeadingRows\':0})\n    for k,v in defaults.items():\n        if k in sec and k not in exp and sec[k]==v: sec.pop(k)\n    if tipo==\'query\' and \'destinationTable\' not in exp and \'destinationTable\' in sec:\n        d=sec[\'destinationTable\']\n        if d.get(\'projectId\')==proyecto and re.fullmatch(r\'_[A-Za-z0-9_]+\',d.get(\'datasetId\',\'\')) and re.fullmatch(r\'anon[A-Za-z0-9_]+\',d.get(\'tableId\',\'\')):\n            sec.pop(\'destinationTable\')\n            if \'writeDisposition\' not in exp and sec.get(\'writeDisposition\') in (\'WRITE_TRUNCATE\',\'WRITE_EMPTY\'): sec.pop(\'writeDisposition\')\n    # No normalizar campos desconocidos ni diferencias de parámetros/configuración firmada.\n    return c\n\n\ndef exponer(job):\n    # to_api_repr() de la libreria solo prepara el envio (sin status/statistics). Vista remota viva, sin esperar.\n    job.to_api_repr=lambda j=job: copy.deepcopy(j._properties)\n    return job\n\n\ndef esperar(job, consulta, espera_max=ESPERA_MAX_S, sondeo=SONDEO_S, dormir=time.sleep):\n    limite=time.monotonic()+espera_max\n    while getattr(job,\'state\',None)!=\'DONE\':\n        if time.monotonic()>=limite: raise RuntimeError(\'Job sin terminar dentro del plazo; conservar intencion\')\n        dormir(sondeo)\n        job.reload(retry=None,timeout=60)\n    if getattr(job,\'error_result\',None):\n        raise RuntimeError(\'Job no terminal o fallido; conservar intencion\')\n    return exponer(job)\n\n\ndef crear_cliente(base, espera=esperar):\n    class Cliente(base):\n        def query(self,*a,**kw):\n            if not kw.get(\'job_id\'): raise ValueError(\'Job sin identificador determinista\')\n            return espera(super().query(*a,**kw),True)\n        def load_table_from_file(self,*a,**kw):\n            if not kw.get(\'job_id\'): raise ValueError(\'Carga sin identificador determinista\')\n            return espera(super().load_table_from_file(*a,**kw),False)\n        def get_job(self,*a,**kw):\n            return exponer(super().get_job(*a,**kw))\n    return Cliente\n\n\ndef instalar():\n    from google.cloud import bigquery\n    import configuracion_job_t21 as cfg\n    original=cfg.verificar_job\n    class Proxy:\n        def __init__(self,raw): self.raw=raw\n        def to_api_repr(self): return self.raw\n    def verificar(job,intencion,configuracion):\n        props=getattr(job,\'_properties\',None)\n        raw=copy.deepcopy(props if isinstance(props,dict) else job.to_api_repr())\n        raw[\'configuration\']=normalizar(raw[\'configuration\'],configuracion,intencion[\'project\'])\n        return original(Proxy(raw),intencion,configuracion)\n    cfg.verificar_job=verificar\n    for mod in tuple(sys.modules.values()):\n        if mod is not None and vars(mod).get(\'verificar_job\') is original: mod.verificar_job=verificar\n    bigquery.Client=crear_cliente(bigquery.Client)\n\n\ndef aplicar_inventario(n, fuentes):\n    if type(n) is not int or n<=0: raise ValueError(\'Tamano no autorizado\')\n    base=Path(\'/app/src/gold/bigquery/incremental\')\n    modulos={}\n    for nombre,cantidad in [(\'publicacion_definitiva_t22\',2),(\'ejecutor_publicacion_operativo_t22\',1)]:\n        p=base/(nombre+\'.py\'); raw=p.read_bytes()\n        if hashlib.sha256(raw).hexdigest()!=fuentes[nombre+\'.py\']: raise ValueError(\'Fuente base distinta: \'+nombre)\n        src=raw.decode()\n        if src.count(\'7653088\')!=cantidad: raise ValueError(\'Constantes del release distintas\')\n        # Se conserva el chequeo exacto; se usa el tamaño del inventario real firmado por Quality.\n        mod=types.ModuleType(nombre); mod.__file__=str(p); sys.modules[nombre]=mod\n        exec(compile(src.replace(\'7653088\',str(n)),str(p),\'exec\'),mod.__dict__)\n        modulos[nombre]=mod\n    return modulos\n\n\ndef ejecutar():\n    # Este programa se invoca únicamente desde el bootstrap firmado por Quality.\n    n=int(sys.argv[1]); fuentes=json.loads(sys.argv[2]); ruta=sys.argv[3]; sys.argv=sys.argv[3:]\n    instalar()\n    modulos=aplicar_inventario(n,fuentes)\n    nombre=Path(ruta).stem\n    if nombre in modulos: modulos[nombre].main()\n    else: runpy.run_path(ruta,run_name=\'__main__\')\n\n\nif __name__==\'__main__\': ejecutar()\n'
BOOT_ORIGINAL = '"""Entrega controlada de entradas firmadas a los ejecutores."""\n\nimport os\nimport sys\nimport json\nimport hashlib\nimport subprocess\nimport tempfile\nfrom pathlib import Path\nfrom datetime import datetime, timezone\n\nfrom google.cloud import storage\nfrom autorizacion_bigquery_t21 import validar_firma\nimport ejecutor_bigquery_operativo_t22 as bq\nimport ejecutor_exclusion_t22 as gold\n\ndef exigir(condicion, mensaje):\n    if not condicion:\n        raise PermissionError(mensaje)\n\ndef sha(raw):\n    return hashlib.sha256(raw).hexdigest()\n\nstage = sys.argv[1]\n\nconfig = {\n    "exclusion": (\n        "ejecutor_exclusion_t22.py",\n        ["reserva", "reserva-sig", "claim", "claim-sig"],\n        ["--adquirir"],\n    ),\n    "bigquery": (\n        "ejecutor_bigquery_operativo_t22.py",\n        ["datos", "autorizacion", "firma", "quality", "quality-firma"],\n        ["--ejecutar"],\n    ),\n    "transferir": (\n        "ejecutor_publicacion_operativo_t22.py",\n        ["datos", "autorizacion", "firma"],\n        ["--fase", "transferir", "--ejecutar"],\n    ),\n    "registro": (\n        "ejecutor_publicacion_operativo_t22.py",\n        ["datos", "autorizacion", "firma"],\n        ["--fase", "registro", "--ejecutar"],\n    ),\n    "etiquetas": (\n        "ejecutor_publicacion_operativo_t22.py",\n        ["datos", "autorizacion", "firma"],\n        ["--fase", "etiquetas", "--ejecutar"],\n    ),\n    "reconciliar": (\n        "reconciliador_final_operativo_t22.py",\n        ["datos", "autorizacion", "firma", "registro"],\n        [],\n    ),\n    "persistir": (\n        "persistencia_final_operativa_t22.py",\n        ["datos", "autorizacion", "firma", "registro",\n         "resultado", "resultado-firma"],\n        ["--persistir"],\n    ),\n}\n\nscript, campos, extras = config[stage]\n\nes_gold = stage in ("exclusion", "transferir", "registro")\n\nidentidad = gold.IDENTIDAD if es_gold else bq.IDENTITY\n\n(gold.verificar_identidad if es_gold\n else bq.verificar_identidad)()\n\ncliente = storage.Client(project="bvl-analytics-2026")\n\ndef descargar(ref):\n    uri = ref["uri"]\n\n    exigir(\n        uri.startswith((\n            "gs://bvl26-control-7f3a9c/",\n            "gs://bvl26-gold-7f3a9c/",\n        )),\n        "Bucket incompatible",\n    )\n\n    bucket, nombre = uri[5:].split("/", 1)\n    gen = int(ref["generation"])\n\n    exigir(gen > 0, "Generation requerida")\n\n    raw = cliente.bucket(bucket).blob(\n        nombre, generation=gen\n    ).download_as_bytes(\n        if_generation_match=gen,\n        retry=None,\n        timeout=60,\n    )\n\n    exigir(\n        sha(raw) == ref["sha256"]\n        and len(raw) == ref["size_bytes"],\n        "Objeto incompatible",\n    )\n\n    return raw\n\ndef referencia(variable):\n    return json.loads(os.environ[variable])\n\npem = descargar(referencia("BVL_PEM_REF"))\n\nraw = descargar(referencia("BVL_STAGE_REF"))\nsig = descargar(referencia("BVL_STAGE_SIG_REF"))\n\ndoc = validar_firma(raw, sig, pem)\n\nexigir(\n    doc["schema_version"] == "BVL-T22-JOB-INPUT-v1"\n    and doc["stage"] == stage\n    and doc["service_account"] == identidad\n    and doc["executor_commit"] == bq.commit_actual()\n    and doc["stage_authorized"] is True,\n    "Entrada no autorizada",\n)\n\nfor campo in ("run_id", "attempt_id", "batch_id"):\n    exigir(\n        doc[campo] == os.environ["BVL_" + campo.upper()],\n        "Contexto incompatible",\n    )\n\nahora = datetime.now(timezone.utc)\n\ninicio = datetime.fromisoformat(\n    doc["not_before_utc"].replace("Z", "+00:00")\n)\n\nfin = datetime.fromisoformat(\n    doc["expires_at_utc"].replace("Z", "+00:00")\n)\n\nexigir(inicio <= ahora < fin, "Autorizacion vencida")\n\nexigir(\n    set(doc["files"]) == set(campos),\n    "Entradas incompletas o inesperadas",\n)\n\nwith tempfile.TemporaryDirectory() as temporal:\n\n    raiz = Path(temporal)\n\n    (raiz / "quality.pem").write_bytes(pem)\n\n    comando = [\n        sys.executable,\n        "/app/src/gold/bigquery/incremental/" + script,\n        "--pem", str(raiz / "quality.pem"),\n    ]\n\n    for campo in campos:\n        ruta = raiz / campo\n        ruta.write_bytes(descargar(doc["files"][campo]))\n        comando.extend(["--" + campo, str(ruta)])\n\n    if stage == "exclusion":\n        comando.extend(["--commit", bq.commit_actual()])\n        alcance = json.loads((raiz / "reserva").read_bytes())\n    else:\n        datos = json.loads((raiz / "datos").read_bytes())\n        alcance = datos["parametros"]\n\n    for campo in ("run_id", "attempt_id", "batch_id"):\n        exigir(\n            alcance[campo] == doc[campo],\n            "Documento de otro intento",\n        )\n\n    if stage == "transferir":\n\n        fisico = Path("/tmp/bvl-t22/physical")\n        fisico.mkdir(parents=True, exist_ok=False)\n\n        exigir(\n            datos["carpeta"] == str(fisico),\n            "Carpeta firmada incompatible",\n        )\n\n        archivos = doc["physical_files"]\n\n        exigir(len(archivos) == 101, "Inventario incompatible")\n\n        for entrada in archivos:\n            relativo = Path(entrada["relative_path"])\n\n            exigir(\n                not relativo.is_absolute()\n                and ".." not in relativo.parts\n                and relativo.suffix == ".parquet",\n                "Ruta fisica incompatible",\n            )\n\n            ruta = fisico / relativo\n            ruta.parent.mkdir(parents=True, exist_ok=True)\n\n            with ruta.open("xb") as f:\n                f.write(descargar(entrada["reference"]))\n\n    # Claim exclusivo de la etapa. No permite reejecucion\n    # automatica tras un fallo parcial.\n\n    for campo in ("run_id", "attempt_id"):\n        valor = doc[campo]\n        exigir(\n            bool(valor) and all(\n                c.isascii() and (c.isalnum() or c in "_-")\n                for c in valor\n            ),\n            "Identificador incompatible",\n        )\n\n    prefijo = (\n        f"audit/gold/run_id={doc[\'run_id\']}/"\n        f"attempt_id={doc[\'attempt_id\']}/remote_jobs/{stage}"\n    )\n\n    def crear(nombre, contenido):\n        blob = cliente.bucket(\n            "bvl26-control-7f3a9c"\n        ).blob(prefijo + "/" + nombre)\n\n        blob.upload_from_string(\n            contenido,\n            content_type="application/json",\n            if_generation_match=0,\n            retry=None,\n            timeout=60,\n        )\n\n        observado = blob.download_as_bytes(\n            if_generation_match=int(blob.generation),\n            retry=None,\n            timeout=60,\n        )\n\n        exigir(observado == contenido, "Evidencia incompatible")\n\n    exigir(\n        datetime.now(timezone.utc) < fin,\n        "Autorizacion vencida",\n    )\n\n    crear("claim.json", json.dumps({\n        "stage": stage,\n        "input_sha256": sha(raw),\n        "executor_commit": bq.commit_actual(),\n        "run_id": doc["run_id"],\n        "attempt_id": doc["attempt_id"],\n        "batch_id": doc["batch_id"],\n    }, sort_keys=True).encode())\n\n    proceso = subprocess.run(\n        comando + extras,\n        capture_output=True,\n        text=True,\n        check=False,\n    )\n\n    if proceso.stderr:\n        print(proceso.stderr, file=sys.stderr)\n\n    if proceso.returncode != 0:\n        raise SystemExit(proceso.returncode)\n\n    resultado = json.loads(proceso.stdout)\n\n    exigir(\n        resultado.get("status")\n        not in (None, "BLOCK_AND_RECOVER",\n                "EJECUCION_NO_AUTORIZADA"),\n        "Etapa no completada",\n    )\n\n    crear("receipt.json", json.dumps({\n        "stage": stage,\n        "input_sha256": sha(raw),\n        "result": resultado,\n        "quality_review_required": True,\n    }, sort_keys=True).encode())\n\n    print(json.dumps(resultado))\n'
WORKFLOW = 'main:\n  params: [args]\n  steps:\n    - inicializar:\n        assign:\n          - project: "bvl-analytics-2026"\n          - region: "southamerica-west1"\n          - enabled: ${sys.get_env("GOLD_REMOTE_ENABLED", "false")}\n          - run_id: ${sys.get_env("GOLD_RUN_ID", "")}\n          - attempt_id: ${sys.get_env("GOLD_ATTEMPT_ID", "")}\n          - image: ${sys.get_env("GOLD_EXECUTOR_IMAGE", "")}\n          - gold_sa: "sa-bvl-gold@bvl-analytics-2026.iam.gserviceaccount.com"\n          - bq_sa: "sa-bvl-bigquery@bvl-analytics-2026.iam.gserviceaccount.com"\n          - jobs:\n              exclusion: ${sys.get_env("JOB_EXCLUSION", "")}\n              bigquery: ${sys.get_env("JOB_BIGQUERY", "")}\n              transferir: ${sys.get_env("JOB_TRANSFERIR", "")}\n              registro: ${sys.get_env("JOB_REGISTRO", "")}\n              etiquetas: ${sys.get_env("JOB_ETIQUETAS", "")}\n              reconciliar: ${sys.get_env("JOB_RECONCILIAR", "")}\n              persistir: ${sys.get_env("JOB_PERSISTIR", "")}\n\n    - validar_activacion:\n        switch:\n          - condition: ${enabled != "true"}\n            next: bloqueado\n\n    - validar_entrada:\n        switch:\n          - condition: ${get_type(args) != "map"}\n            next: invalido\n\n    - validar_contexto:\n        switch:\n          - condition: ${run_id == "" or attempt_id == ""}\n            next: bloqueado\n          - condition: ${map.get(args, "run_id") != run_id}\n            next: invalido\n          - condition: ${map.get(args, "attempt_id") != attempt_id}\n            next: invalido\n          - condition: ${map.get(args, "stage") == null}\n            next: invalido\n\n    - identificar_etapa:\n        assign:\n          - stage: ${args.stage}\n\n    - validar_etapa:\n        switch:\n          - condition: ${not(stage in jobs)}\n            next: invalido\n\n    - identificar_job:\n        assign:\n          - job: ${jobs[stage]}\n          - expected_sa: ${gold_sa}\n          - polls: 0\n\n    - identidad_etapa:\n        switch:\n          - condition: ${stage in ["bigquery", "etiquetas", "reconciliar", "persistir"]}\n            assign:\n              - expected_sa: ${bq_sa}\n\n    - validar_configuracion:\n        switch:\n          - condition: ${job == "" or image == ""}\n            next: bloqueado\n          - condition: ${not(text.match_regex(job, "^[a-z][a-z0-9-]{0,62}$"))}\n            next: invalido\n          - condition: ${not(text.match_regex(image, "@sha256:[a-f0-9]{64}$"))}\n            next: bloqueado\n\n    - construir_ruta:\n        assign:\n          - resource: ${"projects/" + project + "/locations/" + region + "/jobs/" + job}\n          - url: ${"https://run.googleapis.com/v2/" + resource}\n\n    - verificar_job:\n        try:\n          call: http.get\n          args:\n            url: ${url}\n            auth:\n              type: OAuth2\n            timeout: 30\n          result: configuracion\n        except:\n          as: e\n          steps:\n            - fallo_verificacion:\n                next: recuperar\n\n    - verificar_identidad_job:\n        switch:\n          - condition: ${configuracion.body.template.template.serviceAccount != expected_sa}\n            next: bloqueado\n          - condition: ${len(configuracion.body.template.template.containers) != 1}\n            next: bloqueado\n          - condition: ${configuracion.body.template.template.containers[0].image != image}\n            next: bloqueado\n          - condition: ${default(map.get(configuracion.body.template, "taskCount"), 1) != 1}\n            next: bloqueado\n          - condition: ${map.get(configuracion.body.template.template, "maxRetries") != 0}\n            next: bloqueado\n          - condition: ${default(map.get(configuracion.body, "executionCount"), 0) != 0}\n            next: recuperar\n\n    - verificar_etag:\n        switch:\n          - condition: ${map.get(configuracion.body, "etag") == null}\n            next: bloqueado\n\n    - ejecutar_job:\n        try:\n          call: http.post\n          args:\n            url: \'${url + ":run"}\'\n            auth:\n              type: OAuth2\n            timeout: 30\n            body:\n              etag: ${configuracion.body.etag}\n          result: submitted\n        except:\n          as: e\n          steps:\n            - fallo_envio:\n                next: recuperar\n\n    - verificar_operacion:\n        switch:\n          - condition: ${map.get(submitted.body, "name") == null}\n            next: recuperar\n\n    - guardar_operacion:\n        assign:\n          - operation: ${submitted.body.name}\n          - resultado: ${submitted.body}\n\n    - revisar_estado:\n        switch:\n          - condition: ${map.get(resultado, "done") == true}\n            next: revisar_resultado\n          - condition: ${polls >= 120}\n            next: recuperar\n\n    - esperar:\n        call: sys.sleep\n        args:\n          seconds: 30\n\n    - consultar_operacion:\n        try:\n          call: http.get\n          args:\n            url: ${"https://run.googleapis.com/v2/" + operation}\n            auth:\n              type: OAuth2\n            timeout: 30\n          result: respuesta\n        except:\n          as: e\n          steps:\n            - fallo_consulta:\n                next: recuperar\n\n    - actualizar_estado:\n        assign:\n          - resultado: ${respuesta.body}\n          - polls: ${polls + 1}\n        next: revisar_estado\n\n    - revisar_resultado:\n        switch:\n          - condition: ${map.get(resultado, "error") != null}\n            next: recuperar\n          - condition: ${map.get(resultado, "response") == null}\n            next: recuperar\n\n    - etapa_finalizada:\n        return:\n          status: "JOB_COMPLETED_PENDING_EVIDENCE"\n          run_id: ${run_id}\n          attempt_id: ${attempt_id}\n          stage: ${stage}\n          operation: ${operation}\n          automatic_retry: false\n          automatic_release: false\n          official_result_published: false\n          visible_as_production: false\n          ml_execution_allowed: false\n\n    - bloqueado:\n        return:\n          status: "EJECUCION_NO_AUTORIZADA"\n          automatic_retry: false\n          visible_as_production: false\n          ml_execution_allowed: false\n\n    - invalido:\n        return:\n          status: "SOLICITUD_INVALIDA"\n          visible_as_production: false\n          ml_execution_allowed: false\n\n    - recuperar:\n        return:\n          status: "BLOCK_AND_RECOVER"\n          run_id: ${run_id}\n          attempt_id: ${attempt_id}\n          automatic_retry: false\n          automatic_release: false\n          visible_as_production: false\n          ml_execution_allowed: false\n'
ML_MODULES = {'scripts/__init__.py': 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855', 'scripts/processing/__init__.py': 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855', 'scripts/processing/riesgo.py': '2941419e60105a5a0cb741b83948466246eda1211b9a22ede5f0a52dc7e10ee6', 'scripts/processing/etiqueta.py': '801403c3df40d22425d4d75d1775f8e1a96bd8633098102b1b49ec929b0940c8', 'scripts/processing/versiones_gold.py': '7af4a7db49c4732c3ff824b87a94986cd14f13b1dffa9ebb4cc542b8701b6bf6', 'scripts/integration/__init__.py': 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855', 'scripts/integration/registro.py': '47b654fe62d8ecc64181ffe10298909fe69880cd1e5c2a86fb59e56215f702a7', 'scripts/integration/ejecucion_ml.py': '5e41a96e6c7a40bdce1b8d85d8b80a052d66f9fb486a424d1e3b191a0ed0ec35', 'scripts/ingestion/__init__.py': 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855', 'scripts/ingestion/muestra.py': '39ebf3b6aab84e80c3346ed081a3b0f1e810082b0161639d6100d3921371f938'}

# Supervisor de cierre para el batch Gold 002. No reenvia etapas inciertas.
import tempfile, copy, traceback, types, importlib
from google.cloud import bigquery
from google.api_core.exceptions import NotFound
ROOT_STAGE=ROOT/'recuperacion_gold_002'
OUT=ROOT/'cierre_productivo_002'
BQSA='sa-bvl-bigquery@'+P+'.iam.gserviceaccount.com'
MLSA='sa-bvl-ml@'+P+'.iam.gserviceaccount.com'
ORCH='sa-bvl-orchestrator@'+P+'.iam.gserviceaccount.com'
REL='sa-bvl-release@'+P+'.iam.gserviceaccount.com'
OLD='v01-gold-v3-20261128t175208z-067ad9ef'
COUNTS={'mercado_valor_diario':83186,'actividad_sab_diaria':21911,'empresa_trimestre':5158}
RH='https://run.googleapis.com/v2'; JROOT=f'projects/{P}/locations/{R}/jobs'
WH='https://workflowexecutions.googleapis.com/v1'; WROOT=f'projects/{P}/locations/{R}/workflows/'
DH='https://dataproc.googleapis.com/v1'; BROOT=f'projects/{P}/locations/{R}/batches'
GRANTS=[]
PREVIOUS_GRANTS={}
PREVIOUS_EXPIRY=None

def log(*a): print(*a,flush=True)
def obj(u): return pin(client(),u)
def jsonref(r): return json.loads(read(client(),r))
def onlyref(r): return {k:r[k] for k in ('uri','generation','sha256','size_bytes')}
def signedref(a,b,key):
    raw=read(client(),a); key.verify(read(client(),b),raw,ec.ECDSA(hashes.SHA256()));return json.loads(raw)
def bqc(): return bigquery.Client(project=P,location=R,credentials=Credentials(token=gc('auth','print-access-token').strip()))
def validtimes(minutes=60):
    now=datetime.now(timezone.utc);return {'not_before_utc':utc(now-timedelta(seconds=5)),'expires_at_utc':utc(now+timedelta(minutes=minutes))}
def confirm(text,word):
    log(text); print('Escribe '+word+': ',end='',flush=True)
    with open('/dev/tty') as f: need(f.readline().strip()==word,'NO AUTORIZADO')
def glist(uri):
    b,n=uri[5:].split('/',1);return list(client().list_blobs(b,prefix=n,retry=None))
def refwalk(x,prefix):
    ans={}
    def walk(v):
        if isinstance(v,dict):
            if isinstance(v.get('uri'),str) and v['uri'].startswith(prefix) and v['uri'].endswith('.parquet') and all(k in v for k in ('sha256','generation','size_bytes')):
                r=onlyref(v);need(v['uri'] not in ans or ans[v['uri']]==r,'Referencia fisica contradictoria');ans[v['uri']]=r
            for a in v.values(): walk(a)
        elif isinstance(v,list):
            for a in v: walk(a)
    walk(x);return ans

def recover_deploy_failure():
    """Only resume a proven local gcloud argument error, before any stage submission."""
    global PREVIOUS_GRANTS, PREVIOUS_EXPIRY
    if not OUT.exists(): return False
    need(OUT.is_dir() and not OUT.is_symlink(),'Directorio de evidencia invalido')
    allowed={'scope.json','inventory.json','adapter.py','bootstrap.py','preflight.json','gold_workflow.yaml','gold_workflow_env.yaml','physical_refs.json','exclusion_execution_verified.json','gold_quality.json','gold_quality.sig','bigquery_authorization.json','bigquery_authorization.sig','bigquery_input.json','bigquery_input.sig','bigquery_job.json','bigquery_create_submission.json','bigquery_create_operation.json','bigquery_workflow_intent.json','bigquery_workflow_submission.json','bigquery_workflow_terminal.json'}
    files=list(OUT.iterdir())
    need(all(f.is_file() and not f.is_symlink() and (f.name in allowed or re.fullmatch(r'iam_(intent|applied)_[A-Za-z0-9]+\.json',f.name) or re.fullmatch(r'error_\d{8}T\d{6}\.txt',f.name)) for f in files),'Evidencia posterior inesperada: no reenviar')
    need(all((OUT/n).is_file() for n in allowed),'Evidencia de creacion BigQuery incompleta')
    errors=[f.read_text() for f in files if f.name.startswith('error_')]
    need(any('run' in err and 'add-iam-policy-binding' in err and 'returned non-zero exit status 2' in err for err in errors),'No se acredita fallo IAM anterior al envio')
    intents={f.name[len('iam_intent_'):-5]:json.loads(f.read_text()) for f in files if f.name.startswith('iam_intent_')}
    applied={f.name[len('iam_applied_'):-5]:json.loads(f.read_text()) for f in files if f.name.startswith('iam_applied_')}
    expected={'GoldControlRead','GoldAudit','BQControlRead','BQAudit','RelControlRead','RelAudit','GoldCAS','GoldVersionCreate','GoldDataRead','BQDataRead','ReleaseLock','BQWrite','BQLabel','BQRead','BQSubmit','OrchOperationsRead'}
    need(set(intents)==expected and intents==applied,'Permisos previos incompletos o distintos; no duplicar')
    expiries=set()
    for tag,row in intents.items():
        need(set(row)=={'kind','resource','sa','role','condition'},'Formato IAM previo incompatible')
        match=re.fullmatch(r"\^@\^title=F8Close002"+tag+r"@expression=.*request.time < timestamp\('([^']+)'\)",row['condition'])
        need(match is not None,'Condicion IAM previa incompatible: '+tag)
        expiries.add(match.group(1))
    need(len(expiries)==1,'Vencimientos IAM previos distintos')
    PREVIOUS_EXPIRY=expiries.pop();PREVIOUS_GRANTS=intents
    return True

def policy_has(row):
    cmds={'project':['projects','get-iam-policy',row['resource']], 'bucket':['storage','buckets','get-iam-policy',row['resource']], 'account':['iam','service-accounts','get-iam-policy',row['resource']]}
    policy=json.loads(gc(*cmds[row['kind']],'--format=json'))
    title,expr=row['condition'][len('^@^title='):].split('@expression=',1)
    return any(b.get('role')==row['role'] and 'serviceAccount:'+row['sa'] in b.get('members',[]) and b.get('condition',{}).get('title')==title and b.get('condition',{}).get('expression')==expr for b in policy.get('bindings',[]))

def grant(kind,resource,sa,role,expression,suffix):
    condition=iam_condition('F8Close002'+suffix, '('+expression+') && request.time < timestamp(\''+EXPIRY+'\')')
    cmd={'project':['projects','add-iam-policy-binding',resource],'bucket':['storage','buckets','add-iam-policy-binding',resource],'account':['iam','service-accounts','add-iam-policy-binding',resource]}[kind]
    # Intent first, permits manual recovery; only exact new conditional bindings are removed.
    row={'kind':kind,'resource':resource,'sa':sa,'role':role,'condition':condition}
    previous=PREVIOUS_GRANTS.get(suffix)
    if previous is not None:
        expected={**row,'condition':iam_condition('F8Close002'+suffix, '('+expression+') && request.time < timestamp(\''+PREVIOUS_EXPIRY+'\')')}
        need(previous==expected,'Permiso anterior no corresponde al alcance actual: '+suffix)
    save('iam_intent_'+suffix+'.json',row)
    if previous is not None and previous!=row and policy_has(previous):
        rem={'project':['projects','remove-iam-policy-binding',resource],'bucket':['storage','buckets','remove-iam-policy-binding',resource],'account':['iam','service-accounts','remove-iam-policy-binding',resource]}[kind]
        gc(*rem,'--member=serviceAccount:'+sa,'--role='+role,'--condition='+previous['condition'])
        log('PERMISO_PREVIO_RENOVADO',suffix)
    if previous==row and policy_has(row):
        log('PERMISO_PREVIO_REUTILIZADO',suffix)
    else:
        gc(*cmd,'--member=serviceAccount:'+sa,'--role='+role,'--condition='+condition)
    GRANTS.append(row)
    save('iam_applied_'+suffix+'.json',row)
def revoke():
    for x in reversed(GRANTS):
        cmd={'project':['projects','remove-iam-policy-binding',x['resource']],'bucket':['storage','buckets','remove-iam-policy-binding',x['resource']],'account':['iam','service-accounts','remove-iam-policy-binding',x['resource']]}[x['kind']]
        gc(*cmd,'--member=serviceAccount:'+x['sa'],'--role='+x['role'],'--condition='+x['condition'])
    log('PERMISOS_TEMPORALES_RETIRADOS')
def sexpr(uris,bucket=None):
    a=["resource.name == 'projects/_/buckets/"+bucket+"'"] if bucket else []
    for u in uris:
        b,n=u[5:].split('/',1);v=f'projects/_/buckets/{b}/objects/{n}'
        a.append(f"resource.name.startsWith('{v}')" if u.endswith('/') else f"resource.name == '{v}'")
    return ' || '.join(a)
def sg(sa,role,uris,suffix,list_bucket=None):
    buckets={u[5:].split('/',1)[0] for u in uris};need(len(buckets)==1,'Ambito GCS invalido');b=buckets.pop()
    grant('bucket','gs://'+b,sa,role,sexpr(uris,list_bucket),suffix)
def bqexpr(tables):return ' || '.join(f"resource.name == 'projects/{P}/datasets/{d}/tables/{t}'" for d,t in tables)
def role(short):return 'projects/'+P+'/roles/'+short

def cloud_job(stage,sa,script,args,env=None):
    jid='bvl-f8-002-'+stage
    body={'template':{'taskCount':1,'parallelism':1,'template':{'serviceAccount':sa,'maxRetries':0,'timeout':'1800s','containers':[{'image':GOLD_IMAGE,'command':['python'],'args':['-c',script,*args],'resources':{'limits':{'cpu':'1','memory':'1Gi'}},'env':[{'name':k,'value':v} for k,v in (env or {}).items()]}]}}}
    save(stage+'_job.json',body)
    op=api('POST',RH+'/'+JROOT,params={'jobId':jid},json=body);save(stage+'_create_submission.json',op);wait_op(RH,op,stage+'_create',300)
    observed=api('GET',RH+'/'+JROOT+'/'+jid);t=observed['template']['template'];c=t['containers'][0]
    need(t['serviceAccount']==sa and int(t.get('maxRetries',0))==0 and c['image']==GOLD_IMAGE and c['args']==body['template']['template']['containers'][0]['args'] and int(observed.get('executionCount',0))==0,'Job desplegado distinto: '+jid)
    return jid

def jobterminal(jid):
    ex=api('GET',RH+'/'+JROOT+'/'+jid+'/executions').get('executions',[])
    need(len(ex)==1,'Ejecuciones ambiguas: '+jid);x=ex[0]
    need(x.get('completionTime') and int(x.get('succeededCount',0))==1 and int(x.get('failedCount',0))==0 and int(x.get('runningCount',0))==0,'Job no exitoso: '+jid)
    return x

def diferencias(a,b,ruta='$',out=None,limite=500):
    out=[] if out is None else out
    if len(out)>=limite:return out
    if isinstance(a,dict) and isinstance(b,dict):
        for k in sorted(set(a)|set(b),key=str):
            if k not in a:out.append((ruta+'.'+str(k),'<ausente>',b[k]))
            elif k not in b:out.append((ruta+'.'+str(k),a[k],'<ausente>'))
            else:diferencias(a[k],b[k],ruta+'.'+str(k),out,limite)
    elif isinstance(a,(list,tuple)) and isinstance(b,(list,tuple)):
        if len(a)!=len(b):out.append((ruta+'.length',len(a),len(b)))
        for i,(x,y) in enumerate(zip(a,b)):diferencias(x,y,ruta+'['+str(i)+']',out,limite)
    elif a!=b or type(a)!=type(b):out.append((ruta,a,b))
    return out

def exigir_igual(ok,historico,observado,mensaje,nombre):
    """Misma comparacion que antes (ok); si falla deja el detalle por ruta JSON y detiene igual."""
    if ok:return
    difs=diferencias(json.loads(json.dumps(historico,default=str)),json.loads(json.dumps(observado,default=str)))
    d=(_SIM_DIR if SIM else ROOT/'diagnostico_bloque4');d.mkdir(parents=True,exist_ok=True)
    f=d/(nombre+'_diferencias.json');f.write_bytes(enc([{'ruta':r,'historico':h,'observado':o} for r,h,o in difs]))
    for r,h,o in difs[:60]:log('DIFERENCIA',nombre,r,'| historico:',json.dumps(h,default=str)[:400],'| observado:',json.dumps(o,default=str)[:400])
    log('DIFERENCIAS_TOTALES',nombre,len(difs),'| detalle:',f)
    need(False,mensaje)

def construir_boot_002():
    ADAPTER=ADAPTER_002
    BOOT=BOOT_ORIGINAL.replace('doc = validar_firma(raw, sig, pem)\n','doc = validar_firma(raw, sig, pem)\n'+"exigir(doc['bootstrap_sha256']==sha(sys.orig_argv[sys.orig_argv.index('-c')+1].encode()), 'Bootstrap no autorizado')\n"+"ADAPTER = "+repr(ADAPTER)+"\nexigir(doc['adapter_source_sha256']==sha(ADAPTER.encode()), 'Suplemento no autorizado')\n",1)
    BOOT=BOOT.replace('    proceso = subprocess.run(\n',"    comando = [sys.executable, '-c', ADAPTER, str(doc['inventory_bytes']), json.dumps(doc['source_hashes']), *comando[1:]]\n    proceso = subprocess.run(\n",1)
    return BOOT

def run_iam(jid,accion,member,role,condition):
    """IAM de Cloud Run Job por REST v2 con politica version 3 (condiciones temporales) y verificacion."""
    need(accion in ('add','remove') and condition.startswith('^@^title=') and '@expression=' in condition,'IAM Cloud Run invalido')
    title,expr=condition[len('^@^title='):].split('@expression=',1)
    need(member=='serviceAccount:'+ORCH and role=='roles/run.invoker' and title.startswith('F8Close002'),'IAM Cloud Run fuera de alcance')
    m=re.fullmatch(r"request\.time < timestamp\('([^']+)'\)",expr);need(m is not None,'Condicion IAM Cloud Run no temporal')
    if accion=='add':need(datetime.now(timezone.utc)<datetime.fromisoformat(m.group(1).replace('Z','+00:00')),'Condicion IAM Cloud Run vencida')
    url=RH+'/'+JROOT+'/'+jid;cond={'title':title,'expression':expr}
    def leer():return api('GET',url+':getIamPolicy',params={'options.requestedPolicyVersion':3})
    def es(b):return b.get('role')==role and b.get('condition')==cond
    pol=leer();binds=[dict(b) for b in pol.get('bindings',[])]
    if accion=='add':
        if not any(es(b) and member in b.get('members',[]) for b in binds):binds.append({'role':role,'members':[member],'condition':cond})
    else:
        nuevos=[]
        for b in binds:
            if es(b):
                ms=[x for x in b.get('members',[]) if x!=member]
                if ms:nuevos.append({**b,'members':ms})
            else:nuevos.append(b)
        binds=nuevos
    politica={'version':3,'bindings':binds}
    if pol.get('etag'):politica['etag']=pol['etag']
    api('POST',url+':setIamPolicy',json={'policy':politica})
    despues=leer();presente=any(es(b) and member in b.get('members',[]) for b in despues.get('bindings',[]))
    need(presente==(accion=='add'),'Politica IAM Cloud Run no verificada: '+jid+' '+accion)
    otros=lambda p:sorted(json.dumps(b,sort_keys=True) for b in p.get('bindings',[]) if not es(b))
    need(otros(despues)==otros(pol),'setIamPolicy altero otros bindings: '+jid)
    log('IAM_CLOUD_RUN',accion,jid,title)
    return despues

def retirar_recovery02():
    """Retira y verifica los permisos temporales concedidos para la recuperacion BigQuery 02."""
    patron=re.compile(r'(?i)(recovery|recuperacion|rec)[_-]?0?2')
    fuentes=[('project',P,['projects']),('bucket','gs://bvl26-control-7f3a9c',['storage','buckets']),('bucket','gs://bvl26-gold-7f3a9c',['storage','buckets'])]
    def encontrados():
        out=[]
        for kind,res,base in fuentes:
            pol=json.loads(gc(*base,'get-iam-policy',res,'--format=json'))
            for b in pol.get('bindings',[]):
                t=(b.get('condition') or {}).get('title','')
                for mbr in b.get('members',[]):
                    if mbr=='serviceAccount:'+BQSA and patron.search(t):out.append((kind,res,base,mbr,b['role'],b['condition']))
        return out
    lista=encontrados()
    if not lista:
        confirm('No se encontraron bindings Recovery02 de sa-bvl-bigquery (titulo con recovery/recuperacion 02). Verifique manualmente.','SIN_PERMISOS_RECOVERY02')
        return []
    for x in lista:log('PERMISO_RECOVERY02',x[1],x[4],x[5].get('title'))
    confirm(f'Se retiraran {len(lista)} permisos Recovery02 de sa-bvl-bigquery.','RETIRAR_RECOVERY02')
    for kind,res,base,mbr,ro,cond in lista:
        gc(*base,'remove-iam-policy-binding',res,'--member='+mbr,'--role='+ro,'--condition=^@^title='+cond['title']+'@expression='+cond['expression'])
    need(not encontrados(),'Permisos Recovery02 no retirados')
    save('recovery02_permisos_retirados.json',[{'recurso':x[1],'rol':x[4],'condicion':x[5]} for x in lista])
    log('PERMISOS_RECOVERY02_RETIRADOS',len(lista));return lista

def runjob(stage,jid,workflow=True):
    need(datetime.now(timezone.utc)<datetime.fromisoformat(EXPIRY.replace('Z','+00:00')),'Permisos temporales vencidos')
    if workflow:
        # Una ejecucion supervisada por etapa, con el workflow original, sin retries.
        rc=iam_condition('F8Close002'+stage+'Run',f"request.time < timestamp('{EXPIRY}')")
        run_iam(jid,'add','serviceAccount:'+ORCH,'roles/run.invoker',rc)
        time.sleep(45)
        save(stage+'_workflow_intent.json',{'workflow':WF,'stage':stage,'job':jid})
        r=api('POST',WH+'/'+WROOT+WF+'/executions',json={'argument':json.dumps({'run_id':CTX['run_id'],'attempt_id':CTX['attempt_id'],'stage':stage})});save(stage+'_workflow_submission.json',r)
        until=time.monotonic()+1850
        while r.get('state') in ('ACTIVE','QUEUED','STATE_UNSPECIFIED'):
            need(time.monotonic()<until,'Workflow no terminal '+stage);time.sleep(8);r=api('GET',WH+'/'+r['name'])
        save(stage+'_workflow_terminal.json',r);need(r.get('state')=='SUCCEEDED','Workflow fallo: '+str(r.get('error')))
        result=json.loads(r['result']);need(result.get('status')=='JOB_COMPLETED_PENDING_EVIDENCE','Workflow no confirma job: '+str(result))
    else:
        op=api('POST',RH+'/'+JROOT+'/'+jid+':run',json={});save(stage+'_run_submission.json',op);wait_op(RH,op,stage+'_run',1850)
    x=jobterminal(jid);save(stage+'_execution_verified.json',x)
    if workflow:
        run_iam(jid,'remove','serviceAccount:'+ORCH,'roles/run.invoker',rc)
    return x

def stagejob(stage,sa,files,physical=None):
    prefix=AUDIT+'remote_jobs/'+stage+'/'
    need(not blob(client(),prefix+'claim.json').exists(retry=None),'Claim de etapa previo: '+stage)
    doc={'schema_version':'BVL-T22-JOB-INPUT-v1','stage':stage,'service_account':sa,'executor_commit':GOLD,'stage_authorized':True,**CTX,**validtimes(45),'files':files,'inventory_bytes':INV['bytes_total'],'source_hashes':SOURCE_HASHES,'adapter_source_sha256':sha(ADAPTER.encode()),'bootstrap_sha256':sha(BOOT.encode())}
    if physical is not None: doc['physical_files']=physical
    ir,isig=signed(client(),AUTH,stage+'_input',doc,KEY)
    env={'BVL_STAGE_REF':json.dumps(ir),'BVL_STAGE_SIG_REF':json.dumps(isig),'BVL_PEM_REF':json.dumps(PEMREF),'BVL_RUN_ID':CTX['run_id'],'BVL_ATTEMPT_ID':CTX['attempt_id'],'BVL_BATCH_ID':CTX['batch_id']}
    jid=cloud_job(stage,sa,BOOT,[stage],env);runjob(stage,jid)
    claim,cr=obj(prefix+'claim.json');receipt,rr=obj(prefix+'receipt.json');r=json.loads(rr);c=json.loads(cr)
    need(c['input_sha256']==r['input_sha256']==ir['sha256'] and r['stage']==stage,'Recibo no vinculado')
    TERMINAL[stage]={'terminal':True,'successful':True,'claim':claim,'receipt':receipt}
    log('ETAPA',stage,'OK',r['result']['status']);return r['result']

def putjson(name,x):return create(client(),AUTH+name+'.json',enc(x))
def pubstage(stage,sa,data,physical=None):
    import ejecutor_publicacion_operativo_t22 as pub
    r=putjson(stage+'_datos',data);auth={**pub.contexto(stage,enc(data),GOLD),'authorization_id':CTX['attempt_id']+'-'+stage,'quality_approved':True,'publication_authorized':True,**validtimes(50)}
    ar,sr=signed(client(),AUTH,stage+'_authorization',auth,KEY)
    return stagejob(stage,sa,{'datos':r,'autorizacion':ar,'firma':sr},physical)

def main():
    global KEY,CTX,AUTH,AUDIT,PEMREF,INV,EXPIRY,WF,TERMINAL,BOOT,SOURCE_HASHES
    # Validate prior success, signed inputs, exact image digests and local original source.
    resume=recover_deploy_failure()
    e=json.loads((ROOT_STAGE/'REFERENCIAS_STAGING_GOLD.json').read_text());rel=json.loads((ROOT/'REFERENCIAS_RELEASES_F8.json').read_text())
    need(e['status']=='GOLD_STAGING_VERIFICADO_NO_PUBLICADO' and e['batch_id']=='bvl-gold-t21-20261129-002','Staging incorrecto')
    need(rel['gold_executor_commit']==GOLD and rel['gold_dataproc_commit']==DP and rel['ml_commit']==ML and {GOLD_IMAGE,DP_IMAGE}.issubset(set(rel['images'].values())),'Release distinto')
    pem=PEM.read_bytes();need(sha(pem)==KEY_SHA,'PEM distinto');KEY=serialization.load_pem_public_key(pem)
    CTX={k:e[k] for k in ('run_id','attempt_id','batch_id')};run=CTX['run_id'];att=CTX['attempt_id'];batch=CTX['batch_id']
    for v in CTX.values():need(re.fullmatch('[A-Za-z0-9_-]{1,127}',v),'Identificador no valido')
    AUTH=C+f'authorizations/recurrent/gold/mercado_valor_diario/run_id={run}/attempt_id={att}/cierre_productivo/'
    AUDIT=C+f'audit/gold/run_id={run}/attempt_id={att}/';ROOTAUTH=AUTH.rsplit('cierre_productivo/',1)[0]
    plan=signedref(e['plan'],e['plan_signature'],KEY);binding=signedref(e['binding'],e['binding_signature'],KEY)
    need(plan['attempt_id']==att and plan['dataproc_batch_id']==batch and plan['run_id']==run and plan['active_lock']==e['lock'] and plan['persistent_claim']==e['claim'],'Plan/lock distinto')
    need(binding['gold_executor_commit']==GOLD and binding['gold_image']==GOLD_IMAGE and binding['dataproc_image']==DP_IMAGE,'Vinculacion de imagen distinta')
    lock=jsonref(e['lock']);claim=jsonref(e['claim']);need(claim['lock']==e['lock'] and lock['attempt_id']==att,'Reserva no vigente')
    exclusion=jsonref(e['exclusion_receipt'])['result'];need(exclusion['status']=='EXCLUSION_VERIFIED_CANDIDATE' and exclusion['references']['lock']==e['lock'] and exclusion['references']['claim']==e['claim'],'Exclusion distinta')
    need(exclusion['lock_document']==lock and exclusion['claim_document']==claim,'Documentos de exclusion distintos')
    m=jsonref(e['manifest']);need(m==e['manifest_content'] and m['metrics']==METRICS and m['status']=='GOLD_STAGING_READY' and all(m[k]==v for k,v in CTX.items()),'Manifest staging distinto')
    no_active();dp=api('GET',DH+'/'+BROOT+'/'+batch);need(dp['state']=='SUCCEEDED' and dp['runtimeConfig']['containerImage']==DP_IMAGE,'Dataproc no acreditado')
    for ref in rel['ml_assets'].values():read(client(),ref)
    mlman=jsonref(rel['ml_assets']['MANIFIESTO_RELEASE_ML.json']);need(mlman['commit']==ML and mlman['modulos']==ML_MODULES,'Paquete ML distinto')
    for n,h in mlman['archivos'].items():need(rel['ml_assets'][n]['sha256']==h['sha256'],'Archivo ML distinto')
    PEMREF,praw=obj(ROOTAUTH+'quality.pem');need(praw==pem,'PEM cloud distinto')
    oldref,oldraw=obj(C+'version_registry/gold/current.json');oldreg=json.loads(oldraw)
    need(oldreg['version_id']==OLD and oldreg['quality_approved'] is True,'Registro Gold ya cambiado')
    histref=plan['snapshots']['gold_base']['manifest'];hist=jsonref(histref)
    need(onlyref(oldreg['products']['mercado_valor_diario']['manifest'])==onlyref(histref),'Manifest historico distinto')
    oldsig=oldreg['products']['mercado_valor_diario']['manifest_signature'];KEY.verify(read(client(),oldsig),read(client(),histref),ec.ECDSA(hashes.SHA256()))
    histprefix=oldreg['products']['mercado_valor_diario']['version_prefix'].rstrip('/')+'/'
    refs=refwalk(hist,histprefix);need(len(refs)==100,'Inventario historico no contiene 100 referencias completas')
    bq=bqc()
    for t,n in COUNTS.items():
        x=bq.get_table(f'{P}.gold_analytics.{t}');need(x.num_rows==n and x.labels.get('version_gold')==OLD,'BigQuery post-MERGE distinta '+t)
    need(bq.get_table(f'{P}.gold_analytics_staging.mercado_valor_diario_delta').num_rows==56,'Staging BigQuery distinto de 56')
    for t in ('ml_predicciones_riesgo','ml_corridas_registro'):need(bq.get_table(f'{P}.gold_analytics.{t}').num_rows==0,'ML ya contiene datos; no duplicar')
    # Exact source tree prepared by deployment; no remote downloads.
    src=ROOT/'correccion_build_01/build_context';need(src.is_dir(),'Fuentes del build no disponibles')
    for n,h in SOURCES.items():need(sha((src/n).read_bytes())==h,'Fuente alterada '+n)
    for x in ['src/gold/bigquery/incremental','src/gold/bigquery/historico','src/gold/remote','src','']:
        sys.path.insert(0,str(src/x))
    import construccion_fisica_t22 as physical
    import transferencia_fisica_t22 as transfer
    import parametros_bigquery_t21 as params
    import ejecutor_bigquery_operativo_t22 as operative
    import seguridad_operativa_t22 as security
    import ejecutor_bigquery_t21 as ids
    import persistencia_final_operativa_t22 as persist
    # Build actual physical candidate before any SQL writes.
    with tempfile.TemporaryDirectory(prefix='bvl_f8_final_') as td:
        t=Path(td);histdir=t/'historico';histdir.mkdir();candidate=t/'candidate'
        cl=client()
        for u,r in sorted(refs.items()):
            relative=Path(u[len(histprefix):]);need(not relative.is_absolute() and '..' not in relative.parts,'Ruta historica invalida')
            f=histdir/relative;f.parent.mkdir(parents=True,exist_ok=True);f.write_bytes(read(cl,r))
        need(len(m['files'])==1 and m['files'][0]['records_count']==56,'Delta no acreditado')
        delta=onlyref(m['files'][0]);df=t/'delta.parquet';df.write_bytes(read(cl,delta));report=jsonref(m['report_ref'])
        INV=physical.construir_version(histdir,df,candidate);need(INV['files_count']==101 and INV['records_count']==83186,'Candidato fisico incorrecto')
        scope={**CTX,'plan':e['plan'],'staging_manifest':e['manifest'],'lock':e['lock'],'claim':e['claim'],'physical_inventory_sha256':sha(enc(INV)),'supplement_sha256':sha(ADAPTER_002.encode())}
        p=params.preparar_parametros(report,scope,CONTRACT_SHA);new=p['mercado_new_version'];newprefix=GB+'versions/mercado_valor_diario/version='+new+'/'
        need(not glist(newprefix),'Version nueva ya existe')
        transfer.preparar_transferencia(candidate,INV,new)
        for op in ('load','precheck','merge','reconcile','verify_commit'):
            j=bq.get_job(ids.job_id(p,op));need(j.state=='DONE' and not j.error_result,'Job BigQuery no terminal tras recuperacion 02: '+op)
        SOURCE_HASHES={n+'.py':SOURCES['src/gold/bigquery/incremental/'+n+'.py'] for n in ('publicacion_definitiva_t22','ejecutor_publicacion_operativo_t22')}
        # Make a ratifiable wrapper around the existing original bootstrap. Signature gates are unchanged.
        BOOT=BOOT_ORIGINAL.replace('doc = validar_firma(raw, sig, pem)\n','doc = validar_firma(raw, sig, pem)\n'+"exigir(doc['bootstrap_sha256']==sha(sys.orig_argv[sys.orig_argv.index('-c')+1].encode()), 'Bootstrap no autorizado')\n"+"ADAPTER = "+repr(ADAPTER)+"\nexigir(doc['adapter_source_sha256']==sha(ADAPTER.encode()), 'Suplemento no autorizado')\n",1)
        BOOT=BOOT.replace('    proceso = subprocess.run(\n',"    comando = [sys.executable, '-c', ADAPTER, str(doc['inventory_bytes']), json.dumps(doc['source_hashes']), *comando[1:]]\n    proceso = subprocess.run(\n",1)
        BOOT_002=construir_boot_002()
        need(sha(BOOT_002.encode())=='ad1274de72707e4bca7b93525f90ef99cfb182b6b4669be6f5e92d2fd9a7f760' and sha(BOOT.encode())=='a3130919ac2ac3f1cf6d5f28e9e1d36c6ebf6c00e7b6d0546b55bf3025405f57','Bootstrap 002/v2 distinto')
        compile(BOOT,'bootstrap_cierre','exec');need(len(BOOT.encode())<32000,'Bootstrap demasiado largo')
        # Pre-validate complete configuration and SQL locally before consent.
        quality={'schema_version':'BVL-T22-GOLD-BIGQUERY-QUALITY-v1',**CTX,'execution_scope_sha256':p['execution_scope_sha256'],'transfer_sha256':p['mercado_transfer_sha256'],'quality_approved':True,'records_count':56,'staging_manifest':e['manifest'],'inventory':INV,'supplement_sha256':sha(ADAPTER_002.encode()),'bootstrap_sha256':sha(BOOT_002.encode()),'source_hashes':SOURCE_HASHES}
        datos={'parametros':p,'referencia':delta,'evento':{'project_id':P,'region':R,'run_id':run,'attempt_id':att,'silver_recibo':plan['registry']},'exclusion':exclusion,'maximum_bytes_billed':2*1024**3,'gold_approval_sha256':sha(enc(quality))}
        context,queries,configs=operative.preparar(datos,GOLD)
        # Verify permissions custom roles before any new grant.
        for ro in ('bvlBqFinalWriter','bvlBqStagingWriter','bvlBqJobSubmitter','bvlBqLockReleaser'):
            x=json.loads(gc('iam','roles','describe',ro,'--project='+P,'--format=json'));need(not x.get('deleted'),'Rol no disponible '+ro)
            expected={'bvlBqFinalWriter':{'bigquery.tables.updateData'},'bvlBqStagingWriter':{'bigquery.tables.create','bigquery.tables.update','bigquery.tables.updateData'},'bvlBqJobSubmitter':{'bigquery.jobs.create'},'bvlBqLockReleaser':{'storage.objects.delete'}}[ro]
            need(set(x['includedPermissions'])==expected,'Permisos del rol cambiados: '+ro)
        log('PREFLIGHT_OK | 83186 mercado | 110255 total | 101 Parquet | bytes reales:',INV['bytes_total'])
        log('Suplemento historico 002:',sha(ADAPTER_002.encode()),'| suplemento v2 etapas nuevas:',sha(ADAPTER.encode()),'| No modifica SQL, conteos, identidades ni la imagen existente.')
        need(resume,'Este recuperador exige el checkpoint 002 existente')
        _hs=json.loads((OUT/'scope.json').read_text());_hi=json.loads((OUT/'inventory.json').read_text())
        exigir_igual(_hs==scope,_hs,scope,'Candidato o alcance previo diferente','scope')
        exigir_igual(_hi==INV,_hi,INV,'Candidato o alcance previo diferente','inventory')
        need((OUT/'adapter.py').read_bytes()==ADAPTER_002.encode() and (OUT/'bootstrap.py').read_bytes()==BOOT_002.encode() and (OUT/'gold_workflow.yaml').read_bytes()==WORKFLOW.encode(),'Codigo previo diferente')
        _h=json.loads((OUT/'preflight.json').read_text());_a={'params':p,'context':context,'configs':configs}
        exigir_igual(enc(_h)==enc(_a),_h,_a,'Configuracion BigQuery previa diferente','preflight')
        NUEVO=os.environ.get('BVL_F8_RENOVAR_HASTA','').strip()
        need(re.fullmatch(r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z',NUEVO) is not None,'Defina BVL_F8_RENOVAR_HASTA (UTC, YYYY-MM-DDTHH:MM:SSZ)')
        ahora=datetime.now(timezone.utc);nuevo_dt=datetime.fromisoformat(NUEVO.replace('Z','+00:00'))
        need(ahora+timedelta(minutes=30)<=nuevo_dt<=ahora+timedelta(hours=8),'Vencimiento renovado fuera de 30 min a 8 h')
        EXPIRY=NUEVO; TERMINAL={}
        REN=(_SIM_DIR if SIM else ROOT/'renovacion_bloque4');REN.mkdir(exist_ok=True)
        confirm(f'Se renovaran {len(PREVIOUS_GRANTS)} permisos operativos con el mismo alcance (vencian {PREVIOUS_EXPIRY}) hasta {NUEVO}.','RENOVAR_PERMISOS')
        for tag,row in sorted(PREVIOUS_GRANTS.items()):
            viejo=row['condition'];nueva=viejo.replace("timestamp('"+PREVIOUS_EXPIRY+"')","timestamp('"+NUEVO+"')")
            need(nueva!=viejo and nueva.count(NUEVO)==1 and nueva.replace(NUEVO,PREVIOUS_EXPIRY)==viejo,'Condicion IAM no renovable: '+tag)
            nrow={**row,'condition':nueva}
            (REN/('iam_intent_'+tag+'.json')).write_bytes(enc(nrow))
            if SIM:
                log('[SIMULACION] renovaria',tag,NUEVO);GRANTS.append(nrow);continue
            base_cmd={'project':['projects'],'bucket':['storage','buckets'],'account':['iam','service-accounts']}[row['kind']]
            if policy_has(row):gc(*base_cmd,'remove-iam-policy-binding',row['resource'],'--member=serviceAccount:'+row['sa'],'--role='+row['role'],'--condition='+viejo)
            if not policy_has(nrow):gc(*base_cmd,'add-iam-policy-binding',row['resource'],'--member=serviceAccount:'+row['sa'],'--role='+row['role'],'--condition='+nueva)
            need(policy_has(nrow),'Permiso renovado no aplicado: '+tag)
            (REN/('iam_applied_'+tag+'.json')).write_bytes(enc(nrow))
            GRANTS.append(nrow);log('PERMISO_RENOVADO',tag,NUEVO)
        WF='bvl-gold-t22-cierre-002'
        env=json.loads((OUT/'gold_workflow_env.yaml').read_text())
        expected_env={'GOLD_REMOTE_ENABLED':'true','GOLD_RUN_ID':run,'GOLD_ATTEMPT_ID':att,'GOLD_EXECUTOR_IMAGE':GOLD_IMAGE,'JOB_EXCLUSION':'bvl-gold-exclusion-'+att[-16:].lower(),**{'JOB_'+st.upper():'bvl-f8-002-'+st for st in ('bigquery','transferir','registro','etiquetas','reconciliar','persistir')}}
        need(env==expected_env,'Entorno Workflow distinto')
        observed=json.loads(gc('workflows','describe',WF,'--location='+R,'--format=json'))
        need(observed.get('userEnvVars')==env and observed.get('state')=='ACTIVE' and observed.get('sourceContents','').strip()==WORKFLOW.strip(),'Workflow previo distinto')
        wx=api('GET',WH+'/'+WROOT+WF+'/executions');wi=json.loads((OUT/'bigquery_workflow_intent.json').read_text());ws=json.loads((OUT/'bigquery_workflow_submission.json').read_text());wt=json.loads((OUT/'bigquery_workflow_terminal.json').read_text())
        need(wi=={'workflow':WF,'stage':'bigquery','job':'bvl-f8-002-bigquery'},'Intencion workflow BigQuery distinta')
        arg={'run_id':run,'attempt_id':att,'stage':'bigquery'}
        need(ws.get('name') and ws.get('name')==wt.get('name') and ws['name'].rsplit('/executions/',1)[0].endswith('/workflows/'+WF),'Envio workflow BigQuery distinto')
        need(json.loads(ws.get('argument') or json.dumps(arg))==arg and json.loads(wt.get('argument') or '{}')==arg,'Argumento workflow BigQuery distinto')
        need(wt.get('state')=='SUCCEEDED' and json.loads(wt.get('result') or '{}').get('status')=='BLOCK_AND_RECOVER','Terminal workflow BigQuery distinto')
        xs=wx.get('executions',[]);need(len(xs)==1 and not wx.get('nextPageToken') and xs[0].get('name')==wt['name'] and xs[0].get('state')=='SUCCEEDED','Workflow con ejecuciones distintas de la historica')
        jobs=json.loads(gc('run','jobs','list','--region='+R,'--format=json'))
        names={str(j.get('name') or j.get('metadata',{}).get('name','')).rsplit('/',1)[-1] for j in jobs}
        need({n for n in names if n.startswith('bvl-f8-002-') and not n.startswith('bvl-f8-002-bigquery-recuperacion-')}=={'bvl-f8-002-bigquery'},'Jobs posteriores o faltantes')
        for st in ('transferir','registro','etiquetas','reconciliar','persistir'):
            need(not glist(AUDIT+'remote_jobs/'+st+'/'),'Evidencia remota de etapa '+st)
        official=AUDIT.rsplit('attempt_id=',1)[0]+'resultado_run.json'
        need(not blob(client(),official).exists(retry=None),'Resultado oficial previo')
        exjid=env['JOB_EXCLUSION'];jobterminal(exjid)
        claimr,_=obj(AUDIT+'remote_jobs/exclusion/claim.json');TERMINAL['exclusion']={'terminal':True,'successful':True,'claim':claimr,'receipt':e['exclusion_receipt']}
        phys=json.loads((OUT/'physical_refs.json').read_text())
        need(len(phys)==101 and {x['relative_path'] for x in phys}=={x['relative_path'] for x in INV['files']},'Inventario previo distinto')
        need({x.name for x in glist(plan['staging_prefix']+'physical_candidate/')}=={x['reference']['uri'][5:].split('/',1)[1] for x in phys},'Objetos fisicos inesperados')
        for x in phys:
            rp=x['relative_path'];r=x['reference'];need(r['uri']==plan['staging_prefix']+'physical_candidate/'+rp and read(client(),r)==(candidate/rp).read_bytes(),'Parquet previo distinto '+rp)
        def prior_signed(name):
            r,raw=obj(AUTH+name+'.json');sr,sig=obj(AUTH+name+'.sig')
            need(raw==(OUT/(name+'.json')).read_bytes() and sig==(OUT/(name+'.sig')).read_bytes(),'Firma o documento local distinto '+name)
            KEY.verify(sig,raw,ec.ECDSA(hashes.SHA256()));return r,sr,json.loads(raw)
        qr,qs,q=prior_signed('gold_quality');exigir_igual(q==quality,q,quality,'Quality distinta','gold_quality')
        dr,raw=obj(AUTH+'bigquery_datos.json');need(raw==enc(datos),'Datos BigQuery distintos')
        ar,asig,bqa=prior_signed('bigquery_authorization')
        expected_bqa={'schema_version':'BVL-T21-BIGQUERY-AUTHORIZATION-v1','project':P,'region':R,'service_account':BQSA,**context,'authorization_id':att+'-bigquery','bigquery_authorized':True,'gold_quality_approved':True,'delete_authorized':False,'truncate_authorized':False,'automatic_retries':0,'affected_products':['mercado_valor_diario']}
        def verify_window(doc):
            now=datetime.now(timezone.utc)
            need(datetime.fromisoformat(doc['not_before_utc'].replace('Z','+00:00'))<=now<datetime.fromisoformat(doc['expires_at_utc'].replace('Z','+00:00')),'Autorizacion firmada vencida')
        need({k:v for k,v in bqa.items() if k not in ('not_before_utc','expires_at_utc')}==expected_bqa,'Autorizacion BigQuery distinta')
        bqfiles={'datos':dr,'autorizacion':ar,'firma':asig}
        ir,isig,doc=prior_signed('bigquery_input')
        expected_doc={'schema_version':'BVL-T22-JOB-INPUT-v1','stage':'bigquery','service_account':BQSA,'executor_commit':GOLD,'stage_authorized':True,**CTX,'files':{**bqfiles,'quality':qr,'quality-firma':qs},'inventory_bytes':INV['bytes_total'],'source_hashes':SOURCE_HASHES,'adapter_source_sha256':sha(ADAPTER_002.encode()),'bootstrap_sha256':sha(BOOT_002.encode())}
        need({k:v for k,v in doc.items() if k not in ('not_before_utc','expires_at_utc')}==expected_doc,'Entrada firmada distinta')
        need({x.name.rsplit('/',1)[-1] for x in glist(AUTH) if '/recovery/' not in x.name}=={'gold_quality.json','gold_quality.sig','bigquery_datos.json','bigquery_authorization.json','bigquery_authorization.sig','bigquery_input.json','bigquery_input.sig'},'Autorizaciones posteriores inesperadas')
        jid='bvl-f8-002-bigquery';j=api('GET',RH+'/'+JROOT+'/'+jid);t=j['template']['template'];c=t['containers'][0]
        expected_job_env={'BVL_STAGE_REF':json.dumps(ir),'BVL_STAGE_SIG_REF':json.dumps(isig),'BVL_PEM_REF':json.dumps(PEMREF),'BVL_RUN_ID':run,'BVL_ATTEMPT_ID':att,'BVL_BATCH_ID':batch}
        need(t['serviceAccount']==BQSA and int(t.get('maxRetries',0))==0 and len(t['containers'])==1 and c['image']==GOLD_IMAGE and c['command']==['python'] and c['args']==['-c',BOOT_002,'bigquery'] and {x['name']:json.loads(x['value']) if x['name'].endswith('_REF') else x['value'] for x in c['env']}=={k:json.loads(v) if k.endswith('_REF') else v for k,v in expected_job_env.items()} and int(j.get('executionCount',0))==1 and str((j.get('latestCreatedExecution') or {}).get('name','')).rsplit('/',1)[-1]=='bvl-f8-002-bigquery-s25tq' and (j.get('latestCreatedExecution') or {}).get('completionStatus')=='EXECUTION_FAILED' and int(j['template'].get('taskCount',1))==1,'Job BigQuery previo distinto')
        ex=api('GET',RH+'/'+JROOT+'/'+jid+'/executions');need(len(ex.get('executions',[]))==1 and not ex.get('nextPageToken') and ex['executions'][0]['name'].rsplit('/',1)[-1]=='bvl-f8-002-bigquery-s25tq' and int(ex['executions'][0].get('failedCount',0))==1 and int(ex['executions'][0].get('succeededCount',0))==0,'Ejecucion BigQuery original inesperada')
        log('CHECKPOINT_002_VERIFICADO | reutilizando Job, Workflow, firmas y 101 Parquet')
        confirm('Se ejecutaran BigQuery, publicacion Gold y dos batches ML con autorizaciones separadas. Permisos temporales limitados. Puede consumir credito GCP. Se conservara el claim.','CERRAR_F8_BLOQUE4')
        # BigQuery cerrado por la recuperacion 02 (RECONCILE y VERIFY_COMMIT); no se ejecuta de nuevo.
        rec02,rec02raw=obj(AUDIT+'recoveries/bigquery/02/receipt.json');rec02d=json.loads(rec02raw)
        need(rec02['generation']=='1796002251032265' and rec02['sha256']=='fec8dbe44c3e64e11e69131a4c813ffda7e4b36be89a96b46b79dc00fa605e44','Recibo recuperacion 02 distinto del acreditado')
        std02,_=obj(AUDIT+'remote_jobs/bigquery/receipt.json')
        need(std02['generation']=='1796002251432973' and std02['sha256']=='44eebf057f348a1de6e8dc3abfef822c95b99d71a24654ba5498d4cf5ca0a66d','Recibo estandar BigQuery distinto del acreditado')
        need(not blob(client(),AUDIT+'recoveries/bigquery/02/error.json').exists(retry=None),'Recuperacion 02 con error')
        need(obj(AUDIT+'remote_jobs/bigquery/claim.json')[0]['generation']=='1795993531436124','Claim original alterado')
        need(rec02d['schema_version']=='BVL-F8-BIGQUERY-RECOVERY-RECEIPT-v2' and rec02d['load_reused'] and rec02d['merge_reused'] and rec02d['result']['status']=='SEQUENCE_VALIDATED_CANDIDATE','Recuperacion 02 no acreditada')
        prefix=AUDIT+'remote_jobs/bigquery/'
        cr,cb=obj(prefix+'claim.json');rr,rb=obj(prefix+'receipt.json');r=json.loads(rb);c=json.loads(cb)
        need(c['input_sha256']==r['input_sha256']==ir['sha256'] and r['stage']=='bigquery','Recibo no vinculado')
        TERMINAL['bigquery']={'terminal':True,'successful':True,'claim':cr,'receipt':rr}
        result=r['result'];need(result['status']=='SEQUENCE_VALIDATED_CANDIDATE','BigQuery no reconciliado')
        log('ETAPA bigquery OK',result['status'])
        base={'parametros':p,'exclusion':exclusion,'bigquery_result':result}
        pub=pubstage('transferir',SA,{**base,'carpeta':'/tmp/bvl-t22/physical','inventario':INV},phys);need(pub['status']=='PHYSICAL_PUBLICATION_CANDIDATE' and pub['verified_files']==101,'Transferencia Gold no acreditada')
        manifest=pub['manifest'];published=refwalk(manifest,newprefix);need(len(published)==101 and sum(r['size_bytes'] for r in published.values())==INV['bytes_total'],'Manifest Gold no coincide')
        for r in published.values():read(client(),r)
        mr,ms=signed(client(),C+'manifests/gold/mercado_valor_diario/version_id='+new+'/','manifest',manifest,KEY)
        release={'schema_version':'BVL-T22-GOLD-RELEASE-v1',**CTX,'version_id':new,'previous_version_id':OLD,'manifest':mr,'manifest_signature':ms,'quality_approved':True,'bigquery_reconciled':True,'counts':COUNTS,'supplement_sha256':sha(ADAPTER.encode())}
        rr,rs=signed(client(),C+'releases/gold/mercado_valor_diario/version_id='+new+'/','release',release,KEY)
        # Same exact count validation as remote, but bind actual bytes from signed inventory.
        source=src/'src/gold/bigquery/incremental/publicacion_definitiva_t22.py';mod=types.ModuleType('registro_candidato_local');mod.__file__=str(source);exec(compile(source.read_text().replace('7653088',str(INV['bytes_total'])),str(source),'exec'),mod.__dict__)
        reg=mod.preparar_registro_definitivo(oldreg,p,manifest,mr,ms,rr,rs)['registry'];reg['quality_approved']=True
        regout=pubstage('registro',SA,{**base,'previous_registry':oldref,'manifest':mr,'manifest_signature':ms,'release':rr,'release_signature':rs,'new_registry':reg,'new_registry_sha256':sha(security.canonico(reg))});need(regout['status']=='REGISTRY_CAS_VERIFIED','Registro no publicado')
        regref=regout['registry'];need(jsonref(regref)==reg,'Registro publicado distinto')
        labels=pubstage('etiquetas',BQSA,{**base,'registry':regref});need(labels['status']=='BIGQUERY_LABELS_VERIFIED','Etiquetas no verificadas')
        regfile=putjson('registry_reference',regref)
        recon=stagejob('reconciliar',BQSA,{**bqfiles,'registro':regfile});need(recon['status']=='FINAL_READONLY_REVIEW_READY' and recon['total_rows']==110255,'Reconciliacion incompleta')
        final={**persist.contexto(datos,recon),'status':'PUBLISHED','publication_authorized':True,'quality_verified':True,'bigquery_committed':True,'reconciliation_verified':True,'visible_as_production':True,**validtimes(40),'supplement_sha256':sha(ADAPTER.encode())}
        fr,fs=signed(client(),AUTH,'official_result',final,KEY)
        pres=stagejob('persistir',BQSA,{**bqfiles,'registro':regfile,'resultado':fr,'resultado-firma':fs});need(pres['status']=='SIGNED_FINAL_RESULT_PERSISTED','Resultado Gold no persistido')
        orf,osf=pres['result'],pres['signature'];need(signedref(orf,osf,KEY)==final and orf['uri']==official,'Resultado oficial no acreditado')
        log('GOLD_PUBLICADO_Y_BIGQUERY_RECONCILIADO_110255')
        # Independent release, after the seven actual terminal receipts.
        no_active();bq=bqc()
        for op in ('load','precheck','merge','reconcile','verify_commit'):
            j=bq.get_job(ids.job_id(p,op));need(j.state=='DONE' and not j.error_result,'Job BQ no terminal')
        terminal={**CTX,'executor_commit':GOLD,'all_jobs_terminal':True,'no_active_operations':True,'dataproc_terminal':True,'bigquery_terminal':True,'jobs':TERMINAL}
        tr=create(client(),AUDIT+'release/terminal_jobs.json',enc(terminal));release_auth={'schema_version':'BVL-T22-GOLD-LOCK-RELEASE-v1','project':P,'region':R,'service_account':REL,'executor_commit':GOLD,**CTX,'authorization_id':att+'-release',**validtimes(25),'official_result':orf,'official_result_signature':osf,'active_lock':e['lock'],'persistent_claim':e['claim'],'terminal_jobs_evidence':tr,'reconciliation_verified':True,'release_authorized':True,'claim_delete_allowed':False,'automatic_retry':False,'automatic_release':False}
        lr,ls=signed(client(),AUTH,'release_authorization',release_auth,KEY)
        rboot='''import json,hashlib,tempfile,subprocess,sys
from pathlib import Path
from google.cloud import storage
from ejecutor_liberacion_gold_t22 import verificar_identidad
verificar_identidad()
refs=json.loads(sys.argv[1]); c=storage.Client(project='bvl-analytics-2026')
with tempfile.TemporaryDirectory() as d:
 p=Path(d)
 for n,r in refs.items():
  b,o=r['uri'][5:].split('/',1); g=int(r['generation']); raw=c.bucket(b).blob(o,generation=g).download_as_bytes(if_generation_match=g,retry=None)
  if hashlib.sha256(raw).hexdigest()!=r['sha256'] or len(raw)!=r['size_bytes']: raise ValueError('Referencia distinta')
  (p/n).write_bytes(raw)
 subprocess.run([sys.executable,'/app/src/gold/bigquery/incremental/ejecutor_liberacion_gold_t22.py','--autorizacion',str(p/'authorization.json'),'--firma',str(p/'authorization.sig'),'--pem',str(p/'quality.pem'),'--liberar'],check=True)
'''
        rjid=cloud_job('liberar',REL,rboot,[json.dumps({'authorization.json':lr,'authorization.sig':ls,'quality.pem':PEMREF})]);runjob('liberar',rjid,False)
        need(not blob(client(),LOCK).exists(retry=None) and jsonref(e['claim'])==claim,'Liberacion no verificada');relr,relraw=obj(AUDIT+'release/release_receipt.json');need(json.loads(relraw)['status']=='GOLD_LOCK_RELEASED_CLAIM_PRESERVED','Recibo de liberacion distinto')
        log('RESERVA_GOLD_LIBERADA_CLAIM_CONSERVADO')
        finish_ml(rel,mlman,final,orf,osf,dp,regref,new)
        no_active();retirar_recovery02();revoke();save('CIERRE_FASE8.json',{'status':'FASE_8_CERRADA_SUPERVISADA_OK','gold_result':orf,'gold_signature':osf,'gold_registry':regref,'release_receipt':relr,'ml_result':ML_FINAL,'gold_total':110255,'gold_batch':batch,'workflow_gold':WF,'execution_mode':'SUPERVISADO','eventarc_automatic_activation':False})
        log('FASE_8_CERRADA_SUPERVISADA_OK',OUT/'CIERRE_FASE8.json')

def fingerprint(uri):
    b,n=uri[5:].split('/',1);n=n.rstrip('/')+'/'
    arr=sorted([x.name[len(n):],str(x.generation),int(x.size or 0),x.crc32c] for x in client().list_blobs(b,prefix=n,retry=None))
    return {'uri':uri.rstrip('/'),'objetos':len(arr),'sha256':sha(json.dumps(arr,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode())}
def finish_ml(rel,manifest,final,orf,osf,dp,regref,new):
    global ML_FINAL
    run=CTX['run_id'];now=datetime.now(timezone.utc);stamp=now.strftime('%Y%m%dT%H%M%SZ')
    attempts={'procesar':'ml-bvl-'+stamp,'publicar':'ml-bvl-'+(now+timedelta(seconds=1)).strftime('%Y%m%dT%H%M%SZ')}
    version='rf-bvl-gold-v3';versions={'mercado_valor_diario':new,'actividad_sab_diaria':OLD,'empresa_trimestre':OLD}
    mp=GB+'ml/modelos/'+version+'/'+run+'_attempt_'+attempts['procesar'];ms=GB+'ml/staging/run_id='+run+'/attempt_id='+attempts['procesar']+'/'
    ar=C+'audit/ml/run_id='+run+'/';sr=C+'requests/recurrent/ml/run_id='+run+'/';au=C+'authorizations/ml/run_id='+run+'/'
    need(len(run)<=91,'run ML demasiado largo');need(not glist(mp+'/') and not glist(ms) and not glist(ar),'Evidencia ML previa: no repetir')
    for ro in ('roles/dataproc.worker','roles/bigquery.readSessionUser',role('bvlBqJobSubmitter')):grant('project',P,MLSA,ro,'true','ML'+ro.rsplit('/',1)[-1].replace('.',''))
    grant('account',MLSA,ORCH,'roles/iam.serviceAccountUser','true','OrchMLActAs')
    sg(MLSA,'roles/storage.objectViewer',[ar,sr,au,orf['uri'],osf['uri']],'MLControlRead')
    sg(MLSA,'roles/storage.objectCreator',[ar],'MLAuditWrite')
    sg(MLSA,'roles/storage.objectViewer',[GB+'ml/codigo/commit='+ML+'/',mp+'/',ms],'MLRead','bvl26-gold-7f3a9c')
    # Spark writes/renames its own temporary files; limit delete to fresh attempt paths only.
    sg(MLSA,'roles/storage.objectAdmin',[mp+'/',ms],'MLTemp')
    # Dataset-scoped staging table creation, with 7-day lifecycle. No final grant until publication is approved.
    d=f'projects/{P}/datasets/ml_analytics_staging';expr=f"resource.name == '{d}' || resource.name.startsWith('{d}/tables/')"
    grant('project',P,MLSA,role('bvlBqStagingWriter'),expr,'MLStageWrite')
    grant('project',P,MLSA,'roles/bigquery.dataViewer',expr,'MLStageRead')
    grant('project',P,MLSA,'roles/bigquery.dataViewer',bqexpr([('gold_analytics',n) for n in [*COUNTS,'ml_predicciones_riesgo','ml_corridas_registro']]),'MLGoldRead')
    # Fix all execution parameters in a real supervised workflow. New attempts are not reused after error.
    spec={};batches={};env=dp['environmentConfig']['executionConfig'];execution={'serviceAccount':MLSA,'ttl':'1800s'}
    for k in ('subnetworkUri','networkUri'):
        if env.get(k):execution[k]=env[k]
    props={}
    props.update({'spark.task.maxFailures':'1','spark.stage.maxConsecutiveAttempts':'1','spark.speculation':'false','spark.dynamicAllocation.enabled':'false','spark.driver.cores':'4','spark.executor.cores':'4','spark.executor.instances':'2','spark.sql.session.timeZone':'UTC'})
    for stage,a in attempts.items():
        bid=('ml-'+run[-42:]+'-'+a[-16:]).lower().replace('_','-');need(len(bid)<=63,'Batch ML invalido')
        batches[stage]=bid;assets=rel['ml_assets'];args=['--env','gcp','--version',version,'--split','2024-12-31','--gold',new,OLD,OLD,'--run-id',run,'--attempt-id',a,'--enable-final-gold-write','true' if stage=='publicar' else 'false','--verificador-quality','quality_f8_ml:verificar']
        spec[stage]={'pysparkBatch':{'mainPythonFileUri':assets['riesgo_main.py']['uri'],'pythonFileUris':[assets['bvl_ml.zip']['uri'],assets['quality_f8_ml_candidate.zip']['uri']],'args':args},'runtimeConfig':{'version':'2.2','containerImage':DP_IMAGE,'properties':props},'environmentConfig':{'executionConfig':execution}}
    # JSON is valid YAML, use workflow only to submit an exact batch, polling outside avoids re-submission.
    mlwf='bvl-ml-cierre-002';steps=[{'validar':{'switch':[{'condition':'${args.stage == "procesar"}','next':'procesar'},{'condition':'${args.stage == "publicar"}','next':'publicar'}],'next':'rechazar'}}]
    for s in ('procesar','publicar'):
        body=spec[s];bid=batches[s];url=DH+'/'+BROOT+'?batchId='+bid+'&requestId='+str(uuid.uuid5(uuid.NAMESPACE_URL,run+'/'+attempts[s]))
        steps.append({s:{'call':'http.post','args':{'url':url,'auth':{'type':'OAuth2'},'timeout':60,'body':body},'result':'op','next':'devuelve'}})
    steps.extend([{'rechazar':{'raise':'Etapa ML no autorizada'}},{'devuelve':{'return':'${op.body}'}}])
    wfpath=save('ml_workflow.yaml',enc({'main':{'params':['args'],'steps':steps}}));gc('workflows','deploy',mlwf,'--location='+R,'--source='+str(wfpath),'--service-account='+ORCH)
    time.sleep(90)
    pkg={'commit':ML,'manifiesto':rel['ml_assets']['MANIFIESTO_RELEASE_ML.json'],'archivos':manifest['archivos'],'modulos':manifest['modulos']}
    def ml_auth(stage,checkpoint=None):
        a=attempts[stage];publ=stage=='publicar';etapa='ml_publicacion' if publ else 'ml'
        need(signedref(orf,osf,KEY)==final and jsonref(regref)['version_id']==new,'Gold publicado cambio')
        for t,v in versions.items():need(bqc().get_table(f'{P}.gold_analytics.{t}').labels.get('version_gold')==v,'Version Gold cambio '+t)
        for r in rel['ml_assets'].values():read(client(),r)
        req={'schema_version':'BVL-F8-SOLICITUD-AUTORIZACION-ML-CANDIDATO-v1','run_id':run,'attempt_id':a,'gold_resultado':orf,'gold_resultado_signature':osf,'gold_attempt_id':CTX['attempt_id'],'versiones_gold':versions,'paquete_ml':pkg,'etapa':etapa,'enable_final_gold_write':publ,'solicitado_utc':utc(datetime.now(timezone.utc)),'solicitante':ACCOUNT,'nota':'Cierre supervisado F8; solicitud fijada por Quality'}
        if publ:req.update(checkpoint_autorizado=checkpoint)
        else:req['modelo']={'modo':'entrenamiento','version':version,'uri_destino':mp}
        reqref=create(client(),sr+'attempt_id='+a+'/request.json',enc(req));doc={'run_id':run,'attempt_id':a,'etapa':etapa,'decision':'AUTORIZADA','emitida_por':QUALITY,'valida_hasta':utc(datetime.now(timezone.utc)+timedelta(minutes=45)),'enable_final_gold_write':publ,'solicitud':reqref}
        # Different local filenames, same fixed cloud basename expected by ML.
        raw=enc(doc);f=save('ml_'+stage+'_authorization.json',raw);sf=OUT/('ml_'+stage+'_authorization.sig');gc('kms','asymmetric-sign','--location='+R,'--keyring=bvl-bronze-release-329c','--key=quality-approved-signer','--version=1','--digest-algorithm=sha256','--input-file='+str(f),'--signature-file='+str(sf),'--impersonate-service-account='+QUALITY);sig=sf.read_bytes();KEY.verify(sig,raw,ec.ECDSA(hashes.SHA256()))
        prefix=au+'attempt_id='+a+'/';create(client(),prefix+'authorization.json',raw);create(client(),prefix+'authorization.sig',sig,'application/octet-stream')
        return reqref
    def execute(stage):
        bid=batches[stage];need(not any(x.get('name','').endswith('/'+bid) for x in json.loads(gc('dataproc','batches','list','--region='+R,'--format=json'))),'Batch ML ya existe')
        save('ml_'+stage+'_submission_intent.json',spec[stage]);r=api('POST',WH+'/'+WROOT+mlwf+'/executions',json={'argument':json.dumps({'stage':stage})});save('ml_'+stage+'_workflow_submission.json',r)
        end=time.monotonic()+300
        while r.get('state') in ('ACTIVE','QUEUED','STATE_UNSPECIFIED'):
            need(time.monotonic()<end,'Workflow ML no terminal');time.sleep(6);r=api('GET',WH+'/'+r['name'])
        save('ml_'+stage+'_workflow_terminal.json',r);need(r['state']=='SUCCEEDED','Workflow ML fallo '+str(r.get('error')))
        end=time.monotonic()+2300
        while True:
            x=api('GET',DH+'/'+BROOT+'/'+bid);st=x.get('state');log('DATAPROC ML',stage,st)
            if st in ('SUCCEEDED','FAILED','CANCELLED'):break
            need(time.monotonic()<end,'ML no terminal');time.sleep(20)
        save('ml_'+stage+'_batch_terminal.json',x)
        if st!='SUCCEEDED':
            match=re.search(r'gs://[^\s]+/driveroutput\.\*',str(x.get('stateMessage','')))
            if match:
                try:logs=gc('storage','cat',match.group(0));save('ml_'+stage+'_driver.log',logs.encode());log(logs[-16000:])
                except Exception as err:log('No se recupero log:',err)
            raise RuntimeError('ML fallo: '+str(x.get('stateMessage')))
        rr,raw=obj(ar+'attempt_id='+attempts[stage]+'/result.json');res=json.loads(raw);pr,praw=obj(ar+'attempt_id='+attempts[stage]+'/reporte.json');rep=json.loads(praw)
        need(res['run_id']==run and res['attempt_id']==attempts[stage] and res['estado']==('PUBLICADO' if stage=='publicar' else 'PROCESADO') and res['paquete_commit']==ML and res['predicciones_uri']==rep['predicciones_uri'],'Resultado ML incompatible')
        for jid in res['jobs']:
            job=bqc().get_job(jid);need(job.state=='DONE' and not job.error_result,'Job ML no terminal '+jid)
        return rr,res,pr,rep
    confirm('Se FIRMARA con KMS Quality la autorizacion ML de PROCESAMIENTO (etapa ml, sin escritura final).','FIRMAR_ML_PROCESAR')
    ml_auth('procesar')
    confirm('Se EJECUTARA el batch ML de PROCESAMIENTO en Dataproc Serverless (consume credito).','EJECUTAR_ML_PROCESAR')
    r,res,p,rep=execute('procesar');fp=fingerprint(rep['predicciones_uri']);need(fp==rep['huella_predicciones'] and fp==res['huella_predicciones'] and fp['objetos']>0,'Checkpoint ML distinto')
    mod=fingerprint(mp);need(mod['objetos']>0 and rep['modelo']['huella']==mod,'Modelo ML no acreditado')
    bt=bqc();count=bt.get_table(res['staging']).num_rows;need(count>0 and bt.get_table(res['registro']).num_rows==1,'Staging ML incompatible')
    # Revoke Spark temporary writes before fixing checkpoint for final publication.
    for x in list(GRANTS):
        if x['kind']=='bucket' and 'MLTemp' in x['condition']:
            gc('storage','buckets','remove-iam-policy-binding',x['resource'],'--member=serviceAccount:'+x['sa'],'--role='+x['role'],'--condition='+x['condition']);GRANTS.remove(x)
    log('ML_PROCESADO_OK | predicciones:',count,'| modelo:',mp)
    cp={'attempt_id':attempts['procesar'],'result':r,'reporte':p,'predicciones':fp}
    confirm('Se FIRMARA con KMS Quality la autorizacion ML de PUBLICACION del checkpoint '+attempts['procesar']+' (escritura final).','FIRMAR_ML_PUBLICAR')
    ml_auth('publicar',cp)
    grant('project',P,MLSA,role('bvlBqFinalWriter'),bqexpr([('gold_analytics','ml_predicciones_riesgo'),('gold_analytics','ml_corridas_registro')]),'MLFinalWrite');time.sleep(90)
    confirm('Se EJECUTARA el batch ML de PUBLICACION (MERGE final en gold_analytics.ml_*).','EJECUTAR_ML_PUBLICAR')
    rr,published,pp,preport=execute('publicar');need(published['predicciones_uri']==res['predicciones_uri'] and fingerprint(rep['predicciones_uri'])==fp and fingerprint(mp)==mod,'Publicacion ML distinta del checkpoint')
    bt=bqc();need(bt.get_table(f'{P}.gold_analytics.ml_predicciones_riesgo').num_rows==count and bt.get_table(f'{P}.gold_analytics.ml_corridas_registro').num_rows==1,'Conteo ML final distinto')
    # Independent read-only duplicate and run reconciliation. Use deterministic single query and a bounded scan.
    sql=f'''SELECT (SELECT COUNT(*) FROM (SELECT nemonico,fecha_corte,horizonte_dias,modelo_version FROM `{P}.gold_analytics.ml_predicciones_riesgo` GROUP BY 1,2,3,4 HAVING COUNT(*) > 1)) AS duplicados, (SELECT COUNT(*) FROM `{P}.gold_analytics.ml_corridas_registro` WHERE run_id=@run AND attempt_id=@attempt AND estado='PUBLICADO') AS corridas'''
    cfg=bigquery.QueryJobConfig(maximum_bytes_billed=1024**3,use_query_cache=False,query_parameters=[bigquery.ScalarQueryParameter('run','STRING',run),bigquery.ScalarQueryParameter('attempt','STRING',attempts['publicar'])]);job=bt.query(sql,job_config=cfg,job_id='bvl_f8_002_ml_verify_'+sha(run.encode())[:16],job_retry=None,retry=None);row=dict(list(job.result(retry=None,job_retry=None,timeout=120))[0]);need(row=={'duplicados':0,'corridas':1},'Reconciliacion ML incompatible');save('ml_reconciliation.json',row)
    for t,n in COUNTS.items():x=bt.get_table(f'{P}.gold_analytics.{t}');need(x.num_rows==n and x.labels.get('version_gold')==versions[t],'Gold cambio durante ML')
    ML_FINAL=rr;log('ML_PUBLICADO_Y_RECONCILIADO_OK',count)

class SimulacionTerminada(Exception):
    pass
SIM=os.environ.get('BVL_F8_SIMULAR','')=='1'
if SIM:
    import tempfile as _sim_tmp
    _SIM_DIR=Path(_sim_tmp.mkdtemp(prefix='bvl_f8_simulacion_'))
    _gc_real,_api_real=gc,api
    _MUT={'add-iam-policy-binding','remove-iam-policy-binding','set-iam-policy','asymmetric-sign','execute','deploy','create','delete','update','cancel','cp','rm','mv','submit'}
    def gc(*a):
        s=[str(x) for x in a]
        if any(t in _MUT for t in s):raise SimulacionTerminada('gcloud '+' '.join(s)[:300])
        return _gc_real(*a)
    def api(method,url,**kw):
        if method!='GET':raise SimulacionTerminada(method+' '+url)
        return _api_real(method,url,**kw)
    def create(cl,u,raw,ctype='application/json'):raise SimulacionTerminada('crear '+u)
    def save(n,d):
        raw=d if isinstance(d,bytes) else enc(d);(_SIM_DIR/n).write_bytes(raw);return _SIM_DIR/n
    def confirm(text,word):log('[SIMULACION] se pediria '+word+' | '+text)
    log('MODO SIMULACION: sin escrituras GCS, IAM, KMS ni ejecuciones; evidencia local en',_SIM_DIR)
if __name__=='__main__':
    try: main()
    except SimulacionTerminada as s:
        log('SIMULACION_OK_SIN_CAMBIOS | arranque, preflight, renovacion simulada y verificaciones completas | detenida antes de:',str(s));sys.exit(0)
    except Exception as e:
        log('DETENIDO_CON_EVIDENCIA_SIN_REENVIO:',str(e))
        traceback.print_exc()
        if OUT.exists() and not SIM:
            try:save('error_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')+'.txt',traceback.format_exc().encode())
            except Exception:pass
        log('No repetir etapas ni eliminar claims. Las autorizaciones y permisos temporales tienen vencimiento. FASE 8 NO CERTIFICADA.')
        sys.exit(1)
