"""Pruebas locales: firmas ECDSA efimeras, sin ADC ni GCP reales.
Los anclajes de prueba se sustituyen solo en memoria mediante monkeypatch.
"""
from copy import deepcopy
from datetime import datetime, timezone, timedelta
from pathlib import Path
from unittest.mock import Mock, patch, call
import subprocess
import shutil
import hashlib
import pytest
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from google.auth import impersonated_credentials
from google.api_core.exceptions import NotFound
import autorizacion_recuperacion_independiente as auth
import integracion_inventario_recovery as inv
import inventario_independiente_jobs as jobs
import sesion_recuperacion_independiente as rec
import identidad_recovery_auditora as ident
import politica_operativa_quality as quality
import ratificacion_quality_externa as rat
from control_ejecucion_historica import canonical, digest, expected_scope, validate_authorization, PROJECT, REGION, ACCOUNT, PRODUCTS, job_id
from puente_transferencia_reserva import LOCK, canon


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def utc(dt):
    return dt.isoformat(timespec="seconds").replace("+00:00", "Z")


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def deny(*args, **kwargs):
        raise AssertionError("Red prohibida en pruebas locales")
    import socket
    monkeypatch.setattr(socket.socket, "connect", deny)
    monkeypatch.setattr(socket.socket, "connect_ex", deny)
    monkeypatch.setattr(socket, "getaddrinfo", deny)


@pytest.fixture
def caso(tmp_path, monkeypatch):
    # Repositorio aislado con los contratos reales, commit limpio real.
    repo = tmp_path / "repo"
    repo.mkdir()
    for ruta in (auth.RUTA_CONTRATO, Path("docs/bigquery/operacion_historica/contrato_recuperacion/contrato_recuperacion.json")):
        dst = repo / ruta
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(Path.cwd() / ruta, dst)
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
    subprocess.run(["git", "-C", str(repo), "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "-c", "commit.gpgsign=false", "commit", "-qm", "fixture"], check=True)
    commit = rec.commit_operativo(repo)
    snapshot = {"status":"LOCAL_DOCUMENTARY_CANDIDATE", "execution_authorized":False, "products":{p:{} for p in PRODUCTS}, "version_id":quality.VERSION, "release":{"sha256":"a"*64}}
    scope = expected_scope(snapshot, "a"*40, quality.BATCH, "run_fixture", "attempt_fixture")
    key = ec.generate_private_key(ec.SECP256R1())
    pem = key.public_key().public_bytes(serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo)
    def sign(raw): return key.sign(raw, ec.ECDSA(hashes.SHA256()))
    # Ancla y snapshot exclusivos de laboratorio; no se cambian archivos ni constantes ratificadas.
    monkeypatch.setattr(quality, "QUALITY_KEY_SHA256_ACREDITADO", sha(pem))
    monkeypatch.setattr(quality, "SNAPSHOT", digest(snapshot))
    now = datetime.now(timezone.utc).replace(microsecond=0)
    start, end = utc(now-timedelta(hours=3)), utc(now-timedelta(hours=2))
    live_start, live_end = utc(now-timedelta(minutes=5)), utc(now+timedelta(minutes=30))
    policy = canonical({"schema_version":"BVL-BQ-OPERATING-POLICY-v1", "purpose":"HISTORICAL_EXECUTOR_RATIFICATION", "scope":quality.alcance_politica(scope["executor_commit"]), "not_before_utc":start, "expires_at_utc":end})
    ratification = canonical(rat.construir_solicitud(scope["executor_commit"], policy, start, end))
    staging = canonical({"schema_version":"BVL-BQ-HISTORICAL-AUTHORIZATION-v1", "phase":"STAGING", "scope":scope, "not_before_utc":start, "expires_at_utc":end, "stage_evidence":None})
    raiz = tmp_path / "materializacion_fixture"
    raiz.mkdir()
    # El cargador productivo tiene hashes y cantidades fijos. Se aísla esa frontera,
    # no los verificadores de firmas, sesión, reserva, inventario ni journal.
    (raiz / "snapshot_gold_reconstruido.json").write_bytes(canonical(snapshot))
    (raiz / "materializacion.json").write_bytes(canonical({"status":"TEST_FIXTURE_ONLY", "snapshot_sha256":digest(snapshot)}))
    (raiz / "inventario_transferencia_propuesto.json").write_bytes(b"[]")
    journal = raiz / ("operacion_"+scope["attempt_id"])
    journal.mkdir()
    body = canon({"batch_id":scope["batch_id"], "run_id":scope["run_id"], "attempt_id":scope["attempt_id"], "version":scope["gold_version"], "service_account":ACCOUNT})
    token = {"uri":LOCK,"generation":"12345","sha256":sha(body)}
    (journal / "reserva.json").write_bytes(canonical(token))
    ids = sorted(inv.ids_minimos(scope))
    config = {"query":{"useLegacySql":False}}
    for jid in ids:
        (journal / (jid+".intent.json")).write_bytes(canonical({"job_id":jid,"scope_sha256":digest(scope),"configuration":config}))
    inventory = rec.inventario_journal(journal)
    recovery_scope = auth.construir_scope(repo, scope, commit, staging, policy, token, inventory["inventory_sha256"], sha(ratification))
    recovery = canonical({"schema_version":auth.SCHEMA,"purpose":auth.PURPOSE,"scope":recovery_scope,"not_before_utc":live_start,"expires_at_utc":live_end})
    docs = {"raw_staging":staging,"firma_staging":sign(staging),"raw_policy":policy,"firma_policy":sign(policy),"raw_ratification":ratification,"firma_ratification":sign(ratification),"raw_recovery":recovery,"firma_recovery":sign(recovery),"pem_quality":pem}
    def verificar(**cambios):
        return auth.verificar_autorizacion(repo, snapshot=snapshot, recovery_commit=commit, token=token, journal_inventory_sha256=inventory["inventory_sha256"], **{**docs,**cambios})
    return locals()


def test_recovery_staging_expirado_firmas_validas(caso):
    c=caso
    with pytest.raises(ValueError, match="Expired or premature"):
        validate_authorization(c["staging"],c["docs"]["firma_staging"],c["pem"],sha(c["pem"]),c["scope"],"STAGING",c["now"])
    e=c["verificar"]()
    assert e["original_ratification_verified"] is True
    assert e["scope"]["original_quality_ratification_sha256"] == sha(c["ratification"])
    assert e["historical_validity_overlap_verified"] is True
    assert e["historical_execution_time_verified"] is False
    assert e["execution_authorized"] is e["release_authorized"] is e["publication_authorized"] is False


@pytest.mark.parametrize("bad",[None,"","a"*63,"G"*64,1])
def test_ratification_hash_invalido(caso,bad):
    c=caso
    with pytest.raises(ValueError,match="Invalid SHA256"):
        auth.construir_scope(c["repo"],c["scope"],c["commit"],c["staging"],c["policy"],c["token"],c["inventory"]["inventory_sha256"],bad)


@pytest.mark.parametrize("campo",["raw_ratification","firma_ratification","raw_staging","raw_policy","raw_recovery"])
def test_documento_o_firma_alterada(caso,campo):
    with pytest.raises(ValueError):
        caso["verificar"](**{campo:caso["docs"][campo]+b"x"})


def test_ratificacion_distinta_aun_firmada(caso):
    c=caso
    doc=auth.leer(c["ratification"])
    doc["scope"]["operating_policy_sha256"]="b"*64
    raw=canonical(doc)
    with pytest.raises(ValueError,match="Ratificacion original de otro alcance"):
        c["verificar"](raw_ratification=raw,firma_ratification=c["sign"](raw))


def test_recovery_expirado_aun_firmado(caso):
    c=caso
    doc=auth.leer(c["recovery"])
    doc["not_before_utc"],doc["expires_at_utc"]=c["start"],c["end"]
    raw=canonical(doc)
    with pytest.raises(ValueError,match="fuera de vigencia"):
        c["verificar"](raw_recovery=raw,firma_recovery=c["sign"](raw))


def test_materializacion_productiva_no_sustituida(caso):
    import sesion_cloud_historica as hist
    with pytest.raises(ValueError,match="Materializacion alterada"):
        hist.cargar_materializacion(caso["raiz"])


@pytest.fixture
def sesion(caso,monkeypatch):
    c=caso
    def cargar(directorio):
        assert Path(directorio)==c["raiz"]
        assert (Path(directorio)/"materializacion.json").is_file()
        return c["raiz"],c["snapshot"],[]
    monkeypatch.setattr(rec,"cargar_materializacion",cargar)
    cred=Mock(spec=impersonated_credentials.Credentials)
    cred.service_account_email=ident.RECOVERY_ACCOUNT
    cred.valid=True
    cred.expiry=c["now"]+timedelta(minutes=15)
    bq=Mock(); bq.project=PROJECT; bq._credentials=cred
    storage=Mock(); blob=storage.bucket.return_value.blob.return_value
    blob.generation=int(c["token"]["generation"])
    blob.download_as_bytes.return_value=c["body"]
    with patch("google.auth.default",return_value=(Mock(),PROJECT)) as adc, patch.object(rec,"validar_identidad_fuente") as oauth, patch("google.auth.impersonated_credentials.Credentials",return_value=cred) as imp, patch("google.cloud.storage.Client",return_value=storage), patch("google.cloud.bigquery.Client",return_value=bq):
        ses=rec.SesionRecuperacion(repo=c["repo"],directorio=c["raiz"],run_id=c["scope"]["run_id"],attempt_id=c["scope"]["attempt_id"],documentos=c["docs"])
        adc.assert_called_once(); oauth.assert_called_once(); assert imp.call_args.kwargs["lifetime"]==900
    return ses,bq,storage


def raw_job(jid,parent=None,n=0,billed=10):
    stats={"numChildJobs":str(n),"query":{"statementType":"SCRIPT" if n else "SELECT","totalBytesBilled":str(billed)}}
    if parent: stats["parentJobId"]=parent
    return {"jobReference":{"projectId":PROJECT,"location":REGION,"jobId":jid},"userEmail":ACCOUNT,"configuration":{"query":{"useLegacySql":False}},"statistics":stats,"status":{"state":"DONE"}}


def sdk(raw,partial=False):
    obj=Mock(); obj._properties=deepcopy(raw)
    obj.to_api_repr.return_value={"jobReference":raw["jobReference"]} if partial else deepcopy(raw)
    return obj


def test_sesion_recovery_integral_simulada(caso,sesion):
    s,bq,storage=sesion
    bq.get_job.side_effect=lambda jid,**kw:sdk(raw_job(jid))
    resultado=s.recuperar()
    assert resultado["journaled_jobs_count"]==4 and resultado["journaled_jobs_terminal"] is True
    assert resultado["original_staging_currently_required"] is False
    assert resultado["release_authorized"] is resultado["execution_authorized"] is False
    assert bq.get_job.call_count==4
    for llamada in bq.get_job.call_args_list: assert llamada.kwargs["retry"] is None
    bq.query.assert_not_called(); bq.load_table_from_uri.assert_not_called(); bq.cancel_job.assert_not_called()
    storage.bucket.return_value.blob.return_value.delete.assert_not_called()
    with pytest.raises(PermissionError): s.liberar_reserva()


def test_journal_alterado_bloquea_lectura(caso,sesion):
    s,bq,_=sesion
    (s.journal/"extra.json").write_text("alterado")
    with pytest.raises(ValueError,match="Inventario historico modificado"):
        s.bq.get_job(caso["ids"][0],project=PROJECT,location=REGION)
    bq.get_job.assert_not_called()


def test_inventory_firmado_padre_hijos(caso,sesion):
    c=caso; s,bq,storage=sesion
    parent=c["ids"][0]; child="child_fixture"
    datos={jid:raw_job(jid) for jid in c["ids"]}
    datos[parent]=raw_job(parent,n=1,billed=10); datos[child]=raw_job(child,parent=parent)
    def listar(**kw):
        if kw.get("parent_job"):
            assert "all_users" not in kw
            assert kw["parent_job"]==parent
            rows=[[sdk(datos[child],True)]]
        else:
            assert kw["all_users"] is True
            rows=[[sdk(datos[j],True) for j in c["ids"][:2]], [sdk(datos[j],True) for j in c["ids"][2:]]+[sdk(datos[child],True)]]
        out=Mock(); out.pages=rows; return out
    bq.list_jobs.side_effect=listar
    bq.get_job.side_effect=lambda jid,**kw:sdk(datos[jid],True)
    alcance=inv.construir_alcance(s.scope,s.recovery_scope_sha256,s.inventario["inventory_sha256"],s.token,c["ids"],c["start"],c["end"])
    raw=canonical({"schema_version":inv.SCHEMA,"purpose":inv.PURPOSE,"scope":alcance,"not_before_utc":c["live_start"],"expires_at_utc":c["live_end"]})
    r=s.inventariar(raw_authorization=raw,signature=c["sign"](raw),pem_quality=c["pem"])
    e=auth.leer(Path(r["evidence_refs"][0]["path"]).read_bytes())["report"]
    assert e["inventory"]["observed_jobs"]==5
    assert e["inventory"]["bytes_billed"]==40
    assert e["inventory"]["unattributed_account_jobs"]==[]
    assert e["inventory"]["billing_reconciled"] is True
    assert r["all_jobs_reconciled"] is r["release_authorized"] is False
    assert bq.list_jobs.call_count==2 and bq.get_job.call_count==5
    bq.query.assert_not_called(); bq.load_table_from_uri.assert_not_called(); bq.cancel_job.assert_not_called()
    storage.bucket.return_value.blob.return_value.delete.assert_not_called()


def test_revalidacion_obligatoria_antes_de_lectura():
    s=Mock(); bq=Mock(); s.revalidar.side_effect=ValueError("expirada")
    with pytest.raises(ValueError,match="expirada"):
        inv.integrar_inventario(s,bq,raw_authorization=b"",signature=b"",pem_quality=b"")
    s.revalidar.assert_called_once_with(); assert not bq.mock_calls


def test_auditor_parametros_y_metadatos(sesion):
    s,bq,_=sesion
    with pytest.raises(ValueError,match="Listado auditor incompatible"):
        s.auditor.list_jobs(all_users=True,parent_job="parent",retry=None)
    bq.list_jobs.assert_not_called()
    raw=raw_job("fixture")
    obj=sdk(raw,True)
    assert jobs.metadatos_job(obj)==raw
    assert obj.to_api_repr.return_value=={"jobReference":raw["jobReference"]}


def test_inventory_expira_antes_de_api(sesion):
    s,bq,_=sesion
    verificar=Mock(side_effect=ValueError("Inventory expirado"))
    auditor=inv.AuditorAutorizado(s.auditor,verificar)
    with pytest.raises(ValueError,match="Inventory expirado"):
        auditor.get_job("fixture",project=PROJECT,location=REGION)
    bq.get_job.assert_not_called()


def test_inventory_expira_entre_paginas(sesion):
    s,bq,_=sesion
    iterator=Mock(); iterator.pages=iter([[sdk(raw_job("a"))],[sdk(raw_job("b"))]])
    bq.list_jobs.return_value=iterator
    verificar=Mock()
    auditor=inv.AuditorAutorizado(s.auditor,verificar)
    now=datetime.now(timezone.utc)
    pages=iter(auditor.list_jobs(all_users=True,min_creation_time=now-timedelta(hours=1),max_creation_time=now,retry=None).pages)
    assert len(next(pages))==1
    verificar.side_effect=ValueError("Inventory expirado")
    with pytest.raises(ValueError,match="Inventory expirado"): next(pages)
    bq.get_job.assert_not_called()


def test_clave_ajena_rechazada(caso):
    with pytest.raises(ValueError,match="Clave Quality incompatible"):
        caso["verificar"](pem_quality=b"clave ajena")


def test_ratificacion_sustituida_firmada_mismo_alcance(caso):
    c=caso
    doc=auth.leer(c["ratification"])
    doc["not_before_utc"]=utc(c["now"]-timedelta(hours=4))
    raw=canonical(doc)
    with pytest.raises(ValueError,match="Scope RECOVERY distinto"):
        c["verificar"](raw_ratification=raw,firma_ratification=c["sign"](raw))


def test_sdk_queryjob_real_metadatos():
    from google.cloud import bigquery
    raw=raw_job("fixture_sdk")
    raw["configuration"]["query"]["query"]="SELECT 1"
    client=Mock(); client.project=PROJECT
    job=bigquery.QueryJob.from_api_repr(deepcopy(raw),client)
    antes=deepcopy(job.to_api_repr())
    completo=jobs.metadatos_job(job)
    assert completo["statistics"]["query"]["totalBytesBilled"]=="10"
    assert completo["jobReference"]["jobId"]=="fixture_sdk"
    assert job.to_api_repr()==antes


@pytest.mark.parametrize("escenario",["hijo_faltante","padre_distinto","duplicado_paginas","ajeno_no_atribuido"])
def test_inventario_anomalias(caso,sesion,escenario):
    c=caso; s,bq,_=sesion
    parent=c["ids"][0]; child="child_anomalia"
    datos={jid:raw_job(jid) for jid in c["ids"]}
    datos[parent]=raw_job(parent,n=1)
    datos[child]=raw_job(child,parent="otro" if escenario=="padre_distinto" else parent)
    def listar(**kw):
        out=Mock()
        if kw.get("parent_job"):
            out.pages=[[]] if escenario=="hijo_faltante" else [[sdk(datos[child])]]
        else:
            out.pages=[[sdk(datos[j]) for j in c["ids"]]]
            if escenario=="duplicado_paginas": out.pages.append([sdk(datos[parent])])
            if escenario=="ajeno_no_atribuido": out.pages.append([sdk(raw_job("otro_job_cuenta"))])
        return out
    bq.list_jobs.side_effect=listar
    bq.get_job.side_effect=lambda jid,**kw:sdk(datos[jid])
    lector=jobs.InventarioRemoto(s.auditor,s)
    args=dict(inicio=auth.utc(c["start"]),fin=auth.utc(c["end"]),expected_ids=set(c["ids"]),journal_ids=set(c["ids"]))
    if escenario=="ajeno_no_atribuido":
        e=lector.observar(**args)
        assert e["unattributed_account_jobs"]==["otro_job_cuenta"]
        assert e["billing_reconciled"] is e["release_authorized"] is False
    else:
        mensaje={"hijo_faltante":"Inventario de hijos incompleto","padre_distinto":"Hijo de otro padre","duplicado_paginas":"Job duplicado entre paginas"}[escenario]
        with pytest.raises(ValueError,match=mensaje): lector.observar(**args)
    bq.query.assert_not_called(); bq.load_table_from_uri.assert_not_called(); bq.cancel_job.assert_not_called()


def test_inventory_firmado_expirado_bloquea_api(caso,sesion):
    c=caso; s,bq,_=sesion
    alcance=inv.construir_alcance(s.scope,s.recovery_scope_sha256,s.inventario["inventory_sha256"],s.token,c["ids"],c["start"],c["end"])
    raw=canonical({"schema_version":inv.SCHEMA,"purpose":inv.PURPOSE,"scope":alcance,"not_before_utc":c["start"],"expires_at_utc":c["end"]})
    with pytest.raises(ValueError,match="Autorizacion inventario vencida"):
        s.inventariar(raw_authorization=raw,signature=c["sign"](raw),pem_quality=c["pem"])
    bq.list_jobs.assert_not_called(); bq.get_job.assert_not_called()
