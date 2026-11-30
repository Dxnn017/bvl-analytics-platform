"""Genera cerrar_fase8_002_bloque4.py a partir de cerrar_fase8_002_recuperacion.py (Lizeth).

    python ops/cierre_gold_bloque4/generar_cierre_bloque4.py <ruta a cerrar_fase8_002_recuperacion.py>

El script resultante lo ejecuta Lizeth (firma KMS de Quality, su cuenta y sus archivos locales).
Reemplazos exactos, cada uno verificado una sola vez:

1. Adapter v2 para las etapas nuevas (transferir, registro, etiquetas, reconciliar, persistir).
   El adapter/bootstrap 002 se conservan como ADAPTER_002/BOOT_002 para verificar lo historico
   (scope, archivos locales, entrada firmada y job de bigquery).
2. Reanuda despues de la recuperacion BigQuery 02: no ejecuta la etapa bigquery. Exige los 5 jobs
   DONE, el recibo de recuperacion 02 y el recibo estandar remote_jobs/bigquery/receipt.json.
3. Conteos posteriores al MERGE (83186) y staging de 56 filas.
4. Tolera lo que la recuperacion dejo: jobs bvl-f8-002-bigquery-recuperacion-*, la ejecucion fallida
   original de bigquery, la carpeta cierre_productivo/recovery/ y la evidencia remote_jobs/bigquery/.
   Las firmas historicas de bigquery se verifican sin exigir vigencia (no se reutilizan para ejecutar).
Todo lo demas (SQL, firmas, IAM, conteos de reconciliacion 110255, publicacion, liberacion y ML) queda igual.
"""
import hashlib
import sys
from pathlib import Path

AQUI = Path(__file__).resolve().parent
ORIGEN_SHA = None  # se informa; Lizeth compara con su copia
BOOT_002_SHA = 'ad1274de72707e4bca7b93525f90ef99cfb182b6b4669be6f5e92d2fd9a7f760'
BOOT_V2_SHA = 'a3130919ac2ac3f1cf6d5f28e9e1d36c6ebf6c00e7b6d0546b55bf3025405f57'
ADAPTER_002_SHA = 'd19e9bebffd6db10c1ac9c7b1f5a632794dfcc999c6ccf564fc188aae636987e'
ADAPTER_V2_SHA = '6651769ade73a3c4c9aefd23dcc0ceddc96f90a299da52d6158b307e6e4d3f7a'

BOOT_A = ("BOOT=BOOT_ORIGINAL.replace('doc = validar_firma(raw, sig, pem)\\n','doc = validar_firma(raw, sig, pem)\\n'+"
          "\"exigir(doc['bootstrap_sha256']==sha(sys.orig_argv[sys.orig_argv.index('-c')+1].encode()), 'Bootstrap no autorizado')\\n\"+"
          "\"ADAPTER = \"+repr(ADAPTER)+\"\\nexigir(doc['adapter_source_sha256']==sha(ADAPTER.encode()), 'Suplemento no autorizado')\\n\",1)")
BOOT_B = ("BOOT=BOOT.replace('    proceso = subprocess.run(\\n',\"    comando = [sys.executable, '-c', ADAPTER, "
          "str(doc['inventory_bytes']), json.dumps(doc['source_hashes']), *comando[1:]]\\n    proceso = subprocess.run(\\n\",1)")


def sha(b):
    return hashlib.sha256(b).hexdigest()


def construir_boot(boot_original, adapter):
    ns = {'BOOT_ORIGINAL': boot_original, 'ADAPTER': adapter}
    exec(BOOT_A + '\n' + BOOT_B, ns)
    return ns['BOOT']


def generar(origen: str) -> str:
    t = origen
    lineas = t.split('\n')
    a_idx = [i for i, l in enumerate(lineas) if l.startswith('ADAPTER = ')]
    b_idx = [i for i, l in enumerate(lineas) if l.startswith('BOOT_ORIGINAL = ')]
    assert len(a_idx) == len(b_idx) == 1
    ns = {}
    exec(lineas[a_idx[0]] + '\n' + lineas[b_idx[0]], ns)
    adapter_002, boot_original = ns['ADAPTER'], ns['BOOT_ORIGINAL']
    adapter_v2 = (AQUI / 'adapter.py').read_text(encoding='utf-8')
    assert sha(adapter_002.encode()) == ADAPTER_002_SHA, 'Adapter del script distinto del 002'
    assert sha(adapter_v2.encode()) == ADAPTER_V2_SHA, 'Adapter v2 distinto'
    assert sha(construir_boot(boot_original, adapter_002).encode()) == BOOT_002_SHA, 'BOOT 002 no reproduce'
    assert sha(construir_boot(boot_original, adapter_v2).encode()) == BOOT_V2_SHA, 'BOOT v2 no reproduce'

    def rep(viejo, nuevo):
        nonlocal t
        assert t.count(viejo) == 1, ('reemplazo no unico', t.count(viejo), viejo[:90])
        t = t.replace(viejo, nuevo)

    # 1. Adapter v2 y conservacion del 002.
    rep(lineas[a_idx[0]] + '\n', lineas[a_idx[0]] + '\nADAPTER_002 = ADAPTER\nADAPTER = ' + repr(adapter_v2) + '\n')
    rep("'physical_inventory_sha256':sha(enc(INV)),'supplement_sha256':sha(ADAPTER.encode())}",
        "'physical_inventory_sha256':sha(enc(INV)),'supplement_sha256':sha(ADAPTER_002.encode())}")
    rep(BOOT_B + '\n', BOOT_B + '\n        BOOT_V2=BOOT\n        BOOT_002=BOOT_ORIGINAL;ADAPTER_V2=ADAPTER;ADAPTER=ADAPTER_002\n'
        '        ' + BOOT_A.replace('BOOT=BOOT_ORIGINAL', 'BOOT_002=BOOT_ORIGINAL') + '\n'
        '        ' + BOOT_B.replace('BOOT=BOOT.', 'BOOT_002=BOOT_002.') + '\n'
        '        ADAPTER=ADAPTER_V2;BOOT=BOOT_V2\n'
        f"        need(sha(BOOT_002.encode())=='{BOOT_002_SHA}' and sha(BOOT.encode())=='{BOOT_V2_SHA}','Bootstrap 002/v2 distinto')\n")
    rep("(OUT/'adapter.py').read_bytes()==ADAPTER.encode() and (OUT/'bootstrap.py').read_bytes()==BOOT.encode()",
        "(OUT/'adapter.py').read_bytes()==ADAPTER_002.encode() and (OUT/'bootstrap.py').read_bytes()==BOOT_002.encode()")
    rep("'source_hashes':SOURCE_HASHES,'adapter_source_sha256':sha(ADAPTER.encode()),'bootstrap_sha256':sha(BOOT.encode())}\n        need({k:v for k,v in doc.items()",
        "'source_hashes':SOURCE_HASHES,'adapter_source_sha256':sha(ADAPTER_002.encode()),'bootstrap_sha256':sha(BOOT_002.encode())}\n        need({k:v for k,v in doc.items()")
    rep("c['args']==['-c',BOOT,'bigquery']", "c['args']==['-c',BOOT_002,'bigquery']")

    # 3. Conteos posteriores al MERGE.
    rep("need(x.num_rows==n-(56 if t=='mercado_valor_diario' else 0) and x.labels.get('version_gold')==OLD,'BigQuery base distinta '+t)",
        "need(x.num_rows==n and x.labels.get('version_gold')==OLD,'BigQuery post-MERGE distinta '+t)")
    rep("num_rows==0,'Staging BigQuery no vacio')", "num_rows==56,'Staging BigQuery distinto de 56')")

    # 2. Jobs BigQuery: los 5 terminados por la recuperacion 02 (no se presenta ninguno).
    rep("try:bq.get_job(ids.job_id(p,op));raise RuntimeError('Job previo detectado '+op)\n            except NotFound:pass",
        "j=bq.get_job(ids.job_id(p,op));need(j.state=='DONE' and not j.error_result,'Job BigQuery no terminal tras recuperacion 02: '+op)")

    # 4. Lo que dejo la recuperacion.
    rep("need({n for n in names if n.startswith('bvl-f8-002-')}=={'bvl-f8-002-bigquery'},'Jobs posteriores o faltantes')",
        "need({n for n in names if n.startswith('bvl-f8-002-') and not n.startswith('bvl-f8-002-bigquery-recuperacion-')}=={'bvl-f8-002-bigquery'},'Jobs posteriores o faltantes')")
    rep("need(not wx.get('executions') and not wx.get('nextPageToken'),'Workflow ya ejecutado')",
        "need(all(json.loads(x.get('argument') or '{}').get('stage')=='bigquery' for x in wx.get('executions',[])) and not wx.get('nextPageToken'),'Workflow ejecutado fuera de bigquery')")
    rep("        for st in ('bigquery','transferir','registro','etiquetas','reconciliar','persistir'):\n            need(not glist(AUDIT+'remote_jobs/'+st+'/'),'Evidencia remota de etapa '+st)",
        "        for st in ('transferir','registro','etiquetas','reconciliar','persistir'):\n            need(not glist(AUDIT+'remote_jobs/'+st+'/'),'Evidencia remota de etapa '+st)")
    rep("==expected_bqa,'Autorizacion BigQuery distinta');verify_window(bqa)", "==expected_bqa,'Autorizacion BigQuery distinta')")
    rep("==expected_doc,'Entrada firmada distinta');verify_window(doc)", "==expected_doc,'Entrada firmada distinta')")
    rep("{x.name.rsplit('/',1)[-1] for x in glist(AUTH)}", "{x.name.rsplit('/',1)[-1] for x in glist(AUTH) if '/recovery/' not in x.name}")
    rep("need(not ex.get('executions') and not ex.get('nextPageToken'),'BigQuery ya ejecutado')",
        "need(len(ex.get('executions',[]))==1 and int(ex['executions'][0].get('failedCount',0))==1,'Ejecucion BigQuery original inesperada')")
    rep("        verify_window(doc);verify_window(bqa)\n        runjob('bigquery',jid)\n",
        "        # BigQuery cerrado por la recuperacion 02 (RECONCILE y VERIFY_COMMIT); no se ejecuta de nuevo.\n"
        "        rec02,rec02raw=obj(AUDIT+'recoveries/bigquery/02/receipt.json');rec02d=json.loads(rec02raw)\n"
        "        need(rec02d['schema_version']=='BVL-F8-BIGQUERY-RECOVERY-RECEIPT-v2' and rec02d['load_reused'] and rec02d['merge_reused'] and rec02d['result']['status']=='SEQUENCE_VALIDATED_CANDIDATE','Recuperacion 02 no acreditada')\n")
    rep("CERRAR_F8')", "CERRAR_F8_BLOQUE4')")
    compile(t, 'cerrar_fase8_002_bloque4.py', 'exec')
    return t


def main():
    origen = Path(sys.argv[1]).read_bytes()
    texto = generar(origen.decode('utf-8'))
    salida = AQUI / 'cerrar_fase8_002_bloque4.py'
    salida.write_bytes(texto.encode('utf-8'))
    print('origen  ', sha(origen))
    print('generado', sha(texto.encode('utf-8')), salida)


if __name__ == '__main__':
    main()
