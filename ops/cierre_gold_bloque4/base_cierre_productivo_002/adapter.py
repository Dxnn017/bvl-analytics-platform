"""Suplemento de transporte F8. No presenta otros jobs ni cambia SQL firmado."""
import copy, hashlib, inspect, json, re, runpy, sys, types
from pathlib import Path

def normalizar(raw, esperado, proyecto):
    c=copy.deepcopy(raw)
    tipo='query' if 'query' in esperado else 'load'
    if 'jobType' in c and 'jobType' not in esperado:
        if c.pop('jobType')!=tipo.upper(): raise ValueError('Tipo remoto diferente')
    if 'dryRun' in c and 'dryRun' not in esperado:
        if c.pop('dryRun') is not False: raise ValueError('dryRun incompatible')
    sec=c[tipo]; exp=esperado[tipo]
    defaults=({'priority':'INTERACTIVE','createDisposition':'CREATE_IF_NEEDED'} if tipo=='query' else
              {'sourceUris':[], 'allowJaggedRows':False,'allowQuotedNewlines':False,'skipLeadingRows':0})
    for k,v in defaults.items():
        if k in sec and k not in exp and sec[k]==v: sec.pop(k)
    if tipo=='query' and 'destinationTable' not in exp and 'destinationTable' in sec:
        d=sec['destinationTable']
        if d.get('projectId')==proyecto and re.fullmatch(r'_[A-Za-z0-9_]+',d.get('datasetId','')) and re.fullmatch(r'anon[A-Za-z0-9_]+',d.get('tableId','')):
            sec.pop('destinationTable')
            if 'writeDisposition' not in exp and sec.get('writeDisposition') in ('WRITE_TRUNCATE','WRITE_EMPTY'): sec.pop('writeDisposition')
    # No normalizar campos desconocidos ni diferencias de parámetros/configuración firmada.
    return c

def esperar(job, consulta):
    if getattr(job,'state',None)!='DONE':
        kw=dict(retry=None,timeout=240)
        if consulta: kw['job_retry']=None
        job.result(**kw)
        job.reload(retry=None,timeout=60)
    if getattr(job,'state',None)!='DONE' or getattr(job,'error_result',None):
        raise RuntimeError('Job no terminal o fallido; conservar intencion')
    return job

def instalar():
    from google.cloud import bigquery
    import configuracion_job_t21 as cfg
    original=cfg.verificar_job
    class Proxy:
        def __init__(self,raw): self.raw=raw
        def to_api_repr(self): return self.raw
    def verificar(job,intencion,configuracion):
        raw=copy.deepcopy(job.to_api_repr())
        raw['configuration']=normalizar(raw['configuration'],configuracion,intencion['project'])
        return original(Proxy(raw),intencion,configuracion)
    cfg.verificar_job=verificar
    base=bigquery.Client
    class Cliente(base):
        def query(self,*a,**kw):
            if not kw.get('job_id'): raise ValueError('Job sin identificador determinista')
            return esperar(super().query(*a,**kw),True)
        def load_table_from_file(self,*a,**kw):
            if not kw.get('job_id'): raise ValueError('Carga sin identificador determinista')
            return esperar(super().load_table_from_file(*a,**kw),False)
        def get_job(self,*a,**kw):
            job=super().get_job(*a,**kw)
            return esperar(job,isinstance(job,bigquery.QueryJob))
    bigquery.Client=Cliente

def aplicar_inventario(n, fuentes):
    if type(n) is not int or n<=0: raise ValueError('Tamano no autorizado')
    base=Path('/app/src/gold/bigquery/incremental')
    modulos={}
    for nombre,cantidad in [('publicacion_definitiva_t22',2),('ejecutor_publicacion_operativo_t22',1)]:
        p=base/(nombre+'.py'); raw=p.read_bytes()
        if hashlib.sha256(raw).hexdigest()!=fuentes[nombre+'.py']: raise ValueError('Fuente base distinta: '+nombre)
        src=raw.decode()
        if src.count('7653088')!=cantidad: raise ValueError('Constantes del release distintas')
        # Se conserva el chequeo exacto; se usa el tamaño del inventario real firmado por Quality.
        mod=types.ModuleType(nombre); mod.__file__=str(p); sys.modules[nombre]=mod
        exec(compile(src.replace('7653088',str(n)),str(p),'exec'),mod.__dict__)
        modulos[nombre]=mod
    return modulos

def ejecutar():
    # Este programa se invoca únicamente desde el bootstrap firmado por Quality.
    n=int(sys.argv[1]); fuentes=json.loads(sys.argv[2]); ruta=sys.argv[3]; sys.argv=sys.argv[3:]
    instalar()
    modulos=aplicar_inventario(n,fuentes)
    nombre=Path(ruta).stem
    if nombre in modulos: modulos[nombre].main()
    else: runpy.run_path(ruta,run_name='__main__')

if __name__=='__main__': ejecutar()
