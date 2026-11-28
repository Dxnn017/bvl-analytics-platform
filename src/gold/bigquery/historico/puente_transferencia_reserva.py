"""Local candidate protocol. No cloud client or operational authorization."""
import hashlib
import json
import re
from pathlib import Path

PRODUCTOS = {'mercado_valor_diario', 'actividad_sab_diaria', 'empresa_trimestre'}
LOCK = 'gs://bvl26-control-7f3a9c/locks/bigquery/gold_analytics.lock'
PREFIX = 'gs://bvl26-gold-7f3a9c/bigquery_transfer/'

def exigir(ok, mensaje):
    if not ok:
        raise ValueError(mensaje)

def sha(b):
    return hashlib.sha256(b).hexdigest()

def canon(d):
    return json.dumps(d, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()

def identidad(s):
    exigir(isinstance(s,str) and re.fullmatch(r'[A-Za-z0-9_]{1,80}',s), 'Identificador incompatible')
    return s

def verificar_bytes(ref, datos, generacion):
    exigir(type(datos) is bytes and type(ref['size_bytes']) is int and ref['size_bytes'] > 0, 'Objeto incompatible')
    exigir(isinstance(generacion,str) and re.fullmatch(r'[1-9][0-9]*',generacion) and generacion == ref['generation'], 'Generacion incompatible')
    exigir(len(datos)==ref['size_bytes'] and sha(datos)==ref['sha256'], 'Integridad incompatible')
    return datos

def plan_fuentes(snapshot):
    exigir(snapshot['status']=='LOCAL_DOCUMENTARY_CANDIDATE' and snapshot['execution_authorized'] is False and snapshot['bigquery_write_authorized'] is False, 'Alcance incompatible')
    exigir(set(snapshot['products'])==PRODUCTOS, 'Productos incompatibles')
    version=snapshot['version_id']
    exigir(re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]{0,199}',version), 'Version incompatible')
    refs=[]
    for p, d in sorted(snapshot['products'].items()):
        pref=f'gs://bvl26-gold-7f3a9c/versions/{p}/version={version}/'
        for f in d['files']:
            uri=f['uri']; exigir(uri.startswith(pref), 'Ruta no oficial')
            suf=uri[len(pref):]
            periodo=r'trimestre=[1-4]' if p=='empresa_trimestre' else r'mes=(?:[1-9]|1[0-2])'
            exigir(re.fullmatch(r'anio=[0-9]{4}/'+periodo+r'/part-[0-9]+\.parquet',suf), 'Ruta incompatible')
            exigir(type(f['size_bytes']) is int and f['size_bytes']>0 and re.fullmatch(r'[a-f0-9]{64}',f['sha256']) and re.fullmatch(r'[1-9][0-9]*',f['generation']), 'Referencia incompatible')
            refs.append(dict(f,product=p))
    exigir(len(refs)==len({f['uri'] for f in refs})==192, 'Inventario incompatible')
    exigir(sum(f['records_count'] for f in refs)==110199, 'Conteo incompatible')
    return refs

def plan_transferencia(raiz, batch_id, inventarios):
    identidad(batch_id); raiz=Path(raiz).resolve()
    exigir(set(inventarios)==PRODUCTOS,'Inventario incompleto')
    salida=[]
    for p, archivos in sorted(inventarios.items()):
        exigir(bool(archivos),'Producto vacio')
        for f in archivos:
            rel=f['relative_path']
            exigir(isinstance(rel,str) and rel.startswith(p+'/') and all(re.fullmatch(r'[A-Za-z0-9_.=-]+',s) and s not in ('.','..') for s in rel.split('/')) and rel.endswith('.parquet'),'Ruta transferencia incompatible')
            ruta=raiz/rel
            exigir(ruta.resolve()==ruta and ruta.is_file(),'Archivo no canonico')
            b=ruta.read_bytes()
            exigir(len(b)==f['size_bytes'] and len(b)>0 and sha(b)==f['sha256'],'Transferencia alterada')
            salida.append({'relative_path':rel,'uri':PREFIX+'batch_id='+batch_id+'/'+rel,'sha256':sha(b),'size_bytes':len(b)})
    exigir(len(salida)==len({f['uri'] for f in salida}),'Destino duplicado')
    return salida

class ConflictoReserva(ValueError): pass

class AlmacenSimulado:
    """In-memory conditional store; deliberately not a GCS implementation."""
    def __init__(self): self.objetos={}; self.secuencia=0
    def crear(self,uri,datos,*,if_generation_match):
        if if_generation_match!=0 or uri in self.objetos: raise ConflictoReserva('Precondicion 412')
        self.secuencia+=1; g=str(self.secuencia); self.objetos[uri]=(datos,g); return g
    def leer(self,uri): return self.objetos[uri]
    def eliminar(self,uri,*,if_generation_match):
        if uri not in self.objetos or self.objetos[uri][1]!=if_generation_match: raise ConflictoReserva('Precondicion 412')
        del self.objetos[uri]

def adquirir_simulado(almacen,batch_id,run_id,version):
    exigir(type(almacen) is AlmacenSimulado,'Solo simulacion local')
    cuerpo=canon({'batch_id':identidad(batch_id),'run_id':identidad(run_id),'version':version})
    g=almacen.crear(LOCK,cuerpo,if_generation_match=0)
    return {'generation':g,'sha256':sha(cuerpo)}

def liberar_simulado(almacen,token,*,jobs_activos,estado_confirmado):
    exigir(type(almacen) is AlmacenSimulado,'Solo simulacion local')
    exigir(jobs_activos is False and estado_confirmado is True,'Liberacion no segura')
    b,g=almacen.leer(LOCK)
    exigir(g==token['generation'] and sha(b)==token['sha256'],'Reserva ajena')
    almacen.eliminar(LOCK,if_generation_match=g)

def exigir_autorizacion_operativa(*args,**kwargs):
    raise PermissionError('Transferencia y reserva cloud no autorizadas')
