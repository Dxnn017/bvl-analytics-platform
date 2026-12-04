import csv
import io
import json
import asyncio
from urllib.parse import urlsplit


class Cliente:
    """Envía una petición HTTP al ASGI real en el mismo proceso."""
    def __init__(self, app):
        self.app = app

    def request(self, url, method, headers=None, content=b""):
        parts = urlsplit(url)
        scope = dict(type="http", method=method, scheme="http", path=parts.path,
                     raw_path=parts.path.encode(), query_string=parts.query.encode(),
                     headers=[(k.lower().encode(),v.encode()) for k,v in (headers or {}).items()],
                     root_path="", http_version="1.1", server=("localhost",8000), client=("localhost",1234))
        messages = []
        async def receive():
            return dict(type="http.request",body=content.encode() if isinstance(content,str) else content,more_body=False)
        async def send(message):
            messages.append(message)
        asyncio.run(self.app(scope,receive,send))
        self.status_code = messages[0]["status"]
        self.body = b"".join(m.get("body",b"") for m in messages)
        return self

    def json(self):
        return json.loads(self.body)

    def get(self,url):
        return self.request(url,"GET")

    def post(self,url,**kw):
        return self.request(url,"POST",**kw)

from scripts.integration.api import crear_app
from scripts.integration.cargas import CAMPOS


def test_recepcion_y_trazabilidad(tmp_path, monkeypatch, proyecto):
    monkeypatch.setenv("BVL_RECEPCION_DIR",str(tmp_path/"entrada"))
    monkeypatch.setenv("BVL_AUDITORIA_COTIZACIONES",str(tmp_path))
    client = Cliente(crear_app())
    headers = {"X-BVL-Local":"1"}
    fila = ["02/07/2024","SIM0","Prueba","01/07/2024",100,101,100,102,99,101,2000,"02/07/2024"]
    text = io.StringIO()
    writer = csv.writer(text)
    writer.writerows([CAMPOS,fila])
    url = "/api/lotes?nombre=prueba.csv"
    antes = client.get("/api/resumen?version=v1&horizonte=5").json()
    lote = client.post(url,content=text.getvalue(),headers=headers).json()
    assert lote["estado"] == "Validado" and lote["informe"]["muestra"]["SIM0"] == [["2024-07-02",101]]
    solicitud = f"/api/lotes/{lote['run_id']}/solicitar"
    primera = client.post(solicitud,headers=headers).json()
    assert primera["estado"] == "Solicitado"
    assert client.post(solicitud,headers=headers).json()["solicitado"] == primera["solicitado"]
    repetido = client.post(url,content=text.getvalue(),headers=headers).json()
    assert repetido["repetido"] and repetido["run_id"] == lote["run_id"]
    writer.writerow(fila)
    invalido = client.post(url,content=text.getvalue(),headers=headers).json()
    assert invalido["estado"] == "Rechazado" and invalido["informe"]["duplicados"] == 1
    assert client.post(f"/api/lotes/{invalido['run_id']}/solicitar",headers=headers).status_code == 409
    assert client.get("/api/resumen?version=v1&horizonte=5").json() == antes
    assert all(r["silver"] is None for r in client.get("/api/lotes").json()["lotes"])
    original=json.dumps([{"Resultado":[dict(zip(CAMPOS,fila))]}])
    smv=client.post("/api/lotes?nombre=smv.json",content=original,headers=headers).json()
    bandeja=tmp_path/"bandeja"
    bandeja.mkdir()
    monkeypatch.setenv("BVL_BANDEJA_SMV_LOCAL",str(bandeja))
    enviar=f"/api/lotes/{smv['run_id']}/solicitar"
    assert client.post(enviar,headers=headers).json()["estado"]=="Entregado"
    assert client.post(enviar,headers=headers).json()["estado"]=="Entregado"
    assert [p.read_bytes() for p in bandeja.iterdir()] == [original.encode()]
    informe=dict(run="silver-prueba", estado="STAGING_VALIDADO_NO_PUBLICADO",fecha_utc="2024-07-04",
                 fuente=f"/datalake/bvl/bronze/smv/cotizaciones/ingestion_date=2024-07-03/cotizaciones_{smv['sha']}.json",
                 filas_lote=1,nuevas=1,corregidas=0,repetidas_lote=0,sin_cambio=0)
    (tmp_path/"cotizaciones_prueba.json").write_text(json.dumps(informe))
    estado=client.get("/api/lotes").json()["lotes"]
    assert [r["run_id"] for r in estado if r["silver"]] == [smv["run_id"]]
    gold=client.get("/api/empresas?fecha=2024-05-02").json()
    assert len(gold["empresas"])==9 and len(gold["sab"])==2


def test_invalido_no_publica(tmp_path,monkeypatch):
    monkeypatch.setenv("BVL_RECEPCION_DIR",str(tmp_path))
    client=Cliente(crear_app())
    headers={"X-BVL-Local":"1"}
    response=client.post("/api/lotes?nombre=registro.csv",headers=headers,content="x,y\n1,2")
    assert response.json()["estado"]=="Rechazado"
    monkeypatch.setenv("DATA_BACKEND","bigquery")
    assert client.post("/api/lotes?nombre=registro.csv",headers=headers,content=b"").status_code==403
