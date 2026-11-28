"""SDK-shaped candidate, executable only with unittest mocks until authorization gate exists."""
from unittest.mock import Mock
import re
from puente_transferencia_reserva import LOCK, PREFIX, PRODUCTOS, identidad, verificar_bytes, sha, canon


def exigir(ok, msg):
    if not ok:
        raise ValueError(msg)


def generacion(g):
    exigir(type(g) in (int, str) and re.fullmatch(r'[1-9][0-9]*', str(g)), 'Generacion invalida')
    return int(g)




def validar_ruta_lectura(uri):

    exigir(
        isinstance(uri, str)
        and uri.startswith("gs://"),
        "URI invalida"
    )

    partes = uri[5:].split("/", 1)

    exigir(len(partes) == 2, "URI incompleta")

    bucket, nombre = partes

    exigir(
        all(
            re.fullmatch(r"[A-Za-z0-9_.=-]+", p)
            and p not in (".", "..")
            for p in nombre.split("/")
        ),
        "Ruta invalida"
    )

    if bucket == "bvl26-gold-7f3a9c":

        exigir(
            uri.startswith((
                "gs://bvl26-gold-7f3a9c/versions/",
                PREFIX,
            ))
            and "staging" not in nombre.split("/"),
            "Origen Gold prohibido"
        )

    elif bucket == "bvl26-control-7f3a9c":

        if "staging" in nombre.split("/"):

            exigir(
                re.fullmatch(
                    r"authorizations/bigquery/historical/"
                    r"[A-Za-z0-9_]{1,80}/staging/"
                    r"authorization[.](json|sig)",
                    nombre,
                ) is not None,
                "Ruta STAGING Control prohibida"
            )

    else:

        raise ValueError("Bucket no autorizado")

    return uri


class GCSHistoricoCandidato:
    def __init__(self, cliente):
        if not isinstance(cliente, Mock):
            raise PermissionError('Cliente real bloqueado hasta autorizacion operativa')
        self.cliente = cliente

    def _blob(self, uri, generation=None):
        exigir(isinstance(uri, str) and uri.startswith('gs://'), 'URI invalida')
        bucket, name = uri[5:].split('/', 1)
        exigir(bucket in {'bvl26-gold-7f3a9c', 'bvl26-control-7f3a9c'} and all(re.fullmatch(r'[A-Za-z0-9_.=-]+', p) and p not in ('.','..') for p in name.split('/')), 'Ruta invalida')
        return self.cliente.bucket(bucket).blob(name, generation=generation)

    def leer_fijado(self, ref):
        uri = ref['uri']
        validar_ruta_lectura(uri)
        g = generacion(ref['generation'])
        blob = self._blob(uri, g)
        datos = blob.download_as_bytes(if_generation_match=g, checksum='crc32c', retry=None, timeout=60)
        return verificar_bytes(ref, datos, str(blob.generation))

    def verificar_vigente(self, ref):
        blob = self._blob(ref['uri'])
        blob.reload(retry=None, timeout=60)
        exigir(str(blob.generation) == ref['generation'] and blob.size == ref['size_bytes'], 'Objeto vigente incompatible')
        return self.leer_fijado(ref)

    def crear_transferencia(self, ref, datos, batch_id):
        pref = PREFIX + 'batch_id=' + identidad(batch_id) + '/'
        rel = ref['uri'][len(pref):]
        exigir(ref['uri'].startswith(pref) and rel.split('/')[0] in PRODUCTOS and rel.endswith('.parquet'), 'Destino prohibido')
        exigir(type(datos) is bytes and len(datos) > 0 and len(datos) == ref['size_bytes'] and sha(datos) == ref['sha256'], 'Bytes incompatibles')
        blob = self._blob(ref['uri'])
        blob.upload_from_string(datos, content_type='application/octet-stream', if_generation_match=0, checksum='crc32c', retry=None, timeout=60)
        salida = dict(ref, generation=str(generacion(blob.generation)))
        self.verificar_vigente(salida)
        return salida

    def adquirir(self, batch_id, run_id, attempt_id, version):
        exigir(isinstance(version,str) and re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]{0,199}',version), 'Version invalida')
        cuerpo = canon({'batch_id':identidad(batch_id), 'run_id':identidad(run_id), 'attempt_id':identidad(attempt_id), 'version':version, 'service_account':'sa-bvl-bigquery@bvl-analytics-2026.iam.gserviceaccount.com'})
        blob = self._blob(LOCK)
        blob.upload_from_string(cuerpo, content_type='application/json', if_generation_match=0, checksum='crc32c', retry=None, timeout=60)
        token = {'uri':LOCK,'generation':str(generacion(blob.generation)), 'size_bytes':len(cuerpo),'sha256':sha(cuerpo)}
        self.verificar_vigente(token)
        return token

    def liberar(self, token, *, jobs_activos, estado_confirmado):
        exigir(token['uri'] == LOCK and jobs_activos is False and estado_confirmado is True, 'Liberacion no segura')
        self.verificar_vigente(token)
        self._blob(LOCK).delete(if_generation_match=generacion(token['generation']), retry=None, timeout=60)

    def verificar_inventario(self, refs):
        exigir(bool(refs) and len(refs)==len({r['uri'] for r in refs}), 'Inventario vacio o duplicado')
        for ref in refs:
            self.verificar_vigente(ref)


def exigir_autorizacion_operativa(*args, **kwargs):
    raise PermissionError('Pendiente contrato firmado e IAM efectivo')
