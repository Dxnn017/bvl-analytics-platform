"""Adaptador F8: prevalidacion SMV/BVL y recepcion landing, sin publicar Bronze.

Uso exclusivo por un backend autenticado y una cuenta de servicio limitada.
La ruta bucket/prefijo/objeto debe suministrarla la orquestacion aprobada
por Quality; este modulo NO crea manifests ni run_id oficiales.
"""

from pathlib import PurePosixPath

from scripts.ingestion.prevalidar_cotizaciones_lote import validate_bytes


def _ruta_controlada(bucket_name, object_name, allowed_prefix):
    if not isinstance(bucket_name, str) or not bucket_name or '/' in bucket_name or bucket_name.startswith('gs:'):
        raise ValueError('Nombre de bucket invalido')
    if not all(isinstance(x, str) and x for x in (object_name, allowed_prefix)):
        raise ValueError('Ruta de landing no configurada')
    for x in (object_name, allowed_prefix):
        if x.startswith('/') or '\\' in x or '//' in x or any(p in ('.', '..') for p in x.split('/')):
            raise ValueError('Ruta de landing insegura')
    prefix = allowed_prefix.rstrip('/')
    if not prefix or not object_name.startswith(prefix + '/') or not object_name.endswith('.json'):
        raise ValueError('Objeto fuera del prefijo de landing autorizado')
    if PurePosixPath(object_name).name in ('', '.json'):
        raise ValueError('Nombre de objeto invalido')


def recibir_lote(payload, filename, *, storage_client, bucket_name, object_name, allowed_prefix):
    """Valida y guarda *solo* en landing con precondicion create-only (GCS).

    No configura IAM, no ejecuta procesadores, no genera run_id ni publica datos.
    Los errores externos, incluidos HTTP 412 por objeto existente, se propagan
    y NO se interpretan como publicacion exitosa sin comprobacion independiente.
    """
    if not isinstance(filename, str) or not filename.lower().endswith('.json'):
        raise ValueError('La carga debe ser un archivo JSON')
    _ruta_controlada(bucket_name, object_name, allowed_prefix)
    resultado = validate_bytes(payload, filename=filename)
    # BVL nunca debe escribirse bajo una ruta que implique procedencia SMV.
    expected = 'landing/' + resultado['fuente'] + '/'
    if resultado['fuente'] == 'bvl/cotizaciones' and (
        not object_name.startswith(expected) or
        not allowed_prefix.startswith(expected[:-1])
    ):
        raise ValueError('Landing BVL no coincide con la fuente real del contenido')

    blob = storage_client.bucket(bucket_name).blob(object_name)
    blob.upload_from_string(
        payload,
        content_type='application/json',
        if_generation_match=0,
    )
    if blob.generation is None:
        raise RuntimeError('GCS no devolvio la generacion; no confirmar recepcion')
    return {
        'estado': 'LANDING_RECIBIDO_PENDIENTE_BRONZE',
        'fuente': resultado['fuente'],
        'preflight_id': resultado['preflight_id'],
        'sha256': resultado['sha256'],
        'registros_recibidos': resultado['registros_recibidos'],
        'gcs_uri': f'gs://{bucket_name}/{object_name}',
        'generation': str(blob.generation),
        'run_id': None,
        'publicacion_bronze': False,
    }
