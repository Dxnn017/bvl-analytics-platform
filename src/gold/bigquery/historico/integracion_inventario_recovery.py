"""Integracion candidata del inventario independiente.

No autoriza cargas, consultas SQL ni liberacion de reservas.
"""
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
import autorizacion_recuperacion_independiente as auth
import politica_operativa_quality as quality
from control_ejecucion_historica import PROJECT, REGION, ACCOUNT, digest, require, pin, utc, canonical, job_id, PRODUCTS
from inventario_independiente_jobs import InventarioRemoto

from identidad_recovery_auditora import (
    AuditorJobs,
    RECOVERY_ACCOUNT,
)
from sesion_cloud_historica import escribir_exclusivo
from puente_transferencia_reserva import LOCK
SCHEMA = 'BVL-BQ-RECOVERY-INVENTORY-CANDIDATE-v2'
PURPOSE = 'INDEPENDENT_JOB_INVENTORY_READ_ONLY'
INVENTORY_CONTRACT_RATIFIED = False

def sha(datos):
    return hashlib.sha256(datos).hexdigest()

def construir_alcance(scope_original, recovery_scope_sha256, journal_inventory_sha256, token, expected_ids, window_start, window_end):
    pin(recovery_scope_sha256)
    pin(journal_inventory_sha256)
    require(scope_original['project'] == PROJECT and scope_original['region'] == REGION and (scope_original['service_account'] == ACCOUNT), 'Alcance original incompatible')
    require(token['uri'] == LOCK, 'Reserva incompatible')
    require(isinstance(token['generation'], str) and token['generation'].isdigit() and (int(token['generation']) > 0), 'Generacion incompatible')
    pin(token['sha256'])
    ids = sorted(expected_ids)
    require(bool(ids) and len(ids) == len(set(ids)), 'Inventario esperado incompatible')
    import re
    require(all((re.fullmatch('bvl_hist_[a-f0-9]{64}', jid) for jid in ids)), 'Identificador esperado incompatible')
    require(utc(window_start) < utc(window_end), 'Ventana temporal incompatible')
    return {'project': PROJECT, 'region': REGION, 'historical_service_account': ACCOUNT, 'batch_id': scope_original['batch_id'], 'run_id': scope_original['run_id'], 'attempt_id': scope_original['attempt_id'], 'original_scope_sha256': digest(scope_original), 'recovery_scope_sha256': recovery_scope_sha256, 'journal_inventory_sha256': journal_inventory_sha256, 'lock_uri': LOCK, 'lock_generation': token['generation'], 'lock_sha256': token['sha256'], 'expected_job_ids': ids, 'window_start_utc': window_start, 'window_end_utc': window_end, 'auditor_service_account': RECOVERY_ACCOUNT, 'recovery_authorization_contract_sha256': auth.CONTRATO_AUTH_SHA256}

def validar_documento(documento, alcance, now):
    require(set(documento) == {'schema_version', 'purpose', 'scope', 'not_before_utc', 'expires_at_utc'}, 'Documento inventario incompatible')
    require(documento['schema_version'] == SCHEMA and documento['purpose'] == PURPOSE, 'Proposito inventario incompatible')
    require(canonical(documento['scope']) == canonical(alcance), 'Alcance inventario alterado')
    inicio, fin = auth.intervalo(documento)
    require(now.tzinfo is not None and inicio <= now < fin, 'Autorizacion inventario vencida')
    require(utc(alcance['window_end_utc']) <= now, 'Ventana de inventario futura')

def verificar_firma(raw, firma, pem, alcance):
    clave = quality.QUALITY_KEY_SHA256_ACREDITADO

    require(
        sha(pem) == clave,
        'Clave Quality no acreditada',
    )

    from verificar_firma_quality import verificar_firma_ecdsa
    verificar_firma_ecdsa(raw, firma, pem)
    documento = auth.leer(raw)
    validar_documento(documento, alcance, datetime.now(timezone.utc))
    return {'authorization_sha256': sha(raw), 'signature_sha256': sha(firma), 'scope_sha256': digest(alcance), 'signature_verified': True, 'execution_authorized': False}

def ids_minimos(scope):
    operaciones = ['load_' + producto for producto in PRODUCTS]
    operaciones.append('confirm_historical')
    return {job_id(scope, operacion) for operacion in operaciones}

def leer_intenciones(journal, scope):
    journal = Path(journal)
    require(journal.is_dir() and (not journal.is_symlink()), 'Journal no disponible')
    ids = set()
    for ruta in sorted(journal.glob('*.intent.json')):
        require(ruta.is_file() and (not ruta.is_symlink()), 'Intencion no canonica')
        documento = auth.leer(ruta.read_bytes())
        jid = documento['job_id']
        require(ruta.name == jid + '.intent.json', 'Identificador de intencion distinto')
        require(documento['scope_sha256'] == digest(scope), 'Intencion de otro alcance')
        require(jid not in ids, 'Intencion duplicada')
        ids.add(jid)
    return ids

def evaluar_plan(scope, expected_ids, journal_ids):
    esperados = set(expected_ids)
    require(ids_minimos(scope) <= esperados, 'Plan sin identificadores historicos minimos')
    require(set(journal_ids) <= esperados, 'Journal contiene jobs fuera del plan firmado')



class AuditorAutorizado:
    """Lecturas condicionadas a autorizacion INVENTORY vigente."""

    def __init__(self, auditor, verificar):

        require(
            isinstance(auditor, AuditorJobs),
            "Auditor incompatible",
        )

        self._auditor = auditor
        self._verificar = verificar

    def get_job(self, *args, **kwargs):

        self._verificar()

        resultado = self._auditor.get_job(
            *args,
            **kwargs,
        )

        self._verificar()

        return resultado

    def list_jobs(self, **kwargs):

        self._verificar()

        listado = self._auditor.list_jobs(
            **kwargs
        )

        self._verificar()

        verificar = self._verificar

        class ListadoAutorizado:

            @property
            def pages(self):

                paginas = iter(listado.pages)

                while True:

                    verificar()

                    try:

                        pagina = next(paginas)

                    except StopIteration:

                        verificar()
                        break

                    verificar()

                    for_job = []

                    for job in pagina:

                        verificar()
                        for_job.append(job)

                    verificar()

                    yield for_job

        return ListadoAutorizado()

def integrar_inventario(sesion, cliente_auditor, *, raw_authorization, signature, pem_quality):
    sesion.revalidar()

    require(
        isinstance(cliente_auditor, AuditorJobs)
        and cliente_auditor is sesion.auditor,
        'Auditor no vinculado a sesion Recovery',
    )

    require(
        pem_quality == sesion.documentos['pem_quality'],
        'Clave auditora distinta de Recovery',
    )
    documento = auth.leer(raw_authorization)
    declarado = documento['scope']
    journal_ids = leer_intenciones(sesion.journal, sesion.scope)
    alcance = construir_alcance(sesion.scope, sesion.recovery_scope_sha256, sesion.inventario['inventory_sha256'], sesion.token, declarado['expected_job_ids'], declarado['window_start_utc'], declarado['window_end_utc'])
    evidencia_auth = verificar_firma(raw_authorization, signature, pem_quality, alcance)
    evaluar_plan(sesion.scope, alcance['expected_job_ids'], journal_ids)
    require(
        utc(alcance['window_start_utc'])
        <= datetime.fromisoformat(
            sesion.evidencia_autorizacion[
                'historical_validity_start'
            ]
        ),
        'Ventana auditora incompleta al inicio',
    )

    require(
        utc(alcance['window_end_utc'])
        >= datetime.fromisoformat(
            sesion.evidencia_autorizacion[
                'historical_validity_end'
            ]
        ),
        'Ventana auditora incompleta al cierre',
    )

    cliente_auditor._prevalidar()

    def verificar_inventario_vigente():

        sesion.revalidar()

        actual = verificar_firma(
            raw_authorization,
            signature,
            pem_quality,
            alcance,
        )

        require(
            actual == evidencia_auth,
            "Autorizacion INVENTORY sustituida",
        )

    auditor_autorizado = AuditorAutorizado(
        cliente_auditor,
        verificar_inventario_vigente,
    )

    lector = InventarioRemoto(
        auditor_autorizado,
        sesion,
    )
    informe = lector.observar(inicio=utc(alcance['window_start_utc']), fin=utc(alcance['window_end_utc']), expected_ids=set(alcance['expected_job_ids']), journal_ids=journal_ids)
    sesion.revalidar()
    verificar_firma(raw_authorization, signature, pem_quality, alcance)
    documento_salida = {'schema_version': 'BVL-BQ-RECOVERY-INVENTORY-EVIDENCE-v1', 'scope': alcance, 'authorization': evidencia_auth, 'inventory': informe, 'auditor_identity_authenticated': True, 'independent_job_inventory_verified': False, 'all_jobs_reconciled': False, 'status': 'STOP_RETAIN_LOCK_REVIEW', 'automatic_retry': False, 'automatic_release': False, 'release_authorized': False, 'execution_authorized': False, 'publication_authorized': False}
    return persistir(sesion.journal, documento_salida)

def persistir(journal, documento):
    require(documento['status'] == 'STOP_RETAIN_LOCK_REVIEW' and documento['execution_authorized'] is False and (documento['release_authorized'] is False) and (documento['automatic_release'] is False) and (documento['independent_job_inventory_verified'] is False), 'Evidencia incompatible')
    huella = digest(documento)
    ruta = Path(journal) / ('inventario_recovery_' + huella + '.json')
    escribir_exclusivo(ruta, {'report': documento, 'report_sha256': huella})
    return {'status': 'STOP_RETAIN_LOCK_REVIEW', 'stage': 'BIGQUERY_HISTORICAL_RECOVERY', 'run_id': documento['scope']['run_id'], 'attempt_id': documento['scope']['attempt_id'], 'batch_id': documento['scope']['batch_id'], 'evidence_refs': [{'path': str(ruta), 'sha256': sha(ruta.read_bytes()), 'size_bytes': ruta.stat().st_size}], 'independent_job_inventory_verified': False, 'all_jobs_reconciled': False, 'automatic_retry': False, 'automatic_release': False, 'release_authorized': False, 'execution_authorized': False, 'publication_authorized': False}
