"""Sesion supervisada para la carga historica real.

Sin politica independiente ratificada no se construyen
clientes autenticados ni se ejecutan operaciones cloud.
"""

import hashlib
import json
import os
import subprocess

from copy import deepcopy
from datetime import datetime, timezone
from pathlib import Path

import politica_operativa_quality as politica_quality

from google.auth import impersonated_credentials
from google.cloud import storage, bigquery
from google.api_core.exceptions import NotFound

from control_ejecucion_historica import (
    PROJECT,
    REGION,
    ACCOUNT,
    PRODUCTS,
    digest,
    require,
    validate_authorization,
)

from identidad_operativa import (
    TOKEN_LIFETIME,
    SCOPES,
    validar_identidad_fuente,
    validar_alcance,
)

from adaptador_gcs_historico import (
    GCSHistoricoCandidato,
    validar_ruta_lectura,
)

from orquestador_historico_local import (
    preparar_contexto,
    planificar_staging,
    cargar_contratos_exactos,
)

from puente_transferencia_reserva import (
    LOCK,
    canon,
    plan_transferencia,
)

from ejecutor_historico_candidato import ROWS


BATCH = "bq_hist_20261128_067ad9ef"

MATERIALIZACION_SHA = (
    "5631ec62bbc80cc6460b1edb43dc1848"
    "b7156c9fa4437b962d61b678a2b9f6dd"
)

INVENTARIO_SHA = (
    "9b97eb4e131bbba7bd9980d32304c47"
    "c84f2116407e6243b4115cdac0b3ad21a"
)

# Valores pendientes de ratificacion independiente.
# No se aceptan desde argumentos ordinarios del operador.
# El commit se ratifica exclusivamente mediante una
# politica externa firmada, posterior al commit Git.


def sha(datos):

    return hashlib.sha256(datos).hexdigest()


def escribir_exclusivo(ruta, documento):

    contenido = canon(documento)

    with Path(ruta).open("xb") as f:

        f.write(contenido)
        f.flush()
        os.fsync(f.fileno())

    fd = os.open(
        str(Path(ruta).parent),
        os.O_RDONLY | os.O_DIRECTORY,
    )

    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def exigir_politica_ratificada():

    require(
        politica_quality.QUALITY_KEY_SHA256_RATIFICADO
        is not None,
        "QUALITY_KEY_NO_RATIFICADA"
    )



def cargar_materializacion(directorio):

    raiz = Path(directorio).resolve(strict=True)

    raw = (
        raiz / "materializacion.json"
    ).read_bytes()

    require(
        sha(raw) == MATERIALIZACION_SHA,
        "Materializacion alterada"
    )

    evidencia = json.loads(raw)

    require(
        evidencia["batch_id"] == BATCH
        and evidencia["source_rows"] == 110199
        and evidencia["source_files"] == 192
        and evidencia["transfer_files"] == 9
        and evidencia["execution_authorized"] is False,
        "Materializacion incompatible"
    )

    raw_inv = (
        raiz / "inventario_transferencia_propuesto.json"
    ).read_bytes()

    require(
        sha(raw_inv) == INVENTARIO_SHA,
        "Inventario propuesto alterado"
    )

    inventario = json.loads(raw_inv)

    propuestos = plan_transferencia(
        raiz / "transferencia",
        BATCH,
        evidencia["materialization"]["inventory_local"],
    )

    require(
        propuestos == inventario
        and len(propuestos) == 9,
        "Transferencia fisica incompatible"
    )

    require(
        sum(p["size_bytes"] for p in propuestos)
        == 7701966,
        "Tamano total incompatible"
    )

    snapshot = json.loads(
        (
            raiz / "snapshot_gold_reconstruido.json"
        ).read_bytes()
    )

    require(
        digest(snapshot)
        == evidencia["snapshot_sha256"],
        "Snapshot incompatible"
    )

    return raiz, snapshot, propuestos


class GCSHistoricoReal(GCSHistoricoCandidato):

    def __init__(self, cliente, sesion):

        exigir_politica_ratificada()

        require(
            isinstance(cliente, storage.Client),
            "Cliente GCS incompatible"
        )

        self.cliente = cliente
        self.sesion = sesion

    def _blob(self, uri, generation=None):

        self.sesion.revalidar()

        validar_ruta_lectura(uri)

        return super()._blob(
            uri,
            generation,
        )

    def liberar(self, *args, **kwargs):

        raise PermissionError(
            "Liberacion reservada al cierre supervisado"
        )


class SesionHistorica:

    def __init__(
        self,
        *,
        raiz_repo,
        directorio,
        run_id,
        attempt_id,
        authorization,
        signature,
        quality_key,
        source_credentials,
        politica_path,
        politica_signature_path,
        politica_key_path,
    ):

        exigir_politica_ratificada()

        self.repo = Path(raiz_repo).resolve(strict=True)

        self.raiz, self.snapshot, self.propuestos = (
            cargar_materializacion(directorio)
        )

        commit = subprocess.check_output(
            ["git", "rev-parse", "HEAD"],
            cwd=self.repo,
            text=True,
        ).strip()

        self.commit = commit

        self.politica_path = Path(
            politica_path
        ).resolve(strict=True)

        self.politica_signature_path = Path(
            politica_signature_path
        ).resolve(strict=True)

        self.politica_key_path = Path(
            politica_key_path
        ).resolve(strict=True)

        self.politica = (
            politica_quality.validar_politica_operativa(
                self.politica_path,
                self.politica_signature_path,
                self.politica_key_path,
                commit=self.commit,
            )
        )

        require(
            self.politica["signature_verified"] is True,
            "Politica operativa no verificada"
        )

        require(
            sha(quality_key)
            == self.politica["quality_key_sha256"],
            "Clave de autorizacion distinta de Quality"
        )

        require(
            not subprocess.check_output(
                ["git", "status", "--porcelain",
                 "--untracked-files=no"],
                cwd=self.repo,
                text=True,
            ).strip(),
            "Repositorio operativo alterado"
        )

        self.authorization = authorization
        self.signature = signature
        self.quality_key = quality_key

        self.policy_sha256 = (
            self.politica["policy_sha256"]
        )

        self.trusted_quality_sha256 = (
            self.politica["quality_key_sha256"]
        )

        self.contexto = preparar_contexto(
            self.snapshot,
            commit,
            BATCH,
            run_id,
            attempt_id,
            authorization,
            signature,
            quality_key,
            self.trusted_quality_sha256,
            datetime.now(timezone.utc),
        )

        self.scope = self.contexto["scope"]

        validar_alcance(
            self.snapshot,
            self.scope,
            commit,
            BATCH,
            run_id,
            attempt_id,
        )

        self.contratos = cargar_contratos_exactos(
            self.repo
        )

        validar_identidad_fuente(
            source_credentials
        )

        self.revalidar()

        credenciales = (
            impersonated_credentials.Credentials(
                source_credentials=source_credentials,
                target_principal=ACCOUNT,
                target_scopes=list(SCOPES),
                lifetime=TOKEN_LIFETIME,
            )
        )

        require(
            credenciales.service_account_email == ACCOUNT,
            "Cuenta impersonada incompatible"
        )

        self._credenciales = credenciales

        self.storage = storage.Client(
            project=PROJECT,
            credentials=credenciales,
        )

        self.bq = bigquery.Client(
            project=PROJECT,
            location=REGION,
            credentials=credenciales,
        )

        self.gcs = GCSHistoricoReal(
            self.storage,
            self,
        )

        self.journal = (
            self.raiz
            / ("operacion_" + attempt_id)
        )

    def revalidar(self):

        exigir_politica_ratificada()

        commit_actual = subprocess.check_output(
            ["git", "rev-parse", "HEAD"],
            cwd=self.repo,
            text=True,
        ).strip()

        require(
            commit_actual == self.commit,
            "Commit operativo modificado"
        )

        require(
            not subprocess.check_output(
                ["git", "status", "--porcelain",
                 "--untracked-files=no"],
                cwd=self.repo,
                text=True,
            ).strip(),
            "Repositorio operativo alterado"
        )

        politica_actual = (
            politica_quality.validar_politica_operativa(
                self.politica_path,
                self.politica_signature_path,
                self.politica_key_path,
                commit=self.commit,
            )
        )

        require(
            politica_actual["policy_sha256"]
            == self.policy_sha256,
            "Politica operativa sustituida"
        )

        require(
            politica_actual["quality_key_sha256"]
            == self.trusted_quality_sha256,
            "Clave Quality sustituida"
        )

        require(
            digest(self.scope)
            == self.contexto["scope_sha256"],
            "Alcance alterado"
        )

        require(
            all(
                self.scope.get(campo) == valor
                for campo, valor in
                politica_actual["scope"].items()
                if campo in self.scope
            ),
            "Alcance distinto de politica Quality"
        )

        evidencia = validate_authorization(
            self.authorization,
            self.signature,
            self.quality_key,
            self.trusted_quality_sha256,
            self.scope,
            "STAGING",
            datetime.now(timezone.utc),
        )

        require(
            evidencia["authorization_sha256"]
            == self.contexto[
                "staging_authorization_sha256"
            ],
            "Autorizacion sustituida"
        )

    def renovar_credenciales(self):

        """Renovacion explicita; no reenvia jobs."""

        from datetime import timedelta
        from google.auth.transport.requests import Request

        self.revalidar()

        cred = self._credenciales

        require(
            cred.service_account_email == ACCOUNT,
            "Identidad de renovacion incompatible"
        )

        now = datetime.now(timezone.utc)

        vencimiento = cred.expiry

        if vencimiento is not None:

            if vencimiento.tzinfo is None:

                vencimiento = vencimiento.replace(
                    tzinfo=timezone.utc
                )

        renovar = (
            not cred.valid
            or vencimiento is None
            or vencimiento <= now + timedelta(seconds=120)
        )

        if renovar:

            # No capturar un fallo para reintentar
            # automaticamente una operacion de datos.
            cred.refresh(Request())

        require(
            cred.valid
            and cred.expiry is not None
            and cred.service_account_email == ACCOUNT,
            "Renovacion no confirmada"
        )

        expiracion = cred.expiry

        if expiracion.tzinfo is None:

            expiracion = expiracion.replace(
                tzinfo=timezone.utc
            )

        require(
            expiracion > datetime.now(timezone.utc),
            "Credencial expirada"
        )

        self.revalidar()

        return {
            "service_account": ACCOUNT,
            "renewed": renovar,
            "expires_at_utc": expiracion.isoformat(),
            "automatic_job_retry": False,
        }

    def verificar_current(self):

        referencias = [
            x["current_registry"]
            for x in self.snapshot[
                "origenes_candidatos"
            ].values()
        ]

        require(
            len(referencias) == 3
            and all(
                r == referencias[0]
                for r in referencias
            ),
            "Registry incompatible"
        )

        self.gcs.verificar_vigente(
            referencias[0]
        )

    def verificar_reserva(self, token):

        require(
            token["uri"] == LOCK,
            "Reserva incompatible"
        )

        cuerpo = canon({
            "batch_id": BATCH,
            "run_id": self.scope["run_id"],
            "attempt_id": self.scope["attempt_id"],
            "version": self.scope["gold_version"],
            "service_account": ACCOUNT,
        })

        require(
            self.gcs.verificar_vigente(token)
            == cuerpo,
            "Reserva ajena"
        )

    def transferir_nuevo_intento(self):

        self.revalidar()

        # El directorio no se reutiliza automaticamente
        # si una adquisicion o transferencia resulta incierta.
        self.journal.mkdir(
            mode=0o700,
            exist_ok=False,
        )

        escribir_exclusivo(
            self.journal / "intencion_reserva.json",
            {
                "scope": self.scope,
                "scope_sha256":
                    self.contexto["scope_sha256"],
            },
        )

        self.verificar_current()

        self.revalidar()

        token = self.gcs.adquirir(
            BATCH,
            self.scope["run_id"],
            self.scope["attempt_id"],
            self.scope["gold_version"],
        )

        escribir_exclusivo(
            self.journal / "reserva.json",
            token,
        )

        inventario = []

        for i, propuesta in enumerate(
            self.propuestos
        ):

            self.revalidar()

            self.verificar_reserva(token)

            ruta = (
                self.raiz / "transferencia"
                / propuesta["relative_path"]
            )

            datos = ruta.read_bytes()

            ref = {
                k: propuesta[k]
                for k in (
                    "uri",
                    "size_bytes",
                    "sha256",
                )
            }

            escribir_exclusivo(
                self.journal
                / f"intencion_transferencia_{i}.json",
                ref,
            )

            self.revalidar()

            remoto = self.gcs.crear_transferencia(
                ref,
                datos,
                BATCH,
            )

            escribir_exclusivo(
                self.journal
                / f"transferencia_{i}.json",
                remoto,
            )

            inventario.append(remoto)

        self.verificar_reserva(token)
        self.gcs.verificar_inventario(inventario)
        self.verificar_current()

        resultado = {
            "scope_sha256":
                self.contexto["scope_sha256"],
            "lock": token,
            "inventory": inventario,
            "inventory_sha256":
                digest(sorted(
                    inventario,
                    key=lambda r: r["uri"],
                )),
        }

        escribir_exclusivo(
            self.journal / "transferencia_completa.json",
            resultado,
        )

        return resultado

    def verificar_transferencia(self, transferencia):

        require(
            transferencia["scope_sha256"]
            == self.contexto["scope_sha256"],
            "Transferencia de otro intento"
        )

        refs = transferencia["inventory"]

        require(
            len(refs) == 9
            and len({r["uri"] for r in refs}) == 9,
            "Inventario remoto incompleto"
        )

        esperado = {
            r["uri"]: (
                r["sha256"],
                r["size_bytes"],
            )
            for r in self.propuestos
        }

        observado = {
            r["uri"]: (
                r["sha256"],
                r["size_bytes"],
            )
            for r in refs
        }

        require(
            esperado == observado,
            "Inventario remoto distinto"
        )

        require(
            digest(sorted(
                refs,
                key=lambda r: r["uri"],
            ))
            == transferencia["inventory_sha256"],
            "Huella de inventario incompatible"
        )

        self.verificar_reserva(
            transferencia["lock"]
        )

        self.gcs.verificar_inventario(refs)

        self.verificar_current()

        return refs

    def cargar_producto(self, producto):

        self.revalidar()

        require(
            producto in PRODUCTS,
            "Producto incompatible"
        )

        transferencia = json.loads(
            (
                self.journal
                / "transferencia_completa.json"
            ).read_bytes()
        )

        inventario = self.verificar_transferencia(
            transferencia
        )

        staging = planificar_staging(
            self.contexto,
            self.contratos,
            inventario,
        )

        plan = staging["plans"][producto]

        config = staging["load_configs"][producto]

        jid = plan["load_job_id"]

        intencion = {
            "job_id": jid,
            "scope_sha256":
                self.contexto["scope_sha256"],
            "inventory_sha256":
                transferencia["inventory_sha256"],
            "configuration": config,
        }

        marcador = (
            self.journal / (jid + ".intent.json")
        )

        self.revalidar()

        try:

            job = self.bq.get_job(
                jid,
                project=PROJECT,
                location=REGION,
                retry=None,
                timeout=60,
            )

            accion = "RECOVERED"

        except NotFound:

            if marcador.exists():

                require(
                    json.loads(marcador.read_bytes())
                    == intencion,
                    "Intencion persistente conflictiva"
                )

                raise RuntimeError(
                    "JOB_INCIERTO_NO_REPRESENTAR: "
                    + jid
                )

            escribir_exclusivo(
                marcador,
                intencion,
            )

            self.verificar_transferencia(
                transferencia
            )

            sdk_config = (
                bigquery.LoadJobConfig.from_api_repr(
                    deepcopy(config)
                )
            )

            require(
                sdk_config.source_format == "PARQUET"
                and sdk_config.write_disposition
                == "WRITE_EMPTY",
                "Configuracion de carga incompatible"
            )

            self.revalidar()

            job = self.bq.load_table_from_uri(
                plan["source_uris"],
                plan["staging"],
                job_id=jid,
                project=PROJECT,
                location=REGION,
                job_config=sdk_config,
                retry=None,
                timeout=60,
            )

            accion = "SUBMITTED"

        raw = job.to_api_repr()

        require(
            raw["jobReference"] == {
                "projectId": PROJECT,
                "location": REGION,
                "jobId": jid,
            },
            "Identidad de job incompatible"
        )

        observado = raw["configuration"]["load"]

        require(
            all(
                observado.get(k) == v
                for k, v in config["load"].items()
            ),
            "Configuracion remota incompatible"
        )

        if marcador.exists():

            require(
                json.loads(marcador.read_bytes())
                == intencion,
                "Intencion persistente incompatible"
            )

        else:

            escribir_exclusivo(
                marcador,
                intencion,
            )

        estado = raw["status"]["state"]

        if estado != "DONE":

            return {
                "action": accion,
                "product": producto,
                "job_id": jid,
                "status": estado,
                "confirmed": False,
            }

        require(
            not raw["status"].get("errorResult")
            and not raw["status"].get("errors"),
            "Job fallido o con errores"
        )

        require(
            int(
                raw["statistics"]["load"]["outputRows"]
            ) == ROWS[producto],
            "Conteo de carga incompatible"
        )

        self.verificar_transferencia(
            transferencia
        )

        return {
            "action": accion,
            "product": producto,
            "job_id": jid,
            "status": "DONE",
            "confirmed": True,
            "job": raw,
            "final_publication_authorized": False,
        }

    def cargar_productos(self):

        resultados = {}

        for producto in PRODUCTS:

            resultado = self.cargar_producto(
                producto
            )

            resultados[producto] = resultado

            if resultado["confirmed"] is not True:

                break

        return resultados
