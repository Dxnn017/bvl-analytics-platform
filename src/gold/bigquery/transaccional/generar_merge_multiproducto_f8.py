"""MERGE multiproducto candidato, exclusivamente generacion local."""

import hashlib
import itertools
import json
import re

from pathlib import Path

from generar_sql_transaccional import (
    generar_producto,
    BLOQUEO,
    BATCHES,
    CONTROL,
)

from preparador_incremental import (
    cargar_contratos_incrementales,
)


PRODUCTOS = (
    "actividad_sab_diaria",
    "empresa_trimestre",
    "mercado_valor_diario",
)

PREFIJOS = {
    "actividad_sab_diaria": "sab",
    "empresa_trimestre": "empresa",
    "mercado_valor_diario": "mercado",
}

ATTEMPTS = f"`{CONTROL}.incremental_attempt_bindings_v3`"

GROUPS = f"`{CONTROL}.incremental_groups_v3`"

PARAMETROS_COMUNES = {
    "batch_id",
    "run_id",
    "attempt_id",
    "execution_scope_sha256",
}


def exigir(condicion, mensaje):

    if not condicion:
        raise ValueError(mensaje)


def generar_control():

    return BLOQUEO + f"""
-- Ampliacion candidata. No modifica ledger v2.
-- DDL independiente de la transaccion MERGE.

CREATE TABLE IF NOT EXISTS {ATTEMPTS} (
    product STRING NOT NULL,
    batch_id STRING NOT NULL,
    run_id STRING NOT NULL,
    attempt_id STRING NOT NULL,
    execution_scope_sha256 STRING NOT NULL,
    evidence_sha256 STRING NOT NULL,
    finished_at TIMESTAMP NOT NULL
)
CLUSTER BY product, batch_id;

CREATE TABLE IF NOT EXISTS {GROUPS} (
    batch_id STRING NOT NULL,
    run_id STRING NOT NULL,
    attempt_id STRING NOT NULL,
    execution_scope_sha256 STRING NOT NULL,
    products_signature STRING NOT NULL,
    status STRING NOT NULL,
    finished_at TIMESTAMP NOT NULL
)
CLUSTER BY batch_id;
"""


def separar_producto(repo, producto, contrato):

    original = generar_producto(
        repo,
        producto,
        contrato,
    )

    exigir(
        original.startswith(BLOQUEO),
        "Guarda original ausente",
    )

    inicio = "BEGIN TRANSACTION;"
    final = "COMMIT TRANSACTION;"

    exigir(
        original.count(inicio) == 1
        and original.count(final) == 1,
        "Estructura transaccional incompatible",
    )

    previo, resto = original.split(inicio, 1)

    cuerpo, _ = resto.split(final, 1)

    previo = previo[len(BLOQUEO):]

    previo = re.sub(
        r"\bBEGIN\s*$",
        "",
        previo,
    )

    prefijo = PREFIJOS[producto]

    def adaptar(texto):

        texto = re.sub(
            r"\b(delta_batch|metricas_batch)\b",
            lambda m: prefijo + "_" + m.group(1),
            texto,
        )

        texto = re.sub(
            r"(?<!@)@([A-Za-z_][A-Za-z0-9_]*)",
            lambda m: (
                m.group(0)
                if m.group(1) in PARAMETROS_COMUNES
                else "@" + prefijo + "_" + m.group(1)
            ),
            texto,
        )

        return texto

    previo = adaptar(previo)
    cuerpo = adaptar(cuerpo)

    exigir(
        "BEGIN TRANSACTION;" not in cuerpo
        and "COMMIT TRANSACTION;" not in cuerpo,
        "Transaccion anidada",
    )

    return previo, cuerpo


def generar_multiproducto(repo, productos):

    productos = tuple(sorted(productos))

    exigir(
        productos
        and len(productos) == len(set(productos))
        and set(productos) <= set(PRODUCTOS),
        "Productos invalidos",
    )

    contratos = cargar_contratos_incrementales(repo)

    firma_productos = ",".join(productos)

    lista_sql = ", ".join(
        "'" + producto + "'"
        for producto in productos
    )

    cantidad = len(productos)

    previos = []
    cuerpos = []

    for producto in productos:

        previo, cuerpo = separar_producto(
            repo,
            producto,
            contratos[producto],
        )

        previos.append(previo)

        prefijo = PREFIJOS[producto]

        vinculacion = f"""

ASSERT (
    SELECT COUNT(*) = 0
    FROM {ATTEMPTS}
    WHERE product = '{producto}'
      AND batch_id = @batch_id
      AND (
        run_id IS DISTINCT FROM @run_id
        OR attempt_id IS DISTINCT FROM @attempt_id
        OR execution_scope_sha256 IS DISTINCT FROM
           @execution_scope_sha256
        OR evidence_sha256 IS DISTINCT FROM
           @{prefijo}_evidence_sha256
      )
) AS 'Identidad attempt incompatible';

IF EXISTS (
    SELECT 1 FROM {GROUPS}
    WHERE batch_id = @batch_id
) THEN

    ASSERT (
        SELECT COUNT(*) = 1
        FROM {ATTEMPTS}
        WHERE product = '{producto}'
          AND batch_id = @batch_id
    ) AS 'Replay sin vinculacion attempt';

ELSE

    ASSERT (
        SELECT COUNT(*) = 0
        FROM {ATTEMPTS}
        WHERE product = '{producto}'
          AND batch_id = @batch_id
    ) AS 'Vinculacion anterior incompatible';

    INSERT INTO {ATTEMPTS} (
        product, batch_id, run_id, attempt_id,
        execution_scope_sha256,
        evidence_sha256, finished_at
    )
    VALUES (
        '{producto}', @batch_id, @run_id, @attempt_id,
        @execution_scope_sha256,
        @{prefijo}_evidence_sha256,
        CURRENT_TIMESTAMP()
    );

END IF;
"""

        cuerpos.append(
            cuerpo + vinculacion
        )

    validaciones = f"""

-- Reserva exclusiva global externa obligatoria.
-- Historico oficial inicializado previamente.
-- Calidad, staging y hashes verificados externamente.
-- No reintentar automaticamente.

ASSERT (
    COALESCE(
        REGEXP_CONTAINS(
            @attempt_id,
            r'^[A-Za-z0-9][A-Za-z0-9_-]{{0,79}}$'
        ), FALSE
    )
    AND COALESCE(
        REGEXP_CONTAINS(
            @execution_scope_sha256,
            r'^[0-9a-f]{{64}}$'
        ), FALSE
    )
) AS 'Identidad multiproducto incompatible';

BEGIN

BEGIN TRANSACTION;

ASSERT (
    SELECT COUNT(*) <= 1
    FROM {GROUPS}
    WHERE batch_id = @batch_id
) AS 'Grupo duplicado';

ASSERT (
    SELECT COUNT(*) = 0
    FROM {GROUPS}
    WHERE batch_id = @batch_id
      AND (
        run_id IS DISTINCT FROM @run_id
        OR attempt_id IS DISTINCT FROM @attempt_id
        OR execution_scope_sha256 IS DISTINCT FROM
           @execution_scope_sha256
        OR products_signature IS DISTINCT FROM
           '{firma_productos}'
        OR status IS DISTINCT FROM 'COMPLETED'
      )
) AS 'Grupo reutilizado con identidad distinta';

ASSERT (
    SELECT COUNT(*) = 0
    FROM {BATCHES}
    WHERE batch_id = @batch_id
      AND product NOT IN ({lista_sql})
) AS 'Productos ajenos al grupo';

ASSERT (
    SELECT COUNT(*) = 0
    FROM {ATTEMPTS}
    WHERE batch_id = @batch_id
      AND product NOT IN ({lista_sql})
) AS 'Intentos ajenos al grupo';

IF EXISTS (
    SELECT 1 FROM {GROUPS}
    WHERE batch_id = @batch_id
) THEN

    ASSERT (
        SELECT COUNT(*) = {cantidad}
        FROM {BATCHES}
        WHERE batch_id = @batch_id
    ) AS 'Replay parcial no permitido';

    ASSERT (
        SELECT COUNT(*) = {cantidad}
        FROM {ATTEMPTS}
        WHERE batch_id = @batch_id
    ) AS 'Replay sin vinculacion completa';

ELSE

    ASSERT (
        SELECT COUNT(*) = 0
        FROM {BATCHES}
        WHERE batch_id = @batch_id
    ) AS 'Lote anterior sin grupo atomico';

    ASSERT (
        SELECT COUNT(*) = 0
        FROM {ATTEMPTS}
        WHERE batch_id = @batch_id
    ) AS 'Vinculacion previa sin grupo';

END IF;
"""

    cierre = f"""

IF NOT EXISTS (
    SELECT 1 FROM {GROUPS}
    WHERE batch_id = @batch_id
) THEN

    INSERT INTO {GROUPS} (
        batch_id, run_id, attempt_id,
        execution_scope_sha256,
        products_signature,
        status, finished_at
    )
    VALUES (
        @batch_id, @run_id, @attempt_id,
        @execution_scope_sha256,
        '{firma_productos}',
        'COMPLETED',
        CURRENT_TIMESTAMP()
    );

END IF;

ASSERT (
    SELECT COUNT(*) = {cantidad}
    FROM {BATCHES}
    WHERE batch_id = @batch_id
      AND status = 'COMPLETED'
) AS 'Conciliacion global incompatible';

ASSERT (
    SELECT COUNT(*) = {cantidad}
    FROM {ATTEMPTS}
    WHERE batch_id = @batch_id
      AND attempt_id = @attempt_id
      AND execution_scope_sha256 =
          @execution_scope_sha256
) AS 'Conciliacion attempt incompatible';

COMMIT TRANSACTION;

EXCEPTION WHEN ERROR THEN

    ROLLBACK TRANSACTION;
    RAISE;

END;
"""

    sql = (
        BLOQUEO
        + "\n".join(previos)
        + validaciones
        + "\n".join(cuerpos)
        + cierre
    )

    return "\n".join(linea.rstrip() for linea in sql.splitlines())


def generar_todos(repo, destino):

    destino = Path(destino)

    destino.mkdir(
        parents=True,
        exist_ok=False,
    )

    documentos = {
        "control_multiproducto_v3_bloqueado.sql":
            generar_control(),
    }

    escenarios = []

    for cantidad in range(1, 4):

        for productos in itertools.combinations(
            PRODUCTOS,
            cantidad,
        ):

            nombre = (
                "merge_"
                + "_".join(
                    PREFIJOS[p] for p in productos
                )
                + "_bloqueado.sql"
            )

            sql = generar_multiproducto(
                repo,
                productos,
            )

            documentos[nombre] = sql

            escenarios.append({
                "file": nombre,
                "products": list(productos),
                "parameters": sorted(set(
                    re.findall(
                        r"(?<!@)@([A-Za-z_][A-Za-z0-9_]*)",
                        sql,
                    )
                )),
            })

    inventario = []

    for nombre, contenido in sorted(
        documentos.items()
    ):

        ruta = destino / nombre

        ruta.write_text(
            contenido.rstrip() + "\n",
            encoding="utf-8",
        )

        inventario.append({
            "file": nombre,
            "sha256": hashlib.sha256(
                ruta.read_bytes()
            ).hexdigest(),
            "size_bytes": ruta.stat().st_size,
        })

    informe = {
        "schema_version":
            "BVL-BQ-MULTIPRODUCT-TRANSACTION-CANDIDATE-v1",
        "policy": "ALL_OR_NOTHING",
        "files": inventario,
        "scenarios": escenarios,
        "automatic_retries": 0,
        "global_lock_required": True,
        "historical_initialization_required": True,
        "quality_approval_required": True,
        "execution_authorized": False,
        "publication_authorized": False,
        "google_sql_engine_validated": False,
    }

    ruta = destino / "inventario_multiproducto.json"

    ruta.write_text(
        json.dumps(
            informe,
            indent=2,
            sort_keys=True,
        ) + "\n",
        encoding="utf-8",
    )

    return informe


if __name__ == "__main__":

    informe = generar_todos(
        Path.cwd(),
        Path(
            "docs/bigquery/"
            "integracion_workflows_f8/"
            "sql_multiproducto"
        ),
    )

    print(
        "ESCENARIOS_GENERADOS:",
        len(informe["scenarios"]),
    )

    print(
        "DOCUMENTOS_SQL:",
        len(informe["files"]),
    )

    print("SQL_MULTIPRODUCTO_GENERADO_OK")
