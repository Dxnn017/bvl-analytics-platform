"""Controles estructurales nuevos, sin ejecutar GoogleSQL."""

import hashlib
import json
import re

from pathlib import Path

from generar_merge_multiproducto_f8 import (
    PRODUCTOS,
    PREFIJOS,
    ATTEMPTS,
    GROUPS,
    generar_multiproducto,
)

repo = Path.cwd()

destino = (
    repo / "docs/bigquery/"
    "integracion_workflows_f8/"
    "sql_multiproducto"
)

informe = json.loads(
    (destino / "inventario_multiproducto.json")
    .read_text()
)

assert len(informe["scenarios"]) == 7

assert len(informe["files"]) == 8

assert informe["execution_authorized"] is False

assert informe["publication_authorized"] is False

assert informe["google_sql_engine_validated"] is False

assert informe["automatic_retries"] == 0

assert informe["policy"] == "ALL_OR_NOTHING"

for archivo in informe["files"]:

    datos = (
        destino / archivo["file"]
    ).read_bytes()

    assert hashlib.sha256(datos).hexdigest() == (
        archivo["sha256"]
    )

    assert datos.count(b"ASSERT FALSE") == 1

    assert len(datos) == archivo["size_bytes"]

print("INTEGRIDAD_SQL: 8/8")

controles = 0

for escenario in informe["scenarios"]:

    productos = escenario["products"]

    sql = (
        destino / escenario["file"]
    ).read_text()

    assert sql == (
        generar_multiproducto(
            repo,
            productos,
        ).rstrip() + "\n"
    )

    assert sql.count("BEGIN TRANSACTION;") == 1

    assert sql.count("COMMIT TRANSACTION;") == 1

    assert sql.count("ROLLBACK TRANSACTION;") == 1

    assert sql.count("ASSERT FALSE") == 1

    assert re.search(
        r"(?im)^\s*DELETE\s+FROM",
        sql,
    ) is None

    assert re.search(
        r"(?im)^\s*TRUNCATE\s+TABLE",
        sql,
    ) is None

    assert len(re.findall(
        r"(?m)^\s*MERGE\s+`",
        sql,
    )) == len(productos)

    assert "Replay parcial no permitido" in sql

    assert "Conciliacion global incompatible" in sql

    assert ATTEMPTS in sql

    assert GROUPS in sql

    assert "@attempt_id" in sql

    assert "@execution_scope_sha256" in sql

    for producto in productos:

        prefijo = PREFIJOS[producto]

        assert prefijo + "_delta_batch" in sql

        assert prefijo + "_metricas_batch" in sql

        assert (
            "@" + prefijo + "_expected_rows"
        ) in sql

        assert (
            "@" + prefijo + "_evidence_sha256"
        ) in sql

    controles += 1

    print(
        "ESCENARIO_PASS:",
        "+".join(productos),
    )

assert controles == 7

for invalidos in (
    [],
    ["hechos_empresa"],
    [PRODUCTOS[0], PRODUCTOS[0]],
):

    try:

        generar_multiproducto(
            repo,
            invalidos,
        )

    except ValueError:

        pass

    else:

        raise AssertionError(invalidos)

print("ALCANCES_INVALIDOS_BLOQUEADOS: 3/3")

print("ESCENARIOS_MULTIPRODUCTO: 7/7")

print("TRANSACCIONES_ANIDADAS: 0")

print("POLITICA: ALL_OR_NOTHING")

print("GOOGLE_SQL_ENGINE_VALIDATED: False")

print("GCP_EJECUTADO: False")

print("BIGQUERY_EJECUTADO: False")

print("MERGE_GOOGLE_SQL_552_OK")
