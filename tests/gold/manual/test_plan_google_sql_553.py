"""Validacion nueva del plan SQL supervisado.

No ejecuta Spark ni servicios cloud.
"""

import json
import tempfile

from pathlib import Path

import plan_validacion_google_sql as m

from control_ejecucion_historica import (
    PRODUCTS,
    digest,
)


repo = Path.cwd()

raiz = (
    Path.home() / "VALIDACION_FASE7_550"
    / "bq_hist_20261128_067ad9ef_mRAMsN"
)

commit = (
    "b3b37d8f04c7f6cb48e5e75bff60ca94fc79a12a"
)

plan = m.construir_plan(
    repo,
    raiz,
    commit,
    "run_553_sql_local",
    "attempt_553_sql_local",
)

assert set(plan["products"]) == set(PRODUCTS)

assert plan["validation_query_plans"] == 12

assert all(
    plan["validation_queries"][p]
    for p in PRODUCTS
)

print("PLAN_CONSULTAS_HISTORICAS_RECONSTRUIDO_PASS")

for consultas in plan[
    "validation_queries"
].values():

    for consulta in consultas:

        assert consulta["sql_sha256"] == m.sha(
            consulta["sql"].encode()
        )

        assert consulta[
            "maximum_bytes_billed"
        ] == 100 * 1024**2

        assert consulta[
            "execution_authorized"
        ] is False

print("CONSULTAS_HUELLAS_Y_LIMITES_PASS")

assert plan["final"]["sql"].startswith(
    "ASSERT FALSE"
)

assert len(
    plan["final"]["parameters"]
) == 9

print("FINAL_BLOQUEADO_NUEVE_PARAMETROS_PASS")

assert plan["limits"][
    "maximum_attempt_bytes"
] == 5 * 1024**3

assert plan["limits"]["automatic_retries"] == 0

print("PRESUPUESTO_Y_REINTENTOS_PASS")

try:

    m.verificar_final_bloqueado(
        plan["final"]["sql"].replace(
            "ASSERT FALSE",
            "ASSERT TRUE",
            1,
        )
    )

except ValueError:

    print("FINAL_SIN_GUARDA_RECHAZADO_PASS")

else:

    raise AssertionError("Guarda ausente")

e = Path.home() / "VALIDACION_FASE8_551"

destino = Path(
    tempfile.mkdtemp(
        prefix="plan_google_sql_553_",
        dir=e,
    )
) / "plan_validacion_google_sql.json"

ref = m.persistir_plan(
    destino,
    plan,
)

documento = json.loads(
    destino.read_bytes()
)

assert documento["report_sha256"] == (
    digest(documento["report"])
)

assert ref["sha256"] == m.sha(
    destino.read_bytes()
)

print("EVIDENCIA_PLAN_SQL_PERSISTENTE_PASS")

try:

    m.ejecutar_cloud()

except PermissionError:

    print("EJECUCION_CLOUD_BLOQUEADA_PASS")

else:

    raise AssertionError("Ejecucion habilitada")

print("DIRECTORIO_EVIDENCIA:", destino.parent)
print("CONTROLES_PLAN_GOOGLE_SQL: 7/7")
print("GOOGLE_SQL_ENGINE_VALIDATED: False")
print("DRY_RUN_REAL_EJECUTADO: False")
print("JOBS_PRESENTADOS: 0")
print("ASSERT_FALSE_CONSERVADO: True")
print("PLAN_GOOGLE_SQL_553_OK")
