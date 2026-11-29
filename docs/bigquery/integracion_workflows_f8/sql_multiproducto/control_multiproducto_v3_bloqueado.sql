-- CANDIDATO LOCAL NO AUTORIZADO.
-- No retirar el bloqueo sin acreditacion Quality.
-- No ejecutar directamente en GCP.

ASSERT FALSE AS
  'EJECUCION OPERATIVA NO AUTORIZADA';

-- Ampliacion candidata. No modifica ledger v2.
-- DDL independiente de la transaccion MERGE.

CREATE TABLE IF NOT EXISTS `bvl-analytics-2026.gold_analytics_control.incremental_attempt_bindings_v3` (
    product STRING NOT NULL,
    batch_id STRING NOT NULL,
    run_id STRING NOT NULL,
    attempt_id STRING NOT NULL,
    execution_scope_sha256 STRING NOT NULL,
    evidence_sha256 STRING NOT NULL,
    finished_at TIMESTAMP NOT NULL
)
CLUSTER BY product, batch_id;

CREATE TABLE IF NOT EXISTS `bvl-analytics-2026.gold_analytics_control.incremental_groups_v3` (
    batch_id STRING NOT NULL,
    run_id STRING NOT NULL,
    attempt_id STRING NOT NULL,
    execution_scope_sha256 STRING NOT NULL,
    products_signature STRING NOT NULL,
    status STRING NOT NULL,
    finished_at TIMESTAMP NOT NULL
)
CLUSTER BY batch_id;
