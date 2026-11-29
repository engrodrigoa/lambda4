-- One-off, idempotent (2026-11-29): the ANP DAGs became one DAG per layer.
--   anp_pipeline -> anp_bronze, anp_dbt -> anp_silver, anp_dbt_gold -> anp_gold
-- Renames the DAG ids kept in our own audit so the chain view (audit.v_anp_cadeia) and the run history stay
-- continuous. Airflow's metadata keeps the old runs under the old ids (Grafana reads both). Apply at deploy time,
-- together with audit_schema.sql (the new view only knows the new ids):
--   psql -d lambda -v ON_ERROR_STOP=1 -f infra/postgres/anp_dag_rename.sql -f infra/postgres/audit_schema.sql
BEGIN;

CREATE TEMP TABLE anp_dag_map (old_id text PRIMARY KEY, new_id text NOT NULL) ON COMMIT DROP;
INSERT INTO anp_dag_map VALUES ('anp_pipeline', 'anp_bronze'), ('anp_dbt', 'anp_silver'), ('anp_dbt_gold', 'anp_gold');

UPDATE audit.pipeline_chain c SET origin_dag_id = m.new_id FROM anp_dag_map m WHERE c.origin_dag_id = m.old_id;
UPDATE audit.pipeline_chain c SET dag_id = m.new_id FROM anp_dag_map m WHERE c.dag_id = m.old_id;
UPDATE audit.pipeline_chain c SET upstream_dag_id = m.new_id FROM anp_dag_map m WHERE c.upstream_dag_id = m.old_id;

-- the dbt DAGs record pipeline = dag id (commons/chain.py); the bronze run keeps pipeline = 'anp'
UPDATE audit.pipeline_run r SET pipeline = m.new_id FROM anp_dag_map m
 WHERE r.pipeline = m.old_id AND m.old_id <> 'anp_pipeline';
UPDATE audit.pipeline_run r SET dag_id = m.new_id FROM anp_dag_map m WHERE r.dag_id = m.old_id;

COMMIT;
