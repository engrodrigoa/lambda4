-- audit schema: pipeline logs and audit, mirrored for Grafana (design docs/design/0001-ctrl-and-audit-model.md).
-- Control state (download references, layer watermarks) is NOT here: it lives in the Delta tables of s3a://ctrl/.
-- Idempotent: safe to re-run. Apply as the schema owner:
--   psql -d lambda -v ON_ERROR_STOP=1 -f infra/postgres/audit_schema.sql
-- Grafana reads through role grafana_ro (USAGE + default SELECT privileges granted on schema creation).

SET search_path = audit, public;

-- ---------------------------------------------------------------- pipeline_run: one row per DAG run
CREATE TABLE IF NOT EXISTS audit.pipeline_run (
    run_id        text PRIMARY KEY,                 -- Airflow run_id, or manual__<utc> for manual runs
    pipeline      text        NOT NULL,             -- e.g. rfb
    dag_id        text,
    ref_month     int,                              -- YYYYMM
    trigger       text,                             -- manual | scheduled | backfill
    status        text        NOT NULL DEFAULT 'RUNNING'
                  CHECK (status IN ('RUNNING','SUCCESS','FAILED','PARTIAL','SKIPPED')),
    started_at    timestamptz NOT NULL DEFAULT now(),
    finished_at   timestamptz,
    duration_s    numeric GENERATED ALWAYS AS (extract(epoch FROM finished_at - started_at)) STORED,
    tasks_total   int NOT NULL DEFAULT 0,
    tasks_ok      int NOT NULL DEFAULT 0,
    tasks_failed  int NOT NULL DEFAULT 0,
    warn_count    int NOT NULL DEFAULT 0,
    block_count   int NOT NULL DEFAULT 0,
    host          text,
    git_sha       text,
    params        jsonb NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX IF NOT EXISTS pipeline_run_started_idx ON audit.pipeline_run (pipeline, started_at DESC);

-- ---------------------------------------------------------------- task_run: one row per task attempt
CREATE TABLE IF NOT EXISTS audit.task_run (
    id             bigserial PRIMARY KEY,
    run_id         text NOT NULL REFERENCES audit.pipeline_run (run_id) ON DELETE CASCADE,
    task_id        text NOT NULL,
    attempt        int  NOT NULL DEFAULT 1,
    pipeline       text NOT NULL,
    layer          text CHECK (layer IN ('landing','extract','bronze','silver','gold','serve','ctrl','other')),
    entity         text,
    ref_month      int,
    status         text NOT NULL DEFAULT 'RUNNING'
                   CHECK (status IN ('RUNNING','SUCCESS','FAILED','SKIPPED')),
    exit_code      int,
    started_at     timestamptz NOT NULL DEFAULT now(),
    finished_at    timestamptz,
    duration_s     numeric GENERATED ALWAYS AS (extract(epoch FROM finished_at - started_at)) STORED,
    rows_in        bigint,
    rows_out       bigint,
    rows_rejected  bigint,
    bytes_in       bigint,
    bytes_out      bigint,
    files_total    int,
    files_ok       int,
    files_failed   int,
    files_skipped  int,
    warn_count     int NOT NULL DEFAULT 0,
    block_count    int NOT NULL DEFAULT 0,
    spark_app_id   text,
    error_class    text,
    error_message  text,
    metrics        jsonb NOT NULL DEFAULT '{}'::jsonb,
    UNIQUE (run_id, task_id, attempt)
);
CREATE INDEX IF NOT EXISTS task_run_task_idx ON audit.task_run (pipeline, task_id, started_at DESC);

-- ---------------------------------------------------------------- dq_event: one row per check evaluation
CREATE TABLE IF NOT EXISTS audit.dq_event (
    id          bigserial PRIMARY KEY,
    created_at  timestamptz NOT NULL DEFAULT now(),
    run_id      text NOT NULL,
    task_id     text,
    pipeline    text NOT NULL,
    ref_month   int,
    check_name  text NOT NULL,
    severity    text NOT NULL CHECK (severity IN ('WARN','BLOCK')),
    status      text NOT NULL CHECK (status IN ('PASS','FAIL')),
    observed    numeric,
    threshold   numeric,
    message     text,
    context     jsonb NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX IF NOT EXISTS dq_event_check_idx ON audit.dq_event (pipeline, check_name, created_at DESC);
CREATE INDEX IF NOT EXISTS dq_event_fail_idx  ON audit.dq_event (created_at DESC) WHERE status = 'FAIL';

-- ---------------------------------------------------------------- log_event: structured log lines (monthly partitions)
CREATE TABLE IF NOT EXISTS audit.log_event (
    id        bigserial,
    ts        timestamptz NOT NULL,
    run_id    text,
    task_id   text,
    pipeline  text,
    level     text NOT NULL,
    logger    text,
    event     text,          -- stable event code, e.g. download_ok, source_incomplete
    message   text,          -- human-readable full string
    fields    jsonb NOT NULL DEFAULT '{}'::jsonb,   -- parsed key/values of the event
    raw_line  text,          -- the complete original JSON line
    PRIMARY KEY (id, ts)
) PARTITION BY RANGE (ts);
-- catch-all so an insert never fails for lack of a partition (observability must not break the pipeline)
CREATE TABLE IF NOT EXISTS audit.log_event_default PARTITION OF audit.log_event DEFAULT;
CREATE INDEX IF NOT EXISTS log_event_ts_idx   ON audit.log_event (ts DESC);
CREATE INDEX IF NOT EXISTS log_event_run_idx  ON audit.log_event (run_id, ts);
CREATE INDEX IF NOT EXISTS log_event_warn_idx ON audit.log_event (level, ts DESC)
    WHERE level IN ('WARNING','ERROR','CRITICAL');

-- Create the monthly partitions for [this month - 1, this month + months_ahead].
CREATE OR REPLACE FUNCTION audit.ensure_log_partitions(months_ahead int DEFAULT 2) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    m    date;
    name text;
BEGIN
    FOR i IN -1..months_ahead LOOP
        m := (date_trunc('month', now()) + make_interval(months => i))::date;
        name := format('log_event_%s', to_char(m, 'YYYYMM'));
        IF to_regclass('audit.' || name) IS NULL THEN
            EXECUTE format('CREATE TABLE audit.%I PARTITION OF audit.log_event FOR VALUES FROM (%L) TO (%L)',
                           name, m, (m + interval '1 month')::date);
        END IF;
    END LOOP;
END $$;

-- Drop monthly partitions that ended more than keep_days ago (Loki keeps the full stream).
CREATE OR REPLACE FUNCTION audit.drop_old_log_partitions(keep_days int DEFAULT 90) RETURNS int
LANGUAGE plpgsql AS $$
DECLARE
    r       record;
    dropped int := 0;
BEGIN
    FOR r IN
        SELECT c.relname
        FROM pg_inherits i
        JOIN pg_class c ON c.oid = i.inhrelid
        JOIN pg_class p ON p.oid = i.inhparent
        JOIN pg_namespace n ON n.oid = p.relnamespace
        WHERE n.nspname = 'audit' AND p.relname = 'log_event' AND c.relname ~ '^log_event_[0-9]{6}$'
    LOOP
        IF (to_date(right(r.relname, 6), 'YYYYMM') + interval '1 month') < now() - make_interval(days => keep_days) THEN
            EXECUTE format('DROP TABLE audit.%I', r.relname);
            dropped := dropped + 1;
        END IF;
    END LOOP;
    RETURN dropped;
END $$;

SELECT audit.ensure_log_partitions(2);

-- ---------------------------------------------------------------- quarantine_summary: counts of rejected/repaired rows
-- The raw rows themselves go to the Delta table in s3a://audit/ (bulk data stays out of Postgres).
CREATE TABLE IF NOT EXISTS audit.quarantine_summary (
    id          bigserial PRIMARY KEY,
    created_at  timestamptz NOT NULL DEFAULT now(),
    run_id      text NOT NULL,
    task_id     text,
    pipeline    text NOT NULL,
    ref_month   int,
    entity      text,
    file_name   text,
    reason      text NOT NULL,      -- bad_quote | extra_columns | missing_columns | bad_encoding | ...
    rows        bigint NOT NULL,
    repaired    boolean NOT NULL,
    sample      text                -- a few raw lines, for eyeballing in Grafana
);
CREATE INDEX IF NOT EXISTS quarantine_run_idx ON audit.quarantine_summary (run_id);
-- delivery batch (NF-e, ADR 0012): a rerun of one batch replaces only that batch's quarantine rows
ALTER TABLE audit.quarantine_summary ADD COLUMN IF NOT EXISTS batch_id text;

-- ---------------------------------------------------------------- views for Grafana tables
CREATE OR REPLACE VIEW audit.v_last_runs AS
SELECT run_id, pipeline, ref_month, trigger, status, started_at, finished_at, round(duration_s) AS duration_s,
       tasks_total, tasks_ok, tasks_failed, warn_count, block_count
FROM audit.pipeline_run
ORDER BY started_at DESC
LIMIT 50;

CREATE OR REPLACE VIEW audit.v_task_latest AS
SELECT DISTINCT ON (pipeline, task_id, entity)
       pipeline, task_id, layer, entity, ref_month, run_id, attempt, status, exit_code, started_at,
       round(duration_s) AS duration_s, rows_in, rows_out, rows_rejected, bytes_out,
       files_ok, files_failed, files_skipped, warn_count, block_count, error_class, error_message
FROM audit.task_run
ORDER BY pipeline, task_id, entity, started_at DESC;

CREATE OR REPLACE VIEW audit.v_dq_open AS
SELECT DISTINCT ON (pipeline, check_name)
       pipeline, check_name, severity, status, observed, threshold, message, ref_month, run_id, created_at
FROM audit.dq_event
ORDER BY pipeline, check_name, created_at DESC;

CREATE OR REPLACE VIEW audit.v_logs_recent AS
SELECT ts, level, pipeline, task_id, run_id, event, message, fields
FROM audit.log_event
WHERE ts > now() - interval '24 hours' AND level IN ('WARNING','ERROR','CRITICAL')
ORDER BY ts DESC;

GRANT USAGE ON SCHEMA audit TO grafana_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA audit TO grafana_ro;

-- ================================================================ v2 (2026-10-21): Airflow link, health, table stats, traces
ALTER TABLE audit.task_run ADD COLUMN IF NOT EXISTS airflow_task_id text;   -- Airflow task id (callbacks find the row)
-- 2026-11-28 (ADR 0007): the LC 214 RAG adds two layers: `ai` (serving projections, embeddings, generation) and
-- `quality` (contracts and gates that judge data or models: golden contract, retrieval and answer gates)
ALTER TABLE audit.task_run DROP CONSTRAINT IF EXISTS task_run_layer_check;
ALTER TABLE audit.task_run ADD CONSTRAINT task_run_layer_check
    CHECK (layer IN ('landing','extract','bronze','silver','gold','serve','ctrl','other','ai','quality'));
CREATE INDEX IF NOT EXISTS task_run_airflow_idx ON audit.task_run (run_id, airflow_task_id, attempt);

-- ---------------------------------------------------------------- health_check: infra probes at the start of a run
CREATE TABLE IF NOT EXISTS audit.health_check (
    id          bigserial PRIMARY KEY,
    checked_at  timestamptz NOT NULL DEFAULT now(),
    run_id      text NOT NULL,
    task_id     text,
    pipeline    text NOT NULL,
    component   text NOT NULL,        -- s3, spark_master, metastore, audit_db, pushgateway, loki, disk:<mount>, ...
    status      text NOT NULL CHECK (status IN ('OK','WARN','FAIL')),
    latency_ms  numeric,
    detail      jsonb NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX IF NOT EXISTS health_check_idx ON audit.health_check (pipeline, component, checked_at DESC);

-- ---------------------------------------------------------------- delta_table_stats: one row per Delta table write/maintenance
CREATE TABLE IF NOT EXISTS audit.delta_table_stats (
    id              bigserial PRIMARY KEY,
    captured_at     timestamptz NOT NULL DEFAULT now(),
    run_id          text,
    task_id         text,
    pipeline        text NOT NULL,
    layer           text NOT NULL,            -- bronze | silver | gold | ctrl | audit
    table_name      text NOT NULL,            -- e.g. rfb_silver.estabelecimento_hist
    ref_month       int,
    operation       text,                     -- WRITE, MERGE, OPTIMIZE, VACUUM END, DELETE ...
    delta_version   bigint,
    num_files       bigint,                   -- whole table after the operation (DESCRIBE DETAIL)
    size_bytes      bigint,
    rows_total      bigint,                   -- whole table (from Delta stats)
    rows_written    bigint,                   -- this operation (numOutputRows / inserted+updated)
    rows_inserted   bigint,
    rows_updated    bigint,
    rows_deleted    bigint,
    files_added     bigint,
    files_removed   bigint,
    op_metrics      jsonb NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX IF NOT EXISTS delta_table_stats_idx ON audit.delta_table_stats (pipeline, table_name, captured_at DESC);

-- ---------------------------------------------------------------- v_trace_spans: a run as a trace (Grafana Traces panel)
-- root span = pipeline_run, child spans = task_run attempts, grandchild spans = timed step events (fields.seconds or
-- fields.latency_ms). Same trace/run/task ids as the OpenTelemetry spans in Tempo (pipelines/commons/tracing.py).
CREATE OR REPLACE VIEW audit.v_trace_spans AS
SELECT md5(p.run_id)                                   AS "traceID",
       left(md5(p.run_id || '/root'), 16)              AS "spanID",
       NULL::text                                      AS "parentSpanID",
       p.run_id                                        AS run_id,
       p.pipeline || ' ' || coalesce(p.ref_month::text, '') AS "operationName",
       p.pipeline                                      AS "serviceName",
       extract(epoch FROM p.started_at) * 1000         AS "startTime",
       extract(epoch FROM coalesce(p.finished_at, now()) - p.started_at) * 1000 AS duration,
       p.status                                        AS status
FROM audit.pipeline_run p
UNION ALL
SELECT md5(t.run_id),
       left(md5(t.run_id || '/' || t.task_id || '/' || t.attempt), 16),
       left(md5(t.run_id || '/root'), 16),
       t.run_id,
       t.task_id || CASE WHEN t.attempt > 1 THEN ' (try ' || t.attempt || ')' ELSE '' END,
       coalesce(t.layer, 'task'),
       extract(epoch FROM t.started_at) * 1000,
       extract(epoch FROM coalesce(t.finished_at, now()) - t.started_at) * 1000,
       t.status
FROM audit.task_run t
UNION ALL
SELECT md5(l.run_id),
       left(md5(l.run_id || '/' || l.task_id || '/' || l.id), 16),
       left(md5(l.run_id || '/' || l.task_id || '/' || coalesce((
           SELECT max(attempt) FROM audit.task_run tr WHERE tr.run_id = l.run_id AND tr.task_id = l.task_id), 1)), 16),
       l.run_id,
       l.event || coalesce(' ' || (l.fields->>'component'), '') || coalesce(' ' || (l.fields->>'entity'), '')
               || coalesce(' ' || (l.fields->>'file'), ''),
       'step',
       (extract(epoch FROM l.ts) - st.step_s) * 1000,
       st.step_s * 1000,
       l.level
FROM audit.log_event l
CROSS JOIN LATERAL (SELECT coalesce(
           CASE WHEN (l.fields->>'seconds') ~ '^[0-9.]+$' THEN (l.fields->>'seconds')::numeric END,
           CASE WHEN (l.fields->>'latency_ms') ~ '^[0-9.]+$' THEN (l.fields->>'latency_ms')::numeric / 1000 END)
       AS step_s) st
WHERE st.step_s > 0 AND l.run_id IS NOT NULL AND l.task_id IS NOT NULL;

GRANT SELECT ON ALL TABLES IN SCHEMA audit TO grafana_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA audit TO dbeaver_ro;

-- ================================================================ v3 (2026-11-08): chain tracing across asset-scheduled DAGs
-- One row per (origin, run): which run started the chain (normally a bronze load) and every run downstream of it.
-- Written by pipelines/commons/chain.py from the Airflow workers: the producer of a chain start on emission, each
-- consumer when it starts (chain_start) and when it publishes its own asset (publish). A run that consumed events
-- from several origins (e.g. two bronze loads while the next DAG was paused) has one row per origin.
-- Run status/duration live in audit.pipeline_run (the dbt DAGs write theirs from chain_start/chain_end).
CREATE TABLE IF NOT EXISTS audit.pipeline_chain (
    origin_dag_id   text        NOT NULL,       -- DAG of the run that started the chain
    origin_run_id   text        NOT NULL,
    dag_id          text        NOT NULL,       -- this hop
    run_id          text        NOT NULL,
    upstream_asset  text,                       -- asset that triggered this run (NULL for the chain start)
    upstream_dag_id text,
    upstream_run_id text,
    triggered_at    timestamptz,                -- timestamp of the triggering asset event
    started_at      timestamptz,                -- this run started (Airflow dag_run.start_date)
    emitted_asset   text,                       -- asset this run published for the next hop
    emitted_at      timestamptz,
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (origin_dag_id, origin_run_id, dag_id, run_id)
);
CREATE INDEX IF NOT EXISTS pipeline_chain_run_idx ON audit.pipeline_chain (dag_id, run_id);
CREATE INDEX IF NOT EXISTS pipeline_chain_started_idx ON audit.pipeline_chain (started_at DESC);

-- ANP: one row per chain, bronze load (anp_bronze) -> silver run (anp_silver) -> gold run (anp_gold); the latest
-- run per hop when a hop was re-run for the same origin. A manual silver/gold run starts its own chain (no bronze
-- columns).
CREATE OR REPLACE VIEW audit.v_anp_cadeia AS
WITH hop AS (
    SELECT c.*, r.status, r.finished_at,
           row_number() OVER (PARTITION BY c.origin_dag_id, c.origin_run_id, c.dag_id
                              ORDER BY coalesce(c.started_at, c.emitted_at) DESC) AS rn
    FROM audit.pipeline_chain c
    LEFT JOIN audit.pipeline_run r ON r.run_id = c.run_id
    WHERE c.origin_dag_id IN ('anp_bronze', 'anp_silver', 'anp_gold')   -- renamed 2026-11-29: anp_dag_rename.sql
),
origem AS (
    SELECT DISTINCT origin_dag_id, origin_run_id FROM hop
)
SELECT o.origin_dag_id,
       o.origin_run_id,
       b.run_id      AS bronze_run_id,
       b.status      AS bronze_status,
       b.started_at  AS bronze_started_at,
       b.emitted_at  AS bronze_emitted_at,
       s.run_id      AS silver_run_id,
       s.status      AS silver_status,
       s.started_at  AS silver_started_at,
       s.finished_at AS silver_finished_at,
       s.emitted_at  AS silver_emitted_at,
       g.run_id      AS gold_run_id,
       g.status      AS gold_status,
       g.started_at  AS gold_started_at,
       g.finished_at AS gold_finished_at,
       g.emitted_at  AS gold_emitted_at,
       -- waiting time between hops: emission upstream -> start of the next DAG (paused / queued DAG shows here)
       round(extract(epoch FROM s.started_at - b.emitted_at))      AS espera_silver_s,
       round(extract(epoch FROM g.started_at - s.emitted_at))      AS espera_gold_s,
       round(extract(epoch FROM s.finished_at - s.started_at))     AS duracao_silver_s,
       round(extract(epoch FROM g.finished_at - g.started_at))     AS duracao_gold_s,
       -- file in the bronze -> serving marts refreshed (what the Streamlit shows)
       round(extract(epoch FROM coalesce(g.emitted_at, g.finished_at)
                                - coalesce(b.started_at, s.started_at, g.started_at))) AS total_s,
       CASE
           WHEN g.emitted_at IS NOT NULL                           THEN 'concluida'
           WHEN g.status = 'FAILED'                                THEN 'falhou na gold'
           WHEN g.run_id IS NOT NULL                               THEN 'gold em execucao'
           WHEN s.emitted_at IS NOT NULL                           THEN 'aguardando gold'
           WHEN s.status = 'FAILED'                                THEN 'falhou na silver'
           WHEN s.run_id IS NOT NULL                               THEN 'silver em execucao'
           WHEN b.emitted_at IS NOT NULL                           THEN 'aguardando silver'
           ELSE 'bronze em execucao'
       END AS etapa,
       -- how long the chain has been stuck where it is (NULL once complete or failed)
       CASE
           WHEN g.emitted_at IS NULL AND g.run_id IS NULL AND s.emitted_at IS NOT NULL
               THEN round(extract(epoch FROM now() - s.emitted_at))
           WHEN s.run_id IS NULL AND b.emitted_at IS NOT NULL
               THEN round(extract(epoch FROM now() - b.emitted_at))
       END AS parada_ha_s,
       greatest(b.started_at, b.emitted_at, s.started_at, s.emitted_at, g.started_at, g.emitted_at) AS ultima_atividade
FROM origem o
LEFT JOIN hop b ON b.origin_dag_id = o.origin_dag_id AND b.origin_run_id = o.origin_run_id
               AND b.dag_id = 'anp_bronze' AND b.rn = 1
LEFT JOIN hop s ON s.origin_dag_id = o.origin_dag_id AND s.origin_run_id = o.origin_run_id
               AND s.dag_id = 'anp_silver' AND s.rn = 1
LEFT JOIN hop g ON g.origin_dag_id = o.origin_dag_id AND g.origin_run_id = o.origin_run_id
               AND g.dag_id = 'anp_gold' AND g.rn = 1;

GRANT SELECT ON ALL TABLES IN SCHEMA audit TO grafana_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA audit TO dbeaver_ro;
