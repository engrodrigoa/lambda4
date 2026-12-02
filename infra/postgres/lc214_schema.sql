-- lambda4 · LC 214/2025 RAG (ADR 0007): serving tables, vector store, LLM usage per call and the per-answer trace.
-- Idempotent: re-apply after any change with  psql -d lambda -f infra/postgres/lc214_schema.sql
-- Ported from datalabs (infra/postgres/init/sql/06_lc214.sql, 07_llm_usage.sql); lambda4 differences are marked.
--
-- The lake (/mnt/datalake/lake, pipelines/lc214/lake.py) is the system of record: every table here except
-- ai.llm_call and ai.lc214_trace can be dropped and rebuilt from silver at any time.

CREATE SCHEMA IF NOT EXISTS ai;
CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS ai.lc214_dispositivo (
    dispositivo_id    text PRIMARY KEY,                 -- lc214-2025:art-7-A:par-1:inc-II:ali-a (the citation key)
    parent_id         text,
    art_id            text NOT NULL,                    -- lc214-2025:art-7-A
    tipo              text NOT NULL CHECK (tipo IN ('art', 'par', 'inc', 'ali')),
    rotulo            text NOT NULL,                    -- label as printed: "Art. 7º-A", "§ 10", "II", "a"
    ordem             integer NOT NULL,                 -- reading order in the law
    art               text NOT NULL,
    par               text,
    inc               text,
    ali               text,
    titulo            text,
    titulo_nome       text,
    capitulo          text,
    capitulo_nome     text,
    secao             text,
    secao_nome        text,
    status            text NOT NULL CHECK (status IN ('vigente', 'revogado', 'vetado')),
    texto             text NOT NULL,
    notas             jsonb NOT NULL DEFAULT '[]',
    alterado_por      jsonb NOT NULL DEFAULT '[]',
    tipo_alteracao    jsonb NOT NULL DEFAULT '[]',
    altera_outra_lei  boolean NOT NULL,
    pagina            integer,
    row_hash          text NOT NULL,
    source_sha256     text NOT NULL,
    parser_version    text NOT NULL,
    loaded_at         timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_lc214_dispositivo_art ON ai.lc214_dispositivo (art_id, ordem);
CREATE INDEX IF NOT EXISTS ix_lc214_dispositivo_status ON ai.lc214_dispositivo (status) WHERE status <> 'vigente';

CREATE TABLE IF NOT EXISTS ai.lc214_artigo (
    art_id            text PRIMARY KEY,
    art               text NOT NULL,
    rotulo            text NOT NULL,
    header            text NOT NULL,                    -- "LC 214/2025 | Título ... | Capítulo ... | Art. 7º"
    texto             text NOT NULL,                    -- the whole article: what an answer shows (small-to-big)
    status            text NOT NULL CHECK (status IN ('vigente', 'revogado', 'vetado')),
    pagina            integer,
    n_dispositivos    integer NOT NULL,
    alterado_por      jsonb NOT NULL DEFAULT '[]',
    altera_outra_lei  boolean NOT NULL,
    row_hash          text NOT NULL,
    source_sha256     text NOT NULL,
    parser_version    text NOT NULL,
    loaded_at         timestamptz NOT NULL DEFAULT now()
);

-- The vector store of the LC 214 (step 4c, ADR 0013): one row per chunk of the current version (chunks.parquet, lc03),
-- synced by set difference on the deterministic chunk_id (ADR 0007), loaded by pipelines/rag/lc214/lc04_embed.py.
-- A chunk_id is md5(chunker version | text): same id = same text = same vector, so a new law version or parser that
-- leaves a chunk's text alone only restamps it (no re-embedding). Searched by EXACT cosine distance: no ANN index at
-- this size (867 chunks), so the retrieval measured in lc05 carries no approximation error.

CREATE TABLE IF NOT EXISTS ai.lc214_chunk (
    chunk_id          text PRIMARY KEY,                 -- lc214-2025:art-6:c1:<md5[:16]>
    art_id            text NOT NULL,                    -- the article the chunk belongs to (small-to-big)
    parte             integer NOT NULL,                 -- 1..n inside the article
    kind              text NOT NULL CHECK (kind IN ('artigo', 'grupo', 'dispositivo', 'janela')),
    texto             text NOT NULL,                    -- what was embedded (without the "passage: " prefix)
    dispositivo_ids   jsonb NOT NULL,                   -- provisions the chunk carries: what lc05 scores
    n_tokens          integer NOT NULL,                 -- EMBEDDING tokens (e5, limit 512), not LLM tokens
    alterado_por      jsonb NOT NULL DEFAULT '[]',
    embedding         vector(384) NOT NULL,             -- resized by lc04_embed when the model changes
    embedding_model   text NOT NULL,
    source_sha256     text NOT NULL,
    parser_version    text NOT NULL,
    chunker_version   text NOT NULL,
    loaded_at         timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_lc214_chunk_art ON ai.lc214_chunk (art_id, parte);

-- LLM usage per call (ADR 0018): one row per request a pipeline or app sends to a local LLM (Ollama).
-- Written by pipelines/commons/ai/llm_usage.py (best-effort: a failed write never fails the caller, ADR 0001).
--
-- Grain: one LLM request. The prompt and the reply are NOT stored: only a sha256 of the prompt and its size, so
-- usage can be grouped, repeated prompts found and tokens audited without turning this table into a copy of the
-- content (the pattern a real deployment needs when prompts carry personal or fiscal data).
--
-- Tokens: `prompt_tokens` is the best number available and `token_method` says which one it is:
--   reported   prompt_eval_count from the LLM's own response (the truth for this model and tokenizer)
--   estimated  words x tokens-per-word, when the response carries no usage
-- `prompt_tokens_estimate` is kept on every row, so the estimate the retriever budgets with can be checked against
-- the reported count (data quality check llm_token_estimate_drift).

-- lambda4: linked to the TaskRun that made the call by (run_id, task_id, attempt) = the key of audit.task_run
-- (datalabs links a step_run_id). Null for ad-hoc calls (the chat app, the CLI): those are linked by trace_id.
CREATE TABLE IF NOT EXISTS ai.llm_call (
    call_id                 uuid PRIMARY KEY,
    called_at               timestamptz NOT NULL,             -- when the request was sent (UTC)
    app                     text NOT NULL,                    -- the consumer: lc214_generate | lc214_chat | rtc_explain
    pipeline                text,                             -- the TaskRun's pipeline/task when run through one
    task_id                 text,
    run_id                  text,                             -- -> audit.task_run (run_id, task_id, attempt)
    attempt                 integer,
    dag_id                  text,
    provider                text NOT NULL DEFAULT 'ollama',
    model                   text NOT NULL,
    model_digest            text,
    route                   text,                             -- the router's route (vector, combined, sql_*...)
    prompt_sha256           text NOT NULL,                    -- system + prompt, as sent
    prompt_chars            integer NOT NULL,
    prompt_words            integer NOT NULL,
    prompt_tokens           integer NOT NULL,                 -- reported when available, else the estimate
    prompt_tokens_reported  integer,
    prompt_tokens_estimate  integer NOT NULL,
    completion_tokens       integer,                          -- eval_count (reported only)
    total_tokens            integer NOT NULL,                 -- prompt_tokens + coalesce(completion_tokens, 0)
    token_method            text NOT NULL CHECK (token_method IN ('reported', 'estimated')),
    num_ctx                 integer,                          -- the context window requested (null = model default)
    done_reason             text,                             -- stop | length (cut by num_predict) | ...
    latency_ms              integer,
    load_ms                 integer,                          -- Ollama's split of the latency
    prompt_eval_ms          integer,
    eval_ms                 integer,
    tags                    jsonb NOT NULL DEFAULT '{}'::jsonb -- free labels (variant, case, phrasing, trace_id...)
);
CREATE INDEX IF NOT EXISTS ix_llm_call_called_at ON ai.llm_call (called_at);
CREATE INDEX IF NOT EXISTS ix_llm_call_app_model ON ai.llm_call (app, model, called_at);
CREATE INDEX IF NOT EXISTS ix_llm_call_task ON ai.llm_call (run_id, task_id);

-- Daily roll-up for dashboards: one row per day x app x model.
CREATE OR REPLACE VIEW ai.vw_llm_usage_daily AS
SELECT date_trunc('day', called_at)                                   AS dia,
       app,
       model,
       count(*)                                                       AS calls,
       sum(prompt_tokens)                                             AS prompt_tokens,
       sum(coalesce(completion_tokens, 0))                            AS completion_tokens,
       sum(total_tokens)                                              AS total_tokens,
       round(avg(prompt_tokens))::integer                             AS avg_prompt_tokens,
       percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms)       AS p95_latency_ms,
       avg(CASE WHEN token_method = 'reported' THEN 1.0 ELSE 0.0 END) AS reported_share,
       count(*) FILTER (WHERE done_reason = 'length')                 AS truncated_calls
FROM ai.llm_call
GROUP BY 1, 2, 3;

-- ---------------------------------------------------------------------------------------------------------------
-- lambda4: one trace per answer (ADR 0007 decision 6; audit finding O1 of the datalabs review). The golden run keeps
-- its reports in the lake (the evaluation record); this table is the OPERATIONAL record: every call of
-- lc06_generate.answer() - golden run, CLI or the chat app - writes one row, best-effort, on its own connection.
-- It answers "why did this answer come out this way?": the route, the context the model saw, the tokens, where the
-- time went and which barrier refused. Field names follow the OpenTelemetry GenAI conventions where one exists
-- (gen_ai.request.model -> model, gen_ai.usage.input_tokens -> prompt_tokens...), without the SDK.
-- The question text IS stored (unlike ai.llm_call): it is a public law and a lab; a deployment with real users
-- would need a retention policy for it. Retention here: 90 days (pipelines/lc214/trace.py --prune).
CREATE TABLE IF NOT EXISTS ai.lc214_trace (
    trace_id          uuid PRIMARY KEY,
    started_at        timestamptz NOT NULL,
    app               text NOT NULL,                    -- lc214_generate (golden run) | lc214_chat | lc214_cli
    session_id        text,                             -- chat conversation (null outside the chat)
    turn              integer,                          -- position of the question in the conversation
    case_id           text,                             -- golden case and phrasing (golden runs only)
    phrasing          text,
    question          text NOT NULL,
    route             text,                             -- router: sql | combined | vector | clarify | rtc
    anchors           jsonb NOT NULL DEFAULT '[]',      -- provisions the question cited (router)
    context_art_ids   jsonb NOT NULL DEFAULT '[]',      -- articles shown to the model, in prompt order
    hit_chunk_ids     jsonb NOT NULL DEFAULT '[]',      -- vector hits by rank
    top1_distance     double precision,                 -- cosine distance of the best hit (abstention signal)
    context_tokens    integer,                          -- estimated LLM tokens of the context block
    model             text,
    model_digest      text,
    variant           text,                             -- prompt variant
    num_ctx           integer,
    prompt_tokens     integer,
    completion_tokens integer,
    retrieval_ms      integer,
    load_ms           integer,
    prompt_eval_ms    integer,
    eval_ms           integer,
    total_ms          integer,
    answerable        boolean,                          -- the model's own flag
    outcome           text NOT NULL,                    -- answered | refusal | clarify | structure | error
    refusal_reason    text,                             -- no_context | clarify | model_refused | no_citation_left...
    citations         jsonb NOT NULL DEFAULT '[]',      -- [{dispositivo_id, status, source}] after resolution
    answer            text,
    fingerprint       text,                             -- prompt + model + retriever settings of this answer
    llm_call_id       uuid,                             -- -> ai.llm_call
    run_id            text,                             -- -> audit.task_run when inside a pipeline task
    task_id           text,
    feedback          smallint,                         -- chat: +1 / -1 from the reader (null = none)
    feedback_note     text,
    error             text
);
CREATE INDEX IF NOT EXISTS ix_lc214_trace_started ON ai.lc214_trace (started_at);
CREATE INDEX IF NOT EXISTS ix_lc214_trace_app ON ai.lc214_trace (app, started_at);
CREATE INDEX IF NOT EXISTS ix_lc214_trace_session ON ai.lc214_trace (session_id, turn) WHERE session_id IS NOT NULL;
-- chat: seconds waited for another question to free the model (one at a time), not part of the LLM latency
ALTER TABLE ai.lc214_trace ADD COLUMN IF NOT EXISTS queue_ms integer;
-- route rtc (ADR 0010): the cClassTrib codes the router read and the official table version used; and, for every
-- LLM answer, the percentages neither the context nor the table's facts state (empty = null)
ALTER TABLE ai.lc214_trace ADD COLUMN IF NOT EXISTS cclasstrib text[];
ALTER TABLE ai.lc214_trace ADD COLUMN IF NOT EXISTS rtc_sha text;
ALTER TABLE ai.lc214_trace ADD COLUMN IF NOT EXISTS numeros_sem_fonte text[];
COMMENT ON COLUMN ai.lc214_trace.outcome IS
    'answered | refusal | clarify | structure (sql lookup) | classification (rtc lookup, ADR 0010) | error';

-- ---------------------------------------------------------------------------------------------------------------
-- read access: Grafana (grafana_ro) and DBeaver (dbeaver_ro); the chat app writes as the pipeline owner (peer auth)
DO $$
DECLARE r text;
BEGIN
    FOREACH r IN ARRAY ARRAY['grafana_ro', 'dbeaver_ro'] LOOP
        IF EXISTS (SELECT FROM pg_roles WHERE rolname = r) THEN
            EXECUTE format('GRANT USAGE ON SCHEMA ai TO %I', r);
            EXECUTE format('GRANT SELECT ON ALL TABLES IN SCHEMA ai TO %I', r);
            EXECUTE format('ALTER DEFAULT PRIVILEGES IN SCHEMA ai GRANT SELECT ON TABLES TO %I', r);
        END IF;
    END LOOP;
END $$;
