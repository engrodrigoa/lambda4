-- lambda4 · RTC reference tables + the cClassTrib x LC 214 bridge + the cited explanation (ADR 0007).
-- Idempotent: psql -d lambda -f infra/postgres/rtc_schema.sql   (after lc214_schema.sql: the bridge reads ai.*)
-- Ported from datalabs (infra/postgres/init/sql/08_rtc.sql, 09_rtc_lc214.sql, 10_rtc_explain.sql, ADRs 0019, 0021,
-- 0022). lambda4 differences: no dbt for this domain (193 classifications): the typed layer the datalabs builds with
-- dbt (stg_rtc__* -> silver.rtc_*, gold.br_cclasstrib_lc214) is a set of plain views in schema `rtc`; the NF-e
-- adherence models are not ported (lambda4 has no NF-e). ctrl.rtc_carga links to audit.task_run by run_id.

CREATE SCHEMA IF NOT EXISTS ctrl;
CREATE SCHEMA IF NOT EXISTS ref_rtc;

CREATE TABLE IF NOT EXISTS ctrl.rtc_carga (
    carga_id          bigserial PRIMARY KEY,
    sha               text NOT NULL,                -- git commit of the mirror that was built
    contract_version  int  NOT NULL DEFAULT 1,      -- flyway_replay.CONTRACT_VERSION: which tables were exported
    release           text,                         -- pom.xml <version> (e.g. 1.6.1)
    database_version  text,                         -- last migration recorded by the scripts (e.g. V0059)
    source_repo       text NOT NULL,
    built_at          timestamptz,                  -- rtc01 (replay of the Flyway scripts)
    loaded_at         timestamptz NOT NULL DEFAULT now(),
    row_counts        jsonb NOT NULL,               -- {"CLASSIFICACAO_TRIBUTARIA": 193, ...}
    schema_changes    jsonb NOT NULL DEFAULT '[]'::jsonb,  -- tables recreated because their columns changed
    run_id            text                          -- -> audit.task_run (lambda4)
);

-- contract v2 (2026-11): a version is (sha, contract_version); databases created with v1 are migrated in place
ALTER TABLE ctrl.rtc_carga ADD COLUMN IF NOT EXISTS contract_version int NOT NULL DEFAULT 1;
ALTER TABLE ctrl.rtc_carga DROP CONSTRAINT IF EXISTS rtc_carga_sha_key;
CREATE UNIQUE INDEX IF NOT EXISTS ux_rtc_carga_sha_contract ON ctrl.rtc_carga (sha, contract_version);
CREATE INDEX IF NOT EXISTS ix_rtc_carga_loaded_at ON ctrl.rtc_carga (loaded_at DESC);

COMMENT ON TABLE ctrl.rtc_carga IS
    'One row per RTC reference version loaded into ref_rtc (ADR 0019). The latest row is the version in use.';

CREATE TABLE IF NOT EXISTS ai.rtc_lc214_fundamento (
    fdlg_id          integer     NOT NULL,              -- ref_rtc.fundamentacao_legal.fdlg_id
    referencia       text,                              -- fdlg_texto_curto as published: "Art. 412, I"
    ordem            integer     NOT NULL,              -- citation number inside the reference (1..n)
    citacao          text,                              -- the citation as read: "art. 412, inciso I"
    outcome          text        NOT NULL,              -- domain: constraint below (re-applied on every bootstrap)
    dispositivo_id   text,                              -- -> ai.lc214_dispositivo (resolved only)
    candidatos       jsonb,                             -- ambiguous: every provision the citation matches
    status_lei       text,                              -- vigente | revogado | vetado (of the resolved provision)
    texto_check      text        CHECK (texto_check IN ('match', 'near', 'diverges', 'no_transcription')),
    cobertura_texto  numeric(5,4),                      -- share of the provision's words in the Receita's transcription
    rtc_sha          text        NOT NULL,              -- ctrl.rtc_carga.sha of the reference used
    law_sha256       text        NOT NULL,              -- ai.lc214_dispositivo.source_sha256 of the law used
    bridge_version   text        NOT NULL,              -- rtc03_lc214.BRIDGE_VERSION
    computed_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (fdlg_id, ordem)
);
-- ADR 0021 amendment 1 adds 'resolved_by_text'. A named constraint, dropped and re-created, so a volume created with
-- the first version (its inline, auto-named rtc_lc214_fundamento_outcome_check) is migrated in place.
ALTER TABLE ai.rtc_lc214_fundamento DROP CONSTRAINT IF EXISTS rtc_lc214_fundamento_outcome_check;
ALTER TABLE ai.rtc_lc214_fundamento DROP CONSTRAINT IF EXISTS ck_rtc_lc214_fundamento_outcome;
ALTER TABLE ai.rtc_lc214_fundamento ADD CONSTRAINT ck_rtc_lc214_fundamento_outcome
    CHECK (outcome IN ('resolved', 'resolved_by_text', 'ambiguous', 'not_found', 'foreign', 'unparsed'));
CREATE INDEX IF NOT EXISTS ix_rtc_lc214_fundamento_disp ON ai.rtc_lc214_fundamento (dispositivo_id);

COMMENT ON TABLE ai.rtc_lc214_fundamento IS
    'Official legal reference of each cClassTrib resolved into LC 214 provisions (ADR 0021, rtc03_lc214).';

CREATE TABLE IF NOT EXISTS ai.rtc_cclasstrib_explicacao (
    cltr_id                integer     PRIMARY KEY,         -- silver.rtc_cclasstrib.cltr_id
    grupo_tributo          text        NOT NULL,            -- IBSCBS | IS
    cclasstrib             text        NOT NULL,
    outcome                text,                            -- domain: constraint below; NULL = never generated yet
    recusa                 text,                            -- model | no_valid_citation | invalid_json | truncated
    explicacao             text,                            -- what is shown: the explanation, or the fixed text
    resposta_modelo        text,                            -- the model's own text when it is not shown
    fontes                 text[]      NOT NULL DEFAULT '{}',  -- "art. 138, § 2º": the law cited as source
    dispositivos_ponte     text[]      NOT NULL DEFAULT '{}',  -- the provisions the bridge links (the anchors)
    dispositivos_contexto  text[]      NOT NULL DEFAULT '{}',  -- what the context showed (what may be cited)
    dispositivos_citados   text[]      NOT NULL DEFAULT '{}',  -- the valid citations
    citacoes               jsonb       NOT NULL DEFAULT '[]',  -- every citation with its status (valid | outside_context | not_found | foreign)
    cita_ponte             boolean,                         -- a valid citation on a bridge provision (or inside it)
    numeros_sem_fonte      text[]      NOT NULL DEFAULT '{}',  -- percentages stated that neither the table nor the law shown carry
    violacoes              integer     NOT NULL DEFAULT 0,  -- citations dropped (outside the context, not found)
    ancora_parcial         boolean     NOT NULL DEFAULT false, -- part of the reference is ambiguous / not found
    context_tokens         integer,                         -- the retriever's estimate (words x 1.7)
    prompt_eval_count      integer,                         -- as Ollama reported (a cached prefix counts less)
    eval_count             integer,
    latency_s              numeric(8,2),
    pendente               boolean     NOT NULL DEFAULT false,
    row_fingerprint        text        NOT NULL,
    model                  text,                            -- NULL for no_anchor (no LLM call)
    model_digest           text,
    prompt_version         text,
    explain_version        text        NOT NULL,
    rtc_sha                text        NOT NULL,            -- lineage: reference, law and bridge in use
    law_sha256             text        NOT NULL,
    bridge_version         text        NOT NULL,
    generated_at           timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE ai.rtc_cclasstrib_explicacao DROP CONSTRAINT IF EXISTS ck_rtc_cclasstrib_explicacao_outcome;
ALTER TABLE ai.rtc_cclasstrib_explicacao ADD CONSTRAINT ck_rtc_cclasstrib_explicacao_outcome
    CHECK (outcome IN ('explained', 'refused', 'no_anchor', 'invalid_json', 'truncated'));
CREATE INDEX IF NOT EXISTS ix_rtc_cclasstrib_explicacao_code ON ai.rtc_cclasstrib_explicacao (cclasstrib, grupo_tributo);

COMMENT ON TABLE ai.rtc_cclasstrib_explicacao IS
    'Cited explanation of each official cClassTrib from the LC 214 provisions the bridge links (ADR 0022, rtc04_explain).';

-- ---------------------------------------------------------------------------------------------------------------
-- The typed layer (datalabs: dbt stg_rtc__classificacao + silver.rtc_cclasstrib; same SQL, as views). The views read
-- ref_rtc, which rtc02 fills on its first run: they are created by pipelines/rtc/rtc02_load.py after the load
-- (create_views), because ref_rtc's tables do not exist before the first version is loaded.
CREATE SCHEMA IF NOT EXISTS rtc;

DO $$
DECLARE r text;
BEGIN
    FOREACH r IN ARRAY ARRAY['grafana_ro', 'dbeaver_ro'] LOOP
        IF EXISTS (SELECT FROM pg_roles WHERE rolname = r) THEN
            EXECUTE format('GRANT USAGE ON SCHEMA ref_rtc, rtc, ctrl TO %I', r);
            EXECUTE format('GRANT SELECT ON ALL TABLES IN SCHEMA ref_rtc TO %I', r);
            EXECUTE format('GRANT SELECT ON ALL TABLES IN SCHEMA rtc TO %I', r);
            EXECUTE format('GRANT SELECT ON ctrl.rtc_carga TO %I', r);
            EXECUTE format('ALTER DEFAULT PRIVILEGES IN SCHEMA ref_rtc GRANT SELECT ON TABLES TO %I', r);
            EXECUTE format('ALTER DEFAULT PRIVILEGES IN SCHEMA rtc GRANT SELECT ON TABLES TO %I', r);
        END IF;
    END LOOP;
END $$;
