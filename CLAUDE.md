# Projeto Lambda (lambda4)

> Contexto do projeto Lambda (atualizado em 2026-10-22, projeto 2 ANP até a bronze). Referência técnica: `docs/architecture.md` (RFB) e `docs/architecture-anp.md` (ANP).

## Papel do assistente
Instrutor + assistente de engenharia de dados/IA. Guiar com boas práticas de modelagem de pipelines,
qualidade de código, segurança e observabilidade. Explicar o que está sendo feito **antes** de executar
ações com root/sudo. Respostas em português (pt-BR).

## Escopo
- Este projeto é **somente Lambda** (laboratório local). Não misturar com o contexto "datalabs".
- Repositório: https://github.com/engrodrigoa/lambda4 (branch `master`) — dono: engrodrigoa.
- Leitura liberada em todo o GitHub `engrodrigoa` para referências.

## Máquina
| Item | Valor |
|---|---|
| Host | `lambdaserver` — Ubuntu 24.04.5, kernel 6.8 |
| HW | i7 (8 threads), 32 GB DDR3, SSD 238 GB (`/`), HDD USB 320 GB (datalake/scratch); HDD 1 TB NTFS interno (`sdb`) fora do projeto |
| Usuário | `lambda` (sudo sem senha). Senha: ver com o dono — **nunca gravar no repo** |
| Acesso | SSH via Tailscale a partir de `odyssey` (Windows, pessoal) |
| Tailscale | `100.69.229.85` / nome `lambdaserver` (estável; IP da LAN muda: atual 192.168.1.54 via DHCP) |
| Recursos | Pode usar o máximo da máquina nos pipelines |

Regra de acesso: sempre usar o IP/nome Tailscale, nunca o IP da LAN.

## Armazenamento (design)
- Um único HDD USB bus-powered (WD3200BPVT 320 GB, ponte JMicron JMS578, `usb-JMicron_Tech_DB12345681BC-0:0`), montado por UUID no `/etc/fstab` com `nofail`:
  - `/mnt/datalake` (ext4, ~194 GB) — dados do lake (SeaweedFS, warehouse Iceberg, modelos, vetores).
  - `/mnt/scratch` (ext4, ~98 GB) — temporários/shuffle do Spark.
- Estado (2026-10-18): OK após replug. SMART PASSED, 0 setores realocados/pendentes. Load_Cycle_Count alto (~140k, estacionamento de cabeça) — vigiar.
- Fragilidade conhecida: sem alimentação própria, o disco falha (`Hardware Error ASC=0x44`) após mover/desplugar. Se ocorrer: trocar porta/cabo (USB 3 traseira), replugar, depois `sudo mount -a`.
- Disco é pequeno (320 GB): planejar retenção/limpeza dos dados do lake. Backup do essencial vai para o GitHub (código) — dados do lake não têm backup.
- HDD interno SATA de 1 TB (`sdb1`, NTFS "HardDrive", UUID `EECC70A6CC706B2B`) montado em `/mnt/hdd1tb` (ntfs3, rw, `nofail` no fstab; fstab anterior em `/etc/fstab.bak-20261018`). Marca de "sujo" limpa com `ntfsfix -d` em 2026-10-18; SMART PASSED. Contém ~210 GB de arquivos antigos do dono (`airela`, `backup`, `fotos celular jordana`, `Games`, `Google Drive`, `lambda2`).
  - **REGRA: nunca apagar, mover ou limpar arquivos existentes nesse disco.** Só escrever em `/mnt/hdd1tb/lambda-dump/` (backups, exports, dados frios).
  - NTFS não guarda permissões/links Linux nem serve para bancos ou SeaweedFS: usar só como despejo/backup.

## Scratch (SSD) — changed 2026-10-18
- Hot scratch lives on the SSD: `/srv/scratch/{spark-tmp,spark-work,rfb-extract}` (owner `lambda:datalake`, setgid). Spark `spark.local.dir` and the worker `--work-dir` point there (worker override: `/etc/systemd/system/spark-worker.service.d/scratch-ssd.conf`; previous conf in `/etc/spark/spark-defaults.conf.bak-20261018`).
- `/mnt/scratch` (HDD USB partition) is now only cold/overflow temp space.
- Rule: temp CSVs from extract go to `/srv/scratch/rfb-extract` and are deleted after the bronze commit.

## Project 1 — RFB full via PySpark (decisions 2026-10-18)
- Goal: whole RFB CNPJ base, PySpark, medallion to gold, SCD2 history of CNPJ attribute changes, orchestrated by Airflow, learning-oriented but production-like.
- Layout: `pipelines/commons/*.py` (config, logger, spark session, checks, manifest — DRY across projects), `pipelines/rfb/*.py`, `airflow/dags/`, `infra/`, `docs/adr/`.
- Landing: local ZIPs, configurable via `LANDING_URI` (file:// or s3://), default `/mnt/hdd1tb/lambda-dump/landing/rfb/ref=YYYYMM/`. Reuse the datalabs download (37-file contract, retries, ZIP size validation; see datalabs ADR 0009).
- Pilot month: **2026-09**. First prove the whole pipeline with 1 month; code must already be structured for many months (`ref_month` param everywhere, ordered backfill).
- SCD2 start month: **2026-07** (owner, 2026-11-30; `RFB_START_MONTH`, rule in `pipelines/rfb/month_order.py`), then 08 → 11
  in order. Stop after 2026-08 to review the first second-month MERGE (time, spill, disk, changes per column; ADR 0003
  amendment). The source publishes 2023-05 → 2026-11 (probed 2026-11-30); starting earlier means rebuilding silver.
  2026-08 reviewed 2026-12-02 (2 h 34 min, scratch peak ~51 GiB): `socio_hist` must be rebuilt with
  `pipelines/rfb/silver_reset.py` + 07/08 reload before 2026-09 (PJ document key fix).
- Bronze retention: **3 months**. Silver SCD2 keeps full history (stores only changes).
- Table format: **Delta Lake 4.1.0** (decided 2026-10-18, ADR 0001; goal: Databricks Data Engineer Associate). Named tables in an embedded Hive metastore on Postgres (`hive_metastore`). Iceberg stays available as catalog `lambda`.
- Keys: **natural keys** (estabelecimento `cnpj_basico+ordem+dv`; empresa/simples `cnpj_basico`; socios composite, validated on pilot data; a PJ partner's document is its 8-digit cnpj_basico since the source cut it from 14 digits in 2026-08, ADR 0003 amendment 2026-12-02). No md5. SCD2 change detection uses Spark `xxhash64` over tracked columns, compared only between versions of the same key.
- Serving: DuckDB over gold for DBeaver.

## Project 2 — ANP fuel prices, full history (decisions 2026-10-22, ADR 0006)
- Source: ANP portal page "Série Histórica de Preços de Combustíveis e de GLP" (224 files, ~5.4 GB, ~40 M rows:
  semestral ca/glp since 2004, mensal diesel-gnv/gasolina-etanol/glp since 2023, semanal last 4 weeks). One 16-column
  layout; some semesters are ZIPs (one behind a `.csv` name); irregular monthly/GLP names; gov.br throttles bursts.
- One DAG per layer, chained by assets (renamed 2026-11-29 from anp_pipeline/anp_dbt/anp_dbt_gold; history ids migrated
  by `infra/postgres/anp_dag_rename.sql`): `anp_bronze` -> `anp_silver` -> `anp_gold` (UI names "ANP 1/2/3 · ...").
- Flow: `anp00_preflight -> anp01_discover -> anp02_download -> anp03_bronze -> finalize`, DAG `anp_bronze`
  (`airflow/dags/dag_anp_bronze.py`, daily 08:00 BRT, created PAUSED; **the owner runs it**). No Spark, no SeaweedFS.
  Preflight BLOCKs when the landing path is not on its fstab disk (`/mnt/hdd1tb`; NTFS dirty -> runbook §7).
- Landing: local `LANDING_URI` + `anp/<kind>/<product>/<label>__<sha12>.<csv|zip>` (immutable, every version kept).
- Control: Postgres schema `ctrl` (`source_file` current state + `source_file_event` history; generic by `pipeline`)
  — exception to "ctrl = Delta" because the bronze load updates ctrl in the SAME transaction. `file_key` identity
  (`semestral/ca/2014-S1`, `mensal/glp/2026-09`, `semanal/glp/<page date>`), versions by sha256, size probes with a
  1-byte ranged GET (recent files; `--full-recheck` for all), exit 99 when up to date.
- Bronze: `anp_bronze.precos_raw` (Postgres, all text, LIST partitions by `_source_kind`, lineage `_file_key`,
  `_file_sha256`, `_record_no`, `_run_id`, `_ingested_at`) + `anp_bronze.precos_quarantine`. Reader: Python csv scan
  (field counts, encoding) then Polars fast path; COPY via psycopg3 (`pipelines/commons/pg.py`, autocommit conns).
- DDL `infra/postgres/anp_schema.sql` (idempotent; applied by the owner 2026-10-23, re-apply after changes).
- Survey batch ("lote de pesquisa") = file x collection month. `anp_bronze.batch_profile` (per batch and product:
  rows, distinct CNPJ/brands/cities/UFs, price avg/min/p50/max/stddev, missing) is computed by anp03 in the SAME
  transaction as the load (`--reprofile` recomputes); `anp_bronze.v_batch_matrix` pivots avg price per product.
  Grafana dashboard `lambda4-anp` ("ANP · Pipeline health & survey batches"): section 1 health (run, tasks, checks,
  ctrl files/events, Airflow runs + task logs, warnings), section 2 batch matrix + price/stations/brands series.
- Bronze quarantines all-blank CSV footer records as `empty_record` (WARN `bronze.empty_records`).
- Measured (2026-10-23, 915 k-row semester): read 1.8 s, COPY ~45 k rows/s with psycopg3 (psql/psycopg2 ~100 k/s:
  driver overhead, not indexes), profile ~12 s -> first full load ~30 min. Optional tuning: psycopg2/ADBC COPY.
- dbt project `dbt_lambda/` (owner-built, Claude helps on request; handoff `docs/handoff/2026-11-08_dbt_anp_silver.md`):
  venv `dbt_lambda/.venv` (dbt-core 1.12.6, dbt-postgres 1.11, dbt_utils 1.4.1), profile in the project (socket +
  peer, no password). Schemas: `anp_silver` (stg view + `anp__precos_coleta` incremental by month x product_group,
  one source per month: mensal > semanal > semestral, exact dups collapsed, `fl_conflito_preco`,
  `fl_preco_suspeito` = price outside [0.5, 2.0] x median of month x produto x UF), `anp_dq`
  (`dq_anp__carga_mes` funnel), `anp_ref` (seed `anp_produto_grupo`: group, unit, display order), `anp_gold` (next).
  Read grants: `infra/postgres/anp_dbt_grants.sql` + `+grants` (DBeaver uses role `dbeaver_ro`).
  DAG `anp_silver` (`airflow/dags/dag_anp_silver.py`, Cosmos DbtDag, scheduled by asset `ANP_BRONZE` from
  `pipelines/commons/assets.py`; paused, the owner triggers). Git: branch + PR per step (`feat/...`).
  Silver 2026-11-08: ~31.6 M rows, 0 NULL in key/measure/location columns, 22 posto/produto/dia groups with 2 prices.
- dbt observability (PR B, 2026-11-08): Elementary 0.26 in `dbt_lambda` (schema `anp_elementary`: every invocation,
  each Cosmos task included, records run/test results; create/upgrade with `dbt run -s elementary`, excluded from the
  DAG). `anp_dq`: `dq_anp__carga_mes` (bronze -> silver funnel), `dq_anp__qualidade_lote` (price quality gate per
  batch = month x produto: avg/median/min/max/p01/p99/CV, suspicious prices, MoM median and stations change; tests
  judge only the last `anp_gate_janela_meses` months), `dq_anp__qualidade_lote_uf`, `dq_anp__precos_suspeitos`;
  weekly-window tests on `ctrl.source_file` (newest weekly file <= 21 days, no week gap). Grafana board
  `lambda4-anp-dbt` ("ANP · Transformações dbt e qualidade"): end-to-end freshness/lag, Airflow anp_silver + Elementary
  runs/tests, funnel, quality gate, anp_silver logs (Loki).
- Gold (PR C, 2026-11-08, schema `anp_gold`, DAG `anp_gold` scheduled by asset `ANP_SILVER` emitted at the end
  of `anp_silver`; emits `ANP_GOLD`; shared Cosmos config `pipelines/commons/airflow_dbt.py`): `dim_calendario`,
  `dim_produto` (natural key), `dim_municipio` (md5 uf|municipio, 901), `dim_posto` SCD2 derived from the collection
  timeline (147,349 versions / 87,058 CNPJs; attributes from fuel rows, GLP-only resellers = `revenda_glp`; a BRANCA
  stretch between two stretches of the same brand is a source omission and inherits the brand),
  `fct_preco_diario` (posto x produto x dia, 31.6 M rows, incremental by month, conflicts -> avg/min/max/qt_precos,
  `fl_preco_suspeito` kept), serving `ag_preco_posto_atual` (last + previous price, 18 months) and
  `ag_preco_municipio_diario` (sum + count for exact roll-ups) for Streamlit, `ag_preco_semanal_uf` for Grafana/BI.
  Full build 11.5 min, PASS=48; incremental no-op 15 s. Sync fact x rebuilt dim (2026-11-29): post_hook
  `anp_repair_fct_posto_sk` re-keys stale `posto_sk` over the whole fact (`_posto_sk_repaired_at`, ~17 s); test
  `assert_gold_fato_posto_vigente` (exists + covers the day) replaced the `relationships` on posto_sk.
- Chain tracing (PR E, 2026-11-08, `pipelines/commons/chain.py`; DAGs stay chained by assets, no master DAG): the
  bronze success callback starts the chain; `anp_silver`/`anp_gold` have `chain_start` (origin from
  `triggering_asset_events`: event `extra.chain_origins`, else the producer run; manual run = own origin) ->
  dbt -> `publish_*` (origins into the asset event extra) -> `chain_end` (only leaf, all_done, closes their
  `audit.pipeline_run` with `pipeline` = dag id, fails a failed run). `audit.pipeline_chain` (one row per origin x run)
  + view `audit.v_anp_cadeia` (etapa, waits, durations, total, parada_ha_s). Pushgateway
  `lambda_chain_{emitted,consumed}_timestamp_seconds{asset,consumer}` -> alert `LambdaChainStalled` (30 min; rule
  unit test `infra/prometheus/tests/`). Grafana `lambda4-anp-dbt` row "Cadeia de ponta a ponta". The dbt DAGs are
  paused: the next bronze load alerts until they are unpaused.
- Streamlit app (PR D, 2026-11-08): `apps/anp_dashboard` (ported from datalabs, same filters/tabs/theme) over
  `ag_preco_posto_atual` + `ag_preco_municipio_diario`; venv `~/.envs/env-app` (Streamlit 1.66.1, psycopg 3); service
  `anp-dashboard` (`infra/systemd/`, on demand, 127.0.0.1:8501); role `anp_app_ro` (no password: pg_ident map
  `anp_app` lambda -> anp_app_ro over the socket, `infra/postgres/anp_app_role.sql` +
  `install_anp_app_peer_map.sh`; SELECT only on the two marts via dbt `grants`, read-only session).

## Project 3 — LC 214 legislation RAG + classe tributária (decisions 2026-11-28, ADRs 0007-0010)
- Study version, at full scale, of the datalabs LC 214 RAG and RTC projects (portfolio stays lean; lambda4 goes
  further). Code ported, formatting kept (diffable with datalabs): `pipelines/lc214/`, `pipelines/rtc/`,
  `pipelines/commons/ai/` (embeddings with per-model profiles, context sync, llm_usage, psycopg2 `db`).
  Glue to lambda4 observability: `pipelines/commons/step.py` (`current_step()` -> TaskRun) and
  `pipelines/commons/run_script.py` (runs a datalabs-style CLI as a TaskRun; exit 99 -> SKIPPED + `skip_reason`).
- venv `~/.envs/env-ai` (torch CPU, sentence-transformers, psycopg2, streamlit). HF cache `HF_HOME=/mnt/datalake/models/hf`
  (tasks run `HF_HUB_OFFLINE=1`: download models on purpose with `huggingface_hub.snapshot_download(allow_patterns=...)`;
  the `hf download` CLI takes ONE pattern per `--include`). Ollama models in `/mnt/datalake/models/ollama`.
- Lake: `LC214_LAKE=file:///mnt/datalake/lake` (landing/bronze/silver/lc214, landing/rtc). DDL:
  `infra/postgres/lc214_schema.sql` (schema `ai`: lc214_dispositivo/artigo/chunk, llm_call, lc214_trace) and
  `infra/postgres/rtc_schema.sql` (ref_rtc, ctrl.rtc_carga, ai.rtc_*); RTC typed layer = views `pipelines/rtc/views.sql`
  (no dbt, no NF-e here). audit.task_run layers `ai` and `quality` added.
- DAGs: `lc214_rag` (`airflow/dags/dag_lc214.py`, Mon 06:40; preflight -> lc01..lc04 -> health_checks (BLOCK parity by
  hash) -> lc05 gate -> lc06 gate (`golden_scope` dev|full) -> trace_retention -> finalize; pool `lc214_llm` = 1) and
  `rtc_ref` (`dag_rtc.py`, daily 06:20 or asset `lambda://lc214/serving/dispositivos`). Assets in `commons/assets.py`.
- Gates: lc05 checks the baseline fingerprint and counts cases (+ Wilson CI); lc06 counts cases, gates `answered`,
  refusal-collapse rule. Baselines `pipelines/lc214/eval_baseline.yml` / `answer_baseline.yml`, rewritten with
  `--write-baseline` in the same change; `baseline_ratchet.py` refuses a lowered baseline without PR label
  `baseline-lowered`. Golden set `law_version` 688c11ab8f25 (review log in the YAML).
- One trace per answer `ai.lc214_trace` (golden run, CLI `python -m pipelines.lc214.lc06_generate "pergunta"`, chat);
  `python -m pipelines.lc214.trace --last 10`. Chat: `apps/lc214_chat` (service `lc214-chat`, 127.0.0.1:8502, on demand); one question at a time through a
  process-wide gate (visible queue, `ai.lc214_trace.queue_ms`), warms the LLM on open, keep_alive 30 min, timeout
  (`LLMTimeout`) told apart from Ollama down.
- Grafana: `LC 214 · Saúde do RAG` (lambda4-lc214-health), `LC 214 · Qualidade do RAG` (lambda4-lc214-quality).
  Alerts `LC214RagStale`, `LC214GateFailed` (Prometheus rules).
- CI gate (ADR 0009): `.github/workflows/lc214-gate.yml` (`unit` hosted; `gate` self-hosted on lambdaserver, off until
  repo variable `LC214_SELF_HOSTED=true`, runner per `infra/github-runner/README.md`); by hand:
  `scripts/lc214_ci_gate.sh [--answers]` (database `lambda_ci`, temp lake, pipeline `lc214_ci`).
- Tests: `~/.envs/env-ai/bin/python -m pytest tests/test_lc214_* tests/test_rtc_* tests/test_llm_usage.py` (database
  tests run against the local Postgres inside rolled-back transactions; `LC214_TEST_DSN=` turns them off).
- Models: chosen by measurement on this CPU (ADR 0008; GTX 760 Kepler is not usable by Ollama): see the ADR for the
  sweep; `RAG_EMBEDDING_MODEL` / `LC214_GEN_MODEL` defaults live in code.
- RTC in the RAG (ADR 0010, accepted 2026-11-29): the RAG reads the RTC only through the bridge
  (`ai.rtc_lc214_fundamento`) and the `rtc.*` views. Level 1 = reverse panel under Fundamentos (SQL, no LLM);
  level 2 = route `rtc` (existing cClassTrib code -> facts + stored explanation, or bridge provisions as anchors
  for lc06; table facts are shown, never cited); level 3 = classification from a described operation (deferred).
  Level 2 code: `router.RtcIndex` + `route(..., rtc=)`, `pipelines/rtc/serving.py` (loaded by the caller, passed
  to lc06 as `rtc=`), percentages check for every LLM answer (`pipelines/commons/ai/numbers.py`, trace
  `numeros_sem_fonte`), trace `cclasstrib`/`rtc_sha`, outcome `classification`; golden types rtc_lookup /
  rtc_question / rtc_missing (contract index from the cases; lc05 `rtc_routing` checks the live table); the CI gate
  loads the RTC into `lambda_ci`.

## Project 4 — AI tax-auditor for NF-e (decisions 2026-12-05, designs 0002/0003, ADR 0012)
- Fiscal compliance with an AI agent as the auditor: NF-e items checked against the RTC/cClassTrib table and the law
  (rates, validity on `dhEmi`, base, amounts); facts from SQL, words from the LLM, the auditor decides. Synthetic data
  only (no RFB/CNPJ cross-checks). Storage budget ~20 GB (D2): ~1 M notes per synthetic year.
- Plan: `docs/design/0002-nfe-ai-tax-auditor.md` (problem, scope, rule catalog, D1-D5) and
  `docs/design/0003-nfe-auditor-swimlanes.md` (five lanes, DAGs, milestones 0-8, ADRs 0012-0017). Both accepted.
- Layout (ADR 0012): landing `<LANDING_URI>/nfe/{inbox,custody/<YYYYMM>/<batch_id>,rejected,truth}`; batch_id =
  `<lote>__<sha12 of controle_lote.json>`; Delta `nfe_bronze` (s3://bronze/nfe), `nfe_silver`, `nfe_ref`,
  `nfe_findings`, `nfe_gold`, `nfe_eval` (ground truth, gate tasks only); silver partitioned by issue month;
  `ctrl.delivery_batch` / `delivery_file` (Delta, generic by `pipeline`).
- Source simulator: `pipelines/nfe/simulator/gen_nfe.py` (ported from databricks-nfe-lakehouse, formatting kept;
  same seed = same notes; adds control v2 with per-file sha256, cancellation events `--cancel-rate`, `--truth-dir`).
  Default inbox `$LANDING_URI/nfe/inbox/lote_<ts>`, truth in `nfe/truth/` (the pipeline never reads it).
- Milestone 1 (2026-12-05): `pipelines/nfe/nfe00_preflight`, `nfe01_claim` (atomic rename into custody, sha256 per
  file), `nfe02_bronze` (binaryFile -> `nfe_bronze.xml_raw`, replaceWhere per batch), `nfe04_reconcile` (custody =
  bronze, rejection BLOCK at the end, budget WARN); DAG `nfe_ingest` (no schedule: Spark/SeaweedFS are on demand;
  paused, the owner triggers); Spark tasks use pool `rfb_spark`. Grafana `lambda4-nfe-load` ("NF-e · Saúde da carga",
  part 1). Tests: `tests/test_nfe_ingest.py`, `tests/spark/test_nfe_bronze.py`.
- Milestone 2 (2026-12-05, ADR 0012 amendment): `nfe03_silver` (contract `pipelines/nfe/silver_model.py`: column ->
  XML path + type, `from_xml` schema derived from it, `try_cast`) -> `nfe_silver.nota` / `item` / `evento` (replaceWhere
  per batch, partition `_issue_month` / `_event_month`), view `nota_status`, `nfe_silver.arquivo` (one outcome per
  bronze file: nota | evento | quarantine | resend). Entry-rule reasons -> `audit.quarantine` with `batch_id` (new
  nullable column, also in `audit.quarantine_summary`). Reconcile: custody = bronze = nota + evento + quarantine +
  resend; DAG step `silver` (pool `rfb_spark`), reconcile emits asset `NFE_SILVER`. Generator `--data-anomaly-rate`
  (own RNG, off by default, not in `--sujo`). Gate `python -m pipelines.nfe.gates.silver_truth` (by hand; only
  `pipelines/nfe/gates/` reads `truth/` and `nfe_eval`). Pilot: 2 batches, 5,511 files, 49/49 planted data anomalies
  caught, 0 false positives; silver ~45 s per 2,700-note batch. Tests: `tests/test_nfe_silver_contract.py`,
  `tests/spark/test_nfe_silver.py` (the Spark `lake` fixture clears the DeltaLog cache: one 2 GiB session (1 GiB until 3c) serves
  the whole suite).
- Before milestone 3 (2026-12-06, ADRs 0013/0014 accepted): findings model (item x rule x versions, deterministic
  `finding_id`, append-only + supersede in one MERGE, `authorizer_gap`, passes only as `rule_coverage` counts) and
  rule catalog `pipelines/nfe/rules/catalog.yml` (18 rules, all `to_validate`; only the owner validates; notices
  cite only validated, non-gap findings). Owner answers 2026-12-06: authorizer rules enforced from 2026-01-01 (2025
  = pilot, no gaps); D01 = UB16-10 formula for now; F01 seed starts with import CFOPs (3xxx) only (generator
  gains import notes, silver gains `v_ii`). NT 2025.002 v1.52 + v1.60 landed from the official portal in
  `<LANDING_URI>/nfe/ref/nt-2025.002/` (manifest + sha256); the portal's TLS chain is Let's Encrypt **Root YR** (not
  in Ubuntu's store): pass `nfe/ref/tls/20261206/root-yr.pem` to that host only, never install it system-wide. The
  ICP-Brasil bundle (`nfe/ref/icp-brasil/`) is for XMLDSig, not TLS. Rule index `nt_2025_002_index.csv`
  (`python -m pipelines.nfe.rules.nt_index`, needs `pdftotext`). Rate seed = RTC `ALIQUOTA_REFERENCIA` (2026 only;
  in `ref_rtc` since RTC contract v3). Tests: `tests/test_nfe_rule_catalog.py`.
- Milestone 3a (2026-12-06, ADR 0012/0014 amendments): `pipelines/nfe/nfe05_ref_sync.py` (by hand until the
  `nfe_audit` DAG of 3c) mirrors 12 `ref_rtc` tables into `nfe_ref.rtc_*` as SCD2 by `_rtc_seq` (= `ctrl.rtc_carga`
  carga_id; `_valid_to_seq` exclusive; SCD2 in Python, one commit per table, `pipelines/nfe/reference.py`),
  `nfe_ref.rtc_version`, parity every run (BLOCK `nfe.ref_parity`), view `nfe_ref.rate_seed` (RTC
  `ALIQUOTA_REFERENCIA`, RTC contract v3), rule set = catalog + seeds content-addressed (`rule_set.lock.json`, pin
  with `python -m pipelines.nfe.reference`; BLOCK `nfe.rule_set_unbumped`) -> `nfe_ref.rule_set` / `rule_catalog` /
  `cfop_cst_seed`. F01 = import CFOP 3xxx must use a cClassTrib allowed on the Duimp. Asset `RTC_REF` emitted by
  rtc_ref `load_reference`. Catalog has 18 rules. Tests: `tests/test_nfe_reference.py`,
  `tests/spark/test_nfe_reference.py`.
- Milestone 3b (2026-12-06, ADR 0012/0013 amendments): `gen_nfe.py` (version lambda4-3) `--fiscal-anomaly-rate` plants
  16 labels in rotation (one per L0/L1 rule except B02, not plantable on RTC 1.7.3) on the first fitting item, truth
  column `item`; `--import-rate` (CFOP 3102, DI, II, series 890) and `--return-rate` (return of a clean batch note,
  mirrored items, series 891); each option has its own RNG, other notes byte-identical (tested). Silver adds item
  `v_ii`, `v_frete`/`v_seg`/`v_desc`/`v_outro`, `v_fcp`, `v_icms_uf_dest`, `v_fcp_uf_dest`, `n_di`, `id_dest`,
  `modelo`; note `v_ii`, `v_fcp`, `dest_id_estrangeiro`, `dest_cod_pais` (write with `mergeSchema`). Rule set 0.3.0.
  3c must skip classification-dependent rules when A01-A03 fail (A03 defect also breaks B01/C01). Tests:
  `tests/test_nfe_generator_fiscal.py`.
- Milestone 3c (2026-12-06, ADR 0012/0013/0014 amendments): engine `pipelines/nfe/nfe06_audit.py` (+ `audit_rules.py`
  evaluation, `audit_model.py` tables/scope) -> `nfe_findings.finding` (append-only, one MERGE per run inserts new
  deterministic ids and supersedes: replaced / cleared; views `finding_current` / `finding_history`), `rule_coverage`
  (not judged + reason per rule x month), `audit_batch` (written last). Scope from state: new / silver-reloaded
  batches, items touched by a new RTC version, everything after a new rule set; nothing pending = exit 99. Reference
  as of `_rtc_seq`, IBS/CBS rows only (mirror gained `tributo_situacao_tributaria`, 13 tables), end dates inclusive,
  classification gate A01->A02->A03. Gate `python -m pipelines.nfe.gates.findings_truth` (recall 100 %, 0 FP, gap as
  the catalog says, every planted rule exercised) promotes the rule set; DAG `nfe_audit` (`NFE_SILVER | RTC_REF`,
  paused; gate emits `NFE_FINDINGS`). Rule set 0.5.0 promoted (0.4.0 failed the real gate: items of pre-3b batches
  lacked `modelo`; the engine now reads note attributes from `nfe_silver.nota`). Real lake: 3 batches, 25,770 items,
  260 findings, 233 authorizer gaps. Grafana `lambda4-nfe-audit` ("NF-e · Auditor L0/L1"). Tests:
  `tests/test_nfe_audit.py`, `tests/spark/test_nfe_audit.py` (real RTC snapshot from the local Postgres; simulated
  RTC v2/v3 re-audit, B02 on a synthetic annex closure).
- Milestone 4 (2026-12-07, ADR 0012/0013 amendments): gold `pipelines/nfe/nfe07_gold.py` (+ `gold_model.py`,
  `gold_recompute.py`) -> `nfe_gold.item_audit` / `note_audit` (partition `_issue_month`), `risk_issuer_month`,
  `risk_rule_month`, `risk_code_month`, `audit_batch_index` (`conferido` = reconciled + audited + promoted + gold
  reconciled), `gold_build` (last). Scope = issue months of audit runs not yet consumed (+ late cancellations), exit 99
  when none; reads only findings of promoted rule sets (BLOCK). Item Δ = its lead finding's (largest |Δ|, no double
  count); tax at stake = positive Δ on authorized notes. Before writing: reconcile silver = gold per month and every
  Δ recomputed by `gold_recompute` (plain Decimal, imports nothing from the engine), both BLOCK. Postgres serving copy
  schema `nfe_gold` (one transaction, parity BLOCK) for Grafana `lambda4-nfe-conformity` ("Auditor fiscal ·
  Conformidade"); DAG `nfe_audit` step `gold` after the gate emits `NFE_GOLD`. Real lake: 25,770 items, 260 findings,
  99 Δ recomputed / 0 mismatches, 3/3 batches conferido, R$ 971.91 at stake (B01, informational). Tests:
  `tests/test_nfe_gold.py`, `tests/spark/test_nfe_gold.py` (`rtc_snapshot` fixture now in `tests/spark/conftest.py`).
- Milestone 5 (2026-12-07, ADR 0015): bounded agent `pipelines/nfe/agent/` — `router` (rules, no LLM: audit_batch,
  explain_note, indicator, draft_notice refused until verdicts, law/rtc delegated to the LC 214 assistant, clarify,
  out_of_scope), `catalog` (named DuckDB queries over the Delta gold with per-parameter validators; fetch via Arrow, no
  pytz), `legal` (rule grounds + RTC bridge -> `ai.lc214_dispositivo` text; `NoLegal` when Postgres is down),
  `factpack` (canonical JSON sha; stale gold / empty gold refused, unknown batch/key/month -> clarify), `render`
  (pt-BR tables + template narrative), `writer` (Ollama via lc06's client, JSON schema, `ai.llm_call` app `nfe_agent`;
  `NFE_AGENT_LLM=off` kill switch, `NFE_AGENT_MODEL`, `NFE_AGENT_TIMEOUT_S`), `guards` (numbers / citations / rule ids /
  claims about a rule;
  one regeneration, then the template), seal + stamp, `store` (`ai.nfe_report`, `ai.nfe_agent_trace`,
  `ai.nfe_agent_eval`, DDL from code). CLI `python -m pipelines.nfe.agent "audite o último lote" [--no-llm] [--json]`.
  Gate `python -m pipelines.nfe.agent.eval [--no-llm] [--write-baseline]` over `golden_set.yml` (22 cases, slots filled
  from the gold) + `agent_baseline.yml`; DAG `nfe_agent_eval` (Mon 07:30, paused, pool `lc214_llm`). Real lake:
  33/33 green, LLM acceptance 10/11 (gemma4 26b, prompt c8d74465a4a5); a batch report takes 4-9 min on this CPU
  (`NFE_AGENT_TIMEOUT_S` default 1200: the first call also loads the model). Tests:
  `tests/test_nfe_agent.py`, `tests/spark/test_nfe_agent.py` (fake LLM).

## Model policy (set by the owner)
- Use **Opus 5.5** to write/generate code (precision); **Sonnet 5.5** for general discussion and planning (token economy). Prioritize Opus 5.5 when in doubt about code correctness.

## Control vs audit vs logs (owner's rule)
- **`ctrl`** = Delta tables in bucket `s3a://ctrl/`. ONLY reference/resume control for downloads: which `ref_month` was downloaded, when, status, and where to resume (e.g. 202608 downloaded -> proceed to 202609). History is kept.
- **`audit`** = Postgres schema `audit` in database `lambda` (read by Grafana via `grafana_ro`). Pipeline logs and audit: runs, tasks, dq events, full and parsed log lines, in the structure best for Grafana tables/panels. Do not mix with ctrl.
- Structured JSON logs (one event per line) go to Loki via Alloy; metrics via Pushgateway/Prometheus; alerts via Alertmanager.
- Failure policy: **BLOCK** only for model-breaking failures (contract file missing/unreadable, bronze 0 rows, month out of order for SCD2, natural-key duplicates in silver); everything else is **WARN** (continue, log to audit, metric, alert). Bad CSV rows go to quarantine, never silently dropped. Severity lives in one place in `pipelines/commons`.
- Every script exposes as much pipeline-health information as possible, task by task and for the whole orchestration (observability and reliability are the premise of every lab).

## Running PySpark here
- Python: `~/.envs/env-data/bin/python` (pyspark 4.1.0, delta-spark 4.1.0, duckdb). Run with
  `SPARK_HOME=/opt/spark SPARK_CONF_DIR=/etc/spark PYSPARK_PYTHON=$HOME/.envs/env-data/bin/python`.
- Config (cluster, Delta, Hive metastore, s3a, secrets): `/etc/spark/spark-defaults.conf` (mode 600). Template: `infra/spark/spark-defaults.conf.template`.
- Extra jars: `infra/spark/install_jars.sh`. Metastore schema: `infra/hive/README.md`. Smoke test: `infra/smoke/smoke_delta.py`.
- Buckets (SeaweedFS S3): `bronze`, `silver`, `gold`, `ctrl`, `warehouse` (Iceberg), `mlflow`. Secrets: `~/.config/lambda/secrets/` (never in git).
- Learning report for the owner: `docs/learning/`.

## Pipeline code (state 2026-10-21)
- Reference: `docs/architecture.md` (flow, DAG, lineage per step, data model, observability map, runbook). ADRs 0001-0005, 0011. Study reports `docs/learning/01..06` (pt-BR).
- `pipelines/commons/`: settings (`lake_uri`, `pg_dsn`, env file), pg (COPY of Polars frames), file_ctrl (Postgres ctrl of file sources), health (preflight probes), airflow_ops (`TracedBashOperator`), refmonth, context (Airflow ctx, `airflow_task_id`), logger (JSON lines with `trace_id`/`span_id`), audit (best-effort sink + spool), metrics (Pushgateway), tracing (OTel SDK spans, no-op when off), dq (THE severity registry), task (`TaskRun`/`run_task`, exit 0/99/1, SIGTERM -> recorded failure, one span per attempt), http, landing, spark, ctrl (Delta control + `InMemoryCtrl`), csv_split, quarantine, lake (DuckDB views over Delta via the metastore), delta_stats (`audit.delta_table_stats`), scd2 (generic SCD2 MERGE, rollback, as_of, table properties `lambda.scd2.last_month` / `lambda.scd2.pending_month`; call `prepare_month` before `apply_month`; inputs staged as local Delta, Delta's source copy off; history tables with deletion vectors, ADR 0011), disk_guard (every `spark_session` cancels its jobs below `LAMBDA_SCRATCH_RESERVE_GIB`=25 free on `spark.local.dir`, BLOCK `spark.scratch_reserve`), finalize_run, airflow_callbacks.
- `pipelines/rfb/`: contract (37 files, columns, fixed CODES), source, rfb00_preflight, rfb01_download, rfb02_extract, rfb03_bronze, silver_model + rfb04_silver (SCD2), rfb05_gold (`--target dims|estabelecimento_atual|socio_atual|fato_mudanca_cadastral|agg_estabelecimentos_mensal`), rfb06_maintenance.
- Silver runs each SCD2 entity as two Spark applications (`-dedup` -> local stage `/srv/scratch/rfb-stage/`, `-merge`):
  2026-07 took 82 GiB of SSD scratch in one application (ADR 0005 amendment). The `*_hist` tables use deletion vectors
  (ADR 0011, upgraded by the 2026-08 task): the MERGE writes only changed rows; rfb06 purges files > 5 % deleted.
- DAG `rfb_pipeline` = `airflow/dags/dag_rfb.py` (symlinked into `~/airflow/dags/lambda4`): 24 tasks, params `ref_month` (required, no default) and `refresh_atual` (off = skip the `*_atual` tables on intermediate backfill months), preflight BLOCKs a month out of order (`preflight.month_order`), pools `rfb_spark`(1) / `rfb_extract`(1), skip on exit 99, finalize `all_done` (fails if the run failed). Unpaused, no schedule (checked 2026-11-30); **only the owner triggers it** (never trigger it without being asked).
- Real data: first full DAG run 2026-10-21 (`manual__2026-10-21T11:01:33.444773+00:00`, ref 2026-09): SUCCESS in 3 h 33 min,
  23/23 tasks, 0 BLOCK, 3 WARN (socios 292 exact dups + 31 conflicting keys, empresas 1 conflicting key -> quarantine).
  Slowest: estabelecimentos.silver 53 min (root cause: regex-heavy typing ~73 us/row CPU + a useless `dropDuplicates`
  hash aggregate in the same stage; the window spill was a symptom), maintenance 69 min (Delta OPTIMIZE defaults call
  every file < 1 GiB small: rewrote the fresh 96-file silver tables and 2688-file gold), gold.estabelecimento_atual
  17 min. Tuned the same day (ADR 0005), see Pendências 3.
  Datalake 47 GB used after the run (VACUUM keeps 168 h of old files).
  **2026-10-21 (after the tuning): silver SCD2 reset** (4 `*_hist` tables dropped, files removed from s3://silver, `silver.*` watermarks of the 4 SCD2 entities deleted; bronze 2026-09 + landing kept) to reload from older months. Silver accepts months only oldest -> newest (2026-07, then 08, then 09); source confirmed to publish 07/08/09.
- Tests: `~/.envs/env-data/bin/python -m pytest` (`tests/test_chain.py` = chain tracing; `tests/test_anp_pg.py` = real Postgres inside a rolled-back transaction, skipped if ctrl has ANP rows; `tests/spark/` = local Spark + Delta in a temp folder, never the lake; `-m "not spark"` to skip). Lint: `ruff check pipelines tests airflow infra apps`.
- Known issue: the Delta SQL extension breaks `spark.sql(..., args=...)` (UNBOUND_SQL_PARAMETER). Use the DataFrame API; literal SQL only with values from code.
- Known noise: `ERROR HiveAlterHandler: Failed to alter table` after Delta writes is harmless.
- **Spark is pinned to 4.1.0** (ADR 0002). Never upgrade Spark or Delta alone.

## Observability (state 2026-10-21, ADR 0004 phases 1 and 2)
- Postgres `audit`: pipeline_run, task_run (+airflow_task_id), dq_event, log_event (monthly partitions, 90 d), quarantine_summary, health_check, delta_table_stats, pipeline_chain, views v_last_runs / v_task_latest / v_dq_open / v_logs_recent / v_trace_spans / v_anp_cadeia. DDL: `infra/postgres/audit_schema.sql` (idempotent).
- Loki: `job=lambda-pipelines` (pipeline JSON events) and `job=airflow-tasks` (raw Airflow task logs, labels dag_id/task_id/attempt/level). Airflow logs live in `/var/log/lambda/airflow`.
- Prometheus: `job=lambda_pipeline` (Pushgateway batch metrics), `airflow_*` (Airflow OpenTelemetry, standard `OTEL_EXPORTER_OTLP_METRICS_*` env since 2026-10-21 -> Alloy OTLP :4318 -> remote write; Prometheus runs with `--web.enable-remote-write-receiver`). Rules: `infra/prometheus/rules/lambda_pipeline.yml` (reload: `sudo systemctl reload prometheus`).
- Grafana folder "Lambda4" (renamed from "Lambda4 · RFB" on 2026-10-23): dashboards as code `infra/grafana/build_dashboards.py` -> `infra/grafana/install.sh`; `infra/grafana/validate_dashboards.py` runs every query. Do not edit dashboards in the UI (not persisted).
- Traces (phase 2, installed 2026-10-21): `pipelines/commons/tracing.py` (OTel SDK 1.44 in env-data) -> OTLP/HTTP
  Alloy `127.0.0.1:4318` -> Tempo 3.1 (`127.0.0.1:4417` gRPC in, `:3200` API; on demand; `/var/lib/tempo`, 14 d;
  config `infra/tempo/`, `apt-mark hold tempo`). `trace_id = md5(run_id)` (same as `audit.v_trace_spans`); span per
  TaskRun attempt (`<task_id>[<entity>]`), timed `log_event` (`seconds`/`latency_ms`) = child span, dq checks = span
  events, root span `<pipeline>.run` by `finalize_run` (or by a standalone manual task). Flags:
  `LAMBDA_OTEL_ENABLED` (default 1), `LAMBDA_OTEL_ENDPOINT`. No collector at start-up -> no-op with one warning.
- Airflow traces on (`AIRFLOW__TRACES__OTEL_ON` + `OTEL_TRACES_EXPORTER=otlp_proto_http` +
  `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` in `~/.config/airflow.env`, versioned in `infra/airflow/observability.env`):
  plus `OTEL_SERVICE_NAME=airflow` (without it spans arrive as `unknown_service`; applied by the Airflow restart of
  2026-10-21, also names the metrics' `job="airflow"`), its own trace per DAG run (`dag_run.rfb_pipeline` -> `task_run.<t>` -> `worker.<t>`); the DAG's
  `TracedBashOperator` passes `TRACEPARENT`, our spans link to `worker.<task>`. Verified on the first real run: 146
  spans in one tree, every task attempt linked to Airflow's trace.
- Grafana datasources for Loki/Alertmanager/Tempo are versioned in `infra/grafana/datasources-observability.yaml`
  (-> `/etc/grafana/provisioning/datasources/obs-plus.yaml`; Loki "Trace in Tempo" derived field, Tempo -> logs/metrics).
  Alloy stores `trace_id`/`span_id` as Loki structured metadata. Tempo port 4317 is NOT used (Phoenix owns it).
- Spark Thrift Server (JDBC over Delta, DBeaver): `sudo systemctl start|stop spark-thrift` (on demand, 2 cores / 2 GB), `jdbc:hive2://localhost:10000`.
- `lab` is versioned in `infra/bin/lab` (install: `install -m 0755 infra/bin/lab ~/.local/bin/lab`).

## Owner access (from odyssey, via Tailscale + SSH)
- Postgres for DBeaver: role `dbeaver_ro` (read-only: `audit`, `analytics`, `analytics_elementary` in db `lambda`); the owner sets its password with `sudo -u postgres psql -c "\password dbeaver_ro"`. Never paste passwords in chat or git. `lambda` is superuser (peer auth on the server).
- Manual control from DBeaver (2026-11-08): role `lambda_rw` (`infra/postgres/lambda_rw.sql`, idempotent): DML on `ctrl` + `audit`, SELECT on the anp_*/analytics schemas, no DDL/TRUNCATE, not superuser; lock_timeout 10 s, idle-in-transaction 10 min, statement 15 min. Password only in `~/.config/lambda/secrets/pg_lambda_rw_password` (600). Prefer `UPDATE ... SET download_status/bronze_status = 'PENDING'` over DELETE in `ctrl.source_file`.
- DBeaver: use its SSH tab (host `lambdaserver`, user `lambda`) -> Postgres `127.0.0.1:5432`, db `lambda`.
- One tunnel for the UIs: `ssh -N -L 8080:127.0.0.1:8080 -L 3000:127.0.0.1:3000 -L 8088:127.0.0.1:8088 -L 4040:127.0.0.1:4040 -L 18080:127.0.0.1:18080 -L 5433:127.0.0.1:5432 -L 10000:127.0.0.1:10000 -L 8501:127.0.0.1:8501 -L 8502:127.0.0.1:8502 lambda@lambdaserver` (8501 = ANP Streamlit, 8502 = LC 214 chat).
- Reading Delta: `pipelines/commons/lake.py` -> `duckdb_lake()` gives DuckDB views with the metastore names (`rfb_bronze.*`, `ctrl.*`, `audit.quarantine`) over `delta_scan`; Spark (`build_spark(..., master="local[4]")`) for history/time travel/CDF. Notebook: `notebooks/rfb_bronze_explore.ipynb`, kernel **Python (lambda-data)**. Commit notebooks WITHOUT outputs (they contain cadastral data).
- Bronze lives in SeaweedFS S3 `s3://bronze/rfb/<entity>/` (Delta: `_delta_log/` + `_ref_month=YYYYMM/*.zstd.parquet`), physically under `/mnt/datalake/seaweedfs`.

## Stack (systemd nativo, sem Docker) — comando de saúde: `lab`
| Grupo | Serviço | Porta |
|---|---|---|
| dados | PostgreSQL 16 (+pgvector 0.6) — bancos: airflow, iceberg_catalog, lambda, mlflow, phoenix | 5432 |
| dados | SeaweedFS (master/volume/filer/S3) | 9333 / 9340 / 8888 / 8333 |
| orquestração | Airflow 3 (api-server, scheduler, dag-processor, triggerer) | 8080 |
| orquestração | dbt + Elementary (report) | 8090 |
| spark | master / worker / history / thrift (Spark **4.1.0** em `/opt/spark`, fixado pelo Delta) | 8088 / 8089 / 18080 / 10000 |
| observabilidade | Prometheus, Alertmanager, Grafana, Loki, Alloy (+OTLP 4318), Tempo (OTLP gRPC 4417), Pushgateway, node/postgres exporters | 9090 / 9093 / 3000 / 3100 / 12345 / 3200 / 9091 / 9100 / 9187 |
| ia | MLflow, Phoenix, Qdrant, Ollama | 5000 / 6006 / 6333 / 11434 |
| apps | ANP dashboard (Streamlit, `anp-dashboard`) | 8501 |

Todos os serviços escutam em localhost; acesso remoto por **túnel SSH** (`lab urls`).

## Layout no servidor
- `~/.envs/env-{ai,airflow,data,dbt,mlflow,phoenix}` — venvs isolados por domínio (uv).
- `~/airflow/{dags,plugins,logs}`, `~/dbt/lambda_dbt`, `~/pipelines/`.
- `~/NN-*.sh` — scripts idempotentes de provisionamento (01-base … 10-ai-stack). `~/NN.log` = logs.
- `~/.local/bin/lab` — painel de saúde. Alias `s3l` = aws CLI contra SeaweedFS S3.

## Convenções (decididas em 2026-10-18)
- Código do projeto em `~/lambda4` (clone do repo); scripts de infra versionados em `infra/`.
- Git: branch principal **`master`**, push direto permitido. Criar branch só para testes específicos. CI/CD fica para depois de definirmos o que construir.
- **Commits, código, comentários e docs técnicos em inglês.** Conversa com o dono em pt-BR.
- Autenticação GitHub: `gh` (HTTPS, keyring) como `engrodrigoa`; identidade git global já configurada.
- Segredos fora do git (`.env`/arquivos em `~/.config/lambda/`, `.gitignore` obrigatório).
- Medalhão: bronze → silver (SCD2) → gold, em **Delta** no SeaweedFS S3, transformações em **PySpark**, orquestração Airflow.
- Todo pipeline: idempotente, com checks BLOCK/WARN (`pipelines/commons/dq.py`), audit no Postgres, métricas no Prometheus, logs no Loki, alertas no Prometheus/Alertmanager, dashboards como código.

## Ciclo de vida dos serviços (aplicado em 2026-10-18)
- **Sobem no boot (enabled):** postgresql, airflow (api-server, scheduler, dag-processor, triggerer), elementary-report, grafana, prometheus, alertmanager, pushgateway, node/postgres exporters, tailscaled.
- **Sob demanda (disabled no boot):** seaweedfs, spark-master/worker/history, spark-thrift, mlflow (depende de seaweedfs), qdrant, ollama, phoenix, anp-dashboard.
- **alloy, loki e tempo sobem no boot desde 2026-11-08** (~200 MB): logs/traces do Airflow e dos pipelines sempre coletados, sem o ruído `Connection refused` do OTel. Ligar/desligar com `sudo systemctl start|stop <unit>` até existir `lab start|stop`.
- Alertas de "alvo fora do ar" para serviços sob demanda são esperados; refinar regras do Alertmanager depois.

## Pendências conhecidas
1. Considerar disco maior/com fonte própria para o datalake (320 GB, bus-powered).
2. Implementar `lab start|stop`; silenciar alertas "alvo fora do ar" dos serviços sob demanda.
3. ~~Ajustes da 1ª execução real~~ — **feito em 2026-10-21** (ADR 0005, relatório `docs/learning/06`), a confirmar na próxima execução: (a) silver: tipagem sem regex por passo (73 → 34 µs/linha, saída idêntica) + dedup numa única window + 192 partições de shuffle; medido local: trecho do dedup 338 → 182 s (×5,56 ≈ 32 → ~17 min no real) → `estabelecimentos.silver` esperado 53 → ~38 min; (b) optimized writes no silver/gold (~256 MiB por arquivo; local: 5 × 185 MB em vez de 35 × 27 MB, sem custo extra) + `rfb06 --optimize auto` (só tabelas com ≥ 8 arquivos e média < 64 MiB; min/maxFileSize 64/256 MiB) → `maintenance` esperado 69 → ~10–15 min; (c) `spark.ui.showConsoleProgress=false` padrão em `build_spark`; (d) métricas do Airflow via `OTEL_EXPORTER_OTLP_METRICS_*`/`OTEL_METRICS_EXPORTER` (nomes `airflow_*` e `job="airflow"` iguais, dashboards validados), Airflow reiniciado → `service.name=airflow` conferido no Tempo (via bootstrap de tracing do Airflow; a árvore da DAG aparece na próxima execução).
4. CI (rodar `pytest` e `ruff` a cada push) depois do primeiro pipeline completo validado.
5. Backfill de meses anteriores: silver só aceita meses em ordem a partir do primeiro carregado, que é `RFB_START_MONTH` = 2026-07 (reconstruir para começar mais cedo).
6. ANP (projeto 2): aplicar `infra/postgres/anp_schema.sql`, primeira execução pequena à mão (runbook `docs/architecture-anp.md` §7), depois a carga completa pela DAG `anp_bronze`; projeto dbt silver/gold e Streamlit (`env-app`, papel `streamlit_ro`) feitos pelo dono.
