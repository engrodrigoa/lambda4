# ADR 0007 — LC 214 legislation RAG at full scale in lambda4 (port of the datalabs project, then further)

**Status:** accepted (2026-11-28)

## Context

The datalabs portfolio (github.com/engrodrigoa/datalabs) has a governed RAG over the LC 214/2025 (IBS/CBS/IS): the
Câmara PDF as the primary source, a parser with invariants, small-to-big chunks, Postgres + pgvector, a router that
sends citations to SQL, a retrieval gate (lc05) and an answer gate (lc06) against committed baselines. It also has the
"classe tributária" (RTC) project: the official cClassTrib tables of the Receita calculator, a bridge from their legal
references to LC 214 provisions and an LLM explanation per classification (datalabs ADRs 0010–0015, 0018–0022).

Datalabs is kept lean on purpose: it must be reproducible on a laptop and every public claim must be provable. An
external review (2026-11-09) listed what that leanness left open for the RAG: the answer gate only runs on an 11-phrasing
subset with a 3B model, the gate never runs on a pull request (C2/X1), 15 database tests never run in CI (C1), the
gate does not check the baseline's ruler (C3), its fiscal group has almost no teeth (R3), a skipped gate looks green
(F1), there is no trace per request (O1), a red parity check does not stop the evaluation (F2), and parity counts
rows where the ADR itself says a count cannot see a swap (D6).

lambda4 is the owner's study lab: one machine (i7-4771, 4 cores / 8 threads, 32 GB DDR3, no usable GPU), native
systemd stack, Airflow 3, Postgres 16 + pgvector 0.6, Ollama, Grafana/Loki/Prometheus/Tempo. It does not need to be
reproducible by others, so it can spend hours of CPU where the portfolio cannot.

## Decision

1. **Port, do not rewrite.** `pipelines/lc214/` and `pipelines/rtc/` are the datalabs code with imports rewired; the
   formatting is kept (ruff per-file ignores) so the two stay diffable. The scripts keep their CLI contract (exit 0 /
   99 / other) and report through `current_step()`.
2. **lambda4's observability, not datalabs'.** `pipelines/commons/step.py` maps `current_step().add/set/label` onto the
   lambda4 `TaskRun` (counters → audit.task_run columns, everything else → `metrics` jsonb), and
   `pipelines/commons/run_script.py` runs any such script inside a TaskRun (audit, Pushgateway, a span of the run's
   trace, SIGTERM recorded) — the equivalent of the datalabs runner. Data health is `TaskRun.check` with severities
   in `pipelines/commons/dq.py` (no `checks.yml`). Two audit layers are added: `ai` and `quality`.
3. **Storage.** The lake is a folder on the datalake disk (`LC214_LAKE=file:///mnt/datalake/lake`, same keys as the
   portfolio's S3 layout, write-then-rename per object, report/manifest written last). SeaweedFS is an on-demand
   service and the LC 214 is a few MB. Serving tables, vectors, LLM usage and traces live in schema `ai` of database
   `lambda` (`infra/postgres/lc214_schema.sql`); the database tests use psycopg2 (the driver the SQL was written for).
4. **The golden set is labelled data with a review log.** The Câmara PDF changed since the datalabs labels
   (0cf36f4433ce → 688c11ab8f25: LC 235/2026 rewrote art. 82 § 11 I and added art. 174 § 12). G2 stopped the run as
   designed; the review (no case labels arts. 82 or 174) is recorded in `golden_set.yml` next to the new
   `law_version`. The port was verified by reproducing the datalabs retrieval baseline exactly with the same model
   (e5-small: fiscal success@k 0.387, formal 0.480, context recall 0.651 / 0.767).
5. **Gates with teeth** (audit C3, R3, F1, F2, D6):
   * lc05 checks the baseline's fingerprint (golden set, embedding model, chunker, parser, k, retriever settings;
     `eval_baseline_fingerprint_mismatch`), compares cases instead of 4-decimal ratios (a drop of exactly the
     tolerance no longer fails by rounding) and reports a 95% Wilson interval per metric;
   * lc06 compares cases, adds `answered` (answers shown to answerable phrasings) and a **refusal-collapse** rule: a
     group that answered before and answers nothing now fails whatever the tolerance;
   * every exit 99 records `skip_reason` (up_to_date | optional_layer_missing), every gate `gate_verdict`; the health
     (amended 2026-12-02: when the script does not set it, `run_script` records the script's last event code, e.g.
     `llm_unavailable`, `law_not_loaded`, else the neutral `exit_99`, never a default `up_to_date`)
     task checks that each gate judged within 8 days (WARN) and that every LLM call and phrasing left its row;
   * `health_checks` is BLOCK on content parity by an aggregate hash of (id, row_hash), single version, vector-id
     parity and same law: a red store stops the gates (datalabs ran them with `fail_on="never"`).
6. **One trace per answer** (audit O1): `ai.lc214_trace`, written by `lc06_generate.answer()` for every caller (golden
   run, CLI, chat): route, anchors, context articles, hit chunks and top-1 distance, tokens, latency split (retrieval,
   load, prompt, answer), the model's flag, the barrier that refused, the citations after resolution, the answer, a
   fingerprint, the `ai.llm_call` id, the TaskRun or chat session. Best-effort on its own connection; `trace_id` in
   the payload and in `ai.llm_call.tags`, never a Loki label; the question text is stored (public law, lab; a real
   deployment would need a retention policy — here 90 days, task `trace_retention`).
7. **A chat layer** (`apps/lc214_chat`, Streamlit on env-ai, service `lc214-chat`, 127.0.0.1:8502) calls the same
   `answer()` the gate judges: nothing in the UI decides what an answer is. Each question is answered on its own (a
   follow-up without its article is routed to `clarify`, never guessed); 👍/👎 is stored on the trace and listed in
   Grafana as golden-set candidates.
8. **Orchestration.** DAG `lc214_rag` (weekly, NONE_FAILED between steps as in datalabs; pool `lc214_llm` with one
   slot for embedding, evaluation and generation; params `golden_scope` dev | full, `force`, `pdf`) and DAG `rtc_ref`
   (daily or on the asset `lambda://lc214/serving/dispositivos`). RTC is imported for coherence, not extended: its
   dbt layer is three views (`pipelines/rtc/views.sql`), the NF-e adherence models are not ported (no NF-e here).
9. **Dashboards** `LC 214 · Saúde do RAG` (did it run, what did each step and each request cost) and `LC 214 ·
   Qualidade do RAG` (each gate's value against the floor it was judged by, contracts, signals of real questions).
   Alerts outside Airflow: `LC214RagStale` (no run for 8 days, from the Pushgateway's last value) and
   `LC214GateFailed`.
10. Models and the CI gate have their own ADRs (0008, 0009).

## Consequences

+ The portfolio's open items for the RAG are closed here with code and measurements, without making datalabs heavier.
+ The same code path serves the golden run, the CLI and the chat, and all of them are traced.
− Two copies of the LC 214 code (datalabs and lambda4) can drift. The port keeps the formatting and the module names
  so a `diff -r` stays readable; fixes found here that matter for the portfolio go back there by hand.
− `ai.lc214_trace` grows with every question; retention is a weekly task.
− The answer gate depends on Ollama: when it is down, `generate_answers` exits 99 with `optional_layer_missing` and the
  liveness check warns after 8 days instead of turning the run red.
