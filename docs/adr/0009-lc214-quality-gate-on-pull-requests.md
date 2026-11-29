# ADR 0009 — The LC 214 quality gate runs on the pull request (self-hosted runner on lambdaserver)

**Status:** accepted (2026-11-28); the self-hosted job is off until the runner is registered (owner's step)

## Context

In datalabs the retrieval gate (lc05) runs in the weekly DAG, not on the pull request: a change to the retriever,
the chunker or the golden set is judged only after the merge (review findings C2/X1), and the 15 database tests are
always skipped in CI (C1). The reason is cost and reproducibility: the gate needs Postgres + pgvector, the embedding
model and the parsed law, and the answer gate needs an LLM for about an hour of CPU. A GitHub-hosted runner has none
of them warm. lambda4 has all of them, always on, and is not meant to be reproducible elsewhere. It had no CI at all.

## Decision

1. **Two jobs** in `.github/workflows/lc214-gate.yml`, on pull requests that touch the RAG, RTC, chat or their tests:
   * `unit` (GitHub-hosted): ruff + the unit tests of the RAG, the bridge and the chat; database tests skip.
   * `gate` (self-hosted, labels `self-hosted, linux, lambdaserver`): the database tests on the real Postgres +
     pgvector, then `scripts/lc214_ci_gate.sh`.
2. **What the gate judges: the code of the change, on isolated data.** The script re-runs lc01 (the lake's current
   PDF, never the Câmara site: a source that is down must not fail a PR), lc02, lc03 (real tokenizer), the golden
   contract, lc04 load + embed into database **`lambda_ci`** (own `ai` schema; the live `lambda.ai.*` is never
   touched), and lc05 against `eval_baseline.yml` with the fingerprint check (ADR 0007). `lambda_ci` persists between
   runs: vectors sync by set difference, so only chunks the change altered are re-embedded. With the PR label
   `gate:answers` (or a manual dispatch) the answer gate (lc06, dev subset) runs too.
3. **The baseline ratchet.** A change that rewrites a baseline lower would pass its own gate. Before judging,
   `pipelines/lc214/baseline_ratchet.py` compares the change's baselines with `origin/master`'s, in cases: a gated
   metric that drops fails the job unless the PR carries the label `baseline-lowered` — lowering the bar is a
   reviewed decision, like an acceptance criterion written before the experiment. A changed fingerprint (new model,
   new golden set) is printed so the reviewer sees what the new ruler buys or costs.
4. **Observable like a pipeline.** The gate's tasks run through `run_script` under pipeline `lc214_ci`
   (run id `ci__<branch>__<sha12>_<time>`): audit.task_run, Pushgateway, traces in Tempo, the same Grafana queries.
5. **Safety on a public repository.** The self-hosted job runs only for branches of this repository
   (`head.repo.full_name == github.repository`): a fork PR never reaches the lab machine. It is off until the
   repository variable `LC214_SELF_HOSTED` is `true`, so the workflow never waits for a runner that does not exist.
   One gate at a time (`concurrency`). Installation and removal: `infra/github-runner/README.md`.
6. The same script runs by hand on the server before a push: `scripts/lc214_ci_gate.sh [--answers]`.

## Consequences

+ "The RAG has a CI gate" becomes true in lambda4: a regression of retrieval is red on the PR, before the merge.
+ The database tests (guards `mass_delete_blocked`, `store_shrink`, the lc05 gate machine) run on every gated PR.
− The gate depends on one machine: if lambdaserver or the datalake disk is down, gated PRs wait (the `unit` job still
  runs). Merging without the gate is then the owner's explicit call.
− A self-hosted runner is a standing integration with GitHub on the lab machine: one more service to keep updated.
− Two places judge retrieval (PR and the weekly DAG): the PR sees code changes, the DAG sees data changes (a new law).
