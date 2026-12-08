# ADR 0015 — NF-e bounded agent: intents, query catalog, fact pack, guards, seal, degraded mode

**Status:** proposed (2026-12-07), with the code of milestone 5; accepted when the owner merges that PR. Project 4
(AI tax-auditor), required before milestone 5 of [design 0003](../design/0003-nfe-auditor-swimlanes.md). Builds on
the findings model ([ADR 0013](0013-nfe-fiscal-findings-model.md)), the rule catalog
([ADR 0014](0014-nfe-rule-catalog-and-rate-seed.md)) and the gold (ADR 0012/0013 amendments of milestone 4).

## Context

The auditor asks in Portuguese: "audite o lote de outubro", "explique a nota 5226…", "quanto de IBS em risco por
cClassTrib em outubro?". Design 0002 §5.3 and design 0003 §3.3 set the rules for answering:

* **P1:** facts come from SQL and words from the LLM. There is no free text-to-SQL.
* **P2:** the auditor decides. The system drafts, and nothing leaves without an approver.
* **P6:** local models only (Ollama, ADR 0008).
* **Every number in a text is in the facts it was written from**, and a report says "conferido" only when the data
  behind it is proven.
* **The audit never depends on the model being up:** a deterministic report always exists.

What exists to reuse:
* the LC 214 router and the generator's Ollama client, with its timeout and unavailable errors;
* the percentage check (`commons/ai/numbers.py`) and `ai.llm_call`;
* the RTC serving and its bridge to the law (ADR 0010);
* the gold in Delta, which DuckDB reads through the metastore (`commons/lake.py`).

## Decision

### 1. Intents, decided by rules (no LLM in the routing)

`pipelines/nfe/agent/router.py` reads the request with regular expressions on accent-free text:

| Intent | Recognized by | Parameters |
|---|---|---|
| `audit_batch` | a batch id (`lote_…__<sha12>`), or "lote" with "último" / an issue month | `batch_id`, or a month that names exactly one batch |
| `explain_note` | a 44-character access key | `chave_acesso` |
| `indicator` | "quanto / ranking / maiores" + a dimension (cClassTrib, emitente, regra, UF) | `dimension`, `months` (optional), `metric` |
| `draft_notice` | "notificação", "autorregularização" | refused for now: a notice cites only *procedente* findings, and verdicts arrive in milestone 6 (ADR 0016) |
| `law`, `rtc` | the LC 214 router finds a citation or a cClassTrib code and nothing NF-e-specific | delegated to the LC 214 assistant (not answered here) |
| `clarify` | an unknown batch, key or month; two batches for one month | asks back and names what was not found |
| `out_of_scope` | anything else | refuses, as lc06 does |

A month is read as "outubro de 2026", "10/2026", "2026-10" or "202610". A bare month name takes the year of the newest
gold build.

### 2. Query catalog: named, parameterized, DuckDB over the gold

`pipelines/nfe/agent/catalog.py` holds every query the agent may run.
* Each entry has a name, the SQL with `$name` parameters bound by DuckDB, and a validator per parameter (regex or
  type, plus range).
* It reads `nfe_gold.*`, the current findings (`nfe_findings.finding WHERE superseded_at IS NULL`), the coverage of
  the audit run that judged a batch, `audit.quarantine` and `nfe_ref.rule_catalog`.
* The legal texts come from Postgres:
  * the rule's LC 214 grounds;
  * the provisions the RTC bridge links to the codes in the findings, with their literal text from
    `ai.lc214_dispositivo`.
  * The source is injected (`pipelines/nfe/agent/legal.py`): `PgLegal` in production, `StaticLegal` in tests,
    `NoLegal` when Postgres is unreachable (the report is still produced, with an empty legal basis).
  * A provision's text is the provision and everything below it, in the law's order, cut at 900 characters. The
    prompt gets at most 350 characters per provision and 3,000 for all of them; past that budget a provision is named
    by its label only and stays in the legal basis (F01 alone brings articles 65 to 78).
* SQL never comes from the request. A value that fails its validator never reaches a query.
* DuckDB results are fetched through Arrow: DuckDB's own fetch needs `pytz` for `timestamptz`, which env-data does not
  have.

### 3. Fact pack: the only input of the writer

* **Built** from the catalog's results by `pipelines/nfe/agent/factpack.py`.
* **Contents:** the intent and its *resolved* parameters (the latest batch or a month comes back as the batch id); the
  facts; the queries run (name, parameters, row count; the milliseconds go to the trace, or the hash would change on
  every run); the legal basis; the rule ids and batches it speaks of; and the stamp:
  * `rule_set_version` and whether it is promoted;
  * `rtc_seq` / `rtc_sha`;
  * `law_version`;
  * the gold build id and time.
* **Hash:** canonical JSON (sorted keys, decimals as strings) hashed with sha256 (`fact_pack_sha`). The same gold and
  request give the same hash.
* **Refusals** (lane 3):
  * **A stale gold is refused.** An audit run that no gold build has consumed means findings newer than the gold
    (`NFE_FINDINGS` after the last `NFE_GOLD`).
  * **A fact pack with no facts is refused** (an unknown key, a batch outside the gold): the answer is `clarify`, and
    nothing is invented.

### 4. Two writers on one fact pack

* **The deterministic report is the backbone.** Its tables (summary, findings by rule, items ranked by tax at stake,
  what was not audited, legal basis, stamp) are rendered from the fact pack by Python templates in pt-BR. They are
  never written by the model.
* **The LLM writes only the narrative:** the synthesis, the reading of each rule's findings, and the suggested
  posture (guidance or self-regularization vs. field audit).
  * It writes in pt-BR (D5), with structured output (JSON schema), the LC 214 generator's client, the model of
    ADR 0008 (`NFE_AGENT_MODEL`, default `LC214_GEN_MODEL`) and a fixed seed.
  * Every call is recorded in `ai.llm_call` (app `nfe_agent`).
* **Template narrative (degraded mode).** It has the same section titles, filled from the facts by fixed sentences.
  It is used when:
  * the LLM is off (`NFE_AGENT_LLM=off`, the kill switch) or unavailable (down, timeout);
  * the model's narrative fails a guard twice.

### 5. Guards on every narrative (lane 4)

* **Numbers.**
  * Every number in the text must be among the numbers of the fact pack. Both Brazilian (`1.234,56`) and plain
    (`1234.56`) forms are accepted, and a percentage is compared by its value.
  * The fact pack's numbers come from:
    * its numeric values;
    * the digit runs and written numbers of its strings (keys, codes, provision ids, "NT 2025.002");
    * the day, month and year of its dates and of its YYYYMM months.
  * Not sources: hashes and finding ids (their digits would ground almost any small number), and the law's literal
    text except its percentages (as `commons/ai/numbers.py`: a narrative may not borrow an amount from a provision).
  * Rule ids are read before numbers (the `01` of `B01` is not a number), and a formatted CNPJ
    (`11.368.513/0001-76`) is read as its 14 characters. Numbers written as words are not read.
  * A number not there is a violation (`numeros_sem_fonte`).
* **Citations.**
  * A provision of the LC 214 the text cites (parsed by the LC 214 router) must be in the fact pack's legal basis:
    the same article, and every level both name (§, inciso, alínea) equal. Citing the article of a provision shown,
    or a provision below one shown, passes; a sibling inciso does not.
  * A rule id (`A01`–`F02`) must be among the fact pack's rules.
* **Claims about a rule** (added in the pilot, 2026-12-07). A reading keyed by a rule must not affirm what that rule's
  facts deny: an authorizer gap when the rule has none, tax at stake when it has none (a negation such as "sem
  imposto em risco" is not an affirmation). The first real narrative had every number right and still called two
  rules (D01, F02) authorizer gaps; the numbers guard cannot see a wrong word next to a right number. Violations go
  to `afirmacoes_contra_os_fatos`.
* **Regeneration.** A violating narrative is regenerated once, with the violations listed in the prompt. A second
  failure falls back to the template narrative. The trace records both attempts.

### 6. Seal ("conferido") and reproducibility stamp (lane 5)

* **A report is "conferido" only when** all of these hold:
  * every batch behind it is `conferido` in `nfe_gold.audit_batch_index` (reconciled, audited at its current silver,
    promoted rule set, gold reconciled);
  * the stamp's rule set is promoted;
  * the final narrative passed the numbers, citation, rule and claim checks.
* **Otherwise** it says "não conferido" and lists the reasons.
* **A template narrative can be conferido.** The seal is about the data and the numbers, not about who wrote the
  sentences.
* **Every report ends with the stamp:** rule set version and sha, `rtc_sha`, `law_version`, model and digest, prompt
  version, `fact_pack_sha` and writer (`llm` | `template`).

### 7. Storage and traces (Postgres, schema `ai`)

The agent creates both tables itself (idempotent DDL, read grants for `grafana_ro` / `dbeaver_ro`):

* **`ai.nfe_report`:** one row per answer.
  * The answer: request, intent, parameters, outcome.
  * The fact pack (jsonb) and its sha.
  * The text: narrative, rendered report, writer.
  * The checks: seal and its reasons, guard results.
  * The stamp: model, prompt version.
  * Links: `trace_id`, `llm_call_id`s.
  * The approved text and its fact pack stay together (design 0003 §3.3).
* **`ai.nfe_agent_eval`:** one row per golden case × pass (`llm_off` / `llm_on`), with its failures and trace id.
* **`ai.nfe_agent_trace`:** one row per answer.
  * The answer: intent, outcome, refusal reason, `fact_pack_sha`.
  * The queries run, with milliseconds.
  * The writer and its attempts.
  * Tokens and the latency split (catalog, LLM, guards).
  * `numeros_sem_fonte`, citation violations.
  * Run context.

### 8. Golden set and gate (`nfe_agent_eval`)

* **The cases.** `pipelines/nfe/agent/golden_set.yml` holds requests in pt-BR with the expected intent, parameters,
  outcome and checks.
* **Slots.** The data is synthetic and changes with the lake, so a case names slots (`{batch_most_findings}`,
  `{note_with:B01}`, `{month_of:batch_most_findings}`). The gate fills them from the gold with named catalog queries.
  A slot it cannot fill is a failed case, not a skipped one.
* **The gate.** `pipelines/nfe/agent/eval.py` runs every case through the same code path as the CLI, twice:
  * **LLM off:** every answerable case must produce a template report;
  * **LLM on:** the narratives of the model.
* **What must hold:**
  * routing and parameters 100 %;
  * expected outcomes 100 %;
  * 0 unsourced numbers and 0 citation violations in the final texts;
  * the same fact pack sha on a second build.
* **What is baselined per model and prompt version** (`agent_baseline.yml`, as lc06): the share of LLM narratives
  accepted without fallback. A drop beyond the tolerance fails.
* **LLM down during the gate:** a WARN (`nfe.agent_llm_unavailable`); the template pass still gates.
* **Where it runs:** DAG `nfe_agent_eval` (weekly, paused, pool `lc214_llm`), by hand, and in the tests with a fake
  LLM.

### 9. Interface

* **CLI:** `python -m pipelines.nfe.agent "audite o lote …" [--no-llm] [--json]`.
* **Chat:** the auditor app is milestone 6. It calls the same `agent.answer()`.

## Pilot on the real lake (2026-12-07)

Gold of milestone 4 (3 batches, 25,770 items, 260 findings), law 688c11ab8f25, model `gemma4:26b-a4b-it-qat`
(digest 2dd70431afed), prompt c8d74465a4a5, this CPU (no GPU).

* **Template pass:** the 22 golden cases in 9 s: catalog 50–600 ms per answer (a batch report runs 13 queries), guards
  under 20 ms, 0 unsourced numbers, every fact pack stable on a second build.
* **LLM pass:** 11 reports in 39 min. A batch report is ~6,200 prompt tokens and ~1,000 generated (230–510 s; the
  first call also loads the model: the default 600 s timeout was exceeded once, the template report came out as
  designed); a note dossier or an indicator ~1,300–2,000 prompt tokens (50–100 s).
* **Guards at work:** 10 of 11 narratives accepted (baseline 10/11), 3 of them after the one regeneration; the one
  fallback was a batch report whose two attempts both called F02 an authorizer gap. Violations seen: an invented sum
  (`127,27` in a note dossier) and claims about a rule against its facts; no citation outside the legal basis.
* **What the seal still does not prove:** the posture the model suggests (it proposed a field audit for R$ 971.91
  at stake, against the template's threshold of R$ 10,000 per issuer). Wording and judgment are reviewed by the
  auditor (milestone 6, agreement metrics).

## Alternatives considered

* **Let the LLM write the whole report, tables included.** Rejected: the model would copy numbers it can get wrong,
  and the guard would reject whole reports for one digit. Deterministic tables and a model-written narrative keep
  every number checkable and the text human.
* **Route with the LLM.** Rejected: routing must be exact and reproducible (golden set at 100 %), and it is cheap with
  rules. The LLM's job is words.
* **Read the Postgres serving copy instead of the Delta gold.** Rejected: it lacks most items and the findings'
  evidence. DuckDB over Delta answers in seconds without Spark (design 0002 §5.1).
* **Store reports in Delta.** Rejected: reports are single interactive rows that the review and notice flow
  (milestone 6) updates and joins with verdicts. That is Postgres's job (design 0002 §5.1).

## Consequences

* **Code:** `pipelines/nfe/agent/`:
  * `router`, `catalog`, `factpack`, `writer`, `guards`, `render`, `store`, `agent`, `eval`, `__main__`;
  * `golden_set.yml` and `agent_baseline.yml`;
  * DAG `airflow/dags/dag_nfe_agent_eval.py`;
  * dq checks `nfe.agent_*`.
* **Notices are not here.** `draft_notice` is recognized and refused until verdicts exist (ADR 0016, milestone 6).
* **`law` and `rtc` requests are delegated, not answered.** Merging the two assistants in one chat is the auditor
  app's job.
* **Two facts are not proven by the seal:** the reference parameter a finding cites (proven by the findings gate) and
  the model's wording beyond numbers and citations (proven by the golden set and, later, by review agreement).
