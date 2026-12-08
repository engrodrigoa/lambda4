# Design 0003 — Swimlanes of the AI tax-auditor (project 4)

**Status:** ACCEPTED (owner, 2026-12-05). Builds on [design 0002](0002-nfe-ai-tax-auditor.md) (problem, scope,
decisions D1–D5). This document plans the flow stage by stage; the milestones and the ADRs it requires are at the
end (§7, §8). Nothing here is built yet.

The format follows the owner's NF-e projects (`on-premise-nfe` docs/02_fluxo.md, `databricks-nfe-lakehouse`
docs/fluxo.md): every column of the map is a stage, every lane answers a different question about it. This project
adds one lane, because here the product *is* a judgment and the judge must be measured.

## 1. The five lanes

| Lane | Question | When it fails, the problem is... | Who acts |
|---|---|---|---|
| **1. Load** | what enters, what leaves, where is it written? | of construction | engineering |
| **2. Observability** | did it run, reach the end and lose nothing? | of **process**: reprocess, investigate the run | engineering |
| **3. Data quality** | is the input fit to be audited? | of the **source**: quarantine, the issuer resends | source |
| **4. Auditor quality** | does the auditor (rules and LLM) find what is wrong, and only that? | of the **judge**: a rule, a reference, a prompt or a model is wrong; the new version is not promoted | engineering + tax specialist |
| **5. Proof and governance** | does the user get the right thing, can it be reproduced, and did a human decide? | of **trust**: the report or notice cannot be published | auditor |

Two separations carried over from design 0002 and made concrete here:

* **A fiscal finding is not a failure.** Lanes 2 and 3 judge the pipeline and the input; a batch with a thousand
  critical findings is a healthy run (design 0002 §2.4).
* **Two kinds of batch.** The *delivery batch* (`lote de entrega`) is what the source delivers (one folder, one
  control file); it is the unit of load, custody and lane 2. The *audit batch* (`lote de auditoria`) is a scope
  chosen by filters (period, issuer, `cClassTrib`, risk); it is the unit of reports and notices. A delivery batch
  is audited as soon as it lands; an audit batch reads findings that already exist.

## 2. Load lane: the flow and the orchestration

```mermaid
flowchart LR
    G["gen_nfe.py<br/>(ported from databricks-nfe-lakehouse)"] -->|"delivery batch:<br/>XMLs + controle_lote.json"| IN[("landing inbox/")]
    IN --> C["custody<br/>sha256, immutable copy"]
    C --> B["bronze<br/>raw XML, Delta"]
    B --> S["silver<br/>nota · item · evento · quarantine"]
    RTC[("rtc_ref<br/>Postgres ref_rtc")] -->|"asset RTC_REF (new)"| R["reference sync<br/>RTC SCD2 in Delta"]
    S --> E["audit engine L0/L1<br/>Spark"]
    R --> E
    SEED[("rule catalog ·<br/>rate seed")] --> E
    E --> F[("findings<br/>Delta, append-only")]
    F --> GOLD["gold<br/>risk marts · batch index"]
    F --> Q2["L2 queue<br/>(Postgres)"]
    Q2 --> L2["L2 classifier<br/>Ollama, pool lc214_llm"]
    L2 --> SUG[("suggestions<br/>Delta")]
    GOLD --> APP["auditor app<br/>chat · reports · review · notices"]
    SUG --> APP
```

**Orchestration**, chained by assets like ANP (no master DAG; `pipelines/commons/chain.py` traces the chain;
`catchup=False` everywhere; created paused, the owner triggers):

| DAG | Trigger | Steps | Emits |
|---|---|---|---|
| `nfe_ingest` | schedule (scans the inbox; processes every pending delivery batch in one run, exit 99 when none) | preflight → claim batches → custody → bronze → silver → reconcile → finalize | `NFE_SILVER` |
| `rtc_ref` (exists) | daily / `LC214_SERVING` | unchanged + **emit `RTC_REF` only when the table version changed** | `RTC_REF` (new) |
| `nfe_audit` | `NFE_SILVER` **or** `RTC_REF` | reference sync → scope (new items, or items whose code changed in the new table version) → L0/L1 → supersede → auditor gate → gold (as built: after the gate, so only a promoted rule set reaches it) | `NFE_FINDINGS` (gate), `NFE_GOLD` (gold) |
| `nfe_l2` | `NFE_FINDINGS` | select queue → classify (one item at a time, pool `lc214_llm`) → write suggestions → L2 gate | `NFE_SUGGESTIONS` |
| `nfe_agent_eval` | weekly | report/notice golden set through the same code path as the app → gate | — |
| source simulator | by hand (CLI) or a paused DAG with `ref_date` | `gen_nfe.py` writes delivery batches into the inbox | — |

Reports and notices are **on demand** (the auditor asks in the app); there is no scheduled report in v1.

## 3. The lanes stage by stage

### 3.1 Data stages

| | Source (generator) | Custody | Bronze | Silver | Reference |
|---|---|---|---|---|---|
| **1. Load** | `gen_nfe.py` (D4) delivers one folder per batch: `procNFe` XMLs, `controle_lote.json` (counts, sum of `vNF`, file list with sha256) and the manifest (ground truth, never read by the pipeline). Catalog drawn from real NCM × `cClassTrib` pairs of the RTC; anomaly matrix 1:1 with the rule catalog + semantic anomalies (design 0002 §8) | claim the batch (atomic move), sha256 per file, immutable copy under `LANDING_URI/nfe/…` (landing disk, D2) | raw XML as text, one row per file, append-only Delta, partitioned by delivery month; lineage `_batch_id`, `_file_sha256`, `_run_id` | Spark `from_xml` with a schema contract → `nota`, `item` (with the IBS/CBS groups), `evento`, note status; cancelled notes leave the audit; identical resend dropped, same key with other content quarantined | RTC tables mirrored from `ref_rtc` into Delta as SCD2 by table version (as `databricks-nfe-lakehouse` docs/rtc.md); rate seed and rule catalog as small versioned Delta tables |
| **2. Observability** | batch arrived? age of the oldest pending batch; control file present? | control × files, file by file (missing, extra, hash differs) → delivery control (`ctrl`, owner's rule) | files in custody = rows in bronze; duration, attempts, bytes; `audit.delta_table_stats` | bronze = valid + quarantine + dropped resends, per batch; freshness from issue to silver | which table version is in use (`rtc_sha`); sync rows in/upd/del; time since the last version check |
| **3. Data quality** | the truth of reference: what the control declares and the manifest | none blocks: raw is evidence; identity only (same hash = resend, same key + other hash = alert) | none | **error → quarantine**: malformed XML, invalid key/DV, no protocol or `cStat` ≠ 100, same key other content, event without note. **BLOCK** (dq.py) only for model-breaking cases: control file unreadable, bronze 0 rows, natural-key duplicates in silver | source rules respected (numeric version order, business key per version, NCM prefixes, exceptions); BLOCK before the merge if the reference is broken, so the audit never runs on a half-loaded table |
| **4. Auditor quality** | the manifest is the ground truth for everything downstream | — | — | data anomalies of the manifest × quarantine: 100 %, no false positive | reference parity: Delta mirror = Postgres `rtc.*` on the same `rtc_sha` (counts and a content hash) |
| **5. Proof** | declared totals | documents in custody, last integrity check | — | quarantine counts and reasons (shown in reports as "not audited") | the `rtc_sha` that every finding and report will cite |

### 3.2 Audit stages

| | Audit engine (L0/L1) | L2 classifier | Gold |
|---|---|---|---|
| **1. Load** | one Spark plan per scope: items × reference on `dhEmi` × rule catalog × rate seed → one row per item × failed rule: grade, expected vs declared, Δ per tax, rule version, `rtc_sha`. Append-only; a re-audit writes new rows and sets `superseded_by` on the old ones (P7) | queue = items L0/L1 cannot judge on product (codes without an NCM list), prioritized by value and risk; candidates filtered by SQL (in force, NF-e-allowed, NCM-compatible); the LLM picks one and cites the provision; one suggestion row per item × run | risk per issuer / rule / code / period (counts, Δ), the audit-batch index, the inputs of the dashboards and of the agent's query catalog |
| **2. Observability** | items in scope = items evaluated (none skipped); findings per rule this run vs last; duration, Spark spill, `disk_guard` | queue size and age; items per hour; LLM latency and tokens (`ai.llm_call`); timeouts; degraded mode on/off | findings = gold totals (counts, Δ); freshness from issue to gold; chain stage in `audit.v_*_cadeia` |
| **3. Data quality** | items whose required fields are missing are *not judged* by the rule that needs them (counted, shown as coverage), never silently passed | inputs complete (description, NCM, candidates ≥ 1); zero candidates is a finding about the reference, not an LLM call | orphan keys, superseded findings excluded from current views |
| **4. Auditor quality** | **gate on the ground truth**: per rule, recall 100 % and no false positive on the synthetic set; a rule-set version that fails is not promoted (baseline + ratchet as ADR 0009) | **gate**: top-1 accuracy among candidates, refusal rate, citation validity, against the semantic anomalies of the manifest; baseline per model/prompt version (as lc05/lc06) | Δ recomputed independently from silver = Δ in gold |
| **5. Proof** | every finding carries its evidence and versions (P4); the reference SCD2 answers "what did we believe on date X" (time travel only covers the VACUUM window, ADR 0012 §5) | a suggestion is never a finding (grade *review*); shows its candidates and citation | the numbers the reports and notices quote |

### 3.3 Consumption stages

| | Agent and reports | Review | Notice | Dashboards |
|---|---|---|---|---|
| **1. Load** | router (extends `pipelines/lc214/router.py`): `audit_batch`, `explain_note`, `indicator`, `draft_notice`, plus the existing `rtc`, `law`, `clarify`. Each intent runs named queries of the **query catalog** (DuckDB over the gold) → **fact pack** (JSON, hashed) → L3 writes the text in pt-BR (D5); LC 214 provisions come through the bridge (`ai.rtc_lc214_fundamento`) | open findings and suggestions are synced from Delta to the Postgres review queue; the auditor marks *procedente* / *improcedente* / comment; verdicts flow back to the lake | from *procedente* findings of one issuer × audit batch: fact pack → notice draft (pt-BR, plain language, D3) → auditor approves, edits or discards | Grafana as code (`infra/grafana/build_dashboards.py`): **NF-e · Saúde da carga**, **Auditor fiscal · Conformidade** (findings, Δ, issuers, codes), **Auditor fiscal · Qualidade do auditor** (gates, L2, reports, agreement) |
| **2. Observability** | one trace per answer (as `ai.lc214_trace`): intent, queries, fact-pack hash, tokens, latency split, model; queue time | queue size, age of the oldest open item, verdicts per day | drafts, approvals, discards, time to approve | each dashboard has its health row; `infra/grafana/validate_dashboards.py` runs every query |
| **3. Data quality** | a fact pack built from a stale gold (older than the last `NFE_FINDINGS`) is refused | a verdict on a superseded finding is moved to its successor or reopened | a notice can only cite findings still current and *procedente* | — |
| **4. Auditor quality** | **guards on every answer**: numbers check (`pipelines/commons/ai/numbers.py`: every number in the text is in the fact pack), citations resolved against the context shown, refusal when the fact pack is empty; **golden set** of requests (`nfe_agent_eval`) with baseline | agreement rate between verdicts and findings, per rule and per level (in use, not only on synthetic data) | the same guards as reports; golden cases for notices | gate history against floors |
| **5. Proof** | the report's **seal** ("conferido") only when: the batch reconciled source → gold, the rule-set version is promoted, and the numbers check is clean. Otherwise the report says "não conferido" and why. Reproducibility stamp: rule version, `rtc_sha`, `law_version`, model, prompt, fact-pack hash. If the LLM is down, the deterministic template report is produced (degraded mode) | every decision has an author and a time (P2) | nothing exists outside the system without an approver (P2); the approved text and the fact pack are kept together | the conformity numbers on the board are the gold, the same numbers the reports quote |

## 4. Where the lanes touch

* **Findings serve lanes 1, 4 and 5.** They are the product (1), they are compared with the manifest (4), and they
  are the evidence the report cites (5). One table, three readers: nothing recomputes them on the side.
* **The fact pack serves lanes 4 and 5.** The guards check the text against it (4); its hash in the stamp proves
  which facts the text was written from (5).
* **The manifest serves lanes 3 and 4.** Data anomalies measure the quarantine (3), fiscal and semantic anomalies
  measure the auditor (4). The pipeline never reads it; only the gates do.
* **Reviews serve lanes 4 and 5.** Agreement measures the auditor in use (4); the verdict is the human decision (5).
* **The RTC version serves lanes 1, 2 and 5.** It drives the re-audit (1), its age is monitored (2), and it is
  cited by every finding and report (5).

## 5. Error, warning, finding, suggestion: where each one goes

| Situation | Example | Destination | Who acts |
|---|---|---|---|
| **Process failure** | batch with fewer files than declared, task failed, reference sync broken | delivery control `INCOMPLETE` / run failed; BLOCK in `dq.py` when the model breaks | engineering reprocesses |
| **Data error** | truncated XML, invalid DV, same key with other content | quarantine with the reason | source resends |
| **Data warning** | field needed by a rule missing | coverage counter; the rule does not judge the item | shown in the report as "not audited" |
| **Fiscal finding** | reduction not in force on `dhEmi`, NCM outside the code's list | findings (Delta), grade and Δ | auditor reviews |
| **L2 suggestion** | description does not fit the reduced-rate code | suggestions, grade *review* | auditor reviews |
| **Auditor error** | a planted anomaly not found, or a finding where none was planted | gate fails; the rule-set / model / prompt version is not promoted | engineering + tax specialist |
| **Guard violation** | a number in the report not in the fact pack, a citation outside the context | the text is refused; regenerated once, else the template report | automatic, logged |

Rule that holds it together, as in the NF-e projects: **a green run is not a healthy audit.** Health comes from the
delivery control, the reconciliation and the gates, not from the DAG state.

## 6. What is reused, what is new

| Need | Reused from lambda4 | New |
|---|---|---|
| Task contract, audit, metrics, logs, traces, chain | `commons/task.py`, `audit.py`, `metrics.py`, `logger.py`, `tracing.py`, `chain.py`, `finalize_run.py`, `airflow_ops.py` | assets `NFE_SILVER`, `RTC_REF`, `NFE_FINDINGS`, `NFE_SUGGESTIONS` in `commons/assets.py` |
| Spark, Delta, disk | `commons/spark.py`, `disk_guard.py`, `delta_stats.py`, `scd2.py` | NF-e XML schema contract, silver models |
| Landing, quarantine, control | `commons/landing.py`, `quarantine.py`, `ctrl.py` | delivery-batch control and reconciliation |
| Severity of pipeline checks | `commons/dq.py` (the one registry) | NF-e check codes |
| Reference | `pipelines/rtc` (Postgres), `rtc_ref` DAG | Delta SCD2 mirror, rate seed, rule catalog |
| Query engine for the agent | `commons/lake.py` (DuckDB over Delta) | query catalog |
| LLM, routing, guards, traces | `lc214/router.py`, `lc06_generate.py`, `commons/ai/numbers.py`, `llm_usage.py`, `lc214/trace.py`, baseline + ratchet | intents, fact pack, report/notice writers, template report, golden sets |
| Generator | `databricks-nfe-lakehouse` `gerador/gen_nfe.py` (D4) | RTC-grounded catalog, anomaly matrix, semantic anomalies |
| App | `apps/lc214_chat` patterns (process-wide LLM gate, queue, warm-up) | auditor app: chat, reports, review queue, notices |

## 7. Milestones

Each milestone delivers a stage **with its lanes together**, and closes only when its criterion is verified with
numbers (the owner's rule in the NF-e projects).

| # | Delivery | Done when |
|---|---|---|
| **0** | designs 0002 and 0003 | accepted by the owner |
| **1** | generator ported, landing, custody, bronze, delivery control, health board (part 1) | pilot batch: control = files = bronze rows; sizes measured against design 0002 §8.1 before the year is generated |
| **2** | silver (nota, item, evento, status), quarantine | bronze = valid + quarantine + resends per batch; data anomalies of the manifest 100 %, no false positive. **Done 2026-12-05:** 2 pilot batches (5,511 files) reconciled, 49/49 planted data anomalies caught, 0 false positives |
| **3** | reference sync (Delta SCD2 + parity), rate seed, rule catalog, L0/L1 engine, findings, auditor gate | every planted fiscal anomaly found, no false positive; simulated new RTC version re-audits only the affected items and supersedes, never rewrites  **3a done 2026-12-06:** reference mirror (12 RTC tables, SCD2 by `_rtc_seq`, parity), rate seed view, rule set 0.2.0 in Delta with its lock (ADR 0012/0014 amendments); **3b done 2026-12-06:** generator plants 16 fiscal anomalies (one per L0/L1 rule except B02) on their item, import notes and returns of batch notes, silver gains `v_ii` and the base terms (pilot 2,700 notes + 114 extras: silver gate 23/23, 0 false positives); **3c done 2026-12-06:** L0/L1 engine `nfe06_audit`, findings append-only + supersede in one MERGE, coverage per rule, gate `findings_truth` promotes the rule set, DAG `nfe_audit` (real lake: 3 batches, 25,770 items, 260/260 planted found, 0 false positives, rule set 0.5.0 promoted; tests: a simulated RTC version re-audits exactly the 143 items of the changed code, 17 replaced + 3 cleared, nothing deleted; ADR 0012/0013/0014 amendments) |
| **4** | gold, conformity board | Δ in gold = independent recomputation from silver; board queries validated  **Done 2026-12-07:** `nfe07_gold` → `nfe_gold` (item and note audit, risk per issuer / rule / code × month, audit-batch index with the seal prerequisites), Postgres serving copy with parity, board **Auditor fiscal · Conformidade**; real lake: 99 Δ recomputed from silver by an engine-independent module, 0 mismatches, reconciliation silver = gold per month, 3/3 batches conferido, 28/28 board queries valid (ADR 0012/0013 amendments) |
| **5** | agent: intents, query catalog, fact pack, batch report, note dossier, guards, template report, traces, golden set | report golden set green; 0 unsourced numbers; LLM off → template report still produced  **Done 2026-12-07:** `pipelines/nfe/agent/` (rule router, 34 named DuckDB queries over the Delta gold, fact pack with sha, pt-BR tables and template narrative, LLM narrative under four guards (numbers, citations, rule ids, claims), seal and stamp, `ai.nfe_report` / `ai.nfe_agent_trace` / `ai.nfe_agent_eval`), gate `nfe_agent_eval`; real lake: golden set 22 cases, 33/33 runs green (template pass 22/22 in 9 s; LLM pass 11 reports, 10 accepted by the guards, 1 fell back to the template), 0 unsourced numbers, 0 citations outside the legal basis, every fact pack stable; the pilot added the claim guard (the model called two rules authorizer gaps with every number right) (ADR 0015) |
| **6** | auditor app: review queue (sync both ways), notice drafts and approval, agreement metrics | a verdict reaches the lake and the quality board; a notice cannot be approved over a superseded or *improcedente* finding |
| **7** | L2: semantic anomalies, candidates, classifier, L2 gate, quality board complete | top-1 accuracy among candidates measured and baselined per model (as ADR 0008) |
| **8** | operation and demo | runbook; retention; three incidents caught live by the right lane: (a) a new RTC version → re-audit, (b) a batch with an undue reduction → finding + report + notice, (c) Ollama down → degraded mode, seal still honest |

## 8. ADRs this plan requires

| ADR | Decides | Before milestone |
|---|---|---|
| [0012](../adr/0012-nfe-lakehouse-layout.md) (accepted) | NF-e lakehouse layout: Delta tables, partitions, landing paths, delivery control (`ctrl`), budget check (D1, D2) | 1 |
| [0013](../adr/0013-nfe-fiscal-findings-model.md) (accepted) | Fiscal findings model: grain, grades, Δ, append-only + supersede, re-audit scope on `RTC_REF` | 3 |
| [0014](../adr/0014-nfe-rule-catalog-and-rate-seed.md) (accepted) | Rule catalog and rate seed as versioned data: interpretation status ("to validate"), NT 2025.002 mapping, which rules the authorizer already rejects | 3 |
| [0015](../adr/0015-nfe-bounded-agent.md) (proposed) | Bounded agent: intents, query catalog, fact pack, guards, seal, degraded mode | 5 |
| 0016 | Review and notice workflow: Delta ↔ Postgres sync, approval, what a notice may cite (P2, D3) | 6 |
| 0017 | L2 classifier: candidate filtering, model chosen by measurement on this CPU, gate | 7 |
