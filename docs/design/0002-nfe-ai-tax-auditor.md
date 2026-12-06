# Design 0002 — AI tax-auditor agent for NF-e under the tax reform (project 4)

**Status:** ACCEPTED (owner, 2026-12-05). This document defines the problem, the idea end to end and the scope.
The build plan (swimlanes, milestones, ADRs) is [design 0003](0003-nfe-auditor-swimlanes.md).

**Decisions recorded (owner, 2026-12-05):**

| # | Decision | Where |
|---|---|---|
| D1 | Lakehouse for the data, Postgres for operations and interactive AI, DuckDB as the agent's query engine | §5.1 |
| D2 | Storage budget of ~20 GB for the whole project (landing + lake, history included) | §8.1 |
| D3 | Both sides in v1: the auditor's report **and** a draft self-regularization notice for the taxpayer (approved by the auditor before it exists outside the system) | §3.1, §5.3 |
| D4 | The base generator is the one in `databricks-nfe-lakehouse` (state tax authority view) | §8 |
| D5 | Everything the end user reads (reports, notices, chat) is in pt-BR; code and technical docs stay in English | §5.3 |

**Centralizing argument:** *fiscal compliance with an AI agent as the auditor.* Every NF-e item is checked against
the official classification table and the law; the agent writes the audit report, explains each finding with its
legal basis and the tax at stake, and never decides alone.

---

## 1. The problem

### 1.1 Context

The consumption-tax reform (EC 132/2023, LC 214/2025, LC 227/2026) puts three new taxes on every fiscal document:
CBS (federal), IBS (states and municipalities, administered by the Comitê Gestor do IBS created by LC 227/2026) and
IS (selective tax, from 2027). Each NF-e item now carries a tax situation code (CST), a tax classification code
(`cClassTrib`), the base, the rate, any reduction, the effective rate and the amounts per tax (NT 2025.002 RTC).

The reference that says what is correct is a moving table. Measured on our own copy of the official calculator
table (`ctrl.rtc_carga`, release 1.7.3, migration V0074, loaded 2026-11-28):

| Reference | Size today |
|---|---|
| `cClassTrib` in force (IBS/CBS) | 170 (202 records with history; IS codes start in 2027) |
| CSTs | 25 |
| `cClassTrib` with a reduction > 0 | 66 (519 reduction records, each with its own validity) |
| `cClassTrib` allowed on NF-e | 104 |
| `cClassTrib` bound to an NCM list | **17 of 170** (1,372 NCM prefixes, 75 exceptions, 15 annexes / 821 annex items) |
| Table versions | 74 database migrations so far (V0074); release 1.7.2 (2026-11-19) alone brought 14 (V0060–V0073) |

The calendar matters. In 2026 the IBS/CBS amounts are informational: the test rates (CBS 0.9 %, IBS 0.1 %) are
offset against PIS/Cofins (LC 214, arts. 343–348), and Ato Conjunto RFB/CGIBS 1/2025 waives the penalties of the new
ancillary obligations for a period. NT 2025.002 was revised many times during 2026 (v1.3x to v1.52 by October, v1.60 on 2026-12-04), and
several of its rejection rules were postponed. From 2027 the CBS is collected for real and PIS/Cofins end; the IBS
grows from 2029 to 2033 while ICMS and ISS are phased out.

### 1.2 What goes wrong

1. **Authorization checks form, not substance.** The authorizer validates schema and a growing list of rules, but
   it cannot tell whether the classification is *materially* right for the product and the operation. A wrong
   `cClassTrib` that is well formed, in force and arithmetically consistent is authorized.
2. **The table cannot judge most products by itself.** Only 17 of the 170 codes in force carry an NCM list. For the
   other 153 the link between the product and the code (and therefore the reduction) is in the text of the law and
   in the item description, not in a column.
3. **The reference changes and nobody looks back.** A code, a reduction or an annex item has a validity window.
   An item must be judged by the table valid on its issue date (`dhEmi`), and a new table version can change the
   verdict on items already stored.
4. **A finding without an explanation does not move.** To act, an auditor needs the item, what was expected, the
   difference in tax and the legal basis (table + law). Today that dossier is assembled by hand from three sources
   (the XML, the table, the law) that change on their own.
5. **Volume against fixed capacity.** The state receives far more items than auditors can read. Errors made in the
   informational year become revenue loss (or undue credit) once collection is real.

### 1.3 Problem statement

> The state has no systematic way to check, item by item and on the date of the fact, whether the IBS/CBS
> classification, rates, base and amounts declared in NF-e agree with the official table and the law, nor to turn
> the divergences into explained, prioritized and reproducible findings that an auditor can act on.

### 1.4 Why now, and why the state

* IBS is the state's revenue. Undue reductions and wrong bases are lost IBS; wrong classification on sales also
  feeds wrong credits downstream.
* 2026 is the cheap year to find classification errors: amounts are informational and penalties are waived, so the
  natural response is **guidance and self-regularization** (the cooperative-compliance spirit of LC 225/2026), not a
  fine. The same engine becomes a revenue-protection tool from 2027.
* Fiscal data is confidential (CTN art. 198). A solution that runs **entirely on premises, with local models**,
  removes the main objection to using an LLM on it.

---

## 2. The idea: an auditor agent with bounded autonomy

### 2.1 What "agent" means here

Not a free autonomous agent. A **bounded agent**: a fixed set of tools, a plan per intent, and every step traced.

| Tool | Does | Exists today |
|---|---|---|
| Rule engine (Spark) | runs the deterministic rules on a scope and writes findings | no (new) |
| Reference lookup | RTC on a date: code, CST, reduction, NCM list, annex, allowed DF-e, calculation formulas | yes in Postgres (`rtc.*`, `ref_rtc.*`); versioned Delta mirror is new |
| Recalculator | expected base / effective rate / tax from the official formulas (`ref_rtc.tratamento_tributario`) | no (new) |
| Law retrieval | LC 214 provisions behind a code (bridge) or a question (RAG) | yes (`ai.rtc_lc214_fundamento`, lc214) |
| Classifier (LLM) | proposes the most plausible `cClassTrib` for an item among SQL-filtered candidates | no (ADR 0010 level 3, deferred) |
| Report writer (LLM) | turns a fact pack into a report; every number checked against the pack | partly (`numbers.py`, lc06) |
| Query catalog | named, parameterized queries (DuckDB over the gold) for questions about findings and indicators | no (new; `lake.py` gives the views) |

### 2.2 Autonomy levels (a cost funnel)

| Level | Judge | Runs on | Decides |
|---|---|---|---|
| **L0 Form** | arithmetic and document coherence | every item | finding |
| **L1 Reference** | RTC on `dhEmi` | every item | finding |
| **L2 Semantics** | LLM over item description + NCM + candidate codes + law | items L0/L1 cannot judge, sampled or prioritized | **suggestion for review**, never a finding by itself |
| **L3 Narrative** | LLM over the fact pack | one call per report | words only; the numbers come from SQL |

L0 and L1 cover millions of items in Spark. L2 is where the LLM earns its place (the 153 codes without an NCM list).
L3 is what makes the output readable. If the LLM is down, the report is still produced from a deterministic
template (degraded mode): the audit never depends on the model being up.

### 2.3 Principles (guardrails)

| # | Principle | Why |
|---|---|---|
| P1 | **Facts from SQL, words from the LLM.** Every number in a report must exist in its fact pack (`numbers_without_source` = 0) and every citation must resolve to a provision shown | an auditor's report cannot contain an invented figure |
| P2 | **The agent recommends, the auditor decides.** The system issues no assessment; it drafts notices, and a notice exists outside the system only after an auditor approves it | the tax assessment is a bound, exclusive act of the authority (CTN art. 142); automated decisions over personal data must be reviewable (LGPD art. 20) |
| P3 | **Judge on the date of the fact.** The reference used is the one in force on `dhEmi` | a later table must not condemn an earlier item |
| P4 | **Every judgment is reproducible.** Findings carry rule version, `rtc_sha`, `law_version`, model, prompt version | an auditor must be able to re-run and get the same verdict |
| P5 | **The auditor is audited.** Detection is measured against synthetic ground truth (precision/recall per rule and per level), with baselines and gates as in lc05/lc06 | an AI auditor is only credible with its own error rates |
| P6 | **Data never leaves.** Local models (Ollama), no external API | fiscal secrecy (CTN art. 198) |
| P7 | **Re-audit, never rewrite.** A new table version supersedes findings; the old verdict stays in history | governance needs to know what was believed when |

### 2.4 Two kinds of severity (do not mix)

* **Pipeline health** stays in `pipelines/commons/dq.py` (BLOCK / WARN): did the load run, is the data usable.
* **Fiscal findings** have their own grade: *critical* (tax at stake or an invalid code), *major* (inconsistent
  but no tax difference), *minor* (form), *review* (L2 suggestion). A thousand critical findings are a successful
  audit, not a failed pipeline.

---

## 3. Scope

### 3.1 In scope (v1)

* **Document:** NF-e model 55, seen as a state tax authority sees it (issuer or recipient in the state).
* **Taxes:** IBS (UF + municipality) and CBS item groups and document totals.
* **Rules:** the catalog in §4 (classification, validity, CST, DF-e type, NCM/annex, reduction, rate, effective
  rate, base, amounts, totals, operation coherence) plus L2 classification plausibility.
* **Audit unit:** the *audit batch* (`lote de auditoria`) = a scope defined by filters (period, issuer, recipient
  UF, `cClassTrib`, CFOP, risk), so the same engine serves a daily sweep and an auditor's ad hoc question.
* **Outputs, both sides (D3):**
  * *tax authority:* findings with tax difference; batch report; note dossier; answers in the chat; review queue
    with the auditor's verdict; governance dashboards;
  * *taxpayer:* a draft self-regularization notice per issuer (cooperative compliance, LC 225/2026), built only from
    findings the auditor judged *procedente*, written in plain language, with what to correct and the legal basis.
    The auditor approves, edits or discards it; the system never sends it.
* **Re-audit** when the RTC table changes (asset from DAG `rtc_ref`).
* **Synthetic data with ground truth**, including anomalies that only L2 can see.
* **Observability** as every lambda4 project: audit, metrics, logs, traces, chain tracing, dashboards as code.

### 3.2 Out of scope (v1), with the reason

| Out | Reason |
|---|---|
| Cadastral cross-checks (RFB CNPJ base) | synthetic CNPJs never match; valuable on real data, noted as an extension |
| Real data of any kind | lab; synthetic only |
| IS (selective tax) | no IS code is in force before 2027; add with a 2027 data set |
| NFC-e, CT-e, NFS-e and other DF-e | same engine later (the RTC already binds codes per DF-e type) |
| Buyer credit (crédito de IBS/CBS) | needs received notes and payment events; second phase |
| ICMS / ISS rules | the point is the reform's taxes |
| Issuing assessments; sending notices; any channel to the taxpayer | P2: the system drafts, the auditor decides and sends through the official channel |
| Free text-to-SQL | P1: the router only picks from the query catalog |
| External LLM APIs | P6 |
| Statistical anomaly detection (prices, volumes) | useful signal for prioritization; later, as one more input to the risk score |

---

## 4. Rule catalog (deterministic, L0 and L1)

Field names follow NT 2025.002 (confirm against the version in force when the parser is written). "Reference" is
what the rule reads; Δ = expected tax − declared tax, per tax (signed: positive = under-declared).

| ID | Family | Check | Reference | Grade | Δ |
|---|---|---|---|---|---|
| A01 | Classification | `cClassTrib` exists | `rtc.rtc_cclasstrib` (any version) | critical | — |
| A02 | Classification | `cClassTrib` in force on `dhEmi` | validity columns | critical | — |
| A03 | Classification | `CST` is the CST of the `cClassTrib` | `rtc_cclasstrib.cst` | critical | — |
| A04 | Classification | code allowed on NF-e | `ref_rtc.tipo_dfe_classificacao` | major | — |
| A05 | Classification | groups required/forbidden by the CST are present/absent (gRed, gDif, ...) | `ref_rtc.situacao_tributaria.sitr_ind_*` | major | — |
| B01 | Product | NCM compatible with the code's NCM list (prefix match, no exception) | `ref_rtc.ncm_aplicavel`, `excecao_ncm_aplicavel` | critical | yes, if the code reduces |
| B02 | Product | the annex item behind the code is in force on `dhEmi` | `ref_rtc.anexo` | major | yes |
| C01 | Rate | `pRedAliq` (IBS and CBS) = reduction in force | `rtc.rtc_percentual_reducao` | critical | yes |
| C02 | Rate | `pIBSUF`, `pIBSMun`, `pCBS` = reference rate of the period | new seed (rates per period, with the LC 214 provision) | critical | yes |
| C03 | Rate | `pAliqEfet` = treatment formula (`aliquota*(1-percentualReducao)*...`) | `ref_rtc.tratamento_tributario` | major | yes |
| D01 | Base | `vBC` follows the base rule of the treatment / transition | treatment formula + LC 214 base rules | critical | yes |
| D02 | Amount | `vIBSUF`, `vIBSMun`, `vCBS` = `vBC × pAliqEfet` (rounding tolerance) | recalculator | critical | yes |
| D03 | Amount | `vIBS = vIBSUF + vIBSMun` | the XML | minor | yes |
| E01 | Totals | items add up to `IBSCBSTot` | the XML | major | yes |
| F01 | Operation | CFOP nature × CST (e.g. transfer with taxed CST, sale with non-incidence CST) | rule table (new seed) | major | yes |
| F02 | Operation | a return mirrors the classification of the original note (`refNFe`) | the original item | major | yes |
| S01 | Semantics (L2) | the declared code is plausible for `xProd` + NCM; the LLM picks among SQL-filtered candidates (in force, NF-e-allowed, NCM-compatible) and cites the provision | candidates + LC 214 + annex text | review | estimated, if the suggested code differs in reduction |

Rules are versioned data (a seed with id, version, grade, the document that grounds them), so the report can cite
"rule C01 v1, grounded on LC 214 art. X and the RTC table" and a change of interpretation is a reviewed diff.

An open point to settle with the NT: rules the authorizer already rejects in production must be flagged as such
(they should never appear in authorized notes; if they do, that is a finding about the authorizer, not the issuer).

**Settled (2026-12-06):**
* The rule list now lives in `pipelines/nfe/rules/catalog.yml`. Its format, versioning and NT mapping are
  [ADR 0014](../adr/0014-nfe-rule-catalog-and-rate-seed.md); the findings model is
  [ADR 0013](../adr/0013-nfe-fiscal-findings-model.md).
* The mapping to NT 2025.002 (v1.52) shows the authorizer rejects 10 of the 17 L0/L1 rules (A01, A03–A05, C01–C03,
  D02, E01, E02) and part of A02. A finding on those is flagged `authorizer_gap`.
* B01, B02, D01 (the base composition, never enforced by the NT), F01, F02 and S01 have no NT counterpart.
* Owner's answers (2026-12-06):
  * the authorizer has enforced the rules since 2026-01-01, and 2025 was a pilot;
  * D01 audits the UB16-10 formula for now;
  * the F01 seed starts with the import CFOPs (3xxx) only, so the generator gains import notes (ADR 0014 §7).
* E01 is split: E01 for the amount totals, E02 (minor) for the base total, which v1.60 makes optional.

---

## 5. End to end

Store of each box in brackets: **[landing]** immutable files, **[Delta]** lakehouse (PySpark), **[PG]** Postgres,
**[DuckDB]** DuckDB views over Delta.

```
 synthetic issuer(s) ──► custody: XML + sha256 [landing] ──► bronze: raw XML [Delta] ──► silver: nota · item · evento · quarentena [Delta]
                                                                                              │
 rtc_ref DAG: official table [PG ref_rtc] ──asset──► RTC reference, versioned SCD2 [Delta] ──┐ │
 rate seed · rule catalog, versioned [Delta] ────────────────────────────────────────────────┼─┴─► AUDIT ENGINE L0/L1 (Spark)
                                                                                             │            │
                                                                                             │            ▼
                                                                                             │   findings: Δ, evidence, versions,
                                                                                             │   append-only + superseded_by [Delta]
                                                                                             │            │
 L2 queue [PG] ──► L2 classifier (LLM, Ollama, one item at a time) ──► suggestions [Delta] ──┘            ▼
                                                                         gold: risk per issuer / rule / code / period,
                                                                         audit batches [Delta]
                                                                                  │
                     ┌────────────────────────────────┬───────────────────────────┼───────────────────────┐
              AGENT (router)                     Review queue [PG]            Grafana                 Feedback
       intent → query catalog [DuckDB] →     auditor: procedente /       health · findings ·      verdicts → precision
       fact pack → report (L3) [PG]          improcedente / note         Δ at stake · agent       in use · golden
       numbers + citations checked;          (open items synced          quality                  candidates
       LC 214 RAG + bridge [PG]              from Delta findings)
```

### 5.1 Storage and engines (decision D1, 2026-12-05)

**Decision:** the data layers live in the **lakehouse** (Spark 4.1 + Delta 4.1 + the Hive metastore, the RFB stack);
the operational and interactive AI state lives in **Postgres**; the agent's queries run on **DuckDB over the gold**.

| Layer | Where | Why |
|---|---|---|
| XML custody | landing on disk (`LANDING_URI`, default `/mnt/hdd1tb/lambda-dump/landing/nfe/`), sha256 per file | immutable, like the RFB landing |
| Bronze, silver (nota, item, evento), quarantine | Delta (PySpark; Spark 4 reads XML natively with `from_xml`) | volume |
| RTC reference, versioned | Delta, SCD2 by table version, mirrored from `ref_rtc` (as `databricks-nfe-lakehouse` does) | mass join with the items on `dhEmi` |
| Rule catalog, rate seed | Delta (small, versioned) | joined in the same Spark plan as the items |
| L0/L1 engine → findings | Delta, append-only, `superseded_by` | volume; the stamps on each finding + the reference SCD2 answer "which data and rule produced this finding" (P4); the `superseded_by` chain answers "what changed between two re-audits" (P7); time travel and CDF only reach the VACUUM window (168 h), so they serve diagnosis, not proof ([ADR 0012](../adr/0012-nfe-lakehouse-layout.md) §5) |
| L2 suggestions | Delta (written by the L2 task) | evaluated against ground truth in bulk |
| Gold (risk marts, audit batches) | Delta | BI and agent |
| Agent query catalog | DuckDB views over the gold (`pipelines/commons/lake.py`) | answers in seconds without starting Spark for a chat question |
| Review queue, reports (`parecer`), traces, L2 queue | Postgres | row-level updates (an auditor's verdict), low latency, transactions |
| LC 214 corpus, vectors, RTC bridge | Postgres (`ai`, pgvector; unchanged) | small, already gated (ADRs 0007–0010) |
| `ctrl`, `audit` | as the owner's rule says (Delta control, Postgres audit) | unchanged |

**Why the lakehouse.** A state tax authority receives notes continuously, each with several items; L0/L1 read every
item and a new RTC version can trigger a re-audit over months. That is bulk analytical scanning, and it must be
shown to scale in a corporate setting, not only to fit the lab. Delta also supports principles P3, P4 and P7
(versioned reference, append-only findings with supersede; time travel and CDF for short-range diagnosis), the SCD2
machinery already exists in `pipelines/commons/scd2.py`, and
the stack is the open-source, on-premises counterpart of `databricks-nfe-lakehouse` (Databricks certification path).

**Why not everything in the lakehouse.** Batch AI fits the lake (L2 over a queue, versioned evaluation sets,
future risk features). Interactive AI does not: chat, review verdicts (single-row updates), reports and traces need
OLTP latency and transactions, and the LC 214 RAG is small and already gated in pgvector. Corporate platforms split
the same way (lakehouse plus an operational Postgres).

**Consequences.**
* Three engines (Spark, DuckDB, Postgres) instead of one; each does what it is good at.
* Open review items must be synced from the Delta findings to the Postgres review queue, and verdicts flow back to
  the lake for the quality metrics; the sync contract is designed with the swimlanes.
* The datalake disk is small (320 GB, bus-powered, shared with RFB): the synthetic volume (D2, §8.1) is sized to
  be meaningful for Spark without filling it; raw XML stays on the landing disk, not on the datalake.
* NF-e Spark jobs share the CPU with RFB: they use the same pool (`rfb_spark`, one slot) or one of their own with
  the same rule that the two never run together; `disk_guard` applies as to every `spark_session`.

### 5.2 Core entities

| Entity | Grain | Notes |
|---|---|---|
| `nota`, `item`, `evento` | as in the NF-e projects | silver; a cancelled note leaves the audit |
| **audit batch** | one scope × one run | filters, item count, versions used, status |
| **finding** (`achado`) | item × rule × reference version | grade, Δ per tax, evidence (declared vs expected), `superseded_by` |
| **suggestion** | item × L2 run | proposed code, candidates, cited provisions, confidence, model |
| **report** (`parecer`) | batch or note × generation | fact pack hash, text, citations, numbers check, trace id |
| **review** | finding/suggestion × auditor | verdict, comment, time; feeds the quality metrics |
| **notice** (`notificação de autorregularização`) | issuer × audit batch × draft version | the *procedente* findings it covers, text, numbers check, status (draft → approved / discarded), approver |

Database and schema names are decided with the swimlanes; note that `audit` is already the pipeline-audit schema,
so the fiscal side needs another name (e.g. `fiscal` in the metastore for the Delta tables and in Postgres for the
review queue and reports).

### 5.3 How the agent answers

| Intent | Example | Path |
|---|---|---|
| `audit_batch` | "audite o lote de novembro do emitente X" | create/run batch → fact pack → batch report |
| `explain_note` | "explique a nota 5226..." | findings + suggestions of the note → dossier |
| `indicator` | "quanto de IBS em risco por cClassTrib em outubro?" | query catalog → table + short text |
| `draft_notice` | "prepare a notificação do emitente X para o lote de novembro" | *procedente* findings of the issuer → fact pack → notice draft (D3) |
| `explain_code` | "o que é o 200034?" | existing `rtc` route |
| `law` | "o que diz o art. 138?" | existing LC 214 route |
| `clarify` / out of scope | anything else | asks back or refuses, as lc06 does today |

**Batch report** (pt-BR, for the auditor): scope and versions; summary (items, findings, Δ per tax); findings by
rule with counts, Δ and examples; items ranked by Δ; legal basis per rule (table fundamentação + LC 214 provisions
via the bridge); L2 suggestions awaiting review; what was *not* checked and data caveats (quarantine, coverage);
suggested posture (guidance / self-regularization vs. field audit); reproducibility stamp.

**Self-regularization notice** (pt-BR, for the taxpayer, D3): who and which period; each divergence in plain words
(item, what was declared, what the table and the law say, the difference in tax); the legal basis; what to correct
and how (corrective document, next return); a statement that it is guidance and not an assessment; the auditor who
approved it. Same guardrails as the report: numbers from the fact pack, citations resolved, no finding that is not
*procedente*. The two outputs differ in audience and tone, not in facts: both are built from the same fact pack.

**Language (D5):** reports, notices, chat answers and the auditor's UI are in pt-BR; prompts may be in pt-BR too.
Code, identifiers, commits and technical docs stay in English, as in the rest of lambda4.

---

## 6. Supporting documents: which ones are needed, and as what

Each document enters in one of three roles. Adding a document to the RAG corpus has a cost (parser invariants,
golden cases, gates), so only what the agent must *cite* goes there.

| Document | What it gives | Role | Need |
|---|---|---|---|
| **LC 214/2025** (compiled text, includes LC 227 and LC 235 amendments) | material rules, reductions, annexes, transition rates | RAG corpus (exists) | essential |
| **RTC table** (Receita/CGIBS calculator, `calculadora-rtc-regime-regular`) | codes, CST, reductions, NCM/annex, DF-e, formulas, validity | data (exists) | essential |
| **NT 2025.002 RTC** (Portal NF-e) | field layout and validation rules of the IBS/CBS groups | data contract: field map + rule seed (which rules the authorizer already rejects); v1.52 and v1.60 landed with sha256, rule index in `pipelines/nfe/rules/` (ADR 0014) | essential |
| **Rate reference per period** | reference rates by period and tax | data seed, each row citing its provision | essential: the RTC database has it (`ALIQUOTA_REFERENCIA`, 2026 only), mirrored into `nfe_ref.rate_seed` (ADR 0014 §6) |
| **LC 227/2026** (CGIBS, IBS administration, administrative process) | who audits the IBS and how; amendments to LC 214 | pitch and design input; RAG only if the agent must cite procedure | useful |
| **Ato Conjunto RFB/CGIBS 1/2025** | 2026 informational, penalty waiver | design input (sets the 2026 posture: guidance); small RAG add-on later | useful |
| **IBS/CBS regulation (common part)**, when published | operational rules; also starts the penalty clock of the Ato Conjunto | watch item; corpus candidate | future |
| **EC 132/2023** | constitutional basis, transition calendar | context | context |
| **LC 225/2026** (Código de Defesa do Contribuinte) | cooperative-compliance programs | pitch: findings as guidance before enforcement | context |
| **CTN arts. 142 and 198; LGPD art. 20** | assessment is the authority's act; fiscal secrecy; review of automated decisions | guardrails P2 and P6 | essential for the argument |
| **Lei 14.129/2021** (Governo Digital) | efficiency through data and technology in public administration | pitch | context |
| **AI governance frame:** PL 2338/2023 (pending in the Câmara), CGU guide for responsible AI use, TCU material on AI in public administration, ISO/IEC 42001, NIST AI RMF | inventory, risk, human oversight, logging, evaluation | design input for §2.3 and §7 (to be read and mapped, not cited by the agent) | useful |
| MOC NF-e, Ajuste SINIEF 07/2005 | NF-e field semantics and legal basis of the NF-e | reference | context |

**Conclusion.** For v1 the RAG corpus stays LC 214 only. What is missing is *data*, not more law: the NT rule
contract and the rate seed. LC 227, the Ato Conjunto, LC 225, CTN/LGPD and the AI-governance frame endorse the
project and shape its guardrails; they belong in the proposal and in the design, and enter the corpus only if a
golden case needs the agent to cite them.

---

## 7. Governance of the agent itself

* **Inventory:** one record per model/prompt/rule-set version in use, with its measured quality.
* **Evaluation:** ground truth from the generator; per-rule precision/recall (target for L0/L1: 100 % / no false
  positive on the synthetic set); L2 top-1 accuracy among candidates; report faithfulness (0 unsourced numbers,
  0 invalid citations). Baselines and ratchet as in ADR 0009.
* **Human oversight:** nothing leaves the review queue without an auditor's verdict; verdicts are measured
  (agreement rate per rule and per level).
* **Traceability:** finding → report → LLM call → trace in Tempo, same `trace_id` convention.
* **Degraded mode and kill switch:** L2/L3 can be turned off; the deterministic audit and template report remain.
* **Retention:** traces and prompts with item data follow a retention policy (as `trace_retention` in lc214).

---

## 8. Synthetic data and ground truth

* **Base (D4):** the `databricks-nfe-lakehouse` generator (`gerador/gen_nfe.py`, standard library only), already
  done and validated against the official XSD `leiauteNFe_v4.00`. It models a state tax authority's view (~300
  issuers, issuer or recipient in GO), injects ~2 % anomalies and writes a manifest (ground truth). It is ported, not
  rewritten; what this project adds is below.
* **Catalog grounded in the RTC:** products drawn so that their NCM and `cClassTrib` are real combinations (codes
  with NCM lists, reduced-rate annex items, full-rate items, non-incidence operations).
* **Anomaly matrix 1:1 with the rule catalog**, plus *semantic* anomalies only L2 can see (a description that does
  not fit the reduced-rate code, with an NCM that the table cannot reject).
* Ground-truth file per batch (never read by the pipeline), as in both NF-e projects.
* **Data anomalies for the quarantine (milestone 2):** `--data-anomaly-rate` plants one per chosen note: an
  invalid key/DV, a protocol that authorizes another key, `cStat` 302 (denied), an invalid issuer CNPJ, the same key
  with other content, and a cancellation of a note that never arrives. They use their own random generator and are
  off by default (`--sujo` does not turn them on), so the notes and the original anomalies stay byte-identical.
  Truncated files (`--corrupt-rate`) and resends (`--dup-rate`) come from the original generator.
* A 2027 data set later, to exercise the rate change and IS.

### 8.1 Volume within the budget (D2: ~20 GB)

Measured on the generator (300 notes, 2026-12-05): **9.0 KB per authorized XML, 2.9 items per note**, zstd -19
compresses the XML text ~6.3×. Estimate per 1 M notes:

| Part | Estimate |
|---|---|
| Raw XML custody (landing) | ~9 GB |
| Bronze (XML text in Delta, zstd) | ~1.5 GB |
| Silver, reference, findings, gold | ~1–2 GB |
| Delta history kept by VACUUM, re-audit versions | ~1–2 GB |
| **Total** | **~13–15 GB** |

**Sizing:** one synthetic year of **~1 M notes (~2.9 M items, ~2,700 notes per day)**, which leaves headroom inside
20 GB for re-audits and a 2027 data set. Raw XML lives on the landing disk (`/mnt/hdd1tb/lambda-dump/`), the Delta
tables on the datalake (~5 GB there). The estimate is confirmed on a pilot batch with `audit.delta_table_stats`
before the full year is generated, and the budget is checked by a WARN in the pipeline (as the disk checks today).

**Pilot (2026-12-05, milestone 1):** one batch of 2,700 notes with `--sujo` (2,752 files: resends and 30
cancellations included): custody 25.5 MB, `nfe_bronze.xml_raw` 4.58 MB (one zstd file) -> **9.5 GB and 1.7 GB per
1 M notes**, within 15 % of the estimate above; the sizing stands.

**Pilot (2026-12-05, milestone 2):** the batch above plus one of 2,700 notes with `--data-anomaly-rate 0.01`
(5,511 files in all): `nfe_silver.nota` 0.87 MB for 5,357 notes, `item` 1.28 MB for 17,105 items, `evento` and
`arquivo` 0.34 MB -> **~0.47 GB of silver per 1 M notes**, inside the 1–2 GB set aside above for silver, reference,
findings and gold. The silver task took ~45 s per batch (two batches in 148 s, JVM start included).

---

## 9. How success is shown

| Measure | Proves |
|---|---|
| Precision / recall per rule and per level against ground truth | the auditor finds what is wrong and only that |
| Δ at stake per batch, per issuer, per code | the value in reais |
| Time to audit a batch end to end | scale against fixed auditor capacity |
| Report faithfulness (numbers, citations) | the LLM can be trusted with the words |
| Re-audit latency after a new RTC version | the reference change is handled |
| Auditor agreement on reviewed findings | usefulness in practice |

---

## 10. Risks and open questions

**Risks**
* Rule interpretation (base rules, CFOP × CST) needs validation by a tax specialist; rules start marked "to
  validate", as in the NF-e projects.
* NT 2025.002 is a moving target; the rule contract must be versioned with the NT version it reflects.
* CPU-only LLM: L2 must be queued and prioritized; L3 is one call per report (minutes are acceptable for a batch).
* Synthetic realism: the semantic anomalies are the hardest to make credible.
* Lab vs state scale: the lab runs the corporate pattern (D1) on one machine; partitioning (by issue month) and
  file sizing must be designed as they would be at state scale, and measured here.
* Datalake disk and CPU are shared with RFB (D1 consequences).

**Open questions for the owner**
1. ~~NF-e layers in Postgres + dbt or Spark + Delta?~~ Decided: D1 (§5.1).
2. ~~Data volume of the synthetic year?~~ Decided: D2, ~20 GB budget → ~1 M notes per year (§8.1).
3. ~~Taxpayer-facing output in v1?~~ Decided: D3, both sides (§3.1, §5.3).
4. ~~Which generator is the base?~~ Decided: D4, `databricks-nfe-lakehouse` (§8).
5. ~~Report language?~~ Decided: D5, pt-BR for everything the end user reads (§5.3).

No open question is left; what remains is the rule interpretation (risk above), settled rule by rule.

---

## 11. Next step

The swimlanes (load, observability, data quality, auditor quality, proof and governance), stage by stage, with the
milestones and the ADRs they require: [design 0003](0003-nfe-auditor-swimlanes.md).

## Sources

* Comitê Gestor / LC 227/2026: <https://www12.senado.leg.br/noticias/materias/2026/01/14/reforma-tributaria-lei-cria-comite-gestor-do-ibs-e-define-regras-do-imposto>,
  <https://www2.camara.leg.br/legin/fed/leicom/2026/leicomplementar-227-13-janeiro-2026-798657-publicacaooriginal-177770-pl.html>
* LC 214/2025 (compiled): <https://www.planalto.gov.br/ccivil_03/leis/lcp/Lcp214compilado.htm>
* NT 2025.002 (official list of technical notes, every version):
  <https://www.nfe.fazenda.gov.br/portal/listaConteudo.aspx?tipoConteudo=04BIflQt1aY=>. The versions used are landed
  with their sha256 under `<LANDING_URI>/nfe/ref/nt-2025.002/` (ADR 0014 §1). The v1.52 mirror used before
  (reformatributaria.com) is byte-identical to the official file.
  Postponed rules: <https://www.portaltributario.com.br/noticias/rejeicao-notas-fiscais-reforma-tributaria-janeiro-2026.htm>
* Ato Conjunto RFB/CGIBS 1/2025: <https://www.cgibs.gov.br/upload/arquivos/202609/09104120-ato-conjunto-rfb-cgibs-n-1-de-22-de-dezembro-de-2025.pdf>,
  <https://www.machadomeyer.com.br/pt/inteligencia-juridica/publicacoes-ij/tributario-ij/rfb-e-cg-ibs-divulgam-novas-diretrizes-sobre-o-registro-dos-campos-do-ibs-e-da-cbs-nos-documentos-fiscais-em-2026>
* LC 225/2026: <https://legis.senado.leg.br/norma/41964432>
* PL 2338/2023: <https://www25.senado.leg.br/web/atividade/materias/-/materia/157233>
* AI in public administration: <https://repositorio.cgu.gov.br/bitstream/1/94718/2/Guia_de_uso_respons%c3%a1vel_de_IA_v5_publicacao.pdf>,
  <https://portal.tcu.gov.br/data/files/D0/C3/BC/DA/EF17781046756058F18818A8/Utilizacao%20de%20Inteligencia%20Artificial%20na%20Administracao%20Publica.pdf>
* Prior work: `engrodrigoa/on-premise-nfe`, `engrodrigoa/databricks-nfe-lakehouse` (docs/rtc.md), lambda4 ADRs 0007–0010.
