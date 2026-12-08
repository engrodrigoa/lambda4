# ADR 0013 — NF-e fiscal findings: grain, grades, Δ, append-only with supersede, re-audit scope

**Status:** accepted (owner, 2026-12-06: merge of PR #26; proposed the same day). Project 4 (AI tax-auditor), required before milestone 3 of
[design 0003](../design/0003-nfe-auditor-swimlanes.md). The rules that produce the findings are
[ADR 0014](0014-nfe-rule-catalog-and-rate-seed.md); the tables live where [ADR 0012](0012-nfe-lakehouse-layout.md) §2
put them (`nfe_findings`, `s3://gold/nfe_findings/`).

## Context

Milestone 3 turns silver items into fiscal findings. Design 0002 fixed the principles and the entity, and left open
how they are stored:

* **The entity:** a finding is "item × rule × reference version", with a grade, a Δ per tax, the evidence and
  `superseded_by` (design 0002 §5.2).
* **P3, judge on the date of the fact:** the reference is the one in force on `dhEmi`.
* **P4, reproducible:** every finding carries its rule version, `rtc_sha` and `law_version`.
* **P7, re-audit, never rewrite:** a new reference version supersedes findings, and the old verdict stays.
* **Grades are not pipeline severity:** findings are graded *critical* / *major* / *minor* / *review*, and a thousand
  critical findings are a healthy run (design 0002 §2.4).
* **Volume:** about 2.9 M items per synthetic year, each judged by 17 deterministic rules, so 50 M item × rule
  evaluations per year (design 0002 §8.1).

Two facts found while writing ADR 0014 shape the model:

* **The authorizer already rejects most of the form rules.** NT 2025.002 rejects, at authorization, the same checks
  as 10 of the 17 L0/L1 rules, and part of an eleventh (cClassTrib × CST, rates, reductions, effective rate, amounts, totals). It has done so
  in production since 2026-01-01 (owner, 2026-12-06; the 2025 run was a pilot without legal value, ADR 0014 §5). An authorized note that breaks one of them is
  not an issuer's mistake the authorizer let through by design: it is a gap in the authorizer (a table version lag,
  a contingency, a rule bug). Design 0002 §4 already said it must be told apart.
* **What the authorizer does not check is where the auditor earns its place:**
  * the NCM × cClassTrib list (B01);
  * annex validity on `dhEmi` and later table versions (A02, B02);
  * the base composition (D01): UB16-10 was never enforced ("implementação futura") and is gone from v1.60;
  * CFOP × CST and returns (F01, F02);
  * semantics (S01).

## Decision

### 1. Grain and tables

| Table | Grain | Key | Partition | Write |
|---|---|---|---|---|
| `finding` | one failed rule on one item (or on one note, for note-level rules) under one set of versions | `finding_id` | `_issue_month` | insert-only MERGE on `finding_id`; supersede columns set in the same MERGE (§4) |
| `rule_coverage` | audit run × rule × issue month | (`audit_run_id`, `rule_id`, `_issue_month`) | none (small) | `replaceWhere audit_run_id = R` |
| `audit_batch` | one scope × one run (design 0002 §5.2) | (`scope_id`, `audit_run_id`) | none | append |

* **Passes are not stored per item.** Storing them would mean 50 M rows a year to say "nothing wrong".
  `rule_coverage` holds the counts instead: items in scope, evaluated, not judged and failed. With those counts,
  lane 2 checks "items in scope = items evaluated" and lane 3 shows coverage.
* **`finding_id` is deterministic:** `sha256(chave_acesso | n_item | rule_id | rule_version | rule_set_version |
  rtc_sha | content)`, where `content` is the declared and expected values.
  * A rerun of the same scope with the same versions produces the same ids, so the MERGE inserts nothing. The audit
    is idempotent without any delete.
* **Note-level rules (E01, E02)** write `n_item = NULL`.

### 2. Columns of `finding`

| Group | Columns |
|---|---|
| Identity | `finding_id`, `chave_acesso`, `n_item`, `_issue_month`, `dh_emissao`, `emit_cnpj`, `emit_uf`, `dest_uf`, `cclasstrib`, `cst_ibscbs`, `ncm` |
| Rule | `rule_id`, `rule_version`, `rule_set_version`, `level` (L0/L1), `family`, `grade`, `interpretation` (snapshot of `to_validate` / `validated` at evaluation) |
| Authorizer | `nt_rule` (the NT rule with relation `same`, if any), `authorizer_gap` (boolean, §3) |
| Evidence | `declared` and `expected` (`map<string,string>`: field → value as text, exactly as compared); `evidence` (JSON text: the reference rows used, with their business key and `_valid_from_seq`, the rate row, the NCM prefix matched) |
| Δ | `delta_cbs`, `delta_ibs_uf`, `delta_ibs_mun`, `delta_total` (`decimal(15,2)`, signed, §5; NULL when the rule has no Δ) |
| Versions (P4) | `rtc_sha`, `rtc_seq`, `law_version` (when the rule cites a provision), `nt_version` (the NT version the rule mapping was read in) |
| Lineage | `_batch_id`, `_file_sha256` (of the silver row judged), `audit_run_id`, `scope_id`, `found_at` |
| Supersede (P7) | `superseded_by` (`finding_id` or NULL), `superseded_at`, `supersede_reason` (`rtc_version` \| `rule_version` \| `silver_reload`), `content_changed` (boolean) |

**A finding is current when `superseded_at IS NULL`.**
* **Cleared on re-audit:** `superseded_at` set and `superseded_by` NULL. The item was judged again and now passes.
* **Replaced on re-audit:** `superseded_by` points to the new finding.

Views `nfe_findings.finding_current` and `nfe_findings.finding_history` are created by code with the table.

### 3. Authorizer gap

`authorizer_gap = true` when all of these hold for the rule (catalog `nt_refs`, ADR 0014):
* it maps to an NT rule with relation `same`;
* that NT rule's `since` is on or before the item's `dhEmi`;
* the note is model 55.

The flag changes who acts, not the verdict:
* the finding stays in the table with its grade and Δ;
* reports list authorizer gaps in their own section, as a control failure to escalate;
* self-regularization notices never cite them (ADR 0016).

The issuer cannot be told to fix what the authorizer should have refused, and the state learns that its authorizer
let it through.

### 4. Supersede and re-audit scope

**One audit run evaluates one scope with one set of versions** (`rtc_sha`, `rule_set_version`), in one Spark plan,
and writes one MERGE:
* **Insert:** findings not yet in the table, matched by `finding_id`.
* **Supersede:**
  * an old current finding in the scope, for the same (item, rule), with a different `finding_id` gets
    `superseded_by` set to the new id;
  * if the item and rule now pass, it gets `superseded_at` only.

Readers see the whole run or none of it.

**What triggers a run, and the scope of each:**

| Trigger | Scope | `supersede_reason` |
|---|---|---|
| `NFE_SILVER` (new delivery batch) | the items of the reconciled batches | — (new items, nothing to supersede) |
| `RTC_REF` (new table version) | items whose `cclasstrib` (or NCM list, reduction, annex item, rate row) changed between the two versions, restricted to issue months inside the changed rows' validity | `rtc_version` |
| new `rule_set_version` (promoted) | every current finding of the changed rules, plus the items those rules judge in the issue months they apply to | `rule_version` |
| silver rerun of a batch (`replaceWhere`, ADR 0012 amendment) | the items of that batch | `silver_reload` |

* **Scope = rows that changed:** the scope comes from the SCD2 axis `_rtc_seq` of the reference mirror (ADR 0012 §3).
  It is the rows with `_valid_from_seq` or `_valid_to_seq` equal to the new sequence, joined to items on code and
  issue month.
  * Milestone 3 measures the scope on a simulated new version: it must re-audit only the affected items.
* **Rule scope:** a run re-evaluates all rules for the items in scope, not only the changed ones.
  * One plan stays simpler than per-rule plans.
  * Rules whose result did not change produce the same `finding_id` and write nothing.
* **Same verdict, new versions:** the finding is replaced with `content_changed = false`. This is the price of
  stamping each finding with the version that judged it (P4); the scope keeps it small.
* **A verdict on a superseded finding** (review queue, ADR 0016) moves to its successor or reopens. It is never lost.

### 5. Δ and tolerance

* **Δ = expected tax − declared tax, per tax.** Positive means under-declared, so tax is at stake for the state.
  `delta_total = delta_cbs + delta_ibs_uf + delta_ibs_mun`.
* Amounts are recomputed as the authorizer does:
  * effective rate to 4 decimal places, rounded;
  * amounts to 2 decimal places;
  * tolerance of 0.01 per amount (UB35-10, UB54-10, UB67-10).

  A difference inside the tolerance is a pass, not a finding with a tiny Δ.
* **Rules without tax consequence** (A01–A05, E02) have NULL Δ.
* **2026 amounts are informational:** the test rates are offset against PIS/Cofins (LC 214 arts. 343–348). The Δ is
  still computed and shown, labelled informational for 2026 issue dates, because 2026 is the cheap year to correct
  classification (design 0002 §1.4).

### 6. Auditor quality gate

**Ground truth.** The generator's ground truth gains fiscal anomaly labels, one per catalog rule (`anomaly.label`).
Each label marks the (file, item) it was planted on.

**Gate** `pipelines/nfe/gates/findings_truth.py`, alongside `silver_truth`:
* compares the current findings of the run with the ground truth, per rule;
* passes only with recall 100 % and no false positive per rule;
* writes `nfe_eval.findings_gate`.

**Promotion.**
* A `rule_set_version` is **promoted** only by a passing gate (baseline and ratchet as ADR 0009).
* Findings of a candidate rule set are written all the same: they are evidence of what it found.
* The gold reads only findings of promoted rule sets, and `NFE_FINDINGS` is emitted only after a promoted run.

### 7. Table properties and budget

* **Properties:**
  * deletion vectors on `finding`, so setting `superseded_*` writes only the rows it touches (ADR 0011);
  * Change Data Feed on, for diagnosis (ADR 0012 §5);
  * optimized writes.
* **Size:** findings grow with the defect rate, not with the volume. At the generator's default of 2 % of notes
  with a defect (`--sujo`), a year of 1 M notes gives tens of thousands of findings. Re-audit replacements add to
  that in proportion to the codes a new table version touches. This stays far inside the 1–2 GB that design 0002
  §8.1 sets aside for silver, reference, findings and gold.

## Alternatives considered

* **Store every evaluation, pass or fail.** Rejected: 50 M rows a year for "nothing wrong", which is 25× the
  findings. Coverage counts answer the same lane 2/3 questions.
* **Update findings in place on re-audit.** Rejected: it breaks P7, and Delta time travel only covers the 168 h
  VACUUM window (ADR 0012 §5).
* **Random `finding_id` (uuid).** Rejected: reruns would duplicate findings, or would need a delete-and-rewrite that
  loses the supersede history.
* **Drop the rules the authorizer enforces.** Rejected:
  * they are cheap;
  * a gap in the authorizer is a finding the state wants;
  * the authorizer's own table version can lag the RTC.
* **One finding per note instead of per item.** Rejected: the law, the RTC and the reduction apply per item; a
  note-level view is a gold aggregate.

## Consequences

* **Code:** milestone 3 creates `nfe_findings.finding`, `rule_coverage`, `audit_batch` and the two views. It also
  writes the engine (`pipelines/nfe/nfe06_audit.py`: `nfe05` became the reference sync in 3a) and the gate
  `gates/findings_truth.py`.
* **Generator:**
  * gains a fiscal anomaly matrix with one label per catalog rule; the three labels planted today map to A03, E01
    and E02 (catalog);
  * planted anomalies on rules the authorizer enforces are realistic only as authorizer gaps; the ground truth
    carries the expected `authorizer_gap` so the gate checks the flag too.
* **Review queue (ADR 0016):** syncs current findings by `finding_id` and follows `superseded_by`.
* **Reports:** the report and the fact pack (ADR 0015) cite `finding_id`, `rule_id` + version, `rtc_sha` and
  `law_version`.

## Amendment (2026-12-06, milestone 3b: the ground truth as built)

* **One fiscal anomaly per catalog rule.** `gen_nfe.py --fiscal-anomaly-rate` plants 16 labels, in rotation:
  * the 17 L0/L1 rules except B02;
  * B02 is not plantable on RTC 1.7.3, because no annex item has an end of validity. Its catalog anomaly stays
    `planned` with that note, and 3c tests it on a synthetic reference.

  Each label goes on the first item it fits (by the item's fiscal profile), at most one per note. Its own random
  generator keeps every other note byte-identical to a run without the option (tested).
* **The truth file gains a column `item`** (`nItem`). It is empty for the note-level labels (E01, E02) and for the
  data anomalies. `--manifesto` keeps the original four columns.
* **Each anomaly is built to fail only its rule.** The values that depend on the changed field are recomputed as the
  issuer's system would: a wrong rate gives amounts at that rate, a wrong base gives amounts and totals on that base.
  * **The exception is A03.** Planted by the original generator (`cclasstrib_incoerente`), it swaps the code but not
    the item, so B01 and C01 also fail on it.
  * **3c's rule:** the rules that read the classification are not judged on an item whose classification fails A01,
    A02 or A03. A rule cannot judge an item against a classification already known to be wrong.
* **The expected `authorizer_gap` is not written in the truth.** The gate derives it from the catalog (`nt_refs`
  with relation `same`, `since` ≤ `dhEmi`, model 55), so the generator never needs to know the catalog.
* **Extra notes:**
  * `--import-rate` writes inbound import notes: CFOP 3102, `idDest` 3, a GO importer, a foreign supplier, a DI with
    one addition per item, and II in the IBS/CBS base. F01 is planted on them.
  * `--return-rate` writes returns of a clean note of the same batch, with mirrored items (same issuer and
    recipient, later date). F02 is planted on them, and the clean returns are the negatives F02 must not flag.
  * Both use their own series (890, 891), so the issuer's numbering does not move.
* **Codes taken from RTC 1.7.3:**
  * A01 uses `<CST>099`;
  * A02 uses `220001`, valid only on 2026-01-01;
  * A04 uses `000006`, NFS-e only;
  * F01 uses `000003`, NF-e yes, Duimp no;
  * B01 uses NCM 84249090, outside the `200038` list.

  A new RTC release that changes one of them shows up as a gate failure in 3c, not as a silent pass.

## Amendment (2026-12-06, milestone 3c: the engine as built)

**Code.**
* `pipelines/nfe/audit_model.py`: tables, views, rule metadata, scope planning, and the pure twins of the engine's
  columns (`finding_id`, `authorizer_gap`, `supersede_reason`).
* `pipelines/nfe/audit_rules.py`: the reference as of a version and the evaluation, one Spark plan per run.
* `pipelines/nfe/nfe06_audit.py`: scope, evaluation, MERGE, coverage and `audit_batch`.
* `pipelines/nfe/gates/findings_truth.py`: the gate, which also promotes the rule set.
* DAG `nfe_audit`:
  * runs `preflight → ref_sync → audit → gate → finalize`;
  * is triggered by `NFE_SILVER | RTC_REF` and created paused;
  * the gate task emits `NFE_FINDINGS`.

**Tables (§1, §2) as built.**
* `finding` also carries `dt_emissao`, `modelo` and `cfop`, plus `delta_informational` (true up to the catalog's
  `engine.delta_informational_until`, 2026-12-31).
* `rule_coverage` has one row per run × rule × issue month, with `unit` (`item` or `note`), the passed / failed /
  not-judged counts and `not_judged_reasons`.
* `audit_batch` records:
  * the scope kinds;
  * the batch → silver `_run_id` map the run read;
  * `rtc_seq` and the previous one;
  * the rule set version and sha;
  * the new / replaced / cleared counts.
* Deletion vectors, CDF and optimized writes are on `finding`.

**Scope from state, not from the trigger (§4 refined).** `audit_model.plan_scope` decides the scope from three
sources: the RECONCILED batches in ctrl, the silver `_run_id` of each one, and the last `audit_batch` rows.

| Kind | When | Items |
|---|---|---|
| `batch` | a reconciled batch no audit has read | the whole batch |
| `silver_reload` | its silver `_run_id` changed since its audit | the whole batch |
| `rtc_version` | `_rtc_seq` > the highest seq audited | items of audited batches whose code was touched by reference rows changed in (last, current], within those rows' validity |
| `rule_set` | the repository's rule set ≠ the last audit's | every item |
| `full` | CLI `--full` | every item |

* **Code-level tables.** A changed row of `classificacao_tributaria`, `percentual_reducao`,
  `tipo_dfe_classificacao`, `ncm_aplicavel`, `tratamento_classificacao`, `excecao_ncm_aplicavel`, `anexo`,
  `tipo_dfe` or `tratamento_tributario` maps to codes.
* **Global tables.** A changed row of `situacao_tributaria`, `tributo`, `tributo_situacao_tributaria` or
  `aliquota_referencia` takes every item issued in its window.
* **Per-rule scope after a rule set change** (§4: "the items those rules judge") is deferred. Every engine rule
  judges nearly every item, so a new rule set re-audits all of them.
* **Nothing pending → exit 99.**

**The reference as of a version.**
* **IBS/CBS rows only.** Imposto Seletivo classifications share codes with IBS/CBS ones: 000001 is both, with
  different NCM lists from 2027. They are told apart by the taxes their CST is bound to in
  `TRIBUTO_SITUACAO_TRIBUTARIA`, which joined the mirror (ADR 0012 amendment).
* **End dates are inclusive.** The RTC end date is the last valid day: 220001 runs from 2026-01-01 to 2026-01-01.
* **One row per key and day.** Two rows of one key in force on the same day BLOCK (`nfe.audit_ref_overlap`). The
  windows of lists (DF-e types, NCM lists) are merged first, so every lookup join matches at most one row.

**Classification gate.**
* A01 → A02 → A03: each is judged only when the previous one passed.
* The rules in `engine.depends_on_classification` (A04, B01, B02, C01, C02, F01, F02) are not judged when the
  chain fails: reason `classification_failed`, ADR 0013 amendment of 3b.

**Not judged, with a reason (coverage, design 0003 §5).**
* `missing_<column>`: WARN `nfe.audit_missing_fields`.
* Reasons for an item the rule does not apply to: `classification_failed`, `no_ncm_list`, `no_annex_item`,
  `return` (C02), `rate_type` (C02: fixed, sector and no-rate types), `no_gred` (C03), `cfop_outside_seed` (F01),
  `not_a_return` and `original_not_in_silver` (F02).
* `nfe.audit_coverage_balance` BLOCKs when in scope ≠ evaluated + not judged, per rule and month.

**Δ (§5) as built.**
* **Rate-dependent rules (B01, B02, C01–C03, D01)** recompute the item's tax with the expected parameter: gross =
  base × rate (2 places), minus the deferral (pDif of the gross), zero when the amount is refunded (gDevTrib).
  Δ = that − the declared amount.
* **D02** is recomputed amount − declared.
* **D03** fills `delta_total` only: vIBS is a sum field, not a tax.
* **F02** is the gross difference between the original and the declared effective rates.

**One plan, one pass.** Each frame (items, notes) gets one projection that builds the array of every rule's
evaluation (same struct type) and explodes it. A union of one select per rule had made the plan, not the data, fill
the 1 GiB driver of the test suite. The ids did not change: a `--full` re-audit of the real lake wrote nothing.

**MERGE (§4).**
* One per run, as decided.
* The merge source (new findings + supersede instructions) is collected and rebuilt before the MERGE. Findings grow
  with the defect rate, not the volume (§7), and the engine's plan made the 1 GiB test driver run out of heap.
* `content_changed` compares the maps on sorted entries. A map that went through the driver can come back in another
  order. The first real run marked 60 replaced findings as changed; their flag was corrected the same day, and the
  re-audit test now requires `content_changed = false` on every replaced finding.
* A run with nothing new writes no commit.

**Note attributes.**
* The engine takes the note's attributes (silver `ITEM_NOTE_COLUMNS`) from `nfe_silver.nota` when the item's copy
  is NULL.
* Items of batches loaded before 3b had no `modelo` copy. On those items the authorizer gap came out false and A04
  was not judged.
* A04 now `requires` `modelo`, so a note without it is a WARN, not a silent coverage reason.

**Gate (§6) as built.**
* **What it compares:** the current findings of every audited batch that has a truth file with its labels, per rule.
  * Note-level labels go on `n_item` NULL.
  * Truth files of generator lambda4-2 have no `item` column; their only item label, `cclasstrib_incoerente`, is
    always on item 1.
* **What a pass needs:**
  * recall 100 % and 0 false positives per rule;
  * the authorizer gap equal to the flag derived from the catalog;
  * every `planted` rule exercised at least once;
  * every current finding from the repository's rule set version.
* **After a pass:** the gate promotes the rule set (`nfe_ref.rule_set.promoted`).
* **After a failure:** the gate BLOCKs (`nfe.findings_gate`) and `NFE_FINDINGS` is not emitted.
* **Ratchet:** the criterion is absolute (100 %, 0), so there is no baseline file to ratchet.
* **Where results go:** `nfe_eval.fiscal_truth` holds the labels and `nfe_eval.findings_gate` one row per rule ×
  gate run.

**Generator lambda4-4.** With `--com-is`, the IBS/CBS base now adds vIS (UB16-10 text, LC 214 art. 12), so D01
does not flag the IS items. Notes written without the option are unchanged.

**Measured.**
* **Tests** (`tests/spark/test_nfe_audit.py`, real RTC snapshot, local Spark):
  * **Generated batch with every plantable anomaly:** 87/87 found, 0 false positives, rule set promoted.
  * **Idempotency:** a rerun exits 99, and `--full` writes nothing.
  * **RTC v2** (the 200038 reduction 60 % → 50 %):
    * the scope is exactly the 143 items with 200038;
    * the other findings are untouched;
    * 17 findings are replaced (`rtc_version`, content unchanged);
    * 3 are cleared, including the planted 50 % one;
    * nothing is deleted.
  * **RTC v3** (synthetic: every annex item closes on 2026-08-31): B02 finds 232 September items, only on the codes
    with NCM lists. This is the B02 test the amendment of 3b promised.
* **Real lake:**
  * **Scope:** 3 batches, 25,770 items and 8,151 notes, giving 402,852 evaluations in 151 s on the cluster.
  * **Rule set 0.4.0:** the gate found 260/260 with 0 false positives, but had 40 gap mismatches (the `modelo` issue
    above), so it was not promoted.
  * **Rule set 0.5.0:** a full re-audit replaced the 260 findings (`rule_version`) and wrote 260 new ones, 233 of
    them authorizer gaps. The gate found 260/260 with 0 false positives and 0 gap mismatches, and promoted 0.5.0.
  * **Rerun:** exit 99.

**Known limits.**
* **`finding_id` does not include the engine's code.** An engine fix that changes a column outside `declared` /
  `expected` (the gap flag) reaches stored findings only through a new rule set version. That is how 0.5.0 came
  about.
* **gTribRegular is not judged by A05:** silver has no column for it and the RTC 1.7.3 table no indicator.
* **The NF-e DAGs are not wired to `chain.py` yet.**

## Amendment (2026-12-07, milestone 4: how the gold reads the findings)

**Only promoted findings (§6).**
* The gold reads `finding_current`.
* Every current finding of the months it rebuilds must come from a promoted rule set (BLOCK
  `nfe.gold_rule_set_unpromoted`). A candidate that failed its gate never reaches the gold, which keeps its last
  good build.
* In the DAG, `gold` runs after the gate and not after a failed one.

**One Δ per item: the lead finding.**
* Each rule recomputes the item's tax correcting one parameter (§5), so two findings on one item can describe the same
  missing tax. Adding them would count it twice.
* The item's Δ in `nfe_gold.item_audit` is therefore its **lead finding's**: the largest |`delta_total`| among its
  findings with a per-tax Δ, ties broken by rule id.
* D03 never leads: it is a sum field, with its Δ in `delta_total` only. Note rules never lead an item either; E01's Δ
  is kept per note (`note_audit.delta_note_*`).
* `risk_rule_month` shows each rule's own Δ, which overlaps other rules on the same item, next to its lead share. Only
  the lead share adds up to the issuer and code marts.

**Tax at stake** = the positive part of the item's Δ (under-declared), on authorized notes only.
* The engine judges cancelled notes too, and their findings stay in `item_audit` / `note_audit`.
* A cancelled note owes no tax, so it leaves the risk marts.
* 2026 amounts stay informational (§5): `delta_informational` travels to every mart.

**Independent recomputation** (design 0003 §3.2, lane 4 of the gold).
* `pipelines/nfe/gold_recompute.py` recomputes every current finding's Δ before anything is written. It is plain
  Python with `Decimal` (half-up, as Spark's `round`) and imports nothing from `audit_rules.py`.
* Its inputs:
  * the item's declared values, read again from silver;
  * the reference parameter the finding cites in `expected`;
  * for B01/B02, which cite no number, the full rate from `nfe_ref.rate_seed` as of the finding's `rtc_seq`;
  * for E01, the note totals and the sums of all its items.
* **What it proves:** the engine's arithmetic, and, summed per month, that the gold neither creates nor loses value.
  Whether the parameter itself is right is the findings gate's job.
* A rule with a Δ and no formula is a mismatch, so a new Δ rule must bring its recomputation. A unit test ties the
  formulas to the catalog.
* Any difference BLOCKs the build (`nfe.gold_delta_recompute`).
* **Reconciliation** (BLOCK `nfe.gold_reconcile`), per month:
  * gold items and notes, and their declared tax, equal silver;
  * gold findings equal the current findings;
  * the issuer, code and rule (lead share) marts add up to `item_audit`.
* A current finding whose item is no longer in silver is an orphan: it is left out with a WARN
  (`nfe.gold_orphan_findings`).

**Seal prerequisites per batch** (`audit_batch_index.conferido`, design 0003 §3.3 lane 5).
* The batch must be reconciled in `ctrl`, audited at its current silver run, judged by a promoted rule set, and its
  gold reconciled.
* `not_conferido` lists the prerequisites that failed.
* The numbers check of a report's text belongs to the agent (milestone 5).

**Measured.**
* **Tests:**
  * `tests/test_nfe_gold.py` (17): hand-computed Δ for every formula, the lead rule, the seal, and the Postgres copy
    inside a rolled-back transaction.
  * `tests/spark/test_nfe_gold.py` (3), on the real RTC snapshot:
    * the gold reconciles with silver;
    * every Δ is recomputed and matches (25 findings);
    * the Spark lead equals its pure twin on every item;
    * a rerun exits 99, and `--full` gives the same numbers;
    * a Δ tampered by 0.01 and an unpromoted rule set both BLOCK the build, with nothing written;
    * a re-audit of one month rebuilds only that month.
* **Real lake:** first build in 106 s on the cluster.
  * **Scope:** 3 months, 25,770 items and 8,151 notes, 260 findings (135 on items, 125 on notes; one of each on a
    cancelled note).
  * **Recomputation:** 99 Δ recomputed, 0 mismatches.
  * **Seal:** 3/3 batches conferido.
  * **Risk marts:** 296 issuers, 781 issuer × month rows. 250 items of cancelled notes are left out.
  * **Tax at stake:** R$ 971.91, all from B01 (an NCM outside the code's list, so the reduction does not apply) in
    the batch of milestone 3b, informational (2026).
  * **Rerun:** exit 99.
