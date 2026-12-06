# ADR 0014 — NF-e rule catalog and rate seed as versioned data, mapped to NT 2025.002

**Status:** accepted (owner, 2026-12-06: merge of PR #26; proposed the same day). Project 4 (AI tax-auditor), required before milestone 3 of
[design 0003](../design/0003-nfe-auditor-swimlanes.md). Findings model: [ADR 0013](0013-nfe-fiscal-findings-model.md).
Draft data in this change: `pipelines/nfe/rules/catalog.yml` (18 rules: 17 L0/L1 + S01) and `pipelines/nfe/rules/nt_2025_002_index.csv`.

## Context

Design 0002 §4 lists the deterministic rules (L0 form, L1 reference) and asks for three things:
* that they be **versioned data** with a version, a grade and the document that grounds them;
* that they start **"to validate"**;
* that rules the authorizer already rejects be flagged.

Design 0002 §6 concluded that what was missing was *data*, not more law: the NT rule contract and the rate seed.

What we have now (2026-12-06):

* **The NT, from the official source.** NT 2025.002 is on the Portal NF-e list of technical notes. It has been
  revised from v1.00 (2025-03) to **v1.60 (2026-12-04)**:
  * v1.53 changed 13 rules;
  * v1.60 creates fields (schema in production on 2026-12-14), removes the events (they move to their own NT), and
    creates, changes and removes rules in waves that take effect on 2027-02-22 and 2027-03-29.
* **Two versions landed with their hashes:**
  * v1.52 (2026-10-01, 94 pages), the version in force for the 2026 synthetic data;
  * v1.60 (current, 97 pages).

  The v1.52 copy is byte-identical to the third-party mirror the design used before.
* **TLS to the portal.** The portal's HTTPS chain is Let's Encrypt YR2 → **ISRG Root YR**. That root is not in
  Ubuntu's `ca-certificates` (20261130), so the portal failed TLS from this server.
  * The ICP-Brasil bundle (`nfe/ref/icp-brasil/20261206/`, built for XMLDSig) does not apply: the portal does not
    use an ICP-Brasil certificate for HTTPS.
* **The NT rule table is large.** Section 7 has 273 rules in v1.52 and 351 in v1.60.
  * The catalog's 37 NT references point at 36 distinct rules.
  * By text hash, 17 of them read differently in v1.60 (some only reworded, as the NT's history says of UB14-20),
    and 1 is gone (UB16-10).
* **The rate seed already exists in the reference.** The RTC database has `ALIQUOTA_REFERENCIA`: for 2026, CBS 0.9 %,
  IBS-UF 0.1 % and IBS-Mun 0 %. This is the same as LC 214 art. 343 (IBS 0.1 %, state rate) and art. 346
  (CBS 0.9 %), and as NT rules UB18-10 / UB37-10 / UB56-10.
  * The table has no rows for 2027 on (the CBS reference rate is fixed later, arts. 353–359).
  * `ref_rtc` does not load it yet.
* **The generator's data is dated 2026-09.** The rates and rules of 2026 are the ones that matter for milestone 3.

## Decision

### 1. Sources are landed, pinned and fetched over a verified TLS chain

**Layout:**
* `<LANDING_URI>/nfe/ref/nt-2025.002/<version>__<sha12>.pdf`, one file per NT version;
* a `manifest.json` per document: official URL, publication date, file name served, sha256, page count, retrieval
  time.

**Every version used is kept,** as with the LC 214 PDFs.

**Third-party mirrors** are never a source. They are only a cross-check, recorded in the manifest (`mirror_check`).

**TLS:**
* Root YR is fetched from `letsencrypt.org` and checked through its cross-sign by ISRG Root X1, which the system
  already trusts. It is kept in `nfe/ref/tls/<date>/` with its own manifest.
* It is passed only to requests to the portal (`--cacert`, `verify=`).
* The system trust store is not changed: a system-wide trust change for one host is not worth it, and a later
  `ca-certificates` release will bring the root.
* The ICP-Brasil bundle stays where it is, for XMLDSig only.

**Fetch script.** Milestone 3 replaces today's manual download with `pipelines/nfe/rules/nt_fetch.py`. It reads the
portal list, finds the versions of NT 2025.002 not yet landed, downloads them, checks the hash and updates the
manifest; exit 99 when there is nothing new. A new version is a WARN that asks for a catalog review (§5), never an
automatic catalog change.

### 2. The NT rule index: metadata, not text

`python -m pipelines.nfe.rules.nt_index` turns section 7 of every landed version into
`pipelines/nfe/rules/nt_2025_002_index.csv`.

**Columns,** one row per rule × NT version: `rule`, `nt_version`, `group`, `model`, `msg` (rejection code), `error`
(message), `page`, `marked_future` ("implementação futura" in the text) and `text_sha12` (hash of the normalized
rule text).

**What the index is for:**
* **References:** the catalog cites NT rules by id; a test checks that each id exists in the version cited.
* **Changes:** when a version lands, the rules whose `text_sha12` changed are the ones to re-read.
* **Page numbers:** they point a reviewer to the PDF, which stays the authority for the wording.

The parser follows the PDF layout and is reviewed by hand whenever a version is added.

### 3. The rule catalog is a YAML file in the repository

**Source of truth:** `pipelines/nfe/rules/catalog.yml`. A change of interpretation is a diff a tax specialist can
read in a pull request.

**In the lake:** the engine loads the catalog into `nfe_ref.rule_catalog` (Delta, SCD2 by `rule_set_version`, ADR
0012 §3), so findings join it in the same Spark plan.

**Each rule has:**

| Field | Meaning |
|---|---|
| `id`, `version` | stable id (A01…S01, design 0002 §4); `version` grows when what the rule checks changes |
| `family`, `level` | classification, product, rate, base, amount, totals, operation, semantics; L0 form, L1 reference, L2 semantics |
| `title`, `title_pt` | English for code and docs, pt-BR for reports and notices (D5) |
| `check` | what is compared, in words precise enough to code from |
| `reads`, `requires` | reference tables read; silver columns without which the item is not judged (coverage) |
| `grade`, `delta`, `delta_rule` | design 0002 §2.4 grades; whether the rule has a Δ and how it is computed (ADR 0013 §5) |
| `grounds` | RTC tables, LC 214 provisions and NT rules that ground it (the report's legal basis) |
| `nt_refs` | NT rules that check the same thing at authorization: `rule`, `relation` (same \| partial), `read_in`, `since`, `basis` (§5) |
| `anomaly` | the ground-truth label the generator plants for this rule; `planted` (exists) or `planned` (milestone 3) |
| `interpretation` | `to_validate` \| `validated` (with `validated_by`, `validated_on`, `note`) \| `retired` |

**Versioning:**
* **`rule_set_version`** is semantic, in the file header:
  * major when a rule is added, removed or changes grade;
  * minor when a rule's check, Δ or `nt_refs` change;
  * patch for wording only.
* **`version`** of a rule grows with its minor and major changes.
* **Test:** milestone 3 adds a test that fails when the catalog's content changes and `rule_set_version` does not
  (a content hash per version, as `baseline_ratchet.py` guards the lc214 baselines).

**Promotion** of a rule set needs the auditor gate (ADR 0013 §6).

### 4. Interpretation status: who decides, and what it allows

**Every rule starts `to_validate`.** Only the owner, as the tax specialist, sets `validated`, recording who, when
and why.

**Status is snapshotted on each finding** (ADR 0013 §2):
* **Reports** show findings of `to_validate` rules, flagged "regra a validar".
* **Notices** may cite only findings of `validated` rules that are not authorizer gaps (ADR 0016). The taxpayer is
  never told to correct something on an interpretation nobody has signed.
* **`retired` rules** stay in the file, so old findings keep resolving to their rule text.

### 5. Mapping to the NT and the authorizer gap

**`nt_refs` meaning:**
* `relation: same`: the authorizer rejects exactly what the rule checks.
* `relation: partial`: it rejects part of it. Example: A02, validity on the issue date in a later table version.
* `since`: the first production day of the rejection. NULL means it is not enforced: future, disabled, or removed
  without having started (UB16-10).

**Use:** ADR 0013 §3 uses `since` and `relation` to set `authorizer_gap` on each finding.

**When the NT changes a mapped rule,** the catalog adds a new `nt_refs` entry with its own `since`. It does not edit
the old entry, so a note is compared with the authorizer rule in force on its `dhEmi`.

**v1.60 review.** The changed v1.60 rules (17 of the 36 mapped) take effect in 2027, so they do not touch the 2026
data. They are reviewed in milestone 3, before the 2027 data set.

**Enforcement date (owner, 2026-12-06).** Every enforced rule has `since: 2026-01-01`.
* Basis: the v1.52 cronograma row v1.01 ("Aplicação das Regras de Validação: 01/2026"). Its table also gives the
  new taxes legal value only from 2026-01-01.
* The run from 2025-10 to 2025-12 (row v1.30, 2025-11-10) was a pilot, a smoke phase, so no authorizer gap is
  counted before 2026.
* UB54a-10, missing from the cronograma lists and not marked future, follows the same date.

**Base composition (owner, 2026-12-06).** For now D01 audits the UB16-10 formula (v1.52 text, including its two
PIS-ST/COFINS-ST exceptions), although the authorizer never enforced it.
* `since` stays NULL: a D01 finding is never an authorizer gap.
* A later CGIBS/RFB orientation becomes a new D01 version.
* Choosing the formula is not a validation: D01 stays `to_validate`.

**What the draft mapping shows,** and design 0002 §4 did not know:
* **10 of the 17 L0/L1 rules** are rejected by the authorizer with relation `same`, and an eleventh (A02) partly.
  On real data they find authorizer gaps; on synthetic data they test the engine.
* **The rules that matter most for the state have no NT counterpart:**
  * B01: NCM × cClassTrib list;
  * B02: annex validity;
  * D01: base composition (UB16-10 never enforced);
  * F01 and F02: CFOP × CST and returns;
  * S01: semantics.

  Milestone 3 plants anomalies for all of them. The ground truth sets the expected `authorizer_gap`, so the gate
  checks the flag too.
* **UB12-10 makes the IBS/CBS group mandatory,** in production only from 2026-08-03 and only for CRT 3 issuers (v1.52
  text). An item without the group is not judged by the IBS/CBS rules: it counts as coverage, never as a finding.

### 6. Rate seed: mirrored from the RTC, by hand only where the RTC is silent

**`nfe_ref.rate_seed`** has one row per tax × validity window:

| Column | Meaning |
|---|---|
| `tax` | `cbs` \| `ibs_uf` \| `ibs_mun` (\| `is` later) |
| `rate` | percent, `decimal(7,4)` |
| `valid_from`, `valid_to` | legal validity (ADR 0012 §3, first axis) |
| `source` | `rtc:ALIQUOTA_REFERENCIA` or `manual` |
| `provision` | LC 214 provision behind the rate |
| `_rtc_sha`, `_valid_from_seq`, `_valid_to_seq` | table-version axis (ADR 0012 §3) |

**Source rows:**
* **From the RTC.** `ALIQUOTA_REFERENCIA` and `TRIBUTO` join `ref_rtc`: `flyway_replay.EXPORT_TABLES` gains both and
  the RTC contract version is bumped, which rebuilds the current release, as for every contract change.
* **Provisions:** a small mapping in the catalog file gives each RTC rate its provision. For 2026: CBS → art. 346,
  IBS-UF and IBS-Mun → art. 343. For 2027–2028: IBS → art. 344.
* **By hand:** a `manual` row is written only when the data needs a period the RTC does not publish. None is needed
  for the 2026 data set. A manual row cites its provision, is reviewed like a rule, and gives way to the RTC row when
  one appears (the sync logs the replacement).

**Rates under C02's exceptions** (regular taxation, credit notes 03/04/06, returns) are not in the seed: the rule
itself leaves those items out (catalog C02).

### 7. Other seeds

* **CFOP × CST (F01)** is a small YAML seed next to the catalog (`pipelines/nfe/rules/cfop_cst.yml`), written in
  milestone 3. Each row has a CFOP group, the allowed CSTs and its provision; it starts `to_validate`.
  * **Scope:** it starts with the import CFOPs only (3xxx, the importer's inbound note; owner, 2026-12-06). Other
    groups come later, each as new seed rows and a new `rule_set_version`.
  * **What it needs from the generator:** today the generator has no import note. Milestone 3 adds inbound import
    notes (`tpNF` 0, `idDest` 3, CFOP 3101/3102, foreign sender) with the import tax per item (`vII`).
  * **What it needs from silver:** silver has no item `vII` yet. The contract gains `v_ii`, which D01 also reads
    (its formula adds `vII`).
* Any further seed follows the same pattern: a reviewed file in the repository, loaded into `nfe_ref`, cited by the
  rules that read it.

## Questions for the owner

1. **Enforcement dates.** Settled 2026-12-06: production from 2026-01-01; 2025 was a pilot (§5).
2. **Base composition (D01).** Settled 2026-12-06: the UB16-10 formula for now (§5).
3. **CFOP × CST (F01).** Settled 2026-12-06: the seed starts with the import CFOPs (3xxx) only (§7).

## Alternatives considered

* **Catalog in Postgres, edited in a UI.** Rejected:
  * changes would not be reviewed as diffs;
  * the engine needs the catalog in Delta anyway, next to the items.
* **Catalog as Python code.** Rejected: a tax specialist reviews data and words, not code. The engine keeps the code
  generic per family, and the catalog keeps the parameters and the meaning.
* **Copy the NT's rule text into the repository.** Rejected: the PDF is the authority, and copying invites drift. The
  index keeps ids, codes, messages, pages and a hash of the text.
* **Install Root YR or the ICP-Brasil roots in the system trust store.** Rejected: a system-wide change for one host.
  The ICP-Brasil roots do not even apply to the portal's TLS.
* **Hand-written rate seed for 2026.** Rejected: the RTC publishes the same numbers with versions; a hand copy would
  be a second source to keep in sync.

## Consequences

* **Draft data in the repository,** not read by any code yet:
  * `pipelines/nfe/rules/catalog.yml` (18 rules, rule set 0.1.0, every rule `to_validate`);
  * `pipelines/nfe/rules/nt_2025_002_index.csv` (624 rows);
  * `pipelines/nfe/rules/nt_index.py`;
  * `tests/test_nfe_rule_catalog.py`, which checks the catalog's shape and that every NT reference exists in the
    index.
* **Milestone 3 adds:**
  * `nt_fetch.py`;
  * `ALIQUOTA_REFERENCIA` / `TRIBUTO` in the RTC contract;
  * `nfe_ref.rule_catalog` and `rate_seed`;
  * the CFOP × CST seed (imports first), the generator's import notes and silver `v_ii`;
  * the catalog lock test;
  * the generator's fiscal anomaly matrix.
* **Design 0002 §4** keeps the catalog's intent. The rule list now lives in `catalog.yml`. Splitting E01 (amount
  totals, major) from E02 (base total, minor) follows the NT: W35-10 is removed in v1.60, and the base total becomes
  optional.
* **Every new NT version is a review event:**
  * the fetch WARN;
  * the index diff;
  * new `nt_refs` entries;
  * a new `rule_set_version` when a check changes.

## Amendment (2026-12-06, milestone 3a as built)

* **RTC contract v3:** `ALIQUOTA_REFERENCIA` joined `flyway_replay.EXPORT_TABLES` (floor 2 rows), and
  `CONTRACT_VERSION` = 3 reloaded release 1.7.3 into `ref_rtc` (carga 2). `TRIBUTO` was already there.
* **`nfe_ref.rate_seed` is a view, not a table.** It joins the mirrored `ALIQUOTA_REFERENCIA` and `TRIBUTO` (both
  SCD2 by `_rtc_seq`). The provision of each rate comes from `rate_provisions` in `catalog.yml`. With no `manual`
  row needed for 2026, a view cannot drift from the RTC. A rate without a provision is a WARN
  (`nfe.rate_seed_provision`).
  * Current rows: CBS 0.9, IBS-UF 0.1 and IBS-Mun 0, from 2026-01-01 to 2026-12-31, with arts. 346 / 343.
* **Rule set = catalog + seeds, content-addressed.**
  * `rule_set_sha` is the sha256 of the parsed `catalog.yml` and of its seeds, so comments do not count.
  * `pipelines/nfe/rules/rule_set.lock.json` pins the sha of each `rule_set_version`. This is the lock test of §3
    (`tests/test_nfe_reference.py`). `python -m pipelines.nfe.reference` pins a new version and refuses to rewrite a
    pinned one.
  * In the lake, `nfe_ref.rule_set` holds one row per version (`promoted` false until the auditor gate, ADR 0013 §6),
    `nfe_ref.rule_catalog` one row per rule × version, and `nfe_ref.cfop_cst_seed` one row per CFOP group × version.
  * The same version arriving with another content BLOCKs (`nfe.rule_set_unbumped`).
* **Catalog 0.2.0:**
  * `reads` name the real mirror tables (`nfe_ref.rtc_*`);
  * `rate_provisions` and `seeds` are added;
  * F01 is grounded in the RTC, not in a CST list written by hand. An inbound import (CFOP 3xxx, `cfop_cst.yml`,
    owner 2026-12-06) must carry a cClassTrib the RTC allows on the Duimp (`TIPO_DFE_CLASSIFICACAO`). In release
    1.7.3 that is 62 classifications, against 419 rows for all document types. F01 has no Δ.
* **The catalog has 18 rules** (17 L0/L1 + S01). "19" in the first draft of this ADR was a miscount.

## Amendment (2026-12-06, milestone 3c: the catalog the engine reads)

* **`engine` block.** The catalog gains the engine's shared parameters:
  * the classification taxes (CST bound to CBS/IBS in `TRIBUTO_SITUACAO_TRIBUTARIA`) and the tax of each RTC sigla;
  * the DF-e type of each model (55 → NF-e);
  * the amount tolerance (0.01) and the rate tolerance (0.0001);
  * the classification gate (A01, A02, A03) and the rules that depend on it;
  * `delta_informational_until` (2026-12-31).

  Rule-specific parameters go in a rule's `params`: C02 `rate_types` judges the reference rate only for the
  "Padrão" and "Uniforme nacional (referência)" rate types.
* **Rule set 0.4.0.** The checks were reworded to say what the engine does:
  * IBS/CBS rows only;
  * RTC end dates inclusive;
  * A02 judged only after A01, and A03 only after A02;
  * A05 judges gRed and gDif (gTribRegular has no silver column);
  * B02 reads the annex through the NCM entry B01 matched;
  * C01 treats a missing reduction row as 0;
  * C02 judges only the listed rate types, with its Δ recomputed by the D02 formula;
  * D01 counts unparsed terms as 0;
  * F02 matches the original item by nItem and cProd.

  The `reads` lists gain the tables the engine joins. No rule had judged an item before, so every rule `version`
  stays 1.
* **Rule set 0.5.0.** A04 `requires` `modelo`.
  * 0.4.0 failed the findings gate on the real lake: 40 authorizer-gap mismatches on items of batches loaded before
    3b, which had no `modelo` copy.
  * The new version re-audited every item and superseded 0.4.0's findings. 0.5.0 passed and is promoted; 0.4.0 stays
    unpromoted, with its failed gate row in `nfe_eval.findings_gate`.
* **`interpretation` is unchanged:** every rule is still `to_validate`. Promotion says the engine finds what the
  generator plants; validation is the owner's tax reading, and neither implies the other.
