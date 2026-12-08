# ADR 0012 — NF-e lakehouse layout: landing, Delta tables, partitions, delivery control, budget

**Status:** accepted (2026-12-05, owner). Project 4 (AI tax-auditor), required before milestone 1 of
[design 0003](../design/0003-nfe-auditor-swimlanes.md). Applies decisions D1 (lakehouse) and D2 (~20 GB budget) of
[design 0002](../design/0002-nfe-ai-tax-auditor.md).

## Context

Design 0002 put the NF-e data layers in Delta (Spark 4.1 + Delta 4.1 + the Hive metastore, the RFB stack) and the
operational state in Postgres. It did not fix names, paths, partitions or the delivery control. Those choices are
hard to change once data is loaded, so they are settled here, before milestone 1.

What shapes them:

* **The source** is the `databricks-nfe-lakehouse` generator (D4), run on 2026-12-05 (300 notes):
  * it writes one folder per delivery batch, named `lote_NNN`. The folder holds one `<chNFe>-procNFe.xml` per note
    and a control file `controle_lote.json`, written last;
  * the control file only declares `lote`, `arquivos`, `notas`, `seed` and `gerado_em`. It has no file list, no
    sha256 and no total of `vNF`;
  * it emits no events: there is no `procEventoNFe`, so no cancellations;
  * about 5 % of issuers have an **alphanumeric CNPJ**, so some access keys contain letters (seen:
    `522612BMV9XZNC000142…`);
  * folder names repeat across runs (`lote_001` again on the next run).
* **Volume (D2):** one synthetic year is about 1 M notes, 2.9 M items and ~2,700 notes per day.
  * raw XML ~9 GB, Delta ~5 GB (design 0002 §8.1);
  * small for Spark, so the layout must also be the one that would hold up at state scale (billions of items), and
    it must be measured here.
* **The law applies by issue date (`dhEmi`).** A re-audit after a new RTC version reads items by issue period, not by
  delivery date. A late delivery belongs to the month of issue.
* **Disks:**
  * raw files go to the landing disk (NTFS, `/mnt/hdd1tb`, writes only under `lambda-dump/`);
  * Delta goes to SeaweedFS on the 320 GB datalake disk, shared with RFB;
  * Spark scratch is on the SSD, guarded by `disk_guard`.
* **Owner's rules:**
  * `ctrl` is Delta (`s3a://ctrl/`) for Spark pipelines. ANP is the exception because its bronze is in Postgres;
  * `audit` is Postgres;
  * BLOCK only for failures that break the data model;
  * nothing is dropped silently.
* **VACUUM keeps 168 h** (`rfb06_maintenance`). Time travel and Change Data Feed only reach back that far.

## Decision

### 1. Landing (custody)

`LANDING_URI` (default `file:///mnt/hdd1tb/lambda-dump/landing/`), under `nfe/`:

```
nfe/inbox/<lote>/                         the generator writes here (delivery batch in progress or complete)
nfe/custody/<YYYYMM>/<batch_id>/          claimed batches: XMLs + controle_lote.json, immutable from here on
nfe/rejected/<YYYYMM>/<batch_id>/         claimed batches whose control file is unreadable (kept, never deleted)
nfe/truth/<batch_id>.csv                  generator manifest (ground truth), written by the simulator, never by the pipeline
```

* **Identity of a delivery batch:** `batch_id = <lote>__<sha12>`, where `sha12` is the first 12 hex digits of the
  sha256 of `controle_lote.json`.
  * this is the same pattern as ANP's `<label>__<sha12>`;
  * the control file carries `seed` and `gerado_em`, so a repeated folder name from another run gets a new id,
    while claiming the same delivery twice gives the same id (idempotent).
* **A batch is claimed only once its control file exists.** The generator writes that file last and atomically.
* **Claim = one `rename` of the folder from `inbox/` to `custody/`.** Both are on the same volume, so the move is
  atomic and a half-claimed batch cannot exist.
  * `YYYYMM` is the claim month, which only serves to keep folder sizes bounded;
  * after the claim the files are never modified or deleted (P4: the custody copy is the evidence). Retention of
    custody is the whole budget (§6); nothing ages out in v1.
* **The ground-truth manifest lives outside `inbox/` and `custody/`** so that no pipeline step can read it by
  accident. Only the gate tasks load it (§4, `nfe_eval`).
* **The port extends the control file** (contract version 2) and keeps the original fields:
  * `contrato: 2`;
  * `arquivos_lista`: name, bytes, sha256;
  * `soma_vnf`;
  * `dh_emi_min` / `dh_emi_max`;
  * `versao_gerador`.

  The port also adds cancellation events (`<chNFe>_110111_01-procEventoNFe.xml`). Without the list and the hashes,
  a lost or altered file could only be caught by its count.

### 2. Delta: databases, buckets, tables

The tables follow the RFB pattern: named tables in the metastore, data in the existing buckets under an `nfe/`
prefix, created by code (`ensure_table`, idempotent), never by hand.

| Database | Bucket path | Tables | Grain / key | Partition | Write |
|---|---|---|---|---|---|
| `nfe_bronze` | `s3://bronze/nfe/` | `xml_raw` | one row per file in custody: `_batch_id`, `file_name`, `_file_sha256`, `bytes`, `doc_type` (`nfe` \| `evento` \| `unknown`), `xml` (text, NULL when not UTF-8), `decode_error`, `_run_id`, `_ingested_at` | `_claim_month` (int YYYYMM) | per batch: `replaceWhere _claim_month = M AND _batch_id = B` (rerun replaces, never duplicates) |
| `nfe_silver` | `s3://silver/nfe/` | `nota` | `chNFe` (text, 44 chars) | `_issue_month` (from `dhEmi`, local date as stated in its offset) | insert-only MERGE on the key; the same key with another `_file_sha256` → quarantine (as built: `replaceWhere` per batch, see the amendment) |
| | | `item` | (`chNFe`, `nItem`); IBS/CBS group as typed columns | `_issue_month` | same as `nota`, in the same task |
| | | `evento` | (`chNFe`, `tpEvento`, `nSeqEvento`) | `_event_month` | insert-only MERGE |
| | | `nota_status` (view) | `chNFe` → authorized \| cancelled, from `nota` + `evento` | — | — |
| `nfe_ref` | `s3://silver/nfe_ref/` | the RTC tables the rule catalog reads, mirrored from `ref_rtc`; `rate_seed`; `rule_catalog` | business key + table version (§3) | none (small) | SCD2 by table version |
| `nfe_findings` | `s3://gold/nfe_findings/` | `finding`, `suggestion`, `audit_batch` | model in ADR 0013 | `finding`, `suggestion`: `_issue_month` of the item | append-only; `superseded_by` set by UPDATE (deletion vectors on) |
| `nfe_gold` | `s3://gold/nfe/` | risk marts, batch index (ADR 0013/0015) | per mart | `_issue_month` where a mart is per item or note; none for small marts | rebuilt per affected month (`replaceWhere`) |
| `nfe_eval` | `s3://gold/nfe_eval/` | `manifest` | (`_batch_id`, `file_name`, `anomaly`) | none | loaded by gate tasks only |

Rules that hold across the tables:

* **Lineage columns.** Silver rows carry `_batch_id`, `_file_sha256` and `_run_id`. Findings also carry the rule-set
  version and `rtc_sha` (ADR 0013).
* **Keys and identifiers are text, never numbers:** `chNFe`, CNPJ/CPF, NCM, `cClassTrib`, CST. The access-key check
  digit (DV, mod 11) is computed over the alphanumeric CNPJ, using each character's ASCII code minus 48.
* **Notes are documents, not dimensions.** `nota`, `item` and `evento` are never updated; cancellation is an event,
  and the status is derived in a view. The only SCD2 in this project is the reference.
* **Partitioning by issue month (`_issue_month`)**, not by delivery date.
  * a re-audit after a new RTC version reads the issue months in which the changed codes were valid;
  * the gold is rebuilt per month;
  * a late delivery only appends a small file to an old partition.
  * no liquid clustering in v1: it cannot be combined with partitioning. Clustering inside the month (for example by
    `cClassTrib`) is measured at milestone 4 and adopted only if a scan gets faster.
* **Table properties:**
  * optimized writes on, as in the RFB silver and gold (ADR 0005);
  * deletion vectors on `finding` and `suggestion` (ADR 0011: setting `superseded_by` must write only the rows it
    touches);
  * Change Data Feed on `finding` (short-range diagnosis, see §5).
* **Quarantine** uses the shared `audit.quarantine` (`pipelines/commons/quarantine.py`):
  * pipeline `nfe`, `ref_month` = claim month, entity `nota` | `item` | `evento` | `file`;
  * that module replaces the rows of a whole (pipeline, ref_month, entity) on every rerun, which would erase the
    other batches of the month. It gains a nullable `batch_id` column, and when `batch_id` is given the rerun
    replaces only that batch's rows. Existing callers do not change.
* **Ground truth is isolated:** a unit test fails if code under `pipelines/nfe/` outside the gate modules refers to
  `nfe_eval` or to `truth/` (P5: the pipeline never sees the answer key).

### 3. Reference versioning: two time axes

An RTC row has its own validity in law (start and end dates), and the table itself is published in versions
(release + migration, `rtc_sha`). The mirror keeps both:

* **Validity in law** stays in the row's own columns. The engine joins it on the item's `dhEmi`.
* **Table version** is the SCD2 axis:
  * columns `_rtc_seq` (a monotonic integer assigned at sync, in `ref_rtc` load order), `_valid_from_seq`,
    `_valid_to_seq` (NULL = current) and `_rtc_sha`;
  * the sync uses `pipelines/commons/scd2.py` with `_rtc_seq` in the place of the month (it already enforces order
    and refuses gaps). If its interface does not fit, the gap is closed in milestone 3 without changing the columns
    above.
* **An audit "as we believe now"** reads the current version. Reproducing an old finding reads the version whose
  `_rtc_sha` the finding cites. Neither needs Delta time travel.
* **The rate seed and the rule catalog** are versioned the same way (`rule_set_version`); their content is ADR 0014.

### 4. Delivery control (`ctrl`, Delta)

Two new generic tables in `pipelines/commons/ctrl.py`, beside `download_ref` and `download_file` (keyed by
`ref_month`, which does not fit a stream of batches):

* **`ctrl.delivery_batch`** holds the current state per (`pipeline`, `batch_id`). Change Data Feed is on, so every
  change is kept as history (as `download_ref`).
  * columns: `lote`, `claim_month`, `files_declared`, `files_found`, `notes_declared`, `vnf_declared`, `bytes`,
    `status`, `attempts`, `last_run_id`, `last_error`, timestamps;
  * statuses: `CLAIMED` → `IN_CUSTODY` → `BRONZE` → `SILVER` → `RECONCILED`; also `INCOMPLETE` (files missing or
    hash different from the control file) and `REJECTED` (control file unreadable).
* **`ctrl.delivery_file`** is append-only, one row per file per run: name, bytes, sha256, declared sha256, status
  (`OK` | `MISSING` | `EXTRA` | `HASH_MISMATCH`).

Only `nfe_ingest` writes these tables, and that DAG runs with `max_active_runs=1`. This keeps the existing rule of
one writer per ctrl table: Delta on S3 has no commit coordinator.

How each delivery problem is handled:

* **`INCOMPLETE`** is a WARN (`nfe.delivery_incomplete`). The batch still goes to bronze and silver with what
  arrived, and reports flag it as "não conferido".
* **`REJECTED`** is a BLOCK, but only for that batch: the control file is the contract (owner's rule). The other
  batches of the run continue.
* **A batch whose `batch_id` is already `RECONCILED`** is not loaded again (exit 99 when nothing else is pending).

### 5. What time travel and CDF are used for, and what not

VACUUM keeps 168 h, so time travel and Change Data Feed cover only the last week. They serve diagnosis ("what did
the last run change"), not proof. Two claims of design 0002 §5.1 come instead from:

* **"Which data and rule produced this finding" (P4):** the stamps on the finding (`_batch_id`, `_file_sha256`,
  `rule_set_version`, `rtc_sha`), the immutable silver, and the reference SCD2.
* **"What changed between two re-audits" (P7):** the `superseded_by` chain inside `finding`.

Raising the VACUUM retention to keep a longer time travel is rejected: on this disk it costs space for every version
of every table.

### 6. Budget (D2) and disk checks

* **Preflight of `nfe_ingest` BLOCKs** when:
  * the landing path is not on its fstab disk (`/mnt/hdd1tb`), or the NTFS volume is dirty (same check as ANP; see
    `docs/architecture-anp.md` §7);
  * free space on the landing disk is below a floor (`NFE_LANDING_FLOOR_GIB`, default 10).
* **Budget check (WARN `nfe.storage_budget`)**, at the end of every `nfe_ingest` run:
  * project storage = bytes under `LANDING_URI/nfe/` + the NF-e tables in `audit.delta_table_stats`;
  * WARN at 80 % of `NFE_STORAGE_BUDGET_GIB` (default 20);
  * the value is also pushed as a metric and drawn on the health board.
* **Delta maintenance:** the NF-e tables join `rfb06_maintenance`'s table list (OPTIMIZE auto + VACUUM 168 h + stats)
  instead of getting a second maintenance script. The module keeps its name until a rename is worth its cost.
* **Spark NF-e tasks use the existing pool `rfb_spark` (one slot)**, so RFB and NF-e never run Spark at the same
  time on this CPU and SSD. Every `spark_session` keeps `disk_guard`.

### 7. Code layout

```
pipelines/nfe/
  simulator/gen_nfe.py        ported from databricks-nfe-lakehouse (formatting kept, diffable) + control v2, events
  contract.py                 delivery contract: batch identity, control file, landing paths, bronze columns, DV
  silver_model.py             silver contract: XML path -> typed column specs, from_xml schemas derived from them,
                              entry-rule reasons (amendment 2026-12-05)
  gates/silver_truth.py       ground-truth gate of the silver (the only package that reads truth/ and nfe_eval)
  rules/catalog.yml           rule catalog, versioned data (ADR 0014); nt_2025_002_index.csv + nt_index.py: NT rule index
  nfe00_preflight.py          disks, budget, inbox scan
  nfe01_claim.py              claim + custody + delivery control
  nfe02_bronze.py             custody → nfe_bronze.xml_raw
  nfe03_silver.py             xml_raw → nota · item · evento, quarantine
  nfe04_reconcile.py          control = custody = bronze = silver + quarantine + resends, per batch
airflow/dags/dag_nfe_ingest.py
```

`LANDING_URI`, `NFE_STORAGE_BUDGET_GIB` and `NFE_LANDING_FLOOR_GIB` are read through `pipelines/commons/settings.py`.
The NF-e check codes go into the single severity registry `pipelines/commons/dq.py`.

## Alternatives considered

* **Parse custody straight into silver, with no bronze.** Rejected:
  * a replay would have to re-read a million small files from NTFS;
  * bronze in Delta gives the per-batch reconciliation and the lineage at a cost of ~1.5 GB per 1 M notes.
* **Store XML as compressed bytes in bronze.** Rejected: text feeds `from_xml` directly, and Parquet zstd already
  compresses it ~6×.
* **Partition silver by delivery date.** Rejected: the law, the re-audit and the reports all work by issue date.
* **Delivery control in Postgres, as ANP.** Rejected: ANP's exception exists because its bronze load and its control
  share one Postgres transaction. Here bronze is Delta, so the owner's rule (`ctrl` = Delta) applies.
* **One bucket per project.** Rejected: RFB already uses `bronze/silver/gold` with a project prefix, and SeaweedFS
  bucket count does not buy isolation on one machine.
* **`batch_id` = folder name.** Rejected: the generator reuses `lote_001`, which would collide across runs.

## Consequences

* Two generic additions to `pipelines/commons`:
  * `ctrl.delivery_batch` / `delivery_file`;
  * the `batch_id` scope in `quarantine.py`.

  Both are additive, and RFB and ANP keep working unchanged.
* The generator port is not a plain copy: control v2 and cancellation events are additions, tested against the
  original output so that its anomaly behaviour does not change.
* Design 0002 §5.1 overstated what time travel and CDF give; §5 above is the correction, and the design is updated to
  point here.
* Milestone 1 measures the real sizes per table on a pilot batch (`audit.delta_table_stats`) against design 0002
  §8.1 before the synthetic year is generated. If they differ by more than 30 %, the sizing in §8.1 is redone first.

## Amendment (2026-12-05, milestone 2: silver as built)

The silver kept every rule above (notes never updated, first arrival wins, other content → quarantine, partition by
issue month, ground truth isolated). What the implementation fixed or changed, with the reason:

* **Write per batch with `replaceWhere _batch_id = B`, not an insert-only MERGE.** A rerun of a batch (after a
  contract fix, say) must replace that batch's rows, which a MERGE that only inserts cannot do. Identity is decided
  before the write, against the rows kept by the *other* batches only, so a rerun never meets itself. What the MERGE
  guaranteed is checked after the write, read back from the tables: no natural key twice (BLOCK
  `nfe.silver_key_unique`). One writer at a time is already given by `max_active_runs=1` and the `rfb_spark` pool.
* **New table `nfe_silver.arquivo`** (partition `_claim_month`): one row per bronze file with its `outcome`
  (`nota` | `evento` | `quarantine` | `resend`), `reason`, `chave_acesso` and `resend_of_batch`. Without it a dropped
  resend leaves no trace and "bronze = valid + quarantine + resends" cannot be re-counted. The reconcile and the gate
  read it.
* **Identity inside one batch:** identical copies keep the shortest file name (a source renames a resend by adding a
  suffix), then the first alphabetically; *different* contents under one key inside the batch are all quarantined
  (`chave_conflitante`), because nothing says which one is authentic. Events follow the same rule on
  (key, `tpEvento`, `nSeqEvento`) and also need their note in silver (`evento_sem_nota`).
* **Column names** follow the owner's `databricks-nfe-lakehouse` contract (`chave_acesso`, `n_item`, `cclasstrib`,
  `p_red_aliq_cbs`...), so both projects stay comparable; the keys in the table of §2 (`chNFe`, `nItem`) are those
  columns. Items carry a few note columns (`dh_emissao`, `emit_cnpj`, `emit_uf`, `dest_uf`, `tp_nf`, `fin_nfe`,
  `chave_referenciada`) so the rules of milestone 3 read one table. Payments and duplicates are not modelled (no
  rule reads them).
* **Parse contract in `pipelines/nfe/silver_model.py`**: each column names its XML path and type; the `from_xml`
  schema is derived from those paths (every leaf as text), and typing uses `try_cast` with a count of values that did
  not fit (WARN `nfe.silver_type_errors`) instead of failing the job under ANSI mode. No intermediate table with the
  whole parsed struct (as the reference project's `nfe_doc`): the XML is already in bronze, and a second copy would
  spend the budget (D2).
* **Quarantine:** entities `nota`, `evento`, `file` (not UTF-8, unknown root); `raw_record` keeps the first 2,000
  characters, the whole file stays in bronze and custody. `audit.quarantine_summary` (Postgres) gained a nullable
  `batch_id` too.
* **`nfe_eval.silver_gate`**: one row per batch × anomaly × gate run (planted, caught, false positives), next to
  `nfe_eval.manifest`.

## Amendment (2026-12-06, milestone 3a: the reference mirror as built)

§3 left open whether `pipelines/commons/scd2.py` fits the table-version axis. It does not, and the gap is closed
without changing the §3 columns:

* **`_rtc_seq` = `ctrl.rtc_carga.carga_id`** of the load whose content `ref_rtc` holds. It is monotonic in load order
  but not consecutive: when several loads happen between two syncs, only the last one is mirrored. `scd2.py`
  assumes consecutive months (`valid_to = M − 1`) and millions of rows, so it is not used here.
* **`_valid_to_seq` is exclusive:** it is the version that replaced or removed the row. As of version `s`:
  `_valid_from_seq <= s AND (_valid_to_seq IS NULL OR _valid_to_seq > s)`. The re-audit scope of a new version `s`
  is the rows with `_valid_from_seq = s` or `_valid_to_seq = s` (ADR 0013 §4).
* **The SCD2 is computed in Python** (`pipelines/nfe/reference.py`, `apply_snapshot`) and each table is rewritten in
  one Delta commit. The largest table has ~1.4 k rows per version, so a MERGE buys nothing. Changes are detected by
  a sha256 of the non-null data columns (`_row_hash`), so a column a release adds empty does not change every row.
* **The key of each table is the source's own id column** (`cltr_id`, `ncma_id`...): the calculator's Flyway scripts
  update rows by id. Twelve tables are mirrored, exactly those the catalog reads (`nfe_ref.rtc_<table>`).
* **`nfe_ref.rtc_version`** holds one row per mirrored version (sha, release, row counts, changes per table, digest per
  table), written last: a version is complete once its row exists.
* **Parity** (design 0003 §3.1, lane 4) runs on every sync. The digest of the current Delta rows must equal the
  digest of the Postgres snapshot, table by table (BLOCK `nfe.ref_parity`). The snapshot is read in one
  repeatable-read transaction and checked against the counts `rtc02` recorded before anything is written (BLOCK
  `nfe.ref_source_counts`).
* The task is `pipelines/nfe/nfe05_ref_sync.py`. It joins the `nfe_audit` DAG in milestone 3c; until then it runs by
  hand. The rtc_ref DAG emits the new asset `RTC_REF` from `load_reference`, only when a version was loaded.

## Amendment (2026-12-06, milestone 3b: silver contract additions)

* **New item columns** for the IBS/CBS base composition (rule D01, UB16-10) and the imports:
  * base terms: `v_frete`, `v_seg`, `v_desc`, `v_outro`, `v_ii` (`imposto.II.vII`), `v_fcp`, `v_icms_uf_dest`,
    `v_fcp_uf_dest`;
  * the import declaration: `n_di` (first DI of the item; `prod.DI` is parsed as an array);
  * items also carry `id_dest` and `modelo` from the note.
* **New note columns:** `v_ii`, `v_fcp`, `dest_id_estrangeiro`, `dest_cod_pais`.
* **Additive contract changes use `mergeSchema` on the per-batch write.**
  * Batches loaded before keep NULL in the new columns until they are reloaded.
  * The engine treats a NULL term of the base as zero. That is exact for the 2026-09 pilot batches, which have no
    import, freight or DIFAL value.

## Amendment (2026-12-06, milestone 3c: findings and the reference's 13th table)

* **`nfe_findings`** (`s3://gold/nfe_findings/`, ADR 0013 amendment of 3c):
  * `finding`, partitioned by `_issue_month`, with deletion vectors, CDF and optimized writes;
  * `rule_coverage` and `audit_batch`;
  * views `finding_current` and `finding_history`.
* **`nfe_eval`** gains `fiscal_truth` (fiscal labels per batch, mapped to their rule) and `findings_gate` (one row per
  rule × gate run). Only gate tasks read or write it.
* **The reference mirror has 13 tables.** `TRIBUTO_SITUACAO_TRIBUTARIA` (CST → tax) joined it, so the engine can tell
  IBS/CBS classification rows from the Imposto Seletivo rows that share their codes.
  * A table added to `RTC_TABLES` after its version was mirrored is mirrored by the next sync at that version: its
    rows start at the current `_rtc_seq`.
  * On the real lake it was mirrored at `_rtc_seq` 2 (61 rows).
* **Batches loaded before a silver contract change (amendment of 3b).**
  * The base terms they lack still count as zero.
  * The note attributes copied onto items (`modelo`, `id_dest`) are read from `nfe_silver.nota` by the engine, so
    such batches no longer need a reload to be audited.

## Amendment (2026-12-07, milestone 4: the gold as built)

* **`nfe_gold`** (`s3://gold/nfe/`, written by `pipelines/nfe/nfe07_gold.py`, model in `pipelines/nfe/gold_model.py`):

  | Table | Grain | Partition | Write |
  |---|---|---|---|
  | `item_audit` | every item of the audited batches | `_issue_month` | `replaceWhere` on the rebuilt months |
  | `note_audit` | every note of the audited batches | `_issue_month` | same |
  | `risk_issuer_month` | issuer × issue month (authorized notes) | none | same (predicate on `_issue_month`) |
  | `risk_rule_month` | rule × unit (item / note) × issue month (authorized notes) | none | same |
  | `risk_code_month` | cClassTrib × CST × issue month (authorized notes) | none | same |
  | `audit_batch_index` | one row per delivery batch | none | overwrite (small) |
  | `gold_build` | one row per gold build, written last | none | append |

  * Optimized writes on; no deletion vectors or CDF: the gold is rebuilt, not updated, and its history is the
    findings' (ADR 0013).
  * **Clustering inside the month (§2) was not adopted.** `item_audit` holds 25,770 items in 0.6 MB (three files,
    one per month), about 23 MB per million items. There is nothing for clustering to skip at this size. Revisit
    with the year data set.
* **Scope from state.** The gold rebuilds the issue months of the audit runs (`nfe_findings.audit_batch`) that no
  `gold_build` row lists yet, plus the issue months of notes cancelled by events in those runs' batches. With no gold,
  or with `--full`, it rebuilds every month. Nothing pending gives exit 99.
* **Serving copy in Postgres.** Grafana reads Postgres only, so the build copies the risk marts,
  `audit_batch_index`, the items with findings (`item_flagged`) and `gold_build` into the Postgres schema `nfe_gold`.
  * The copy is written in one transaction (delete the months, then COPY).
  * Before the commit, row counts and findings are compared with the Delta frames (BLOCK `nfe.gold_serving_parity`,
    rolled back on failure).
  * Arrays travel as comma-joined text, maps as jsonb, timestamps as ISO strings with their offset.
  * The DDL is idempotent and run by the build itself; it grants SELECT to `grafana_ro` and `dbeaver_ro`.
  * The agent (milestone 5) reads the Delta gold through DuckDB (`pipelines/commons/lake.py`), not this copy.
* **DAG.** `nfe_audit` gains `gold` after the gate (`none_failed`, pool `rfb_spark`). It emits the new asset
  `NFE_GOLD`. A failed gate stops it, so an unpromoted rule set never reaches the gold. A gate skipped because nothing
  was audited lets it run, so pending gold work is still done.
* **Ground truth stays isolated.** No gold module reads `nfe_eval` or `truth/`; the existing isolation test covers
  them.
