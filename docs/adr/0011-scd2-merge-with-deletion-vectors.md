# ADR 0011 — SCD2 history tables use deletion vectors; the MERGE writes only the rows it changes

**Status:** accepted (2026-12-02, owner). Applies to the 4 RFB `rfb_silver.*_hist` tables (`pipelines/commons/scd2.py`).

## Context

The 2026-07 load (the SCD2 baseline) succeeded, but `estabelecimentos.silver` took **82 GiB** of the SSD scratch
(free space on `/` fell from 126 to 44 GiB; Postgres and Airflow live on the same disk). The event log showed where:
a 24 GiB dedup shuffle, two caches of the same rows (15 + 11 GiB), Delta's own copy of the MERGE source (19 GiB,
uncompressed, DISK_ONLY) and the MERGE shuffle (19 GiB). That month's MERGE had an empty target.

From the second month on, every MERGE also reads the whole target. Without deletion vectors, Delta rewrites every data
file that holds a row it updates, and every file holds some changed or absent key, so the whole table is rewritten each
month. That adds a target shuffle and an optimized-write shuffle of the full table.

The disk was measured locally on synthetic wide rows (12 M rows, 22 text columns; second month with 3 % changed, 1 %
absent and 1 % new keys; peak = Spark local dir + staging, sampled every 0.5 s):

| Variant | Peak, month 2 | MERGE time | Written by the MERGE | Table size |
|---|---|---|---|---|
| Before (one Spark application, caches, Delta's source copy) | 23.0 GiB | 387 s (whole app) | 2.2 GB (all files) | 4.2 GiB |
| Two applications + staged inputs (ADR 0005 amendment) | 18.0 GiB | 318 s | 2.2 GB | 4.2 GiB |
| … without optimized writes | 11.2 GiB | 242 s | 2.2 GB in 48 small files | 4.2 GiB |
| **… with deletion vectors** | **11.3 GiB** | **210 s** | **0.17 GB** (1 file + 6 DVs) | **2.3 GiB** |

Scaled by the real 2026-07 figure (82 GiB vs 11.2 GiB locally for the first month), the second real month would need
about 170 GiB before the fix (more than the 136 GiB free: the load would have filled the SSD), about 130 GiB with the
staged inputs alone, and about 80 GiB with deletion vectors. The scaling is rough (synthetic text compresses worse than
the real data).

## Decision

1. `scd2.ensure_table` creates the history tables with `delta.enableDeletionVectors = true` and turns it on for an
   existing table that lacks it (the 2026-07 tables are upgraded by the 2026-08 task, before its rollback check; the
   history is unchanged, tested). The MERGE, and the rollback's DELETE/UPDATE, then mark the old copies of the rows
   they touch in deletion-vector files and write only new and changed rows.
2. Optimized writes stay on: with deletion vectors the MERGE output is small, so its extra shuffle is small too.
3. `rfb06_maintenance` always runs OPTIMIZE on a table with the `deletionVectors` feature. Delta then rewrites every
   file with more than 5 % of its rows marked deleted (`spark.databricks.delta.optimize.maxDeletedRowsRatio`, measured:
   3 % → no-op, 10 % → rewritten) and does nothing otherwise. That purge frees the space of closed versions; VACUUM
   deletes the old files after the retention (168 h).
4. A MERGE that changes no row makes no commit with deletion vectors; `merge_metrics` reads that as zero rows.

## Consequences

* The tables' protocol moves to reader 3 / writer 7 (`deletionVectors` table feature). Readers checked: Spark 4.1 /
  Delta 4.1 (pipelines, Thrift Server) and DuckDB 1.5.6 `delta_scan` (`pipelines/commons/lake.py`, read the right rows
  on a table with DVs). A reader without deletion-vector support would refuse the table, not misread it. Going back
  means `ALTER TABLE ... DROP FEATURE deletionVectors` (rewrites the files, truncates history).
* Each month adds only the changed rows to the table, plus small DV files; the datalake no longer gets a full copy of
  each history table per month kept 7 days by VACUUM (~5 GB for estabelecimento_hist).
* Reads apply the deletion vectors until maintenance purges the files: slightly slower scans in between.
* CDF stays on and works with deletion vectors; the gold change log reads the history columns, not the CDF.
* Not done: deletion vectors on bronze/gold (they are overwritten per partition or rebuilt; nothing to gain), and
  liquid clustering on `_key` (would let the MERGE skip files; revisit if the MERGE time grows with the history).
