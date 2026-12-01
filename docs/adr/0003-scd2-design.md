# ADR 0003 — SCD2 history in silver with one Delta MERGE per month

**Status:** accepted (2026-10-21)

## Context

The owner wants to know *what changed, for which CNPJ, between which months*. The source publishes a full snapshot
every month (no change feed). Profile of 2026-09: estabelecimentos and simples have clean natural keys; empresas has
1 duplicated key; socios has no clean key (292 exact duplicates, a few conflicts).

## Decision

* Silver keeps one row per **version** of each natural key (SCD Type 2) with `valid_from`/`valid_to` as YYYYMM
  integers (the grain of the source), `is_current`, `change_type`, `closed_reason`.
* Change detection: `xxhash64` over the tracked columns, null-safe (NULL → `\u0000` token) and order-sensitive;
  compared only between versions of the same key, so 64 bits are enough (no global uniqueness needed).
* One atomic MERGE per month (staged-union pattern) handles new keys, changed keys, absent keys
  (`WHEN NOT MATCHED BY SOURCE`) and **Type 1** columns (contacts) updated in place without new versions.
* Dedup BEFORE the merge: exact duplicates dropped (WARN), conflicting duplicates resolved by a documented ordering,
  losers quarantined (WARN); after dedup the natural key must be unique (BLOCK).
* Months in order (BLOCK `silver.month_order`), from `ctrl.layer_watermark`; re-running the last month rolls it back
  first (delete versions born in M, re-open versions closed by M). The table stores its last applied month in the
  property `lambda.scd2.last_month` because a month without changes leaves no trace in the rows.
* Code lists (CNAE, municipalities...) are SCD1 snapshots.

## Consequences

* "As of month M" is a filter (`valid_from <= M AND (valid_to IS NULL OR valid_to >= M)`), so gold can rebuild any
  month; the gold change log is derived from consecutive versions (attribute-level diff).
* The first loaded month is a baseline: every key is NEW, and the change log skips "inclusions" for it.
* History before the first loaded month cannot be inserted later: backfills start from the oldest month (rebuild).
* Type 1 overwrites are not reverted by a rollback (by definition they keep no history).
* Full-table MERGE each month: cost grows with the history; liquid clustering / Z-order on `_key` are the next lever
  if MERGE time becomes a problem (measure first: `audit.task_run`, Spark UI).

## Amendment — loading many months safely (2026-11-30)

A review before the first multi-month load reproduced three failures (tests in `tests/spark/test_scd2.py`,
`tests/test_commons.py`, `tests/test_rfb_month_guard.py`):

1. **Any month could become the baseline.** With silver empty, the first month to reach it was accepted. If 2026-07
   failed with 2026-08 queued, 2026-08 became the baseline and 2026-07 was refused forever, possibly for only some
   entities.
2. **A retry could get stuck.** A crash between the MERGE and the update of `lambda.scd2.last_month` made the retry's
   rollback refuse the month.
3. **The history could be silently wrong.** A crash between the rollback's DELETE and UPDATE left closed versions
   closed. The retry then inserted the changed keys as `NEW` instead of `CHANGED`, and the gold change log showed them
   as `INCLUSAO`. `silver.current_rows_match_source` still passed, because the number of current rows was right.

Decisions:

* The baseline is explicit: `RFB_START_MONTH` (default **2026-07**, owner decision). The rule lives in
  `pipelines/rfb/month_order.py`; `--allow-gap` never moves the baseline.
* `rfb00_preflight --ref-month M` applies the same rule to the 4 SCD2 entities together (BLOCK
  `preflight.month_order`) before anything is downloaded. If one entity is behind, the next month stops for all.
* The table property `lambda.scd2.pending_month` is committed before the first change of a month and cleared in the
  same commit that updates `lambda.scd2.last_month`. `scd2.prepare_month` undoes the month when it finds any trace of
  it; `apply_month` refuses to run while a month is pending, or on a month already applied. The watermark becomes
  RUNNING before the rollback, not after it.
* The DAG has no default `ref_month`. `refresh_atual=false` skips the `*_atual` tables on intermediate backfill months;
  maintenance uses `none_failed_min_one_success`, so the VACUUM still runs.

Still unmeasured: the second-month MERGE at full scale (run time, spill, disk), and how many new versions come only
from the order of `cnae_fiscal_secundaria` or from `faixa_etaria`. Review both after 2026-08, before loading 2026-09.
The source publishes 2023-05 to 2026-11 (checked 2026-11-30); starting earlier means rebuilding silver.
