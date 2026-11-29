{#-
  Re-key fct_preco_diario.posto_sk after dim_posto was rebuilt (post_hook of the fact).

  Why: dim_posto is a full rebuild whose versions are derived from each CNPJ's WHOLE collection timeline, so new
  data can reshape past versions (a trailing BRANCA stretch gets smoothed when the brand comes back; a GLP-only
  reseller that starts selling fuel switches to fuel-row attributes). posto_sk = md5(cnpj | version start) then
  changes or disappears, while the incremental fact only rebuilds the months the silver reloaded: the untouched
  months kept stale keys (2026-11-22: 473 rows, 2026-11-29: 1,514 rows / 6 CNPJs / 63 months).

  What: over the WHOLE fact (the project covers the full ANP history), find the CNPJs with any row whose key no
  longer exists, does not cover the day, or is NULL; re-resolve only those rows by cnpj + validity range and stamp
  _posto_sk_repaired_at. Measured 2026-11-29 on 31.7 M rows: ~17 s (one hash join on posto_sk + index lookups).
  Rows no version covers stay as they are and fail assert_gold_fato_posto_vigente.
-#}
{% macro anp_repair_fct_posto_sk() %}
with stale as (
    select distinct f.cnpj
    from {{ this }} f
    left join {{ ref('dim_posto') }} d on d.posto_sk = f.posto_sk
    where d.posto_sk is null
       or f.data_coleta <  d.valid_from
       or f.data_coleta >= d.valid_to
)
update {{ this }} f
   set posto_sk = d.posto_sk,
       _posto_sk_repaired_at = now()
  from {{ ref('dim_posto') }} d, stale s
 where f.cnpj = s.cnpj
   and d.cnpj = f.cnpj
   and f.data_coleta >= d.valid_from
   and f.data_coleta <  d.valid_to
   and f.posto_sk is distinct from d.posto_sk
{% endmacro %}
