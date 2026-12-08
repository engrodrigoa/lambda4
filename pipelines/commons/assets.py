"""Airflow assets shared by the DAGs (imported inside the Airflow virtualenv, never by pipeline code).

One definition per asset: a producer and a consumer that each declared their own `Asset(...)` would silently stop
triggering the day one side is renamed. The `name` is what the Airflow UI shows; the `uri` is the identity.
"""
from __future__ import annotations

from airflow.sdk import Asset

# ANP, one DAG per layer: anp_bronze (task bronze) -> anp_silver
ANP_BRONZE = Asset(name="anp_bronze.precos_raw", uri="lambda://anp/bronze/precos_raw")

# anp_silver (silver + anp_dq built and tested) -> anp_gold
ANP_SILVER = Asset(name="anp_silver.anp__precos_coleta", uri="lambda://anp/silver/anp__precos_coleta")

# anp_gold (dimensional model + serving marts built and tested) -> consumers (Streamlit reads anp_gold)
ANP_GOLD = Asset(name="anp_gold", uri="lambda://anp/gold")

# lc214_rag (build_chunks): new chunks of the LC 214 in silver (only on SUCCESS: a skipped step emits nothing)
LC214_SILVER = Asset(name="silver.lc214", uri="lambda://lc214/silver/chunks")

# lc214_rag (load_postgres): the provisions served in Postgres changed -> rtc_ref re-links the cClassTrib legal
# references to the new provisions (ADR 0007, the RTC bridge)
LC214_SERVING = Asset(name="ai.lc214_dispositivo", uri="lambda://lc214/serving/dispositivos")

# nfe_ingest (reconcile): delivery batches reconciled custody = bronze = silver + quarantine + resends -> nfe_audit
# (milestone 3, design 0003 §2). Only on SUCCESS: a run with nothing new skips reconcile and emits nothing.
NFE_SILVER = Asset(name="nfe_silver.nota", uri="lambda://nfe/silver/nota")
# emitted by nfe_audit's findings gate when the rule set that judged the current findings is promoted (ADR 0013 §6)
NFE_FINDINGS = Asset(name="nfe_findings.finding", uri="lambda://nfe/findings/finding")
# emitted by nfe_audit's gold step after the marts, the audit-batch index and the serving copy were rebuilt and
# reconciled (milestone 4): the agent (milestone 5) refuses a fact pack from a gold older than the last NFE_FINDINGS
NFE_GOLD = Asset(name="nfe_gold.audit_batch_index", uri="lambda://nfe/gold/audit_batch_index")

# rtc_ref (load_reference): a new RTC table version reached ref_rtc (a new release, a new contract or --force). Only on
# SUCCESS: an unchanged source makes the load exit 99 (skipped), which emits nothing -> nfe_audit syncs the Delta
# mirror and re-audits the items whose codes changed (design 0003 §2, ADR 0013 §4).
RTC_REF = Asset(name="ref_rtc", uri="lambda://rtc/reference/ref_rtc")
