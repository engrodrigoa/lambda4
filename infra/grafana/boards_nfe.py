"""NF-e dashboards (project 4, design 0003 §3.3). "NF-e · Saúde da carga": custody and bronze (milestone 1), silver,
quarantine and the ground-truth gate (milestone 2).

The delivery-batch state lives in Delta (ctrl.delivery_batch, ADR 0012 §4), which Grafana cannot read; every state
change is also a structured log event (batch_claimed / batch_custody / batch_bronze / batch_silver / batch_reconciled /
batch_rejected / batch_redelivered) in audit.log_event, so the batch panels read those. Quarantine counts come from
audit.quarantine_summary (rows per file x reason, with batch_id), the gate from audit.dq_event + its log event.
Imported by build_dashboards.py (same helpers, same validator).
"""
from __future__ import annotations

from build_dashboards import (
    PG,
    RUN_VAR,
    TRACE_VAR,
    Board,
    barchart,
    logs,
    orange_if_positive,
    prom,
    red_if_positive,
    sql,
    stat,
    status_mappings,
    table,
    timeseries,
    traces,
)

TAGS = ["lambda4", "nfe", "auditor"]
NFE_RUN_VAR = {**RUN_VAR, "query": "SELECT run_id FROM audit.pipeline_run WHERE pipeline = 'nfe' "
                                   "ORDER BY started_at DESC LIMIT 100"}
NFE_RUN_VAR["definition"] = NFE_RUN_VAR["query"]
BATCH_EVENTS = "('batch_claimed', 'batch_custody', 'batch_bronze', 'batch_silver', 'batch_reconciled', " \
               "'batch_rejected', 'batch_redelivered')"


def runs_annotation() -> dict:
    return {"name": "NF-e runs", "enable": True, "iconColor": "#B877D9", "datasource": PG,
            "target": sql("""SELECT started_at AS time, coalesce(finished_at, now()) AS timeend,
                             'nfe ' || status AS text, status AS tags
                             FROM audit.pipeline_run WHERE pipeline = 'nfe' AND $__timeFilter(started_at)""")}


def nfe_load_board() -> dict:
    b = Board("lambda4-nfe-load", "NF-e · Saúde da carga",
              "NF-e ingest (nfe_ingest): delivery batches from the inbox to custody (sha256 per file), Delta bronze "
              "and silver (notes, items, events) with quarantine; the ground-truth gate of the silver "
              "(milestones 1 and 2 of design 0003).",
              TAGS, time_from="now-7d")
    b.vars.extend([NFE_RUN_VAR, TRACE_VAR])
    b.annotations.append(runs_annotation())
    R = "'$run_id'"

    b.row("1 · Run $run_id")
    b.add(stat("Status", sql(f"SELECT status FROM audit.pipeline_run WHERE run_id = {R}"), mappings=status_mappings(),
               color_mode="background", text_mode="value"), 3, 4)
    b.add(stat("Duration", sql(f"SELECT extract(epoch FROM coalesce(finished_at, now()) - started_at) "
                               f"FROM audit.pipeline_run WHERE run_id = {R}"), unit="s"), 3, 4)
    b.add(stat("Tasks failed", sql(f"SELECT count(*) FROM (SELECT DISTINCT ON (task_id) status FROM audit.task_run "
                                   f"WHERE run_id = {R} ORDER BY task_id, attempt DESC) t WHERE status = 'FAILED'"),
               thresholds=red_if_positive(), color_mode="background"), 3, 4)
    b.add(stat("Batches claimed", sql(f"SELECT coalesce(sum((metrics->>'batches_claimed')::int), 0) "
                                      f"FROM audit.task_run WHERE run_id = {R} AND task_id = 'nfe01_claim'")), 3, 4)
    b.add(stat("Files checked (custody)", sql(f"SELECT coalesce(sum(files_total), 0) FROM audit.task_run "
                                              f"WHERE run_id = {R} AND task_id = 'nfe01_claim'")), 3, 4)
    b.add(stat("Rows (bronze / silver notes+events)",
               sql(f"""SELECT coalesce(sum(rows_out) FILTER (WHERE task_id = 'nfe02_bronze'), 0) AS bronze,
                       coalesce(sum(rows_out) FILTER (WHERE task_id = 'nfe03_silver'), 0) AS silver
                       FROM audit.task_run WHERE run_id = {R}""")), 3, 4)
    b.add(stat("Incomplete / rejected / resent",
               sql(f"""SELECT coalesce(sum((metrics->>'batches_incomplete')::int), 0) AS incomplete,
                       coalesce(sum((metrics->>'batches_rejected')::int), 0) AS rejected,
                       coalesce(sum((metrics->>'batches_redelivered')::int), 0) AS resent
                       FROM audit.task_run WHERE run_id = {R} AND task_id = 'nfe01_claim'"""),
               thresholds=orange_if_positive(), color_mode="background"), 3, 4)
    b.add(stat("DQ BLOCK / WARN fails",
               sql(f"SELECT count(*) FILTER (WHERE severity = 'BLOCK') AS block, "
                   f"count(*) FILTER (WHERE severity = 'WARN') AS warn FROM audit.dq_event "
                   f"WHERE run_id = {R} AND status = 'FAIL'"), thresholds=orange_if_positive(),
               color_mode="background"), 3, 4)
    b.add(table("Tasks of the run", sql(
        f"""SELECT task_id, attempt, status, started_at, round(duration_s) AS duration_s, files_total, rows_out,
            bytes_in, warn_count, block_count, airflow_task_id, error_class, left(error_message, 200) AS error
            FROM audit.task_run WHERE run_id = {R} ORDER BY started_at"""),
        status_cols=("status",), units={"duration_s": "s", "bytes_in": "bytes", "started_at": "dateTimeAsIso"}),
        16, 8)
    b.add(barchart("Task duration in this run", sql(
        f"""SELECT task_id || CASE WHEN attempt > 1 THEN ' #' || attempt ELSE '' END AS task,
            round(coalesce(duration_s, extract(epoch FROM now() - started_at))) AS seconds
            FROM audit.task_run WHERE run_id = {R} ORDER BY started_at"""), unit="s", x_field="task"), 8, 8)
    b.add(table("Checks of the run", sql(f"""SELECT created_at, task_id, check_name, severity, status, observed,
        threshold, left(message, 300) AS message FROM audit.dq_event WHERE run_id = {R}
        ORDER BY (status = 'FAIL') DESC, created_at"""),
        status_cols=("status", "severity"), units={"created_at": "dateTimeAsIso"}), 16, 9)
    b.add(table("Preflight health checks", sql(f"""SELECT component, status, latency_ms, detail::text AS detail
        FROM audit.health_check WHERE run_id = {R} ORDER BY component"""), status_cols=("status",),
        units={"latency_ms": "ms"}), 8, 9)

    b.row("2 · Delivery batches (state changes from the batch_* events)")
    b.add(table("Last state of each batch", sql(f"""SELECT DISTINCT ON (fields->>'batch_id')
        fields->>'batch_id' AS batch, event AS last_event, ts, coalesce(fields->>'status', '') AS status,
        fields->>'files_declared' AS declared,
        fields->>'files_found' AS found, coalesce(fields->>'rows', fields->>'rows_table') AS bronze_rows,
        left(message, 200) AS message
        FROM audit.log_event WHERE pipeline = 'nfe' AND event IN {BATCH_EVENTS} AND $__timeFilter(ts)
        ORDER BY fields->>'batch_id', ts DESC"""), units={"ts": "dateTimeAsIso"}), 24, 8)
    b.add(timeseries("Files per claim run", [sql(
        """SELECT started_at AS time, files_total AS files FROM audit.task_run
           WHERE pipeline = 'nfe' AND task_id = 'nfe01_claim' AND status = 'SUCCESS' AND $__timeFilter(started_at)
           ORDER BY 1""", fmt="time_series")]), 12, 7)
    b.add(timeseries("Seconds per task", [sql(
        """SELECT started_at AS time, task_id AS metric, duration_s AS value FROM audit.task_run
           WHERE pipeline = 'nfe' AND $__timeFilter(started_at) ORDER BY 1""", fmt="time_series")], unit="s"), 12, 7)

    b.row("3 · Silver, quarantine and the ground-truth gate")
    b.add(table("Silver per batch (bronze = nota + evento + quarantine + resend)", sql(
        """SELECT DISTINCT ON (fields->>'batch_id') fields->>'batch_id' AS batch, ts,
           (fields->>'rows_bronze')::int AS bronze, (fields->>'notes')::int AS notas,
           (fields->>'items')::int AS itens, (fields->>'events')::int AS eventos,
           (fields->>'quarantined')::int AS quarentena, (fields->>'resends')::int AS reenvios,
           (fields->>'resends_cross_batch')::int AS reenvios_outro_lote, (fields->>'seconds')::numeric AS seconds
           FROM audit.log_event WHERE pipeline = 'nfe' AND event = 'batch_silver' AND $__timeFilter(ts)
           ORDER BY fields->>'batch_id', ts DESC"""), units={"ts": "dateTimeAsIso", "seconds": "s"}), 24, 7)
    b.add(barchart("Quarantined files by reason", sql(
        """SELECT reason, sum(rows) AS files FROM (
             SELECT DISTINCT ON (batch_id, entity, file_name, reason) batch_id, reason, rows
             FROM audit.quarantine_summary WHERE pipeline = 'nfe' AND $__timeFilter(created_at)
             ORDER BY batch_id, entity, file_name, reason, created_at DESC) q
           GROUP BY reason ORDER BY files DESC"""), x_field="reason",
        desc="latest load of each batch only (a rerun replaces its quarantine); stage:reason, see silver_model.py"),
        12, 8)
    b.add(table("Quarantine sample (latest)", sql(
        """SELECT created_at, batch_id, entity, file_name, reason, left(sample, 300) AS sample
           FROM audit.quarantine_summary WHERE pipeline = 'nfe' AND $__timeFilter(created_at)
           ORDER BY created_at DESC LIMIT 200"""), units={"created_at": "dateTimeAsIso"}), 12, 8)
    b.add(table("Ground-truth gate (silver x truth, by hand: pipelines.nfe.gates.silver_truth)", sql(
        """SELECT e.created_at, e.status, e.observed AS caught, e.threshold AS planted,
           l.fields->>'batch_id' AS batch, l.fields->'planted' AS planted_by_anomaly,
           jsonb_array_length(coalesce(l.fields->'false_positives', '[]'::jsonb)) AS false_positives,
           jsonb_array_length(coalesce(l.fields->'misses', '[]'::jsonb)) AS misses
           FROM audit.dq_event e
           LEFT JOIN audit.log_event l ON l.run_id = e.run_id AND l.event = 'gate_silver_truth'
           WHERE e.pipeline = 'nfe' AND e.check_name = 'nfe.gate_silver_truth' AND $__timeFilter(e.created_at)
           ORDER BY e.created_at DESC LIMIT 50"""), status_cols=("status",), units={"created_at": "dateTimeAsIso"}),
        24, 7)

    b.row("4 · Storage budget (design 0002 D2: 20 GB)")
    b.add(timeseries("Project storage vs budget", [
        prom('lambda_nfe_storage_bytes{job="lambda_pipeline"}', "{{area}}"),
        prom('lambda_nfe_storage_budget_bytes{job="lambda_pipeline"} * 0.8', "WARN at 80 %", ref="B")],
        unit="bytes", desc="landing = XML custody on the landing disk; delta = current version of the nfe_* "
        "tables (files kept by VACUUM for 168 h are not counted)"), 12, 8)
    b.add(table("Delta tables of the project", sql(
        """SELECT DISTINCT ON (table_name) table_name, captured_at, delta_version, rows_total, num_files, size_bytes
           FROM audit.delta_table_stats WHERE pipeline = 'nfe' ORDER BY table_name, captured_at DESC"""),
        units={"size_bytes": "bytes", "captured_at": "dateTimeAsIso"}), 12, 8)

    b.row("5 · Trace and logs")
    b.add(traces("Trace of the run (audit SQL, works without Tempo)", sql(f"""SELECT "traceID", "spanID",
                 "parentSpanID", "operationName", "serviceName", "startTime", duration FROM audit.v_trace_spans
                 WHERE run_id = {R} ORDER BY "startTime" """)), 24, 8)
    b.add(logs("Warnings and errors (Loki)",
               '{job="lambda-pipelines", pipeline="nfe", level=~"WARNING|ERROR|CRITICAL"}'), 24, 8)
    return b.json()
