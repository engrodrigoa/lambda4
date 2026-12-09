"""NF-e agent query catalog (ADR 0015 §2): every query the agent may run, named and parameterized, DuckDB over the
gold (P1: no free text-to-SQL; a value that fails its validator never reaches a query).

The SQL names logical tables (`nfe_gold.item_audit`, `nfe_findings.finding`, `nfe_ref.rule_catalog`, ...). `Gold`
binds them: in production to the metastore's Delta tables (`commons.lake.duckdb_lake`), in tests to the local Delta
folders of the Spark test lake (`Gold.from_locations`). Parameters travel as DuckDB named parameters (`$name`).
"""
from __future__ import annotations

import re
import time
from dataclasses import dataclass, field
from typing import Any

DATABASES = ["nfe_gold", "nfe_findings", "nfe_ref"]
CURRENT = "nfe_findings.finding WHERE superseded_at IS NULL"


class InvalidParam(ValueError):
    pass


def _regex(pattern: str):
    rx = re.compile(pattern)

    def check(v):
        if not isinstance(v, str) or not rx.fullmatch(v):
            raise InvalidParam(f"{v!r} does not match {pattern}")
        return v
    return check


def _int(lo: int, hi: int):
    def check(v):
        if isinstance(v, bool) or not isinstance(v, int) or not lo <= v <= hi:
            raise InvalidParam(f"{v!r} is not an int in [{lo}, {hi}]")
        return v
    return check


def _months(v):
    if not isinstance(v, list) or not v or len(v) > 36:
        raise InvalidParam(f"{v!r} is not a list of 1..36 months")
    return [_int(200001, 209912)(m) for m in v]


V = {
    "batch_id": _regex(r"lote_[A-Za-z0-9]+__[0-9a-f]{12}"),
    "chave": _regex(r"[0-9]{6}[0-9A-Z]{12}[0-9]{26}"),
    "month": _int(200001, 209912),
    "months": _months,
    "limit": _int(1, 200),
    "rule_id": _regex(r"[A-Z][0-9]{2}"),
    "version": _regex(r"[0-9]+\.[0-9]+\.[0-9]+"),
    "seq": _int(0, 10**9),
    "run_id": _regex(r"[A-Za-z0-9_:.+\-]{1,120}"),
}


@dataclass(frozen=True)
class Query:
    name: str
    sql: str
    params: tuple[str, ...] = ()
    doc: str = ""


def _q(name: str, sql: str, *params: str, doc: str = "") -> Query:
    return Query(name, " ".join(sql.split()), params, doc)


# indicator: one query per dimension (the dimension picks the query, it is never interpolated)
_INDICATOR = {
    "cclasstrib": ("nfe_gold.risk_code_month", "cclasstrib, cst_ibscbs", "sum(items) AS items, "
                   "sum(items_with_findings) AS items_with_findings, sum(findings) AS findings, "
                   "sum(gap_findings) AS gap_findings, sum(v_tax) AS v_tax, sum(delta_total) AS delta_total, "
                   "sum(at_stake) AS at_stake"),
    "emit_cnpj": ("nfe_gold.risk_issuer_month", "emit_cnpj, emit_uf", "sum(notes) AS notes, sum(items) AS items, "
                  "sum(items_with_findings) AS items_with_findings, sum(findings) AS findings, "
                  "sum(gap_findings) AS gap_findings, sum(v_tax) AS v_tax, sum(delta_total) AS delta_total, "
                  "sum(at_stake) AS at_stake"),
    "emit_uf": ("nfe_gold.risk_issuer_month", "emit_uf", "count(DISTINCT emit_cnpj) AS issuers, sum(items) AS items, "
                "sum(items_with_findings) AS items_with_findings, sum(findings) AS findings, "
                "sum(gap_findings) AS gap_findings, sum(v_tax) AS v_tax, sum(delta_total) AS delta_total, "
                "sum(at_stake) AS at_stake"),
    "rule_id": ("nfe_gold.risk_rule_month", "rule_id, grade, unit", "sum(findings) AS findings, "
                "sum(gap_findings) AS gap_findings, sum(delta_total) AS delta_total, "
                "sum(lead_findings) AS lead_findings, sum(lead_at_stake) AS at_stake"),
}

QUERIES: dict[str, Query] = {q.name: q for q in [
    _q("gold_state", """
        SELECT g._gold_run_id AS gold_run_id, g.finished_at AS gold_built_at, g.rule_set_version, g.rtc_seq,
               g.max_issue_date, g.months AS last_months,
               (SELECT count(*) FROM nfe_findings.audit_batch a
                 WHERE a.audit_run_id NOT IN (SELECT unnest(audit_run_ids) FROM nfe_gold.gold_build))
                 AS pending_audit_runs
        FROM nfe_gold.gold_build g ORDER BY g.finished_at DESC LIMIT 1""",
       doc="the newest complete gold build and how many audit runs it has not consumed (stale gold)"),
    _q("rule_set", """
        SELECT rule_set_version, rule_set_sha, promoted FROM nfe_ref.rule_set WHERE rule_set_version = $version""",
       "version"),
    _q("rtc_version", "SELECT _rtc_seq AS rtc_seq, _rtc_sha AS rtc_sha FROM nfe_ref.rtc_version WHERE _rtc_seq = $seq",
       "seq"),
    _q("gold_months", "SELECT DISTINCT _issue_month AS month FROM nfe_gold.risk_issuer_month ORDER BY 1"),
    _q("batches", """
        SELECT _batch_id AS batch_id, issue_months, notes, items, findings, at_stake, conferido, last_audited_at
        FROM nfe_gold.audit_batch_index ORDER BY _batch_id"""),
    _q("batch_index", "SELECT * FROM nfe_gold.audit_batch_index WHERE _batch_id = $batch_id", "batch_id"),
    _q("batch_summary", """
        SELECT count(*) AS items, count(*) FILTER (WHERE cancelled) AS items_cancelled,
               count(*) FILTER (WHERE findings > 0) AS items_with_findings,
               coalesce(sum(findings), 0) AS item_findings, coalesce(sum(findings_critical), 0) AS critical,
               coalesce(sum(findings_major), 0) AS major, coalesce(sum(findings_minor), 0) AS minor,
               coalesce(sum(gap_findings), 0) AS item_gaps,
               coalesce(sum(v_tax) FILTER (WHERE NOT cancelled), 0) AS v_tax,
               coalesce(sum(delta_cbs) FILTER (WHERE NOT cancelled), 0) AS delta_cbs,
               coalesce(sum(delta_ibs_uf) FILTER (WHERE NOT cancelled), 0) AS delta_ibs_uf,
               coalesce(sum(delta_ibs_mun) FILTER (WHERE NOT cancelled), 0) AS delta_ibs_mun,
               coalesce(sum(delta_total) FILTER (WHERE NOT cancelled), 0) AS delta_total,
               coalesce(sum(at_stake), 0) AS at_stake, min(dt_emissao) AS first_issue, max(dt_emissao) AS last_issue,
               bool_or(coalesce(delta_informational, false)) AS delta_informational
        FROM nfe_gold.item_audit WHERE _batch_id = $batch_id""", "batch_id"),
    _q("batch_notes", """
        SELECT count(*) AS notes, count(*) FILTER (WHERE cancelled) AS notes_cancelled,
               count(*) FILTER (WHERE findings > 0) AS notes_with_findings,
               coalesce(sum(note_findings), 0) AS note_findings,
               count(DISTINCT emit_cnpj) AS issuers
        FROM nfe_gold.note_audit WHERE _batch_id = $batch_id""", "batch_id"),
    _q("batch_rules", f"""
        WITH f AS (SELECT * FROM {CURRENT} AND _batch_id = $batch_id),
             lead AS (SELECT lead_rule AS rule_id, count(*) AS lead_findings, sum(at_stake) AS at_stake
                      FROM nfe_gold.item_audit WHERE _batch_id = $batch_id AND lead_rule IS NOT NULL
                      GROUP BY 1)
        SELECT f.rule_id, any_value(f.grade) AS grade, any_value(f.family) AS family,
               any_value(c.title_pt) AS title, any_value(c.interpretation) AS interpretation,
               any_value(c.grounds) AS grounds,
               CASE WHEN bool_or(f.n_item IS NULL) THEN 'note' ELSE 'item' END AS unit,
               count(*) AS findings, count(*) FILTER (WHERE f.authorizer_gap) AS gap_findings,
               sum(f.delta_total) AS own_delta, any_value(l.lead_findings) AS lead_findings,
               coalesce(any_value(l.at_stake), 0) AS at_stake
        FROM f LEFT JOIN nfe_ref.rule_catalog c
               ON c.rule_id = f.rule_id AND c.rule_set_version = f.rule_set_version
             LEFT JOIN lead l ON l.rule_id = f.rule_id
        GROUP BY f.rule_id ORDER BY at_stake DESC, findings DESC, f.rule_id""", "batch_id"),
    _q("batch_top_items", """
        SELECT chave_acesso, n_item, dt_emissao, emit_cnpj, cclasstrib, ncm, cfop, worst_grade, rules, lead_rule,
               v_tax, delta_total, at_stake, cancelled, gap_findings
        FROM nfe_gold.item_audit WHERE _batch_id = $batch_id AND findings > 0
        ORDER BY at_stake DESC, abs(coalesce(delta_total, 0)) DESC, chave_acesso, n_item LIMIT $limit""",
       "batch_id", "limit"),
    _q("batch_issuers", """
        SELECT emit_cnpj, emit_uf, count(*) AS items, count(*) FILTER (WHERE findings > 0) AS items_with_findings,
               sum(findings) AS findings, sum(at_stake) AS at_stake, sum(delta_total) AS delta_total
        FROM nfe_gold.item_audit WHERE _batch_id = $batch_id AND NOT cancelled
        GROUP BY 1, 2 HAVING sum(findings) > 0
        ORDER BY at_stake DESC, findings DESC, emit_cnpj LIMIT $limit""", "batch_id", "limit"),
    _q("run_coverage", """
        SELECT rule_id, unit, sum(in_scope) AS in_scope, sum(evaluated) AS evaluated, sum(failed) AS failed,
               sum(not_judged) AS not_judged
        FROM nfe_findings.rule_coverage WHERE audit_run_id = $run_id GROUP BY 1, 2 ORDER BY 1""", "run_id"),
    _q("run_not_judged", """
        SELECT rule_id, r.key AS reason, sum(r.value) AS items
        FROM (SELECT rule_id, unnest(map_entries(not_judged_reasons)) AS r
              FROM nfe_findings.rule_coverage WHERE audit_run_id = $run_id)
        GROUP BY 1, 2 ORDER BY 1, 3 DESC""", "run_id"),
    _q("batch_codes", f"""
        SELECT DISTINCT cclasstrib FROM {CURRENT} AND _batch_id = $batch_id AND cclasstrib IS NOT NULL
        ORDER BY 1""", "batch_id"),
    _q("note_header", "SELECT * FROM nfe_gold.note_audit WHERE chave_acesso = $chave", "chave"),
    _q("note_items", """
        SELECT n_item, cfop, ncm, cclasstrib, cst_ibscbs, vprod, vbc_ibscbs, v_cbs, v_ibs_uf, v_ibs_mun, v_tax,
               findings, worst_grade, rules, lead_rule, delta_total, at_stake
        FROM nfe_gold.item_audit WHERE chave_acesso = $chave ORDER BY n_item""", "chave"),
    _q("note_findings", """
        SELECT f.finding_id, f.n_item, f.rule_id, f.grade, f.family, c.title_pt AS title, c.interpretation,
               c.grounds, f.authorizer_gap, f.nt_rule, f.cclasstrib, f.ncm, f.cfop,
               map_entries(f.declared) AS declared, map_entries(f.expected) AS expected,
               f.delta_cbs, f.delta_ibs_uf, f.delta_ibs_mun, f.delta_total, f.delta_informational
        FROM nfe_findings.finding f
        LEFT JOIN nfe_ref.rule_catalog c ON c.rule_id = f.rule_id AND c.rule_set_version = f.rule_set_version
        WHERE f.superseded_at IS NULL AND f.chave_acesso = $chave
        ORDER BY f.n_item NULLS FIRST, f.rule_id""", "chave"),
    _q("month_batches", """
        SELECT _batch_id AS batch_id FROM nfe_gold.audit_batch_index WHERE list_contains(issue_months, $month)
        ORDER BY _batch_id""", "month"),
    _q("months_batches", """
        SELECT _batch_id AS batch_id, conferido, not_conferido FROM nfe_gold.audit_batch_index
        WHERE len(list_intersect(issue_months, $months)) > 0 ORDER BY _batch_id""", "months"),
    *[_q(f"indicator_{dim}", f"""
        SELECT {keys}, {measures} FROM {table} WHERE list_contains($months, _issue_month)
        GROUP BY {keys} ORDER BY at_stake DESC, findings DESC, {keys} LIMIT $limit""", "months", "limit")
      for dim, (table, keys, measures) in _INDICATOR.items()],
    *[_q(f"indicator_total_{dim}", f"""
        SELECT {measures} FROM {table} WHERE list_contains($months, _issue_month)""", "months")
      for dim, (table, _keys, measures) in _INDICATOR.items()],
    # golden-set slots (ADR 0015 §8): deterministic picks from the gold
    _q("slot_batch_most_findings", """
        SELECT _batch_id AS value FROM nfe_gold.audit_batch_index ORDER BY findings DESC, _batch_id LIMIT 1"""),
    _q("slot_batch_latest", """
        SELECT _batch_id AS value FROM nfe_gold.audit_batch_index ORDER BY _batch_id DESC LIMIT 1"""),
    _q("slot_note_with", f"""
        SELECT chave_acesso AS value FROM {CURRENT} AND rule_id = $rule_id ORDER BY chave_acesso LIMIT 1""",
       "rule_id"),
    _q("slot_note_clean", """
        SELECT chave_acesso AS value FROM nfe_gold.note_audit WHERE findings = 0 AND NOT cancelled
        ORDER BY chave_acesso LIMIT 1"""),
    _q("slot_month_single_batch", """
        SELECT m AS value FROM (SELECT unnest(issue_months) AS m, _batch_id FROM nfe_gold.audit_batch_index)
        GROUP BY m HAVING count(DISTINCT _batch_id) = 1 ORDER BY m DESC LIMIT 1"""),
    _q("slot_month_most_at_stake", """
        SELECT _issue_month AS value FROM nfe_gold.risk_issuer_month GROUP BY 1 ORDER BY sum(at_stake) DESC, 1
        LIMIT 1"""),
]}


def _plain(v: Any) -> Any:
    """DuckDB values -> JSON-friendly Python: Decimal stays Decimal (canonicalized by the fact pack), map entries
    (list of {key, value}) become dicts, dates stay dates."""
    if isinstance(v, list):
        if v and all(isinstance(x, dict) and set(x) == {"key", "value"} for x in v):
            return {x["key"]: _plain(x["value"]) for x in v}
        if v and all(isinstance(x, tuple) and len(x) == 2 for x in v):           # a MAP column through Arrow
            return {k: _plain(x) for k, x in v}
        return [_plain(x) for x in v]
    if isinstance(v, dict):
        return {k: _plain(x) for k, x in v.items()}
    return v


@dataclass
class QueryRun:
    name: str
    params: dict
    rows: int
    ms: int


@dataclass
class Gold:
    """A DuckDB connection whose logical tables point at the gold, plus the log of the queries run on it."""

    con: Any
    log: list[QueryRun] = field(default_factory=list)

    @classmethod
    def from_lake(cls, **kw) -> Gold:
        from pipelines.commons.lake import duckdb_lake

        return cls(duckdb_lake(DATABASES, **kw))

    @classmethod
    def from_locations(cls, locations: dict[str, str]) -> Gold:
        """`{"nfe_gold.item_audit": "/tmp/.../item_audit", ...}` -> views over delta_scan (tests)."""
        import duckdb

        con = duckdb.connect()
        con.execute("INSTALL delta; LOAD delta;")
        for name, loc in locations.items():
            db, table = name.split(".", 1)
            con.execute(f'CREATE SCHEMA IF NOT EXISTS "{db}"')
            con.execute(f"CREATE OR REPLACE VIEW \"{db}\".\"{table}\" AS SELECT * FROM delta_scan('{loc}')")
        return cls(con)

    def run(self, name: str, **params) -> list[dict[str, Any]]:
        q = QUERIES[name]
        if set(params) != set(q.params):
            raise InvalidParam(f"{name} takes {sorted(q.params)}, got {sorted(params)}")
        bound = {k: V[k](v) for k, v in params.items()}
        t0 = time.perf_counter()
        cur = self.con.execute(q.sql, bound) if bound else self.con.execute(q.sql)
        # through Arrow: DuckDB's own fetch needs pytz for timestamptz, Arrow gives zoneinfo datetimes
        rows = [{c: _plain(v) for c, v in r.items()} for r in cur.to_arrow_table().to_pylist()]
        self.log.append(QueryRun(name, {k: (v if not isinstance(v, list) else list(v)) for k, v in bound.items()},
                                 len(rows), round((time.perf_counter() - t0) * 1000)))
        return rows

    def one(self, name: str, **params) -> dict[str, Any] | None:
        rows = self.run(name, **params)
        return rows[0] if rows else None


