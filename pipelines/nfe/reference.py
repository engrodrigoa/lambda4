"""NF-e reference in Delta (milestone 3): the RTC mirror, the rate seed and the rule set (ADR 0012 §3, ADR 0014).

**RTC mirror.** Each `ref_rtc.<table>` the rule catalog reads becomes `nfe_ref.rtc_<table>`, SCD2 by table version
(ADR 0012 §3). The row's validity in law stays in its own columns (`*_inicio_vigencia`, `*_fim_vigencia`); the table
version is the SCD2 axis:

    _valid_from_seq   the `_rtc_seq` that first held this content of the key
    _valid_to_seq     the `_rtc_seq` that replaced or removed it (exclusive); NULL = current
    _rtc_sha          the RTC source sha of the version that wrote the row
    _row_hash         sha256 (16 hex) of the row's non-null data columns, the change detector
    _change           NEW | CHANGED          _closed_reason   CHANGED | ABSENT (NULL while current)

`_rtc_seq` is `ctrl.rtc_carga.carga_id` of the load whose content `ref_rtc` holds: monotonic in load order, with gaps
when several loads happen between two syncs (only the last one is mirrored). Read as of a version:
`_valid_from_seq <= s AND (_valid_to_seq IS NULL OR _valid_to_seq > s)`. A re-audit after a new version reads the rows
with `_valid_from_seq = s` or `_valid_to_seq = s` (ADR 0013 §4).

The key of every table is the source's own id column: the calculator's Flyway scripts update rows by id, so the id is
the identity of a row across releases. The tables are small (largest ~1.4 k rows), so the SCD2 is computed in Python
and the table is rewritten in one Delta commit (`apply_snapshot`); `pipelines/commons/scd2.py` is built for months
and millions of rows (ADR 0012 §3 left this gap to milestone 3).

**Rate seed** (`nfe_ref.rate_seed`, ADR 0014 §6) is a view over the mirrored `ALIQUOTA_REFERENCIA` and `TRIBUTO`, with
the provision of each rate from the catalog's `rate_provisions`. It cannot drift from the RTC.

**Rule set.** `catalog.yml` and its seeds (`cfop_cst.yml`) are one content-addressed unit: `rule_set_sha` is the
sha256 of their parsed content (comments do not count). `rule_set.lock.json` pins the sha of every
`rule_set_version`; a test fails when the content changes and the version does not, and the sync BLOCKs
(`nfe.rule_set_unbumped`) when the lake already holds that version with another content.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

REF_DATABASE = "nfe_ref"
RULES_DIR = Path(__file__).with_name("rules")
CATALOG_FILE = RULES_DIR / "catalog.yml"
LOCK_FILE = RULES_DIR / "rule_set.lock.json"

# ref_rtc table -> key column. Exactly the tables the catalog reads (test: every nfe_ref.rtc_* in `reads` is here).
RTC_TABLES: dict[str, str] = {
    "classificacao_tributaria": "cltr_id",
    "situacao_tributaria": "sitr_id",
    "tipo_dfe": "tpdf_id",
    "tipo_dfe_classificacao": "tdcl_id",
    "ncm_aplicavel": "ncma_id",
    "excecao_ncm_aplicavel": "encm_id",
    "anexo": "anxo_id",
    "percentual_reducao": "pere_id",
    "tratamento_classificacao": "trcl_id",
    "tratamento_tributario": "trtr_id",
    "tributo": "tbto_id",
    "aliquota_referencia": "alre_id",
    # milestone 3c: CST -> tax. Classification rows of the Imposto Seletivo share codes with IBS/CBS (000001 is both),
    # told apart only by the taxes their CST is bound to; the engine judges IBS/CBS rows only.
    "tributo_situacao_tributaria": "trst_id",
}
VERSION_TABLE = f"{REF_DATABASE}.rtc_version"
RATE_SEED_VIEW = f"{REF_DATABASE}.rate_seed"
RULE_SET_TABLE = f"{REF_DATABASE}.rule_set"
RULE_CATALOG_TABLE = f"{REF_DATABASE}.rule_catalog"
CFOP_SEED_TABLE = f"{REF_DATABASE}.cfop_cst_seed"
OTHER_TABLES = (VERSION_TABLE, RATE_SEED_VIEW, RULE_SET_TABLE, RULE_CATALOG_TABLE, CFOP_SEED_TABLE)

META_COLUMNS = [("_valid_from_seq", "bigint"), ("_valid_to_seq", "bigint"), ("_rtc_sha", "string"),
                ("_row_hash", "string"), ("_change", "string"), ("_closed_reason", "string"),
                ("_run_id", "string"), ("_synced_at", "timestamp")]
TAX_OF_SIGLA = {"CBS": "cbs", "IBSUF": "ibs_uf", "IBSMun": "ibs_mun", "IS": "is"}

# Postgres type (information_schema.data_type) -> Spark SQL type of the mirror. Anything else is refused: a new type
# in a release needs a decision, not a silent string.
PG_TO_SPARK = {"bigint": "bigint", "integer": "int", "smallint": "int", "double precision": "double",
               "real": "double", "text": "string", "character varying": "string", "boolean": "boolean"}


def delta_table(rtc_table: str) -> str:
    return f"{REF_DATABASE}.rtc_{rtc_table}"


def known_tables() -> set[str]:
    return {delta_table(t) for t in RTC_TABLES} | set(OTHER_TABLES)


# ------------------------------------------------------------------------------------------------- SCD2 by version
class ReferenceModelError(ValueError):
    """The reference snapshot breaks the model (duplicate key, unknown type, version going back): BLOCK."""


def row_hash(row: dict[str, Any], data_cols: list[str]) -> str:
    """Change detector over the data columns. NULLs are left out, so a column added by a release (NULL on the old
    rows' content) does not turn every row into a change."""
    content = {c: row[c] for c in data_cols if row.get(c) is not None}
    blob = json.dumps(content, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:16]


def table_digest(rows: list[dict[str, Any]], key: str, data_cols: list[str]) -> str:
    """Content of one table version: sha256 over the sorted (key, row hash) pairs. Parity compares this digest of the
    Postgres snapshot with the digest of the Delta current rows read back."""
    pairs = sorted((str(r[key]), row_hash(r, data_cols)) for r in rows)
    return hashlib.sha256(json.dumps(pairs, separators=(",", ":")).encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class ApplyResult:
    rows: list[dict[str, Any]]          # the whole table after the version: history + current
    new: int
    changed: int
    closed_absent: int
    unchanged: int

    @property
    def touched(self) -> int:
        return self.new + self.changed + self.closed_absent


def apply_snapshot(history: list[dict[str, Any]], snapshot: list[dict[str, Any]], *, key: str, data_cols: list[str],
                   seq: int, sha: str, run_id: str, now: dt.datetime) -> ApplyResult:
    """One table version applied to the SCD2 history (pure). `history` rows carry the META_COLUMNS; `snapshot` rows
    only the data columns. Rows already closed are kept as they are."""
    seen: set[Any] = set()
    for r in snapshot:
        if r[key] is None or r[key] in seen:
            raise ReferenceModelError(f"key {key}={r[key]!r} is NULL or repeated in the snapshot")
        seen.add(r[key])
    last = max((r["_valid_from_seq"] for r in history), default=None)
    if last is not None and seq <= last:
        raise ReferenceModelError(f"version {seq} is not after the last mirrored version {last}")
    current = {r[key]: r for r in history if r["_valid_to_seq"] is None}
    out = [dict(r) for r in history if r["_valid_to_seq"] is not None]
    meta = {"_rtc_sha": sha, "_run_id": run_id, "_synced_at": now, "_valid_to_seq": None, "_closed_reason": None}
    new = changed = unchanged = 0
    for r in snapshot:
        h = row_hash(r, data_cols)
        cur = current.pop(r[key], None)
        if cur is None:
            out.append({**r, **meta, "_valid_from_seq": seq, "_row_hash": h, "_change": "NEW"})
            new += 1
        elif cur["_row_hash"] != h:
            out.append({**cur, "_valid_to_seq": seq, "_closed_reason": "CHANGED"})
            out.append({**r, **meta, "_valid_from_seq": seq, "_row_hash": h, "_change": "CHANGED"})
            changed += 1
        else:
            out.append(dict(cur))
            unchanged += 1
    for cur in current.values():                               # keys the new version no longer has
        out.append({**cur, "_valid_to_seq": seq, "_closed_reason": "ABSENT"})
    return ApplyResult(out, new, changed, len(current), unchanged)


def spark_schema_ddl(columns: list[tuple[str, str]]) -> str:
    """'col type, ...' for the data columns (Postgres types) followed by the SCD2 columns."""
    parts = []
    for name, pg_type in columns:
        if pg_type not in PG_TO_SPARK:
            raise ReferenceModelError(f"column {name}: Postgres type {pg_type!r} has no mapping in PG_TO_SPARK")
        parts.append(f"`{name}` {PG_TO_SPARK[pg_type]}")
    return ", ".join(parts + [f"`{n}` {t}" for n, t in META_COLUMNS])


# ------------------------------------------------------------------------------------------------- rule set
def load_yaml(path: Path) -> Any:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def load_rule_set(catalog_file: Path = CATALOG_FILE) -> dict[str, Any]:
    """catalog.yml + the seeds it names, parsed. `seeds` paths are relative to the repository root."""
    catalog = load_yaml(catalog_file)
    root = catalog_file.resolve().parents[3]
    seeds = {name: load_yaml(root / rel) for name, rel in (catalog.get("seeds") or {}).items()}
    return {"catalog": catalog, "seeds": seeds}


def _canonical(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {str(k): _canonical(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_canonical(v) for v in obj]
    if isinstance(obj, dt.date | dt.datetime):
        return obj.isoformat()
    return obj


def rule_set_sha(rule_set: dict[str, Any]) -> str:
    blob = json.dumps(_canonical(rule_set), sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def read_lock(path: Path = LOCK_FILE) -> dict[str, str]:
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def catalog_rows(rule_set: dict[str, Any], sha: str, run_id: str, now: dt.datetime) -> list[dict[str, Any]]:
    """One row per rule of the set, for `nfe_ref.rule_catalog` (the engine joins findings to it)."""
    cat = rule_set["catalog"]
    out = []
    for r in cat["rules"]:
        out.append({
            "rule_set_version": cat["rule_set_version"], "rule_id": r["id"], "rule_version": int(r["version"]),
            "family": r["family"], "level": r["level"], "grade": r["grade"], "has_delta": bool(r["delta"]),
            "delta_rule": r.get("delta_rule"), "interpretation": r["interpretation"], "title": r["title"],
            "title_pt": r["title_pt"], "check_text": " ".join(str(r["check"]).split()),
            "reads": list(r["reads"]), "requires": list(r["requires"]), "grounds": [str(g) for g in r["grounds"]],
            "nt_refs_json": json.dumps(_canonical(r["nt_refs"]), ensure_ascii=False, sort_keys=True),
            "anomaly_label": r["anomaly"]["label"],
            "rule_json": json.dumps(_canonical(r), ensure_ascii=False, sort_keys=True),
            "rule_set_sha": sha, "_run_id": run_id, "_loaded_at": now})
    return out


CATALOG_DDL = ("rule_set_version string, rule_id string, rule_version int, family string, level string, grade string, "
               "has_delta boolean, delta_rule string, interpretation string, title string, title_pt string, "
               "check_text string, reads array<string>, requires array<string>, grounds array<string>, "
               "nt_refs_json string, anomaly_label string, rule_json string, rule_set_sha string, _run_id string, "
               "_loaded_at timestamp")


def cfop_seed_rows(rule_set: dict[str, Any], sha: str, run_id: str, now: dt.datetime) -> list[dict[str, Any]]:
    seed = rule_set["seeds"].get("cfop_cst") or {"groups": []}
    out = []
    for g in seed["groups"]:
        re.compile(g["cfop"])                                  # a broken pattern fails here, not in the engine
        out.append({"rule_set_version": rule_set["catalog"]["rule_set_version"], "cfop_group": g["group"],
                    "title": g["title"], "title_pt": g["title_pt"], "cfop_pattern": g["cfop"],
                    "tp_nf": str(g["tp_nf"]), "allowed_on_dfe": g["allowed_on_dfe"], "provision": g["provision"],
                    "interpretation": g["interpretation"], "rule_set_sha": sha, "_run_id": run_id,
                    "_loaded_at": now})
    return out


CFOP_SEED_DDL = ("rule_set_version string, cfop_group string, title string, title_pt string, cfop_pattern string, "
                 "tp_nf string, allowed_on_dfe string, provision string, interpretation string, rule_set_sha string, "
                 "_run_id string, _loaded_at timestamp")
RULE_SET_DDL = ("rule_set_version string, rule_set_sha string, catalog_status string, rules int, law_version string, "
                "nt_versions array<string>, promoted boolean, promoted_at timestamp, promoted_by_run string, "
                "_run_id string, _loaded_at timestamp")
VERSION_DDL = ("_rtc_seq bigint, _rtc_sha string, contract_version int, release string, database_version string, "
               "loaded_at timestamp, synced_at timestamp, row_counts map<string,bigint>, "
               "changes map<string,bigint>, digests map<string,string>, _run_id string")


def rate_seed_sql(rule_set: dict[str, Any]) -> str:
    """The rate seed view (ADR 0014 §6). Provisions come from catalog.yml (values from code, never from input)."""
    rows = []
    for p in rule_set["catalog"].get("rate_provisions") or []:
        for tax in p["taxes"]:
            if tax not in TAX_OF_SIGLA.values() or not re.fullmatch(r"lc214:art\.[0-9a-z.-]+", p["provision"]):
                raise ValueError(f"bad rate_provisions entry: {p!r}")
            rows.append(f"('{tax}', DATE'{p['from']}', DATE'{p['to']}', '{p['provision']}')")
    provisions = ("SELECT * FROM VALUES " + ", ".join(rows) + " AS p(tax, p_from, p_to, provision)") if rows else \
        "SELECT CAST(NULL AS STRING) tax, CAST(NULL AS DATE) p_from, CAST(NULL AS DATE) p_to, " \
        "CAST(NULL AS STRING) provision WHERE false"
    tax = "CASE t.tbto_sigla " + " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in TAX_OF_SIGLA.items()) + " END"
    a, t = delta_table("aliquota_referencia"), delta_table("tributo")
    return f"""CREATE OR REPLACE VIEW {RATE_SEED_VIEW}
        COMMENT 'reference rate per tax and validity, mirrored from RTC ALIQUOTA_REFERENCIA (ADR 0014 §6)'
        AS WITH r AS (
            SELECT {tax} AS tax, CAST(a.alre_valor AS DECIMAL(7,4)) AS rate,
                   CAST(a.alre_inicio_vigencia AS DATE) AS valid_from, CAST(a.alre_fim_vigencia AS DATE) AS valid_to,
                   'rtc:ALIQUOTA_REFERENCIA' AS source, a._rtc_sha, a._valid_from_seq, a._valid_to_seq
            FROM {a} a JOIN {t} t
              ON t.tbto_id = a.alre_tbto_id AND t._valid_from_seq <= a._valid_from_seq
             AND (t._valid_to_seq IS NULL OR t._valid_to_seq > a._valid_from_seq))
        SELECT r.tax, r.rate, r.valid_from, r.valid_to, r.source, p.provision,
               r._rtc_sha, r._valid_from_seq, r._valid_to_seq
        FROM r LEFT JOIN ({provisions}) p
          ON p.tax = r.tax AND r.valid_from >= p.p_from AND coalesce(r.valid_to, DATE'9999-12-31') <= p.p_to"""


def lock_current(path: Path = LOCK_FILE) -> tuple[str, str, bool]:
    """Pin the content of the current rule_set_version. An entry already pinned is never rewritten: a different content
    needs a new version. Returns (version, sha, written)."""
    rule_set = load_rule_set()
    version, sha = str(rule_set["catalog"]["rule_set_version"]), rule_set_sha(rule_set)
    lock = read_lock(path)
    if version in lock:
        if lock[version] != sha:
            raise SystemExit(f"rule set {version} is pinned to {lock[version][:12]}, the content is now {sha[:12]}: "
                             "bump rule_set_version in catalog.yml")
        return version, sha, False
    lock[version] = sha
    path.write_text(json.dumps(dict(sorted(lock.items(), key=lambda kv: [int(x) for x in kv[0].split(".")])),
                               indent=2) + "\n", encoding="utf-8")
    return version, sha, True


if __name__ == "__main__":       # python -m pipelines.nfe.reference   (pin the current rule set version)
    v, s, written = lock_current()
    print(f"rule set {v}: {s[:12]} " + ("pinned in" if written else "already pinned in") + f" {LOCK_FILE.name}")
