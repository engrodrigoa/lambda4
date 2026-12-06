"""Index of the validation rules of NT 2025.002 (RTC), one row per rule x NT version (ADR 0014).

The NT PDFs live in the landing, one file per version, listed by `<LANDING_URI>/nfe/ref/nt-2025.002/manifest.json`
(url, published date, sha256). This script turns section 7 ("Regras de Validação") of each version into
`pipelines/nfe/rules/nt_2025_002_index.csv`, which the rule catalog (`catalog.yml`) cites by rule id. The index keeps
the metadata only (group, model, rejection code, error message, page, a hash of the rule text); the PDF stays the
authority for the text itself.

    python -m pipelines.nfe.rules.nt_index            # rebuild the CSV from every version in the manifest

Needs `pdftotext` (poppler-utils). The parse follows the table layout of the NT; it is checked by
`tests/test_nfe_rule_catalog.py` and reviewed by hand whenever a new NT version is added.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import subprocess
from pathlib import Path

from pipelines.commons.settings import get_settings
from pipelines.nfe.contract import NfeLanding

NT = "2025.002"
INDEX_CSV = Path(__file__).with_name("nt_2025_002_index.csv")
COLUMNS = ["rule", "nt_version", "group", "model", "msg", "error", "page", "marked_future", "text_sha12"]

RULE = re.compile(r"^\s{0,3}([0-9]{0,2}[A-Z]{1,3}[0-9]+[a-z]?(?:\.[0-9])?-[0-9]+)\s+(55/65|55|65)\s+(.*)$")
GROUP = re.compile(r"^\s*Grupo\s+([0-9A-Z]{1,4})\.\s+(.*)$")
TAIL = re.compile(r"(?:^|\s)(?:Obrig|Facult)\.?\s+(\d{2,4})\s+(.*)$")
PAGE = re.compile(r"^\s*Página\s+(\d+)\s*/\s*\d+\s*$")
SECTION_7 = re.compile(r"^\s*7\.\s+Regras de Valida")
SECTION_8 = re.compile(r"^\s*8\.\s+\S")
FUTURE = re.compile(r"implementa\w*\s+futur|desabilitad|posterga", re.IGNORECASE)
PAGE_FURNITURE = ("Página", "Nota Fiscal Eletrônica", "Reforma Tributária", "NT 2025.002", "Campo ")
ERROR_COLUMN = 105          # the error message column starts here in `pdftotext -layout` output


def _clean(s: str) -> str:
    return re.sub(r"\s+", " ", s).strip()


def parse_rules(text: str, nt_version: str) -> list[dict]:
    """Rules of section 7 of one NT version, in document order. A rule id that repeats keeps its first row."""
    lines = text.splitlines()
    starts = [i for i, ln in enumerate(lines) if SECTION_7.match(ln) and "...." not in ln]
    if not starts:
        raise ValueError(f"NT {nt_version}: section 7 (Regras de Validação) not found")
    rules: dict[str, dict] = {}
    group, cur, body, unpaged = None, None, [], []

    def close():
        if cur is not None:
            full = _clean(" ".join(body))
            cur["marked_future"] = bool(FUTURE.search(full))
            cur["text_sha12"] = hashlib.sha256(full.encode("utf-8")).hexdigest()[:12]

    for i, ln in enumerate(lines[starts[0]:], start=starts[0]):
        if SECTION_8.match(ln) and "...." not in ln:
            footer = next((PAGE.match(x) for x in lines[i:] if PAGE.match(x)), None)
            for r in unpaged:                    # section 8 starts on the page of the last rules
                r["page"] = int(footer.group(1)) if footer else None
            unpaged = []
            break
        pm = PAGE.match(ln)
        if pm:                                   # the page footer closes the page: number the rules started on it
            for r in unpaged:
                r["page"] = int(pm.group(1))
            unpaged = []
            continue
        g = GROUP.match(ln)
        if g:
            group = f"{g.group(1)} {_clean(g.group(2))}"
            continue
        m = RULE.match(ln)
        if m:
            close()
            rid, model, rest = m.groups()
            t = TAIL.search(rest)
            check, msg, err = (rest[: t.start()], t.group(1), t.group(2)) if t else (rest, "", "")
            cur = {"rule": rid, "nt_version": nt_version, "group": group, "model": model, "msg": msg,
                   "error": _clean(err), "page": None}
            body = [check, err]
            if rid in rules:
                cur = None                      # repeated id (seen in v1.52): keep the first occurrence
                continue
            rules[rid] = cur
            unpaged.append(cur)
            continue
        if cur is not None and ln.strip() and not ln.lstrip().startswith(PAGE_FURNITURE):
            body.append(ln)
            right = ln[ERROR_COLUMN:]
            if cur["error"] and right.strip() and len(cur["error"]) < 160:
                cur["error"] = _clean(f"{cur['error']} {right}")
    close()
    return list(rules.values())


def pdf_text(pdf: Path) -> str:
    return subprocess.run(["pdftotext", "-layout", str(pdf), "-"], check=True, capture_output=True,
                          text=True).stdout


def build_index(nt_dir: Path) -> list[dict]:
    manifest = json.loads((nt_dir / "manifest.json").read_text(encoding="utf-8"))
    rows = []
    for v in sorted(manifest["versions"], key=lambda v: [int(x) for x in v["version"].lstrip("v").split(".")]):
        pdf = nt_dir / v["file"]
        sha = hashlib.sha256(pdf.read_bytes()).hexdigest()
        if sha != v["sha256"]:
            raise ValueError(f"{pdf.name}: sha256 {sha[:12]} differs from the manifest ({v['sha256'][:12]})")
        rows += parse_rules(pdf_text(pdf), v["version"].lstrip("v"))
    return rows


def write_index(rows: list[dict], path: Path = INDEX_CSV) -> None:
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=COLUMNS, lineterminator="\n")
        w.writeheader()
        for r in rows:
            w.writerow({**r, "marked_future": str(r["marked_future"]).lower()})


def read_index(path: Path = INDEX_CSV) -> list[dict]:
    with path.open(encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--nt-dir", type=Path,
                    default=NfeLanding.from_uri(get_settings().landing_uri).root / "ref" / f"nt-{NT}")
    ap.add_argument("--out", type=Path, default=INDEX_CSV)
    a = ap.parse_args(argv)
    rows = build_index(a.nt_dir)
    write_index(rows, a.out)
    per = {}
    for r in rows:
        per[r["nt_version"]] = per.get(r["nt_version"], 0) + 1
    print(f"{a.out}: " + ", ".join(f"v{k} {n} rules" for k, n in per.items()))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
