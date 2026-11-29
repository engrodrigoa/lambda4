"""The baseline ratchet: a change may RAISE a gate's baseline, never lower it silently (lambda4 ADR 0009).

The lc05 / lc06 gates compare a run with the baseline committed in the SAME change. A pull request that rewrites the
baseline lower would pass its own gate. This check compares the change's baselines with the base branch's:

    python -m pipelines.lc214.baseline_ratchet --base-ref origin/master          (CI, scripts/lc214_ci_gate.sh)

* a gated metric that drops more than the tolerance (in cases) fails, naming it, unless the change is explicitly
  allowed (`--allow-lower`, the CI passes it when the PR carries the label `baseline-lowered`): lowering the bar is
  a decision a reviewer must see, like the acceptance criterion of an experiment;
* a fingerprint change (new embedding model, golden set, retriever) is reported: the numbers then measure another
  ruler, and the comparison is still printed so the reviewer sees what the new ruler costs or buys.
Exit: 0 ok | 1 lowered without permission | 99 no baseline on the base branch (first baseline).
"""
from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
RETRIEVAL = ("pipelines/lc214/eval_baseline.yml", ("success_at_k", "mrr", "context_recall"), "n")
ANSWERS = ("pipelines/lc214/answer_baseline.yml", ("refusal_accuracy", "citation_recall", "answered"), "n")


def _git_show(ref: str, path: str) -> str | None:
    try:
        return subprocess.run(["git", "show", f"{ref}:{path}"], cwd=ROOT, capture_output=True, text=True,
                              check=True).stdout
    except subprocess.CalledProcessError:
        return None


def _cases(metrics: dict, m: str) -> float | None:
    v = metrics.get(m)
    if v is None:
        return None
    if m == "answered":
        return float(v)
    n = metrics.get("n_answerable") if m == "citation_recall" else (
        metrics.get("n_context") if m == "context_recall" else metrics.get("n"))
    return float(v) * float(n or 0)


def compare(base: dict, head: dict, gated: tuple[str, ...], tolerance: float = 0.0) -> list[dict]:
    """Every gated metric of every group: delta in cases (head - base); `lowered` when below -tolerance."""
    out = []
    for g in sorted(set(base.get("metrics") or {}) | set(head.get("metrics") or {})):
        b, h = (base.get("metrics") or {}).get(g) or {}, (head.get("metrics") or {}).get(g) or {}
        for m in gated:
            cb, ch = _cases(b, m), _cases(h, m)
            if cb is None or ch is None:
                continue
            delta = round(ch - cb, 2)
            out.append({"group": g, "metric": m, "base": b.get(m), "head": h.get(m), "delta_cases": delta,
                        "lowered": delta < -tolerance - 0.01})
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--base-ref", default="origin/master")
    ap.add_argument("--allow-lower", action="store_true", help="the change lowers a baseline on purpose (PR label)")
    ap.add_argument("--tolerance-cases", type=float, default=0.0)
    args = ap.parse_args(argv)
    status = 0
    for path, gated, _ in (RETRIEVAL, ANSWERS):
        base_text, head_file = _git_show(args.base_ref, path), ROOT / path
        if base_text is None or not head_file.exists():
            print(f"{path}: no baseline on {args.base_ref} (or none in this change): nothing to ratchet")
            status = status or 99
            continue
        base, head = yaml.safe_load(base_text) or {}, yaml.safe_load(head_file.read_text(encoding="utf-8")) or {}
        if base == head:
            print(f"{path}: unchanged")
            continue
        fp_b, fp_h = base.get("fingerprint") or base.get("model"), head.get("fingerprint") or head.get("model")
        if fp_b != fp_h:
            print(f"{path}: the ruler changed (fingerprint/model differs): compare with care")
        rows = compare(base, head, gated, args.tolerance_cases)
        for r in rows:
            flag = "LOWERED" if r["lowered"] else ("raised" if r["delta_cases"] > 0 else "same")
            print(f"  {r['group']:<7} {r['metric']:<17} {r['base']} -> {r['head']}  ({r['delta_cases']:+} cases) {flag}")
        lowered = [r for r in rows if r["lowered"]]
        if lowered and not args.allow_lower:
            print(f"{path}: {len(lowered)} gated metric(s) LOWERED. Lowering the bar is a decision: add the PR label "
                  "`baseline-lowered` and say why in the PR (and in the ADR of the experiment).")
            status = 1
        elif lowered:
            print(f"{path}: lowered with permission (label baseline-lowered)")
    return 1 if status == 1 else (99 if status == 99 else 0)


if __name__ == "__main__":
    sys.exit(main())
