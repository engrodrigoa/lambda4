"""NF-e agent gate (ADR 0015 §8): the golden set through `agent.answer()`, LLM off and LLM on.

    python -m pipelines.nfe.agent.eval                    # both passes (the LLM pass needs Ollama)
    python -m pipelines.nfe.agent.eval --no-llm           # template pass only
    python -m pipelines.nfe.agent.eval --write-baseline   # record the LLM acceptance of this model + prompt version
    python -m pipelines.nfe.agent.eval --case batch_by_id --case note_with_b01

Every case's slots are filled from the gold first (a slot that cannot be filled fails the case). Then, per pass:

    routing      intent, resolved parameters and clarify / refusal reason as expected     BLOCK nfe.agent_routing
    outcome      outcome and seal as expected                                             BLOCK nfe.agent_outcome
    sources      final text of every report: 0 unsourced numbers, citations, rules         BLOCK nfe.agent_unsourced
    stability    a second answer gives the same fact pack sha                      BLOCK nfe.agent_fact_pack_stable
    slots        every slot filled                                                        BLOCK nfe.agent_slots

The LLM pass also measures acceptance (reports whose model narrative passed the guards, no template fallback),
gated against `agent_baseline.yml` per model and prompt version with `NFE_AGENT_TOLERANCE_CASES` (default 1) of
slack (BLOCK nfe.agent_llm_acceptance; no baseline yet = WARN nfe.agent_baseline_missing). Ollama down or the kill
switch on: WARN nfe.agent_llm_unavailable, and the template pass still gates. One row per case x pass goes to
`ai.nfe_agent_eval`; each answer is stored in ai.nfe_report / ai.nfe_agent_trace with the task's run context.
"""
from __future__ import annotations

import argparse
import os
import re
import sys
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import yaml

from pipelines.nfe.agent import render
from pipelines.nfe.agent.catalog import Gold

GOLDEN_PATH = Path(__file__).with_name("golden_set.yml")
BASELINE_PATH = Path(__file__).with_name("agent_baseline.yml")
TOLERANCE_CASES = float(os.getenv("NFE_AGENT_TOLERANCE_CASES", "1"))
TASK_ID = "agent_eval"
SLOT = re.compile(r"\{([a-z_]+)(?::([A-Za-z0-9_]+))?\}")
CATEGORIES = ("slots", "routing", "outcome", "sources", "stability")


# --------------------------------------------------------------------------- slots
class SlotMissing(LookupError):
    pass


def slot_value(gold: Gold, name: str, arg: str | None) -> Any:
    def value(query: str, **params):
        row = gold.one(query, **params)
        if row is None or row.get("value") is None:
            raise SlotMissing(f"{name}{':' + arg if arg else ''}")
        return row["value"]

    if name in ("batch_most_findings", "batch_latest", "note_clean", "month_single_batch", "month_most_at_stake"):
        return value(f"slot_{name}")
    if name == "note_with" and arg:
        return value("slot_note_with", rule_id=arg)
    if name in ("month_text", "month_num") and arg:
        m = slot_value(gold, arg, None)
        return render.month_label(m) if name == "month_text" else f"{m % 100:02d}/{m // 100}"
    if name == "gold_months":
        months = [r["month"] for r in gold.run("gold_months")]
        if not months:
            raise SlotMissing(name)
        return months
    raise SlotMissing(f"unknown slot {name}")


def fill(obj: Any, gold: Gold, cache: dict) -> Any:
    """Replace slots: a string that is one slot takes the slot's value (int, list); slots inside text, its text."""
    def get(name, arg):
        key = (name, arg)
        if key not in cache:
            cache[key] = slot_value(gold, name, arg)
        return cache[key]

    if isinstance(obj, str):
        whole = SLOT.fullmatch(obj)
        if whole:
            return get(whole.group(1), whole.group(2))
        return SLOT.sub(lambda m: str(get(m.group(1), m.group(2))), obj)
    if isinstance(obj, list):
        return [fill(x, gold, cache) for x in obj]
    if isinstance(obj, dict):
        return {k: fill(v, gold, cache) for k, v in obj.items()}
    return obj


# --------------------------------------------------------------------------- judging
def judge(expect: dict, res) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {c: [] for c in CATEGORIES}
    if res.intent != expect["intent"]:
        out["routing"].append(f"intent {res.intent}, expected {expect['intent']}")
    for k, want in (expect.get("params") or {}).items():
        if res.params.get(k) != want:
            out["routing"].append(f"param {k}={res.params.get(k)!r}, expected {want!r}")
    if "reason" in expect and res.reason != expect["reason"]:
        out["routing"].append(f"reason {res.reason}, expected {expect['reason']}")
    if res.outcome != expect["outcome"]:
        out["outcome"].append(f"outcome {res.outcome}, expected {expect['outcome']}")
    if "seal" in expect and res.outcome == "report" and res.seal["conferido"] != expect["seal"]:
        out["outcome"].append(f"seal {res.seal['conferido']} ({'; '.join(res.seal['reasons'])}), "
                              f"expected {expect['seal']}")
    if res.outcome == "report" and not res.guard["ok"]:
        out["sources"].append(f"final text: {res.guard}")
    return out


@dataclass
class CaseResult:
    case_id: str
    pass_: str
    request: str
    failures: dict[str, list[str]]
    intent: str | None = None
    outcome: str | None = None
    writer: str | None = None
    conferido: bool | None = None
    fact_pack_sha: str | None = None
    trace_id: str | None = None
    attempts: list[str] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return not any(self.failures.values())


@dataclass
class EvalReport:
    eval_run_id: str
    cases: list[CaseResult] = field(default_factory=list)
    llm: dict = field(default_factory=dict)       # available, reason, model, digest, prompt_version, accepted, reports

    def failures(self, category: str) -> list[str]:
        return [f"{c.pass_}/{c.case_id}: {m}" for c in self.cases for m in c.failures.get(category, [])]

    def summary(self) -> dict:
        return {"cases": len({c.case_id for c in self.cases}), "runs": len(self.cases),
                "passed": sum(c.passed for c in self.cases),
                **{f"failed_{k}": len(self.failures(k)) for k in CATEGORIES}, "llm": self.llm}


def run_case(case: dict, pass_: str, gold: Gold, legal, writer, store, cache: dict) -> CaseResult:
    from pipelines.nfe.agent.agent import answer

    try:
        request = fill(case["request"], gold, cache)
        expect = fill(case["expect"], gold, cache)
    except SlotMissing as exc:
        return CaseResult(case["id"], pass_, case["request"],
                          {**{c: [] for c in CATEGORIES}, "slots": [f"slot not filled: {exc}"]})
    res = answer(request, gold=gold, legal=legal, writer=writer, store=store)
    failures = judge(expect, res)
    if res.outcome == "report":
        again = answer(request, gold=gold, legal=legal, writer=None)
        if again.pack is None or again.pack.sha != res.pack.sha:
            failures["stability"].append(f"fact pack {res.pack.sha[:12]} then "
                                         f"{again.pack.sha[:12] if again.pack else None}")
    return CaseResult(case["id"], pass_, request, failures, res.intent, res.outcome, res.writer,
                      res.seal["conferido"] if res.seal else None, res.pack.sha if res.pack else None,
                      res.trace_id, [a.error or ("ok" if (a.guard or {}).get("ok") else "guard")
                                     for a in res.attempts])


def llm_probe(writer) -> tuple[bool, str | None]:
    from pipelines.lc214 import lc06_generate as gen
    from pipelines.nfe.agent.writer import llm_enabled

    if writer is None:
        return False, "no_writer"
    if not llm_enabled():
        return False, "kill_switch"
    try:
        writer.digest = writer.llm.digest()
        return True, None
    except gen.LLMUnavailable as exc:
        return False, f"unavailable: {exc}"
    except gen.GenError as exc:
        return False, exc.event


def run_eval(gold: Gold, legal, *, writer=None, store=None, cases: list[dict] | None = None,
             only: list[str] | None = None) -> EvalReport:
    from pipelines.nfe.agent.writer import prompt_version

    cases = cases if cases is not None else load_golden()["cases"]
    if only:
        cases = [c for c in cases if c["id"] in only]
    rep = EvalReport(str(uuid.uuid4()))
    cache: dict = {}
    for case in cases:
        rep.cases.append(run_case(case, "llm_off", gold, legal, None, store, cache))
    available, reason = llm_probe(writer)
    rep.llm = {"available": available, "reason": reason, "prompt_version": prompt_version(),
               "model": getattr(writer, "model", None) if writer else None,
               "digest": getattr(writer, "digest", None) if writer else None}
    if available:
        reports = [c for c in cases if c["expect"]["outcome"] == "report"]
        for case in reports:
            rep.cases.append(run_case(case, "llm_on", gold, legal, writer, store, cache))
        on = [c for c in rep.cases if c.pass_ == "llm_on" and c.outcome == "report"]
        rep.llm.update(reports=len(on), accepted=sum(c.writer == "llm" for c in on))
    return rep


# --------------------------------------------------------------------------- baseline and gate
def load_golden(path: Path = GOLDEN_PATH) -> dict:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def load_baseline(path: Path = BASELINE_PATH) -> dict:
    if not path.is_file():
        return {"baselines": {}}
    return yaml.safe_load(path.read_text(encoding="utf-8")) or {"baselines": {}}


def baseline_key(llm: dict) -> str:
    return f"{llm.get('model')}|{llm.get('prompt_version')}"


def write_baseline(rep: EvalReport, path: Path = BASELINE_PATH) -> dict:
    base = load_baseline(path)
    base.setdefault("baselines", {})[baseline_key(rep.llm)] = {
        "model": rep.llm.get("model"), "digest": rep.llm.get("digest"), "prompt_version": rep.llm.get("prompt_version"),
        "reports": rep.llm.get("reports"), "accepted": rep.llm.get("accepted"),
        "acceptance": round(rep.llm["accepted"] / rep.llm["reports"], 4) if rep.llm.get("reports") else None,
        "measured_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")}
    header = ("# NF-e agent baseline (ADR 0015 §8): per model | prompt version, the share of golden reports whose LLM\n"
              "# narrative passed the guards without the template fallback. Written by\n"
              "# `python -m pipelines.nfe.agent.eval --write-baseline`. Review it like a label change: a lower\n"
              "# baseline accepts a worse writer. Gate: accepted may drop at most NFE_AGENT_TOLERANCE_CASES.\n")
    path.write_text(header + yaml.safe_dump(base, sort_keys=True, allow_unicode=True), encoding="utf-8")
    return base


def acceptance_verdict(rep: EvalReport, baseline: dict) -> tuple[str, str]:
    """('pass' | 'fail' | 'missing' | 'skipped', message)."""
    if not rep.llm.get("available"):
        return "skipped", f"LLM pass not run: {rep.llm.get('reason')}"
    base = (baseline.get("baselines") or {}).get(baseline_key(rep.llm))
    got = f"{rep.llm['accepted']}/{rep.llm['reports']}"
    if not base or not base.get("reports"):
        return "missing", f"no baseline for {baseline_key(rep.llm)} (accepted {got}): --write-baseline"
    floor = base["acceptance"] * rep.llm["reports"] - TOLERANCE_CASES
    verdict = "pass" if rep.llm["accepted"] >= floor - 1e-9 else "fail"
    return verdict, f"accepted {got}, baseline {base['accepted']}/{base['reports']}, tolerance {TOLERANCE_CASES:g}"


def gate(task, rep: EvalReport, baseline: dict) -> None:
    """Metrics first, WARNs next, BLOCKs last (the first failing BLOCK stops the task)."""
    verdict, msg = acceptance_verdict(rep, baseline)
    task.metric(**rep.summary(), acceptance_verdict=verdict, eval_run_id=rep.eval_run_id)
    task.check("nfe.agent_llm_unavailable", rep.llm.get("available", False),
               message="" if rep.llm.get("available") else str(rep.llm.get("reason")))
    if verdict == "missing":
        task.check("nfe.agent_baseline_missing", False, message=msg)
    for cat, name in (("slots", "nfe.agent_slots"), ("routing", "nfe.agent_routing"),
                      ("outcome", "nfe.agent_outcome"), ("sources", "nfe.agent_unsourced"),
                      ("stability", "nfe.agent_fact_pack_stable")):
        bad = rep.failures(cat)
        task.check(name, not bad, observed=len(bad), threshold=0, message="; ".join(bad[:5]))
    if verdict in ("pass", "fail"):
        task.check("nfe.agent_llm_acceptance", verdict == "pass", observed=rep.llm["accepted"],
                   threshold=rep.llm["reports"], message=msg)


def store_eval(conn, rep: EvalReport) -> None:
    import json

    from pipelines.nfe.agent.store import ensure

    ensure(conn)
    with conn.cursor() as cur:
        for c in rep.cases:
            cur.execute(
                "INSERT INTO ai.nfe_agent_eval (eval_run_id, case_id, pass, request, passed, failures, intent, "
                "outcome, writer, conferido, fact_pack_sha, trace_id, attempts, model, prompt_version) VALUES "
                "(%s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s)",
                (rep.eval_run_id, c.case_id, c.pass_, c.request, c.passed, json.dumps(c.failures, ensure_ascii=False),
                 c.intent, c.outcome, c.writer, c.conferido, c.fact_pack_sha, c.trace_id, json.dumps(c.attempts),
                 rep.llm.get("model") if c.pass_ == "llm_on" else None, rep.llm.get("prompt_version")))


def print_report(rep: EvalReport) -> None:
    for c in rep.cases:
        flag = "PASS" if c.passed else "FAIL"
        extra = "" if c.passed else " " + "; ".join(m for v in c.failures.values() for m in v)
        print(f"{flag} {c.pass_:8} {c.case_id:30} {c.outcome or '-':12} {c.writer or '-':8} "
              f"{','.join(c.attempts) or '-':12}{extra}")
    print(rep.summary())


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--no-llm", action="store_true", help="template pass only")
    parser.add_argument("--write-baseline", action="store_true", help="record this model's acceptance (LLM pass)")
    parser.add_argument("--case", action="append", help="run only these case ids (repeatable)")
    parser.add_argument("--no-store", action="store_true", help="do not store answers nor eval rows")
    args = parser.parse_args(argv)

    def body(task) -> None:
        from pipelines.commons.pg import connect
        from pipelines.nfe.agent.legal import connect_legal
        from pipelines.nfe.agent.store import NullStore, PgStore
        from pipelines.nfe.agent.writer import LLMWriter

        writer = None if args.no_llm else LLMWriter.ollama()
        store = NullStore() if args.no_store else PgStore()
        rep = run_eval(Gold.from_lake(), connect_legal(), writer=writer, store=store, only=args.case)
        print_report(rep)
        if not args.no_store:
            with connect() as conn:
                store_eval(conn, rep)
        if args.write_baseline:
            if not rep.llm.get("available") or args.case:
                raise SystemExit("--write-baseline needs the LLM pass over the whole golden set")
            write_baseline(rep)
        gate(task, rep, load_baseline())

    from pipelines.commons.task import run_task
    from pipelines.nfe.contract import PIPELINE

    return run_task(body, pipeline=PIPELINE, task_id=TASK_ID, layer="quality",
                    params={"no_llm": args.no_llm, "case": args.case, "write_baseline": args.write_baseline})


if __name__ == "__main__":
    sys.exit(main())
