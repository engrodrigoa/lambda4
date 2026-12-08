"""NF-e auditor agent CLI (ADR 0015 §9).

    python -m pipelines.nfe.agent "audite o último lote"
    python -m pipelines.nfe.agent "explique a nota 5226…" --no-llm
    python -m pipelines.nfe.agent "quanto em risco por cClassTrib em outubro?" --json

Reads the Delta gold through DuckDB (no Spark; SeaweedFS must be up) and the law in Postgres. The narrative comes
from Ollama unless `--no-llm` or NFE_AGENT_LLM=off; with the model down the template narrative is used. Every
answer is stored in ai.nfe_report / ai.nfe_agent_trace unless `--no-store`.
"""
from __future__ import annotations

import argparse
import json
import sys


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m pipelines.nfe.agent", description=__doc__.split("\n")[0])
    parser.add_argument("request", help="the auditor's request, in Portuguese")
    parser.add_argument("--no-llm", action="store_true", help="template narrative only (same as NFE_AGENT_LLM=off)")
    parser.add_argument("--no-store", action="store_true", help="do not write ai.nfe_report / ai.nfe_agent_trace")
    parser.add_argument("--json", action="store_true", help="print the full result as JSON")
    args = parser.parse_args(argv)

    from pipelines.nfe.agent.agent import answer
    from pipelines.nfe.agent.catalog import Gold
    from pipelines.nfe.agent.legal import connect_legal
    from pipelines.nfe.agent.store import NullStore, PgStore
    from pipelines.nfe.agent.writer import LLMWriter, llm_enabled

    writer = None if args.no_llm or not llm_enabled() else LLMWriter.ollama()
    res = answer(args.request, gold=Gold.from_lake(), legal=connect_legal(), writer=writer,
                 store=NullStore() if args.no_store else PgStore())
    if args.json:
        print(json.dumps(res.as_dict(), ensure_ascii=False, indent=2))
    else:
        print(res.text)
        tail = [f"outcome={res.outcome}", f"intent={res.intent}", f"writer={res.writer}",
                f"total={res.timings.get('total_ms')} ms", f"trace={res.trace_id}"]
        if res.attempts:
            tail.append("llm=" + ",".join(a.error or ("ok" if (a.guard or {}).get("ok") else "guard")
                                          for a in res.attempts))
        if not args.no_store and not res.stored:
            tail.append("NOT STORED")
        print("\n[" + " · ".join(tail) + "]", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
