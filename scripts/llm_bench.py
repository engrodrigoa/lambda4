"""Speed of a local LLM on THIS machine for the LC 214 prompt shape (ADR 0008): prompt eval and generation tok/s.

    ~/.envs/env-ai/bin/python scripts/llm_bench.py qwen2.5:3b gemma4:26b-a4b-it-qat --threads 4 8 --reps 2

The prompt is a real LC 214 context (the articles the retriever returns for a fixed question, ~3k tokens) plus the
lc06 system prompt and JSON schema, so the numbers are the ones generate_answers will see. Each (model, threads) runs
`reps` times with a different suffix (no KV-cache reuse between reps). Prints one JSON line per run.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time

import requests

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from pipelines.lc214 import lc06_generate as gen  # noqa: E402

QUESTION = "Quais operações com bens imóveis estão sujeitas ao IBS e à CBS?"


def context() -> str:
    from pipelines.commons.ai.db import get_pg_connection

    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT header || E'\\n' || texto FROM ai.lc214_artigo WHERE art IN "
                        "('251', '252', '253', '254', '255') ORDER BY art")
            return "\n\n".join(r[0] for r in cur.fetchall())
    finally:
        conn.close()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("models", nargs="+")
    ap.add_argument("--threads", nargs="+", type=int, default=[0])
    ap.add_argument("--reps", type=int, default=2)
    ap.add_argument("--num-ctx", type=int, default=8192)
    args = ap.parse_args()
    spec, ctx = gen.prompt_spec(), context()
    for model in args.models:
        client = gen.OllamaClient(model=model)
        think = client.think()
        for th in args.threads:
            for rep in range(args.reps):
                prompt = gen.PROMPT.format(context=ctx, question=f"{QUESTION} ({rep})")
                opts = {"temperature": 0, "seed": 42, "num_ctx": args.num_ctx, "num_predict": 400}
                if th:
                    opts["num_thread"] = th
                body = {"model": model, "system": spec.system, "prompt": prompt, "format": spec.schema,
                        "options": opts, "stream": False, "keep_alive": "5m"}
                if think is not None:
                    body["think"] = think
                t0 = time.monotonic()
                r = requests.post("http://127.0.0.1:11434/api/generate", json=body, timeout=1800).json()
                out = {"model": model, "threads": th or "default", "rep": rep,
                       "wall_s": round(time.monotonic() - t0, 1),
                       "load_s": round(r.get("load_duration", 0) / 1e9, 1),
                       "prompt_tokens": r.get("prompt_eval_count"),
                       "prompt_tok_s": round(r["prompt_eval_count"] / (r["prompt_eval_duration"] / 1e9), 1)
                       if r.get("prompt_eval_duration") else None,
                       "gen_tokens": r.get("eval_count"),
                       "gen_tok_s": round(r["eval_count"] / (r["eval_duration"] / 1e9), 2)
                       if r.get("eval_duration") else None,
                       "json_ok": gen.parse_reply(r.get("response", "")) is not None,
                       "answerable": (gen.parse_reply(r.get("response", "")) or {}).get("answerable")}
                print(json.dumps(out), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
