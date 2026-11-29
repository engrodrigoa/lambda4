# ADR 0008 — LC 214 models chosen by measurement on this CPU: bge-m3 for retrieval, gemma4:26b-a4b for answers

**Status:** accepted (2026-11-28)

## Context

datalabs uses `intfloat/multilingual-e5-small` (384 dims) and `qwen2.5:3b` because a portfolio must run on a laptop.
Its answer generation measured 2 of 9 answerable phrasings right (bar 3 of 9), failing on the auditor's vocabulary
(the model refused fiscal phrasings as "não trata especificamente"). lambda4 can afford heavier models; the question
is which ones this machine runs well enough, decided by the gates, not by reputation.

The machine (measured 2026-11-28): Intel i7-4771 (Haswell, 4 cores / 8 threads, AVX2 + FMA), 32 GB DDR3, no usable
GPU (GeForce GTX 760, Kepler GK104, 2 GB: below the compute capability Ollama's CUDA backend supports). Everything
runs on CPU; generation speed is bound by memory bandwidth, prompt evaluation by the 4 cores. Ollama 0.35.1, models
on the datalake USB HDD.

## Experiments (one variable at a time, the rest fixed)

**0. Ollama threads** (`scripts/llm_bench.py`, qwen2.5:3b, the same ~3.8k-token LC 214 prompt, cold cache):
4 threads → prompt 33.4 tok/s, answer 6.9 tok/s; 8 threads (hyper-threading) → 33.0 / 4.2 tok/s. Kept Ollama's default
(physical cores). A second request with the same prefix evaluated the prompt at ~5,000 tok/s: Ollama reuses the KV cache
of a shared prefix, which helps the chat on follow-up questions.

**1. Embedding model** — identical chunks (lc03 sizes them with a fixed XLM-R tokenizer, `LC214_CHUNK_TOKENIZER`),
the same retriever and golden set; `scripts/lc214_embedding_sweep.sh`, lc05 `--no-gate`, every run in audit
(`manual__lc214_sweep_*`). Exact search, so the scores are deterministic (the re-run reproduced them to the 4th decimal).

| model | dims | embed 867 chunks | fiscal success@k | fiscal hit@k | fiscal MRR | fiscal context | formal success@k | formal MRR | formal context |
|---|---|---|---|---|---|---|---|---|---|
| e5-small (datalabs) | 384 | 2 min (6.9 chunks/s) | 0.387 (12/31) | 0.581 | 0.454 | 0.651 | 0.480 (12/25) | 0.753 | 0.767 |
| **bge-m3** | 1024 | 13-17 min (0.9-1.1 chunks/s) | **0.419** (13/31) | **0.710** | **0.640** | **0.727** | **0.720** (18/25) | **0.843** | **0.913** |
| Qwen3-Embedding-0.6B | 1024 | ~2.5 h (0.1 chunks/s) | — | | | | | | |
| e5-large | 1024 | not measured | | | | | | | |

95% Wilson intervals (bge-m3): fiscal success@k [0.26, 0.59], formal [0.52, 0.86]. Reading: formal +6 cases and every
MRR / context-recall number up is signal; fiscal success@k +1 case is noise. The paired gap (same 25 cases, two
vocabularies) **grew** from 0.16 to 0.32: the better model helps the law's wording much more than the auditor's.
The bottleneck is now vocabulary, not the model — the glossary experiment (datalabs backlog item 12) is the next one.
Qwen3-Embedding-0.6B (decoder, last-token pooling) was stopped at 200/867 chunks: at ~2.5 h per full re-embedding it
does not fit a lab whose model swaps must be routine; its quality was not measured. e5-large (same architecture and size
as bge-m3) was skipped to spend the CPU on the generation sweep. Abstention: with bge-m3 the unanswerable questions'
top-1 distance (0.366-0.432) still overlaps the answered ones' (0.203-0.490): no similarity threshold yet.

**2. Generation model** — retriever fixed (bge-m3), prompt `answer_default`, decision `model_text`, the dev subset of
the golden set (11 phrasings: 7 fiscal, 4 formal, 2 unanswerable); `scripts/lc214_llm_sweep.sh`, every answer traced.

| model (Ollama) | size | prompt tok/s | answer tok/s | p50 / answer | fiscal: refusal acc / answered / cit. recall | formal: refusal acc / cit. recall | false answers |
|---|---|---|---|---|---|---|---|
| qwen2.5:3b (datalabs) | 1.9 GB | 46 | 7.9 | 98 s | 3/7 · 1 of 5 · 0.20 | 2/4 · 0.50 | 0 |
| **gemma4:26b-a4b-it-qat** (MoE, 4B active) | 15 GB | 25 | 5.1 | 169 s | **6/7 · 4 of 5 · 0.60** | **4/4 · 0.75** | **0** |
| qwen3.5:35b-a3b (MoE, 3B active) | 22 GB | 32 | 7.1 | 131 s | 6/7 · 4 of 5 · 0.60 | 2/4 · 0.50 | 0 |
| qwen3.5:9b (dense) | 6.6 GB | 17.5 | 3.5 | 248 s | 5/7 · 3 of 5 · 0.60 (1 citation dropped) | 3/4 · 0.50 | 0 |

Citation validity was 100% for every model but qwen3.5:9b (8 of 9 fiscal citations valid; barrier 3 dropped the other). Cold load from the USB HDD: gemma4 244 s,
qwen3.5:35b 352 s — above Ollama's default 5-minute load timeout for the 22 GB model (it failed once; raised to 20 min,
`infra/systemd/ollama-load-timeout.conf`).

## Decision

1. **Embedding: `BAAI/bge-m3`** (`pipelines/commons/ai/embeddings.py` DEFAULT_MODEL; no query/passage prefix; 8k window,
   used at 1024). The vector column is resized by lc04_embed on the model change (384 → 1024), searched exactly.
2. **Generation: `gemma4:26b-a4b-it-qat`** (`LC214_GEN_MODEL` default): the best answers of the sweep (both groups),
   zero invented, 15 GB of RAM leaves room for the rest of the stack; qwen3.5:35b-a3b ties on fiscal, loses on formal
   (2 cases: noise at n = 4, but on the same side as its 7 GB more memory). ~25% slower than qwen3.5:35b: accepted.
3. Thinking-capable models run with `think: false` (Ollama `/api/show` capabilities): the JSON is the contract and
   reasoning tokens cost minutes on this CPU.
4. Baselines rewritten in the same change: `eval_baseline.yml` (bge-m3) and `answer_baseline.yml` (from the gemma4 dev
   report of the sweep, same fingerprint as a gated run).
5. Every future model swap is the same experiment: the sweep scripts, then the gates; the baseline ratchet (ADR 0009)
   makes a lower bar a visible decision.

## Consequences

+ On the dev subset, 8 of 9 answerable phrasings are answered with a valid citation and 6 of 9 cite the expected
  provision (qwen2.5:3b on the same retriever: 3 answered, 3 cite it), 0 invented. Not the same measure as the
  datalabs "2 of 9" (that one also had a human read the text): the texts were not re-read here, which is exactly the
  faithfulness gap of the review (R4). The full golden run (60 phrasings) confirmed it: see below.
+ The retrieval floor rises (formal success@k 0.72): a regression now has more room to show.
− Answers take ~2-3 min on CPU (prompt ~3k tokens at ~25 tok/s); the chat says so. A cold model load takes ~4 min
  from the USB disk: keep the chosen model on the SSD or a long `OLLAMA_KEEP_ALIVE` if the chat is used often.
− A full re-embedding takes ~15 min instead of 2 (only on a model change or a parser/chunker change of many chunks).
− The dev subset is small (11 phrasings, 1 case ≈ 9-25 pp): the model ranking is a direction, not a measurement;
  growing the golden set (datalabs backlog item 14) is what turns it into one.

## Confirmation: the full golden run (2026-11-29)

DAG `lc214_rag`, `golden_scope=full` (run `manual__2026-11-29T01:46:56.827980+00:00`): every generated phrasing of the
golden set through the chosen pair, no gate (the baseline is the dev subset's). Report in the lake,
`silver/lc214/688c11ab8f25/answers/668306c7e54a.json`; metrics in `audit.task_run` (`generate_answers`).

| group | n | refusal accuracy | answerable answered | false answers | citation recall | recall when the expected provision was in context | citation validity |
|---|---|---|---|---|---|---|---|
| fiscal | 35 (33 answerable, 2 abstain) | 0.857 (30/35) | 28 of 33 (5 false refusals) | **0** | 0.697 | 0.885 | 0.965 |
| formal | 25 (all answerable) | 0.960 (24/25) | 24 of 25 (1 false refusal) | **0** | 0.920 | 0.958 | 0.994 |

- The dev subset was not optimistic: fiscal refusal accuracy is the same (0.857), and citation recall is higher on the
  full set (fiscal 0.60 → 0.70, formal 0.75 → 0.92). Both abstain cases were refused; nothing invented in 60 answers.
- Invalid citations (fiscal 3.5%, formal 0.6%) are provisions the context did not show; barrier 3 drops them from what
  is shown, which is why validity is measured and not gated.
- What is left is the fiscal vocabulary gap on the retrieval side: when the expected provision reaches the context,
  the model cites it 88% of the time; the 5 fiscal false refusals are the next thing to study (a fiscal → legal glossary in retrieval is item 12 of the
  datalabs review backlog).
- Cost: 2 h 55 min, 60 LLM calls, 176k prompt tokens (~2.9k per answer at ~25 tok/s) and 18k answer tokens; p50 per
  answer 172 s (fiscal) / 181 s (formal), max 333 s; 1.57 LLM tokens per word.
