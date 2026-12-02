# ADR 0010 — The LC 214 RAG reads the cClassTrib reference (RTC) through the bridge

**Status:** accepted (2026-11-29). Level 1 implemented 2026-11-29 (PR #17), level 2 implemented 2026-12-02 (see
"Implementation notes"); level 3 is deferred until 1 and 2 are measured.

## Context

Two products live side by side since ADR 0007, ported from datalabs:

* the **LC 214 RAG** (`pipelines/lc214/`, DAG `lc214_rag`, chat `apps/lc214_chat`): answers from the text of the law,
  every answer cites provisions the context showed (barriers 1-3 in `lc06_generate.py`);
* the **RTC reference** (`pipelines/rtc/`, DAG `rtc_ref`): the Receita's official cClassTrib tables
  (`fetch_source` → `ref_rtc` raw, 17 tables → `rtc.*` typed views → `link_lc214` → `explain`).

The step that matters here is `link_lc214`: `ai.rtc_lc214_fundamento` resolves each legal reference of the table
("art. 138, § 2º") into LC 214 provision ids with the router's own citation parser, no LLM. On 2026-11-29 it holds
238 references for 202 classifications, pointing at 209 distinct provisions; `ai.rtc_cclasstrib_explicacao` has 50
cited explanations, 150 pending (bounded by `RTC_EXPLAIN_MAX_MINUTES` per run) and 2 `no_anchor`.

The dependency already runs one way: `rtc_ref` is scheduled by the asset `LC214_SERVING`, because the bridge needs
the served provision ids. The RAG does not read anything of the RTC. Consequences seen in the chat:

* "o que é a classe tributária 410026?" or "qual cClassTrib usar para amostra grátis?" is refused or answered from
  vectors that know nothing of the table: the codes, reductions and validity live only in `ref_rtc`.
* An answer that cites art. 138 does not say which official classifications rest on it, although the bridge knows.

The auditor (the golden set's primary user) works with both: the NF-e carries the cClassTrib, the law justifies it.

## Decision

The RAG reads the RTC **only through the bridge and the typed views**, in three levels, the safest first. Each level
is its own PR with its golden cases and baselines, judged by the gate of ADR 0009.

### Level 1 — reverse panel (SQL only, no LLM, no change to the answer)

Under "Fundamentos", the chat lists the classifications whose official reference resolves to a cited provision,
to one inside it, or to the provision that contains it (each row says which: the table may point at a whole
article the answer cites one paragraph of): code, description, group (IBSCBS | IS), reduction and validity, from `rtc.br_cclasstrib_lc214`
and `rtc.rtc_percentual_reducao`, current rows only. The answer, the prompt and the barriers do not change, so the
answer gate is untouched; the panel is a read of the database after the answer, like the provision links today.

### Level 2 — route `rtc` in the router (deterministic, like `sql`)

1. **Detection, without guessing.** A question routes to `rtc` when it names a cClassTrib code that **exists** in
   the current table, either with a keyword (`cClassTrib`, `classe/classificação tributária`, `código de
   classificação`) or as a bare six-digit token that is not money, a date or a CEP (`R$ 100000`, `200032/2025` stay
   numbers). A code that does not exist with a keyword → `clarify` ("não existe na tabela vigente"), never a guess.
   CST (three digits) is not a route: too short to tell apart from other numbers; it is shown inside the facts.
2. **The router stays database-free.** Like the provision index (`Index(store.ids())`), it receives the set of
   current codes; the golden contract, unit tests and CLI pass a fixed set. A missing RTC load (`ctrl.rtc_carga`
   empty) gives an empty set: the route never fires and the RAG behaves as today.
3. **Two intents, like `sql` vs `combined`:**
   * *lookup* ("o que é a 410026?"): the classification's facts from the views + its stored explanation when
     `outcome = 'explained'` and its lineage (`rtc_sha`, `law_sha256`, `bridge_version`) matches the current load;
     otherwise the facts + the text of the bridge provisions, as `sql` shows the law. No LLM at question time.
   * *question* ("a 410026 permite crédito na doação?"): the bridge provisions become **mandatory anchors** (as the
     cited article in `combined`), the vector search completes the context, and the table facts go after the law in
     the prompt (the same order as `rtc04_explain`, so Ollama can reuse the law prefix). lc06 answers with the same
     three barriers.
4. **What may be cited does not change:** only LC 214 provisions the context showed. The table is a source of
   facts, shown by the page from SQL (a "Classificação oficial" card with the table version), not something the
   model cites. **Numbers:** a percentage the answer states that is neither in the facts nor in the law shown is
   recorded (`numeros_sem_fonte`, the `rtc04` check, moved to a shared module) and flagged in the page; the gate
   metric may never grow, as in `rtc04`'s gate.
5. **Lineage and observability.** `ai.lc214_trace` gains `rtc_sha` and `cclasstrib text[]` (codes the plan used);
   `audit` and the Grafana quality board count answers by route, `rtc` included. The golden set gets type `rtc`
   (route `rtc`, `cclasstrib`, expected provisions = the bridge's) for both intents, a nonexistent code (`clarify`)
   and the false positives above (money, date, CEP stay `vector`); some cases join the `dev` subset.

### Level 3 — classification from a described operation (deferred)

"Vendo amostra grátis, qual classe uso?" needs a second corpus (the 202 descriptions, embedded) and a different
contract: the model **chooses among the candidates it was shown** (a chosen code outside them is refused, the same
principle as citations), with a golden set of operation → expected code(s) measured by hit@k. It is decided after
levels 1 and 2 have run in the chat and their numbers are known; it would be the lab-only experiment.

## Consequences

+ The chat answers the auditor's two-sided question (code ↔ law) from official data, with the same barriers and no
  new LLM path: levels 1 and 2 reuse the router, the retriever's anchors, lc06 and the `rtc04` checks.
+ The refusal on "classe tributária" turns into an answer when a code is named, and stays a refusal when not.
+ Levels 1 and 2 are SQL plus existing code: they port lean to datalabs, where the same bridge exists (owner's call).
− The RAG now reads tables another DAG writes: the answer depends on `rtc_ref` freshness. The route degrades to
  "as today" without a load, and the trace records `rtc_sha`, so a stale table is visible, not silent.
− The CI gate (ADR 0009) must load the RTC into `lambda_ci` (`rtc02` + `rtc03` from the lake's landing, no network)
  before the golden contract, or the `rtc` cases cannot run there.
− The stored explanations lag behind (150 pending today): until they are generated the lookup shows facts and law
  text without the explanation. Generating on demand in the chat is out of scope (minutes of CPU per question).
− A bare six-digit token is a heuristic: the false-positive cases in the golden set are the guard, and a miss there
  fails the router contract on the PR.

## Implementation notes

**Level 1** (PR #17, 2026-11-29): `pipelines/rtc/panel.py`, the expander under "Fundamentos" in the chat.

**Level 2** (2026-12-02), where it differs from or adds to the decision above:

* `router.RtcIndex` / `RtcEntry` (code → group + bridge anchors) is the router's only RTC input; `route(question,
  index, rtc=None)`. Without it, or with no code in the question, every route is the same as before.
* `pipelines/rtc/serving.py` loads the table once (rtc04's `read_classes` + `facts`, so the table reads the same in
  the explanations and in the chat) and gives the index, the lookup text and the facts block. lc06 receives it as
  `rtc=` and never imports the RTC (lc05, lc06's golden run, the CLI and the chat load it).
* Lookup without an explanation shows the law's text of the bridge provisions, like `sql`. Trace outcome
  `classification` for an rtc lookup (no LLM), `answered` / `refusal` for a question.
* The numbers check (`pipelines/commons/ai/numbers.py`, moved from rtc04) runs on **every** answer the LLM gives,
  not only on rtc questions: the prompt (law shown + table facts) is the source. Trace column `numeros_sem_fonte`
  (plus `cclasstrib`, `rtc_sha`); the chat shows a warning; the quality board lists them ("Percentuais sem fonte")
  and counts answers by route. It is recorded and shown, not gated yet: no baseline can say "may not grow" before
  the first measured runs.
* Golden set: types `rtc_lookup`, `rtc_question`, `rtc_missing` (5 cases, `rtc_question-01` in the dev subset).
  The contract builds its RtcIndex **from the cases' own declarations** (code, group, anchors), so it keeps running
  without a database; lc05 routes the same cases with the live table and reports `rtc_routing.drift` (WARN
  `lc214_eval_rtc_drift`), which catches a table or bridge that moved under the labels.
* The false positives (money, date, CEP, numbers of laws and documents) are router unit tests
  (`tests/test_lc214_router_rtc.py`), not golden cases: as vector phrasings they would enter lc05's metrics.
* CI gate: `scripts/lc214_ci_gate.sh` applies `rtc_schema.sql` to `lambda_ci` and runs rtc02 + rtc03 there,
  reading the live lake's RTC landing (`RTC_LAKE`, read only).
