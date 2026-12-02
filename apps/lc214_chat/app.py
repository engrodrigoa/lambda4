"""
Lambda4 · LC 214 — conversa com a lei (Streamlit). The chat layer of the LC 214 RAG (ADR 0007, decision 7).

    HF_HOME=/mnt/datalake/models/hf ~/.envs/env-ai/bin/streamlit run apps/lc214_chat/app.py --server.port 8502
    sudo systemctl start lc214-chat          (infra/systemd/lc214-chat.service, http://localhost:8502)

Every question goes through the SAME code as the pipeline's answer gate: lc06_generate.answer() -> router ->
retriever (exact cosine search on pgvector) -> the local LLM (Ollama, JSON Schema) -> the three barriers -> citations
resolved against the context. Nothing here decides what is an answer: the gate that judges the golden set judges this.

Each question is answered on its own (the router reads citations per question; a follow-up that says "e o § 2º?"
without the article is routed to `clarify`, never guessed from the previous turn). The history is shown, not sent.
Every answer writes one ai.lc214_trace row (app lc214_chat, session_id, turn) and one ai.llm_call row; 👍/👎 is
stored on the trace and shows up in Grafana 'LC 214 · Qualidade do RAG' (candidates for the golden set).

The local model on this CPU (ADR 0008) takes minutes to load and answers one request at a time, so the page:
- loads the embedding model in the background when the process serves its first page, and warms the LLM when a
  conversation opens and it is not in memory (LC214_CHAT_PREWARM=0 turns that off), and keeps it
  loaded 30 min after each call (LC214_GEN_KEEP_ALIVE; the pipelines keep their 10 min);
- sends one question at a time through a process-wide gate (logic.Gate): a second question waits in a visible
  queue, its HTTP timeout starts when the model is free, and the wait is recorded (ai.lc214_trace.queue_ms);
- tells "Ollama is down" apart from "Ollama did not reply in time" (gen.LLMTimeout).
"""
from __future__ import annotations

import os
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import streamlit as st

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))
os.environ.setdefault("HF_HOME", "/mnt/datalake/models/hf")
os.environ.setdefault("HF_HUB_OFFLINE", "1")
os.environ.setdefault("TOKENIZERS_PARALLELISM", "false")
os.environ.setdefault("LC214_GEN_KEEP_ALIVE", "30m")      # a reader asks again within minutes; a reload costs ~4 min

import logic  # noqa: E402

from pipelines.commons.ai.embeddings import MODEL_NAME, encode_query, load_model  # noqa: E402
from pipelines.lc214 import lc06_generate as gen  # noqa: E402
from pipelines.lc214 import retriever as rt  # noqa: E402
from pipelines.lc214 import trace as tr  # noqa: E402
from pipelines.lc214.router import Index, route  # noqa: E402
from pipelines.rtc import panel  # noqa: E402
from pipelines.rtc import serving as rtc_serving  # noqa: E402

st.set_page_config(page_title="LC 214 · conversa com a lei · Lambda4", page_icon="⚖️", layout="wide")
st.markdown("""
<style>
.block-container { padding-top: 1.6rem; max-width: 1200px; }
.lc-meta { color: #8888a0; font-size: .8rem; }
.lc-badge { display:inline-block; padding: 1px 8px; border-radius: 10px; font-size: .75rem; margin-right: 6px;
            border: 1px solid currentColor; }
</style>""", unsafe_allow_html=True)

WARMING = "carga do modelo (pré-aquecimento)"
EXAMPLES = [
    "Quais operações com bens imóveis estão sujeitas ao IBS e à CBS?",
    "o art. 6º se aplica a transferência entre filiais?",
    "Qual é o prazo para recolhimento do IBS?",
    "art. 138",
    "o que é a cClassTrib 200032?",
]


# --------------------------------------------------------------------------- resources (once per process)
@st.cache_resource
def _embedding_future():
    """bge-m3 loads from the USB disk in ~1.5 min: start it when the process serves its first page, not when the first
    question arrives (plain function in a worker thread: no Streamlit call off the script thread)."""
    return ThreadPoolExecutor(max_workers=1, thread_name_prefix="lc214-chat-embed").submit(load_model)


def embedding_model():
    future = _embedding_future()
    if not future.done():
        with st.spinner("Carregando o modelo de embedding…"):
            return future.result()
    return future.result()


@st.cache_resource
def llm():
    client = gen.OllamaClient()
    client.digest()
    return client


@st.cache_resource
def llm_gate() -> logic.Gate:
    return logic.Gate()


def warm_in_background() -> None:
    """Load the model while the reader types (once per new conversation, only when it is not in memory and nothing
    else holds it): the first question then pays no load. Best-effort: a failure here shows up on the first question."""
    if os.getenv("LC214_CHAT_PREWARM", "1").strip().lower() in ("0", "false", "no", "off"):
        return
    try:
        client, gate = llm(), llm_gate()
        if gate.busy() or client.loaded():
            return
    except Exception:  # noqa: BLE001 - Ollama down: the sidebar and the first question say so
        return

    def run() -> None:
        try:
            with gate.hold(WARMING, max_wait_s=0):
                client.warm()
        except Exception:  # noqa: BLE001 - busy (another session warms it) or down
            pass

    threading.Thread(target=run, name="lc214-chat-warm", daemon=True).start()


def model_status() -> str:
    """One line for the sidebar: whether the next question pays the model load."""
    busy = llm_gate().busy()
    if busy:
        return f"⏳ ocupado: {busy[0]} (há {busy[1]:.0f}s)"
    try:
        return "🟢 na memória: a próxima pergunta não espera carga" if llm().loaded() else \
            "⚪ fora da memória: a 1ª pergunta carrega o modelo (~4 min)"
    except gen.GenError as exc:
        return f"🔴 Ollama indisponível: {exc}"


def connect():
    from pipelines.commons.ai.db import get_pg_connection

    conn = get_pg_connection(application_name="lambda4-lc214-chat")
    conn.autocommit = True                     # read-only questions: no idle transaction against lc04's upsert
    return conn


@st.cache_data(ttl=600)
def law_facts() -> dict:
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT left(source_sha256, 12), count(*) FROM ai.lc214_dispositivo GROUP BY 1")
            law = cur.fetchone() or ("—", 0)
            cur.execute("SELECT count(*), max(embedding_model) FROM ai.lc214_chunk")
            chunks = cur.fetchone()
        return {"law": law[0], "provisions": law[1], "chunks": chunks[0], "embedding": chunks[1]}
    finally:
        conn.close()


@st.cache_data(ttl=600)
def provision_text(pid: str) -> str:
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT rotulo, texto, status FROM ai.lc214_dispositivo WHERE dispositivo_id = %s", (pid,))
            row = cur.fetchone()
        return f"**{row[0]}** ({row[2]}) — {logic.md_escape(row[1])}" if row else "(dispositivo não encontrado)"
    finally:
        conn.close()


@st.cache_data(ttl=600)
def rtc_bridge() -> list[dict]:
    """The current cClassTrib with an LC 214 provision behind them (ADR 0010, level 1); [] if the RTC is not there."""
    conn = connect()
    try:
        with conn.cursor() as cur:
            return panel.bridge_rows(cur)
    finally:
        conn.close()


@st.cache_resource(ttl=600)
def rtc_table():
    """The official cClassTrib table for the route rtc (ADR 0010, level 2); None when the RTC is not loaded."""
    conn = connect()
    try:
        with conn.cursor() as cur:
            return rtc_serving.load(cur)
    finally:
        conn.close()


def rtc_or_none():
    try:
        return rtc_table()
    except Exception as exc:  # noqa: BLE001 - without the table the RAG answers as before ADR 0010 (not cached)
        print(f"lc214-chat: rtc table unavailable: {type(exc).__name__}: {exc}", file=sys.stderr)
        return None


def rtc_classes(cited: list[str]) -> dict:
    try:
        items = panel.panel(cited, rtc_bridge()) if cited else []
    except Exception as exc:  # noqa: BLE001 - the panel is an extra: never break an answer (errors are not cached)
        print(f"lc214-chat: rtc panel unavailable: {type(exc).__name__}: {exc}", file=sys.stderr)
        items = []
    return {"lines": [panel.item_markdown(i) for i in items], "codes": [i.cclasstrib for i in items],
            "rtc_sha": next((i.rtc_sha for i in items if i.rtc_sha), None)}


def ask(question: str, turn: int, show_context: bool, on_wait=None) -> dict:
    model = embedding_model()
    client = logic.GatedLLM(llm(), llm_gate(), "outra pergunta", on_wait, max_wait_s=gen.TIMEOUT_S + 60)
    table = rtc_or_none()
    conn = connect()
    t0 = time.monotonic()
    try:
        with conn.cursor() as cur:
            store = rt.PgStore(cur)
            a = gen.answer(question, store, lambda q: encode_query(model, q), client, index=Index(store.ids()),
                           app="lc214_chat", trace={"session_id": st.session_state.session_id, "turn": turn},
                           rtc=table)
            context = rt.retrieve(question, store, lambda q: encode_query(model, q),
                                  rtc=table.index if table else None).context() if show_context else None
            citations = logic.cited(a.counted) if a.answerable else []
            # what the reader verifies: the cited provisions, or the looked-up ones (sql route: no LLM, no citations)
            shown = [c["id"] for c in citations] or (route(question, Index(store.ids())).anchors
                                                     if a.route == "sql" else [])
    finally:
        conn.close()
    trace_id = last_trace_id(st.session_state.session_id, turn)
    return {
        "question": question, "answer": a.answer,
        "outcome": logic.outcome_of(a.route, a.answerable, a.refusal, a.intent),
        "codes": a.codes, "rtc_sha": a.rtc_sha, "numbers": a.numbers_without_source,
        # a question about a code: the table's facts the model read, shown as a card (lookups show them as the answer)
        "rtc_facts": table.facts_block(a.codes, question) if table and a.codes and a.intent == "question" else None,
        "refusal": a.refusal, "route": a.route, "citations": citations, "classes": rtc_classes(shown),
        "dropped": logic.dropped(a.counted), "blocks": a.blocks, "model_said": a.reply_answer,
        "timing": logic.Timing(None, a.load_s, a.prompt_eval_s, a.eval_s, round(time.monotonic() - t0, 1),
                               a.queue_s),
        "tokens": (a.prompt_eval_count, a.eval_count), "trace_id": trace_id, "context": context,
    }


def last_trace_id(session_id: str, turn: int) -> str | None:
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT trace_id::text FROM ai.lc214_trace WHERE session_id = %s AND turn = %s "
                        "ORDER BY started_at DESC LIMIT 1", (session_id, turn))
            row = cur.fetchone()
        return row[0] if row else None
    finally:
        conn.close()


# --------------------------------------------------------------------------- page
if "session_id" not in st.session_state:
    st.session_state.session_id = f"chat-{uuid.uuid4().hex[:12]}"
    st.session_state.turns = []
    _embedding_future()                        # starts loading the embedding model (once per process)
    warm_in_background()

with st.sidebar:
    st.subheader("⚖️ LC 214/2025")
    try:
        facts = law_facts()
        st.caption(f"Versão da lei **{facts['law']}** · {facts['provisions']:,} dispositivos · "
                   f"{facts['chunks']} chunks")
        st.caption(f"Embedding: `{facts['embedding']}`")
        if table := rtc_or_none():
            st.caption(f"Tabela cClassTrib **{(table.rtc_sha or '?')[:12]}** · {len(table.index)} códigos vigentes")
    except Exception as exc:  # noqa: BLE001 - the page must say why it cannot answer
        st.error(f"Postgres indisponível: {exc}")
    st.caption(f"LLM: `{gen.GEN_MODEL}` (Ollama, CPU) · prompt `{gen.prompt_spec().name}`")
    st.caption(f"Modelo: {model_status()}")
    show_context = st.toggle("Mostrar o contexto enviado ao modelo", value=False)
    st.divider()
    st.markdown("**Como funciona**\n\n1. O roteador lê citações (\"art. 6º, § 2º\"): citação pura vira consulta "
                "direta ao texto, sem LLM.\n2. Pergunta aberta: busca vetorial exata no pgvector, artigo inteiro no "
                "contexto.\n3. O modelo responde em JSON com citações; só aparece o que cita um dispositivo **que "
                "estava no contexto**. Senão: *não consta*.\n4. Um código cClassTrib (\"200032\") traz a tabela "
                "oficial da Receita: consulta direta, ou pergunta com os dispositivos que a tabela indica como "
                "âncoras.")
    st.caption(f"Sessão `{st.session_state.session_id}` · cada resposta gera um trace (Grafana: LC 214 · Saúde)")
    if st.session_state.turns:
        st.download_button("Baixar a conversa (.md)", logic.history_markdown(st.session_state.turns),
                           file_name=f"{st.session_state.session_id}.md", mime="text/markdown")
    if MODEL_NAME and st.button("Nova conversa"):
        st.session_state.clear()
        st.rerun()

st.title("Conversa com a LC 214/2025")
st.markdown('<div class="lc-meta">IBS, CBS e Imposto Seletivo · respostas só com base no texto da lei, com o '
            'dispositivo que sustenta cada afirmação · laboratório de estudo, não é orientação tributária</div>',
            unsafe_allow_html=True)


def render(t: dict, i: int) -> None:
    label, color = logic.OUTCOME_LABEL.get(t["outcome"], (t["outcome"], "gray"))
    st.markdown(f'<span class="lc-badge" style="color:{color}">{label}</span>'
                f'<span class="lc-meta">{logic.meta_line(t["route"], t["timing"])}</span>', unsafe_allow_html=True)
    st.markdown(logic.law_markdown(t["answer"]) if t["outcome"] in logic.LINE_OUTCOMES
                else logic.md_escape(t["answer"]))
    if t.get("numbers"):
        st.warning(logic.numbers_warning(t["numbers"]))
    if t.get("rtc_facts"):
        with st.expander(logic.rtc_card_title(t.get("codes") or [], t.get("rtc_sha"))):
            st.markdown(logic.law_markdown(t["rtc_facts"]))
    if t["outcome"] == "refusal" and t.get("refusal"):
        st.caption("Por quê: " + logic.REFUSAL_EXPLAINED.get(t["refusal"], t["refusal"])
                   + (f" — o modelo disse: “{t['model_said']}”" if t.get("model_said") else ""))
    if t["citations"]:
        with st.expander(f"Fundamentos ({len(t['citations'])}) — confira no texto da lei"):
            for c in t["citations"]:
                st.markdown(provision_text(c["id"]))
    classes = t.get("classes") or {}
    if classes.get("lines"):
        with st.expander(f"Classificações tributárias (cClassTrib) que se apoiam nestes dispositivos "
                         f"({len(classes['lines'])})"):
            st.caption("Tabela oficial da Receita (cClassTrib"
                       + (f", versão {classes['rtc_sha'][:12]}" if classes.get("rtc_sha") else "")
                       + ") lida pela ponte RTC → LC 214, por SQL: não faz parte da resposta do modelo.")
            for line in classes["lines"]:
                st.markdown(line)
    if t["dropped"]:
        st.caption("Citações descartadas pela barreira: " + "; ".join(t["dropped"]))
    if t.get("context"):
        with st.expander("Contexto enviado ao modelo"):
            st.text(t["context"])
    cols = st.columns([1, 1, 8])
    if t.get("trace_id"):
        if cols[0].button("👍", key=f"up{i}"):
            tr.set_feedback(t["trace_id"], 1)
            st.toast("Obrigado: registrado no trace")
        if cols[1].button("👎", key=f"down{i}"):
            tr.set_feedback(t["trace_id"], -1)
            st.toast("Registrado: aparece no board de qualidade como candidata ao golden set")
        cols[2].markdown(f'<span class="lc-meta">trace {t["trace_id"]}</span>', unsafe_allow_html=True)


for i, t in enumerate(st.session_state.turns):
    with st.chat_message("user"):
        st.markdown(t["question"])
    with st.chat_message("assistant"):
        render(t, i)

if not st.session_state.turns:
    st.caption("Exemplos:")
    for ex, col in zip(EXAMPLES, st.columns(len(EXAMPLES)), strict=True):
        if col.button(ex, use_container_width=True):
            st.session_state.pending = ex
            st.rerun()

question = st.chat_input("Pergunte sobre a LC 214/2025 (ex.: o art. 6º se aplica a transferência entre filiais?)")
question = question or st.session_state.pop("pending", None)
if question:
    with st.chat_message("user"):
        st.markdown(question)
    with st.chat_message("assistant"):
        queue = st.empty()

        def on_wait(waited: float, holder: str, held: float) -> None:
            queue.info(f"Na fila: o modelo local responde uma pergunta por vez. Em andamento: {holder} (há "
                       f"{held:.0f}s). Sua pergunta espera há {waited:.0f}s e sai daqui sozinha.")

        def retry() -> None:
            st.session_state.pending = question

        with st.spinner("Buscando na lei e consultando o modelo local (CPU: alguns minutos)…"):
            try:
                turn = ask(question, len(st.session_state.turns) + 1, show_context, on_wait)
            except gen.LLMTimeout as exc:
                queue.empty()
                st.warning(f"O modelo não respondeu em {exc.fields.get('timeout_s')}s. O Ollama está no ar, mas "
                           "ocupado (outra chamada, por exemplo uma DAG) ou ainda carregando o modelo; nada foi "
                           "perdido no lado da lei. Tente de novo em alguns minutos.")
                st.button("Perguntar de novo", on_click=retry)
                st.stop()
            except logic.GateBusy:
                queue.empty()
                st.warning("Outra pergunta segurou o modelo por tempo demais. Tente de novo em alguns minutos.")
                st.button("Perguntar de novo", on_click=retry)
                st.stop()
            except gen.LLMUnavailable as exc:
                queue.empty()
                st.error(f"Ollama fora do ar: {exc}")
                st.stop()
            except Exception as exc:  # noqa: BLE001
                queue.empty()
                st.error(f"Falhou: {type(exc).__name__}: {exc}")
                st.stop()
        queue.empty()
        st.session_state.turns.append(turn)
        render(turn, len(st.session_state.turns) - 1)
