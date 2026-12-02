"""LC 214 RAG dashboards (ADR 0007): one for HEALTH (is it running, how fast, what did each request do) and one for
QUALITY (are the gates holding, against which floor, and what do real questions say). Few panels on purpose: each one
answers a question an operator acts on. Imported by build_dashboards.py (same helpers, same validator).

Sources: audit.task_run (metrics jsonb: every gate writes its value, its floor and its verdict), audit.pipeline_run,
audit.dq_event, ai.llm_call (one row per LLM request), ai.lc214_trace (one row per answer), Loki job=lambda-pipelines.
"""
from __future__ import annotations

from build_dashboards import (
    Board,
    barchart,
    logs,
    orange_if_positive,
    red_if_positive,
    sql,
    stat,
    status_mappings,
    table,
    text,
    timeseries,
)

TAGS = ["lambda4", "lc214", "rag"]
T = "pipeline = 'lc214'"
VERDICT_COLORS = {"passed": "green", "failed": "red", "up_to_date": "blue", "not_run": "orange",
                  "not_gated": "text", "fingerprint_mismatch": "red", "nunca": "orange"}


def verdict_mappings() -> list[dict]:
    options = {k: {"color": v, "index": i} for i, (k, v) in enumerate(VERDICT_COLORS.items())}
    return [{"type": "value", "options": options}]


def runs_annotation() -> dict:
    return {"name": "lc214_rag runs", "enable": True, "iconColor": "#8AB8FF", "datasource": sql("")["datasource"],
            "target": sql(f"""SELECT started_at AS time, coalesce(finished_at, now()) AS timeend,
                              'lc214 ' || status AS text, status AS tags
                              FROM audit.pipeline_run WHERE {T} AND $__timeFilter(started_at)""")}


def metric_series(task: str, keys: list[str], cast: str = "float") -> dict:
    """One column per metrics key of a task, one row per finished attempt: the time series of a gate."""
    cols = ", ".join(f"(metrics->>'{k}')::{cast} AS \"{k}\"" for k in keys)
    return sql(f"""SELECT finished_at AS time, {cols} FROM audit.task_run
                   WHERE {T} AND task_id = '{task}' AND finished_at IS NOT NULL AND metrics ? '{keys[0]}'
                   AND $__timeFilter(finished_at) ORDER BY 1""", fmt="time_series")


# ----------------------------------------------------------------------------------------------- health
def lc214_health_board() -> dict:
    b = Board("lambda4-lc214-health", "LC 214 · Saúde do RAG",
              "Operação do RAG da LC 214: o DAG lc214_rag rodou? quanto custou cada etapa? o que cada pergunta fez "
              "(rota, contexto, tokens, latência, barreira que recusou)? Fonte: audit.*, ai.llm_call, ai.lc214_trace.",
              TAGS, time_from="now-30d")
    b.annotations.append(runs_annotation())
    b.add(text("Como ler", "**Linha 1** responde *rodou e está em dia?* · **Linha 2** *onde foi o tempo do DAG* · "
               "**Linha 3** *o modelo local aguenta?* (latência, tokens/s, contexto cheio, respostas cortadas) · "
               "**Linha 4** *o que aconteceu com cada pergunta* (um trace por resposta: golden run, CLI e chat). "
               "Qualidade (gates contra baseline) fica no board **LC 214 · Qualidade do RAG**."), 24, 3)

    b.row("1 · Execução do DAG")
    b.add(stat("Último run", sql(f"SELECT status FROM audit.pipeline_run WHERE {T} ORDER BY started_at DESC LIMIT 1"),
               mappings=status_mappings(), color_mode="background"), 4, 4)
    b.add(stat("Desde o último run", sql(f"""SELECT extract(epoch FROM now() - max(started_at)) AS s
                                           FROM audit.pipeline_run WHERE {T}"""), unit="s", decimals=0,
               thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 8 * 86400}],
               desc="Semanal (segunda 06:40). Acima de 8 dias o alerta LC214RagStale dispara (Prometheus, fora do "
                    "Airflow)."), 4, 4)
    b.add(stat("Tasks com falha (último run)", sql(f"""SELECT coalesce(tasks_failed, 0) FROM audit.pipeline_run
                                                     WHERE {T} ORDER BY started_at DESC LIMIT 1"""),
               thresholds=red_if_positive()), 4, 4)
    b.add(stat("Checks BLOCK / WARN falhos (7 d)", sql(f"""SELECT count(*) FILTER (WHERE severity = 'BLOCK') AS block,
                                                         count(*) FILTER (WHERE severity = 'WARN') AS warn
                                                         FROM audit.dq_event WHERE {T} AND status = 'FAIL'
                                                         AND created_at > now() - interval '7 days'"""),
               thresholds=orange_if_positive()), 4, 4)
    b.add(stat("Lei servida / modelos", sql(f"""SELECT metrics->>'law_version' AS lei, metrics->>'embedding_model'
                                             AS embedding, (SELECT metrics->>'gen_model' FROM audit.task_run WHERE {T}
                                             AND task_id = 'preflight' ORDER BY started_at DESC LIMIT 1) AS llm
                                             FROM audit.task_run WHERE {T} AND task_id = 'health_checks'
                                             AND metrics ? 'law_version' ORDER BY started_at DESC LIMIT 1"""),
               text_mode="value_and_name"), 8, 4)
    b.add(table("Último run, task a task", sql(f"""
        SELECT t.task_id AS task, t.status, round(t.duration_s::numeric, 1) AS "duração (s)", t.rows_in, t.rows_out,
               t.metrics->>'skip_reason' AS skip_reason, t.metrics->>'gate_verdict' AS veredito,
               t.warn_count AS warn, t.error_message AS erro
        FROM audit.task_run t
        WHERE t.run_id = (SELECT run_id FROM audit.pipeline_run WHERE {T} ORDER BY started_at DESC LIMIT 1)
        ORDER BY t.started_at"""), status_cols=("status",),
        desc="skip_reason: por que o exit 99. 'Em dia' (up_to_date, source_unchanged, *_up_to_date) vs 'não pôde "
             "rodar' (optional_layer_missing / llm_unavailable = Ollama fora, law_not_loaded, *_not_current). "
             "exit_99 = o script não disse; a mensagem fica em metrics->>'skip_detail'."),
        24, 9)

    b.row("2 · Custo das etapas")
    b.add(timeseries("Duração por task (s)", [sql(f"""SELECT finished_at AS time, task_id AS metric, duration_s AS value
        FROM audit.task_run WHERE {T} AND status IN ('SUCCESS', 'FAILED') AND $__timeFilter(finished_at)
        ORDER BY 1""", fmt="time_series")], unit="s", draw="points", points="always",
        desc="Só execuções que trabalharam (SKIPPED fica de fora). generate_answers domina: CPU, modelo local."), 16, 8)
    b.add(table("Embedding: última carga", sql(f"""SELECT finished_at AS quando, metrics->>'model' AS modelo,
        metrics->>'sync_mode' AS modo, (metrics->>'chunks_inserted')::int AS embedados,
        (metrics->>'embed_rows_per_s')::float AS "chunks/s", (metrics->>'model_load_s')::float AS "load (s)"
        FROM audit.task_run WHERE {T} AND task_id = 'embed_chunks' AND status = 'SUCCESS'
        ORDER BY finished_at DESC LIMIT 5""")), 8, 8)

    b.row("3 · LLM local (ai.llm_call)")
    b.add(timeseries("Latência por chamada (s)", [sql("""SELECT called_at AS time, app || ' · ' || model AS metric,
        latency_ms / 1000.0 AS value FROM ai.llm_call WHERE $__timeFilter(called_at) ORDER BY 1""",
        fmt="time_series")], unit="s", draw="points", points="always",
        desc="CPU only (i7-4771, DDR3): a latência é quase toda avaliação do prompt."), 12, 8)
    b.add(timeseries("Velocidade (tokens/s)", [sql("""SELECT called_at AS time,
        prompt_tokens_reported::float / nullif(prompt_eval_ms, 0) * 1000.0 AS "prompt tok/s",
        completion_tokens::float / nullif(eval_ms, 0) * 1000.0 AS "resposta tok/s"
        FROM ai.llm_call WHERE $__timeFilter(called_at) AND prompt_eval_ms > 0 ORDER BY 1""", fmt="time_series")],
        draw="points", points="always"), 6, 8)
    b.add(stat("Chamadas cortadas / contexto > 90%", sql("""SELECT count(*) FILTER (WHERE done_reason = 'length') AS
        cortadas, count(*) FILTER (WHERE prompt_tokens > 0.9 * num_ctx) AS "contexto cheio"
        FROM ai.llm_call WHERE $__timeFilter(called_at)"""), thresholds=orange_if_positive(),
        desc="Cortada = num_predict atingido (JSON inválido). Contexto cheio = risco de o Ollama descartar o início."),
        6, 8)

    b.row("4 · Requisições (ai.lc214_trace: um trace por resposta)")
    b.add(barchart("Desfecho por origem", sql("""SELECT app || ' · ' || outcome AS desfecho, count(*) AS n
        FROM ai.lc214_trace WHERE $__timeFilter(started_at) GROUP BY 1 ORDER BY 2 DESC"""),
        desc="answered | refusal (barreiras 2-3) | clarify (barreira 1) | structure (rota sql, sem LLM) | error"), 8, 8)
    b.add(barchart("Onde vai o tempo (média, s)", sql("""SELECT app, avg(retrieval_ms) / 1000.0 AS retrieval,
        avg(load_ms) / 1000.0 AS load, avg(prompt_eval_ms) / 1000.0 AS prompt, avg(eval_ms) / 1000.0 AS resposta
        FROM ai.lc214_trace WHERE $__timeFilter(started_at) GROUP BY 1"""), unit="s", x_field="app"), 8, 8)
    b.add(stat("Feedback do chat (👍 / 👎)", sql("""SELECT count(*) FILTER (WHERE feedback > 0) AS positivo,
        count(*) FILTER (WHERE feedback < 0) AS negativo FROM ai.lc214_trace
        WHERE app = 'lc214_chat' AND $__timeFilter(started_at)""")), 8, 8)
    b.add(table("Últimas requisições", sql("""SELECT started_at AS quando, app, route AS rota, outcome AS desfecho,
        refusal_reason AS barreira, round(total_ms / 1000.0, 1) AS "total (s)", prompt_tokens AS tokens,
        round(top1_distance::numeric, 4) AS "dist. top-1", jsonb_array_length(citations) AS "citações",
        feedback, left(question, 90) AS pergunta, trace_id
        FROM ai.lc214_trace WHERE $__timeFilter(started_at) ORDER BY started_at DESC LIMIT 50"""),
        desc="trace_id: SELECT * FROM ai.lc214_trace WHERE trace_id = '...' traz contexto, citações e resposta; "
             "o mesmo id está em ai.llm_call.tags e nos logs (evento lc214_answer)."), 24, 10)
    b.add(logs("Eventos do pipeline lc214 (WARNING+)", '{job="lambda-pipelines", pipeline="lc214"} | json '
               '| level=~"WARNING|ERROR|CRITICAL"'), 24, 8)
    return b.json()


# ----------------------------------------------------------------------------------------------- quality
def lc214_quality_board() -> dict:
    b = Board("lambda4-lc214-quality", "LC 214 · Qualidade do RAG",
              "Os gates do RAG contra as baselines versionadas: retrieval (lc05) e respostas (lc06), cada valor "
              "desenhado com o piso que o julgou; contratos de dados; e o que as perguntas reais dizem.",
              TAGS, time_from="now-90d")
    b.annotations.append(runs_annotation())
    b.add(text("Como decidir", "Um gate **failed** é uma regressão contra a baseline (`eval_baseline.yml`, "
               "`answer_baseline.yml`, revisadas como código): o evento `lc214_eval_regression` / "
               "`lc214_gen_regression` diz grupo, métrica e quantos casos caíram. **Piso** = baseline − 1 caso. "
               "Com ~30 casos, 1 caso ≈ 3 pp: diferenças dentro do intervalo de Wilson (relatório do lc05) são ruído. "
               "**fingerprint_mismatch** = mudou o golden set, o modelo ou o retriever sem reescrever a baseline."),
          24, 3)

    b.row("1 · Os gates estão julgando?")
    for title, task in (("Contrato do golden set", "golden_contract"),
                        ("Gate de retrieval (lc05)", "evaluate_retrieval"),
                        ("Gate de respostas (lc06)", "generate_answers")):
        verdict = ("CASE status WHEN 'SUCCESS' THEN 'passed' WHEN 'FAILED' THEN 'failed' ELSE lower(status) END"
                   if task == "golden_contract" else "coalesce(metrics->>'gate_verdict', lower(status))")
        b.add(stat(title, sql(f"""SELECT {verdict} AS veredito FROM audit.task_run WHERE {T} AND task_id = '{task}'
                                 AND finished_at IS NOT NULL ORDER BY finished_at DESC LIMIT 1"""),
                   mappings=verdict_mappings(), color_mode="background"), 5, 4)
    b.add(stat("Dias desde o último veredito", sql(f"""SELECT
        extract(epoch FROM now() - max(finished_at) FILTER (WHERE task_id = 'evaluate_retrieval'
            AND metrics->>'gate_verdict' IN ('passed', 'failed'))) / 86400 AS retrieval,
        extract(epoch FROM now() - max(finished_at) FILTER (WHERE task_id = 'generate_answers'
            AND metrics->>'gate_verdict' IN ('passed', 'failed', 'up_to_date'))) / 86400 AS respostas
        FROM audit.task_run WHERE {T}"""), decimals=1,
        thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 8}],
        desc="Liveness (check WARN lc214.*_gate_liveness): um gate pulado não pode parecer verde."), 9, 4)

    b.row("2 · Retrieval: valor × piso (lc05, audit.task_run.metrics)")
    for g in ("fiscal", "formal"):
        b.add(timeseries(f"success@k {g}", [metric_series("evaluate_retrieval", [f"{g}_success_at_k",
                                                                                 f"floor_{g}_success_at_k"])],
                         unit="percentunit", draw="line", points="always",
                         desc=f"Pergunta {'como o auditor pergunta' if g == 'fiscal' else 'na redação da lei'}: "
                              "todos os dispositivos esperados no top-k."), 6, 7)
    for g in ("fiscal", "formal"):
        b.add(timeseries(f"context recall {g}", [metric_series("evaluate_retrieval", [f"{g}_context_recall",
                                                                                      f"floor_{g}_context_recall"])],
                         unit="percentunit", points="always", desc="O que o LLM de fato lê (small-to-big)."), 6, 7)

    b.row("3 · Respostas: valor × piso (lc06)")
    b.add(timeseries("Respostas mostradas onde havia resposta", [metric_series(
        "generate_answers", ["fiscal_answered", "floor_fiscal_answered", "formal_answered", "floor_formal_answered"])],
        points="always", desc="`answered` (lambda4): um modelo que recusa tudo zera aqui — o colapso de recusa "
                              "falha o gate qualquer que seja a tolerância."), 8, 7)
    b.add(timeseries("Refusal accuracy", [metric_series(
        "generate_answers", ["fiscal_refusal_accuracy", "floor_fiscal_refusal_accuracy", "formal_refusal_accuracy",
                             "floor_formal_refusal_accuracy"])], unit="percentunit", points="always"), 8, 7)
    b.add(timeseries("Respostas inventadas (false answers) × teto", [metric_series(
        "generate_answers", ["fiscal_false_answers", "ceiling_fiscal_false_answers", "formal_false_answers",
                             "ceiling_formal_false_answers"])], points="always",
        desc="Resposta mostrada para pergunta sem resposta na lei: tolerância zero."), 8, 7)

    b.row("4 · Contratos de dados (audit.dq_event)")
    b.add(table("Último resultado de cada check", sql(f"""
        SELECT DISTINCT ON (check_name) check_name AS "check", severity, status, observed, threshold,
               created_at AS quando, message
        FROM audit.dq_event WHERE {T} ORDER BY check_name, created_at DESC"""), status_cols=("status", "severity"),
        desc="BLOCK para o DAG antes dos gates (paridade por hash, versão única); WARN vigia os próprios controles."),
        16, 9)
    b.add(timeseries("Volume do corpus", [sql(f"""SELECT finished_at AS time, task_id AS metric, rows_out AS value
        FROM audit.task_run WHERE {T} AND task_id IN ('parse_dispositivos', 'build_chunks') AND status = 'SUCCESS'
        AND $__timeFilter(finished_at) ORDER BY 1""", fmt="time_series")], draw="points", points="always",
        desc="Dispositivos (lc02) e chunks (lc03) por versão da lei."), 8, 9)

    b.row("5 · Sinais das perguntas reais (chat e CLI)")
    b.add(timeseries("Taxa de recusa por dia", [sql("""SELECT date_trunc('day', started_at) AS time, app AS metric,
        avg(CASE WHEN outcome IN ('refusal', 'clarify') THEN 1.0 ELSE 0.0 END) AS value FROM ai.lc214_trace
        WHERE $__timeFilter(started_at) AND outcome <> 'error' GROUP BY 1, 2 ORDER BY 1""", fmt="time_series")],
        unit="percentunit", draw="bars", desc="Fora do golden set ninguém rotulou a resposta certa: a taxa de recusa "
                                             "e o feedback são os sinais disponíveis."), 12, 8)
    b.add(table("Distância top-1 por desfecho", sql("""SELECT outcome AS desfecho, count(*) AS n,
        round(min(top1_distance)::numeric, 4) AS min,
        round((percentile_cont(0.5) WITHIN GROUP (ORDER BY top1_distance))::numeric, 4) AS mediana,
        round(max(top1_distance)::numeric, 4) AS max FROM ai.lc214_trace
        WHERE $__timeFilter(started_at) AND top1_distance IS NOT NULL GROUP BY 1 ORDER BY 1"""),
        desc="O dado para um limiar de abstenção: só serve se as recusas corretas ficarem acima das respostas."),
        12, 8)
    b.add(barchart("Desfecho por rota", sql("""SELECT coalesce(route, '?') || ' · ' || outcome AS desfecho,
        count(*) AS n FROM ai.lc214_trace WHERE $__timeFilter(started_at) GROUP BY 1 ORDER BY 2 DESC"""),
        desc="rtc · classification = consulta à tabela cClassTrib sem LLM; rtc · answered = pergunta sobre um código "
             "respondida com a lei (ADR 0010)."), 12, 7)
    b.add(table("Percentuais sem fonte", sql("""SELECT started_at AS quando, route AS rota,
        array_to_string(cclasstrib, ', ') AS cclasstrib, array_to_string(numeros_sem_fonte, ', ') AS percentuais,
        left(question, 90) AS pergunta, left(rtc_sha, 12) AS tabela, trace_id FROM ai.lc214_trace
        WHERE numeros_sem_fonte IS NOT NULL AND $__timeFilter(started_at) ORDER BY started_at DESC LIMIT 30"""),
        desc="Percentual na resposta que nem a lei mostrada nem os fatos da tabela trazem: o erro mais caro para um "
             "auditor. Deve ficar vazio."), 12, 7)
    b.add(table("Respostas com 👎", sql("""SELECT started_at AS quando, route AS rota, outcome AS desfecho,
        left(question, 100) AS pergunta, feedback_note AS nota, trace_id FROM ai.lc214_trace
        WHERE feedback < 0 AND $__timeFilter(started_at) ORDER BY started_at DESC LIMIT 30"""),
        desc="Candidatas a caso novo no golden set (com rótulo, data e fonte)."), 24, 7)
    return b.json()
