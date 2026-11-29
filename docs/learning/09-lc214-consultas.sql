-- Relatório 09 · LC 214 RAG — consultas para explorar o projeto (DBeaver, psql -d lambda, ou Grafana Explore).
-- Organizadas pelas três faixas: (A) RAG = o dado e o serviço, (B) observabilidade do pipeline, (C) qualidade (DQ) do RAG.
-- Todas são SELECT: podem rodar como dbeaver_ro / grafana_ro.

-- =====================================================================================================================
-- A · RAG — o dado servido
-- =====================================================================================================================

-- A1. A lei servida: quantos dispositivos por tipo e status (lc02 -> lc04_load)
SELECT tipo, status, count(*) FROM ai.lc214_dispositivo GROUP BY 1, 2 ORDER BY 1, 2;

-- A2. Um artigo inteiro, como o LLM o recebe (small-to-big: o artigo é a unidade de citação)
SELECT header, texto FROM ai.lc214_artigo WHERE art = '6';

-- A3. A árvore de um artigo: caput, parágrafos, incisos, alíneas (ids = a chave de citação)
SELECT dispositivo_id, rotulo, status, left(texto, 90) AS texto
FROM ai.lc214_dispositivo WHERE art_id = 'lc214-2025:art-6' ORDER BY ordem;

-- A4. Os chunks (o que foi vetorizado): tipo, tamanho em tokens, quais dispositivos carregam
SELECT kind, count(*), round(avg(n_tokens)) AS tokens_medio, max(n_tokens) AS tokens_max, max(embedding_model) AS modelo
FROM ai.lc214_chunk GROUP BY 1 ORDER BY 2 DESC;

-- A5. Busca vetorial "na mão": os 5 chunks mais próximos do chunk de um artigo (distância de cosseno, busca exata)
SELECT c2.art_id, c2.kind, round((c1.embedding <=> c2.embedding)::numeric, 4) AS distancia, left(c2.texto, 80)
FROM ai.lc214_chunk c1, ai.lc214_chunk c2
WHERE c1.art_id = 'lc214-2025:art-251' AND c1.parte = 1
ORDER BY c1.embedding <=> c2.embedding LIMIT 5;

-- A6. Dispositivos alterados por lei posterior (o que mudou entre versões do PDF da Câmara)
SELECT jsonb_array_elements_text(alterado_por) AS lei, count(*) FROM ai.lc214_dispositivo GROUP BY 1 ORDER BY 2 DESC;

-- A7. Classe tributária: cClassTrib oficial -> dispositivos da LC 214 (a ponte, rtc03)
SELECT cclasstrib, left(cclasstrib_descricao, 50) AS descricao, referencia, outcome, rotulo, texto_check
FROM rtc.br_cclasstrib_lc214 ORDER BY cclasstrib LIMIT 20;

-- A8. Explicações geradas por cClassTrib (rtc04, LLM local): o que já foi explicado e com que fontes
SELECT cclasstrib, grupo_tributo, outcome, fontes, left(explicacao, 120) AS explicacao, model
FROM ai.rtc_cclasstrib_explicacao WHERE NOT pendente AND outcome IS NOT NULL ORDER BY generated_at DESC LIMIT 10;

-- =====================================================================================================================
-- B · Observabilidade do pipeline — o pipeline conta o que aconteceu com ele
-- =====================================================================================================================

-- B1. Os últimos runs do DAG lc214_rag (audit.pipeline_run: um por DAG run ou execução manual)
SELECT run_id, status, started_at, round(duration_s) AS seg, tasks_total, tasks_ok, tasks_failed, warn_count
FROM audit.pipeline_run WHERE pipeline = 'lc214' ORDER BY started_at DESC LIMIT 10;

-- B2. Um run, task a task: status, duração, volumes e POR QUE pulou (skip_reason) ou o que o gate decidiu
SELECT task_id, layer, status, round(duration_s, 1) AS seg, rows_in, rows_out,
       metrics->>'skip_reason' AS skip_reason, metrics->>'gate_verdict' AS veredito, error_message
FROM audit.task_run
WHERE run_id = (SELECT run_id FROM audit.pipeline_run WHERE pipeline = 'lc214' ORDER BY started_at DESC LIMIT 1)
ORDER BY started_at;

-- B3. Os experimentos de modelo (sweeps) também são runs observáveis
SELECT run_id, task_id, status, round(duration_s) AS seg, metrics->>'model' AS modelo_embedding,
       metrics->>'embed_rows_per_s' AS chunks_por_s, metrics->>'fiscal_success_at_k' AS fiscal_s5,
       metrics->>'formal_success_at_k' AS formal_s5
FROM audit.task_run WHERE run_id LIKE 'manual__lc214_sweep%' ORDER BY started_at;

-- B4. Cada chamada ao LLM (ai.llm_call): tokens reportados pelo Ollama, latência e onde foi o tempo
SELECT called_at, app, model, route, prompt_tokens, completion_tokens, latency_ms / 1000.0 AS seg,
       round(prompt_tokens_reported::numeric / nullif(prompt_eval_ms, 0) * 1000, 1) AS prompt_tok_s,
       round(completion_tokens::numeric / nullif(eval_ms, 0) * 1000, 1) AS resposta_tok_s, tags->>'outcome' AS desfecho
FROM ai.llm_call ORDER BY called_at DESC LIMIT 20;

-- B5. Comparar modelos de geração (o sweep de LLM) pelas chamadas registradas
SELECT model, count(*) AS chamadas, round(avg(latency_ms) / 1000.0) AS seg_medio,
       round(avg(prompt_tokens_reported::numeric / nullif(prompt_eval_ms, 0) * 1000), 1) AS prompt_tok_s,
       round(avg(completion_tokens::numeric / nullif(eval_ms, 0) * 1000), 1) AS resposta_tok_s
FROM ai.llm_call WHERE app = 'lc214_generate' GROUP BY 1 ORDER BY 3;

-- B6. O trace de UMA resposta: o que explica por que ela saiu assim (rota, contexto, tokens, tempo, barreira)
SELECT started_at, app, route, outcome, refusal_reason, context_art_ids, hit_chunk_ids, top1_distance,
       prompt_tokens, retrieval_ms, load_ms, prompt_eval_ms, eval_ms, total_ms, citations, answer, trace_id
FROM ai.lc214_trace ORDER BY started_at DESC LIMIT 1;

-- B7. Logs estruturados do pipeline espelhados no audit (o mesmo evento vai para o Loki)
SELECT ts, level, task_id, event, left(message, 120) AS mensagem
FROM audit.log_event WHERE pipeline = 'lc214' AND level IN ('WARNING', 'ERROR') ORDER BY ts DESC LIMIT 20;

-- =====================================================================================================================
-- C · Qualidade de dados (DQ) do RAG — o que impede dado ou modelo errado de seguir adiante
-- =====================================================================================================================

-- C1. O último resultado de cada check (BLOCK para o DAG; WARN registra e alerta)
SELECT DISTINCT ON (check_name) check_name, severity, status, observed, threshold, created_at, message
FROM audit.dq_event WHERE pipeline = 'lc214' ORDER BY check_name, created_at DESC;

-- C2. Os gates ao longo do tempo: valor medido x piso que o julgou (o que o board de qualidade desenha)
SELECT finished_at, metrics->>'gate_verdict' AS veredito,
       metrics->>'fiscal_success_at_k' AS fiscal, metrics->>'floor_fiscal_success_at_k' AS piso_fiscal,
       metrics->>'formal_success_at_k' AS formal, metrics->>'floor_formal_success_at_k' AS piso_formal
FROM audit.task_run WHERE pipeline IN ('lc214', 'lc214_ci') AND task_id = 'evaluate_retrieval' AND finished_at IS NOT NULL
ORDER BY finished_at DESC LIMIT 10;

-- C3. O gate de respostas: acertos, respostas mostradas, inventadas, contra a baseline
SELECT finished_at, run_id, metrics->>'gate_verdict' AS veredito, metrics->>'fiscal_refusal_accuracy' AS fiscal_acc,
       metrics->>'fiscal_answered' AS fiscal_respondidas, metrics->>'fiscal_false_answers' AS fiscal_inventadas,
       metrics->>'formal_refusal_accuracy' AS formal_acc, metrics->>'formal_answered' AS formal_respondidas
FROM audit.task_run WHERE pipeline = 'lc214' AND task_id = 'generate_answers' AND status = 'SUCCESS'
ORDER BY finished_at DESC LIMIT 10;

-- C4. Por que as respostas foram recusadas (as três barreiras), por origem
SELECT app, outcome, refusal_reason, count(*) FROM ai.lc214_trace GROUP BY 1, 2, 3 ORDER BY 1, 4 DESC;

-- C5. O sinal de abstenção: distância top-1 de respostas x recusas (só serve se as recusas ficarem acima)
SELECT outcome, count(*), round(min(top1_distance)::numeric, 4) AS min,
       round((percentile_cont(0.5) WITHIN GROUP (ORDER BY top1_distance))::numeric, 4) AS mediana,
       round(max(top1_distance)::numeric, 4) AS max
FROM ai.lc214_trace WHERE top1_distance IS NOT NULL GROUP BY 1;

-- C6. Feedback do chat: respostas com 👎 são candidatas a caso novo no golden set
SELECT started_at, question, outcome, feedback, feedback_note, trace_id FROM ai.lc214_trace
WHERE feedback IS NOT NULL ORDER BY started_at DESC;

-- C7. A ponte RTC: quanto da fundamentação legal da Receita resolve para a lei servida
SELECT outcome, texto_check, count(*) FROM ai.rtc_lc214_fundamento GROUP BY 1, 2 ORDER BY 3 DESC;
