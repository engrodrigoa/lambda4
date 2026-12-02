# 10 · LC 214 RAG — lambda4 × datalabs: o que cada um prova, quanto tempo leva e o que levar para o portfólio

> Material de constatação (2026-11-29). Nada aqui foi alterado no datalabs: é a leitura do `master` dele
> (`0348c58`, PR #40) contra o lambda4 (`a05b4f6`, PR #10). Decidir amanhã o que vira trabalho.

## 0. Em uma frase

O datalabs já tem o **código** de quase tudo que importa (gates, baselines, barreiras, replay do Ollama), mas o
**CI dele não executa o RAG**: nenhum teste de banco do LC 214, nenhum lc05, nenhum lc06. O lambda4 fechou essa
lacuna com um runner self-hosted porque escolheu modelos grandes. **O datalabs não precisa do runner:** com o
e5-small, o gate de retrieval cabe no runner hospedado do GitHub em poucos minutos. A lacuna de **modelo** faz
sentido. A lacuna de **CI** não.

## 1. Os dois projetos, lado a lado

| | datalabs (portfólio) | lambda4 (laboratório) |
|---|---|---|
| Objetivo | provar, de forma reproduzível, numa máquina qualquer | profundidade e escala, usando a máquina inteira |
| Onde roda | Docker Compose; laptop Windows + WSL (8 GB, 4→8 threads) | systemd nativo; i7 8 threads, 32 GB DDR3 |
| Embedding | `intfloat/multilingual-e5-small` (118 M, 384 dims) | `BAAI/bge-m3` (568 M, 1024 dims), ADR 0008 |
| LLM | `qwen2.5:3b` (1,9 GB) | `gemma4:26b-a4b-it-qat` (MoE, 4 B ativos, 15 GB) |
| Orquestração | `dag_rag_lc214` (seg 06:40), `dag_rtc_ref`, `dag_rtc_explain` | `lc214_rag` (seg 06:40), `rtc_ref` (diário ou asset) |
| CI | `ci.yml`: 4 jobs hospedados, ~2 min, **sem RAG** | `lc214-gate.yml`: `unit` hospedado + `gate` self-hosted |

## 2. Swimlanes: o que existe em cada um

Três faixas, as mesmas do guia 09: **RAG** (o dado e o serviço), **observabilidade do pipeline** (o pipeline conta
o que aconteceu com ele) e **DQ do RAG** (o que impede dado ou modelo errado de seguir). A quarta faixa,
**CI/CD**, é onde está a lacuna.

Legenda: ✅ existe e roda · 🟡 existe em parte, ou só fora do CI · ❌ não existe.

### 2.1 Faixa RAG

| Etapa | datalabs | lambda4 | Diferença |
|---|---|---|---|
| lc01 PDF da Câmara, contrato estrutural, sha256 | ✅ | ✅ | igual (portado) |
| lc02 um registro por dispositivo, invariantes I1–I5 | ✅ | ✅ | igual |
| lc03 chunks small-to-big ≤ 512 tokens | ✅ | ✅ | lambda4 fixa o tokenizer (`LC214_CHUNK_TOKENIZER`) para trocar o modelo sem trocar os chunks |
| lc04 load (upsert + órfãos) e embed por diferença | ✅ | ✅ | lambda4 redimensiona a coluna vetorial e checa a janela do modelo (`embedding_window_too_short`) |
| Router sql / combined / vector / clarify | ✅ | ✅ | igual |
| lc06 JSON Schema, 3 barreiras, citações resolvidas | ✅ | ✅ | lambda4 desliga o "thinking" pelo `/api/show` e mede o load |
| Chat | ❌ | ✅ `apps/lc214_chat` (8502) | só lambda4 |
| RTC: tabelas oficiais, ponte cClassTrib → LC 214, explicação | ✅ | ✅ | igual (portado, views em vez de dbt) |

### 2.2 Faixa observabilidade do pipeline

| Item | datalabs | lambda4 | Diferença |
|---|---|---|---|
| Runner de etapa (audit, logs JSON, métricas) | ✅ `pipelines.observability.run` | ✅ `run_script` → `TaskRun` | equivalentes |
| Uso do LLM por chamada (`ai.llm_call`) | ✅ | ✅ | igual |
| **Trace por resposta** (golden, CLI, chat) | ❌ só o relatório do golden (O1) | ✅ `ai.lc214_trace` + feedback | só lambda4 |
| **Por que pulou** (`skip_reason`) | ❌ exit 99 tem uma cor só (F1) | ✅ `up_to_date` / `optional_layer_missing` / código do último evento do script (`llm_unavailable`, ...) | só lambda4 |
| Spans OTel → Tempo | ❌ (datalabs tem Loki e Prometheus, não Tempo) | ✅ | lambda4 |
| **Alertas fora do Airflow** | ❌ o alerta mora no DAG que ele vigia (O3) | ✅ `LC214RagStale`, `LC214GateFailed` + teste de regra | só lambda4 |
| Board de saúde do RAG | 🟡 board único `datalabs-rag-lc214` | ✅ `lc214-health` | lambda4 separa saúde de qualidade |

### 2.3 Faixa DQ do RAG

| Item | datalabs | lambda4 | Diferença |
|---|---|---|---|
| Golden set + contrato G1–G6, R1–R3 | ✅ | ✅ | igual (lambda4 revisou rótulos para a lei nova, `688c11ab8f25`) |
| Gate lc05 contra baseline commitada | ✅ no DAG | ✅ no DAG **e no PR** | CI |
| **A régua é a mesma?** (fingerprint) | ❌ compara números sem comparar a régua (C3) | ✅ `fingerprint_mismatch` falha | só lambda4 |
| Comparação em casos + IC de Wilson | 🟡 tolerância em casos, sem IC | ✅ `CASE_EPS`, `ci95` | lambda4 |
| Gate lc06 com dentes no fiscal | ❌ quase sem dentes (R3) | ✅ `answered` + regra de colapso de recusa | só lambda4 |
| Paridade servida × silver | 🟡 por contagem (D6) | ✅ por hash agregado de (id, row_hash), BLOCK | lambda4 |
| Liveness dos gates (rodou nesta semana?) | ❌ | ✅ WARN 8 dias | só lambda4 |
| **Catraca da baseline** (não baixar sem rótulo) | ❌ | ✅ `baseline_ratchet.py` + rótulo `baseline-lowered` | só lambda4 |

### 2.4 Faixa CI/CD: a lacuna

| Verificação | datalabs `ci.yml` | lambda4 `lc214-gate.yml` |
|---|---|---|
| ruff + testes unitários | ✅ `lint-and-unit` (~20 s) | ✅ `unit` (~20 s) |
| Dashboards sem drift, SQL do Grafana como `grafana_ro` | ✅ | — (fica no `validate_dashboards.py`) |
| Compose válido, imagens fixadas existem | ✅ `compose` + `image-availability` semanal | — (sem Docker) |
| DAGs no Airflow 3 real (DagBag) | ✅ `airflow-dags` | 🟡 `tests/test_dag_policy.py` (catchup) |
| Integração ANP / NF-e com Postgres real | ✅ `data-integration` | — |
| **Testes de banco do LC 214** (pgvector real) | ❌ pulam no CI (C1: 15 testes) | ✅ job `gate` |
| **Gate de retrieval (lc05) no PR** | ❌ (C2) | ✅ re-chunk + embed em `lambda_ci` + lc05 |
| **Catraca da baseline no PR** | ❌ | ✅ |
| Gate de respostas (lc06) no PR | ❌ (por decisão: ADR 0015 §10) | ✅ sob rótulo `gate:answers` ou dispatch |

O datalabs é mais forte no CI **de plataforma**: compose, imagens, DagBag, dbt, Grafana. O lambda4 é mais forte no
CI **do RAG**. A frase do case study "Meu RAG tem gate de CI" (`docs/case-study/lc214-rag.md` §8, ideia de post nº 1;
achado X1 da auditoria) continua sem lastro no datalabs: o gate roda no DAG semanal, não no PR. Nenhum item da auditoria de
09/11 entrou no datalabs desde então (o único merge depois disso é o PR #40, RTC explain, em 22/11).

```mermaid
flowchart LR
  subgraph DL["datalabs · CI hospedado (~2 min)"]
    direction TB
    d1[ruff + pytest unitário] --> d2[dashboards sem drift]
    d3[compose config] --> d4[DagBag Airflow 3]
    d5[ANP + NF-e + dbt + Elementary em Postgres real] --> d6[SQL do Grafana como grafana_ro]
    d7[["LC 214: testes de banco PULAM · lc05 ✗ · lc06 ✗"]]
  end
  subgraph L4["lambda4 · CI do RAG"]
    direction TB
    l1[unit: ruff + pytest, hospedado] --> l2[gate: testes de banco no pgvector real]
    l2 --> l3[re-chunk da lei em lambda_ci + embed por diferença]
    l3 --> l4[lc05 contra eval_baseline.yml + fingerprint]
    l4 --> l5[catraca: baseline não baixa sem rótulo]
    l5 -. "rótulo gate:answers" .-> l6[lc06 dev no LLM]
  end
```

## 3. Tempo de execução: quanto e por quê

### 3.1 Medido

| Etapa (867 chunks, 575 artigos vivos) | datalabs | lambda4 | Por quê |
|---|---|---|---|
| Extrair + parsear + chunkar | segundos | 14–19 s | igual; o PDF tem 1,28 MB |
| Embed completo | ~3 min, e5-small, 4,7 chunks/s (ADR 0013) | e5-small 207 s (4,6/s); **bge-m3 13–17 min** (0,9–1,1/s) | bge-m3 tem ~5× os parâmetros, janela de 1024 tokens e saída de 1024 dims. Só roda quando a lei, o chunker ou o modelo mudam |
| lc05 (golden set inteiro, sem LLM) | ~15 s | 17–21 s | busca exata; o custo é codificar ~60 perguntas |
| DAG semanal sem mudança | ~1 min (tudo sai 99) | 52 s (run manual de 29/11) | igual: o desenho "exit 99 = em dia" funciona nos dois |
| Uma resposta do LLM | 213 s com 4 threads; 88 s com 8 (ADR 0015) | qwen2.5:3b p50 98 s; **gemma4 p50 172–181 s** (golden completo) | ~90% do tempo é ler o prompt (~2,9 mil tokens: ~46 tok/s no qwen, ~25 no gemma4) |
| lc06 dev (11 formulações) | 39–40 min (qwen2.5:3b, 4 threads) | 18–42 min (gemma4) | nº de formulações × tempo por resposta; recusas na barreira 1 não chamam o LLM |
| Golden completo (60 formulações) | estimado: ~80 min com 8 threads, ~3,5 h com 4 (ADR 0015); sem registro de execução no repo ("a job for the dedicated lambda server") | **2 h 55 min, medido** (`manual__2026-11-29T01:46:56`, 60 chamadas, 176 k tokens de prompt) | o mesmo motivo, × 60 |
| RTC explain (202 cClassTrib) | ~3 h estimado (ADR 0022) | 51 em 80 min (~94 s cada) → ~4,5 h | um prompt de ~900 tokens por classificação |
| CI | ~2 min (4 jobs em paralelo, sem modelo) | `unit` 16–21 s; `gate` **1 min 47 s com embeddings em cache**, 35 min na 1ª vez | a 1ª vez embedou tudo com bge-m3 disputando CPU com o RTC explain (0,4 chunks/s) |

### 3.2 Por que o lambda4 não é "muito mais lento" com um modelo 8× maior

1. **O LLM em CPU é limitado pela leitura do prompt, não pelo tamanho nominal.** O gemma4 tem 26 B parâmetros, mas
   é MoE com ~4 B ativos por token. Leitura do prompt, com prompts de ~2,9 mil tokens: ~25 tok/s no gemma4,
   ~46 no qwen2.5:3b (3 B denso) e ~17,5 no qwen3.5:9b (9 B denso). O gemma4 custa ~1,8× o qwen de 3 B, não ~8×,
   e é mais rápido que um denso de 9 B.
2. **A geração (a resposta) é limitada pela banda de memória** (DDR3): 5,1 tok/s no gemma4 contra 7,8 no qwen.
   Como a resposta é curta (~300 tokens de JSON com citações), isso pesa pouco no total.
3. **Hyper-threading rende ×1,48, não ×2** (ADR 0015: de 130 s para 88 s indo de 4 para 8 threads). O laptop do
   datalabs com `.wslconfig processors=4` paga isso em toda resposta.
4. **O embed é o único passo em que o modelo maior custa caro de fato** (×4–5), e ele só roda quando o conteúdo
   muda. O embed por diferença (`chunk_id = md5(versão do chunker | texto)`) torna as execuções seguintes quase
   gratuitas. Foi isso que levou o 2º gate de CI do lambda4 de 35 min para 1 min 47 s.

### 3.3 O que se ganhou com o tempo a mais (mesmo golden set, mesmas regras)

| Métrica | datalabs (e5-small + qwen2.5:3b) | lambda4 (bge-m3 + gemma4) |
|---|---|---|
| retrieval fiscal: success@5 / MRR / context | 0,387 / 0,454 / 0,652 | 0,419 / 0,640 / 0,727 |
| retrieval formal: success@5 / MRR / context | 0,480 / 0,753 / 0,767 | **0,720** / 0,843 / **0,913** |
| respostas fiscal: acurácia de recusa / respondidas / recall de citação | 3/7 · 1 de 5 · 0,0 (baseline) | **6/7 · 4 de 5 · 0,60** |
| respostas formal: acurácia / recall de citação | 2/4 · 0,50 | **4/4 · 0,75** |
| respostas inventadas | 0 | 0 |

A leitura humana do ADR 0015 deu ao qwen2.5:3b **2 de 9: abaixo da barra** que o próprio datalabs fixou (3 de 9).
O gemma4 passa dela com folga, mas não cabe no WSL de 8 GB.

**Golden completo no lambda4 (60 formulações, 2026-11-29, sem gate):** fiscal 30/35 recusas certas, 28 de 33
respondíveis respondidas, recall de citação 0,697 (0,885 quando o dispositivo esperado estava no contexto); formal
24/25, recall 0,92; **0 respostas inventadas** nos dois grupos. O subconjunto dev (11) não era otimista: o completo
confirma o mesmo nível. O datalabs não tem esse número (o completo nunca rodou lá).

## 4. A lacuna faz sentido?

| Lacuna | Faz sentido manter? | Por quê |
|---|---|---|
| **Modelos** (bge-m3, gemma4 só no lambda4) | **Sim** | gemma4 pede 15 GB de RAM só para o modelo, e o WSL do datalabs tem 8 GB. bge-m3 é viável num laptop (~25–30 min de embed uma vez), mas troca 3 min por 30 a cada mudança de lei ou chunker. O portfólio é para quem clona e roda. |
| **Golden completo e RTC explain completo** | **Sim** | horas de CPU. No portfólio, ficam como medições citadas (o lambda4 é público: o ADR 0008 pode ser referenciado). |
| **Testes de banco do LC 214 no CI** (C1) | **Não** | o job `data-integration` já sobe `pgvector/pgvector:pg15`; falta só apontar o DSN dos testes para ele. Custo: segundos. |
| **Gate de retrieval no PR** (C2, X1) | **Não** | sem LLM, busca exata, e5-small. Estimativa no runner hospedado (4 vCPU, 16 GB): 3–5 min a frio, menos de 1 min com cache (**não verificado**, ver §5.1). É a afirmação pública mais fácil de derrubar hoje. |
| **Maturidade dos gates** (fingerprint, casos + Wilson, `answered`, catraca, `skip_reason`, paridade por hash) | **Não** | é código puro, já escrito e testado no lambda4, e não custa tempo de execução. |
| **Gate de respostas (lc06) no PR** | **Sim, com uma ressalva** | o ADR 0015 §10 ("CI tests the code, the lab measures the model") continua certo para o PR. Um job **semanal ou por rótulo** com qwen2.5:3b em cache (~20–40 min no hospedado, não verificado) é opcional e pegaria colapso de recusa sem precisar do lab. |
| **Trace por resposta e alertas fora do Airflow** (O1, O3) | **Não** | não custam tempo; são o pilar "observabilidade de IA" do posicionamento. |

Conclusão: a lacuna certa é **de escala** (modelos e execuções de horas). A lacuna que existe hoje é **de CI e
de maturidade dos gates**, e essa não tem justificativa de tempo.

## 5. O que dá para melhorar no datalabs (para avaliar amanhã)

Em ordem de valor por esforço. Os tempos são estimativas, a confirmar no primeiro PR.

### 5.1 CI do RAG no runner hospedado: fecha C1, C2 e X1

1. **Testes de banco do LC 214 no job que já tem Postgres.** Passar o DSN do serviço `postgres` do
   `data-integration` aos testes `tests/test_lc214_{embed,load,eval,retriever}.py`. Esforço P, tempo +segundos.
2. **Um job `rag-retrieval-gate`.** Sem rede para a Câmara: o PDF da versão da baseline (1,28 MB, texto de lei
   pública) entra como fixture, ou o silver fica num cache. O job executa lc02 → lc03 → lc04 → lc05 contra
   `eval_baseline.yml`. Assim o PR também testa o parser e o chunker, não só o retriever.
   - `actions/cache` do modelo e5-small (`HF_HOME`), chave = nome do modelo + revisão.
   - `actions/cache` dos embeddings, chave = hash do `chunks.parquet` + modelo. O embed por diferença já existe;
     o cache só precisa de um dump/restore da tabela de chunks (867 × 384 floats ≈ 1,3 MB).
   - torch CPU + sentence-transformers via cache do pip. O `airflow-dags` já resolve essa camada em dry-run.
   - Estimativa: 3–5 min a frio, 1–2 min com cache.
3. **Catraca da baseline** (`baseline_ratchet.py` do lambda4) no mesmo job: um PR não baixa
   `eval_baseline.yml` / `answer_baseline.yml` sem o rótulo `baseline-lowered`. Esforço P.
4. **Slim CI (C7):** filtros `paths` como no `lc214-gate.yml`, para que um PR de doc não rode o RAG.

### 5.2 Maturidade dos gates: portar do lambda4, sem custo de execução

| Item | Origem no lambda4 | Achado que fecha |
|---|---|---|
| `fingerprint_diff` → falha `eval_baseline_fingerprint_mismatch` | `pipelines/lc214/lc05_eval.py` | C3 |
| comparação em casos (`CASE_EPS`) + IC de Wilson no relatório | `lc05_eval.py` (`wilson`, `group_metrics`) | backlog 9 |
| métrica `answered` + regra de colapso de recusa no gate do lc06 | `lc06_generate.py` (`gen_gate`, `gen_floors`) | R3 |
| relatório gravado antes de re-lançar o erro do gate | `lc06_generate.py` (commit `d062649`) | perde horas de CPU sem ele |
| `skip_reason` nas métricas da etapa | `run_script.py`, lc05/lc06 | F1 |
| paridade por hash agregado de (id, row_hash), BLOCK | `pipelines/lc214/health.py` | D6, F2 |
| liveness dos gates (WARN se não rodou em 8 dias) | `health.py` | F1 |

### 5.3 Observabilidade de IA: o pilar do posicionamento

- **Trace por resposta** (`ai.lc214_trace`, `pipelines/lc214/trace.py`): rota, contexto, distância top-1, tokens,
  load/prompt/eval em ms, barreira da recusa. Fecha O1. O datalabs não tem chat, mas a CLI e o golden passam a
  gerar traces.
- **Regras do Prometheus versionadas, com teste** (`LC214RagStale`, `LC214GateFailed`, `promtool test rules`):
  o alerta deixa de morar dentro do DAG que ele vigia. Fecha O3. O datalabs já tem Prometheus e Alertmanager no
  compose.

### 5.4 Velocidade no próprio datalabs

| Ajuste | Ganho esperado | Observação |
|---|---|---|
| `.wslconfig processors=8` documentado como recomendado (hoje o exemplo diz 4) | ×1,48 em cada resposta (medido: 130 → 88 s) | o `docs/wslconfig.example` ainda diz 4; threads e RAM são limites independentes |
| `OLLAMA_NUM_PARALLEL=1` no compose | determinismo (ADR 0015: a divergência veio de requisições concorrentes) | maturidade, não velocidade |
| Ollama 0.6.5 → versão atual (fixada) | reuso de prefixo do KV-cache, `think`, `/api/show` com capabilities | testar o `image-availability` junto |
| Postgres 15 → 16 e pgvector com tag fixa | fecha X2 (medições feitas em 16) | — |
| bge-m3 como **perfil opcional** (`RAG_EMBEDDING_MODEL`, os perfis já existem) | +6 casos formais, +3 de contexto fiscal | default continua e5-small; o número vem do ADR 0008 do lambda4 |

### 5.5 O que **não** levar para o portfólio

- O runner self-hosted (expõe a máquina a código de PR num repo público; o lambda4 só aceita PRs do próprio repo).
- gemma4 / qwen3.5 como default, ou o golden completo e o RTC explain completo no CI.
- O chat Streamlit do LC 214 (é a mesma decisão da auditoria sobre o app ANP: camada de produto, não de prova).

## 6. Proposta de recorte para decidir amanhã

| Opção | Conteúdo | Esforço | O que muda na vitrine |
|---|---|---|---|
| **A · mínima** | 5.1 (itens 1–4) | 1 PR, ~meio dia | "Meu RAG tem gate de CI" passa a ser verdade, em minutos, num runner do GitHub |
| **B · recomendada** | A + 5.2 | 2–3 PRs | gates com régua conferida, dentes no fiscal e motivo de skip: fecha C1, C2, C3, R3, F1, D6, X1 |
| C · completa | B + 5.3 + 5.4 | 4–5 PRs | observabilidade de IA por resposta e alertas fora do Airflow: fecha O1 e O3 |

Em todas, o lambda4 continua como laboratório: as medições de escala (ADR 0008, golden completo) ficam aqui e o
datalabs as cita como "medido no lab".
