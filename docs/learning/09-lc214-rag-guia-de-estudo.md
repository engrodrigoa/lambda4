# Relatório de aprendizado 09 — LC 214: RAG, observabilidade e qualidade de ponta a ponta

Terceiro projeto do lab. Decisões nos ADRs **0007** (o RAG no lambda4), **0008** (modelos medidos nesta CPU) e **0009**
(gate de qualidade no pull request). Consultas prontas: [`09-lc214-consultas.sql`](09-lc214-consultas.sql).

> **Estado (2026-11-29).** Pipeline rodando de ponta a ponta no Airflow (`lc214_rag`, `rtc_ref`), gate de retrieval
> julgando no DAG **e no PR** (runner self-hosted no lambdaserver), um trace por resposta, chat no ar sob demanda,
> boards de saúde e qualidade no Grafana. Modelos: **bge-m3** (embedding) e **gemma4:26b-a4b-it-qat** (respostas).

---

## 0. O projeto em um mapa

```mermaid
mindmap
  root((LC 214 RAG · lambda4))
    RAG · o produto
      Fonte: PDF da Câmara
      lc01 extrai e versiona por sha256
      lc02 1 linha por dispositivo
      lc03 chunks small-to-big ≤ 512 tokens
      lc04 Postgres + pgvector
      Roteador: citação vai para SQL
      Retriever: busca exata + artigo inteiro
      lc06 LLM local em JSON com citações
      Chat Streamlit
      Classe tributária: cClassTrib → LC 214
    Observabilidade do pipeline
      TaskRun: audit.task_run e pipeline_run
      Logs JSON: Loki e audit.log_event
      Métricas: Pushgateway e Prometheus
      Traces de tarefa: Tempo
      ai.llm_call: tokens e latência por chamada
      ai.lc214_trace: um registro por resposta
      skip_reason: pulado não é parado
      Board LC 214 · Saúde do RAG
      Alertas fora do Airflow
    DQ do RAG
      Contrato da fonte: é PDF, páginas, marcadores
      Invariantes I1–I5 e known_anomalies
      Golden set = dado rotulado com contrato
      Health: paridade por hash BLOCK
      Gate lc05: retrieval contra baseline
      Gate lc06: respostas contra baseline
      Liveness dos gates
      Catraca de baseline no PR
      Board LC 214 · Qualidade do RAG
    Engenharia
      Airflow 3: lc214_rag e rtc_ref
      CI: unit hospedado + gate self-hosted
      ADRs 0007 0008 0009
      Experimentos de uma variável
```

**Uma frase por faixa** (é a régua para classificar qualquer coisa do projeto):

| Faixa | Pergunta que responde | Exemplo |
|---|---|---|
| **RAG** (fluxo de dados e serviço) | *o que o sistema faz com o dado?* | o PDF vira 4.223 dispositivos, 867 vetores e uma resposta citada |
| **Observabilidade do pipeline** | *o que aconteceu com a execução?* | `embed_chunks` levou 13 min, pulou com `up_to_date`, a chamada ao LLM gastou 89 s lendo o prompt |
| **DQ do RAG** | *o dado e o modelo estão certos para seguir adiante?* | a paridade por hash bate, o gate de retrieval não caiu mais de 1 caso, nenhuma resposta inventada |

Regra prática: observabilidade **descreve** (nunca derruba o pipeline: escrita best-effort); DQ **decide** (um BLOCK ou
um gate falho para o DAG e alerta uma vez, na causa raiz).

---

## 1. Por que este projeto existe (lambda4 × datalabs)

O **datalabs** é o portfólio: enxuto, reproduzível num notebook, toda afirmação provável no repositório. O RAG da LC 214
nasceu lá (ADRs 0010–0015 do datalabs). A auditoria de 2026-11-09 listou o que a enxutez deixou de fora: o gate não roda
no PR, testes de banco nunca rodam no CI, o gate não confere a régua da baseline, o grupo fiscal quase não tem dentes,
gate pulado parece verde, não existe trace por requisição.

O **lambda4** é o laboratório de estudo: uma máquina inteira (i7-4771, 32 GB DDR3, sem GPU utilizável), sem compromisso
de reproduzir em outro lugar. Aqui o código do datalabs foi **portado sem reescrever** (dá para fazer `diff -r` entre os
dois) e levado adiante: modelos maiores escolhidos por medição, os achados da auditoria fechados em código, o gate rodando
no PR. A **classe tributária** veio junto, por coerência, sem ser estendida.

| Achado da auditoria | Onde foi fechado no lambda4 |
|---|---|
| C1 · testes de banco nunca rodam | `tests/pg_dsn.py` (rodam por padrão no Postgres local), job `gate` do CI |
| C2/X1 · gate fora do PR | `.github/workflows/lc214-gate.yml` + `scripts/lc214_ci_gate.sh` (ADR 0009) |
| C3 · gate não confere a régua | `lc05_eval.fingerprint_diff` → `eval_baseline_fingerprint_mismatch` |
| R2 · amostra pequena | intervalo de Wilson no relatório do lc05 (o golden set ainda tem 33 casos medidos) |
| R3 · gate fiscal sem dentes | `lc06_generate.gen_gate` em casos, métrica `answered`, regra de colapso de recusa |
| F1 · gate pulado = verde | `skip_reason` em todo exit 99 + checks `lc214.*_gate_liveness` |
| F2 · paridade vermelha não bloqueia | `pipelines/lc214/health.py` com severidade BLOCK antes dos gates |
| D6 · paridade por contagem | `lc214.serving_content_parity`: hash agregado de (id, row_hash) |
| O1 · sem trace por requisição | `ai.lc214_trace` + `pipelines/lc214/trace.py` |
| O3 · alerta mora no Airflow | `LC214RagStale` / `LC214GateFailed` no Prometheus (dispara com o scheduler parado) |

---

## 2. Estrutura do repositório (só o que é deste projeto)

```
pipelines/
  lc214/                         RAG (portado do datalabs; nomes e formatação mantidos)
    lake.py                      chaves do lake (landing/bronze/silver), escrita atômica, commit por último
    lc01_extract.py              PDF da Câmara -> contrato da fonte -> versão por sha256
    lc02_parse.py                pdftotext -layout -> 1 linha por dispositivo, invariantes, known_anomalies.yml
    lc03_chunks.py               small-to-big, limite 512 tokens contado com o tokenizer real
    lc04_load.py                 upsert + delete de órfãos em 1 transação, guards (mass_delete)
    lc04_embed.py                pgvector por diferença de conjuntos, guards (store_shrink), troca de modelo
    router.py                    citação -> SQL | pergunta -> vetores | ambos | clarify
    retriever.py                 busca exata, blocos por artigo, orçamento de tokens
    golden.py + golden_set.yml   o golden set é dado rotulado: contrato G1–G6, roteador R1–R3
    lc05_eval.py                 gate de retrieval contra eval_baseline.yml (+ fingerprint, casos, Wilson)
    lc06_generate.py             LLM em JSON, 3 barreiras, gate contra answer_baseline.yml, trace
    trace.py                     ai.lc214_trace (best-effort, conexão própria)          [lambda4]
    health.py                    checks de paridade e liveness (TaskRun.check)           [lambda4]
    preflight.py                 disco montado, pgvector, modelo no cache, Ollama        [lambda4]
    baseline_ratchet.py          baseline do PR x baseline da master                     [lambda4]
  rtc/                           classe tributária (rtc01..rtc04 + views.sql)
  commons/
    ai/                          embeddings (perfis por modelo), context_sync, llm_usage, db (psycopg2)
    step.py                      current_step() do datalabs -> TaskRun do lambda4         [lambda4]
    run_script.py                roda qualquer CLI 0/99/outro como TaskRun                [lambda4]
    task.py, audit.py, logger.py, metrics.py, tracing.py, dq.py   a observabilidade do lab (ADR 0004)
airflow/dags/dag_lc214.py        DAG lc214_rag            airflow/dags/dag_rtc.py   DAG rtc_ref
apps/lc214_chat/                 chat (Streamlit)
infra/postgres/lc214_schema.sql  schema ai                infra/postgres/rtc_schema.sql
infra/grafana/boards_lc214.py    os dois boards           infra/prometheus/rules/   alertas
.github/workflows/lc214-gate.yml CI                       scripts/                  sweeps, bench, gate local
docs/adr/0007..0009              decisões                 tests/test_lc214_*, test_rtc_*
```

A peça que liga os dois mundos é `run_script.py`. Os scripts do datalabs são CLIs com contrato de saída
(`0` fez, `99` nada a fazer, outro = falhou) e reportam por `current_step().add(rows_out=...)`. O `run_script` executa
o módulo dentro de um **TaskRun** do lambda4, e com isso cada script ganha sem mudar uma linha: linha em
`audit.task_run`, métricas no Pushgateway, span no Tempo, logs JSON no Loki, SIGTERM registrado como falha.

---

## 3. As três faixas, etapa por etapa (swimlanes)

```mermaid
flowchart LR
  subgraph RAG["RAG · fluxo de dados e serviço"]
    direction LR
    A1["lc01 extract<br/>PDF → landing<br/>sha256 = versão"] --> A2["lc02 parse<br/>4.223 dispositivos<br/>silver"]
    A2 --> A3["lc03 chunks<br/>867 chunks ≤512<br/>+ 580 artigos"]
    A3 --> A4["lc04 load<br/>ai.lc214_dispositivo<br/>ai.lc214_artigo"]
    A3 --> A5["lc04 embed<br/>ai.lc214_chunk<br/>bge-m3, 1024 dims"]
    A4 --> A6["roteador + retriever"]
    A5 --> A6
    A6 --> A7["lc06 / chat<br/>gemma4 → JSON citado"]
  end
  subgraph OBS["Observabilidade do pipeline · o que aconteceu"]
    direction LR
    B1["audit.task_run<br/>status, duração, volumes<br/>skip_reason"] --> B2["logs JSON<br/>Loki + audit.log_event"]
    B2 --> B3["métricas<br/>Pushgateway → Prometheus"]
    B3 --> B4["spans<br/>Tempo"]
    B4 --> B5["ai.llm_call<br/>tokens, latência"]
    B5 --> B6["ai.lc214_trace<br/>1 linha por resposta"]
  end
  subgraph DQ["DQ do RAG · pode seguir adiante?"]
    direction LR
    C1["contrato da fonte<br/>PDF, páginas, marcadores"] --> C2["invariantes I1–I5<br/>known_anomalies"]
    C2 --> C3["tokens reais<br/>chunk > 512 falha"]
    C3 --> C4["guards + health<br/>paridade por hash BLOCK"]
    C4 --> C5["golden contract<br/>G1–G6, R1–R3"]
    C5 --> C6["gate lc05<br/>baseline − 1 caso"]
    C6 --> C7["gate lc06<br/>inventadas = 0<br/>colapso de recusa"]
  end
  C1 -. bloqueia .-> A2
  C4 -. bloqueia .-> A6
  C6 -. bloqueia .-> A7
```

Leitura etapa a etapa (o arquivo, o que escreve, o que conta de si, o que pode barrar):

| Etapa | RAG (escreve) | Observabilidade (conta) | DQ (barra) |
|---|---|---|---|
| preflight | — | `audit.dq_event` dos probes | datalake montado, pgvector, modelo no cache (BLOCK); Ollama (WARN) |
| lc01 extract | `landing/lc214/raw/*.pdf`, `bronze/.../text/*.txt`, manifest | `rows_out` = páginas; exit 99 = mesma versão | contrato estrutural da fonte; arquivo rejeitado vai para `rejected/` |
| lc02 parse | `silver/lc214/<sha12>/dispositivos.parquet` | `rows_out` = dispositivos | invariantes I1–I5; anomalia fora do registro falha |
| lc03 chunks | `chunks.parquet`, `artigos.parquet` | `rows_out` = chunks | chunk > 512 tokens falha; cobertura < 100% falha |
| golden_contract | — | `routing_accuracy`, `self_ref_rate` | rótulos contra a lei atual (G2 pede revisão humana quando a lei muda) |
| lc04 load | `ai.lc214_dispositivo`, `ai.lc214_artigo` | inseridos / alterados / removidos / restampados | `silver_inconsistent`, `mass_delete_blocked` (> 5%) |
| lc04 embed | `ai.lc214_chunk` | chunks/s, carga do modelo, modo full/incremental | `chunks_estimated`, `store_shrink` (> 5%), janela do modelo |
| health_checks | — | os próprios checks no audit | paridade por hash, versão única, paridade de vetores (BLOCK); liveness, gravação de usage/trace (WARN) |
| lc05 evaluate | relatório em `silver/.../eval/` | métricas + pisos + `gate_verdict` | fingerprint; success@k, MRR, context recall ≥ baseline − 1 caso |
| lc06 generate | relatório em `silver/.../answers/` | `ai.llm_call`, `ai.lc214_trace`, `gate_verdict` | refusal accuracy, citation recall, `answered` (± 1 caso); inventadas: zero tolerância |
| chat | resposta na tela | `ai.lc214_trace` (sessão, turno), feedback | as mesmas 3 barreiras do lc06 |

---

## 4. O caminho de uma pergunta

```mermaid
sequenceDiagram
  participant U as Usuário (chat / CLI / golden)
  participant R as Roteador
  participant V as Retriever (pgvector)
  participant L as gemma4 (Ollama)
  participant B as Barreiras
  participant T as ai.lc214_trace
  U->>R: "o art. 6º se aplica a transferência entre filiais?"
  R-->>U: citação ambígua ou inexistente → clarify (barreira 1, sem LLM)
  R->>V: combined: âncora art. 6º + busca vetorial
  V->>V: encode (bge-m3) → cosseno exato → blocos por artigo dentro do orçamento
  V-->>B: sem bloco → "não consta" (barreira 1)
  V->>L: prompt = contexto + pergunta, schema JSON, temperature 0, think=false
  L->>B: {answerable, answer, citations}
  B->>B: answerable=false → recusa (barreira 2)
  B->>B: citação fora do contexto ou inexistente é descartada; nenhuma válida → recusa (barreira 3)
  B->>U: resposta + fundamentos conferíveis
  B->>T: rota, contexto, tokens, tempos, barreira, citações, trace_id
```

Três rotas existem antes do LLM: `sql` (só uma citação: o texto da lei por consulta, **sem LLM**), `clarify` (citação
ambígua: pergunta de volta, nunca adivinha) e `vector`/`combined` (busca vetorial, com a citação como âncora quando há).

---

## 5. Onde cada coisa mora

| O quê | Onde | Como abrir |
|---|---|---|
| PDF da lei (todas as versões aceitas) | `/mnt/datalake/lake/landing/lc214/raw/` | `xdg-open` no servidor, ou `scp lambda@lambdaserver:...` |
| Manifest (versão corrente = commit point) | `/mnt/datalake/lake/landing/lc214/manifest.json` | `jq . manifest.json` |
| Texto com layout (o que o parser lê) | `/mnt/datalake/lake/bronze/lc214/text/` | `less` (um `\f` por página) |
| Dispositivos, chunks, artigos | `/mnt/datalake/lake/silver/lc214/<sha12>/*.parquet` | DuckDB / Polars (exercício E2) |
| Relatórios dos gates | `silver/lc214/<sha12>/eval/*.json`, `answers/**.json` | `jq '.metrics'` |
| Tabelas servidas, LLM usage, traces | Postgres `lambda`, schema `ai` | DBeaver (`dbeaver_ro`), `psql -d lambda` |
| Classe tributária | schemas `ref_rtc` (bruto), `rtc` (views), `ai.rtc_*` | idem |
| Execuções e checks | schema `audit` (`pipeline_run`, `task_run`, `dq_event`, `log_event`) | idem |
| DAGs | Airflow `http://localhost:8080` (túnel) | exercício E1 |
| Boards | Grafana `http://localhost:3000` → pasta Lambda4 | *LC 214 · Saúde do RAG*, *LC 214 · Qualidade do RAG* |
| Logs | Loki: `{job="lambda-pipelines", pipeline="lc214"}` | Grafana Explore |
| Chat | `http://localhost:8502` (túnel), serviço `lc214-chat` | exercício E4 |
| Modelos | `/mnt/datalake/models/hf` (embedding), `/mnt/datalake/models/ollama` (LLM) | `ollama list` |
| CI | GitHub Actions `lc214-gate`, runner `lambdaserver` | aba Actions do repositório |

Túnel único a partir do odyssey (inclui a porta do chat):

```bash
ssh -N -L 8080:127.0.0.1:8080 -L 3000:127.0.0.1:3000 -L 5433:127.0.0.1:5432 -L 8502:127.0.0.1:8502 lambda@lambdaserver
```

---

## 6. Roteiro prático (faça na ordem; cada exercício diz o que observar)

Variáveis que todo comando no servidor usa:

```bash
cd ~/lambda4 && export HF_HOME=/mnt/datalake/models/hf HF_HUB_OFFLINE=1 PY=~/.envs/env-ai/bin/python
```

### E1 · Airflow: o DAG de ponta a ponta
1. Abra `http://localhost:8080` → DAG **lc214_rag** → *Trigger* (parâmetros padrão: `golden_scope=dev`).
2. Observe no grid: extract/parse/chunks/load/embed **pulados** (cinza claro), health e evaluate **verdes**, generate
   pulado. Clique numa task pulada → *Logs*: a última linha diz `nothing to do (exit 99)`.
3. Rode a consulta **B2**: a coluna `skip_reason` diz *por que* pulou (`up_to_date`). Pulado não é parado (achado F1).
4. Repare no tempo: um run sem novidade custa ~1 min (52 s medidos em 2026-11-29). O que pesa é o lc05 (66 formulações) e, quando há
   fingerprint novo, o lc06 (o LLM em CPU).

### E2 · Filesystem: do PDF ao parquet
```bash
jq '.current, .versions[0].pages' /mnt/datalake/lake/landing/lc214/manifest.json
sed -n '1,60p' /mnt/datalake/lake/bronze/lc214/text/lc214_688c11ab8f25.txt      # a indentação é sinal para o parser
$PY -c "import polars as pl; d=pl.read_parquet('/mnt/datalake/lake/silver/lc214/688c11ab8f25/dispositivos.parquet'); print(d.filter(pl.col('art')=='6').select('dispositivo_id','rotulo','status','texto'))"
$PY -c "import polars as pl; c=pl.read_parquet('/mnt/datalake/lake/silver/lc214/688c11ab8f25/chunks.parquet'); print(c.group_by('kind').len()); print(c['texto'][0][:400])"
```
Observe: o `chunk_id` é `md5(versão do chunker | texto)` — mesmo texto, mesmo id, mesmo vetor. É isso que permite
reembedar só o que mudou quando a lei é alterada.

### E3 · Postgres: as três faixas em SQL
Abra [`09-lc214-consultas.sql`](09-lc214-consultas.sql) no DBeaver (conexão `dbeaver_ro`). Rode na ordem **A1–A8**
(o produto), **B1–B7** (o que aconteceu), **C1–C7** (o que decidiu). Na **A5** você faz uma busca vetorial "na mão"
com o operador `<=>` (distância de cosseno, busca exata: sem índice aproximado, para não somar erro ao gate).

### E4 · Perguntar à lei (CLI e chat) e achar o trace
```bash
$PY -m pipelines.lc214.lc06_generate "art. 138"                                         # rota sql: sem LLM, instantâneo
$PY -m pipelines.lc214.lc06_generate "Qual é o prazo para recolhimento do IBS?" --context # LLM: 2–7 min em CPU
$PY -m pipelines.lc214.trace --last 5
```
Chat: `sudo systemctl start lc214-chat` → `http://localhost:8502`. A primeira pergunta carrega o modelo do HDD USB
(~4 min). Pegue o `trace_id` mostrado e rode a **B6** filtrando por ele: rota, artigos do contexto, tokens, quanto foi
carga/leitura do prompt/geração, qual barreira recusou. É a resposta para *"por que esta resposta saiu assim?"*.
Dê 👎 numa resposta ruim e veja-a na **C6** e no board de qualidade (candidata a caso novo do golden set).
Ao terminar: `sudo systemctl stop lc214-chat` (libera ~2,5 GB).

### E5 · Grafana: ler os dois boards
- **LC 214 · Saúde do RAG**: linha 1 *rodou e está em dia?*; linha 3 *o modelo aguenta?* (tokens/s, chamadas cortadas,
  contexto cheio); linha 4 *o que aconteceu com cada pergunta* (desfecho por origem, onde vai o tempo).
- **LC 214 · Qualidade do RAG**: linha 1 *os gates estão julgando?* (veredito + dias desde o último); linhas 2–3 cada
  métrica **com o piso que a julgou**; linha 4 contratos (último resultado de cada check); linha 5 sinais das perguntas
  reais (taxa de recusa, distância top-1 por desfecho, respostas com 👎).

### E6 · Ver o gate funcionar (e falhar) no CI
1. Crie uma branch, edite **só** um comentário em `pipelines/lc214/golden_set.yml`, abra um PR.
2. O job `gate` (runner lambdaserver) falha com **`eval_baseline_fingerprint_mismatch: golden_sha`**: o golden set
   mudou e a baseline não. É o achado C3 funcionando — mudar a régua exige reescrever a baseline **no mesmo PR**.
3. Agora rebaixe um número em `pipelines/lc214/eval_baseline.yml` (ex.: `success_at_k` formal de 0.72 para 0.6) e
   empurre: a **catraca** falha com `LOWERED` e pede o rótulo `baseline-lowered`. Baixar a régua é uma decisão visível.
4. O mesmo gate roda à mão no servidor: `scripts/lc214_ci_gate.sh` (e `--answers` para incluir o LLM). Ele usa o banco
   **`lambda_ci`** e um lake temporário: o `ai.*` de verdade nunca é tocado. Veja as linhas em `audit.task_run` com
   `pipeline = 'lc214_ci'` (consulta **C2** mostra as duas origens).
5. Feche o PR sem merge.

### E7 · Testar uma otimização (experimento de uma variável)
O método é sempre o mesmo: **critério escrito antes**, uma variável, o gate julga, o resultado (positivo ou negativo)
vai para um ADR.
- **Retrieval** (sem LLM, segundos): mude uma configuração e meça sem gate, comparando com a baseline:
  ```bash
  LC214_ANCHOR_MAX_TOKENS=1200 $PY -m pipelines.commons.run_script --pipeline lc214 --task evaluate_retrieval \
      --layer quality -- pipelines.lc214.lc05_eval --no-gate --misses
  ```
  Leia o resultado com o intervalo de Wilson do relatório: menos de ~3 casos de diferença é ruído com 31 casos.
- **Prompt** (LLM, ~30 min): `$PY -m pipelines.lc214.lc06_generate --golden --dev --variant verdict_last`, depois
  compare na **C3**/**B5**. Variantes em `VARIANTS` no `lc06_generate.py`.
- **Modelo**: `scripts/lc214_llm_sweep.sh <modelo>` (geração) e `scripts/lc214_embedding_sweep.sh <modelo>` (embedding;
  reembeda o store inteiro — termine sempre com o modelo escolhido). Cada execução vira um run no audit.
- **Velocidade do Ollama**: `$PY scripts/llm_bench.py gemma4:26b-a4b-it-qat --threads 4 8`.
- O próximo experimento natural, pelos números do ADR 0008: um **glossário fiscal → legal** na consulta. O bge-m3
  melhorou muito a redação da lei (formal 0,48 → 0,72) e pouco a do auditor (fiscal +1 caso): o gap pareado dobrou.

### E8 · Classe tributária
DAG **rtc_ref** → *Trigger*. Fetch/load/link pulam quando nada mudou; `explain` gera explicações com o Gemma por até
80 min e continua de onde parou no próximo run (consulta **A8**). A ponte (**A7**, **C7**) é determinística: usa o
mesmo parser de citações do roteador do RAG, sem LLM — 235 de 238 citações resolvidas.

---

## 7. Perguntas para se testar (respostas no próprio projeto)

1. Por que uma pergunta que cita só "art. 138" não chama o LLM? *(roteador, rota `sql`)*
2. Se a Câmara publicar uma nova versão da lei, o que roda de novo e o que pula? E o que o golden contract faz?
   *(sha256, exit 99 por etapa, G2 — foi o que aconteceu em 2026-11-28 com a LC 235/2026)*
3. Por que a busca vetorial é exata e não HNSW? *(867 vetores, ms; um índice aproximado somaria seus erros à baseline)*
4. Seu gate reprovou por 1 caso. Foi ruído? *(tolerância de 1 caso, intervalo de Wilson, ADR 0008)*
5. O Ollama ficou fora por duas semanas. Como você saberia? *(`skip_reason = optional_layer_missing`, check de liveness,
   `LC214RagStale`)*
6. Um usuário reclama de uma resposta de ontem às 15h. Mostre o caminho até a causa. *(`ai.lc214_trace` → contexto,
   barreira, citações → `ai.llm_call` pelo `trace_id` → logs no Loki)*
7. O que no seu CI é teste de código, de dado e de modelo? *(unit = código; golden contract + health = dado;
   lc05/lc06 = modelo, cada um contra uma baseline versionada)*
8. Por que gemma4:26b-a4b e não o qwen3.5:35b-a3b, que é mais rápido? *(ADR 0008: formal 4/4 × 2/4, 15 × 22 GB)*

---

## 8. Glossário curto

- **Small-to-big**: vetoriza pedaços pequenos (≤ 512 tokens), mostra ao LLM o artigo inteiro.
- **Fingerprint**: o conjunto do que foi avaliado (lei, chunker, modelo, golden set, k, retriever). Baseline e execução
  só se comparam com o mesmo fingerprint.
- **Baseline / piso**: métricas de uma execução de referência, versionadas; piso = baseline − 1 caso.
- **Catraca (ratchet)**: um PR pode subir a baseline; baixar exige o rótulo `baseline-lowered`.
- **Barreiras**: 1 sem contexto/ambíguo (sem LLM) · 2 o modelo diz que não dá · 3 nenhuma citação válida do contexto.
- **Exit 99 / skip_reason**: "minha saída está em dia" (ou "a camada opcional não está no ar"), nunca "parei".
- **Trace (ai.lc214_trace)**: um registro por resposta; **trace de tarefa (Tempo)**: um span por task do pipeline.
- **lambda_ci**: banco isolado onde o gate do PR re-chunka e reembeda a lei com o código do PR.
