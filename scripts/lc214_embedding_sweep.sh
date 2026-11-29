#!/usr/bin/env bash
# One-variable experiment (ADR 0008): the embedding model, on identical chunks, judged by lc05 without the gate.
# Each model is its own audit run (manual__lc214_sweep_<model>): embed time, throughput, model load and every lc05
# metric land in audit.task_run.metrics; the per-phrasing report goes to the lake (silver/lc214/<sha12>/eval/).
#   scripts/lc214_embedding_sweep.sh BAAI/bge-m3 Qwen/Qwen3-Embedding-0.6B
# Leaves the vector store on the LAST model given: finish with the chosen one.
set -euo pipefail
cd "$(dirname "$0")/.."
export HF_HOME=/mnt/datalake/models/hf HF_HUB_OFFLINE=1 HF_HUB_DISABLE_TELEMETRY=1 TOKENIZERS_PARALLELISM=false
PY=~/.envs/env-ai/bin/python
for model in "$@"; do
  short=$(echo "$model" | tr '/A-Z.' '_a-z_')
  export RAG_EMBEDDING_MODEL="$model" LAMBDA_RUN_ID="manual__lc214_sweep_${short}_$(date +%Y%m%dT%H%M%S)"
  echo "=== $model  run=$LAMBDA_RUN_ID  $(date +%T)"
  /usr/bin/time -f "embed wall %e s, max RSS %M KB" $PY -m pipelines.commons.run_script --pipeline lc214 \
      --task embed_chunks --layer ai -- pipelines.lc214.lc04_embed 2>&1 | grep -E "embed_done|task_end|wall|ERROR" | cut -c1-300
  /usr/bin/time -f "eval wall %e s, max RSS %M KB" $PY -m pipelines.commons.run_script --pipeline lc214 \
      --task evaluate_retrieval --layer quality -- pipelines.lc214.lc05_eval --no-gate 2>&1 \
      | grep -E "eval_measured|abstention|wall|ERROR" | cut -c1-400
done
