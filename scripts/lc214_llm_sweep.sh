#!/usr/bin/env bash
# One-variable experiment (ADR 0008): the generation model, on the same retriever and prompt, judged on the dev subset
# of the golden set (lc06 --golden --dev, report only: no gate). Each model is its own audit run
# (manual__lc214_llmsweep_<model>): refusal accuracy, citation recall, answered, false answers, latency and tokens/s
# land in audit.task_run.metrics, one ai.lc214_trace + ai.llm_call row per phrasing, the report in the lake.
#   scripts/lc214_llm_sweep.sh qwen2.5:3b gemma4:26b-a4b-it-qat
set -euo pipefail
cd "$(dirname "$0")/.."
export HF_HOME=/mnt/datalake/models/hf HF_HUB_OFFLINE=1 HF_HUB_DISABLE_TELEMETRY=1 TOKENIZERS_PARALLELISM=false
PY=~/.envs/env-ai/bin/python
for model in "$@"; do
  short=$(echo "$model" | tr ':/.A-Z' '___a-z')
  export LC214_GEN_MODEL="$model" LAMBDA_RUN_ID="manual__lc214_llmsweep_${short}_$(date +%Y%m%dT%H%M%S)"
  echo "=== $model run=$LAMBDA_RUN_ID $(date +%T) free=$(free -g | awk '/Mem/{print $7}')G"
  ( while sleep 60; do ollama ps 2>/dev/null | awk 'NR>1{print "ollama_ps", $1, $3, $4, $5}'; done ) > "/tmp/claude-1000/llmsweep_${short}.ps" 2>&1 &
  watcher=$!
  /usr/bin/time -f "wall %e s" $PY -m pipelines.commons.run_script --pipeline lc214 --task generate_answers \
      --layer quality -- pipelines.lc214.lc06_generate --golden --dev --force 2>&1 \
      | grep -E "\[[0-9]+/[0-9]+\]|gen_measured|task_end|wall|ERROR" | cut -c1-500
  kill $watcher 2>/dev/null || true
  sort -u "/tmp/claude-1000/llmsweep_${short}.ps" | tail -2
  ollama stop "$model" 2>/dev/null || true
done
