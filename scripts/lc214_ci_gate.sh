#!/usr/bin/env bash
# LC 214 quality gate for a change (ADR 0009): the code of THIS checkout, judged on lambdaserver's real stack.
#
#   scripts/lc214_ci_gate.sh                 retrieval gate (lc05): minutes
#   scripts/lc214_ci_gate.sh --answers       + the answer gate on the dev subset (lc06): the LLM on CPU, ~1 h
#
# Run by .github/workflows/lc214-gate.yml on the self-hosted runner, or by hand before a push. Isolation:
#   * data:  database `lambda_ci` (same Postgres + pgvector, own `ai` schema): the live `lambda.ai.*` is never touched.
#            It persists between runs: embeddings sync by set difference, so only chunks this change altered re-embed.
#   * lake:  a temporary folder; the PDF is the lake's CURRENT version (no request to the Câmara site: a source that is
#            down must not fail a pull request). The cClassTrib table (ADR 0010) is read, never written, from the live
#            lake's RTC landing (RTC_LAKE) and loaded into lambda_ci with its bridge, for the rtc cases of lc05/lc06.
#   * audit: pipeline `lc214_ci`, run id ci__<ref>__<sha12>: the gate's runs show up in audit and in Grafana.
#   * models: the shared HF cache and Ollama, offline.
# Before judging, the baseline ratchet (pipelines/lc214/baseline_ratchet.py) refuses a baseline lowered without the PR
# label `baseline-lowered` (LC214_ALLOW_LOWER=1).
set -euo pipefail
cd "$(dirname "$0")/.."
ANSWERS=0; [[ "${1:-}" == "--answers" ]] && ANSWERS=1
PY=${PY:-$HOME/.envs/env-ai/bin/python}
SHA=$(git rev-parse --short=12 HEAD)
REF=${GITHUB_HEAD_REF:-$(git rev-parse --abbrev-ref HEAD)}
export LAMBDA_RUN_ID="ci__${REF//\//-}__${SHA}_$(date +%H%M%S)"
export LAMBDA_PG_DSN="dbname=lambda_ci host=/var/run/postgresql connect_timeout=5"
export HF_HOME=/mnt/datalake/models/hf HF_HUB_OFFLINE=1 HF_HUB_DISABLE_TELEMETRY=1 TOKENIZERS_PARALLELISM=false
WORK=$(mktemp -d /srv/scratch/lc214-ci.XXXXXX)
trap 'rm -rf "$WORK"' EXIT
export LC214_LAKE="file://$WORK/lake"
say() { printf '\n\033[1m== %s\033[0m\n' "$*"; }

say "ratchet: baselines of this change vs ${BASE_REF:-origin/master}"
git fetch -q origin master 2>/dev/null || true
set +e; $PY -m pipelines.lc214.baseline_ratchet --base-ref "${BASE_REF:-origin/master}" \
    $([[ "${LC214_ALLOW_LOWER:-0}" == 1 ]] && echo --allow-lower); rc=$?; set -e
[[ $rc == 1 ]] && exit 1

say "database lambda_ci (idempotent DDL)"
psql -d lambda -tAc "SELECT 1 FROM pg_database WHERE datname = 'lambda_ci'" | grep -q 1 || createdb lambda_ci
psql -d lambda_ci -v ON_ERROR_STOP=1 -q -f infra/postgres/lc214_schema.sql 2>&1 | grep -v NOTICE || true
psql -d lambda_ci -v ON_ERROR_STOP=1 -q -f infra/postgres/rtc_schema.sql 2>&1 | grep -v NOTICE || true

say "lake: the current PDF of the live lake -> $WORK"
PDF=$($PY -c "import json;m=json.load(open('/mnt/datalake/lake/landing/lc214/manifest.json'));\
print('/mnt/datalake/lake/'+[v for v in m['versions'] if v['sha256']==m['current']][0]['pdf'])")
R="$PY -m pipelines.commons.run_script --pipeline lc214_ci"
$R --task extract_source --layer landing -- pipelines.lc214.lc01_extract --pdf "$PDF"
$R --task parse_dispositivos --layer silver -- pipelines.lc214.lc02_parse
$R --task build_chunks --layer silver -- pipelines.lc214.lc03_chunks --tokens tokenizer
$R --task golden_contract --layer quality -- pipelines.lc214.golden
$R --task load_postgres --layer ai -- pipelines.lc214.lc04_load || [[ $? == 99 ]]
$R --task embed_chunks --layer ai -- pipelines.lc214.lc04_embed || [[ $? == 99 ]]

say "cClassTrib table + bridge into lambda_ci (ADR 0010; the live lake's RTC landing, read only)"
export RTC_LAKE=file:///mnt/datalake/lake
$R --task rtc_load_reference --layer bronze -- pipelines.rtc.rtc02_load || [[ $? == 99 ]]
$R --task rtc_link_lc214 --layer ai -- pipelines.rtc.rtc03_lc214 || [[ $? == 99 ]]

say "retrieval gate (lc05) vs pipelines/lc214/eval_baseline.yml"
$R --task evaluate_retrieval --layer quality -- pipelines.lc214.lc05_eval --lake none
if [[ $ANSWERS == 1 ]]; then
  say "answer gate (lc06, dev subset) vs pipelines/lc214/answer_baseline.yml"
  $R --task generate_answers --layer quality -- pipelines.lc214.lc06_generate --golden --dev --gate --lake none
fi
$PY -m pipelines.commons.finalize_run --pipeline lc214_ci --run-id "$LAMBDA_RUN_ID"
say "gate passed ($LAMBDA_RUN_ID)"
