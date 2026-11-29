"""LC 214 preflight: what the RAG needs before it touches data (DAG task `preflight`).

BLOCK  preflight.datalake_mounted        /mnt/datalake is a mountpoint (the lake, the HF cache and Ollama's models)
BLOCK  preflight.pgvector                extension vector and the ai.* tables exist (infra/postgres/lc214_schema.sql)
BLOCK  preflight.embedding_model_cached  the embedding model is in the HF cache: tasks run with HF_HUB_OFFLINE=1, so a
                                         model swap is a deliberate download, never a surprise inside a DAG run
WARN   preflight.ollama                  Ollama answers and has LC214_GEN_MODEL (else generate_answers exits 99,
                                         skip_reason optional_layer_missing, and the liveness check warns)
WARN   preflight.free_space              datalake disk above LC214_MIN_FREE_GB
The datalake is a USB disk that has failed to mount after a reboot (2026-11-28: fsck killed by the 10 s timeout):
this is the check that names it, instead of a FileNotFoundError three tasks later.
"""
from __future__ import annotations

import os
import shutil
import sys

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../..")))

from pipelines.commons.task import TaskRun, run_task  # noqa: E402

DATALAKE = os.getenv("LC214_DATALAKE_MOUNT", "/mnt/datalake")
MIN_FREE_GB = float(os.getenv("LC214_MIN_FREE_GB", "20"))
TABLES = ("ai.lc214_dispositivo", "ai.lc214_artigo", "ai.lc214_chunk", "ai.llm_call", "ai.lc214_trace")


def hf_cached(model: str) -> bool:
    home = os.getenv("HF_HOME", os.path.expanduser("~/.cache/huggingface"))
    snap = os.path.join(home, "hub", "models--" + model.replace("/", "--"), "snapshots")
    return os.path.isdir(snap) and any(os.scandir(snap))


def main(task: TaskRun) -> None:
    from pipelines.commons.ai.db import get_pg_connection
    from pipelines.commons.ai.embeddings import MODEL_NAME
    from pipelines.lc214.lc06_generate import GEN_MODEL, GenError, OllamaClient

    mounted = os.path.ismount(DATALAKE)
    task.check("preflight.datalake_mounted", mounted, message=f"{DATALAKE} " + (
        "mounted" if mounted else "is NOT mounted: sudo systemctl start mnt-datalake.mount (see CLAUDE.md storage)"))
    free_gb = round(shutil.disk_usage(DATALAKE).free / 1e9, 1)
    task.check("preflight.free_space", free_gb >= MIN_FREE_GB, observed=free_gb, threshold=MIN_FREE_GB,
               message=f"{free_gb} GB free on {DATALAKE}")

    conn = get_pg_connection(application_name="lambda4-lc214-preflight")
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT extversion FROM pg_extension WHERE extname = 'vector'")
            ext = cur.fetchone()
            missing = []
            for t in TABLES:
                cur.execute("SELECT to_regclass(%s)", (t,))
                if cur.fetchone()[0] is None:
                    missing.append(t)
    finally:
        conn.close()
    task.check("preflight.pgvector", bool(ext) and not missing, message=(
        f"pgvector {ext[0] if ext else 'missing'}" + (f"; missing {missing}: psql -d lambda -f "
                                                      "infra/postgres/lc214_schema.sql" if missing else "")))
    task.metric(pgvector=ext[0] if ext else None, embedding_model=MODEL_NAME, gen_model=GEN_MODEL)

    task.check("preflight.embedding_model_cached", hf_cached(MODEL_NAME),
               message=f"{MODEL_NAME} in the HF cache" if hf_cached(MODEL_NAME) else
               f"{MODEL_NAME} not cached: HF_HOME=/mnt/datalake/models/hf hf download {MODEL_NAME}")
    try:
        digest = OllamaClient().digest()
        task.check("preflight.ollama", True, message=f"{GEN_MODEL}@{digest}")
        task.metric(gen_model_digest=digest)
    except GenError as exc:
        task.check("preflight.ollama", False, message=str(exc))


if __name__ == "__main__":
    sys.exit(run_task(main, pipeline="lc214", task_id=os.environ.get("AIRFLOW_CTX_TASK_ID") or "preflight",
                      layer="ctrl"))
