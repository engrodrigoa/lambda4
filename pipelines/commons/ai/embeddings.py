"""Embedding model shared by every RAG step (chunking, embedding, retrieval, evaluation).

One place decides the model, so the vectors lc04_embed writes and the query vectors of the retriever, lc05 and lc06
can never come from different models. A model change is governed: lc04_embed detects it and rebuilds the vector
store (resizing the column), and the retrieval gate (lc05) decides if the new model is good enough.

lambda4 (ADR 0007): the model is chosen by measurement on this machine (CPU only), see docs/adr/0008. Each model
has a profile: the prefixes it was trained with (asymmetric retrieval: short query x longer passage) and the
longest input it reads. The CHUNKS do not depend on the embedding model: lc03 sizes them with a fixed tokenizer
(LC214_CHUNK_TOKENIZER, the XLM-R tokenizer of e5, limit 512), so swapping the model is a one-variable experiment
on identical chunks. A model whose window is shorter than the chunk limit is refused (it would truncate silently).
"""
from __future__ import annotations

import os
from dataclasses import dataclass

DEFAULT_MODEL = "BAAI/bge-m3"          # ADR 0008: chosen by the lc05 sweep on this CPU (e5-small = datalabs)


@dataclass(frozen=True)
class Profile:
    query_prefix: str
    passage_prefix: str
    max_seq: int                 # tokens the model reads (special tokens included); longer input is truncated


_E5 = Profile("query: ", "passage: ", 512)
_QWEN3_INSTRUCT = ("Instruct: Given a question about Brazilian tax law (Lei Complementar 214/2025), retrieve the "
                   "provisions of the law that answer it\nQuery: ")

PROFILES: dict[str, Profile] = {
    "intfloat/multilingual-e5-small": _E5,
    "intfloat/multilingual-e5-base": _E5,
    "intfloat/multilingual-e5-large": _E5,
    "intfloat/multilingual-e5-large-instruct": Profile(
        "Instruct: Given a question about Brazilian tax law, retrieve the provisions that answer it\nQuery: ", "", 512),
    "BAAI/bge-m3": Profile("", "", 8192),
    "Qwen/Qwen3-Embedding-0.6B": Profile(_QWEN3_INSTRUCT, "", 32768),
    "Qwen/Qwen3-Embedding-4B": Profile(_QWEN3_INSTRUCT, "", 32768),
}

MODEL_NAME = os.getenv("RAG_EMBEDDING_MODEL", DEFAULT_MODEL)
# the input window used at encode time: chunks are <= 512 tokens, a larger window only costs memory
ENCODE_MAX_SEQ = int(os.getenv("RAG_ENCODE_MAX_SEQ", "1024"))


def profile(name: str = MODEL_NAME) -> Profile:
    try:
        return PROFILES[name]
    except KeyError:
        raise ValueError(f"embedding model {name!r} has no profile in pipelines/commons/ai/embeddings.py "
                         "(prefixes and window must be declared before it can be used)") from None


QUERY_PREFIX = profile().query_prefix
PASSAGE_PREFIX = profile().passage_prefix


def load_model(name: str = MODEL_NAME):
    """Load the sentence-transformers model (heavy import only when a step really needs it)."""
    threads = os.getenv("RAG_TORCH_THREADS")
    if threads:
        import torch

        torch.set_num_threads(int(threads))
    from sentence_transformers import SentenceTransformer

    model = SentenceTransformer(name, trust_remote_code=False)
    model.max_seq_length = min(profile(name).max_seq, ENCODE_MAX_SEQ)
    return model


def model_dim(model) -> int:
    get = getattr(model, "get_embedding_dimension", None) or model.get_sentence_embedding_dimension
    return int(get())


def encode_passages(model, texts: list[str], batch_size: int = 64, name: str = MODEL_NAME):
    prefix = profile(name).passage_prefix
    return model.encode([f"{prefix}{t}" for t in texts], normalize_embeddings=True,
                        batch_size=batch_size, show_progress_bar=False)


def encode_query(model, text: str, name: str = MODEL_NAME) -> list[float]:
    return model.encode([f"{profile(name).query_prefix}{text}"], normalize_embeddings=True)[0].tolist()
