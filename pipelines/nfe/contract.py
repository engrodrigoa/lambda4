"""NF-e source contract (project 4, ADR 0012): delivery batches, identity, landing paths, bronze columns.

A delivery batch is one folder written by the source (pipelines/nfe/simulator/gen_nfe.py) into
`<landing>/nfe/inbox/<lote>/`: one XML per document (`<chNFe>-procNFe.xml`, `<chNFe>_110111_01-procEventoNFe.xml`,
resends `...-reenvioN.xml`) and `controle_lote.json`, written last and atomically. The control file is the contract:
contract 2 lists every file with its size and sha256; contract 1 (the original generator) only declares counts.
"""
from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

PIPELINE = "nfe"
CONTROL_FILE = "controle_lote.json"
XML_GLOB = "*.xml"

# batch_id = <lote>__<sha12>: the lote part ends up in a Delta predicate and in folder names, so it is restricted to a
# safe alphabet; a folder outside it is rejected at claim time, never interpolated.
LOTE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
BATCH_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}__[0-9a-f]{12}$")

DOC_TYPES = ("nfe", "evento", "unknown")

BRONZE_DATABASE = "nfe_bronze"
BRONZE_TABLE = f"{BRONZE_DATABASE}.xml_raw"
BRONZE_COLUMNS = [
    ("_batch_id", "string"), ("file_name", "string"), ("_file_sha256", "string"), ("bytes", "bigint"),
    ("doc_type", "string"), ("xml", "string"), ("decode_error", "boolean"), ("_run_id", "string"),
    ("_ingested_at", "timestamp"), ("_claim_month", "int"),
]


# ------------------------------------------------------------------------------------------------- identity
def batch_id(lote: str, control_bytes: bytes) -> str:
    """Identity of a delivery (ADR 0012 §1): the folder name is reused by the source, the control file is not (it
    carries the seed and the generation time). Same rule as the simulator's `batch_id` (tested)."""
    return f"{lote}__{hashlib.sha256(control_bytes).hexdigest()[:12]}"


def valid_batch_id(value: str) -> bool:
    return bool(BATCH_ID_RE.match(value))


def key_dv(chave43: str) -> str:
    """Check digit of the access key: mod 11, weights 2..9 from the right, value = ASCII code - 48 (the rule of the
    alphanumeric CNPJ; digits keep their value). Remainder < 2 -> 0."""
    total, weight = 0, 2
    for ch in reversed(chave43):
        total += (ord(ch) - 48) * weight
        weight = 2 if weight == 9 else weight + 1
    r = total % 11
    return "0" if r < 2 else str(11 - r)


def key_valid(chave: str) -> bool:
    return (len(chave) == 44 and chave.isascii() and chave.isalnum() and chave[:2].isdigit()
            and key_dv(chave[:43]) == chave[43])


# ------------------------------------------------------------------------------------------------- control file
@dataclass(frozen=True)
class ControlFile:
    """Parsed controle_lote.json. `files` maps file name -> (bytes, sha256) when the contract lists them."""

    lote: str
    contract: int
    files_declared: int
    notes_declared: int | None
    vnf_declared: str | None
    dh_emi_min: str | None
    dh_emi_max: str | None
    seed: int | None
    generated_at: str | None
    files: dict[str, tuple[int, str]] = field(default_factory=dict)

    @property
    def lists_files(self) -> bool:
        return self.contract >= 2


class ControlFileError(ValueError):
    """The control file is unreadable or breaks the contract: the batch is rejected (ADR 0012 §4)."""


def parse_control(raw: bytes) -> ControlFile:
    try:
        doc: dict[str, Any] = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ControlFileError(f"not JSON: {exc}") from None
    if not isinstance(doc, dict):
        raise ControlFileError("not a JSON object")
    lote, declared = doc.get("lote"), doc.get("arquivos")
    if not isinstance(lote, str) or not LOTE_RE.match(lote):
        raise ControlFileError(f"lote missing or outside [A-Za-z0-9._-]: {lote!r}")
    if not isinstance(declared, int) or declared < 0:
        raise ControlFileError(f"arquivos missing or not a count: {declared!r}")
    contract = doc.get("contrato", 1)
    files: dict[str, tuple[int, str]] = {}
    if contract >= 2:
        listed = doc.get("arquivos_lista")
        if not isinstance(listed, list):
            raise ControlFileError("contract 2 without arquivos_lista")
        for f in listed:
            try:
                name, size, sha = f["nome"], int(f["bytes"]), str(f["sha256"]).lower()
            except (KeyError, TypeError, ValueError):
                raise ControlFileError(f"bad entry in arquivos_lista: {f!r}") from None
            if "/" in name or "\\" in name or name in files or not re.fullmatch(r"[0-9a-f]{64}", sha):
                raise ControlFileError(f"bad entry in arquivos_lista: {f!r}")
            files[name] = (size, sha)
        if len(files) != declared:
            raise ControlFileError(f"arquivos={declared} but arquivos_lista has {len(files)} entries")
    return ControlFile(lote=lote, contract=int(contract), files_declared=declared, notes_declared=doc.get("notas"),
                       vnf_declared=doc.get("soma_vnf"), dh_emi_min=doc.get("dh_emi_min"),
                       dh_emi_max=doc.get("dh_emi_max"), seed=doc.get("seed"), generated_at=doc.get("gerado_em"),
                       files=files)


# ------------------------------------------------------------------------------------------------- landing paths
@dataclass(frozen=True)
class NfeLanding:
    """`<LANDING_URI>/nfe/{inbox,custody,rejected,truth}` (ADR 0012 §1). inbox and custody are on the same volume, so
    the claim is one atomic rename."""

    root: Path

    @classmethod
    def from_uri(cls, uri: str) -> NfeLanding:
        parsed = urlparse(uri)
        if parsed.scheme not in ("", "file"):
            raise NotImplementedError(f"LANDING_URI scheme '{parsed.scheme}' is not implemented (only file://)")
        return cls(Path(parsed.path) / PIPELINE)

    @property
    def inbox(self) -> Path:
        return self.root / "inbox"

    @property
    def truth(self) -> Path:
        return self.root / "truth"

    def custody(self, claim_month: int, bid: str) -> Path:
        return self.root / "custody" / str(claim_month) / bid

    def rejected(self, claim_month: int, name: str) -> Path:
        return self.root / "rejected" / str(claim_month) / name

    def custody_batches(self) -> list[tuple[int, str, Path]]:
        """Every claimed batch: (claim_month, batch_id, path). One folder per month, one per batch."""
        base = self.root / "custody"
        out = []
        if base.is_dir():
            for month_dir in sorted(p for p in base.iterdir() if p.is_dir() and p.name.isdigit()):
                for d in sorted(p for p in month_dir.iterdir() if p.is_dir()):
                    out.append((int(month_dir.name), d.name, d))
        return out


def xml_files(folder: Path) -> list[Path]:
    return sorted(p for p in folder.glob(XML_GLOB) if p.is_file())


def sha256_file(path: Path) -> tuple[int, str]:
    h = hashlib.sha256()
    size = 0
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
            size += len(chunk)
    return size, h.hexdigest()
