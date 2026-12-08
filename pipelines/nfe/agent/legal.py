"""NF-e agent legal source (ADR 0015 §2): the LC 214 provisions behind a fact pack, with their literal text.

Two ways in:

    rule grounds   the catalog's `lc214:art.343` / `lc214:art.65-78` -> provision ids `lc214-2025:art-343`, ...;
                   grounds that are not an article (`lc214:annexes`, `rtc:...`, `nt:UB16-10`) become labels
    RTC bridge     the cClassTrib codes of the findings -> the provisions `ai.rtc_lc214_fundamento` links to them
                   (through `pipelines.rtc.serving`, the same reading the LC 214 assistant uses, ADR 0010)

Texts come from `ai.lc214_dispositivo` (the provision and everything below it, in the law's order, capped). The
source is injected: `PgLegal` reads Postgres, `StaticLegal` serves tests, `NoLegal` keeps a report possible when
Postgres is down (the legal basis is then empty and the report says so).
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Protocol

LAW_ID = "lc214-2025"
LAW_NAME = "LC 214/2025"
TEXT_CHARS = 900                      # per provision shown: enough for a caput and its first items
ART_GROUND = re.compile(r"lc214:art\.(\d+)(?:-(\d+))?$")
MAX_RANGE = 20                        # `lc214:art.65-78` is 14 articles; a longer range is a typo


def ground_ids(grounds: list[str] | None) -> list[str]:
    """Article grounds of a rule -> provision ids, in order, each once."""
    out: list[str] = []
    for g in grounds or []:
        m = ART_GROUND.match(g.strip())
        if not m:
            continue
        lo, hi = int(m.group(1)), int(m.group(2) or m.group(1))
        for art in range(lo, min(hi, lo + MAX_RANGE - 1) + 1):
            pid = f"{LAW_ID}:art-{art}"
            if pid not in out:
                out.append(pid)
    return out


GROUND_LABELS = {"lc214:annexes": f"{LAW_NAME}, anexos (listas de NCM/NBS por regime)",
                 "lc214:base-rules": f"{LAW_NAME}, regras de base de cálculo",
                 "lc214:returns": f"{LAW_NAME}, devoluções e cancelamentos"}


def ground_label(g: str) -> str | None:
    """A ground that is not an article -> words for the reader (None for article grounds)."""
    if ART_GROUND.match(g):
        return None
    if g in GROUND_LABELS:
        return GROUND_LABELS[g]
    kind, _, rest = g.partition(":")
    if kind == "rtc":
        return f"tabela RTC/cClassTrib ({rest})"
    if kind == "nt":
        return f"NT 2025.002, regra de validação {rest}"
    return g


def label_of(pid: str) -> str:
    """`lc214-2025:art-11:par-1:inc-VIII:ali-a` -> `art. 11, § 1º, inciso VIII, alínea a`."""
    parts = pid.split(":")[1:]
    words = []
    for p in parts:
        kind, _, value = p.partition("-")
        if kind == "art":
            words.append(f"art. {value}")
        elif kind == "par":
            words.append("parágrafo único" if value == "unico" else f"§ {value}º")
        elif kind == "inc":
            words.append(f"inciso {value}")
        elif kind == "ali":
            words.append(f"alínea {value}")
    return ", ".join(words)


def path_of(pid: str) -> dict[str, str]:
    """`lc214-2025:art-11:inc-VIII` -> {"art": "11", "inc": "VIII"} (the keys of lc214.router.Citation)."""
    out = {}
    for p in pid.split(":")[1:]:
        kind, _, value = p.partition("-")
        out[kind] = value
    return out


class LegalSource(Protocol):
    law_version: str | None

    def provisions(self, ids: list[str]) -> dict[str, str]: ...      # id -> literal text (missing ids absent)
    def anchors(self, codes: list[str]) -> dict[str, list[str]]: ...  # cClassTrib -> provision ids (bridge)


@dataclass
class NoLegal:
    law_version: str | None = None
    reason: str = "legal_source_unavailable"

    def provisions(self, ids):
        return {}

    def anchors(self, codes):
        return {}


@dataclass
class StaticLegal:
    """Tests: fixed texts and bridge."""
    texts: dict[str, str] = field(default_factory=dict)
    bridge: dict[str, list[str]] = field(default_factory=dict)
    law_version: str | None = "000000000000"

    def provisions(self, ids):
        return {i: self.texts[i] for i in ids if i in self.texts}

    def anchors(self, codes):
        return {c: list(self.bridge.get(c, [])) for c in codes if self.bridge.get(c)}


class PgLegal:
    """The law and the RTC bridge in Postgres (read once per connection)."""

    def __init__(self, conn):
        self.conn = conn
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass('ai.lc214_dispositivo') IS NOT NULL")
            self.has_law = bool(cur.fetchone()[0])
            self.law_version = None
            if self.has_law:
                cur.execute("SELECT min(source_sha256), count(DISTINCT source_sha256) FROM ai.lc214_dispositivo")
                sha, n = cur.fetchone()
                self.law_version = sha[:12] if sha and n == 1 else None
        self._serving = None

    def provisions(self, ids: list[str]) -> dict[str, str]:
        if not self.has_law or not ids:
            return {}
        out: dict[str, str] = {}
        with self.conn.cursor() as cur:
            for pid in ids:
                cur.execute("SELECT rotulo, texto FROM ai.lc214_dispositivo WHERE dispositivo_id = %s "
                            "OR dispositivo_id LIKE %s ORDER BY ordem", (pid, pid + ":%"))
                rows = cur.fetchall()
                if rows:
                    text = " ".join(t if t.startswith(r) else f"{r} {t}" for r, t in rows)
                    out[pid] = text if len(text) <= TEXT_CHARS else text[:TEXT_CHARS].rsplit(" ", 1)[0] + " […]"
        return out

    def anchors(self, codes: list[str]) -> dict[str, list[str]]:
        if self._serving is None:
            from pipelines.rtc.serving import load

            with self.conn.cursor() as cur:
                self._serving = load(cur) or False
        if not self._serving:
            return {}
        out = {}
        for code in codes:
            ids: list[str] = []
            for s in self._serving.by_code.get(code, []):
                if s.classe.grupo_tributo == "IS":           # the NF-e auditor checks IBS/CBS (ADR 0013)
                    continue
                ids += [a for a in s.classe.anchors if a not in ids]
            if ids:
                out[code] = ids
        return out


def connect_legal() -> LegalSource:
    """Postgres when reachable; NoLegal (and the reason) otherwise. Never raises."""
    try:
        from pipelines.commons.pg import connect

        conn = connect()
        return PgLegal(conn)
    except Exception as exc:  # noqa: BLE001 - the audit never depends on the law being reachable (ADR 0015)
        return NoLegal(reason=f"legal_source_unavailable: {type(exc).__name__}")
