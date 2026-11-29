"""Which official cClassTrib rest on the provisions an answer cites? The reverse panel of the chat (ADR 0010, level 1).

The bridge (rtc03, `ai.rtc_lc214_fundamento`) resolved each legal reference of the Receita's table into LC 214
provision ids. Read backwards, it tells the auditor which classifications an answer's provisions ground:

    answer cites art-138:par-2  ->  bridge rows on art-138:par-2 (exact), on art-138:par-2:inc-I (inside it) or on
                                    art-138 (the provision that contains it)  ->  one item per classification

SQL only, no LLM, nothing written: the answer, the prompt and the barriers do not change. `bridge_rows` reads the
current classifications once (the chat caches it); `panel` is pure and unit-tested. A missing RTC load (no
`rtc` views yet) gives no rows, so the panel simply does not appear.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date

# exact first: the table points at what the answer cites; then inside it; then the provision that contains it
RELATIONS = ("exato", "dentro", "acima")
TRIBUTO_LABEL = {"CBS": "CBS", "IBSUF": "IBS UF", "IBSMun": "IBS Mun", "IS": "IS"}

BRIDGE_SQL = """
SELECT b.cltr_id, b.grupo_tributo, b.cst, b.cclasstrib, b.cclasstrib_descricao, b.dt_inicio_vigencia,
       b.dt_fim_vigencia, b.dispositivo_id, b.citacao, b.rtc_sha,
       coalesce((SELECT jsonb_object_agg(r.tributo, r.p_reducao)
                 FROM rtc.rtc_percentual_reducao AS r
                 WHERE r.cltr_id = b.cltr_id AND r.p_reducao > 0
                   AND r.dt_inicio_vigencia <= greatest(current_date, b.dt_inicio_vigencia)
                   AND r.dt_fim_vigencia_efetiva >= current_date), '{}'::jsonb) AS reducoes
FROM rtc.br_cclasstrib_lc214 AS b
WHERE b.dispositivo_id IS NOT NULL
  AND coalesce(b.dt_fim_vigencia, date '9999-12-31') >= current_date
"""
COLUMNS = ("cltr_id", "grupo_tributo", "cst", "cclasstrib", "descricao", "dt_inicio_vigencia", "dt_fim_vigencia",
           "dispositivo_id", "citacao", "rtc_sha", "reducoes")


def bridge_rows(cur) -> list[dict]:
    """Current classifications with a provision of the LC 214 behind them, one row per (classification, provision).
    Empty when the RTC was never loaded (the views are created by rtc02 after the first load)."""
    cur.execute("SELECT to_regclass('rtc.br_cclasstrib_lc214') IS NOT NULL")
    if not cur.fetchone()[0]:
        return []
    cur.execute(BRIDGE_SQL)
    return [dict(zip(COLUMNS, row)) for row in cur.fetchall()]


def relation(cited: str, bridged: str) -> str | None:
    """How the table's provision sits against the cited one: exato | dentro (inside it) | acima (contains it)."""
    if bridged == cited:
        return "exato"
    if bridged.startswith(cited + ":"):
        return "dentro"
    if cited.startswith(bridged + ":"):
        return "acima"
    return None


@dataclass
class Item:
    cclasstrib: str
    grupo_tributo: str
    cst: str
    descricao: str
    dt_inicio_vigencia: date | None
    reducoes: dict[str, float]
    rtc_sha: str | None
    links: list[tuple[str, str]] = field(default_factory=list)       # (the table's citation, relation)

    @property
    def rank(self) -> int:
        return min(RELATIONS.index(rel) for _, rel in self.links)


def panel(cited: list[str], rows: list[dict]) -> list[Item]:
    """One item per classification whose bridge provision is, is inside, or contains a cited provision; the closest
    relation first, then by group and code."""
    items: dict[int, Item] = {}
    for row in rows:
        rels = [r for r in (relation(c, row["dispositivo_id"]) for c in cited) if r]
        if not rels:
            continue
        item = items.setdefault(row["cltr_id"], Item(
            row["cclasstrib"], row["grupo_tributo"], row["cst"], row["descricao"], row["dt_inicio_vigencia"],
            {k: float(v) for k, v in (row.get("reducoes") or {}).items()}, row.get("rtc_sha")))
        link = (row["citacao"] or row["dispositivo_id"], min(rels, key=RELATIONS.index))
        if link not in item.links:
            item.links.append(link)
    return sorted(items.values(), key=lambda i: (i.rank, i.grupo_tributo, i.cclasstrib))


def reduction_text(reducoes: dict[str, float]) -> str:
    """"redução de 60%" when every tribute has the same reduction, else each one; "" when none."""
    if not reducoes:
        return ""
    values = set(reducoes.values())
    if len(values) == 1:
        return f"redução de {_pct(values.pop())}"
    return "redução " + ", ".join(f"{TRIBUTO_LABEL.get(t, t)} {_pct(v)}" for t, v in sorted(reducoes.items()))


def _pct(v: float) -> str:
    return f"{v:g}%".replace(".", ",")


LINK_TEXT = {"exato": "{c}", "dentro": "{c} (dentro do dispositivo citado)",
             "acima": "{c} inteiro (contém o dispositivo citado)"}


def item_markdown(item: Item, today: date | None = None) -> str:
    """One line of the panel: code, group, CST, description, reduction, validity, and where the table points."""
    today = today or date.today()
    parts = [f"**{item.cclasstrib}** · {item.grupo_tributo} · CST {item.cst} — {_md(item.descricao)}"]
    if red := reduction_text(item.reducoes):
        parts.append(red)
    if item.dt_inicio_vigencia and item.dt_inicio_vigencia > today:
        parts.append(f"vigente a partir de {item.dt_inicio_vigencia:%d/%m/%Y}")
    where = "; ".join(LINK_TEXT[rel].format(c=_md(c)) for c, rel in item.links)
    return " · ".join(parts) + f"  \ntabela aponta: {where}"


def _md(text: str) -> str:
    """Table text shown with st.markdown: `$` would start LaTeX, `*` and `_` emphasis."""
    return (text or "").replace("$", "\\$").replace("*", "\\*").replace("_", "\\_")
