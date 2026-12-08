"""NF-e agent guards (ADR 0015 §5): what a narrative may state, checked without an LLM.

    numbers    every number in the text is a number of the fact pack (pt-BR `1.234,56`, plain `1234.56`, integers,
               percentages by value); the pack's numbers are its numeric values, the numbers written in its strings
               (keys, codes, provision ids, "NT 2025.002") and the day / month / year of its dates and YYYYMM months.
               The law's literal text grounds only percentages (as in `commons/ai/numbers.py`): a narrative must not
               borrow an amount from a provision.
    citations  an LC 214 provision the text cites (lc214.router.parse_citations) is in the legal basis: same
               article, and every level both name (§, inciso, alínea) equal, so citing the article of a provision
               shown, or a provision below it, is fine, and a sibling inciso is not
    rule ids   `A01`..`F02` named in the text are rules of the fact pack

Rule ids and formatted CNPJs are read before numbers (the `01` of `B01` is not a number; `50.536.354/0001-23` is
the CNPJ `50536354000123`). Numbers written as words are not read.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

RULE_ID = re.compile(r"\b[A-F][0-9]{2}\b")
CNPJ_FMT = re.compile(r"\b([0-9A-Z]{2})\.([0-9A-Z]{3})\.([0-9A-Z]{3})/([0-9A-Z]{4})-([0-9]{2})\b")
NUMBER = re.compile(r"(?<![\w])(\d{1,3}(?:\.\d{3})+(?:,\d+)?|\d+(?:[.,]\d+)?)(?![\w])(\s*%)?")
HEX = re.compile(r"(?=[0-9]*[a-f])[0-9a-f]{12,}")       # hashes (a key or a CNPJ is all digits: kept)
TEXT_KEYS = ("texto",)                     # law text: grounds percentages only
SKIP_KEYS = ("finding_id",)


def _dec(s: str) -> Decimal | None:
    try:
        return Decimal(s)
    except InvalidOperation:
        return None


def candidates(token: str) -> set[Decimal]:
    """Every value a written number may mean: '1.234' is 1234 (pt-BR thousands) or 1.234 (plain decimal)."""
    out = set()
    if re.fullmatch(r"\d{1,3}(?:\.\d{3})+(?:,\d+)?", token):
        out.add(_dec(token.replace(".", "").replace(",", ".")))
    if re.fullmatch(r"\d+,\d+", token):
        out.add(_dec(token.replace(",", ".")))
    if re.fullmatch(r"\d+(?:\.\d+)?", token):
        out.add(_dec(token))
    return {d for d in out if d is not None}


@dataclass
class Found:
    token: str
    values: set[Decimal]
    percent: bool


def _prepare(text: str) -> str:
    text = RULE_ID.sub(" ", text or "")
    return CNPJ_FMT.sub(lambda m: "".join(m.groups()), text)


def text_numbers(text: str) -> list[Found]:
    return [Found(m.group(1), candidates(m.group(1)), bool(m.group(2))) for m in NUMBER.finditer(_prepare(text))]


def _yyyymm(d: Decimal, out: set[Decimal]) -> None:
    if d == d.to_integral_value() and 200001 <= d <= 209912 and 1 <= int(d) % 100 <= 12:
        out.update({Decimal(int(d) // 100), Decimal(int(d) % 100)})


def pack_numbers(obj: Any) -> tuple[set[Decimal], set[Decimal]]:
    """(numbers, percentages-only numbers) of a fact pack body (native values or its JSON form)."""
    nums: set[Decimal] = set()
    pcts: set[Decimal] = set()

    def walk(v: Any, key: str = "") -> None:
        if key in SKIP_KEYS:
            return
        if isinstance(v, bool) or v is None:
            return
        if isinstance(v, int | float | Decimal):
            d = Decimal(str(v))
            nums.update({d, abs(d)})
            _yyyymm(d, nums)
        elif isinstance(v, datetime | date):
            nums.update({Decimal(v.year), Decimal(v.month), Decimal(v.day)})
        elif isinstance(v, str):
            if key in TEXT_KEYS:
                for f in text_numbers(v):
                    if f.percent:
                        pcts.update(f.values)
                return
            if HEX.fullmatch(v):
                return
            if re.fullmatch(r"\d{4}-\d{2}-\d{2}(?:[T ][\d:.+\-]+)?", v):      # an ISO date of the JSON form
                y, m, dd = v[:10].split("-")
                nums.update({Decimal(y), Decimal(m), Decimal(dd)})
                return
            for run in re.findall(r"\d+", v):
                nums.add(Decimal(run))
                _yyyymm(Decimal(run), nums)
            for f in text_numbers(v):
                nums.update(f.values)
        elif isinstance(v, dict):
            for k, x in v.items():
                walk(x, str(k))
        elif isinstance(v, list | tuple | set):
            for x in v:
                walk(x, key)

    walk(obj)
    return nums, pcts


@dataclass
class GuardResult:
    numbers: list[str] = field(default_factory=list)       # numeros_sem_fonte
    citations: list[str] = field(default_factory=list)     # provisions cited outside the legal basis
    rules: list[str] = field(default_factory=list)         # rule ids outside the fact pack
    claims: list[str] = field(default_factory=list)        # a rule's reading that contradicts its facts

    @property
    def ok(self) -> bool:
        return not (self.numbers or self.citations or self.rules or self.claims)

    def as_dict(self) -> dict:
        return {"numeros_sem_fonte": self.numbers, "citacoes_fora_da_base": self.citations,
                "regras_fora_do_pack": self.rules, "afirmacoes_contra_os_fatos": self.claims, "ok": self.ok}

    def feedback(self) -> str:
        """The violations in words, for the one regeneration (ADR 0015 §5)."""
        parts = []
        if self.numbers:
            parts.append("números que não estão nos fatos: " + ", ".join(self.numbers))
        if self.citations:
            parts.append("dispositivos fora da base legal: " + ", ".join(self.citations))
        if self.rules:
            parts.append("regras que não estão nos fatos: " + ", ".join(self.rules))
        if self.claims:
            parts.append("afirmações que contradizem os fatos: " + "; ".join(self.claims))
        return "; ".join(parts)


def unsourced_numbers(text: str, nums: set[Decimal], pcts: set[Decimal]) -> list[str]:
    out = []
    for f in text_numbers(text):
        ok = bool(f.values & nums)
        if not ok and f.percent:
            ok = bool(f.values & pcts) or any(v / 100 in nums for v in f.values)
        if not ok and f.token not in out:
            out.append(f.token + ("%" if f.percent else ""))
    return out


def citation_violations(text: str, legal_basis: list[dict]) -> list[str]:
    from pipelines.lc214.router import LEVELS, parse_citations

    out = []
    for c in parse_citations(text or ""):
        if c.foreign:
            continue
        cited = {"art": c.art, **c.path()}
        fits = any(b["path"].get("art") == c.art
                   and all(b["path"][k] == cited[k] for k in LEVELS if k in b["path"] and k in cited)
                   for b in legal_basis)
        if not fits and c.label() not in out:
            out.append(c.label())
    return out


def rule_violations(text: str, rules: list[str]) -> list[str]:
    allowed = set(rules)
    return sorted({r for r in RULE_ID.findall(text or "") if r not in allowed})


def pack_rules(pack) -> list[str]:
    """The rules a narrative may name: those of the pack and any rule its facts mention (coverage, not judged)."""
    from pipelines.nfe.agent.factpack import canonical

    return sorted(set(pack.rules) | set(RULE_ID.findall(canonical(pack.facts))))


GAP_CLAIM = re.compile(r"lacuna|deveri(?:a|am) ter sido rejeitad|autorizador deveri")
AT_STAKE_CLAIM = re.compile(r"em risco")
NEGATION = re.compile(r"\b(?:sem|nenhum|nenhuma|nao|não|zero|inexiste)\b[^.;:]{0,40}$")


def rule_facts(pack) -> dict[str, dict[str, Decimal]]:
    """Per rule: authorizer-gap findings and tax at stake, as the fact pack states them."""
    f, out = pack.facts, {}
    rows = f.get("rules") if pack.intent == "audit_batch" else f.get("rows") if f.get("dimension") == "rule_id" else []
    for r in rows or []:
        out[r["rule_id"]] = {"gap": Decimal(str(r.get("gap_findings") or 0)),
                             "at_stake": Decimal(str(r.get("at_stake") or 0))}
    for fd in f.get("findings") or []:                       # explain_note: one finding per rule x item
        cur = out.setdefault(fd["rule_id"], {"gap": Decimal(0), "at_stake": Decimal(0)})
        cur["gap"] += 1 if fd.get("authorizer_gap") else 0
        if fd.get("delta_total") and Decimal(str(fd["delta_total"])) > 0 and not pack.facts["note"].get("cancelled"):
            cur["at_stake"] += Decimal(str(fd["delta_total"]))
    return out


def _affirms(pattern: re.Pattern, text: str) -> bool:
    return any(not NEGATION.search(text[:m.start()]) for m in pattern.finditer(text))


def claim_violations(narrative: dict | None, pack) -> list[str]:
    """A reading keyed by a rule must not affirm what that rule's facts deny: an authorizer gap when the rule has
    none, tax at stake when it has none (the numbers guard cannot see a wrong word next to a right number)."""
    facts, out = rule_facts(pack), []
    for x in (narrative or {}).get("leituras") or []:
        rule = str(x.get("chave", "")).strip()
        if rule not in facts:
            continue
        text = str(x.get("texto", "")).lower()
        if facts[rule]["gap"] == 0 and _affirms(GAP_CLAIM, text):
            out.append(f"{rule} não tem achados na lacuna do autorizador")
        if facts[rule]["at_stake"] == 0 and _affirms(AT_STAKE_CLAIM, text):
            out.append(f"{rule} não tem imposto em risco")
    return out


def check(text: str, pack, narrative: dict | None = None) -> GuardResult:
    nums, pcts = pack_numbers(pack.body())
    return GuardResult(numbers=unsourced_numbers(text, nums, pcts),
                       citations=citation_violations(text, pack.legal_basis),
                       rules=rule_violations(text, pack_rules(pack)),
                       claims=claim_violations(narrative, pack))
