"""NF-e agent rendering (ADR 0015 §4): pt-BR formatting, the deterministic tables and the template narrative.

Every number a reader sees in a table comes from here, formatted from the fact pack, never from the model. The
template narrative fills the same sections the LLM writes (`sintese`, `leituras`, `postura`) with fixed sentences,
so a report exists with the model off, down or rejected by the guards.
"""
from __future__ import annotations

from datetime import date, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

MONTHS_PT = ("janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho", "agosto", "setembro", "outubro",
             "novembro", "dezembro")
GRADE_PT = {"critical": "crítica", "major": "alta", "minor": "baixa", None: "—"}
INTERPRETATION_PT = {"to_validate": "a validar", "validated": "validada", "rejected": "rejeitada"}
DIMENSION_PT = {"cclasstrib": "cClassTrib", "emit_cnpj": "emitente", "emit_uf": "UF do emitente", "rule_id": "regra"}
NARRATIVE_TITLES = {"sintese": "Síntese", "leituras": "Leitura dos achados", "postura": "Postura sugerida"}
# posture thresholds (suggestions only: the auditor decides, P2)
FIELD_AUDIT_AT_STAKE = Decimal("10000.00")          # an issuer with more tax at stake than this: field audit
WRITER_PT = {"llm": "modelo de linguagem (narrativa conferida pelos guardas)", "template": "modelo fixo (template)"}


# --------------------------------------------------------------------------- formatters
def _group(digits: str) -> str:
    out = []
    while len(digits) > 3:
        out.insert(0, digits[-3:])
        digits = digits[:-3]
    out.insert(0, digits)
    return ".".join(out)


def num(v: Any, places: int | None = None) -> str:
    """25770 -> '25.770'; Decimal('1234.5') -> '1.234,50' with places=2; None -> '—'."""
    if v is None:
        return "—"
    d = Decimal(str(v))
    if places is not None:
        d = d.quantize(Decimal(1).scaleb(-places), rounding=ROUND_HALF_UP)
    sign = "-" if d < 0 else ""
    text = format(abs(d), "f")
    whole, _, frac = text.partition(".")
    return sign + _group(whole) + ("," + frac if frac else "")


def brl(v: Any) -> str:
    """Decimal('971.91') -> 'R$ 971,91'; negatives as '-R$ 81,21'."""
    if v is None:
        return "—"
    d = Decimal(str(v))
    text = num(abs(d), 2)
    return ("-" if d < 0 else "") + "R$ " + text


def pct(v: Any) -> str:
    return "—" if v is None else num(v) + "%"


def share(part: Any, whole: Any) -> Decimal | None:
    """part / whole in percent, one decimal, half up (a fact of the pack, so the model can quote it)."""
    if not whole:
        return None
    return (Decimal(str(part or 0)) * 100 / Decimal(str(whole))).quantize(Decimal("0.1"), rounding=ROUND_HALF_UP)


def month_label(ym: int | None) -> str:
    if not ym:
        return "—"
    return f"{MONTHS_PT[ym % 100 - 1]} de {ym // 100}"


def months_label(months: list[int]) -> str:
    labels = [month_label(m) for m in months]
    return labels[0] if len(labels) == 1 else ", ".join(labels[:-1]) + " e " + labels[-1]


def day(v: Any) -> str:
    if isinstance(v, datetime):
        return v.strftime("%d/%m/%Y %H:%M")
    if isinstance(v, date):
        return v.strftime("%d/%m/%Y")
    return "—" if v is None else str(v)


def cnpj(v: str | None) -> str:
    """14 characters -> 'AA.AAA.AAA/AAAA-DD' (alphanumeric CNPJ included); anything else as is."""
    if not v or len(v) != 14:
        return v or "—"
    return f"{v[:2]}.{v[2:5]}.{v[5:8]}/{v[8:12]}-{v[12:]}"


def cell(v: Any) -> str:
    text = "—" if v is None else str(v)
    return text.replace("|", "\\|").replace("\n", " ")


def table(headers: list[str], rows: list[list[Any]]) -> str:
    if not rows:
        return "_(nenhuma linha)_"
    lines = ["| " + " | ".join(headers) + " |", "|" + "|".join("---" for _ in headers) + "|"]
    lines += ["| " + " | ".join(cell(v) for v in r) + " |" for r in rows]
    return "\n".join(lines)


# --------------------------------------------------------------------------- tables per intent
def _legal_table(pack) -> str:
    rows = [[b["label"], ", ".join(b["sources"]), b.get("text_available") and "sim" or "não"]
            for b in pack.legal_basis]
    rows += [[g["label"], ", ".join(g["sources"]), "—"] for g in pack.facts.get("other_grounds", [])]
    return table(["Fundamento", "Origem (regra / cClassTrib)", "Texto no contexto"], rows)


def _rules_table(rules: list[dict]) -> str:
    return table(["Regra", "Título", "Gravidade", "Achados", "Lacuna do autorizador", "Itens liderados",
                  "Imposto em risco", "Interpretação"],
                 [[r["rule_id"], r.get("title"), GRADE_PT.get(r.get("grade"), r.get("grade")), num(r["findings"]),
                   num(r.get("gap_findings")), num(r.get("lead_findings") or 0), brl(r.get("at_stake")),
                   INTERPRETATION_PT.get(r.get("interpretation"), r.get("interpretation"))] for r in rules])


def tables(pack) -> list[tuple[str, str]]:
    f = pack.facts
    out: list[tuple[str, str]] = []
    if pack.intent == "audit_batch":
        b, s, n = f["batch"], f["summary"], f["notes"]
        out.append(("Resumo do lote", table(["Medida", "Valor"], [
            ["Lote", b["batch_id"]], ["Meses de emissão", months_label(b["issue_months"])],
            ["Período de emissão", f"{day(s['first_issue'])} a {day(s['last_issue'])}"],
            ["Notas (canceladas)", f"{num(n['notes'])} ({num(n['notes_cancelled'])})"],
            ["Itens (de notas canceladas)", f"{num(s['items'])} ({num(s['items_cancelled'])})"],
            ["Emitentes", num(n["issuers"])],
            ["Itens com achados", f"{num(s['items_with_findings'])} ({pct(f['shares']['items_with_findings_pct'])})"],
            ["Achados no lote (itens + notas)", num(b["findings"])],
            ["Achados críticos", num(b["findings_critical"])],
            ["Achados que o autorizador deveria ter rejeitado", num(b["gap_findings"])],
            ["IBS/CBS destacado (notas autorizadas)", brl(s["v_tax"])],
            ["Δ total (calculado − destacado)", brl(s["delta_total"])],
            ["Imposto em risco (Δ positivo, notas autorizadas)", brl(s["at_stake"])]])))
        out.append(("Achados por regra", _rules_table(f["rules"])))
        out.append(("Itens com maior imposto em risco", table(
            ["Chave de acesso", "Item", "Emissão", "Emitente", "cClassTrib", "NCM", "CFOP", "Regras", "Δ total",
             "Em risco"],
            [[i["chave_acesso"], i["n_item"], day(i["dt_emissao"]), cnpj(i["emit_cnpj"]), i["cclasstrib"], i["ncm"],
              i["cfop"], ", ".join(i.get("rules") or []), brl(i["delta_total"]), brl(i["at_stake"])]
             for i in f["top_items"]])))
        out.append(("Emitentes com achados", table(
            ["Emitente", "UF", "Itens", "Itens com achados", "Achados", "Δ total", "Em risco"],
            [[cnpj(e["emit_cnpj"]), e["emit_uf"], num(e["items"]), num(e["items_with_findings"]),
              num(e["findings"]), brl(e["delta_total"]), brl(e["at_stake"])] for e in f["issuers"]])))
        out.append(("O que não foi julgado (execução de auditoria inteira)", table(
            ["Regra", "Motivo", "Itens/notas"],
            [[r["rule_id"], r["reason"], num(r["items"])] for r in f["not_judged"]])))
    elif pack.intent == "explain_note":
        h = f["note"]
        out.append(("Cabeçalho da nota", table(["Campo", "Valor"], [
            ["Chave de acesso", h["chave_acesso"]], ["Emissão", day(h["dt_emissao"])], ["Modelo", h["modelo"]],
            ["Emitente", f"{cnpj(h['emit_cnpj'])} ({h['emit_uf']})"], ["UF de destino", h["dest_uf"]],
            ["Finalidade", h["fin_nfe"]], ["Situação", "cancelada" if h["cancelled"] else "autorizada"],
            ["Lote", h["batch_id"]], ["Valor da nota", brl(h["v_nf"])],
            ["CBS / IBS UF / IBS Mun destacados", f"{brl(h['v_cbs'])} / {brl(h['v_ibs_uf'])} / {brl(h['v_ibs_mun'])}"],
            ["Achados (itens + nota)", num(h["findings"])], ["Imposto em risco", brl(h["at_stake"])]])))
        out.append(("Itens", table(
            ["Item", "CFOP", "NCM", "cClassTrib", "CST", "Valor", "Base IBS/CBS", "IBS/CBS destacado", "Regras",
             "Δ total", "Em risco"],
            [[i["n_item"], i["cfop"], i["ncm"], i["cclasstrib"], i["cst_ibscbs"], brl(i["vprod"]),
              brl(i["vbc_ibscbs"]), brl(i["v_tax"]), ", ".join(i.get("rules") or []), brl(i["delta_total"]),
              brl(i["at_stake"])] for i in f["items"]])))
        out.append(("Achados", table(
            ["Item", "Regra", "Título", "Gravidade", "Declarado", "Esperado", "Δ total", "Lacuna do autorizador"],
            [[fd["n_item"] or "nota", fd["rule_id"], fd.get("title"), GRADE_PT.get(fd["grade"], fd["grade"]),
              "; ".join(f"{k}={v}" for k, v in (fd.get("declared") or {}).items()),
              "; ".join(f"{k}={v}" for k, v in (fd.get("expected") or {}).items()),
              brl(fd["delta_total"]) + (" (informativo)" if fd.get("delta_informational") else ""),
              "sim" if fd["authorizer_gap"] else "não"] for fd in f["findings"]])))
    elif pack.intent == "indicator":
        dim = f["dimension"]
        keys = {"cclasstrib": ["cclasstrib", "cst_ibscbs"], "emit_cnpj": ["emit_cnpj", "emit_uf"],
                "emit_uf": ["emit_uf"], "rule_id": ["rule_id", "grade"]}[dim]
        heads = {"cclasstrib": "cClassTrib", "cst_ibscbs": "CST", "emit_cnpj": "Emitente", "emit_uf": "UF",
                 "rule_id": "Regra", "grade": "Gravidade"}
        rows = []
        for r in f["rows"]:
            key_cells = [cnpj(r[k]) if k == "emit_cnpj" else GRADE_PT.get(r[k], r[k]) if k == "grade" else r[k]
                         for k in keys]
            rows.append(key_cells + [num(r["findings"]), num(r.get("gap_findings")), brl(r.get("delta_total")),
                                     brl(r["at_stake"])])
        out.append((f"Ranking por {DIMENSION_PT[dim]} — {months_label(f['months'])}", table(
            [heads[k] for k in keys] + ["Achados", "Lacuna do autorizador", "Δ total", "Em risco"], rows)))
        t = f["total"]
        out.append(("Total do período", table(["Medida", "Valor"], [
            ["Achados", num(t["findings"])], ["Lacuna do autorizador", num(t.get("gap_findings"))],
            ["Δ total", brl(t.get("delta_total"))], ["Imposto em risco", brl(t["at_stake"])]])))
    out.append(("Base legal", _legal_table(pack)))
    return out


# --------------------------------------------------------------------------- template narrative
def _posture(at_stake: Decimal, top_issuer_at_stake: Decimal, gaps: int, findings: int) -> str:
    if not findings:
        return "Nenhum achado: não há providência sugerida."
    if top_issuer_at_stake > FIELD_AUDIT_AT_STAKE:
        return ("Sugere-se avaliar fiscalização do emitente com maior imposto em risco "
                f"({brl(top_issuer_at_stake)}); os demais casos cabem em orientação ou autorregularização.")
    if at_stake > 0:
        return (f"O imposto em risco ({brl(at_stake)}) é baixo e disperso: sugere-se orientação ou autorregularização "
                "dos emitentes, sem fiscalização de campo.")
    if gaps:
        return ("Não há imposto em risco; os achados são de leiaute que o autorizador deveria ter rejeitado: "
                "sugere-se orientação aos emitentes.")
    return "Não há imposto em risco: sugere-se orientação aos emitentes."


def template_narrative(pack) -> dict:
    """The narrative's sections from fixed sentences over the fact pack (degraded mode, ADR 0015 §4)."""
    f = pack.facts
    if pack.intent == "audit_batch":
        b, s, n = f["batch"], f["summary"], f["notes"]
        sintese = (f"O lote {b['batch_id']} ({months_label(b['issue_months'])}) tem {num(n['notes'])} notas e "
                   f"{num(s['items'])} itens de {num(n['issuers'])} emitentes. {num(s['items_with_findings'])} itens "
                   f"({pct(f['shares']['items_with_findings_pct'])}) têm achados; o lote soma {num(b['findings'])} "
                   f"achados, {num(b['findings_critical'])} críticos e {num(b['gap_findings'])} que o autorizador "
                   f"deveria ter rejeitado. Imposto em risco: {brl(s['at_stake'])}.")
        leituras = []
        for r in f["rules"]:
            text = (f"{r['rule_id']} ({r.get('title') or 'sem título'}): {num(r['findings'])} achados, gravidade "
                    f"{GRADE_PT.get(r.get('grade'), r.get('grade'))}")
            if r.get("gap_findings"):
                text += f", {num(r['gap_findings'])} na lacuna do autorizador"
            text += f"; imposto em risco {brl(r.get('at_stake'))}." if r.get("at_stake") else "; sem imposto em risco."
            leituras.append({"chave": r["rule_id"], "texto": text})
        top = max((Decimal(str(e["at_stake"] or 0)) for e in f["issuers"]), default=Decimal(0))
        postura = _posture(Decimal(str(s["at_stake"] or 0)), top, int(b["gap_findings"] or 0), int(b["findings"] or 0))
    elif pack.intent == "explain_note":
        h = f["note"]
        sintese = (f"A nota {h['chave_acesso']}, emitida em {day(h['dt_emissao'])} por {cnpj(h['emit_cnpj'])} "
                   f"({'cancelada' if h['cancelled'] else 'autorizada'}), tem {num(h['items'])} itens e "
                   f"{num(h['findings'])} achados. Imposto em risco: {brl(h['at_stake'])}.")
        leituras = []
        for fd in f["findings"]:
            onde = f"item {fd['n_item']}" if fd["n_item"] is not None else "nota"
            text = f"{fd['rule_id']} no {onde} ({fd.get('title') or 'sem título'})"
            if fd.get("delta_total") is not None:
                text += f": Δ {brl(fd['delta_total'])}" + (" (informativo)" if fd.get("delta_informational") else "")
            if fd["authorizer_gap"]:
                text += "; o autorizador deveria ter rejeitado a nota"
            leituras.append({"chave": fd["rule_id"], "texto": text + "."})
        top = Decimal(str(h["at_stake"] or 0))
        postura = _posture(top, top, int(h["gap_findings"] or 0), int(h["findings"] or 0))
    else:  # indicator
        t, rows = f["total"], f["rows"]
        sintese = (f"Em {months_label(f['months'])}, os achados somam {num(t['findings'])} e o imposto em risco "
                   f"{brl(t['at_stake'])}.")
        if rows:
            first = rows[0]
            key = first[f["dimension"]]
            label = cnpj(key) if f["dimension"] == "emit_cnpj" else key
            sintese += (f" O primeiro do ranking por {DIMENSION_PT[f['dimension']]} é {label}, com "
                        f"{num(first['findings'])} achados e {brl(first['at_stake'])} em risco.")
        leituras = []
        postura = ""
    return {"sintese": sintese, "leituras": leituras, "postura": postura}


def narrative_md(narrative: dict) -> str:
    parts = [f"### {NARRATIVE_TITLES['sintese']}\n\n{narrative['sintese']}"]
    if narrative.get("leituras"):
        parts.append(f"### {NARRATIVE_TITLES['leituras']}\n\n"
                     + "\n".join(f"- **{x['chave']}**: {x['texto']}" for x in narrative["leituras"]))
    if narrative.get("postura"):
        parts.append(f"### {NARRATIVE_TITLES['postura']}\n\n{narrative['postura']}")
    return "\n\n".join(parts)


def narrative_text(narrative: dict) -> str:
    """Everything the guards read: the sections, the reading keys included."""
    return "\n".join([narrative.get("sintese", "")]
                     + [f"{x.get('chave', '')}: {x.get('texto', '')}" for x in narrative.get("leituras") or []]
                     + [narrative.get("postura", "")])


TITLES = {"audit_batch": "Relatório de auditoria do lote", "explain_note": "Dossiê da nota",
          "indicator": "Indicador de risco"}


def report_md(pack, narrative: dict, *, writer: str, seal: dict, stamp_extra: dict) -> str:
    st = pack.stamp
    head = f"## {TITLES[pack.intent]}\n\n**Selo:** " + (
        "conferido" if seal["conferido"] else "não conferido — " + "; ".join(seal["reasons"]))
    body = [head, narrative_md(narrative)]
    body += [f"### {title}\n\n{md}" for title, md in tables(pack)]
    body.append("---\n**Carimbo de reprodutibilidade:** " + " · ".join([
        f"regras {st['rule_set_version']} ({str(st['rule_set_sha'])[:12]}, "
        f"{'promovidas' if st['rule_set_promoted'] else 'não promovidas'})",
        f"RTC {st['rtc_seq']} ({str(st['rtc_sha'])[:12]})", f"lei {st['law_version'] or '—'}",
        f"gold {st['gold_run_id']} ({day(st['gold_built_at'])})",
        f"modelo {stamp_extra.get('model') or '—'} ({stamp_extra.get('model_digest') or '—'})",
        f"prompt {stamp_extra.get('prompt_version')}", f"fact pack {pack.sha[:16]}",
        f"redação: {WRITER_PT[writer]}"]))
    return "\n\n".join(body)
