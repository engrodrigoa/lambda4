"""NF-e audit engine, L0/L1 (milestone 3c, ADR 0013 / ADR 0014): silver items x reference as of one table version x
rule catalog -> one evaluation per item x rule (pass | fail | not_judged with a reason).

    ref   = load_reference(spark, rtc_seq, rule_set)    # small: collected, checked, broadcast
    ctx   = enrich(spark, items, ref, rule_set, originals)
    evals = evaluate(ctx, notes, note_items, ref, rule_set)

**Reference as of a version.** Every mirrored RTC table is read as of `_rtc_seq` = s (ADR 0012 §3) and only its IBS/CBS
rows are kept (CST bound to CBS/IBS in TRIBUTO_SITUACAO_TRIBUTARIA: the Imposto Seletivo rows share codes). The legal
validity is read on the issue date (`dt_emissao`, local date of the document): `valid_from <= date <= valid_to`, the
RTC end date being the last valid day. Two rows of one key in force on the same day would make the joins ambiguous:
`overlaps()` finds them and the task BLOCKs (`nfe.audit_ref_overlap`). Windows of lists (DF-e types, NCM lists) are
merged first, so every lookup join matches at most one row.

**The classification gate** (catalog `engine.classification_gate`): A01 -> A02 -> A03, each judged only when the
previous one passed; the rules in `depends_on_classification` are not judged on an item whose classification failed
(reason `classification_failed`).

**Coverage, not silent passes.** A rule whose `requires` column is NULL, or that does not apply to the item (no NCM
list, not a return, no seed group...), says `not_judged` with the reason; the task counts them per rule and month.

**Amounts** are recomputed as the authorizer does: effective rate rounded to 4 places, amounts to 2 (HALF_UP), a
difference up to `amount_tolerance` is a pass. Δ = expected tax - declared tax per tax (ADR 0013 §5), only on findings.
"""
from __future__ import annotations

import datetime as dt
import json
import re
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

from pipelines.nfe import audit_model as A
from pipelines.nfe import reference as R
from pipelines.nfe import silver_model as M

KEY = ["chave_acesso", "n_item"]
TAXES = ("cbs", "ibs_uf", "ibs_mun")
TAG = {"cbs": "CBS", "ibs_uf": "IBSUF", "ibs_mun": "IBSMun"}          # XML tag suffix, for evidence keys
OPEN = dt.date(9999, 12, 31)
ONE_DAY = dt.timedelta(days=1)

# item columns read by the rules (plus KEY); notes copy theirs onto the item (silver ITEM_NOTE_COLUMNS)
ITEM_COLUMNS = [
    "_issue_month", "dh_emissao", "dt_emissao", "modelo", "emit_cnpj", "emit_uf", "dest_uf", "tp_nf", "fin_nfe",
    "chave_referenciada", "cprod", "ncm", "cfop", "cst_ibscbs", "cclasstrib", "vprod", "v_frete", "v_seg", "v_desc",
    "v_outro", "v_ii", "v_icms", "v_fcp", "v_pis", "v_cofins", "v_icms_uf_dest", "v_fcp_uf_dest", "v_is",
    "vbc_ibscbs", "v_ibs", "_batch_id", "_file_sha256",
] + [f"{p}_{t}" for t in TAXES for p in ("p", "p_red_aliq", "p_aliq_efet", "p_dif", "v_dif", "v_devtrib", "v")]
NOTE_COLUMNS = ["chave_acesso", "_issue_month", "dh_emissao", "dt_emissao", "modelo", "emit_cnpj", "emit_uf",
                "dest_uf", "v_bc_ibscbs", "v_ibs_uf", "v_ibs_mun", "v_ibs", "v_cbs", "_batch_id", "_file_sha256"]



# ------------------------------------------------------------------------------------------------- reference
def _date(text: Any) -> dt.date | None:
    if text is None or text == "":
        return None
    if isinstance(text, dt.date):
        return text
    return dt.date.fromisoformat(str(text)[:10])


def as_of(rows: list[dict[str, Any]], seq: int) -> list[dict[str, Any]]:
    return [r for r in rows if r["_valid_from_seq"] <= seq and (r["_valid_to_seq"] is None or r["_valid_to_seq"] > seq)]


def overlaps(rows: list[dict[str, Any]], key: tuple[str, ...], start: str = "valid_from", end: str = "valid_to"
             ) -> list[tuple]:
    """Keys with two rows whose validity windows share a day (end inclusive, NULL = open)."""
    by_key: dict[tuple, list[tuple[dt.date, dt.date]]] = {}
    for r in rows:
        by_key.setdefault(tuple(r[k] for k in key), []).append((r[start], r[end] or OPEN))
    bad = []
    for k, windows in by_key.items():
        windows.sort()
        if any(windows[i + 1][0] <= windows[i][1] for i in range(len(windows) - 1)):
            bad.append(k)
    return sorted(bad, key=str)


def merge_windows(rows: list[dict[str, Any]], key: tuple[str, ...]) -> list[dict[str, Any]]:
    """Union of the validity windows per key (adjacent days joined): one lookup row per key and day."""
    by_key: dict[tuple, list[tuple[dt.date, dt.date]]] = {}
    for r in rows:
        by_key.setdefault(tuple(r[k] for k in key), []).append((r["valid_from"], r["valid_to"] or OPEN))
    out = []
    for k, windows in sorted(by_key.items(), key=lambda kv: str(kv[0])):
        windows.sort()
        cur_from, cur_to = windows[0]
        for w_from, w_to in windows[1:]:
            if cur_to == OPEN or w_from <= cur_to + ONE_DAY:
                cur_to = max(cur_to, w_to)
            else:
                out.append({**dict(zip(key, k, strict=True)), "valid_from": cur_from,
                            "valid_to": None if cur_to == OPEN else cur_to})
                cur_from, cur_to = w_from, w_to
        out.append({**dict(zip(key, k, strict=True)), "valid_from": cur_from,
                    "valid_to": None if cur_to == OPEN else cur_to})
    return out


@dataclass
class Reference:
    """The RTC as of one table version, IBS/CBS rows only, as plain rows (small) + the checks the task runs on it."""

    seq: int
    sha: str
    codes_ever: list[str]                        # A01: codes of IBS/CBS rows of any version up to seq
    classif: list[dict[str, Any]]                # cltr_id, cltr_cd, sitr_cd, tipo_aliquota, valid_*, _valid_from_seq
    sitr: list[dict[str, Any]]                   # sitr_cd, gred, gdif, valid_*
    dfe: list[dict[str, Any]]                    # cltr_id, sigla, valid_* (merged)
    reductions: list[dict[str, Any]]             # cltr_id, tax, valor, valid_*, pere_id
    ncm: list[dict[str, Any]]                    # ncma_id, cltr_id, ncm_cd, anxo_id, valid_*
    ncm_exc: list[dict[str, Any]]                # ncma_id, ncm_cd, valid_*
    ncm_lists: list[dict[str, Any]]              # cltr_id, valid_* (merged)
    annex: list[dict[str, Any]]                  # anxo_id, numero, numero_item, valid_*
    rates: list[dict[str, Any]]                  # tax, rate, valid_*, provision
    overlap: dict[str, list] = field(default_factory=dict)

    @property
    def code_windows(self) -> list[dict[str, Any]]:
        by_code: dict[str, list] = {}
        for c in self.classif:
            by_code.setdefault(c["cltr_cd"], []).append(
                {"cltr_id": c["cltr_id"], "from": str(c["valid_from"]), "to": str(c["valid_to"] or ""),
                 "seq": c["_valid_from_seq"]})
        return [{"cw_cd": k, "cw_json": json.dumps(sorted(v, key=lambda x: x["from"]), separators=(",", ":"))}
                for k, v in sorted(by_code.items())]


def read_mirror(spark, table: str) -> list[dict[str, Any]]:
    name = R.delta_table(table)
    if not spark.catalog.tableExists(name):
        return []
    return [r.asDict() for r in spark.table(name).collect()]


def build_reference(tables: dict[str, list[dict[str, Any]]], seq: int, sha: str, rule_set: dict[str, Any]
                    ) -> Reference:
    """Pure: mirrored rows (full SCD2 history per RTC table) -> the reference as of `seq`."""
    eng = A.engine_params(rule_set)
    tax_of = eng["tax_of_sigla"]
    now = {t: as_of(rows, seq) for t, rows in tables.items()}
    tributo = {r["tbto_id"]: r["tbto_sigla"] for r in now.get("tributo", [])}
    domain = {r["trst_sitr_id"] for r in now.get("tributo_situacao_tributaria", [])
              if tributo.get(r["trst_tbto_id"]) in set(eng["classification_taxes"])}
    if not domain:
        raise R.ReferenceModelError("no CST bound to the classification taxes: tributo_situacao_tributaria empty?")
    ever_domain = {r["trst_sitr_id"] for r in tables.get("tributo_situacao_tributaria", [])
                   if r["_valid_from_seq"] <= seq}
    sitr_rows = [{"sitr_id": r["sitr_id"], "sitr_cd": r["sitr_cd"], "gred": r.get("sitr_ind_gred"),
                  "gdif": r.get("sitr_ind_gdif"), "valid_from": _date(r.get("sitr_inicio_vigencia")) or dt.date.min,
                  "valid_to": _date(r.get("sitr_fim_vigencia"))}
                 for r in now.get("situacao_tributaria", []) if r["sitr_id"] in domain]
    sitr_cd = {r["sitr_id"]: r["sitr_cd"] for r in now.get("situacao_tributaria", [])}
    codes_ever = sorted({r["cltr_cd"] for r in tables.get("classificacao_tributaria", [])
                         if r["_valid_from_seq"] <= seq and r["cltr_sitr_id"] in (domain | ever_domain)})
    classif = [{"cltr_id": r["cltr_id"], "cltr_cd": r["cltr_cd"], "sitr_cd": sitr_cd.get(r["cltr_sitr_id"]),
                "tipo_aliquota": r.get("cltr_tipo_aliquota"),
                "valid_from": _date(r.get("cltr_inicio_vigencia")) or dt.date.min,
                "valid_to": _date(r.get("cltr_fim_vigencia")), "_valid_from_seq": r["_valid_from_seq"]}
               for r in now.get("classificacao_tributaria", []) if r["cltr_sitr_id"] in domain]
    cltr_ids = {c["cltr_id"] for c in classif}
    tpdf = {r["tpdf_id"]: r["tpdf_sigla"] for r in now.get("tipo_dfe", [])}
    dfe_raw = [{"cltr_id": r["tdcl_cltr_id"], "sigla": tpdf.get(r["tdcl_tpdf_id"]),
                "valid_from": _date(r.get("tdcl_inicio_vigencia")) or dt.date.min,
                "valid_to": _date(r.get("tdcl_fim_vigencia"))}
               for r in now.get("tipo_dfe_classificacao", []) if r["tdcl_cltr_id"] in cltr_ids]
    reductions = [{"pere_id": r["pere_id"], "cltr_id": r["pere_cltr_id"],
                   "tax": tax_of.get(tributo.get(r["pere_tbto_id"])),
                   "valor": Decimal(str(r["pere_valor"])) if r["pere_valor"] is not None else None,
                   "valid_from": _date(r.get("pere_inicio_vigencia")) or dt.date.min,
                   "valid_to": _date(r.get("pere_fim_vigencia"))}
                  for r in now.get("percentual_reducao", []) if r["pere_cltr_id"] in cltr_ids]
    reductions = [r for r in reductions if r["tax"] in TAXES]
    ncm = [{"ncma_id": r["ncma_id"], "cltr_id": r["ncma_cltr_id"], "ncm_cd": r["ncma_ncm_cd"],
            "anxo_id": r.get("ncma_anxo_id"), "valid_from": _date(r.get("ncma_inicio_vigencia")) or dt.date.min,
            "valid_to": _date(r.get("ncma_fim_vigencia"))}
           for r in now.get("ncm_aplicavel", []) if r["ncma_cltr_id"] in cltr_ids and r.get("ncma_ncm_cd")]
    ncma_ids = {n["ncma_id"] for n in ncm}
    ncm_exc = [{"ncma_id": r["encm_ncma_id"], "ncm_cd": r["encm_ncm_cd"],
                "valid_from": _date(r.get("encm_inicio_vigencia")) or dt.date.min,
                "valid_to": _date(r.get("encm_fim_vigencia"))}
               for r in now.get("excecao_ncm_aplicavel", [])
               if r.get("encm_ncma_id") in ncma_ids and r.get("encm_ncm_cd")]
    annex = [{"anxo_id": r["anxo_id"], "numero": r.get("anxo_numero"), "numero_item": r.get("anxo_numero_item"),
              "valid_from": _date(r.get("anxo_inicio_vigencia")) or dt.date.min,
              "valid_to": _date(r.get("anxo_fim_vigencia"))} for r in now.get("anexo", [])]
    sigla_tax = R.TAX_OF_SIGLA
    rates = []
    for r in now.get("aliquota_referencia", []):
        tax = sigla_tax.get(tributo.get(r["alre_tbto_id"]))
        if tax in TAXES:
            rates.append({"tax": tax, "rate": Decimal(str(r["alre_valor"])).quantize(Decimal("0.0001")),
                          "valid_from": _date(r.get("alre_inicio_vigencia")) or dt.date.min,
                          "valid_to": _date(r.get("alre_fim_vigencia"))})
    provisions = rule_set["catalog"].get("rate_provisions") or []
    for r in rates:
        r["provision"] = next((p["provision"] for p in provisions if r["tax"] in p["taxes"]
                               and r["valid_from"] >= _date(p["from"]) and (r["valid_to"] or OPEN) <= _date(p["to"])),
                              None)
    ref = Reference(seq=seq, sha=sha, codes_ever=codes_ever, classif=classif, sitr=sitr_rows,
                    dfe=merge_windows([d for d in dfe_raw if d["sigla"]], ("cltr_id", "sigla")),
                    reductions=reductions, ncm=ncm, ncm_exc=ncm_exc,
                    ncm_lists=merge_windows(ncm, ("cltr_id",)), annex=annex, rates=rates)
    ref.overlap = {
        "classificacao_tributaria": overlaps(classif, ("cltr_cd",)),
        "situacao_tributaria": overlaps(sitr_rows, ("sitr_cd",)),
        "percentual_reducao": overlaps(reductions, ("cltr_id", "tax")),
        "aliquota_referencia": overlaps(rates, ("tax",)),
    }
    return ref


def load_reference(spark, seq: int, sha: str, rule_set: dict[str, Any]) -> Reference:
    return build_reference({t: read_mirror(spark, t) for t in R.RTC_TABLES}, seq, sha, rule_set)


# ------------------------------------------------------------------------------------------------- spark helpers
def _df(spark, rows: list[dict[str, Any]], schema: str):
    from pyspark.sql import functions as F

    cols = [c.strip().split(" ")[0] for c in re.split(r",(?![^()]*\))", schema)]   # commas of decimal(p,s) kept
    return F.broadcast(spark.createDataFrame([tuple(r.get(c) for c in cols) for r in rows], schema))


def _in_force(start: str, end: str, day="dt_emissao"):
    from pyspark.sql import functions as F

    d = F.col(day)
    return (F.col(start) <= d) & (F.col(end).isNull() | (d <= F.col(end)))


def _z(c):
    from pyspark.sql import functions as F

    return F.coalesce(c, F.lit(0))


def _dec(value: Any):
    from pyspark.sql import functions as F

    return F.lit(Decimal(str(value)))


def _r2(c):
    from pyspark.sql import functions as F

    return F.round(c, 2).cast("decimal(15,2)")


def _r4(c):
    from pyspark.sql import functions as F

    return F.round(c, 4).cast("decimal(7,4)")


def _pe(tax: str):
    """Effective rate as declared: pAliqEfet when gRed is there, else the rate."""
    from pyspark.sql import functions as F

    return F.coalesce(F.col(f"p_aliq_efet_{tax}"), F.col(f"p_{tax}"))


def net_amount(vbc, pe, tax: str):
    """The tax an item owes at effective rate `pe`, as the generator / an issuer's system computes it: gross =
    base x rate (2 places), minus the deferral (pDif of the gross), zero when the amount is refunded (gDevTrib)."""
    from pyspark.sql import functions as F

    gross = F.round(vbc * pe / F.lit(100), 2)
    deferred = F.round(gross * _z(F.col(f"p_dif_{tax}")) / F.lit(100), 2)
    return F.when(_z(F.col(f"v_devtrib_{tax}")) > 0, F.lit(0)).otherwise(gross - deferred)


def _map(pairs: list[tuple[str, Any]]):
    from pyspark.sql import functions as F

    args = []
    for k, c in pairs:
        args += [F.lit(k), c.cast("string")]
    return F.create_map(*args)


def _json(pairs: list[tuple[str, Any]]):
    from pyspark.sql import functions as F

    return F.to_json(F.struct(*[c.alias(k) for k, c in pairs]))


# ------------------------------------------------------------------------------------------------- enrichment
def with_note_columns(items, notes):
    """The note attributes copied onto items (silver ITEM_NOTE_COLUMNS), taken from the note when the item's copy is
    NULL: items of batches loaded before a column joined the copy (`modelo` and `id_dest` came with milestone 3b)
    would otherwise lose the authorizer gap (model 55) and A04's DF-e type."""
    from pyspark.sql import functions as F

    cols = [c for c in M.ITEM_NOTE_COLUMNS if c in notes.columns and c in items.columns]
    n = notes.select(F.col("chave_acesso").alias("_n_chave"), *[F.col(c).alias(f"_n_{c}") for c in cols])
    out = items.join(n, F.col("chave_acesso") == F.col("_n_chave"), "left")
    for c in cols:
        out = out.withColumn(c, F.coalesce(F.col(c), F.col(f"_n_{c}")))
    return out.drop("_n_chave", *[f"_n_{c}" for c in cols])


def enrich(spark, items, ref: Reference, rule_set: dict[str, Any], originals=None):
    """Items + every reference fact the rules read, one row per item (the joins match at most one row each)."""
    from pyspark.sql import functions as F

    eng = A.engine_params(rule_set)
    df = items.select(*KEY, *ITEM_COLUMNS)

    codes = _df(spark, [{"a01_code": c} for c in ref.codes_ever], "a01_code string")
    df = df.join(codes, F.col("cclasstrib") == F.col("a01_code"), "left").withColumn(
        "a01_exists", F.col("a01_code").isNotNull()).drop("a01_code")
    cw = _df(spark, ref.code_windows, "cw_cd string, cw_json string")
    df = df.join(cw, F.col("cclasstrib") == F.col("cw_cd"), "left").drop("cw_cd")

    cls = _df(spark, [{"cls_cd": c["cltr_cd"], "cls_cltr_id": c["cltr_id"], "cls_sitr_cd": c["sitr_cd"],
                       "cls_tipo_aliquota": c["tipo_aliquota"], "cls_from": c["valid_from"],
                       "cls_to": c["valid_to"], "cls_seq": c["_valid_from_seq"]} for c in ref.classif],
              "cls_cd string, cls_cltr_id bigint, cls_sitr_cd string, cls_tipo_aliquota string, cls_from date, "
              "cls_to date, cls_seq bigint")
    df = df.join(cls, (F.col("cclasstrib") == F.col("cls_cd")) & _in_force("cls_from", "cls_to"), "left").drop("cls_cd")

    st = _df(spark, [{"st_cd": s["sitr_cd"], "st_gred": s["gred"], "st_gdif": s["gdif"], "st_from": s["valid_from"],
                      "st_to": s["valid_to"]} for s in ref.sitr],
             "st_cd string, st_gred bigint, st_gdif bigint, st_from date, st_to date")
    df = df.join(st, (F.col("cst_ibscbs") == F.col("st_cd")) & _in_force("st_from", "st_to"), "left")

    # A04: the DF-e type of the note's model; F01: the DF-e type of the CFOP group (merged windows: <= 1 match each)
    model_map = F.create_map(*[x for k, v in eng["model_dfe"].items() for x in (F.lit(str(k)), F.lit(v))])
    df = df.withColumn("model_dfe", model_map[F.col("modelo")])
    groups = (rule_set["seeds"].get("cfop_cst") or {}).get("groups") or []
    grp = dfe_of = prov = F.lit(None).cast("string")
    for g in reversed(groups):
        cond = F.coalesce(F.col("cfop").rlike(g["cfop"]), F.lit(False)) & (F.col("tp_nf") == F.lit(str(g["tp_nf"])))
        grp = F.when(cond, F.lit(g["group"])).otherwise(grp)
        dfe_of = F.when(cond, F.lit(g["allowed_on_dfe"])).otherwise(dfe_of)
        prov = F.when(cond, F.lit(g["provision"])).otherwise(prov)
    df = df.withColumn("f01_group", grp).withColumn("f01_dfe", dfe_of).withColumn("f01_provision", prov)
    for prefix, sigla_col in (("a04", "model_dfe"), ("f01", "f01_dfe")):
        dfe = _df(spark, [{f"{prefix}_cltr": x["cltr_id"], f"{prefix}_sigla": x["sigla"],
                           f"{prefix}_from": x["valid_from"], f"{prefix}_to": x["valid_to"]} for x in ref.dfe],
                  f"{prefix}_cltr bigint, {prefix}_sigla string, {prefix}_from date, {prefix}_to date")
        on = ((F.col("cls_cltr_id") == F.col(f"{prefix}_cltr")) & (F.col(sigla_col) == F.col(f"{prefix}_sigla"))
              & _in_force(f"{prefix}_from", f"{prefix}_to"))
        df = (df.join(dfe, on, "left")
              .withColumn(f"{prefix}_allowed", F.col(f"{prefix}_cltr").isNotNull())
              .drop(f"{prefix}_cltr", f"{prefix}_sigla", f"{prefix}_from", f"{prefix}_to"))

    # C01: reduction in force per tax (no row = 0); C02: reference rate per tax
    for tax in TAXES:
        red = _df(spark, [{f"r_{tax}_cltr": r["cltr_id"], f"red_{tax}": r["valor"], f"r_{tax}_from": r["valid_from"],
                           f"r_{tax}_to": r["valid_to"], f"red_{tax}_id": r["pere_id"]}
                          for r in ref.reductions if r["tax"] == tax],
                  f"r_{tax}_cltr bigint, red_{tax} decimal(7,4), r_{tax}_from date, r_{tax}_to date, "
                  f"red_{tax}_id bigint")
        df = (df.join(red, (F.col("cls_cltr_id") == F.col(f"r_{tax}_cltr")) & _in_force(f"r_{tax}_from", f"r_{tax}_to"),
                      "left").drop(f"r_{tax}_cltr", f"r_{tax}_from", f"r_{tax}_to"))
        rate = _df(spark, [{f"rate_{tax}": r["rate"], f"rt_{tax}_from": r["valid_from"], f"rt_{tax}_to": r["valid_to"],
                            f"rate_{tax}_prov": r["provision"]} for r in ref.rates if r["tax"] == tax],
                   f"rate_{tax} decimal(7,4), rt_{tax}_from date, rt_{tax}_to date, rate_{tax}_prov string")
        df = df.join(rate, _in_force(f"rt_{tax}_from", f"rt_{tax}_to"), "left").drop(f"rt_{tax}_from", f"rt_{tax}_to")

    # B01/B02: NCM list of the classification in force (merged windows), then the entries the NCM matches
    lists = _df(spark, [{"l_cltr": x["cltr_id"], "l_from": x["valid_from"], "l_to": x["valid_to"]}
                        for x in ref.ncm_lists], "l_cltr bigint, l_from date, l_to date")
    df = (df.join(lists, (F.col("cls_cltr_id") == F.col("l_cltr")) & _in_force("l_from", "l_to"), "left")
          .withColumn("b01_has_list", F.col("l_cltr").isNotNull()).drop("l_cltr", "l_from", "l_to"))
    ncm = _df(spark, [{"n_id": x["ncma_id"], "n_cltr": x["cltr_id"], "n_cd": x["ncm_cd"], "n_anxo": x["anxo_id"],
                       "n_from": x["valid_from"], "n_to": x["valid_to"]} for x in ref.ncm],
              "n_id bigint, n_cltr bigint, n_cd string, n_anxo bigint, n_from date, n_to date")
    exc = _df(spark, [{"e_ncma": x["ncma_id"], "e_cd": x["ncm_cd"], "e_from": x["valid_from"], "e_to": x["valid_to"]}
                      for x in ref.ncm_exc], "e_ncma bigint, e_cd string, e_from date, e_to date")
    ann = _df(spark, [{"ax_id": x["anxo_id"], "ax_label": f"{x['numero']}-{x['numero_item']}",
                       "ax_from": x["valid_from"], "ax_to": x["valid_to"]} for x in ref.annex],
              "ax_id bigint, ax_label string, ax_from date, ax_to date")
    pairs = (df.where("b01_has_list").select(*KEY, "cls_cltr_id", "ncm", "dt_emissao")
             .join(ncm, (F.col("cls_cltr_id") == F.col("n_cltr")) & _in_force("n_from", "n_to")
                   & F.col("ncm").startswith(F.col("n_cd")))
             .join(exc, (F.col("n_id") == F.col("e_ncma")) & _in_force("e_from", "e_to")
                   & F.col("ncm").startswith(F.col("e_cd")), "left_anti")
             .join(ann, F.col("n_anxo") == F.col("ax_id"), "left")
             .groupBy(*KEY)
             .agg(F.sort_array(F.collect_set("n_cd")).alias("b01_matched"),
                  F.max(F.col("n_anxo").isNotNull()).alias("b02_any_annex"),
                  F.max(F.col("ax_id").isNotNull() & _in_force("ax_from", "ax_to")).alias("b02_annex_ok"),
                  F.sort_array(F.collect_set("ax_label")).alias("b02_annex")))
    df = df.join(pairs, KEY, "left")

    # F02: the original item of a return (same nItem), in its current silver state
    if originals is not None:
        o = originals.select(F.col("chave_acesso").alias("o_chave"), F.col("n_item").alias("o_n_item"),
                             F.col("cprod").alias("o_cprod"), F.col("cst_ibscbs").alias("o_cst"),
                             F.col("cclasstrib").alias("o_cclass"), F.col("_batch_id").alias("o_batch"),
                             *[_pe(t).alias(f"o_pe_{t}") for t in TAXES])
        df = df.join(o, (F.col("chave_referenciada") == F.col("o_chave")) & (F.col("n_item") == F.col("o_n_item"))
                     & (F.col("fin_nfe") == "4"), "left").drop("o_n_item")
    else:
        df = df.select("*", *[F.lit(None).cast(t).alias(c) for c, t in
                              (("o_chave", "string"), ("o_cprod", "string"), ("o_cst", "string"),
                               ("o_cclass", "string"), ("o_batch", "string"), ("o_pe_cbs", "decimal(7,4)"),
                               ("o_pe_ibs_uf", "decimal(7,4)"), ("o_pe_ibs_mun", "decimal(7,4)"))])

    a02 = F.col("cls_cltr_id").isNotNull()
    a03 = F.coalesce(F.col("cst_ibscbs") == F.col("cls_sitr_cd"), F.lit(False))
    return df.withColumn("class_ok", F.col("a01_exists") & a02 & a03)


# ------------------------------------------------------------------------------------------------- rules
@dataclass
class Rule:
    """One rule's evaluation as column expressions over the enriched frame."""

    applies: list[tuple[str, Any]] = field(default_factory=list)     # (not-judged reason, condition to judge)
    fail: Any = None
    declared: list[tuple[str, Any]] = field(default_factory=list)
    expected: list[tuple[str, Any]] = field(default_factory=list)
    evidence: list[tuple[str, Any]] = field(default_factory=list)
    deltas: dict[str, Any] = field(default_factory=dict)              # tax -> column; "total" alone for D03


def item_rules(rule_set: dict[str, Any]) -> dict[str, Rule]:
    from pyspark.sql import functions as F

    eng = A.engine_params(rule_set)
    tol, rtol = _dec(eng["amount_tolerance"]), _dec(eng["rate_tolerance"])
    params = {r["id"]: r.get("params") or {} for r in rule_set["catalog"]["rules"]}
    col = F.col

    def any_of(conds):
        out = F.lit(False)
        for c in conds:
            out = out | F.coalesce(c, F.lit(False))
        return out

    def differs(a, b, t):
        return F.abs(a - b) > t

    def tax_delta(expected_pe):                       # recompute each tax at an expected effective rate
        return {t: net_amount(col("vbc_ibscbs"), expected_pe(t), t) - col(f"v_{t}") for t in TAXES}

    has_red = any_of([col(f"p_red_aliq_{t}").isNotNull() for t in TAXES])
    has_dif = any_of([col(f"p_dif_{t}").isNotNull() for t in TAXES])
    red_exp = {t: _r4(col(f"p_{t}") * (F.lit(1) - _z(col(f"red_{t}")) / F.lit(100))) for t in TAXES}
    pe_c03 = {t: _r4(col(f"p_{t}") * (F.lit(1) - _z(col(f"p_red_aliq_{t}")) / F.lit(100))) for t in TAXES}
    pe_c02 = {t: _r4(col(f"rate_{t}") * (F.lit(1) - _z(col(f"p_red_aliq_{t}")) / F.lit(100))) for t in TAXES}
    base_exp = (col("vprod") + _z(col("v_frete")) + _z(col("v_seg")) + _z(col("v_outro")) + _z(col("v_ii"))
                - _z(col("v_desc")) - _z(col("v_pis")) - _z(col("v_cofins")) - _z(col("v_icms"))
                - _z(col("v_icms_uf_dest")) - _z(col("v_fcp")) - _z(col("v_fcp_uf_dest")) + _z(col("v_is")))
    d02_exp = {t: _r2(F.round(col("vbc_ibscbs") * _pe(t) / F.lit(100), 2) - _z(col(f"v_dif_{t}"))
                      - _z(col(f"v_devtrib_{t}"))) for t in TAXES}
    rate_types = [str(x) for x in params.get("C02", {}).get("rate_types", [])]
    cls_ev = [("cltr_id", col("cls_cltr_id")), ("cltr_valid_from_seq", col("cls_seq"))]

    rules = {
        "A01": Rule(fail=~col("a01_exists"), declared=[("cClassTrib", col("cclasstrib"))],
                    expected=[("cClassTrib", F.lit("a code of the RTC (IBS/CBS)"))],
                    evidence=[("domain", F.lit("IBS/CBS classification rows, any mirrored version up to rtc_seq"))]),
        "A02": Rule(applies=[("a01_failed", col("a01_exists"))], fail=col("cls_cltr_id").isNull(),
                    declared=[("cClassTrib", col("cclasstrib")), ("dEmi", col("dt_emissao"))],
                    expected=[("in_force_on", col("dt_emissao"))], evidence=[("windows", col("cw_json"))]),
        "A03": Rule(applies=[("a02_failed", col("cls_cltr_id").isNotNull())],
                    fail=~F.coalesce(col("cst_ibscbs") == col("cls_sitr_cd"), F.lit(False)),
                    declared=[("CST", col("cst_ibscbs")), ("cClassTrib", col("cclasstrib"))],
                    expected=[("CST", col("cls_sitr_cd"))], evidence=cls_ev),
        "A04": Rule(applies=[("model_without_dfe_type", col("model_dfe").isNotNull())], fail=~col("a04_allowed"),
                    declared=[("cClassTrib", col("cclasstrib")), ("mod", col("modelo"))],
                    expected=[("tipo_dfe", col("model_dfe"))], evidence=cls_ev),
        "A05": Rule(applies=[("cst_not_in_rtc", col("st_cd").isNotNull())],
                    fail=((col("st_gred") == 1) & ~has_red) | ((col("st_gred") == 0) & has_red)
                    | ((col("st_gdif") == 1) & ~has_dif) | ((col("st_gdif") == 0) & has_dif),
                    declared=[("gRed", F.when(has_red, "present").otherwise("absent")),
                              ("gDif", F.when(has_dif, "present").otherwise("absent"))],
                    expected=[("gRed", F.when(col("st_gred") == 1, "required").otherwise("forbidden")),
                              ("gDif", F.when(col("st_gdif") == 1, "required").otherwise("forbidden"))],
                    evidence=[("CST", col("cst_ibscbs"))]),
        "B01": Rule(applies=[("no_ncm_list", col("b01_has_list"))], fail=col("b01_matched").isNull(),
                    declared=[("NCM", col("ncm")), ("cClassTrib", col("cclasstrib"))],
                    expected=[("NCM", F.lit("in the NCM list of the cClassTrib"))], evidence=cls_ev,
                    deltas={t: net_amount(col("vbc_ibscbs"), col(f"rate_{t}"), t) - col(f"v_{t}") for t in TAXES}),
        "B02": Rule(applies=[("no_ncm_list", col("b01_has_list")), ("ncm_not_in_list", col("b01_matched").isNotNull()),
                             ("no_annex_item", F.coalesce(col("b02_any_annex"), F.lit(False)))],
                    fail=~F.coalesce(col("b02_annex_ok"), F.lit(False)),
                    declared=[("NCM", col("ncm")), ("cClassTrib", col("cclasstrib"))],
                    expected=[("annex_item", F.lit("in force on the issue date"))],
                    evidence=[*cls_ev, ("ncm_entries", F.to_json(col("b01_matched"))),
                              ("annex_items", F.to_json(col("b02_annex")))],
                    deltas={t: net_amount(col("vbc_ibscbs"), col(f"rate_{t}"), t) - col(f"v_{t}") for t in TAXES}),
        "C01": Rule(fail=any_of([differs(_z(col(f"p_red_aliq_{t}")), _z(col(f"red_{t}")), rtol) for t in TAXES]),
                    declared=[(f"pRedAliq{TAG[t]}", _z(col(f"p_red_aliq_{t}")).cast("decimal(7,4)")) for t in TAXES],
                    expected=[(f"pRedAliq{TAG[t]}", _z(col(f"red_{t}")).cast("decimal(7,4)")) for t in TAXES],
                    evidence=[*cls_ev, *[(f"pere_id_{t}", col(f"red_{t}_id")) for t in TAXES]],
                    deltas=tax_delta(lambda t: red_exp[t])),
        "C02": Rule(applies=[("return", F.coalesce(col("fin_nfe") != "4", F.lit(True))),
                             ("rate_type", col("cls_tipo_aliquota").isin(rate_types)),
                             ("no_reference_rate", col("rate_cbs").isNotNull() & col("rate_ibs_uf").isNotNull()
                              & col("rate_ibs_mun").isNotNull())],
                    fail=any_of([differs(col(f"p_{t}"), col(f"rate_{t}"), rtol) for t in TAXES]),
                    declared=[(f"p{TAG[t]}", col(f"p_{t}")) for t in TAXES],
                    expected=[(f"p{TAG[t]}", col(f"rate_{t}")) for t in TAXES],
                    evidence=[*[(f"provision_{t}", col(f"rate_{t}_prov")) for t in TAXES],
                              ("tipo_aliquota", col("cls_tipo_aliquota"))],
                    deltas=tax_delta(lambda t: pe_c02[t])),
        "C03": Rule(applies=[("no_gred", any_of([col(f"p_aliq_efet_{t}").isNotNull() for t in TAXES]))],
                    fail=any_of([col(f"p_aliq_efet_{t}").isNotNull() & differs(col(f"p_aliq_efet_{t}"), pe_c03[t], rtol)
                                 for t in TAXES]),
                    declared=[(f"pAliqEfet{TAG[t]}", col(f"p_aliq_efet_{t}")) for t in TAXES],
                    expected=[(f"pAliqEfet{TAG[t]}", F.when(col(f"p_aliq_efet_{t}").isNotNull(), pe_c03[t]))
                              for t in TAXES],
                    evidence=[(f"p{TAG[t]}", col(f"p_{t}")) for t in TAXES],
                    deltas=tax_delta(lambda t: F.when(col(f"p_aliq_efet_{t}").isNotNull(), pe_c03[t])
                                     .otherwise(_pe(t)))),
        "D01": Rule(fail=differs(col("vbc_ibscbs"), base_exp, tol),
                    declared=[("vBC", col("vbc_ibscbs"))], expected=[("vBC", _r2(base_exp))],
                    evidence=[(c, col(c)) for c in ("vprod", "v_frete", "v_seg", "v_outro", "v_ii", "v_desc", "v_pis",
                                                    "v_cofins", "v_icms", "v_icms_uf_dest", "v_fcp", "v_fcp_uf_dest",
                                                    "v_is")],
                    deltas={t: net_amount(base_exp, _pe(t), t) - net_amount(col("vbc_ibscbs"), _pe(t), t)
                            for t in TAXES}),
        "D02": Rule(fail=any_of([col(f"p_{t}").isNotNull() & differs(d02_exp[t], col(f"v_{t}"), tol) for t in TAXES]),
                    declared=[(f"v{TAG[t]}", col(f"v_{t}")) for t in TAXES],
                    expected=[(f"v{TAG[t]}", F.when(col(f"p_{t}").isNotNull(), d02_exp[t])) for t in TAXES],
                    evidence=[("vBC", col("vbc_ibscbs")), *[(f"pe_{t}", _pe(t)) for t in TAXES],
                              *[(f"vDif_{t}", col(f"v_dif_{t}")) for t in TAXES],
                              *[(f"vDevTrib_{t}", col(f"v_devtrib_{t}")) for t in TAXES]],
                    deltas={t: F.when(col(f"p_{t}").isNotNull(), d02_exp[t] - col(f"v_{t}")) for t in TAXES}),
        "D03": Rule(fail=differs(col("v_ibs"), col("v_ibs_uf") + col("v_ibs_mun"), tol),
                    declared=[("vIBS", col("v_ibs"))], expected=[("vIBS", _r2(col("v_ibs_uf") + col("v_ibs_mun")))],
                    evidence=[("vIBSUF", col("v_ibs_uf")), ("vIBSMun", col("v_ibs_mun"))],
                    deltas={"total": col("v_ibs_uf") + col("v_ibs_mun") - col("v_ibs")}),
        "F01": Rule(applies=[("cfop_outside_seed", col("f01_group").isNotNull())], fail=~col("f01_allowed"),
                    declared=[("CFOP", col("cfop")), ("cClassTrib", col("cclasstrib"))],
                    expected=[("tipo_dfe", col("f01_dfe"))],
                    evidence=[*cls_ev, ("cfop_group", col("f01_group")), ("provision", col("f01_provision"))]),
        "F02": Rule(applies=[("not_a_return", F.coalesce(col("fin_nfe") == "4", F.lit(False))),
                             ("missing_chave_referenciada", col("chave_referenciada").isNotNull()),
                             ("original_not_in_silver", col("o_chave").isNotNull()
                              & F.coalesce(col("o_cprod") == col("cprod"), F.lit(False)))],
                    fail=(~F.coalesce(col("cst_ibscbs") == col("o_cst"), F.lit(False))
                          | ~F.coalesce(col("cclasstrib") == col("o_cclass"), F.lit(False))
                          | any_of([differs(_z(_pe(t)), _z(col(f"o_pe_{t}")), rtol) for t in TAXES])),
                    declared=[("CST", col("cst_ibscbs")), ("cClassTrib", col("cclasstrib")),
                              *[(f"pe{TAG[t]}", _pe(t)) for t in TAXES]],
                    expected=[("CST", col("o_cst")), ("cClassTrib", col("o_cclass")),
                              *[(f"pe{TAG[t]}", col(f"o_pe_{t}")) for t in TAXES]],
                    evidence=[("chave_referenciada", col("chave_referenciada")), ("original_batch", col("o_batch"))],
                    deltas={t: F.round(col("vbc_ibscbs") * _z(col(f"o_pe_{t}")) / F.lit(100), 2)
                            - F.round(col("vbc_ibscbs") * _z(_pe(t)) / F.lit(100), 2) for t in TAXES}),
    }
    return rules


def note_rules(rule_set: dict[str, Any]) -> dict[str, Rule]:
    from pyspark.sql import functions as F

    tol = _dec(A.engine_params(rule_set)["amount_tolerance"])
    col = F.col
    sums = {"v_ibs_uf": "s_ibs_uf", "v_ibs_mun": "s_ibs_mun", "v_cbs": "s_cbs"}
    fail = F.lit(False)
    for v, s in sums.items():
        fail = fail | (F.abs(col(v) - col(s)) > tol)
    fail = fail | F.coalesce(F.abs(col("v_ibs") - col("s_ibs")) > tol, F.lit(False))
    return {
        "E01": Rule(fail=fail,
                    declared=[("vIBSUF", col("v_ibs_uf")), ("vIBSMun", col("v_ibs_mun")), ("vIBS", col("v_ibs")),
                              ("vCBS", col("v_cbs"))],
                    expected=[("vIBSUF", col("s_ibs_uf")), ("vIBSMun", col("s_ibs_mun")), ("vIBS", col("s_ibs")),
                              ("vCBS", col("s_cbs"))],
                    evidence=[("items", col("s_items"))],
                    deltas={"cbs": col("s_cbs") - col("v_cbs"), "ibs_uf": col("s_ibs_uf") - col("v_ibs_uf"),
                            "ibs_mun": col("s_ibs_mun") - col("v_ibs_mun")}),
        "E02": Rule(fail=F.abs(col("v_bc_ibscbs") - col("s_vbc")) > tol,
                    declared=[("vBCIBSCBS", col("v_bc_ibscbs"))], expected=[("vBCIBSCBS", col("s_vbc"))],
                    evidence=[("items", col("s_items"))]),
    }


IDENTITY = [*KEY, "_issue_month", "dh_emissao", "dt_emissao", "modelo", "emit_cnpj", "emit_uf", "dest_uf",
            "cclasstrib", "cst_ibscbs", "ncm", "cfop", "_batch_id", "_file_sha256"]


def _evaluation(rule_id: str, rule: Rule, requires: list[str], gated: bool):
    """One rule's evaluation of the current row, as a struct (every rule's struct has the same type)."""
    from pyspark.sql import functions as F

    reasons: list[tuple[str, Any]] = [(f"missing_{c}", F.col(c).isNull()) for c in requires]
    if gated:
        reasons.append(("classification_failed", ~F.coalesce(F.col("class_ok"), F.lit(False))))
    reasons += [(name, ~F.coalesce(cond, F.lit(False))) for name, cond in rule.applies]
    reason = F.lit(None).cast("string")
    for name, cond in reversed(reasons):
        reason = F.when(cond, F.lit(name)).otherwise(reason)
    status = (F.when(reason.isNotNull(), F.lit("not_judged"))
              .when(F.coalesce(rule.fail, F.lit(False)), F.lit("fail")).otherwise(F.lit("pass")))
    failed = status == "fail"

    def only_fail(c, cast: str):
        return F.when(failed, c).cast(cast)

    deltas = {t: only_fail(_r2(rule.deltas[t]), "decimal(15,2)") if t in rule.deltas
              else F.lit(None).cast("decimal(15,2)") for t in TAXES}
    if "total" in rule.deltas:
        total = only_fail(_r2(rule.deltas["total"]), "decimal(15,2)")
    elif rule.deltas:
        total = F.when(failed, _r2(_z(deltas["cbs"]) + _z(deltas["ibs_uf"]) + _z(deltas["ibs_mun"])))
        total = total.cast("decimal(15,2)")
    else:
        total = F.lit(None).cast("decimal(15,2)")
    return F.struct(
        F.lit(rule_id).alias("rule_id"), status.alias("status"), reason.alias("reason"),
        only_fail(_map(rule.declared), "map<string,string>").alias("declared"),
        only_fail(_map(rule.expected), "map<string,string>").alias("expected"),
        only_fail(_json(rule.evidence) if rule.evidence else F.lit(None), "string").alias("evidence"),
        deltas["cbs"].alias("delta_cbs"), deltas["ibs_uf"].alias("delta_ibs_uf"),
        deltas["ibs_mun"].alias("delta_ibs_mun"), total.alias("delta_total"))


def note_frame(notes, note_items):
    """Notes in scope + the sums of ALL their items (a note rule judges the whole note, not only scoped items)."""
    from pyspark.sql import functions as F

    sums = note_items.groupBy("chave_acesso").agg(
        F.count(F.lit(1)).alias("s_items"),
        *[F.sum(_z(F.col(c))).cast("decimal(15,2)").alias(a) for c, a in
          (("v_ibs_uf", "s_ibs_uf"), ("v_ibs_mun", "s_ibs_mun"), ("v_ibs", "s_ibs"), ("v_cbs", "s_cbs"),
           ("vbc_ibscbs", "s_vbc"))])
    return (notes.select(*NOTE_COLUMNS).join(sums, "chave_acesso", "left")
            .select("*", F.lit(None).cast("int").alias("n_item"), *[F.lit(None).cast("string").alias(c) for c in
                                                                    ("cclasstrib", "cst_ibscbs", "ncm", "cfop")]))


def evaluate(ctx, notes_ctx, rule_set: dict[str, Any]):
    """Every engine rule's evaluation, one row per item (note) x rule. One projection per frame builds the array of
    the rules' evaluations and explodes it: the items are read once, and the plan stays one node per frame (a union
    of one select per rule made the plan, not the data, fill a 1 GiB driver)."""
    from pyspark.sql import functions as F

    eng = A.engine_params(rule_set)
    gated = set(eng["depends_on_classification"])
    items, notes = item_rules(rule_set), note_rules(rule_set)
    on_items, on_notes = [], []
    for r in A.engine_rules(rule_set):
        rid = r["id"]
        if rid in A.NOTE_RULES:
            on_notes.append(_evaluation(rid, notes[rid], list(r["requires"]), False))
        elif rid in items:
            on_items.append(_evaluation(rid, items[rid], list(r["requires"]), rid in gated))
        else:
            raise ValueError(f"rule {rid} is in the catalog but the engine has no code for it")

    def explode(df, evaluations):
        return (df.select(*IDENTITY, F.explode(F.array(*evaluations)).alias("e"))
                .select(*IDENTITY, "e.*"))

    out = explode(ctx, on_items)
    return out.unionByName(explode(notes_ctx, on_notes)) if on_notes else out
