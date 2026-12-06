"""NF-e silver contract (milestone 2, ADR 0012 §2): XML paths -> typed columns, entry rules, table definitions.

One source of truth: the column specs below say where each silver column comes from in the XML (paths in the
`from_xml` struct: `NFe.infNFe.ide.dhEmi`, attributes as `_Id`) and its type. The parse schema handed to `from_xml` is
DERIVED from those paths (plus the paths the entry rules read), so a column cannot be added without its source, and
nothing outside the contract is parsed. Every leaf is parsed as text and typed afterwards with `try_cast`: a value that
does not fit is counted (`nfe.silver_type_errors`), never a failed job.

Field names follow NT 2025.002 / layout 4.00 (IBS/CBS groups) and the column names of the owner's
`databricks-nfe-lakehouse` contract (docs/contrato_dados.md), so the two projects stay comparable.

Entry rules (the first failing rule names the reason; a fiscal inconsistency is NOT an entry rule, it is a finding in
milestone 3): see NOTE_REASONS / EVENT_REASONS / FILE_REASONS.
"""
from __future__ import annotations

from typing import Any

PREFIX = "NFe.infNFe"
SILVER_DATABASE = "nfe_silver"
NOTA_TABLE = f"{SILVER_DATABASE}.nota"
ITEM_TABLE = f"{SILVER_DATABASE}.item"
EVENTO_TABLE = f"{SILVER_DATABASE}.evento"
ARQUIVO_TABLE = f"{SILVER_DATABASE}.arquivo"
NOTA_STATUS_VIEW = f"{SILVER_DATABASE}.nota_status"

DH_FORMAT = "yyyy-MM-dd'T'HH:mm:ssXXX"          # 2026-09-14T10:22:33-03:00
CANCEL_EVENT = "110111"
EVENT_REGISTERED = ("135", "136", "155")         # registered and linked / not linked / cancelled after the deadline

# file outcome in nfe_silver.arquivo: every bronze row lands in exactly one
OUTCOMES = ("nota", "evento", "quarantine", "resend")

# reasons, in rule order (the first one that fails is recorded)
FILE_REASONS = ("nao_utf8", "raiz_desconhecida")
NOTE_REASONS = ("xml_corrompido", "sem_protocolo", "chave_invalida", "chave_divergente_protocolo", "nao_autorizada",
                "cnpj_emitente_invalido", "dh_emi_invalido", "chave_conflitante")
EVENT_REASONS = ("xml_corrompido", "chave_invalida", "evento_nao_registrado", "dh_evento_invalido", "evento_sem_nota",
                 "evento_conflitante")
# the generator's data anomalies (simulator ANOMALIAS_DADOS + truncation) map 1:1 onto these reasons
REASON_STAGE = {"nao_utf8": "decode", "raiz_desconhecida": "parse", "xml_corrompido": "parse",
                "sem_protocolo": "parse", "chave_conflitante": "dedup", "evento_conflitante": "dedup",
                "evento_sem_nota": "link"}

# XML nodes that repeat (parsed as arrays even when a document has only one)
ARRAY_NODES = {f"{PREFIX}.det", f"{PREFIX}.ide.NFref", f"{PREFIX}.det.prod.DI"}

TYPES = {
    "s": "string", "i": "int", "l": "bigint", "d2": "decimal(15,2)", "d3": "decimal(15,3)", "d4": "decimal(15,4)",
    "d10": "decimal(21,10)", "p4": "decimal(7,4)", "ts": "timestamp", "date": "date",
}

N = PREFIX
TOT = f"{N}.total"
IBS_TOT = f"{TOT}.IBSCBSTot"

# (column, path or [alternative paths, coalesced], type) -- paths from the root of nfeProc
NOTA_COLUMNS: list[tuple[str, Any, str]] = [
    ("cod_uf", f"{N}.ide.cUF", "s"),
    ("c_nf", f"{N}.ide.cNF", "s"),
    ("nat_op", f"{N}.ide.natOp", "s"),
    ("modelo", f"{N}.ide.mod", "s"),
    ("serie", f"{N}.ide.serie", "i"),
    ("nnf", f"{N}.ide.nNF", "l"),
    ("dh_emissao", f"{N}.ide.dhEmi", "ts"),
    ("dt_emissao", f"{N}.ide.dhEmi", "date"),
    ("dh_sai_ent", f"{N}.ide.dhSaiEnt", "ts"),
    ("tp_nf", f"{N}.ide.tpNF", "s"),
    ("id_dest", f"{N}.ide.idDest", "s"),
    ("cod_mun_fg", f"{N}.ide.cMunFG", "s"),
    ("tp_emis", f"{N}.ide.tpEmis", "s"),
    ("tp_amb", f"{N}.ide.tpAmb", "s"),
    ("fin_nfe", f"{N}.ide.finNFe", "s"),
    ("ind_final", f"{N}.ide.indFinal", "s"),
    ("ind_pres", f"{N}.ide.indPres", "s"),
    ("ver_proc", f"{N}.ide.verProc", "s"),
    ("chave_referenciada", f"{N}.ide.NFref[0].refNFe", "s"),
    ("emit_cnpj", f"{N}.emit.CNPJ", "s"),
    ("emit_cpf", f"{N}.emit.CPF", "s"),
    ("emit_nome", f"{N}.emit.xNome", "s"),
    ("emit_ie", f"{N}.emit.IE", "s"),
    ("emit_crt", f"{N}.emit.CRT", "s"),
    ("emit_uf", f"{N}.emit.enderEmit.UF", "s"),
    ("emit_cod_municipio", f"{N}.emit.enderEmit.cMun", "s"),
    ("emit_municipio", f"{N}.emit.enderEmit.xMun", "s"),
    ("dest_cnpj", f"{N}.dest.CNPJ", "s"),
    ("dest_cpf", f"{N}.dest.CPF", "s"),
    ("dest_nome", f"{N}.dest.xNome", "s"),
    ("dest_ie", f"{N}.dest.IE", "s"),
    ("dest_ind_ie", f"{N}.dest.indIEDest", "s"),
    ("dest_uf", f"{N}.dest.enderDest.UF", "s"),
    ("dest_cod_municipio", f"{N}.dest.enderDest.cMun", "s"),
    ("dest_municipio", f"{N}.dest.enderDest.xMun", "s"),
    ("dest_id_estrangeiro", f"{N}.dest.idEstrangeiro", "s"),     # milestone 3: foreign supplier of an import
    ("dest_cod_pais", f"{N}.dest.enderDest.cPais", "s"),
    ("v_bc_icms", f"{TOT}.ICMSTot.vBC", "d2"),
    ("v_icms", f"{TOT}.ICMSTot.vICMS", "d2"),
    ("v_icms_deson", f"{TOT}.ICMSTot.vICMSDeson", "d2"),
    ("v_prod", f"{TOT}.ICMSTot.vProd", "d2"),
    ("v_frete", f"{TOT}.ICMSTot.vFrete", "d2"),
    ("v_seg", f"{TOT}.ICMSTot.vSeg", "d2"),
    ("v_desc", f"{TOT}.ICMSTot.vDesc", "d2"),
    ("v_ii", f"{TOT}.ICMSTot.vII", "d2"),                        # milestone 3: import tax (rule D01)
    ("v_fcp", f"{TOT}.ICMSTot.vFCP", "d2"),
    ("v_ipi", f"{TOT}.ICMSTot.vIPI", "d2"),
    ("v_pis", f"{TOT}.ICMSTot.vPIS", "d2"),
    ("v_cofins", f"{TOT}.ICMSTot.vCOFINS", "d2"),
    ("v_outro", f"{TOT}.ICMSTot.vOutro", "d2"),
    ("v_nf", f"{TOT}.ICMSTot.vNF", "d2"),
    ("v_bc_ibscbs", f"{IBS_TOT}.vBCIBSCBS", "d2"),
    ("v_ibs_uf", f"{IBS_TOT}.gIBS.gIBSUF.vIBSUF", "d2"),
    ("v_dif_ibs_uf", f"{IBS_TOT}.gIBS.gIBSUF.vDif", "d2"),
    ("v_devtrib_ibs_uf", f"{IBS_TOT}.gIBS.gIBSUF.vDevTrib", "d2"),
    ("v_ibs_mun", f"{IBS_TOT}.gIBS.gIBSMun.vIBSMun", "d2"),
    ("v_dif_ibs_mun", f"{IBS_TOT}.gIBS.gIBSMun.vDif", "d2"),
    ("v_devtrib_ibs_mun", f"{IBS_TOT}.gIBS.gIBSMun.vDevTrib", "d2"),
    ("v_ibs", f"{IBS_TOT}.gIBS.vIBS", "d2"),
    ("v_credpres_ibs", f"{IBS_TOT}.gIBS.vCredPres", "d2"),
    ("v_cbs", f"{IBS_TOT}.gCBS.vCBS", "d2"),
    ("v_dif_cbs", f"{IBS_TOT}.gCBS.vDif", "d2"),
    ("v_devtrib_cbs", f"{IBS_TOT}.gCBS.vDevTrib", "d2"),
    ("v_credpres_cbs", f"{IBS_TOT}.gCBS.vCredPres", "d2"),
    ("v_is", f"{TOT}.ISTot.vIS", "d2"),
    ("v_nf_tot", f"{TOT}.vNFTot", "d2"),
    ("mod_frete", f"{N}.transp.modFrete", "s"),
    ("n_protocolo", "protNFe.infProt.nProt", "s"),
    ("dh_autorizacao", "protNFe.infProt.dhRecbto", "ts"),
    ("c_stat", "protNFe.infProt.cStat", "s"),
]


def _tax_group(col: str, grp: str, rate: str, value: str) -> list[tuple[str, Any, str]]:
    g = f"imposto.IBSCBS.gIBSCBS.{grp}"
    return [
        (f"p_{col}", f"{g}.{rate}", "p4"),
        (f"p_red_aliq_{col}", f"{g}.gRed.pRedAliq", "p4"),
        (f"p_aliq_efet_{col}", f"{g}.gRed.pAliqEfet", "p4"),
        (f"p_dif_{col}", f"{g}.gDif.pDif", "p4"),
        (f"v_dif_{col}", f"{g}.gDif.vDif", "d2"),
        (f"v_devtrib_{col}", f"{g}.gDevTrib.vDevTrib", "d2"),
        (f"v_{col}", f"{g}.{value}", "d2"),
    ]


ICMS = "imposto.ICMS"
# paths relative to one `det` element
ITEM_COLUMNS: list[tuple[str, Any, str]] = [
    ("n_item", "_nItem", "i"),
    ("cprod", "prod.cProd", "s"),
    ("cean", "prod.cEAN", "s"),
    ("xprod", "prod.xProd", "s"),
    ("ncm", "prod.NCM", "s"),
    ("c_benef", "prod.cBenef", "s"),
    ("cfop", "prod.CFOP", "s"),
    ("ucom", "prod.uCom", "s"),
    ("qcom", "prod.qCom", "d4"),
    ("vuncom", "prod.vUnCom", "d10"),
    ("vprod", "prod.vProd", "d2"),
    # milestone 3: the other terms of the IBS/CBS base composition (rule D01, UB16-10) and the import declaration
    ("v_frete", "prod.vFrete", "d2"),
    ("v_seg", "prod.vSeg", "d2"),
    ("v_desc", "prod.vDesc", "d2"),
    ("v_outro", "prod.vOutro", "d2"),
    ("n_di", "prod.DI[0].nDI", "s"),
    ("v_item", "vItem", "d2"),
    ("orig_icms", [f"{ICMS}.ICMS00.orig", f"{ICMS}.ICMS20.orig", f"{ICMS}.ICMS40.orig"], "s"),
    ("cst_icms", [f"{ICMS}.ICMS00.CST", f"{ICMS}.ICMS20.CST", f"{ICMS}.ICMS40.CST"], "s"),
    ("p_red_bc_icms", f"{ICMS}.ICMS20.pRedBC", "p4"),
    ("vbc_icms", [f"{ICMS}.ICMS00.vBC", f"{ICMS}.ICMS20.vBC"], "d2"),
    ("p_icms", [f"{ICMS}.ICMS00.pICMS", f"{ICMS}.ICMS20.pICMS"], "p4"),
    ("v_icms", [f"{ICMS}.ICMS00.vICMS", f"{ICMS}.ICMS20.vICMS"], "d2"),
    ("v_icms_deson", f"{ICMS}.ICMS20.vICMSDeson", "d2"),
    ("v_fcp", [f"{ICMS}.ICMS00.vFCP", f"{ICMS}.ICMS20.vFCP"], "d2"),
    ("cst_ipi", ["imposto.IPI.IPITrib.CST", "imposto.IPI.IPINT.CST"], "s"),
    ("v_ipi", "imposto.IPI.IPITrib.vIPI", "d2"),
    ("v_ii", "imposto.II.vII", "d2"),
    ("cst_pis", ["imposto.PIS.PISAliq.CST", "imposto.PIS.PISNT.CST", "imposto.PIS.PISOutr.CST"], "s"),
    ("v_pis", ["imposto.PIS.PISAliq.vPIS", "imposto.PIS.PISOutr.vPIS"], "d2"),
    ("cst_cofins", ["imposto.COFINS.COFINSAliq.CST", "imposto.COFINS.COFINSNT.CST",
                    "imposto.COFINS.COFINSOutr.CST"], "s"),
    ("v_cofins", ["imposto.COFINS.COFINSAliq.vCOFINS", "imposto.COFINS.COFINSOutr.vCOFINS"], "d2"),
    ("v_icms_uf_dest", "imposto.ICMSUFDest.vICMSUFDest", "d2"),
    ("v_fcp_uf_dest", "imposto.ICMSUFDest.vFCPUFDest", "d2"),
    ("cst_ibscbs", "imposto.IBSCBS.CST", "s"),
    ("cclasstrib", "imposto.IBSCBS.cClassTrib", "s"),
    ("vbc_ibscbs", "imposto.IBSCBS.gIBSCBS.vBC", "d2"),
    ("v_ibs", "imposto.IBSCBS.gIBSCBS.vIBS", "d2"),
    *_tax_group("ibs_uf", "gIBSUF", "pIBSUF", "vIBSUF"),
    *_tax_group("ibs_mun", "gIBSMun", "pIBSMun", "vIBSMun"),
    *_tax_group("cbs", "gCBS", "pCBS", "vCBS"),
    ("cst_is", "imposto.IS.CSTIS", "s"),
    ("cclasstrib_is", "imposto.IS.cClassTribIS", "s"),
    ("vbc_is", "imposto.IS.vBCIS", "d2"),
    ("p_is", "imposto.IS.pIS", "p4"),
    ("v_is", "imposto.IS.vIS", "d2"),
]
# note columns copied onto every item (validity on dhEmi, issuer, operation; the audit joins nothing for them)
ITEM_NOTE_COLUMNS = ["dh_emissao", "dt_emissao", "emit_cnpj", "emit_uf", "dest_uf", "tp_nf", "fin_nfe",
                     "chave_referenciada", "id_dest", "modelo"]

E = "evento.infEvento"
# paths from the root of procEventoNFe
EVENTO_COLUMNS: list[tuple[str, Any, str]] = [
    ("tp_evento", f"{E}.tpEvento", "s"),
    ("n_seq_evento", f"{E}.nSeqEvento", "i"),
    ("dh_evento", f"{E}.dhEvento", "ts"),
    ("c_orgao", f"{E}.cOrgao", "s"),
    ("autor_cnpj", f"{E}.CNPJ", "s"),
    ("autor_cpf", f"{E}.CPF", "s"),
    ("desc_evento", f"{E}.detEvento.descEvento", "s"),
    ("n_prot_nota", f"{E}.detEvento.nProt", "s"),
    ("x_just", f"{E}.detEvento.xJust", "s"),
    ("c_stat_evento", "retEvento.infEvento.cStat", "s"),
    ("n_prot_evento", "retEvento.infEvento.nProt", "s"),
    ("dh_reg_evento", "retEvento.infEvento.dhRegEvento", "ts"),
]

# extra paths read by the entry rules (not columns)
NOTE_RULE_PATHS = [f"{N}._Id", "protNFe.infProt.chNFe", "protNFe.infProt.cStat", f"{N}.emit.CNPJ", f"{N}.emit.CPF",
                   f"{N}.ide.dhEmi"]
EVENT_RULE_PATHS = [f"{E}.chNFe", f"{E}.dhEvento", "retEvento.infEvento.cStat"]

LINEAGE = [("_batch_id", "string"), ("file_name", "string"), ("_file_sha256", "string"), ("_run_id", "string"),
           ("_loaded_at", "timestamp")]
ARQUIVO_COLUMNS = [
    ("_batch_id", "string"), ("file_name", "string"), ("_file_sha256", "string"), ("doc_type", "string"),
    ("chave_acesso", "string"), ("outcome", "string"), ("reason", "string"), ("resend_of_batch", "string"),
    ("_run_id", "string"), ("_loaded_at", "timestamp"), ("_claim_month", "int"),
]


# ------------------------------------------------------------------------------------------------- parse schema
def _paths(spec: list[tuple[str, Any, str]]) -> list[str]:
    out: list[str] = []
    for _, path, _ in spec:
        out.extend(path if isinstance(path, list) else [path])
    return out


def _insert(tree: dict, parts: list[str], prefix: str) -> None:
    head, *rest = parts
    head = head.split("[", 1)[0]                     # NFref[0] -> NFref (the index is applied when reading)
    full = f"{prefix}.{head}" if prefix else head
    if not rest:
        tree.setdefault(head, None)
        return
    node = tree.get(head)
    if node is None:
        node = tree[head] = {}
    _insert(node, rest, full)


def _to_struct(tree: dict, prefix: str = ""):
    from pyspark.sql.types import ArrayType, StringType, StructField, StructType

    fields = []
    for name, sub in tree.items():
        full = f"{prefix}.{name}" if prefix else name
        typ = StringType() if sub is None else _to_struct(sub, full)
        if full in ARRAY_NODES:
            typ = ArrayType(typ)
        fields.append(StructField(name, typ))
    return StructType(fields)


def note_parse_schema():
    """Struct for `from_xml` over an nfeProc document: every path of the contract, all leaves text, plus
    `_corrupt_record` (PERMISSIVE mode)."""
    tree: dict = {}
    paths = _paths(NOTA_COLUMNS) + NOTE_RULE_PATHS + [f"{PREFIX}.det.{p}" for p in _paths(ITEM_COLUMNS)]
    for p in paths:
        _insert(tree, p.split("."), "")
    tree["_corrupt_record"] = None
    return _to_struct(tree)


def event_parse_schema():
    tree: dict = {}
    for p in _paths(EVENTO_COLUMNS) + EVENT_RULE_PATHS:
        _insert(tree, p.split("."), "")
    tree["_corrupt_record"] = None
    return _to_struct(tree)


XML_OPTIONS = {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"}
# root element of a note without its authorization protocol (<NFe> instead of <nfeProc>)
BARE_NFE_ROOT = r"^\s*(<\?xml[^>]*\?>)?\s*<NFe[\s>]"


# ------------------------------------------------------------------------------------------------- column helpers
def path_col(base: str, path: str):
    """Column for `path` under struct column `base`; `X[0]` reads the first element of an array node."""
    from pyspark.sql import functions as F

    col = F.col(base)
    for part in path.split("."):
        if part.endswith("[0]"):
            col = col.getField(part[:-3]).getItem(0)
        else:
            col = col.getField(part)
    return col


def source_col(base: str, path: Any):
    from pyspark.sql import functions as F

    if isinstance(path, list):
        return F.coalesce(*[path_col(base, p) for p in path])
    return path_col(base, path)


def typed(src, kind: str):
    from pyspark.sql import functions as F

    if kind == "s":
        return src
    if kind == "ts":
        return F.try_to_timestamp(src, F.lit(DH_FORMAT))
    if kind == "date":   # the local date as the document states it (the offset is the issuer's)
        return F.try_to_timestamp(F.substring(src, 1, 10), F.lit("yyyy-MM-dd")).cast("date")
    return src.try_cast(TYPES[kind])


def month_of(dh_col):
    """YYYYMM (int) of an ISO date-time string, as written (local to the issuer)."""
    from pyspark.sql import functions as F

    return F.concat(F.substring(dh_col, 1, 4), F.substring(dh_col, 6, 2)).try_cast("int")


def dv_mod11(text_col, length: int):
    """Mod-11 check digit over the first `length` characters, weights 2..9 from the right, value = ASCII - 48 (the
    alphanumeric CNPJ rule; digits keep their value). Pure column arithmetic: no UDF. Same rule as contract.key_dv."""
    from pyspark.sql import functions as F

    total = None
    for i in range(1, length + 1):                   # i = 1 is the rightmost character
        term = (F.ascii(F.substring(text_col, length - i + 1, 1)) - 48) * (2 + (i - 1) % 8)
        total = term if total is None else total + term
    r = total % 11
    return F.when(r < 2, F.lit("0")).otherwise((F.lit(11) - r).cast("string"))


def key_ok(chave):
    from pyspark.sql import functions as F

    return (F.coalesce(chave.rlike(r"^[0-9]{2}[0-9A-Z]{42}$"), F.lit(False))
            & (F.substring(chave, 44, 1) == dv_mod11(chave, 43)))


def cnpj_ok(cnpj):
    from pyspark.sql import functions as F

    return (F.coalesce(cnpj.rlike(r"^[0-9A-Z]{12}[0-9]{2}$"), F.lit(False))
            & (F.substring(cnpj, 13, 1) == dv_mod11(cnpj, 12))
            & (F.substring(cnpj, 14, 1) == dv_mod11(cnpj, 13)))


def typed_columns(base: str, spec: list[tuple[str, Any, str]]) -> list:
    return [typed(source_col(base, path), kind).alias(name) for name, path, kind in spec]


def type_error_counts(df, base: str, spec: list[tuple[str, Any, str]]) -> dict[str, int]:
    """Per typed column: rows whose text is present but did not fit the type (one aggregate pass)."""
    from pyspark.sql import functions as F

    aggs = []
    for name, path, kind in spec:
        if kind == "s":
            continue
        src = source_col(base, path)
        aggs.append(F.sum(F.when(src.isNotNull() & (F.trim(src) != "") & typed(src, kind).isNull(), 1)
                          .otherwise(0)).alias(name))
    if not aggs:
        return {}
    row = df.agg(*aggs).first()
    return {k: int(v) for k, v in row.asDict().items() if v}
