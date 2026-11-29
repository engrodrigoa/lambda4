"""The reverse panel of the chat (ADR 0010, level 1): which cClassTrib rest on the provisions an answer cites."""
from datetime import date

import pytest

from pipelines.rtc import panel as p
from tests.pg_dsn import DSN, SKIP_REASON

P = "lc214-2025:art-"


def row(cltr_id, code, pid, citacao=None, grupo="IBSCBS", reducoes=None, inicio=date(2026, 1, 1)):
    return {"cltr_id": cltr_id, "grupo_tributo": grupo, "cst": code[:3], "cclasstrib": code, "descricao": f"d{code}",
            "dt_inicio_vigencia": inicio, "dt_fim_vigencia": None, "dispositivo_id": pid, "citacao": citacao,
            "rtc_sha": "abc123def4567890", "reducoes": reducoes or {}}


@pytest.mark.parametrize(("cited", "bridged", "rel"), [
    (P + "6:inc-II", P + "6:inc-II", "exato"),
    (P + "133", P + "133:par-1", "dentro"),
    (P + "6:inc-II", P + "6", "acima"),
    (P + "6", P + "60", None),                  # a prefix of the id is not the same branch
    (P + "6:inc-I", P + "6:inc-II", None),
])
def test_relation(cited, bridged, rel):
    assert p.relation(cited, bridged) == rel


def test_one_item_per_classification_closest_relation_first():
    rows = [row(2, "410026", P + "6", "art. 6"), row(1, "410002", P + "6:inc-II", "art. 6, inciso II"),
            row(3, "200032", P + "133", "art. 133"), row(1, "410002", P + "6:inc-II", "art. 6, inciso II")]
    items = p.panel([P + "6:inc-II"], rows)
    assert [(i.cclasstrib, i.links) for i in items] == [("410002", [("art. 6, inciso II", "exato")]),
                                                        ("410026", [("art. 6", "acima")])]
    assert p.panel([], rows) == [] and p.panel([P + "7"], rows) == []


def test_item_markdown_reduction_validity_and_escaping():
    item = p.panel([P + "412"], [row(9, "000001", P + "412:inc-I", "art. 412, inciso I", grupo="IS",
                                     inicio=date(2027, 1, 1))])[0]
    item.descricao = "R$ 10 *bem*"
    md = p.item_markdown(item, today=date(2026, 11, 29))
    assert md.startswith("**000001** · IS · CST 000 — R\\$ 10 \\*bem\\*")
    assert "vigente a partir de 01/01/2027" in md and "art. 412, inciso I (dentro do dispositivo citado)" in md


@pytest.mark.parametrize(("reducoes", "text"), [
    ({}, ""), ({"CBS": 60.0, "IBSUF": 60.0, "IBSMun": 60.0}, "redução de 60%"),
    ({"CBS": 100.0, "IBSUF": 40.5}, "redução CBS 100%, IBS UF 40,5%"),
])
def test_reduction_text(reducoes, text):
    assert p.reduction_text(reducoes) == text


@pytest.mark.skipif(not DSN, reason=SKIP_REASON)
def test_bridge_rows_on_the_lab_database():
    import psycopg2

    conn = psycopg2.connect(DSN)
    try:
        with conn.cursor() as cur:
            rows = p.bridge_rows(cur)
    finally:
        conn.rollback()
        conn.close()
    if not rows:
        pytest.skip("RTC not loaded in this database")
    assert set(rows[0]) == set(p.COLUMNS) and all(r["dispositivo_id"] for r in rows)
    assert all(r["dt_fim_vigencia"] is None or r["dt_fim_vigencia"] >= date.today() for r in rows)
    assert all(float(v) > 0 for r in rows for v in r["reducoes"].values())
