"""The cClassTrib table as the LC 214 RAG serves it (lambda4 ADR 0010, level 2)."""
from datetime import date
from decimal import Decimal

import pytest

from pipelines.rtc import serving as sv
from pipelines.rtc.rtc04_explain import Classe
from tests.pg_dsn import DSN, SKIP_REASON

P = "lc214-2025:art-"
SHA = "0d4b073da96db8d015e50736d1552bbc7623224e"


def classe(cid, code, grupo="IBSCBS", anchors=(), fim=None):
    return Classe(cid, grupo, code, f"descrição {code}", cst=code[:3], tratamento="Redução", reducoes={
        "CBS": Decimal("60")}, dt_inicio_vigencia=date(2026, 1, 1), dt_fim_vigencia=fim,
        ponte=[{"outcome": "resolved", "dispositivo_id": a} for a in anchors])


CLASSES = [classe(1, "200032", anchors=(P + "133",)), classe(2, "000001", anchors=()),
           classe(3, "000001", "IS", anchors=(P + "412:inc-I",)), classe(4, "410999", fim=date(2026, 1, 1))]
EXPLAINED = {1: {"outcome": "explained", "explicacao": "A redução de 60% vem do art. 133.", "pendente": False,
                 "rtc_sha": SHA},
             3: {"outcome": "explained", "explicacao": "velha", "pendente": True, "rtc_sha": SHA}}


def test_only_current_classifications_reach_the_router():
    s = sv.build(CLASSES, EXPLAINED, SHA, today=date(2026, 12, 2))
    assert "200032" in s.index and "410999" not in s.index and len(s.index) == 2
    assert [e.grupo for e in s.index.entries("000001")] == ["IBSCBS", "IS"]


def test_lookup_shows_a_current_explanation_or_the_law():
    s = sv.build(CLASSES, EXPLAINED, SHA, today=date(2026, 12, 2))
    text = s.lookup_text(["200032"], law_text=lambda a: "LEI")
    assert text.startswith("cClassTrib 200032: descrição 200032") and "Redução da alíquota: CBS 60%" in text
    assert "Explicação (gerada a partir da LC 214/2025; citações conferidas):\nA redução de 60%" in text
    pending = s.lookup_text(["000001"], "imposto seletivo", law_text=lambda a: "LEI " + ",".join(a))
    assert "ainda não foi gerada" in pending and pending.endswith("LEI " + P + "412:inc-I")   # pendente: not shown
    assert "Imposto Seletivo" in pending and "IBS e CBS" not in pending                   # the IS row only


def test_an_explanation_of_another_table_version_is_not_shown():
    s = sv.build(CLASSES, EXPLAINED, "another-sha", today=date(2026, 12, 2))
    assert "Explicação" not in s.lookup_text(["200032"], law_text=lambda a: "LEI")


def test_facts_block_is_the_rtc04_wording():
    s = sv.build(CLASSES, EXPLAINED, SHA, today=date(2026, 12, 2))
    assert s.facts_block(["200032"]).splitlines()[:2] == ["cClassTrib 200032: descrição 200032", "Tributos: IBS e CBS"]


def test_no_cursor_means_no_table():
    assert sv.load(None) is None


@pytest.mark.skipif(not DSN, reason=SKIP_REASON)
def test_load_on_the_lab_database():
    import psycopg2

    conn = psycopg2.connect(DSN)
    try:
        with conn.cursor() as cur:
            s = sv.load(cur)
    finally:
        conn.rollback()
        conn.close()
    if s is None:
        pytest.skip("RTC not loaded in this database")
    assert len(s.index) > 100 and s.rtc_sha
    assert all(e.anchors == tuple(dict.fromkeys(e.anchors)) for rows in s.index.by_code.values() for e in rows)


def test_the_citation_list_the_model_repeats_in_the_text_is_cut():
    text = "A redução de 60% vem do art. 133.\n\nCitations: \n- artigo: 133, dispositivo: caput"
    assert sv.clean_explanation(text) == "A redução de 60% vem do art. 133."
    assert sv.clean_explanation("Cita o art. 5º: citações conferidas no texto.") == \
        "Cita o art. 5º: citações conferidas no texto."                     # inline, not a trailing list
