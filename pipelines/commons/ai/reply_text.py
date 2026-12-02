"""Clean-ups of an LLM reply's text that do not depend on the question. Deterministic, no LLM.

The JSON Schema asks for the answer and its citations in separate fields, but gemma (`gemma4:26b-a4b-it-qat`) often
writes the `citations` field again at the end of the text: "\\n\\nCitations:\\n- artigo: 133, dispositivo: caput" or
"\\n\\ncitations: [{"artigo": "107", ...}]" (37 of the first 50 RTC explanations). The reader already sees the
provisions under "Fundamentos", so the copy is noise. One definition, used where the text is stored (rtc04) and where
an older stored text is shown (rtc serving).
"""
from __future__ import annotations

import re

# A line that starts with "Citations:" / "Citações:" (optionally in bold) and everything after it. Only at the start
# of a line after the answer: "Cita o art. 5º: ..." inside a sentence is kept.
CITATION_TAIL = re.compile(r"\n\s*(?:\*\*)?cita(?:tions?|ç(?:ões|ão|ao))(?:\*\*)?\s*:.*\Z", re.IGNORECASE | re.DOTALL)


def strip_citation_tail(text: str | None) -> str:
    """The text without the copy of the citations list at its end (and without trailing blanks)."""
    return CITATION_TAIL.sub("", text or "").rstrip()
