"""Genereert het documentatie-document voor deelvraag 2, 3 en 4 uit results/summary.json.

  python orchestrator/build_doc.py  ->  ../Uitwerking deelvragen 2-4.docx
(Het originele Onderzoek.docx wordt NIET aangeraakt.)
"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from docx.shared import Pt  # noqa: E402

from docx_helpers import bullets, code, figure, new_document, para, table  # noqa: E402
from doc_text import write_all  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RES = os.path.join(ROOT, "results")
OUT = os.environ.get("DOC_OUT", os.path.join(os.path.dirname(ROOT), "Uitwerking deelvragen 2-4.docx"))


def main():
    with open(os.path.join(RES, "summary.json")) as f:
        S = json.load(f)
    doc = new_document()
    write_all(doc, S, os.path.join(RES, "figures"),
              dict(table=table, figure=figure, para=para, bullets=bullets, code=code, Pt=Pt))
    doc.save(OUT)
    print("geschreven:", OUT)


if __name__ == "__main__":
    main()
