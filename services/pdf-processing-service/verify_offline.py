"""
Prove the baked artifacts are sufficient: convert a PDF with no network access.

Run inside the built image with networking disabled. If anything the pipeline needs was
missed at build time, the failure surfaces here rather than on the first real upload,
where it would appear as a slow document or a quiet degradation.
"""

from __future__ import annotations

import sys

import fitz
from app.services.docling_pipeline import ConverterVariant, get_chunker, get_converter
from app.services.tokenization import get_token_counter

TOKENIZER_MODEL = "text-embedding-3-small"


def make_pdf(path: str) -> None:
    """A document with a heading, body text and a ruled table."""
    doc = fitz.open()
    page = doc.new_page()
    page.insert_text((72, 90), "Interface Flapping On Uplink", fontsize=18)
    page.insert_text(
        (72, 130),
        "Symptom: the uplink transitions between up and down every few seconds.",
        fontsize=11,
    )
    page.insert_text((72, 150), "Defect reference: CSCvz12345.", fontsize=11)
    page.insert_text((72, 200), "Affected Releases", fontsize=14)

    rows = [("Release", "Status"), ("17.9.1", "Affected"), ("17.9.4", "Fixed")]
    top, left, row_h, col_w = 220, 72, 22, 130
    for r, row in enumerate(rows):
        for c, cell in enumerate(row):
            page.insert_text((left + c * col_w + 6, top + r * row_h + 15), cell, fontsize=10)
    for r in range(len(rows) + 1):
        y = top + r * row_h
        page.draw_line(fitz.Point(left, y), fitz.Point(left + 2 * col_w, y))
    for c in range(3):
        x = left + c * col_w
        page.draw_line(fitz.Point(x, top), fitz.Point(x, top + len(rows) * row_h))

    page2 = doc.new_page()
    page2.insert_text((72, 90), "Resolution", fontsize=14)
    page2.insert_text((72, 120), "Upgrade to 17.9.4 or later and reseat the optic.", fontsize=11)
    doc.save(path)
    doc.close()


def main() -> int:
    pdf_path = "/tmp/verify.pdf"
    make_pdf(pdf_path)

    counter = get_token_counter(TOKENIZER_MODEL)
    if counter("one two three four five") < 4:
        print("FAIL: token counter fell back to a character estimate", file=sys.stderr)
        return 1
    print("token counter OK (tiktoken vocabulary present)")

    variant = ConverterVariant(do_ocr=False, do_table_structure=True)
    converter = get_converter(variant)
    print("converter built OK (layout + TableFormer loaded from disk)")

    result = converter.convert(pdf_path)
    document = result.document
    text = document.export_to_markdown()
    print(f"converted OK, status={result.status}, markdown={len(text)} chars")

    chunker = get_chunker(max_tokens=512, tokenizer_model=TOKENIZER_MODEL)
    chunks = list(chunker.chunk(dl_doc=document))
    print(f"chunked OK, {len(chunks)} chunks")

    if not chunks:
        print("FAIL: no chunks produced", file=sys.stderr)
        return 1
    if "CSCvz12345" not in text:
        print("FAIL: body text missing from extraction", file=sys.stderr)
        return 1
    if "17.9.4" not in text:
        print("FAIL: table contents missing from extraction", file=sys.stderr)
        return 1

    pages = {
        prov.page_no
        for chunk in chunks
        for item in (chunk.meta.doc_items or [])
        for prov in (item.prov or [])
    }
    print(f"page attribution OK, pages={sorted(pages)}")
    if not pages:
        print("FAIL: no page numbers on any chunk", file=sys.stderr)
        return 1

    print("\nPASS: the image converts and chunks a PDF with no network access")
    return 0


if __name__ == "__main__":
    sys.exit(main())
