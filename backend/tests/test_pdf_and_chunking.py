from __future__ import annotations

import pytest

from app.core.exceptions import ValidationError
from app.ingestion.chunker import (
    DocumentChunker,
    compute_content_hash,
)
from app.ingestion.pdf_extractor import (
    ExtractedPage,
    PDFExtractor,
    clean_extracted_text,
    compute_file_checksum,
    validate_pdf_bytes,
)
from tests.conftest import create_pdf_bytes


def test_pdf_extraction_and_cleaning():
    raw = create_pdf_bytes(
        [
            "Expense Policy Section 1.\n\nMeals are reimbursed up to $50 per day.",
            "Page 2: Travel bookings require manager approval.",
        ],
        title="Expense Handbook",
    )
    extractor = PDFExtractor()
    doc = extractor.extract_from_bytes(raw)

    assert doc.page_count == 2
    assert len(doc.pages) == 2
    assert doc.pages[0].page_number == 1
    assert "Meals are reimbursed" in doc.pages[0].text
    assert doc.pages[1].page_number == 2
    assert doc.metadata.get("title") == "Expense Handbook"


def test_pdf_validation_rejects_invalid_and_oversized():
    with pytest.raises(ValidationError):
        validate_pdf_bytes(b"")

    with pytest.raises(ValidationError):
        validate_pdf_bytes(b"NOT_A_PDF_HEADER")

    valid = create_pdf_bytes(["Hello"])
    with pytest.raises(ValidationError):
        validate_pdf_bytes(valid, max_size_bytes=10)


def test_clean_extracted_text_normalizes_noise():
    dirty = "Line   one\x00\r\n\r\n\r\nLine\t\ttwo   \n"
    cleaned = clean_extracted_text(dirty)
    assert cleaned == "Line one\n\nLine two"


def test_file_checksum_and_content_hash_determinism():
    b1 = create_pdf_bytes(["Alpha beta gamma"])
    assert compute_file_checksum(b1) == compute_file_checksum(b1)

    h1 = compute_content_hash("Meals are   reimbursed up to $50.")
    h2 = compute_content_hash("Meals are reimbursed up to $50.")
    h3 = compute_content_hash("Meals are reimbursed up to $75.")
    assert h1 == h2
    assert h1 != h3


def test_chunker_preserves_pages_and_deterministic_ids():
    pages = [
        ExtractedPage(page_number=1, text="A " * 200, char_count=400),
        ExtractedPage(page_number=2, text="B " * 200, char_count=400),
    ]
    chunker = DocumentChunker(chunk_size=150, chunk_overlap=30)
    c1 = chunker.chunk_pages(pages, document_id="doc-1", version_number=1)
    c2 = chunker.chunk_pages(pages, document_id="doc-1", version_number=1)

    assert len(c1) >= 4
    assert [x.deterministic_chunk_id for x in c1] == [
        x.deterministic_chunk_id for x in c2
    ]
    assert any(c.page_number == 1 for c in c1)
    assert any(c.page_number == 2 for c in c1)
    assert all(c.metadata["version_number"] == 1 for c in c1)
