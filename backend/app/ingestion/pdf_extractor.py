from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pymupdf

from app.core.exceptions import ValidationError


@dataclass(slots=True)
class ExtractedPage:
    page_number: int
    text: str
    char_count: int
    extraction_method: str = "pymupdf"


@dataclass(slots=True)
class ExtractedDocument:
    page_count: int
    pages: list[ExtractedPage]
    metadata: dict[str, Any] = field(default_factory=dict)


def clean_extracted_text(text: str) -> str:
    """Normalize extracted PDF text while preserving paragraph structure."""
    if not text:
        return ""
    # Strip null bytes and non-printable control characters except newlines/tabs
    cleaned = text.replace("\x00", "")
    cleaned = re.sub(r"[\x01-\x08\x0b\x0c\x0e-\x1f\x7f]", "", cleaned)
    # Normalize line endings
    cleaned = cleaned.replace("\r\n", "\n").replace("\r", "\n")
    # Remove trailing spaces on each line
    cleaned = "\n".join(line.rstrip() for line in cleaned.split("\n"))
    # Collapse 3+ consecutive newlines into double newline
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned)
    # Collapse horizontal runs of spaces/tabs
    cleaned = re.sub(r"[ \t]{2,}", " ", cleaned)
    return cleaned.strip()


def compute_file_checksum(content: bytes) -> str:
    """Compute SHA-256 hex digest of raw file bytes."""
    return hashlib.sha256(content).hexdigest()


def validate_pdf_bytes(content: bytes, max_size_bytes: int | None = None) -> None:
    """Validate uploaded PDF size and magic header."""
    if not content:
        raise ValidationError("Uploaded PDF file is empty.")
    if max_size_bytes is not None and len(content) > max_size_bytes:
        raise ValidationError(
            f"File size ({len(content)} bytes) exceeds maximum limit ({max_size_bytes} bytes).",
            status_code=413,
            error_code="PAYLOAD_TOO_LARGE",
        )
    header = content[:1024].lstrip()
    if not header.startswith(b"%PDF-"):
        raise ValidationError("Invalid file format: expected a valid PDF (%PDF- header missing).")


class PDFExtractor:
    """Extracts and cleans text per page from PDF files using PyMuPDF."""

    def extract_from_bytes(self, pdf_bytes: bytes) -> ExtractedDocument:
        validate_pdf_bytes(pdf_bytes)
        try:
            doc = pymupdf.open(stream=pdf_bytes, filetype="pdf")
        except Exception as exc:
            raise ValidationError(f"Failed to parse PDF document: {exc}") from exc

        with doc:
            raw_meta = doc.metadata or {}
            metadata = {
                k: str(v).strip()
                for k, v in raw_meta.items()
                if v is not None and str(v).strip()
            }
            pages: list[ExtractedPage] = []
            for idx, page in enumerate(doc, start=1):
                raw_text = page.get_text("text") or ""
                cleaned = clean_extracted_text(raw_text)
                if cleaned:
                    pages.append(
                        ExtractedPage(
                            page_number=idx,
                            text=cleaned,
                            char_count=len(cleaned),
                            extraction_method="pymupdf",
                        )
                    )
            return ExtractedDocument(
                page_count=len(doc),
                pages=pages,
                metadata=metadata,
            )

    def extract_from_path(self, file_path: str | Path) -> ExtractedDocument:
        path = Path(file_path)
        if not path.exists():
            raise FileNotFoundError(f"PDF file not found: {path}")
        return self.extract_from_bytes(path.read_bytes())
