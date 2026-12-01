from __future__ import annotations

import hashlib
import re
import uuid
from dataclasses import dataclass, field
from typing import Any

from langchain_text_splitters import RecursiveCharacterTextSplitter

from app.ingestion.pdf_extractor import ExtractedPage


@dataclass(slots=True)
class ChunkItem:
    chunk_index: int
    page_number: int
    deterministic_chunk_id: str
    qdrant_point_id: uuid.UUID
    content_hash: str
    content_text: str
    char_count: int
    token_count: int
    metadata: dict[str, Any] = field(default_factory=dict)


def normalize_for_hash(text: str) -> str:
    """Normalize whitespace before hashing so cosmetic spacing does not break reuse."""
    return re.sub(r"\s+", " ", text).strip()


def compute_content_hash(text: str) -> str:
    """Compute SHA-256 hash of normalized chunk content."""
    normalized = normalize_for_hash(text)
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def estimate_token_count(text: str) -> int:
    """Fast deterministic token estimate (~1.3x word count or chars/4)."""
    words = len(text.split())
    return max(1, int(round(words * 1.3))) if words else 0


def build_deterministic_chunk_id(
    document_id: str,
    page_number: int,
    page_chunk_index: int,
    content_hash: str,
) -> str:
    """Deterministic chunk identifier stable across retries for a given chunk."""
    seed = f"{document_id}:p{page_number}:c{page_chunk_index}:{content_hash[:16]}"
    digest = hashlib.sha256(seed.encode("utf-8")).hexdigest()[:24]
    return f"chk_{digest}"


def build_qdrant_point_id(
    document_id: str,
    version_number: int,
    deterministic_chunk_id: str,
) -> uuid.UUID:
    """Deterministic UUIDv5 point ID in Qdrant for idempotent versioned upserts."""
    return uuid.uuid5(
        uuid.NAMESPACE_URL,
        f"streaming-rag://{document_id}/v{version_number}/{deterministic_chunk_id}",
    )


class DocumentChunker:
    """Recursive character chunker preserving page, document, version, and hash lineage."""

    def __init__(self, chunk_size: int = 800, chunk_overlap: int = 150) -> None:
        if chunk_overlap >= chunk_size:
            raise ValueError("chunk_overlap must be strictly smaller than chunk_size")
        self.chunk_size = chunk_size
        self.chunk_overlap = chunk_overlap
        self._splitter = RecursiveCharacterTextSplitter(
            chunk_size=chunk_size,
            chunk_overlap=chunk_overlap,
            separators=["\n\n", "\n", ". ", "; ", ", ", " ", ""],
            length_function=len,
        )

    def chunk_pages(
        self,
        pages: list[ExtractedPage],
        document_id: str,
        version_number: int,
        base_metadata: dict[str, Any] | None = None,
    ) -> list[ChunkItem]:
        chunks: list[ChunkItem] = []
        global_index = 0
        extra_meta = dict(base_metadata or {})

        for page in pages:
            if not page.text.strip():
                continue
            pieces = self._splitter.split_text(page.text)
            for page_chunk_idx, piece in enumerate(pieces):
                text = piece.strip()
                if not text:
                    continue
                content_hash = compute_content_hash(text)
                det_id = build_deterministic_chunk_id(
                    document_id=document_id,
                    page_number=page.page_number,
                    page_chunk_index=page_chunk_idx,
                    content_hash=content_hash,
                )
                point_id = build_qdrant_point_id(
                    document_id=document_id,
                    version_number=version_number,
                    deterministic_chunk_id=det_id,
                )
                chunk_meta = {
                    **extra_meta,
                    "document_id": document_id,
                    "version_number": version_number,
                    "page_number": page.page_number,
                    "page_chunk_index": page_chunk_idx,
                    "chunk_index": global_index,
                    "extraction_method": page.extraction_method,
                }
                chunks.append(
                    ChunkItem(
                        chunk_index=global_index,
                        page_number=page.page_number,
                        deterministic_chunk_id=det_id,
                        qdrant_point_id=point_id,
                        content_hash=content_hash,
                        content_text=text,
                        char_count=len(text),
                        token_count=estimate_token_count(text),
                        metadata=chunk_meta,
                    )
                )
                global_index += 1

        return chunks
