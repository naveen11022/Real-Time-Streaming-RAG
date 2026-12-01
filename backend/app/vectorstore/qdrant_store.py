from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from qdrant_client import QdrantClient
from qdrant_client.http import models as qmodels

from app.core.config import Settings, get_settings
from app.core.logging import get_logger

logger = get_logger(__name__)

OPEN_ENDED_VALID_UNTIL_TS = 9999999999.0


def dt_to_ts(dt: datetime | None, default_open_ended: bool = False) -> float:
    if dt is None:
        return OPEN_ENDED_VALID_UNTIL_TS if default_open_ended else 0.0
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


@dataclass(slots=True)
class VectorChunkRecord:
    point_id: uuid.UUID
    vector: list[float]
    payload: dict[str, Any]


@dataclass(slots=True)
class RetrievedChunk:
    point_id: str
    score: float
    payload: dict[str, Any]


class QdrantVectorStore:
    """Qdrant vector database wrapper with versioned metadata and bitemporal filtering."""

    def __init__(
        self,
        client: QdrantClient | None = None,
        collection_name: str | None = None,
        dimension: int = 384,
        settings: Settings | None = None,
    ) -> None:
        cfg = settings or get_settings()
        self.collection_name = collection_name or cfg.qdrant_collection_name
        self.dimension = dimension
        self.is_memory = False
        if client is not None:
            self.client = client
        else:
            self.client = QdrantClient(
                url=cfg.qdrant_url,
                api_key=cfg.qdrant_api_key or None,
                timeout=cfg.qdrant_timeout_seconds,
            )

    def ensure_collection(self) -> None:
        collections = self.client.get_collections().collections
        existing_names = {c.name for c in collections}
        if self.collection_name not in existing_names:
            self.client.create_collection(
                collection_name=self.collection_name,
                vectors_config=qmodels.VectorParams(
                    size=self.dimension,
                    distance=qmodels.Distance.COSINE,
                ),
            )
            for field_name, field_type in (
                ("document_id", qmodels.PayloadSchemaType.KEYWORD),
                ("external_id", qmodels.PayloadSchemaType.KEYWORD),
                ("version_id", qmodels.PayloadSchemaType.KEYWORD),
                ("version_number", qmodels.PayloadSchemaType.INTEGER),
                ("version_status", qmodels.PayloadSchemaType.KEYWORD),
                ("is_active", qmodels.PayloadSchemaType.BOOL),
                ("is_deleted", qmodels.PayloadSchemaType.BOOL),
                ("valid_from_ts", qmodels.PayloadSchemaType.FLOAT),
                ("valid_until_ts", qmodels.PayloadSchemaType.FLOAT),
                ("recorded_at_ts", qmodels.PayloadSchemaType.FLOAT),
            ):
                try:
                    self.client.create_payload_index(
                        collection_name=self.collection_name,
                        field_name=field_name,
                        field_schema=field_type,
                    )
                except Exception:
                    # In-memory Qdrant may ignore payload index creation
                    pass

    def upsert_chunks(self, records: list[VectorChunkRecord]) -> None:
        if not records:
            return
        self.ensure_collection()
        points = [
            qmodels.PointStruct(
                id=str(rec.point_id),
                vector=rec.vector,
                payload=rec.payload,
            )
            for rec in records
        ]
        # Batch upserts in slices of 100
        for i in range(0, len(points), 100):
            self.client.upsert(
                collection_name=self.collection_name,
                points=points[i : i + 100],
                wait=True,
            )

    def fetch_vectors_by_point_ids(
        self, point_ids: list[uuid.UUID]
    ) -> dict[uuid.UUID, list[float]]:
        if not point_ids:
            return {}
        self.ensure_collection()
        str_ids = [str(pid) for pid in point_ids]
        points = self.client.retrieve(
            collection_name=self.collection_name,
            ids=str_ids,
            with_vectors=True,
            with_payload=False,
        )
        result: dict[uuid.UUID, list[float]] = {}
        for pt in points:
            if pt.vector is not None:
                vec = pt.vector if isinstance(pt.vector, list) else list(pt.vector)
                result[uuid.UUID(str(pt.id))] = [float(v) for v in vec]
        return result

    def set_payload_for_version(
        self, version_id: uuid.UUID, payload_updates: dict[str, Any]
    ) -> None:
        self.ensure_collection()
        self.client.set_payload(
            collection_name=self.collection_name,
            payload=payload_updates,
            points=qmodels.FilterSelector(
                filter=qmodels.Filter(
                    must=[
                        qmodels.FieldCondition(
                            key="version_id",
                            match=qmodels.MatchValue(value=str(version_id)),
                        )
                    ]
                )
            ),
            wait=True,
        )

    def set_payload_for_document(
        self, document_id: uuid.UUID, payload_updates: dict[str, Any]
    ) -> None:
        self.ensure_collection()
        self.client.set_payload(
            collection_name=self.collection_name,
            payload=payload_updates,
            points=qmodels.FilterSelector(
                filter=qmodels.Filter(
                    must=[
                        qmodels.FieldCondition(
                            key="document_id",
                            match=qmodels.MatchValue(value=str(document_id)),
                        )
                    ]
                )
            ),
            wait=True,
        )

    def search(
        self,
        query_vector: list[float],
        qdrant_filter: qmodels.Filter | None = None,
        top_k: int = 6,
        score_threshold: float = 0.0,
    ) -> list[RetrievedChunk]:
        self.ensure_collection()
        response = self.client.query_points(
            collection_name=self.collection_name,
            query=query_vector,
            query_filter=qdrant_filter,
            limit=top_k,
            score_threshold=score_threshold if score_threshold > 0 else None,
            with_payload=True,
        )
        return [
            RetrievedChunk(
                point_id=str(pt.id),
                score=float(pt.score),
                payload=dict(pt.payload or {}),
            )
            for pt in response.points
        ]

    def count_points(self, only_active: bool = False) -> int:
        try:
            self.ensure_collection()
            flt = None
            if only_active:
                flt = qmodels.Filter(
                    must=[
                        qmodels.FieldCondition(
                            key="is_active", match=qmodels.MatchValue(value=True)
                        ),
                        qmodels.FieldCondition(
                            key="is_deleted", match=qmodels.MatchValue(value=False)
                        ),
                    ]
                )
            res = self.client.count(
                collection_name=self.collection_name, count_filter=flt, exact=True
            )
            return int(res.count)
        except Exception:
            return 0

    def health_check(self) -> bool:
        try:
            self.client.get_collections()
            return True
        except Exception:
            return False
