from __future__ import annotations

import uuid
from datetime import datetime, timezone

from app.models.documents import DocumentVersion, VersionStatus
from app.schemas.query import TemporalIntent
from app.temporal.engine import TemporalReasoningEngine, extract_date_from_text
from app.vectorstore.qdrant_store import RetrievedChunk


def test_extract_natural_language_dates():
    ref = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)

    dt1, txt1 = extract_date_from_text("What was the policy on February 10?", ref)
    assert dt1 is not None
    assert (dt1.year, dt1.month, dt1.day) == (2026, 2, 10)
    assert txt1 == "February 10"

    dt2, txt2 = extract_date_from_text("Policy as of 2025-08-15", ref)
    assert dt2 is not None
    assert (dt2.year, dt2.month, dt2.day) == (2025, 8, 15)
    assert txt2 == "2025-08-15"


def test_temporal_intent_detection():
    engine = TemporalReasoningEngine()
    ref = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)

    a_cur = engine.analyze_query("What is the current reimbursement cap?", reference_now=ref)
    assert a_cur.intent == TemporalIntent.CURRENT

    a_hist = engine.analyze_query("What was the policy on February 10?", reference_now=ref)
    assert a_hist.intent == TemporalIntent.AS_OF_VALID
    assert a_hist.target_valid_time is not None
    assert a_hist.target_valid_time.month == 2

    a_sys = engine.analyze_query("What did the system know on 2026-01-20?", reference_now=ref)
    assert a_sys.intent == TemporalIntent.AS_OF_SYSTEM
    assert a_sys.target_system_time is not None

    a_chg = engine.analyze_query("When did this policy change?", reference_now=ref)
    assert a_chg.intent == TemporalIntent.HISTORY

    a_out = engine.analyze_query("Which information is outdated?", reference_now=ref)
    assert a_out.intent == TemporalIntent.OUTDATED

    a_sup = engine.analyze_query(
        "What information superseded the previous version?", reference_now=ref
    )
    assert a_sup.intent == TemporalIntent.SUPERSEDED


def test_bitemporal_version_selection_with_overlaps_and_late_updates():
    doc_id = uuid.uuid4()
    v1 = DocumentVersion(
        id=uuid.uuid4(),
        document_id=doc_id,
        version_number=1,
        file_path="a.pdf",
        file_checksum="c1",
        file_size_bytes=100,
        valid_from=datetime(2026, 1, 1, tzinfo=timezone.utc),
        valid_until=datetime(2026, 6, 1, tzinfo=timezone.utc),
        recorded_at=datetime(2026, 1, 2, tzinfo=timezone.utc),
        status=VersionStatus.SUPERSEDED.value,
    )
    # Late-arriving correction recorded in July for Feb-April overlap
    v2_late = DocumentVersion(
        id=uuid.uuid4(),
        document_id=doc_id,
        version_number=2,
        file_path="b.pdf",
        file_checksum="c2",
        file_size_bytes=100,
        valid_from=datetime(2026, 2, 1, tzinfo=timezone.utc),
        valid_until=datetime(2026, 6, 1, tzinfo=timezone.utc),
        recorded_at=datetime(2026, 7, 1, tzinfo=timezone.utc),
        status=VersionStatus.SUPERSEDED.value,
    )
    v3_current = DocumentVersion(
        id=uuid.uuid4(),
        document_id=doc_id,
        version_number=3,
        file_path="c.pdf",
        file_checksum="c3",
        file_size_bytes=100,
        valid_from=datetime(2026, 6, 1, tzinfo=timezone.utc),
        valid_until=None,
        recorded_at=datetime(2026, 6, 1, tzinfo=timezone.utc),
        status=VersionStatus.ACTIVE.value,
    )
    versions = [v1, v2_late, v3_current]

    # Valid-time at Jan 15 -> v1
    assert (
        TemporalReasoningEngine.select_best_version_at_valid_time(
            versions, datetime(2026, 1, 15, tzinfo=timezone.utc)
        ).version_number
        == 1
    )
    # Valid-time at Mar 15 (overlapping v1 and v2_late) -> v2_late wins
    assert (
        TemporalReasoningEngine.select_best_version_at_valid_time(
            versions, datetime(2026, 3, 15, tzinfo=timezone.utc)
        ).version_number
        == 2
    )
    # Valid-time at Aug 1 -> v3_current (open-ended)
    assert (
        TemporalReasoningEngine.select_best_version_at_valid_time(
            versions, datetime(2026, 8, 1, tzinfo=timezone.utc)
        ).version_number
        == 3
    )
    # System-time at Mar 15 -> system only knew v1! (v2_late was recorded in July)
    assert (
        TemporalReasoningEngine.select_best_version_at_system_time(
            versions, datetime(2026, 3, 15, tzinfo=timezone.utc)
        ).version_number
        == 1
    )


def test_filter_retrieved_chunks_prevents_stale_override():
    engine = TemporalReasoningEngine()
    analysis = engine.analyze_query("What is the current policy?")
    c_old = RetrievedChunk(
        point_id="1",
        score=0.95,
        payload={"document_id": "d1", "version_number": 1, "recorded_at_ts": 100.0},
    )
    c_new = RetrievedChunk(
        point_id="2",
        score=0.88,
        payload={"document_id": "d1", "version_number": 2, "recorded_at_ts": 200.0},
    )
    filtered = engine.filter_retrieved_chunks_for_consistency([c_old, c_new], analysis)
    assert len(filtered) == 1
    assert filtered[0].payload["version_number"] == 2
