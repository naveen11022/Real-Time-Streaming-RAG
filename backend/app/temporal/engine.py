from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from typing import Iterable

from qdrant_client.http import models as qmodels

from app.models.documents import DocumentVersion, VersionStatus
from app.schemas.query import TemporalAnalysis, TemporalIntent
from app.vectorstore.qdrant_store import dt_to_ts

MONTH_MAP = {
    "january": 1,
    "jan": 1,
    "february": 2,
    "feb": 2,
    "march": 3,
    "mar": 3,
    "april": 4,
    "apr": 4,
    "may": 5,
    "june": 6,
    "jun": 6,
    "july": 7,
    "jul": 7,
    "august": 8,
    "aug": 8,
    "september": 9,
    "sep": 9,
    "sept": 9,
    "october": 10,
    "oct": 10,
    "november": 11,
    "nov": 11,
    "december": 12,
    "dec": 12,
}

ISO_DATE_RE = re.compile(r"\b(\d{4}-\d{2}-\d{2})(?:[T ](\d{2}:\d{2}(?::\d{2})?))?(Z)?\b")
MONTH_DAY_YEAR_RE = re.compile(
    r"\b("
    + "|".join(MONTH_MAP.keys())
    + r")\.?\s+(\d{1,2})(?:st|nd|rd|th)?(?:,?\s+(\d{4}))?\b",
    re.IGNORECASE,
)
DAY_MONTH_YEAR_RE = re.compile(
    r"\b(\d{1,2})(?:st|nd|rd|th)?\s+("
    + "|".join(MONTH_MAP.keys())
    + r")\.?(?:,?\s+(\d{4}))?\b",
    re.IGNORECASE,
)


def ensure_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def extract_date_from_text(
    query: str, reference_now: datetime | None = None
) -> tuple[datetime | None, str | None]:
    """Extract a timezone-aware UTC datetime from natural language date phrases."""
    now = ensure_utc(reference_now) or datetime.now(timezone.utc)
    lowered = query.lower()

    if "yesterday" in lowered:
        dt = (now - timedelta(days=1)).replace(hour=23, minute=59, second=59, microsecond=0)
        return dt, "yesterday"

    if "last week" in lowered:
        dt = (now - timedelta(days=7)).replace(hour=23, minute=59, second=59, microsecond=0)
        return dt, "last week"

    m_iso = ISO_DATE_RE.search(query)
    if m_iso:
        date_part = m_iso.group(1)
        time_part = m_iso.group(2)
        if time_part:
            if len(time_part) == 5:
                time_part += ":00"
            dt = datetime.fromisoformat(f"{date_part}T{time_part}").replace(
                tzinfo=timezone.utc
            )
        else:
            # Point-in-time queries for a calendar date inspect end-of-day inclusive
            dt = datetime.fromisoformat(f"{date_part}T23:59:59").replace(
                tzinfo=timezone.utc
            )
        return dt, m_iso.group(0)

    m_mdy = MONTH_DAY_YEAR_RE.search(query)
    if m_mdy:
        month = MONTH_MAP[m_mdy.group(1).lower()]
        day = int(m_mdy.group(2))
        year = int(m_mdy.group(3)) if m_mdy.group(3) else now.year
        try:
            dt = datetime(year, month, day, 23, 59, 59, tzinfo=timezone.utc)
            return dt, m_mdy.group(0)
        except ValueError:
            pass

    m_dmy = DAY_MONTH_YEAR_RE.search(query)
    if m_dmy:
        day = int(m_dmy.group(1))
        month = MONTH_MAP[m_dmy.group(2).lower()]
        year = int(m_dmy.group(3)) if m_dmy.group(3) else now.year
        try:
            dt = datetime(year, month, day, 23, 59, 59, tzinfo=timezone.utc)
            return dt, m_dmy.group(0)
        except ValueError:
            pass

    return None, None


class TemporalReasoningEngine:
    """Bitemporal intent detector, Qdrant filter builder, and version resolver."""

    def analyze_query(
        self,
        query: str,
        as_of_valid: datetime | None = None,
        as_of_system: datetime | None = None,
        temporal_mode: str = "auto",
        reference_now: datetime | None = None,
    ) -> TemporalAnalysis:
        now = ensure_utc(reference_now) or datetime.now(timezone.utc)
        valid_dt = ensure_utc(as_of_valid)
        system_dt = ensure_utc(as_of_system)
        mode = (temporal_mode or "auto").lower()
        lowered = query.lower()

        # Explicit overrides take priority
        if system_dt is not None or mode == "system_knowledge":
            target = system_dt or now
            return TemporalAnalysis(
                intent=TemporalIntent.AS_OF_SYSTEM,
                target_system_time=target,
                target_valid_time=valid_dt,
                explanation=f"Querying system transaction-time knowledge recorded by {target.isoformat()}.",
            )

        if valid_dt is not None or mode == "historical":
            target = valid_dt or now
            return TemporalAnalysis(
                intent=TemporalIntent.AS_OF_VALID,
                target_valid_time=target,
                explanation=f"Querying historical valid-time knowledge effective at {target.isoformat()}.",
            )

        if mode == "history":
            return TemporalAnalysis(
                intent=TemporalIntent.HISTORY,
                explanation="Querying cross-version timeline and policy changes.",
            )

        if mode == "current":
            return TemporalAnalysis(
                intent=TemporalIntent.CURRENT,
                target_valid_time=now,
                explanation=f"Querying currently active valid knowledge as of {now.isoformat()}.",
            )

        # Automatic intent detection from natural language
        extracted_dt, date_text = extract_date_from_text(query, reference_now=now)

        if any(
            kw in lowered
            for kw in (
                "did the system know",
                "system know",
                "recorded on",
                "recorded by",
                "ingested on",
                "known on",
                "transaction time",
            )
        ):
            target = extracted_dt or now
            return TemporalAnalysis(
                intent=TemporalIntent.AS_OF_SYSTEM,
                target_system_time=target,
                extracted_date_text=date_text,
                explanation=f"Detected transaction-time query for what the system had recorded by {target.isoformat()}.",
            )

        if any(
            kw in lowered
            for kw in (
                "superseded",
                "replaced the previous",
                "replaced previous",
                "what replaced",
            )
        ):
            return TemporalAnalysis(
                intent=TemporalIntent.SUPERSEDED,
                explanation="Detected supersession query comparing prior and replacing versions.",
            )

        if any(
            kw in lowered
            for kw in (
                "outdated",
                "expired",
                "deprecated",
                "no longer valid",
                "obsolete",
            )
        ):
            return TemporalAnalysis(
                intent=TemporalIntent.OUTDATED,
                target_valid_time=now,
                explanation="Detected query inspecting outdated or superseded versions.",
            )

        if any(
            kw in lowered
            for kw in (
                "when did",
                "change",
                "changed",
                "history",
                "timeline",
                "evolution",
                "previous version",
                "older version",
                "diff",
            )
        ) and extracted_dt is None:
            return TemporalAnalysis(
                intent=TemporalIntent.HISTORY,
                explanation="Detected temporal change/history query across document versions.",
            )

        if extracted_dt is not None or any(
            kw in lowered
            for kw in ("what was", "was the", "as of", "previously", "back in", "on ")
        ):
            if extracted_dt is not None:
                return TemporalAnalysis(
                    intent=TemporalIntent.AS_OF_VALID,
                    target_valid_time=extracted_dt,
                    extracted_date_text=date_text,
                    explanation=f"Detected historical valid-time query for {extracted_dt.isoformat()}.",
                )

        return TemporalAnalysis(
            intent=TemporalIntent.CURRENT,
            target_valid_time=now,
            explanation=f"Defaulting to current valid knowledge as of {now.isoformat()}.",
        )

    def build_qdrant_filter(
        self,
        analysis: TemporalAnalysis,
        document_id: str | None = None,
        external_id: str | None = None,
    ) -> qmodels.Filter:
        must: list[qmodels.Condition] = [
            qmodels.FieldCondition(
                key="is_deleted", match=qmodels.MatchValue(value=False)
            )
        ]
        if document_id:
            must.append(
                qmodels.FieldCondition(
                    key="document_id", match=qmodels.MatchValue(value=document_id)
                )
            )
        if external_id:
            must.append(
                qmodels.FieldCondition(
                    key="external_id", match=qmodels.MatchValue(value=external_id)
                )
            )

        if analysis.intent == TemporalIntent.CURRENT:
            now_ts = dt_to_ts(analysis.target_valid_time or datetime.now(timezone.utc))
            must.extend(
                [
                    qmodels.FieldCondition(
                        key="is_active", match=qmodels.MatchValue(value=True)
                    ),
                    qmodels.FieldCondition(
                        key="version_status",
                        match=qmodels.MatchValue(value=VersionStatus.ACTIVE.value),
                    ),
                    qmodels.FieldCondition(
                        key="valid_from_ts", range=qmodels.Range(lte=now_ts)
                    ),
                    qmodels.FieldCondition(
                        key="valid_until_ts", range=qmodels.Range(gt=now_ts)
                    ),
                ]
            )
        elif analysis.intent == TemporalIntent.AS_OF_VALID:
            target_ts = dt_to_ts(
                analysis.target_valid_time or datetime.now(timezone.utc)
            )
            must.extend(
                [
                    qmodels.FieldCondition(
                        key="version_status",
                        match=qmodels.MatchAny(
                            any=[
                                VersionStatus.ACTIVE.value,
                                VersionStatus.SUPERSEDED.value,
                            ]
                        ),
                    ),
                    qmodels.FieldCondition(
                        key="valid_from_ts", range=qmodels.Range(lte=target_ts)
                    ),
                    qmodels.FieldCondition(
                        key="valid_until_ts", range=qmodels.Range(gt=target_ts)
                    ),
                ]
            )
        elif analysis.intent == TemporalIntent.AS_OF_SYSTEM:
            sys_ts = dt_to_ts(
                analysis.target_system_time or datetime.now(timezone.utc)
            )
            must.extend(
                [
                    qmodels.FieldCondition(
                        key="version_status",
                        match=qmodels.MatchAny(
                            any=[
                                VersionStatus.ACTIVE.value,
                                VersionStatus.SUPERSEDED.value,
                            ]
                        ),
                    ),
                    qmodels.FieldCondition(
                        key="recorded_at_ts", range=qmodels.Range(lte=sys_ts)
                    ),
                ]
            )
        elif analysis.intent == TemporalIntent.OUTDATED:
            must.append(
                qmodels.FieldCondition(
                    key="version_status",
                    match=qmodels.MatchValue(value=VersionStatus.SUPERSEDED.value),
                )
            )
        else:
            # HISTORY or SUPERSEDED: inspect all committed versions (ACTIVE + SUPERSEDED)
            must.append(
                qmodels.FieldCondition(
                    key="version_status",
                    match=qmodels.MatchAny(
                        any=[
                            VersionStatus.ACTIVE.value,
                            VersionStatus.SUPERSEDED.value,
                        ]
                    ),
                )
            )

        return qmodels.Filter(must=must)

    @staticmethod
    def select_best_version_at_valid_time(
        versions: Iterable[DocumentVersion],
        at_time: datetime,
    ) -> DocumentVersion | None:
        """Select the winning version valid at `at_time`, handling overlaps & late updates."""
        target = ensure_utc(at_time) or datetime.now(timezone.utc)
        eligible = []
        for v in versions:
            if v.status not in (
                VersionStatus.ACTIVE.value,
                VersionStatus.SUPERSEDED.value,
            ):
                continue
            vf = ensure_utc(v.valid_from)
            vu = ensure_utc(v.valid_until)
            if vf is not None and vf <= target and (vu is None or vu > target):
                eligible.append(v)

        if not eligible:
            return None

        # Prefer highest version_number, then latest valid_from, then latest recorded_at
        eligible.sort(
            key=lambda v: (
                v.version_number,
                ensure_utc(v.valid_from) or datetime.min.replace(tzinfo=timezone.utc),
                ensure_utc(v.recorded_at) or datetime.min.replace(tzinfo=timezone.utc),
            ),
            reverse=True,
        )
        return eligible[0]

    @staticmethod
    def select_best_version_at_system_time(
        versions: Iterable[DocumentVersion],
        recorded_by: datetime,
    ) -> DocumentVersion | None:
        """Select what the system knew as of transaction time `recorded_by`."""
        target = ensure_utc(recorded_by) or datetime.now(timezone.utc)
        eligible = [
            v
            for v in versions
            if v.status in (VersionStatus.ACTIVE.value, VersionStatus.SUPERSEDED.value)
            and (ensure_utc(v.recorded_at) or datetime.max.replace(tzinfo=timezone.utc))
            <= target
        ]
        if not eligible:
            return None
        eligible.sort(
            key=lambda v: (
                ensure_utc(v.recorded_at) or datetime.min.replace(tzinfo=timezone.utc),
                v.version_number,
            ),
            reverse=True,
        )
        return eligible[0]

    @staticmethod
    def filter_retrieved_chunks_for_consistency(
        chunks: list,
        analysis: TemporalAnalysis,
    ) -> list:
        """Prevent outdated/older overlapping versions from overriding newer ones per document."""
        if not chunks:
            return chunks

        if analysis.intent in (
            TemporalIntent.HISTORY,
            TemporalIntent.SUPERSEDED,
            TemporalIntent.OUTDATED,
        ):
            # Keep multi-version evidence sorted by score, then version desc
            return chunks

        # For CURRENT, AS_OF_VALID, AS_OF_SYSTEM: per document, keep only chunks from the
        # highest-precedence eligible version so stale versions never leak alongside newer ones.
        best_version_by_doc: dict[str, tuple[int, float]] = {}
        for ch in chunks:
            doc_key = str(ch.payload.get("document_id", ""))
            ver_num = int(ch.payload.get("version_number", 0))
            rec_ts = float(ch.payload.get("recorded_at_ts", 0.0))
            if analysis.intent == TemporalIntent.AS_OF_SYSTEM:
                candidate = (int(rec_ts * 1000), ver_num)
            else:
                candidate = (ver_num, rec_ts)
            if doc_key not in best_version_by_doc or candidate > best_version_by_doc[doc_key]:
                best_version_by_doc[doc_key] = candidate

        filtered = []
        for ch in chunks:
            doc_key = str(ch.payload.get("document_id", ""))
            ver_num = int(ch.payload.get("version_number", 0))
            rec_ts = float(ch.payload.get("recorded_at_ts", 0.0))
            candidate = (
                (int(rec_ts * 1000), ver_num)
                if analysis.intent == TemporalIntent.AS_OF_SYSTEM
                else (ver_num, rec_ts)
            )
            if candidate == best_version_by_doc.get(doc_key):
                filtered.append(ch)
        return filtered
