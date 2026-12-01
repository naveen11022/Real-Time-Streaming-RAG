from __future__ import annotations

from datetime import datetime, timedelta, timezone

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings, get_settings
from app.core.logging import get_logger
from app.kafka.producer import BaseEventProducer
from app.models.events import OutboxEvent, OutboxStatus

logger = get_logger(__name__)


class OutboxRelayService:
    """Polls transactional outbox_events and publishes reliably to Kafka."""

    def __init__(
        self,
        producer: BaseEventProducer,
        settings: Settings | None = None,
    ) -> None:
        self._producer = producer
        self._settings = settings or get_settings()

    async def dispatch_pending_batch(self, session: AsyncSession) -> int:
        now = datetime.now(timezone.utc)
        stmt = (
            select(OutboxEvent)
            .where(
                OutboxEvent.status == OutboxStatus.PENDING.value,
                or_(
                    OutboxEvent.next_retry_at.is_(None),
                    OutboxEvent.next_retry_at <= now,
                ),
            )
            .order_by(OutboxEvent.created_at.asc())
            .limit(self._settings.outbox_batch_size)
        )
        if session.bind and session.bind.dialect.name == "postgresql":
            stmt = stmt.with_for_update(skip_locked=True)

        events = list((await session.execute(stmt)).scalars().all())
        if not events:
            return 0

        published_count = 0
        for row in events:
            try:
                await self._producer.publish(
                    topic=row.topic,
                    key=row.partition_key,
                    value=row.payload_json,
                )
                row.status = OutboxStatus.PUBLISHED.value
                row.published_at = datetime.now(timezone.utc)
                row.error_message = None
                published_count += 1
            except Exception as exc:
                row.retry_count += 1
                row.error_message = str(exc)[:1000]
                if row.retry_count >= 10:
                    row.status = OutboxStatus.FAILED.value
                else:
                    delay_sec = min(60.0, 2.0 ** min(row.retry_count, 6))
                    row.next_retry_at = datetime.now(timezone.utc) + timedelta(
                        seconds=delay_sec
                    )
                logger.error(
                    "Outbox publish failed; scheduled retry",
                    extra={
                        "extra_fields": {
                            "outbox_id": str(row.id),
                            "event_id": row.event_id,
                            "retry_count": row.retry_count,
                            "error": str(exc),
                        }
                    },
                )

        await session.commit()
        return published_count
