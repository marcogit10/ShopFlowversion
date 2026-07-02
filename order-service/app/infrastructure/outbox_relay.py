import asyncio
import logging
from datetime import datetime, timezone
from sqlalchemy import select, update
from app.core.database import AsyncSessionLocal
from app.models.outbox import OutboxEvent
from app.infrastructure.kafka_producer import send_event
from app.core.config import settings
from app.core.metrics import outbox_pending_total, outbox_published_total

logger = logging.getLogger("order-service.outbox-relay")

async def run_outbox_relay() -> None:

    logger.info("outbox_relay_started", extra={"interval": settings.OUTBOX_POLL_INTERVAL_SECONDS})

    while True:
        try:
            await _process_batch()
        except Exception as exc:

            logger.error("outbox_relay_error", extra={"error": str(exc)}, exc_info=True)

        await asyncio.sleep(settings.OUTBOX_POLL_INTERVAL_SECONDS)


async def _process_batch() -> None:
    async with AsyncSessionLocal() as db:

        from sqlalchemy import func
        pending_count = await db.scalar(
            select(func.count()).select_from(OutboxEvent).where(OutboxEvent.status == "pending")
        )
        outbox_pending_total.set(pending_count or 0)

        result = await db.execute(
            select(OutboxEvent)
            .where(OutboxEvent.status == "pending")
            .order_by(OutboxEvent.created_at)
            .limit(settings.OUTBOX_BATCH_SIZE)
            .with_for_update(skip_locked=True)
        )
        events = result.scalars().all()

        if not events:
            return

        sent_ids = []
        for event in events:
            try:
                await send_event(
                    topic=event.topic,
                    event_type=event.event_type,
                    payload={
                        "event_id": str(event.id),   # idempotency key for consumers
                        "aggregate_type": event.aggregate_type,
                        "aggregate_id": event.aggregate_id,
                        **event.payload,
                    },
                    key=event.aggregate_id,          # partition key to preserve aggregate ordering
                )
                sent_ids.append(event.id)
            except Exception as exc:
                logger.warning(
                    "outbox_event_send_failed",
                    extra={"event_id": str(event.id), "error": str(exc)},
                )

        if sent_ids:
            await db.execute(
                update(OutboxEvent)
                .where(OutboxEvent.id.in_(sent_ids))
                .values(status="sent", sent_at=datetime.now(timezone.utc))
            )
            await db.commit()
            outbox_published_total.inc(len(sent_ids))
            logger.info("outbox_batch_sent", extra={"count": len(sent_ids)})
