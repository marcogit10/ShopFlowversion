import asyncio
import json
import logging

from aiokafka import AIOKafkaConsumer
from aiokafka.errors import KafkaError
from sqlalchemy.exc import SQLAlchemyError

from app.core.config import settings
from app.core.database import AsyncSessionLocal
from app.services.reservation_service import reserve_stock, release_stock
from app.infrastructure.kafka_producer import send_event
from app.core.metrics import dlq_events_total

logger = logging.getLogger("catalog-service.consumer")


async def run_consumer() -> None:
    consumer = AIOKafkaConsumer(
        settings.TOPIC_SAGA_COMMANDS,
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        group_id=settings.KAFKA_CONSUMER_GROUP,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )

    await consumer.start()
    logger.info(
        "kafka_consumer_started",
        extra={"topics": [settings.TOPIC_SAGA_COMMANDS]},
    )

    try:
        async for msg in consumer:
            retry_count = 0

            while True:
                try:
                    await _handle_message(msg.value)
                    await consumer.commit()
                    break

                except (SQLAlchemyError, asyncio.TimeoutError) as exc:
                    retry_count += 1

                    logger.error(
                        "consumer_error",
                        extra={
                            "topic": msg.topic,
                            "offset": msg.offset,
                            "error": str(exc),
                            "retry_count": retry_count,
                        },
                        exc_info=True,
                    )

                    if retry_count >= settings.CONSUMER_MAX_RETRIES:
                        logger.error(
                            "consumer_message_sent_to_dlq",
                            extra={"topic": msg.topic, "offset": msg.offset},
                        )

                        try:
                            await send_event(
                                topic=settings.TOPIC_DLQ,
                                event_type="DeadLetter",
                                payload={
                                    "original_topic": msg.topic,
                                    "original_offset": msg.offset,
                                    "original_payload": msg.value,
                                    "error": str(exc),
                                },
                            )

                        except KafkaError:
                            logger.error("dlq_publish_failed", exc_info=True)

                        dlq_events_total.labels(topic=msg.topic).inc()
                        await consumer.commit()
                        break

                    await asyncio.sleep(settings.CONSUMER_RETRY_DELAY_SECONDS)

    finally:
        await consumer.stop()


async def _handle_message(payload: dict) -> None:
    event_type = payload.get("event_type")
    event_id = payload.get("event_id")

    if not event_id:
        return

    async with AsyncSessionLocal() as db:
        if await _already_processed(db, event_id):
            logger.info(
                "consumer_duplicate_skipped",
                extra={"event_id": event_id},
            )
            return

        if event_type == "ReserveStockCmd":
            await reserve_stock(
                db,
                saga_id=payload["saga_id"],
                order_id=payload["order_id"],
                items=payload["items"],
                idempotency_key=event_id,
            )

        elif event_type == "ReleaseStockCmd":
            await release_stock(
                db,
                saga_id=payload["saga_id"],
                reservation_id=payload["reservation_id"],
            )

        else:
            logger.debug(
                "consumer_event_not_for_this_service",
                extra={"event_type": event_type},
            )
            return

        await _mark_processed(db, event_id)
        await db.commit()


async def _already_processed(db, event_id: str) -> bool:
    from sqlalchemy import text

    result = await db.execute(
        text("SELECT 1 FROM processed_events WHERE event_id = :id"),
        {"id": event_id},
    )
    return result.scalar_one_or_none() is not None


async def _mark_processed(db, event_id: str) -> None:
    from sqlalchemy import text
    from datetime import datetime, timezone

    await db.execute(
        text(
            """
            INSERT INTO processed_events (event_id, processed_at)
            VALUES (:id, :ts)
            ON CONFLICT DO NOTHING
            """
        ),
        {"id": event_id, "ts": datetime.now(timezone.utc)},
    )