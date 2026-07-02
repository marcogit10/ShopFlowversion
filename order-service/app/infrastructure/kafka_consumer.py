import asyncio
import json
import logging
import uuid

from aiokafka import AIOKafkaConsumer
from aiokafka.errors import KafkaError
from sqlalchemy import select, text
from sqlalchemy.exc import SQLAlchemyError
import httpx

from app.core.config import settings
from app.core.database import AsyncSessionLocal
from app.services import saga_orchestrator
from app.models.order import Order
from app.models.outbox import OutboxEvent
from app.infrastructure.kafka_producer import send_event
from app.core.metrics import dlq_events_total, payment_refunds_total

logger = logging.getLogger("order-service.consumer")

PROCESSED_EVENTS_TABLE = "processed_events"

async def run_consumer() -> None:
    consumer = AIOKafkaConsumer(
        settings.TOPIC_CATALOG_EVENTS,
        settings.TOPIC_SAGA_COMMANDS,
        settings.TOPIC_ORDER_EVENTS,
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        group_id=settings.KAFKA_CONSUMER_GROUP,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )

    await consumer.start()
    logger.info(
        "kafka_consumer_started",
        extra={"topics": [
            settings.TOPIC_CATALOG_EVENTS,
            settings.TOPIC_SAGA_COMMANDS,
            settings.TOPIC_ORDER_EVENTS,
        ]},
    )

    try:
        async for msg in consumer:
            retry_count = 0

            while True:
                try:
                    await _handle_message(msg.value)
                    await consumer.commit()
                    break

                except (SQLAlchemyError, KafkaError, httpx.RequestError, OSError) as exc:
                    retry_count += 1

                    logger.error(
                        "consumer_message_error",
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

                        except (KafkaError, httpx.RequestError, OSError):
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
        logger.warning("consumer_missing_event_id", extra={"payload": payload})
        return

    async with AsyncSessionLocal() as db:

        if await _already_processed(db, event_id):
            logger.info("consumer_duplicate_skipped", extra={"event_id": event_id})
            return

        if event_type == "StockReserved":
            await saga_orchestrator.on_stock_reserved(
                db,
                saga_id=uuid.UUID(payload["saga_id"]),
                reservation_id=payload["reservation_id"],
            )

        elif event_type == "ReservationFailed":
            await saga_orchestrator.on_stock_reservation_failed(
                db,
                saga_id=uuid.UUID(payload["saga_id"]),
                reason=payload.get("reason", "unknown"),
            )

        elif event_type == "OrderConfirmed":
            await saga_orchestrator.on_order_confirmed(
                db,
                saga_id=uuid.UUID(payload["saga_id"]),
            )

        elif event_type == "ConfirmOrderCmd":
            await _confirm_order(db, payload)

        elif event_type == "CancelOrderCmd":
            await _cancel_order(db, payload)

        elif event_type == "RefundPaymentCmd":
            await _refund_payment(payload)

        else:
            logger.warning(
                "consumer_unknown_event",
                extra={"event_type": event_type, "event_id": event_id},
            )
            return

        await _mark_processed(db, event_id)
        await db.commit()

async def _confirm_order(db, payload: dict) -> None:
    order_id = uuid.UUID(payload["order_id"])
    result = await db.execute(select(Order).where(Order.id == order_id))
    order = result.scalar_one_or_none()

    if order and order.status == "PENDING":
        order.status = "CONFIRMED"

        db.add(
            OutboxEvent(
                aggregate_type="Order",
                aggregate_id=str(order.id),
                event_type="OrderConfirmed",
                topic=settings.TOPIC_ORDER_EVENTS,
                payload={
                    "saga_id": str(order.saga_id),
                    "order_id": str(order.id),
                },
            )
        )

async def _cancel_order(db, payload: dict) -> None:
    order_id = uuid.UUID(payload["order_id"])
    result = await db.execute(select(Order).where(Order.id == order_id))
    order = result.scalar_one_or_none()

    if order and order.status not in ("CONFIRMED", "CANCELLED"):
        order.status = "CANCELLED"

async def _refund_payment(payload: dict) -> None:
    saga_id = payload.get("saga_id")
    payment_id = payload.get("payment_id")

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(
                f"{settings.PAYMENT_SIMULATOR_URL}/refund",
                json={"payment_id": payment_id},
                headers={"Idempotency-Key": f"refund:{saga_id}"},
            )

            if resp.status_code == 200:
                payment_refunds_total.labels(result="ok").inc()
            else:
                payment_refunds_total.labels(result="failed").inc()

    except httpx.RequestError as exc:
        payment_refunds_total.labels(result="unreachable").inc()
        logger.error(
            "payment_refund_unreachable",
            extra={"saga_id": saga_id, "payment_id": payment_id, "error": str(exc)},
        )

async def _already_processed(db, event_id: str) -> bool:
    result = await db.execute(
        text("SELECT 1 FROM processed_events WHERE event_id = :id"),
        {"id": event_id},
    )
    return result.scalar_one_or_none() is not None

async def _mark_processed(db, event_id: str) -> None:
    await db.execute(
        text(
            "INSERT INTO processed_events (event_id, processed_at) "
            "VALUES (:id, NOW()) ON CONFLICT DO NOTHING"
        ),
        {"id": event_id},
    )