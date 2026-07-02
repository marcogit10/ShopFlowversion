import uuid
import logging
import asyncio
import httpx
from datetime import datetime, timezone, timedelta
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from app.models.saga_state import SagaState
from app.models.saga_context import SagaContext
from app.models.order import Order
from app.models.outbox import OutboxEvent
from app.core.config import settings
from app.core.metrics import sagas_total, saga_compensations_total, saga_duration_seconds

logger = logging.getLogger("order-service.saga")

async def start_saga(db: AsyncSession, order: Order, items: list[dict]) -> SagaState:

    saga = SagaState(
        order_id=order.id,
        current_step="RESERVING_STOCK",
        status="RUNNING",
        context={"items": items, "order_total": str(order.total)},
    )
    db.add(saga)
    await db.flush()

    order.saga_id = saga.id

    _add_outbox(
        db,
        aggregate_type="Saga",
        aggregate_id=str(saga.id),
        event_type="ReserveStockCmd",
        topic=settings.TOPIC_SAGA_COMMANDS,
        payload={
            "saga_id": str(saga.id),
            "order_id": str(order.id),
            "items": items,
        },
    )

    logger.info(
        "saga_started",
        extra={"saga_id": str(saga.id), "order_id": str(order.id)},
    )
    return saga

async def on_stock_reserved(
    db: AsyncSession,
    saga_id: uuid.UUID,
    reservation_id: str,
) -> None:

    saga = await _load_saga(db, saga_id)
    if not _can_advance(saga, expected_step="RESERVING_STOCK"):
        return

    ctx = SagaContext.from_dict(saga.context)
    ctx.reservation_id = reservation_id
    saga.context = ctx.to_dict()
    saga.current_step = "PROCESSING_PAYMENT"
    saga.updated_at = datetime.now(timezone.utc)

    payment_ok, payment_id = await _call_payment(saga)

    if payment_ok:
        ctx = SagaContext.from_dict(saga.context)
        ctx.payment_id = payment_id
        saga.context = ctx.to_dict()
        saga.current_step = "CONFIRMING_ORDER"
        _add_outbox(
            db,
            aggregate_type="Saga",
            aggregate_id=str(saga.id),
            event_type="ConfirmOrderCmd",
            topic=settings.TOPIC_SAGA_COMMANDS,
            payload={
                "saga_id": str(saga.id),
                "order_id": str(saga.order_id),
            },
        )
        logger.info("saga_payment_ok", extra={"saga_id": str(saga.id)})
    else:
        logger.warning("saga_payment_failed", extra={"saga_id": str(saga.id)})
        await _compensate(db, saga, failed_at="PROCESSING_PAYMENT")

    await db.commit()

async def on_stock_reservation_failed(
    db: AsyncSession,
    saga_id: uuid.UUID,
    reason: str,
) -> None:

    saga = await _load_saga(db, saga_id)
    if not _can_advance(saga, expected_step="RESERVING_STOCK"):
        return

    logger.warning(
        "saga_stock_failed",
        extra={"saga_id": str(saga.id), "reason": reason},
    )
    await _compensate(db, saga, failed_at="RESERVING_STOCK")
    await db.commit()

async def on_order_confirmed(db: AsyncSession, saga_id: uuid.UUID) -> None:

    saga = await _load_saga(db, saga_id)
    if not _can_advance(saga, expected_step="CONFIRMING_ORDER"):
        return

    saga.current_step = "COMPLETED"
    saga.status = "COMPLETED"
    completed_at = datetime.now(timezone.utc)
    saga.updated_at = completed_at
    await db.commit()

    sagas_total.labels(status="COMPLETED").inc()

    created_at = saga.created_at
    if created_at.tzinfo is None:
        created_at = created_at.replace(tzinfo=timezone.utc)
    saga_duration_seconds.observe((completed_at - created_at).total_seconds())

    logger.info("saga_completed", extra={"saga_id": str(saga.id)})

async def _compensate(db: AsyncSession, saga: SagaState, failed_at: str) -> None:

    saga.status = "COMPENSATING"
    saga.updated_at = datetime.now(timezone.utc)
    ctx = SagaContext.from_dict(saga.context)

    if failed_at in ("PROCESSING_PAYMENT", "CONFIRMING_ORDER"):

        if ctx.payment_id is not None:
            _add_outbox(
                db,
                aggregate_type="Saga",
                aggregate_id=str(saga.id),
                event_type="RefundPaymentCmd",
                topic=settings.TOPIC_SAGA_COMMANDS,
                payload={
                    "saga_id": str(saga.id),
                    "payment_id": ctx.payment_id,
                },
            )

    if failed_at in ("PROCESSING_PAYMENT", "CONFIRMING_ORDER"):

        if ctx.reservation_id is not None:
            _add_outbox(
                db,
                aggregate_type="Saga",
                aggregate_id=str(saga.id),
                event_type="ReleaseStockCmd",
                topic=settings.TOPIC_SAGA_COMMANDS,
                payload={
                    "saga_id": str(saga.id),
                    "reservation_id": ctx.reservation_id,
                },
            )

    _add_outbox(
        db,
        aggregate_type="Saga",
        aggregate_id=str(saga.id),
        event_type="CancelOrderCmd",
        topic=settings.TOPIC_SAGA_COMMANDS,
        payload={
            "saga_id": str(saga.id),
            "order_id": str(saga.order_id),
            "reason": f"saga_failed_at_{failed_at}",
        },
    )

    saga.current_step = "FAILED"
    saga.status = "FAILED"
    failed_at_time = datetime.now(timezone.utc)
    saga.updated_at = failed_at_time

    sagas_total.labels(status="FAILED").inc()
    saga_compensations_total.labels(failed_at=failed_at).inc()
    created_at = saga.created_at
    if created_at.tzinfo is None:
        created_at = created_at.replace(tzinfo=timezone.utc)
    saga_duration_seconds.observe((failed_at_time - created_at).total_seconds())

    logger.warning(
        "saga_compensation_started",
        extra={"saga_id": str(saga.id), "failed_at": failed_at},
    )

async def _load_saga(db: AsyncSession, saga_id: uuid.UUID) -> SagaState:
    result = await db.execute(
        select(SagaState).where(SagaState.id == saga_id).with_for_update()
    )
    saga = result.scalar_one_or_none()
    if saga is None:
        raise ValueError(f"SagaState {saga_id} non trovata")
    return saga

def _can_advance(saga: SagaState, expected_step: str) -> bool:

    if saga.status != "RUNNING":
        logger.warning(
            "saga_already_terminal",
            extra={"saga_id": str(saga.id), "status": saga.status},
        )
        return False

    if saga.current_step != expected_step:
        logger.warning(
            "saga_unexpected_step",
            extra={
                "saga_id": str(saga.id),
                "expected": expected_step,
                "actual": saga.current_step,
            },
        )
        return False

    return True

async def _call_payment(saga: SagaState) -> tuple[bool, str | None]:

    try:
        ctx = SagaContext.from_dict(saga.context)
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(
                f"{settings.PAYMENT_SIMULATOR_URL}/charge",
                json={
                    "order_id": str(saga.order_id),
                    "amount": ctx.order_total,
                },
                headers={
                    "Idempotency-Key": str(saga.id),
                },
            )
            if resp.status_code == 200:
                data = resp.json()
                return True, data.get("payment_id")
            else:
                logger.warning(
                    "payment_simulator_failed",
                    extra={"status": resp.status_code, "body": resp.text},
                )
                return False, None
    except httpx.RequestError as exc:
        logger.error("payment_simulator_unreachable", extra={"error": str(exc)})
        return False, None

def _add_outbox(
    db: AsyncSession,
    aggregate_type: str,
    aggregate_id: str,
    event_type: str,
    topic: str,
    payload: dict,
) -> None:

    event = OutboxEvent(
        aggregate_type=aggregate_type,
        aggregate_id=aggregate_id,
        event_type=event_type,
        topic=topic,
        payload=payload,
    )
    db.add(event)

async def recover_stuck_sagas(db: AsyncSession, stuck_after_seconds: int) -> int:

    cutoff = datetime.now(timezone.utc) - timedelta(seconds=stuck_after_seconds)

    result = await db.execute(
        select(SagaState)
        .where(SagaState.status == "RUNNING", SagaState.updated_at < cutoff)
        .with_for_update(skip_locked=True)
    )
    stuck_sagas = result.scalars().all()

    recovered = 0
    for saga in stuck_sagas:
        logger.warning(
            "saga_recovered_as_stuck",
            extra={
                "saga_id": str(saga.id),
                "stuck_at_step": saga.current_step,
                "updated_at": saga.updated_at.isoformat(),
            },
        )
        await _compensate(db, saga, failed_at=saga.current_step)
        recovered += 1

    if recovered:
        await db.commit()

    return recovered

async def run_saga_recovery_worker() -> None:

    from app.core.database import AsyncSessionLocal

    logger.info(
        "saga_recovery_worker_started",
        extra={
            "interval": settings.SAGA_RECOVERY_INTERVAL_SECONDS,
            "stuck_after": settings.SAGA_RECOVERY_STUCK_AFTER_SECONDS,
        },
    )

    while True:
        try:
            async with AsyncSessionLocal() as db:
                recovered = await recover_stuck_sagas(db, settings.SAGA_RECOVERY_STUCK_AFTER_SECONDS)
                if recovered:
                    logger.info("saga_recovery_completed", extra={"recovered_count": recovered})
        except Exception as exc:
            logger.error("saga_recovery_worker_error", extra={"error": str(exc)}, exc_info=True)

        await asyncio.sleep(settings.SAGA_RECOVERY_INTERVAL_SECONDS)
