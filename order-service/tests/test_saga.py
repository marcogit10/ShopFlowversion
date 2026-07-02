import uuid
import pytest
from datetime import datetime, timezone, timedelta
from sqlalchemy import select

from app.models.order import Order
from app.models.saga_state import SagaState
from app.models.outbox import OutboxEvent
from app.models.saga_context import SagaContext
from app.services.saga_orchestrator import (
    start_saga,
    on_stock_reserved,
    on_stock_reservation_failed,
    on_order_confirmed,
    recover_stuck_sagas,
)

def _make_order() -> Order:
    return Order(
        user_id=uuid.uuid4(),
        total=99.99,
        status="PENDING",
        idempotency_key=uuid.uuid4(),
    )

def _make_items() -> list[dict]:
    return [{"product_id": str(uuid.uuid4()), "quantity": 2}]

async def _get_saga(db, saga_id: uuid.UUID) -> SagaState | None:
    result = await db.execute(select(SagaState).where(SagaState.id == saga_id))
    return result.scalar_one_or_none()

async def _get_outbox_events(db) -> list[OutboxEvent]:
    result = await db.execute(select(OutboxEvent).order_by(OutboxEvent.created_at))
    return result.scalars().all()

async def _setup_saga(db) -> tuple[Order, SagaState]:
    order = _make_order()
    db.add(order)
    await db.flush()
    saga = await start_saga(db, order, _make_items())
    await db.flush()
    return order, saga

@pytest.mark.asyncio
async def test_start_saga_creates_state_and_outbox(db):
    order = _make_order()
    db.add(order)
    await db.flush()

    items = _make_items()
    saga = await start_saga(db, order, items)
    await db.flush()

    assert saga.current_step == "RESERVING_STOCK"
    assert saga.status == "RUNNING"
    assert saga.order_id == order.id
    assert order.saga_id == saga.id

    ctx = SagaContext.from_dict(saga.context)
    assert ctx.items == items
    assert ctx.order_total == str(order.total)

    events = await _get_outbox_events(db)
    assert len(events) == 1
    assert events[0].event_type == "ReserveStockCmd"
    assert events[0].payload["saga_id"] == str(saga.id)
    assert events[0].payload["items"] == items

@pytest.mark.asyncio
async def test_saga_context_is_typed(db):

    order, saga = await _setup_saga(db)
    reservation_id = str(uuid.uuid4())

    await on_stock_reserved(db, saga_id=saga.id, reservation_id=reservation_id)

    updated = await _get_saga(db, saga.id)
    ctx = SagaContext.from_dict(updated.context)

    assert ctx.reservation_id == reservation_id
    assert ctx.payment_id == "payment-id-test-123"
    assert ctx.items is not None and len(ctx.items) > 0
    assert ctx.order_total is not None

@pytest.mark.asyncio
async def test_saga_happy_path(db):

    order, saga = await _setup_saga(db)
    reservation_id = str(uuid.uuid4())

    await on_stock_reserved(db, saga_id=saga.id, reservation_id=reservation_id)

    mid = await _get_saga(db, saga.id)
    assert mid.current_step == "CONFIRMING_ORDER"

    events = await _get_outbox_events(db)
    event_types = [e.event_type for e in events]
    assert "ReserveStockCmd" in event_types
    assert "ConfirmOrderCmd" in event_types

    await on_order_confirmed(db, saga_id=saga.id)

    final = await _get_saga(db, saga.id)
    assert final.status == "COMPLETED"
    assert final.current_step == "COMPLETED"

@pytest.mark.asyncio
async def test_saga_happy_path_updates_prometheus_metrics(db, mock_prometheus):

    order, saga = await _setup_saga(db)
    await on_stock_reserved(db, saga_id=saga.id, reservation_id=str(uuid.uuid4()))
    await on_order_confirmed(db, saga_id=saga.id)

    mock_prometheus["sagas_total"].labels.assert_called_with(status="COMPLETED")
    mock_prometheus["sagas_total"].labels().inc.assert_called_once()

    mock_prometheus["saga_duration_seconds"].observe.assert_called_once()
    observed_value = mock_prometheus["saga_duration_seconds"].observe.call_args[0][0]
    assert isinstance(observed_value, float)
    assert observed_value >= 0

@pytest.mark.asyncio
async def test_saga_stock_failure_triggers_cancel_only(db, mock_payment_success):

    order, saga = await _setup_saga(db)

    await on_stock_reservation_failed(db, saga_id=saga.id, reason="insufficient_stock")

    updated = await _get_saga(db, saga.id)
    assert updated.status == "FAILED"
    assert updated.current_step == "FAILED"

    mock_payment_success.assert_not_called()

    events = await _get_outbox_events(db)
    event_types = [e.event_type for e in events]

    assert "CancelOrderCmd" in event_types
    assert "ReleaseStockCmd" not in event_types
    assert "RefundPaymentCmd" not in event_types


@pytest.mark.asyncio
async def test_saga_stock_failure_updates_prometheus_metrics(db, mock_prometheus):

    order, saga = await _setup_saga(db)
    await on_stock_reservation_failed(db, saga_id=saga.id, reason="insufficient_stock")

    mock_prometheus["sagas_total"].labels.assert_called_with(status="FAILED")
    mock_prometheus["saga_compensations_total"].labels.assert_called_with(
        failed_at="RESERVING_STOCK"
    )

@pytest.mark.asyncio
async def test_saga_payment_failure_triggers_full_compensation(db):

    order, saga = await _setup_saga(db)
    reservation_id = str(uuid.uuid4())

    await on_stock_reserved(db, saga_id=saga.id, reservation_id=reservation_id)

    updated = await _get_saga(db, saga.id)
    assert updated.status == "FAILED"
    assert updated.current_step == "FAILED"

    events = await _get_outbox_events(db)
    event_types = [e.event_type for e in events]

    assert "ReleaseStockCmd" in event_types
    assert "CancelOrderCmd" in event_types
    assert "RefundPaymentCmd" not in event_types

    release = next(e for e in events if e.event_type == "ReleaseStockCmd")
    assert release.payload["reservation_id"] == reservation_id

@pytest.mark.asyncio
async def test_saga_payment_failure_updates_prometheus_metrics(db, mock_prometheus):

    order, saga = await _setup_saga(db)
    await on_stock_reserved(db, saga_id=saga.id, reservation_id=str(uuid.uuid4()))

    mock_prometheus["saga_compensations_total"].labels.assert_called_with(
        failed_at="PROCESSING_PAYMENT"
    )

@pytest.mark.asyncio
async def test_saga_idempotency_duplicate_stock_reserved(db, mock_payment_success):

    order, saga = await _setup_saga(db)
    reservation_id = str(uuid.uuid4())

    await on_stock_reserved(db, saga_id=saga.id, reservation_id=reservation_id)
    events_count_after_first = len(await _get_outbox_events(db))
    calls_after_first = mock_payment_success.call_count

    await on_stock_reserved(db, saga_id=saga.id, reservation_id=reservation_id)
    events_count_after_second = len(await _get_outbox_events(db))
    calls_after_second = mock_payment_success.call_count

    assert events_count_after_second == events_count_after_first
    assert calls_after_second == calls_after_first

@pytest.mark.asyncio
async def test_saga_idempotency_completed_saga_ignores_events(db):

    order, saga = await _setup_saga(db)
    await on_stock_reserved(db, saga_id=saga.id, reservation_id=str(uuid.uuid4()))
    await on_order_confirmed(db, saga_id=saga.id)

    final = await _get_saga(db, saga.id)
    assert final.status == "COMPLETED"

    await on_order_confirmed(db, saga_id=saga.id)

    still_final = await _get_saga(db, saga.id)
    assert still_final.status == "COMPLETED"

@pytest.mark.asyncio
async def test_recover_stuck_sagas_compensates_running_saga(db):

    order, saga = await _setup_saga(db)

    saga.updated_at = datetime.now(timezone.utc) - timedelta(seconds=600)
    await db.flush()

    recovered = await recover_stuck_sagas(db, stuck_after_seconds=300)

    assert recovered == 1

    updated = await _get_saga(db, saga.id)
    assert updated.status == "FAILED"
    assert updated.current_step == "FAILED"

    events = await _get_outbox_events(db)
    event_types = [e.event_type for e in events]
    assert "CancelOrderCmd" in event_types

@pytest.mark.asyncio
async def test_recover_stuck_sagas_ignores_recent_sagas(db):

    order, saga = await _setup_saga(db)
    assert saga.status == "RUNNING"

    recovered = await recover_stuck_sagas(db, stuck_after_seconds=300)

    assert recovered == 0

    still_running = await _get_saga(db, saga.id)
    assert still_running.status == "RUNNING"

@pytest.mark.asyncio
async def test_recover_stuck_sagas_ignores_terminal_sagas(db):

    order, saga = await _setup_saga(db)
    await on_stock_reserved(db, saga_id=saga.id, reservation_id=str(uuid.uuid4()))
    await on_order_confirmed(db, saga_id=saga.id)

    final = await _get_saga(db, saga.id)
    assert final.status == "COMPLETED"

    final.updated_at = datetime.now(timezone.utc) - timedelta(seconds=600)
    await db.flush()

    recovered = await recover_stuck_sagas(db, stuck_after_seconds=300)
    assert recovered == 0

@pytest.mark.asyncio
async def test_recover_multiple_stuck_sagas(db):

    orders_and_sagas = []
    for _ in range(3):
        order = _make_order()
        db.add(order)
        await db.flush()
        saga = await start_saga(db, order, _make_items())
        await db.flush()
        saga.updated_at = datetime.now(timezone.utc) - timedelta(seconds=600)
        await db.flush()
        orders_and_sagas.append((order, saga))

    recovered = await recover_stuck_sagas(db, stuck_after_seconds=300)
    assert recovered == 3

    for _, saga in orders_and_sagas:
        updated = await _get_saga(db, saga.id)
        assert updated.status == "FAILED"

@pytest.mark.asyncio
async def test_saga_context_accumulates_across_steps(db):

    order = _make_order()
    db.add(order)
    await db.flush()
    items = _make_items()
    saga = await start_saga(db, order, items)
    await db.flush()

    ctx_start = SagaContext.from_dict(saga.context)
    assert ctx_start.items == items
    assert ctx_start.reservation_id is None
    assert ctx_start.payment_id is None

    reservation_id = str(uuid.uuid4())
    await on_stock_reserved(db, saga_id=saga.id, reservation_id=reservation_id)

    updated = await _get_saga(db, saga.id)
    ctx_after = SagaContext.from_dict(updated.context)

    assert ctx_after.items == items
    assert ctx_after.reservation_id == reservation_id
    assert ctx_after.payment_id == "payment-id-test-123"
