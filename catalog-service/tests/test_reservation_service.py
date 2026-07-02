import uuid
import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from app.models.product import Product
from app.models.reservation import Reservation
from app.models.outbox import OutboxEvent
from app.services.reservation_service import reserve_stock, release_stock

async def _make_product(db, stock: int = 10, name: str = "Test Product") -> Product:
    product = Product(name=name, price=99.99, stock=stock)
    db.add(product)
    await db.flush()
    return product


async def _make_reservation(db, product: Product, quantity: int = 1) -> Reservation:
    res = Reservation(
        order_id=uuid.uuid4(),
        product_id=product.id,
        quantity=quantity,
        status="RESERVED",
        idempotency_key=uuid.uuid4(),
    )
    db.add(res)
    await db.flush()
    return res


async def _get_outbox_events(db) -> list[OutboxEvent]:
    result = await db.execute(select(OutboxEvent).order_by(OutboxEvent.created_at))
    return result.scalars().all()


async def _get_product(db, product_id: uuid.UUID) -> Product:
    result = await db.execute(select(Product).where(Product.id == product_id))
    return result.scalar_one()

@pytest.mark.asyncio
async def test_reserve_stock_happy_path(db):

    product = await _make_product(db, stock=10)
    saga_id = str(uuid.uuid4())
    order_id = str(uuid.uuid4())
    idempotency_key = str(uuid.uuid4())

    await reserve_stock(
        db,
        saga_id=saga_id,
        order_id=order_id,
        items=[{"product_id": str(product.id), "quantity": 3}],
        idempotency_key=idempotency_key,
    )

    updated = await _get_product(db, product.id)
    assert updated.stock == 7  # 10 - 3

    result = await db.execute(
        select(Reservation).where(Reservation.order_id == uuid.UUID(order_id))
    )
    reservations = result.scalars().all()
    assert len(reservations) == 1
    assert reservations[0].quantity == 3
    assert reservations[0].status == "RESERVED"

    expected_key = uuid.uuid5(uuid.UUID(idempotency_key), str(product.id))
    assert reservations[0].idempotency_key == expected_key

    events = await _get_outbox_events(db)
    assert len(events) == 1
    assert events[0].event_type == "StockReserved"
    assert events[0].payload["saga_id"] == saga_id
    assert events[0].payload["order_id"] == order_id
    assert "reservation_id" in events[0].payload

@pytest.mark.asyncio
async def test_reserve_stock_multiple_items(db):

    product_a = await _make_product(db, stock=5, name="Product A")
    product_b = await _make_product(db, stock=8, name="Product B")
    saga_id = str(uuid.uuid4())

    await reserve_stock(
        db,
        saga_id=saga_id,
        order_id=str(uuid.uuid4()),
        items=[
            {"product_id": str(product_a.id), "quantity": 2},
            {"product_id": str(product_b.id), "quantity": 3},
        ],
        idempotency_key=str(uuid.uuid4()),
    )

    updated_a = await _get_product(db, product_a.id)
    updated_b = await _get_product(db, product_b.id)
    assert updated_a.stock == 3   # 5 - 2
    assert updated_b.stock == 5   # 8 - 3

    events = await _get_outbox_events(db)
    assert len(events) == 1
    assert events[0].event_type == "StockReserved"

@pytest.mark.asyncio
async def test_reserve_stock_insufficient_stock(db):

    product = await _make_product(db, stock=2)
    saga_id = str(uuid.uuid4())

    await reserve_stock(
        db,
        saga_id=saga_id,
        order_id=str(uuid.uuid4()),
        items=[{"product_id": str(product.id), "quantity": 5}],
        idempotency_key=str(uuid.uuid4()),
    )

    updated = await _get_product(db, product.id)
    assert updated.stock == 2

    result = await db.execute(select(Reservation))
    assert result.scalars().all() == []

    events = await _get_outbox_events(db)
    assert len(events) == 1
    assert events[0].event_type == "ReservationFailed"
    assert events[0].payload["reason"] == "stock_unavailable"
    unavailable = events[0].payload["unavailable"]
    assert any(u["reason"] == "insufficient_stock" for u in unavailable)

@pytest.mark.asyncio
async def test_reserve_stock_product_not_found(db):

    nonexistent_id = str(uuid.uuid4())
    await reserve_stock(
        db,
        saga_id=str(uuid.uuid4()),
        order_id=str(uuid.uuid4()),
        items=[{"product_id": nonexistent_id, "quantity": 1}],
        idempotency_key=str(uuid.uuid4()),
    )

    events = await _get_outbox_events(db)
    assert len(events) == 1
    assert events[0].event_type == "ReservationFailed"
    unavailable = events[0].payload["unavailable"]
    assert any(u["reason"] == "not_found" for u in unavailable)

@pytest.mark.asyncio
async def test_reserve_stock_soft_deleted_product(db):

    from datetime import datetime, timezone
    product = await _make_product(db, stock=10)
    product.deleted_at = datetime.now(timezone.utc)
    await db.flush()

    await reserve_stock(
        db,
        saga_id=str(uuid.uuid4()),
        order_id=str(uuid.uuid4()),
        items=[{"product_id": str(product.id), "quantity": 1}],
        idempotency_key=str(uuid.uuid4()),
    )

    events = await _get_outbox_events(db)
    assert events[0].event_type == "ReservationFailed"
    unavailable = events[0].payload["unavailable"]
    assert any(u["reason"] == "not_found" for u in unavailable)

    untouched = await _get_product(db, product.id)
    assert untouched.stock == 10

@pytest.mark.asyncio
async def test_reserve_stock_partial_failure_all_or_nothing(db):

    product_a = await _make_product(db, stock=10, name="Sufficient")
    product_b = await _make_product(db, stock=0, name="Out of stock")

    await reserve_stock(
        db,
        saga_id=str(uuid.uuid4()),
        order_id=str(uuid.uuid4()),
        items=[
            {"product_id": str(product_a.id), "quantity": 1},
            {"product_id": str(product_b.id), "quantity": 1},
        ],
        idempotency_key=str(uuid.uuid4()),
    )

    updated_a = await _get_product(db, product_a.id)
    assert updated_a.stock == 10

    result = await db.execute(select(Reservation))
    assert result.scalars().all() == []

    events = await _get_outbox_events(db)
    assert len(events) == 1
    assert events[0].event_type == "ReservationFailed"

@pytest.mark.asyncio
async def test_reserve_stock_idempotency_key_duplicate_raises(db):

    product = await _make_product(db, stock=10)
    idempotency_key = str(uuid.uuid4())
    order_id = str(uuid.uuid4())

    await reserve_stock(
        db,
        saga_id=str(uuid.uuid4()),
        order_id=order_id,
        items=[{"product_id": str(product.id), "quantity": 1}],
        idempotency_key=idempotency_key,
    )
    await db.commit()

    with pytest.raises(IntegrityError):
        await reserve_stock(
            db,
            saga_id=str(uuid.uuid4()),
            order_id=str(uuid.uuid4()),
            items=[{"product_id": str(product.id), "quantity": 1}],
            idempotency_key=idempotency_key,
        )
        await db.flush()

@pytest.mark.asyncio
async def test_release_stock_restores_quantity(db):

    product = await _make_product(db, stock=10)
    product.stock -= 3
    reservation = await _make_reservation(db, product, quantity=3)
    await db.flush()

    await release_stock(
        db,
        saga_id=str(uuid.uuid4()),
        reservation_id=str(reservation.id),
    )

    updated = await _get_product(db, product.id)
    assert updated.stock == 10

    updated_res = await db.get(Reservation, reservation.id)
    assert updated_res.status == "RELEASED"

@pytest.mark.asyncio
async def test_release_stock_writes_outbox_event(db):

    product = await _make_product(db, stock=5)
    product.stock -= 2
    reservation = await _make_reservation(db, product, quantity=2)
    await db.flush()

    saga_id = str(uuid.uuid4())
    await release_stock(db, saga_id=saga_id, reservation_id=str(reservation.id))

    events = await _get_outbox_events(db)
    assert len(events) == 1
    assert events[0].event_type == "StockReleased"
    assert events[0].payload["saga_id"] == saga_id
    assert events[0].payload["reservation_id"] == str(reservation.id)

@pytest.mark.asyncio
async def test_release_stock_already_released_is_noop(db):

    product = await _make_product(db, stock=10)
    reservation = await _make_reservation(db, product, quantity=3)
    reservation.status = "RELEASED"
    await db.flush()

    await release_stock(
        db,
        saga_id=str(uuid.uuid4()),
        reservation_id=str(reservation.id),
    )

    updated = await _get_product(db, product.id)
    assert updated.stock == 10

@pytest.mark.asyncio
async def test_reserve_stock_success_updates_prometheus(db, mock_prometheus):

    product = await _make_product(db, stock=5)
    await reserve_stock(
        db,
        saga_id=str(uuid.uuid4()),
        order_id=str(uuid.uuid4()),
        items=[{"product_id": str(product.id), "quantity": 1}],
        idempotency_key=str(uuid.uuid4()),
    )

    mock_prometheus["reservation_results_total"].labels.assert_called_with(result="reserved")
    mock_prometheus["reservation_results_total"].labels().inc.assert_called_once()

@pytest.mark.asyncio
async def test_reserve_stock_failure_updates_prometheus(db, mock_prometheus):

    product = await _make_product(db, stock=0)
    await reserve_stock(
        db,
        saga_id=str(uuid.uuid4()),
        order_id=str(uuid.uuid4()),
        items=[{"product_id": str(product.id), "quantity": 1}],
        idempotency_key=str(uuid.uuid4()),
    )

    mock_prometheus["reservation_results_total"].labels.assert_called_with(
        result="insufficient_stock"
    )
    mock_prometheus["reservation_results_total"].labels().inc.assert_called_once()
