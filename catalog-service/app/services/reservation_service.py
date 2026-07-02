import uuid
import logging
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from app.models.product import Product
from app.models.reservation import Reservation
from app.models.outbox import OutboxEvent
from app.core.config import settings
from app.core.metrics import reservation_results_total

logger = logging.getLogger("catalog-service.reservation")

async def reserve_stock(
    db: AsyncSession,
    saga_id: str,
    order_id: str,
    items: list[dict],
    idempotency_key: str,
) -> None:

    product_ids = [uuid.UUID(i["product_id"]) for i in items]

    result = await db.execute(
        select(Product)
        .where(Product.id.in_(product_ids), Product.deleted_at.is_(None))
        .order_by(Product.id)
        .with_for_update()
    )
    products_by_id = {str(p.id): p for p in result.scalars().all()}

    unavailable = []
    for item in items:
        product = products_by_id.get(item["product_id"])
        if not product:
            unavailable.append({"product_id": item["product_id"], "reason": "not_found"})
        elif product.stock < item["quantity"]:
            unavailable.append({
                "product_id": item["product_id"],
                "reason": "insufficient_stock",
                "available": product.stock,
            })

    if unavailable:
        _add_outbox(db, event_type="ReservationFailed", saga_id=saga_id, payload={
            "saga_id": saga_id,
            "order_id": order_id,
            "reason": "stock_unavailable",
            "unavailable": unavailable,
        })
        logger.warning(
            "reservation_failed",
            extra={"saga_id": saga_id, "unavailable": unavailable},
        )
        reservation_results_total.labels(result="insufficient_stock").inc()
        return

    reservation_ids = []
    for item in items:
        product = products_by_id[item["product_id"]]
        product.stock -= item["quantity"]

        per_item_key = uuid.uuid5(
            uuid.UUID(idempotency_key),
            item["product_id"],
        )
        res = Reservation(
            order_id=uuid.UUID(order_id),
            product_id=uuid.UUID(item["product_id"]),
            quantity=item["quantity"],
            status="RESERVED",
            idempotency_key=per_item_key,
        )
        db.add(res)
        await db.flush()
        reservation_ids.append(str(res.id))

    _add_outbox(db, event_type="StockReserved", saga_id=saga_id, payload={
        "saga_id": saga_id,
        "order_id": order_id,
        "reservation_id": reservation_ids[0],
        "reservation_ids": reservation_ids,
    })

    logger.info(
        "stock_reserved",
        extra={"saga_id": saga_id, "order_id": order_id, "items_count": len(items)},
    )
    reservation_results_total.labels(result="reserved").inc()

async def release_stock(
    db: AsyncSession,
    saga_id: str,
    reservation_id: str,
) -> None:

    result = await db.execute(
        select(Reservation)
        .where(
            Reservation.order_id.in_(
                select(Reservation.order_id).where(
                    Reservation.id == uuid.UUID(reservation_id)
                )
            ),
            Reservation.status == "RESERVED",
        )
        .with_for_update()
    )
    reservations = result.scalars().all()

    for res in reservations:
        product_result = await db.execute(
            select(Product).where(Product.id == res.product_id).with_for_update()
        )
        product = product_result.scalar_one_or_none()
        if product:
            product.stock += res.quantity
        res.status = "RELEASED"

    _add_outbox(db, event_type="StockReleased", saga_id=saga_id, payload={
        "saga_id": saga_id,
        "reservation_id": reservation_id,
    })

    logger.info("stock_released", extra={"saga_id": saga_id, "reservation_id": reservation_id})

def _add_outbox(db: AsyncSession, event_type: str, saga_id: str, payload: dict) -> None:
    db.add(OutboxEvent(
        aggregate_type="Reservation",
        aggregate_id=saga_id,
        event_type=event_type,
        topic=settings.TOPIC_CATALOG_EVENTS,
        payload=payload,
    ))
