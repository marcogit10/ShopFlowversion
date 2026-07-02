import uuid
from fastapi import APIRouter, Depends, Header, HTTPException
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from app.core.database import get_db
from app.models.order import Order
from app.services.saga_orchestrator import start_saga
import logging

router = APIRouter(prefix="/orders", tags=["orders"])
logger = logging.getLogger("order-service.routes")

class OrderItem(BaseModel):
    product_id: str
    quantity: int
    price: float

class CreateOrderRequest(BaseModel):
    user_id: str
    items: list[OrderItem]
    total: float

@router.post("/", status_code=202)
async def create_order(
    body: CreateOrderRequest,
    db: AsyncSession = Depends(get_db),
    x_idempotency_key: str | None = Header(default=None),
):

    if x_idempotency_key:
        try:
            idem_key = uuid.UUID(x_idempotency_key)
        except ValueError:
            raise HTTPException(
                status_code=400,
                detail="X-Idempotency-Key deve essere un UUID valido",
            )
    else:
        idem_key = uuid.uuid4()

    existing = await db.execute(
        select(Order).where(Order.idempotency_key == idem_key)
    )
    order = existing.scalar_one_or_none()
    if order:
        logger.info("order_idempotent_return", extra={"order_id": str(order.id)})
        return {"order_id": str(order.id), "status": order.status, "idempotent": True}

    order = Order(
        user_id=uuid.UUID(body.user_id),
        total=body.total,
        status="PENDING",
        idempotency_key=idem_key,
    )
    db.add(order)
    await db.flush()

    items = [{"product_id": i.product_id, "quantity": i.quantity} for i in body.items]
    await start_saga(db, order, items)

    await db.commit()

    logger.info(
        "order_created",
        extra={"order_id": str(order.id), "user_id": body.user_id},
    )
    return {"order_id": str(order.id), "status": "PENDING"}

@router.get("/{order_id}")
async def get_order(order_id: uuid.UUID, db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(Order).where(Order.id == order_id))
    order = result.scalar_one_or_none()
    if not order:
        raise HTTPException(status_code=404, detail="Ordine non trovato")
    return {
        "order_id": str(order.id),
        "status": order.status,
        "total": str(order.total),
        "saga_id": str(order.saga_id) if order.saga_id else None,
        "created_at": order.created_at.isoformat(),
    }
