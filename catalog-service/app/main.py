import asyncio
import logging
from contextlib import asynccontextmanager
from fastapi import FastAPI, Depends, HTTPException
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from app.core.config import settings
from app.core.database import init_db, get_db
from app.models.product import Product
from app.infrastructure.kafka_producer import start_producer, stop_producer, is_producer_healthy
from app.infrastructure.outbox_relay import run_outbox_relay
from app.infrastructure.kafka_consumer import run_consumer
import uuid
from fastapi.responses import JSONResponse
from sqlalchemy import text
from starlette_prometheus import metrics, PrometheusMiddleware

logging.basicConfig(
    level=getattr(logging, settings.LOG_LEVEL),
    format='{"ts":"%(asctime)s","level":"%(levelname)s","logger":"%(name)s","msg":"%(message)s"}',
)
logger = logging.getLogger("catalog-service")

_background_tasks: list[asyncio.Task] = []

@asynccontextmanager
async def lifespan(_app: FastAPI):
    logger.info("catalog_service_starting")
    await init_db()
    await start_producer()
    _background_tasks.append(asyncio.create_task(run_outbox_relay(), name="outbox-relay"))
    _background_tasks.append(asyncio.create_task(run_consumer(), name="kafka-consumer"))
    logger.info("catalog_service_ready")
    yield
    for task in _background_tasks:
        task.cancel()
    await asyncio.gather(*_background_tasks, return_exceptions=True)
    await stop_producer()
    logger.info("catalog_service_stopped")

app = FastAPI(title="Catalog Service", version="1.0.0", lifespan=lifespan)
app.add_middleware(PrometheusMiddleware)
app.add_route("/metrics", metrics)

class ProductCreate(BaseModel):
    name: str
    price: float
    stock: int

@app.post("/products/", status_code=201)
async def create_product(body: ProductCreate, db: AsyncSession = Depends(get_db)):
    product = Product(name=body.name, price=body.price, stock=body.stock)
    db.add(product)
    await db.commit()
    await db.refresh(product)
    return {"id": str(product.id), "name": product.name, "price": str(product.price), "stock": product.stock}

@app.get("/products/")
async def list_products(db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(Product).where(Product.deleted_at.is_(None)))
    products = result.scalars().all()
    return [{"id": str(p.id), "name": p.name, "price": str(p.price), "stock": p.stock} for p in products]

@app.get("/products/{product_id}")
async def get_product(product_id: uuid.UUID, db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(Product).where(Product.id == product_id))
    product = result.scalar_one_or_none()
    if not product:
        raise HTTPException(status_code=404, detail="Prodotto non trovato")
    return {"id": str(product.id), "name": product.name, "price": str(product.price), "stock": product.stock}

@app.get("/health")
async def health():

    from app.core.database import AsyncSessionLocal

    checks = {}

    try:
        async with AsyncSessionLocal() as db:
            await db.execute(text("SELECT 1"))
        checks["db"] = "ok"
    except Exception as exc:
        checks["db"] = f"error: {exc}"

    checks["kafka_producer"] = "ok" if is_producer_healthy() else "error: not connected"

    for task in _background_tasks:
        if task.done():
            exc = task.exception() if not task.cancelled() else None
            checks[f"task_{task.get_name()}"] = f"error: terminated ({exc})" if exc else "error: terminated"
        else:
            checks[f"task_{task.get_name()}"] = "ok"

    healthy = all(v == "ok" for v in checks.values())
    return JSONResponse(
        status_code=200 if healthy else 503,
        content={"status": "ok" if healthy else "degraded", "service": "catalog-service", "checks": checks},
    )
