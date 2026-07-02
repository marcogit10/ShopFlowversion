import asyncio
import logging
from contextlib import asynccontextmanager
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from sqlalchemy import text
from starlette_prometheus import metrics, PrometheusMiddleware
from app.core.config import settings
from app.core.database import init_db, AsyncSessionLocal
from app.infrastructure.kafka_producer import start_producer, stop_producer, is_producer_healthy
from app.infrastructure.outbox_relay import run_outbox_relay
from app.infrastructure.kafka_consumer import run_consumer
from app.services.saga_orchestrator import run_saga_recovery_worker
from app.api.routes import orders

logging.basicConfig(
    level=getattr(logging, settings.LOG_LEVEL),
    format='{"ts":"%(asctime)s","level":"%(levelname)s","logger":"%(name)s","msg":"%(message)s"}',
)
logger = logging.getLogger("order-service")

_background_tasks: list[asyncio.Task] = []


@asynccontextmanager
async def lifespan(_app: FastAPI):
    logger.info("order_service_starting")

    await init_db()
    await start_producer()

    _background_tasks.append(asyncio.create_task(run_outbox_relay(), name="outbox-relay"))
    _background_tasks.append(asyncio.create_task(run_consumer(), name="kafka-consumer"))
    _background_tasks.append(asyncio.create_task(run_saga_recovery_worker(), name="saga-recovery"))

    logger.info("order_service_ready")
    yield

    for task in _background_tasks:
        task.cancel()
    await asyncio.gather(*_background_tasks, return_exceptions=True)
    await stop_producer()
    logger.info("order_service_stopped")

app = FastAPI(title="Order Service", version="1.0.0", lifespan=lifespan)
app.include_router(orders.router)

app.add_middleware(PrometheusMiddleware)
app.add_route("/metrics", metrics)


@app.get("/health")
async def health():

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
    status_code = 200 if healthy else 503

    return JSONResponse(
        status_code=status_code,
        content={"status": "ok" if healthy else "degraded", "service": "order-service", "checks": checks},
    )
