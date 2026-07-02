import asyncio
import os
import random
import uuid
import logging
from fastapi import FastAPI, Header
from fastapi.responses import JSONResponse
from pydantic import BaseModel

logging.basicConfig(level="INFO")
logger = logging.getLogger("payment-simulator")

FAILURE_RATE = float(os.getenv("PAYMENT_FAILURE_RATE", "0.1"))
MIN_DELAY_MS = int(os.getenv("PAYMENT_MIN_DELAY_MS", "100"))
MAX_DELAY_MS = int(os.getenv("PAYMENT_MAX_DELAY_MS", "400"))

app = FastAPI(title="Payment Simulator", version="1.0.0")

class ChargeRequest(BaseModel):
    order_id: str
    amount: str | float

class RefundRequest(BaseModel):
    payment_id: str
    order_id: str | None = None

@app.post("/charge")
async def charge(body: ChargeRequest, idempotency_key: str | None = Header(default=None, alias="Idempotency-Key")):

    if idempotency_key and idempotency_key in _idempotency_store:
        cached = _idempotency_store[idempotency_key]
        logger.info(
            "payment_idempotent_replay",
            extra={"order_id": body.order_id, "idempotency_key": idempotency_key},
        )
        return JSONResponse(status_code=cached["status_code"], content=cached["content"])

    delay_ms = random.randint(MIN_DELAY_MS, MAX_DELAY_MS)
    await asyncio.sleep(delay_ms / 1000)

    if random.random() < FAILURE_RATE:
        logger.warning("payment_failed_simulated", extra={"order_id": body.order_id})
        status_code, content = 402, {"success": False, "error": "payment_declined", "code": 402}
    else:
        payment_id = str(uuid.uuid4())
        logger.info(
            "payment_charged",
            extra={"order_id": body.order_id, "payment_id": payment_id, "delay_ms": delay_ms},
        )
        status_code, content = 200, {"success": True, "payment_id": payment_id}

    if idempotency_key:
        _idempotency_store[idempotency_key] = {"status_code": status_code, "content": content}

    return JSONResponse(status_code=status_code, content=content)

@app.post("/refund")
async def refund(body: RefundRequest, idempotency_key: str | None = Header(default=None, alias="Idempotency-Key")):

    if idempotency_key and idempotency_key in _idempotency_store:
        cached = _idempotency_store[idempotency_key]
        logger.info("refund_idempotent_replay", extra={"payment_id": body.payment_id})
        return JSONResponse(status_code=cached["status_code"], content=cached["content"])

    await asyncio.sleep(random.randint(50, 150) / 1000)
    logger.info("payment_refunded", extra={"payment_id": body.payment_id})
    content = {"success": True, "refund_id": str(uuid.uuid4())}

    if idempotency_key:
        _idempotency_store[idempotency_key] = {"status_code": 200, "content": content}

    return content


@app.get("/health")
async def health():

    return {
        "status": "ok",
        "service": "payment-simulator",
        "failure_rate": FAILURE_RATE,
        "delay_range_ms": [MIN_DELAY_MS, MAX_DELAY_MS],
        "idempotency_keys_cached": len(_idempotency_store),
    }
