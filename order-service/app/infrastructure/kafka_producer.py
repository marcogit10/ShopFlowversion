import json
import logging
from aiokafka import AIOKafkaProducer

from app.core.config import settings

logger = logging.getLogger("order-service.kafka-producer")

_producer: AIOKafkaProducer | None = None

async def start_producer() -> None:
    global _producer

    _producer = AIOKafkaProducer(
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",
    )

    await _producer.start()

    logger.info(
        "kafka_producer_started",
        extra={"servers": settings.KAFKA_BOOTSTRAP_SERVERS},
    )

async def stop_producer() -> None:
    global _producer

    if _producer:
        await _producer.stop()
        logger.info("kafka_producer_stopped")

def is_producer_healthy() -> bool:
    return _producer is not None

async def send_event(
    topic: str,
    event_type: str,
    payload: dict,
    key: str | None = None,
) -> None:
    if _producer is None:
        raise RuntimeError(
            "Kafka producer non inizializzato — chiama start_producer() nel lifespan"
        )

    message = {"event_type": event_type, **payload}

    await _producer.send_and_wait(
        topic,
        value=message,
        key=key,
    )

    logger.info(
        "kafka_event_sent",
        extra={"topic": topic, "event_type": event_type, "key": key},
    )