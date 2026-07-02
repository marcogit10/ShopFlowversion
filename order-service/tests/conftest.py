import os
from unittest.mock import AsyncMock, MagicMock, patch

import pytest_asyncio
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession, async_sessionmaker

os.environ.setdefault("DATABASE_URL", "sqlite+aiosqlite:///:memory:")
os.environ.setdefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
os.environ.setdefault("PAYMENT_SIMULATOR_URL", "http://localhost:8003")

@pytest_asyncio.fixture(scope="function")
async def db_engine():
    from app.core.database import Base

    engine = create_async_engine("sqlite+aiosqlite:///:memory:", echo=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
        from sqlalchemy import text
        await conn.execute(text("""
            CREATE TABLE IF NOT EXISTS processed_events (
                event_id TEXT PRIMARY KEY,
                processed_at TEXT NOT NULL
            )
        """))
    yield engine
    await engine.dispose()

@pytest_asyncio.fixture(scope="function")
async def db(db_engine):
    factory = async_sessionmaker(db_engine, class_=AsyncSession, expire_on_commit=False)
    async with factory() as session:
        yield session
        await session.rollback()

@pytest_asyncio.fixture
async def mock_payment_success():
    with patch(
        "app.services.saga_orchestrator._call_payment",
        new_callable=AsyncMock,
        return_value=(True, "payment-id-test-123"),
    ) as mock:
        yield mock

@pytest_asyncio.fixture
async def mock_payment_failure():
    with patch(
        "app.services.saga_orchestrator._call_payment",
        new_callable=AsyncMock,
        return_value=(False, None),
    ) as mock:
        yield mock

@pytest_asyncio.fixture
async def mock_kafka_producer():
    with patch(
        "app.infrastructure.kafka_producer.send_event",
        new_callable=AsyncMock,
    ) as mock:
        yield mock

@pytest_asyncio.fixture
async def mock_prometheus():

    mock_sagas_total = MagicMock()
    mock_compensations = MagicMock()
    mock_duration = MagicMock()

    with patch("app.services.saga_orchestrator.sagas_total", mock_sagas_total), \
         patch("app.services.saga_orchestrator.saga_compensations_total", mock_compensations), \
         patch("app.services.saga_orchestrator.saga_duration_seconds", mock_duration):
        yield {
            "sagas_total": mock_sagas_total,
            "saga_compensations_total": mock_compensations,
            "saga_duration_seconds": mock_duration,
        }
