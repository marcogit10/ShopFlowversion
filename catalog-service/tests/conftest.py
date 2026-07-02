import os
from unittest.mock import MagicMock, patch

import pytest_asyncio
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession, async_sessionmaker

os.environ.setdefault("DATABASE_URL", "sqlite+aiosqlite:///:memory:")
os.environ.setdefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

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
async def mock_prometheus():

    mock_reservation_results = MagicMock()

    with patch(
        "app.services.reservation_service.reservation_results_total",
        mock_reservation_results,
    ):
        yield {"reservation_results_total": mock_reservation_results}
