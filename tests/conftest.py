import asyncio
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import datetime
from typing import Any
from uuid import uuid4

import httpx
import pytest

from app.config import Settings
from app.db import Client, Database, Doc, connect, ensure_indexes
from app.jobs import create_job
from app.main import app
from app.models import JobCreate
from app.queue import JobQueue
from app.seed import upsert_tenant


def fast_settings(**overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "lease_seconds": 0.6,
        "heartbeat_seconds": 0.2,
        "backoff_base_seconds": 0.05,
        "backoff_cap_seconds": 0.4,
        "idle_poll_min_seconds": 0.02,
        "idle_poll_max_seconds": 0.05,
    }
    return Settings(**{**values, **overrides})


@pytest.fixture
async def client() -> AsyncIterator[Client]:
    mongo = connect(Settings())
    yield mongo
    await mongo.close()


@pytest.fixture
async def db(client: Client) -> AsyncIterator[Database]:
    name = f"test_{uuid4().hex[:12]}"
    database = client[name]
    await ensure_indexes(database)
    await upsert_tenant(database, "acme", "key-acme", 1)
    yield database
    await client.drop_database(name)


@pytest.fixture
async def api(db: Database) -> AsyncIterator[httpx.AsyncClient]:
    await upsert_tenant(db, "globex", "key-globex", 1)
    app.state.db = db
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
        yield http


@pytest.fixture
def queue(client: Client, db: Database) -> JobQueue:
    return JobQueue(client, db, fast_settings())


async def add_job(db: Database, tenant: str = "acme", **fields: Any) -> Doc:
    doc, _ = await create_job(db, tenant, JobCreate(**{"type": "echo", **fields}))
    return doc


async def db_now(db: Database) -> datetime:
    cursor = await db.tenants.aggregate([{"$limit": 1}, {"$project": {"now": "$$NOW"}}])
    rows = await cursor.to_list()
    now: datetime = rows[0]["now"]
    return now


async def wait_for(
    condition: Callable[[], Awaitable[Any]], timeout: float = 10.0, interval: float = 0.02
) -> Any:
    deadline = time.monotonic() + timeout
    while True:
        value = await condition()
        if value:
            return value
        if time.monotonic() > deadline:
            raise AssertionError("condition not met before timeout")
        await asyncio.sleep(interval)


async def claim_after_recovery(queue: JobQueue, worker_id: str) -> Doc | None:
    await queue.recover_expired()
    return await queue.claim(worker_id)
