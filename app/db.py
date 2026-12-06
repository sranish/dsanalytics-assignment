import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import Any, TypeVar

from pymongo import ASCENDING, DESCENDING, AsyncMongoClient
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.errors import PyMongoError

from app.config import Settings

log = logging.getLogger(__name__)

Doc = dict[str, Any]
Database = AsyncDatabase[Doc]
Client = AsyncMongoClient[Doc]

CLAIM_INDEX = "claim_next"
RECOVER_INDEX = "recover_expired"
PARENT_INDEX = "children_by_parent"
WAITING_INDEX = "children_waiting"

T = TypeVar("T")


def connect(settings: Settings) -> Client:
    return AsyncMongoClient(settings.mongo_url, tz_aware=True, serverSelectionTimeoutMS=5000)


async def in_transaction(db: Database, work: Callable[[AsyncClientSession], Awaitable[T]]) -> T:
    async with db.client.start_session() as session:
        result: T = await session.with_transaction(work)
        return result


async def wait_for_mongo(client: Client) -> None:
    delay = 0.5
    while True:
        try:
            await client.admin.command("ping")
            return
        except PyMongoError as exc:
            log.warning("mongo not ready, retrying in %.1fs: %s", delay, exc)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 5.0)


async def ensure_indexes(db: Database) -> None:
    from app.schedules import ensure_schedule_indexes

    await ensure_schedule_indexes(db)
    await db.tenants.create_index("key_hash", unique=True)
    await db.tenants.create_index([("vtime", ASCENDING), ("_id", ASCENDING)])
    await db.jobs.create_index(
        [
            ("tenant_id", ASCENDING),
            ("status", ASCENDING),
            ("priority", DESCENDING),
            ("available_at", ASCENDING),
        ],
        name=CLAIM_INDEX,
        partialFilterExpression={"status": "pending"},
    )
    await db.jobs.create_index(
        [("status", ASCENDING), ("available_at", ASCENDING)],
        name=RECOVER_INDEX,
        partialFilterExpression={"status": "running"},
    )
    await db.jobs.create_index(
        [("tenant_id", ASCENDING), ("_id", DESCENDING)], name="list_by_tenant"
    )
    await db.jobs.create_index(
        [("tenant_id", ASCENDING), ("status", ASCENDING), ("_id", DESCENDING)],
        name="list_by_status",
    )
    await db.jobs.create_index(
        [("tenant_id", ASCENDING), ("type", ASCENDING), ("_id", DESCENDING)],
        name="list_by_type",
    )
    await db.jobs.create_index([("depends_on", ASCENDING)], name=PARENT_INDEX)
    await db.jobs.create_index(
        [("waiting_on", ASCENDING)],
        name=WAITING_INDEX,
        partialFilterExpression={"status": "blocked"},
    )
    await db.jobs.create_index(
        [("tenant_id", ASCENDING), ("idempotency_key", ASCENDING)],
        unique=True,
        partialFilterExpression={"idempotency_key": {"$type": "string"}},
    )
