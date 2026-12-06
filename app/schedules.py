import logging
from datetime import UTC, datetime

from bson import ObjectId
from bson.errors import InvalidId
from croniter import croniter
from pymongo import ASCENDING, ReturnDocument
from pymongo.errors import ConnectionFailure, PyMongoError

from app.db import Database, Doc
from app.jobs import create_job
from app.models import JobCreate

log = logging.getLogger(__name__)

DUE_INDEX = "due_schedules"
TENANT_INDEX = "schedules_by_tenant"
CRON_FIELDS = 5
MAX_SCHEDULES_PER_TENANT = 100
MAX_SCHEDULES_PER_RUN = 100
KEY_PREFIX = "cron:"
TRANSIENT_LABELS = ("TransientTransactionError", "RetryableWriteError")


class ScheduleLimitReached(Exception):
    pass


async def ensure_schedule_indexes(db: Database) -> None:
    await db.schedules.create_index(
        [("enabled", ASCENDING), ("next_run_at", ASCENDING)], name=DUE_INDEX
    )
    await db.schedules.create_index(
        [("tenant_id", ASCENDING), ("_id", ASCENDING)], name=TENANT_INDEX
    )


def next_tick(cron: str, after: datetime) -> datetime:
    tick: datetime = croniter(cron, after).get_next(datetime)
    return tick


def cron_problem(cron: str) -> str | None:
    if len(cron.split()) != CRON_FIELDS:
        return "cron must have exactly 5 fields: minute hour day-of-month month day-of-week"
    try:
        next_tick(cron, datetime(2000, 1, 1, tzinfo=UTC))
    except (ValueError, KeyError) as exc:
        return f"invalid cron expression: {exc}"
    return None


def tick_key(schedule: Doc) -> str:
    return f"{KEY_PREFIX}{schedule['_id']}:{schedule['next_run_at'].isoformat()}"


def to_object_id(schedule_id: str) -> ObjectId | None:
    try:
        return ObjectId(schedule_id)
    except (InvalidId, TypeError):
        return None


async def database_now(db: Database) -> datetime:
    cursor = await db.aggregate([{"$documents": [{}]}, {"$project": {"now": "$$NOW"}}])
    rows = await cursor.to_list()
    now: datetime = rows[0]["now"]
    return now


async def create_schedule(
    db: Database, tenant_id: str, cron: str, job: JobCreate, enabled: bool = True
) -> Doc:
    if await db.schedules.count_documents({"tenant_id": tenant_id}) >= MAX_SCHEDULES_PER_TENANT:
        raise ScheduleLimitReached(tenant_id)
    now = await database_now(db)
    doc: Doc = {
        "tenant_id": tenant_id,
        "cron": cron,
        "job": job.model_dump(exclude_none=True),
        "enabled": enabled,
        "next_run_at": next_tick(cron, now),
        "created_at": now,
    }
    outcome = await db.schedules.insert_one(doc)
    doc["_id"] = outcome.inserted_id
    return doc


async def list_schedules(db: Database, tenant_id: str) -> list[Doc]:
    cursor = db.schedules.find({"tenant_id": tenant_id}, sort=[("_id", ASCENDING)])
    return await cursor.to_list()


async def delete_schedule(db: Database, tenant_id: str, schedule_id: str) -> bool:
    oid = to_object_id(schedule_id)
    if oid is None:
        return False
    outcome = await db.schedules.delete_one({"_id": oid, "tenant_id": tenant_id})
    return outcome.deleted_count == 1


async def set_enabled(db: Database, tenant_id: str, schedule_id: str, enabled: bool) -> Doc | None:
    oid = to_object_id(schedule_id)
    if oid is None:
        return None
    owned = {"_id": oid, "tenant_id": tenant_id}
    current = await db.schedules.find_one(owned)
    if current is None:
        return None
    changes: Doc = {"enabled": enabled}
    if enabled and not current["enabled"]:
        changes["next_run_at"] = next_tick(current["cron"], await database_now(db))
    return await db.schedules.find_one_and_update(
        owned, {"$set": changes}, return_document=ReturnDocument.AFTER
    )


async def due_schedule(db: Database) -> Doc | None:
    schedule = await db.schedules.find_one(
        {"enabled": True},
        {"tenant_id": 1, "cron": 1, "job": 1, "next_run_at": 1, "now": "$$NOW"},
        sort=[("next_run_at", ASCENDING)],
    )
    if schedule is None or schedule["next_run_at"] > schedule["now"]:
        return None
    return schedule


async def create_tick_job(db: Database, schedule: Doc) -> bool:
    template = JobCreate(**schedule["job"])
    _, created = await create_job(db, schedule["tenant_id"], template, tick_key(schedule))
    return created


async def switch_off(db: Database, schedule: Doc) -> None:
    await db.schedules.update_one(
        {"_id": schedule["_id"], "next_run_at": schedule["next_run_at"]},
        {"$set": {"enabled": False}},
    )


async def advance(db: Database, schedule: Doc) -> bool:
    unchanged = {"_id": schedule["_id"], "next_run_at": schedule["next_run_at"]}
    now = await database_now(db)
    try:
        following = next_tick(schedule["cron"], now)
    except (ValueError, KeyError) as exc:
        log.error("schedule %s cannot be advanced, disabling it: %s", schedule["_id"], exc)
        await switch_off(db, schedule)
        return False
    outcome = await db.schedules.update_one(unchanged, {"$set": {"next_run_at": following}})
    return outcome.modified_count == 1


def is_transient(exc: Exception) -> bool:
    if isinstance(exc, ConnectionFailure):
        return True
    return isinstance(exc, PyMongoError) and any(
        exc.has_error_label(label) for label in TRANSIENT_LABELS
    )


async def run_due_schedules(db: Database) -> int:
    created = 0
    for _ in range(MAX_SCHEDULES_PER_RUN):
        schedule = await due_schedule(db)
        if schedule is None:
            break
        try:
            if await create_tick_job(db, schedule):
                created += 1
        except Exception as exc:
            if is_transient(exc):
                raise
            log.exception("schedule %s cannot create its job, disabling it", schedule["_id"])
            await switch_off(db, schedule)
            continue
        await advance(db, schedule)
    return created
