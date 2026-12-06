from datetime import datetime, timedelta
from typing import Any

from bson import ObjectId
from bson.errors import InvalidId
from pymongo import ReturnDocument
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.errors import DuplicateKeyError

from app.dag import FAILED, WorkflowError, settle, topological_order
from app.db import PARENT_INDEX, Database, Doc, in_transaction
from app.models import JobCreate, WorkflowCreate

LIVE = ("pending", "blocked", "running")


class InvalidDependency(ValueError):
    pass


class Conflict(Exception):
    pass


class NotFound(Exception):
    pass


def to_object_id(value: str) -> ObjectId | None:
    try:
        return ObjectId(value)
    except (InvalidId, TypeError):
        return None


def _job_fields(body: JobCreate, now: Any, start: Any, payload: Any) -> Doc:
    return {
        "type": body.type,
        "payload": payload,
        "priority": body.priority,
        "status": "pending",
        "run_at": start,
        "available_at": start,
        "attempts": 0,
        "max_attempts": body.max_attempts,
        "timeout_seconds": body.timeout_seconds,
        "fencing_token": 0,
        "lease_owner": None,
        "result": None,
        "error": None,
        "errors": [],
        "cancel_requested": False,
        "depends_on": [],
        "waiting_on": [],
        "on_parent_failure": body.on_parent_failure,
        "canceled_by": None,
        "child_count": 0,
        "created_at": now,
        "updated_at": now,
    }


def _new_job(body: JobCreate) -> Doc:
    start: Any = "$$NOW"
    if body.delay_seconds is not None:
        start = {"$add": ["$$NOW", int(body.delay_seconds * 1000)]}
    elif body.run_at is not None:
        start = {"$literal": body.run_at}
    return _job_fields(body, "$$NOW", start, {"$literal": body.payload})


def _state_from_parents(body: JobCreate, parents: list[Doc]) -> Doc:
    failed = [parent["_id"] for parent in parents if parent["status"] in FAILED]
    unfinished = [parent["_id"] for parent in parents if parent["status"] != "succeeded"]
    waiting = unfinished
    if body.on_parent_failure == "continue":
        waiting = [parent for parent in unfinished if parent not in failed]
    state: Doc = {
        "depends_on": {"$literal": [parent["_id"] for parent in parents]},
        "waiting_on": {"$literal": waiting},
        "status": "blocked" if waiting else "pending",
    }
    if failed and body.on_parent_failure == "cancel":
        state["status"] = "canceled"
        state["canceled_by"] = failed[0]
        state["error"] = "canceled because a parent job failed or was canceled"
    return state


async def _insert(
    db: Database,
    tenant_id: str,
    key: Doc,
    body: JobCreate,
    parent_ids: list[ObjectId],
    session: AsyncClientSession | None,
) -> tuple[Doc, bool]:
    fields = _new_job(body)
    if parent_ids:
        cursor = db.jobs.find(
            {"_id": {"$in": parent_ids}, "tenant_id": tenant_id}, {"status": 1}, session=session
        )
        parents = await cursor.to_list()
        if len(parents) != len(parent_ids):
            raise InvalidDependency("depends_on refers to a job that does not exist")
        fields.update(_state_from_parents(body, parents))
    insert_if_absent = [
        {
            "$replaceWith": {
                "$cond": [
                    {"$eq": [{"$type": "$status"}, "missing"]},
                    {"$mergeObjects": ["$$ROOT", fields]},
                    "$$ROOT",
                ]
            }
        }
    ]
    outcome = await db.jobs.update_one(key, insert_if_absent, upsert=True, session=session)
    created = outcome.upserted_id is not None
    if created and parent_ids:
        await db.jobs.update_many(
            {"_id": {"$in": parent_ids}}, {"$inc": {"child_count": 1}}, session=session
        )
    doc = await db.jobs.find_one(key, session=session)
    assert doc is not None
    return doc, created


async def create_job(
    db: Database, tenant_id: str, body: JobCreate, idempotency_key: str | None = None
) -> tuple[Doc, bool]:
    parent_ids = []
    for value in dict.fromkeys(body.depends_on):
        parent = to_object_id(value)
        if parent is None:
            raise InvalidDependency("depends_on refers to a job that does not exist")
        parent_ids.append(parent)
    key: Doc = {"tenant_id": tenant_id}
    if idempotency_key is None:
        key["_id"] = ObjectId()
    else:
        key["idempotency_key"] = idempotency_key
    try:
        if parent_ids:
            return await in_transaction(
                db, lambda s: _insert(db, tenant_id, key, body, parent_ids, s)
            )
        return await _insert(db, tenant_id, key, body, parent_ids, None)
    except DuplicateKeyError:
        doc = await db.jobs.find_one(key)
        assert doc is not None
        return doc, False


async def create_workflow(db: Database, tenant_id: str, body: WorkflowCreate) -> list[Doc]:
    keys = [job.key for job in body.jobs]
    if len(set(keys)) != len(keys):
        raise WorkflowError("job keys must be unique within a workflow")
    by_key = {job.key: job for job in body.jobs}
    order = topological_order({job.key: list(dict.fromkeys(job.depends_on)) for job in body.jobs})
    ids = {key: ObjectId() for key in keys}
    children = dict.fromkeys(keys, 0)
    for job in body.jobs:
        for parent in set(job.depends_on):
            children[parent] += 1

    async def insert(session: AsyncClientSession) -> list[Doc]:
        cursor = await db.tenants.aggregate(
            [{"$limit": 1}, {"$project": {"now": "$$NOW"}}], session=session
        )
        now: datetime = (await cursor.to_list())[0]["now"]
        docs = []
        for key in order:
            job = by_key[key]
            start = job.run_at or now + timedelta(seconds=job.delay_seconds or 0)
            parents = [ids[parent] for parent in dict.fromkeys(job.depends_on)]
            docs.append(
                {
                    **_job_fields(job, now, start, job.payload),
                    "_id": ids[key],
                    "tenant_id": tenant_id,
                    "workflow_key": key,
                    "depends_on": parents,
                    "waiting_on": parents,
                    "status": "blocked" if parents else "pending",
                    "child_count": children[key],
                }
            )
        await db.jobs.insert_many(docs, session=session)
        return docs

    return await in_transaction(db, insert)


async def get_job(db: Database, tenant_id: str, job_id: str) -> Doc | None:
    oid = to_object_id(job_id)
    if oid is None:
        return None
    doc = await db.jobs.find_one({"_id": oid, "tenant_id": tenant_id})
    if doc is not None:
        cursor = db.jobs.find({"depends_on": oid}, {"_id": 1}, hint=PARENT_INDEX)
        doc["children"] = [child["_id"] async for child in cursor]
    return doc


async def _change(
    db: Database, tenant_id: str, job_id: str, statuses: tuple[str, ...], update: list[Doc]
) -> Doc:
    oid = to_object_id(job_id)
    scope = {"_id": oid, "tenant_id": tenant_id}

    async def apply(session: AsyncClientSession) -> Doc | None:
        job = await db.jobs.find_one_and_update(
            {**scope, "status": {"$in": list(statuses)}},
            update,
            return_document=ReturnDocument.AFTER,
            session=session,
        )
        if job is not None:
            await settle(db, session, job)
        return job

    job = None if oid is None else await in_transaction(db, apply)
    if job is not None:
        return job
    if oid is None or await db.jobs.find_one(scope, {"_id": 1}) is None:
        raise NotFound(job_id)
    raise Conflict(job_id)


async def cancel_job(db: Database, tenant_id: str, job_id: str) -> Doc:
    running = {"$eq": ["$status", "running"]}
    return await _change(
        db,
        tenant_id,
        job_id,
        LIVE,
        [
            {
                "$set": {
                    "status": {"$cond": [running, "running", "canceled"]},
                    "cancel_requested": running,
                    "updated_at": "$$NOW",
                }
            }
        ],
    )


async def replay_job(db: Database, tenant_id: str, job_id: str) -> Doc:
    return await _change(
        db,
        tenant_id,
        job_id,
        ("dead",),
        [
            {
                "$set": {
                    "status": "pending",
                    "attempts": 0,
                    "available_at": "$$NOW",
                    "error": None,
                    "cancel_requested": False,
                    "replays": {"$add": [{"$ifNull": ["$replays", 0]}, 1]},
                    "updated_at": "$$NOW",
                }
            }
        ],
    )
