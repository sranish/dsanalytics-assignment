import asyncio
import base64
from typing import Annotated

from bson import ObjectId
from bson.errors import InvalidId
from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

from app.auth import Db, Tenant
from app.db import Database, Doc
from app.models import JobOut, JobStatus

router = APIRouter()

STATS_INDEX = "list_by_status"

Limit = Annotated[int, Query(ge=1, le=100)]
Cursor = Annotated[str | None, Query(max_length=64)]
TypeFilter = Annotated[str | None, Query(alias="type", max_length=100)]


class JobPage(BaseModel):
    items: list[JobOut]
    next_cursor: str | None


class StatsOut(BaseModel):
    blocked: int = 0
    pending: int = 0
    running: int = 0
    succeeded: int = 0
    dead: int = 0
    canceled: int = 0


def encode_cursor(job_id: ObjectId) -> str:
    return base64.urlsafe_b64encode(job_id.binary).decode()


def decode_cursor(cursor: str) -> ObjectId:
    try:
        return ObjectId(base64.urlsafe_b64decode(cursor.encode()))
    except (ValueError, InvalidId, TypeError):
        raise HTTPException(status_code=422, detail="cursor is not valid") from None


async def job_page(
    db: Database,
    tenant_id: str,
    status: str | None,
    job_type: str | None,
    limit: int,
    cursor: str | None,
) -> JobPage:
    query: Doc = {"tenant_id": tenant_id}
    if status is not None:
        query["status"] = status
    if job_type is not None:
        query["type"] = job_type
    if cursor is not None:
        query["_id"] = {"$lt": decode_cursor(cursor)}
    docs = await db.jobs.find(query, sort=[("_id", -1)], limit=limit + 1).to_list()
    page = docs[:limit]
    more = len(docs) > limit
    return JobPage(
        items=[JobOut.from_doc(doc) for doc in page],
        next_cursor=encode_cursor(page[-1]["_id"]) if more else None,
    )


@router.get("/jobs", response_model=JobPage)
async def list_jobs(
    db: Db,
    tenant: Tenant,
    status: JobStatus | None = None,
    job_type: TypeFilter = None,
    limit: Limit = 20,
    cursor: Cursor = None,
) -> JobPage:
    return await job_page(db, tenant["_id"], status, job_type, limit, cursor)


@router.get("/dlq", response_model=JobPage)
async def list_dead_jobs(
    db: Db,
    tenant: Tenant,
    job_type: TypeFilter = None,
    limit: Limit = 20,
    cursor: Cursor = None,
) -> JobPage:
    return await job_page(db, tenant["_id"], "dead", job_type, limit, cursor)


@router.get("/stats", response_model=StatsOut)
async def stats(db: Db, tenant: Tenant) -> StatsOut:
    names = list(StatsOut.model_fields)
    counts = await asyncio.gather(*(count_status(db, tenant["_id"], name) for name in names))
    return StatsOut(**dict(zip(names, counts, strict=True)))


async def count_status(db: Database, tenant_id: str, status: str) -> int:
    reply = await db.command(
        {"count": "jobs", "query": {"tenant_id": tenant_id, "status": status}, "hint": STATS_INDEX}
    )
    count: int = reply["n"]
    return count
