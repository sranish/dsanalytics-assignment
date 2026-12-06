from datetime import datetime
from typing import Any, Self

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field, field_validator, model_validator

from app.auth import Db, Tenant
from app.models import JobCreate
from app.schedules import (
    MAX_SCHEDULES_PER_TENANT,
    ScheduleLimitReached,
    create_schedule,
    cron_problem,
    delete_schedule,
    list_schedules,
    set_enabled,
)

router = APIRouter()


class ScheduleCreate(BaseModel):
    cron: str = Field(max_length=200)
    job: JobCreate
    enabled: bool = True

    @field_validator("cron")
    @classmethod
    def valid_cron(cls, value: str) -> str:
        problem = cron_problem(value)
        if problem is not None:
            raise ValueError(problem)
        return " ".join(value.split())

    @model_validator(mode="after")
    def template_is_repeatable(self) -> Self:
        if self.job.run_at is not None:
            raise ValueError("a schedule's job template cannot set run_at; use delay_seconds")
        if self.job.depends_on:
            raise ValueError("a schedule's job template cannot set depends_on")
        return self


class JobTemplateOut(BaseModel):
    type: str
    payload: dict[str, Any] = Field(default_factory=dict)
    priority: int = 0
    delay_seconds: float | None = None
    max_attempts: int = 3
    timeout_seconds: float = 300


class ScheduleUpdate(BaseModel):
    enabled: bool


class ScheduleOut(BaseModel):
    id: str
    tenant_id: str
    cron: str
    job: JobTemplateOut
    enabled: bool
    next_run_at: datetime
    created_at: datetime

    @classmethod
    def from_doc(cls, doc: dict[str, Any]) -> Self:
        return cls(id=str(doc["_id"]), **{k: v for k, v in doc.items() if k in cls.model_fields})


class ScheduleList(BaseModel):
    items: list[ScheduleOut]


@router.post("/schedules", response_model=ScheduleOut, status_code=201)
async def post_schedule(body: ScheduleCreate, db: Db, tenant: Tenant) -> ScheduleOut:
    try:
        doc = await create_schedule(db, tenant["_id"], body.cron, body.job, body.enabled)
    except ScheduleLimitReached:
        raise HTTPException(
            status_code=409,
            detail=f"schedule limit reached, at most {MAX_SCHEDULES_PER_TENANT} per tenant",
        ) from None
    return ScheduleOut.from_doc(doc)


@router.get("/schedules", response_model=ScheduleList)
async def get_schedules(db: Db, tenant: Tenant) -> ScheduleList:
    docs = await list_schedules(db, tenant["_id"])
    return ScheduleList(items=[ScheduleOut.from_doc(doc) for doc in docs])


@router.patch("/schedules/{schedule_id}", response_model=ScheduleOut)
async def patch_schedule(
    schedule_id: str, body: ScheduleUpdate, db: Db, tenant: Tenant
) -> ScheduleOut:
    doc = await set_enabled(db, tenant["_id"], schedule_id, body.enabled)
    if doc is None:
        raise HTTPException(status_code=404, detail="schedule not found")
    return ScheduleOut.from_doc(doc)


@router.delete("/schedules/{schedule_id}", status_code=204)
async def remove_schedule(schedule_id: str, db: Db, tenant: Tenant) -> None:
    if not await delete_schedule(db, tenant["_id"], schedule_id):
        raise HTTPException(status_code=404, detail="schedule not found")
