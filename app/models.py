import json
from datetime import datetime
from typing import Any, Literal, Self

from pydantic import BaseModel, Field, field_validator, model_validator

from app.handlers import HANDLERS

MAX_PAYLOAD_BYTES = 64 * 1024
MAX_DELAY_SECONDS = 365 * 24 * 3600
MAX_TIMEOUT_SECONDS = 24 * 3600

MAX_WORKFLOW_JOBS = 500
MAX_PAYLOAD_DEPTH = 32
INT64 = 2**63


def payload_problem(payload: dict[str, Any]) -> str | None:
    pending: list[tuple[Any, int]] = [(payload, 1)]
    while pending:
        value, depth = pending.pop()
        if depth > MAX_PAYLOAD_DEPTH:
            return f"payload must not be nested deeper than {MAX_PAYLOAD_DEPTH} levels"
        if isinstance(value, dict):
            if any("\x00" in key for key in value):
                return "payload keys must not contain a NUL character"
            pending.extend((item, depth + 1) for item in value.values())
        elif isinstance(value, list):
            pending.extend((item, depth + 1) for item in value)
        elif isinstance(value, int) and not -INT64 <= value < INT64:
            return "payload integers must fit in 64 bits"
    return None

JobStatus = Literal["blocked", "pending", "running", "succeeded", "dead", "canceled"]
ParentFailure = Literal["cancel", "hold", "continue"]


class JobCreate(BaseModel):
    type: str
    payload: dict[str, Any] = Field(default_factory=dict)
    priority: int = Field(default=0, ge=0, le=9)
    run_at: datetime | None = None
    delay_seconds: float | None = Field(default=None, ge=0, le=MAX_DELAY_SECONDS)
    max_attempts: int = Field(default=3, ge=1, le=10)
    timeout_seconds: float = Field(default=300, gt=0, le=MAX_TIMEOUT_SECONDS)
    depends_on: list[str] = Field(default_factory=list, max_length=MAX_WORKFLOW_JOBS)
    on_parent_failure: ParentFailure = "cancel"

    @field_validator("type")
    @classmethod
    def known_type(cls, value: str) -> str:
        if value not in HANDLERS:
            raise ValueError(f"unknown job type, expected one of {sorted(HANDLERS)}")
        return value

    @field_validator("payload")
    @classmethod
    def payload_size(cls, value: dict[str, Any]) -> dict[str, Any]:
        problem = payload_problem(value)
        if problem is not None:
            raise ValueError(problem)
        if len(json.dumps(value, separators=(",", ":")).encode()) > MAX_PAYLOAD_BYTES:
            raise ValueError("payload must be at most 64 KB of JSON")
        return value

    @field_validator("run_at")
    @classmethod
    def run_at_has_timezone(cls, value: datetime | None) -> datetime | None:
        if value is not None and value.tzinfo is None:
            raise ValueError("run_at must include a UTC offset, for example 2026-01-01T00:00:00Z")
        return value

    @model_validator(mode="after")
    def one_start_time(self) -> Self:
        if self.run_at is not None and self.delay_seconds is not None:
            raise ValueError("set run_at or delay_seconds, not both")
        return self


class JobError(BaseModel):
    at: datetime
    worker_id: str | None
    attempt: int
    message: str


class JobOut(BaseModel):
    id: str
    tenant_id: str
    type: str
    payload: dict[str, Any]
    priority: int
    status: JobStatus
    run_at: datetime
    attempts: int
    max_attempts: int
    timeout_seconds: float
    result: Any = None
    error: str | None = None
    errors: list[JobError] = Field(default_factory=list)
    cancel_requested: bool = False
    depends_on: list[str] = Field(default_factory=list)
    waiting_on: list[str] = Field(default_factory=list)
    children: list[str] = Field(default_factory=list)
    on_parent_failure: ParentFailure = "cancel"
    canceled_by: str | None = None
    created_at: datetime
    updated_at: datetime

    @classmethod
    def from_doc(cls, doc: dict[str, Any]) -> Self:
        fields = {k: v for k, v in doc.items() if k in cls.model_fields}
        for name in ("depends_on", "waiting_on", "children"):
            fields[name] = [str(value) for value in doc.get(name) or []]
        if doc.get("canceled_by") is not None:
            fields["canceled_by"] = str(doc["canceled_by"])
        return cls(id=str(doc["_id"]), **fields)


class WorkflowJob(JobCreate):
    key: str = Field(min_length=1, max_length=100)


class WorkflowCreate(BaseModel):
    jobs: list[WorkflowJob] = Field(min_length=1, max_length=MAX_WORKFLOW_JOBS)


class WorkflowJobOut(BaseModel):
    key: str
    id: str
    status: JobStatus
    depends_on: list[str]


class WorkflowOut(BaseModel):
    jobs: list[WorkflowJobOut]
