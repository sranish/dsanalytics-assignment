from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import FastAPI, Header, HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pymongo.errors import PyMongoError
from starlette.exceptions import HTTPException as StarletteHTTPException

from app import routes_read, routes_schedules
from app.auth import Db, Tenant
from app.config import Settings
from app.db import connect, ensure_indexes, wait_for_mongo
from app.dag import WorkflowError
from app.jobs import (
    Conflict,
    InvalidDependency,
    NotFound,
    cancel_job,
    create_job,
    create_workflow,
    get_job,
    replay_job,
)
from app.models import JobCreate, JobOut, WorkflowCreate, WorkflowJobOut, WorkflowOut

RESERVED_KEY_PREFIX = "cron:"
ERROR_CODES = {
    401: "unauthorized",
    404: "not_found",
    409: "conflict",
    422: "invalid_request",
    500: "internal_error",
    503: "unavailable",
}


def error_body(status: int, message: str) -> dict[str, dict[str, str]]:
    return {"error": {"code": ERROR_CODES.get(status, "error"), "message": message}}


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = Settings()
    client = connect(settings)
    await wait_for_mongo(client)
    app.state.db = client[settings.mongo_db]
    await ensure_indexes(app.state.db)
    yield
    await client.close()


app = FastAPI(title="Distributed Job Scheduler", lifespan=lifespan)
app.include_router(routes_read.router)
app.include_router(routes_schedules.router)


@app.exception_handler(StarletteHTTPException)
async def http_error(_: Request, exc: StarletteHTTPException) -> JSONResponse:
    return JSONResponse(error_body(exc.status_code, str(exc.detail)), status_code=exc.status_code)


@app.exception_handler(RequestValidationError)
async def validation_error(_: Request, exc: RequestValidationError) -> JSONResponse:
    message = "; ".join(
        f"{'.'.join(str(part) for part in err['loc'])}: {err['msg']}" for err in exc.errors()
    )
    return JSONResponse(error_body(422, message), status_code=422)


@app.exception_handler(PyMongoError)
async def database_error(_: Request, exc: PyMongoError) -> JSONResponse:
    return JSONResponse(error_body(503, "database unavailable"), status_code=503)


@app.exception_handler(InvalidDependency)
@app.exception_handler(WorkflowError)
async def invalid_graph(_: Request, exc: ValueError) -> JSONResponse:
    return JSONResponse(error_body(422, str(exc)), status_code=422)


@app.exception_handler(NotFound)
async def missing(_: Request, exc: NotFound) -> JSONResponse:
    return JSONResponse(error_body(404, "job not found"), status_code=404)


@app.exception_handler(Conflict)
async def conflict(_: Request, exc: Conflict) -> JSONResponse:
    return JSONResponse(error_body(409, "job is not in a state that allows this"), status_code=409)


@app.exception_handler(Exception)
async def unexpected_error(_: Request, exc: Exception) -> JSONResponse:
    return JSONResponse(error_body(500, "internal error"), status_code=500)


@app.get("/health")
async def health(db: Db) -> dict[str, str]:
    await db.command("ping")
    return {"status": "ok", "database": "ok"}


@app.post("/jobs", response_model=JobOut, status_code=201)
async def post_job(
    body: JobCreate,
    response: Response,
    db: Db,
    tenant: Tenant,
    idempotency_key: Annotated[str | None, Header(max_length=200)] = None,
) -> JobOut:
    if idempotency_key is not None and idempotency_key.startswith(RESERVED_KEY_PREFIX):
        raise HTTPException(status_code=422, detail="Idempotency-Key must not start with 'cron:'")
    doc, created = await create_job(db, tenant["_id"], body, idempotency_key)
    if not created:
        response.status_code = 200
    return JobOut.from_doc(doc)


@app.get("/jobs/{job_id}", response_model=JobOut)
async def read_job(job_id: str, db: Db, tenant: Tenant) -> JobOut:
    doc = await get_job(db, tenant["_id"], job_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="job not found")
    return JobOut.from_doc(doc)


@app.post("/jobs/{job_id}/cancel", response_model=JobOut)
async def post_cancel(job_id: str, response: Response, db: Db, tenant: Tenant) -> JobOut:
    doc = await cancel_job(db, tenant["_id"], job_id)
    if doc["status"] == "running":
        response.status_code = 202
    return JobOut.from_doc(doc)


@app.post("/dlq/{job_id}/replay", response_model=JobOut)
async def post_replay(job_id: str, db: Db, tenant: Tenant) -> JobOut:
    return JobOut.from_doc(await replay_job(db, tenant["_id"], job_id))


@app.post("/workflows", response_model=WorkflowOut, status_code=201)
async def post_workflow(body: WorkflowCreate, db: Db, tenant: Tenant) -> WorkflowOut:
    docs = await create_workflow(db, tenant["_id"], body)
    keys = {doc["_id"]: doc["workflow_key"] for doc in docs}
    return WorkflowOut(
        jobs=[
            WorkflowJobOut(
                key=doc["workflow_key"],
                id=str(doc["_id"]),
                status=doc["status"],
                depends_on=[keys[parent] for parent in doc["depends_on"]],
            )
            for doc in docs
        ]
    )
