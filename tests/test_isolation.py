import re
from typing import Any

import httpx
import pytest
from bson import ObjectId

from app.db import Database
from app.main import app
from app.models import JobCreate
from tests.conftest import add_job

ACME = {"X-API-Key": "key-acme"}
GLOBEX = {"X-API-Key": "key-globex"}
PUBLIC_PATHS = {"/health"}
CANCEL = re.compile(r"^/jobs/\{[^}]+\}/cancel$")
REPLAY = re.compile(r"^/dlq/\{[^}]+\}/replay$")


def tenant_routes() -> list[tuple[str, str]]:
    paths: dict[str, dict[str, Any]] = app.openapi()["paths"]
    return sorted(
        (method.upper(), path)
        for path, operations in paths.items()
        if path not in PUBLIC_PATHS
        for method in operations
    )


def find_route(method: str, pattern: re.Pattern[str]) -> str | None:
    matches = (path for verb, path in tenant_routes() if verb == method and pattern.match(path))
    return next(matches, None)


def fill(path: str, value: str) -> str:
    return re.sub(r"\{[^}]+\}", value, path)


def test_route_table_used_by_the_401_test_lists_the_known_tenant_routes() -> None:
    routes = tenant_routes()

    expected = {
        ("POST", "/jobs"),
        ("GET", "/jobs"),
        ("GET", "/stats"),
        ("GET", "/dlq"),
        ("POST", "/schedules"),
        ("DELETE", "/schedules/{schedule_id}"),
    }
    assert expected <= set(routes), routes


@pytest.mark.parametrize("headers", [{}, {"X-API-Key": "wrong-key"}], ids=["missing", "wrong"])
@pytest.mark.parametrize(("method", "path"), tenant_routes())
async def test_every_tenant_route_rejects_a_missing_or_wrong_api_key_with_401(
    api: httpx.AsyncClient, method: str, path: str, headers: dict[str, str]
) -> None:
    body: Any = {} if method in {"POST", "PATCH", "PUT"} else None

    response = await api.request(method, fill(path, str(ObjectId())), json=body, headers=headers)

    assert response.status_code == 401, response.text
    assert response.json()["error"]["code"] == "unauthorized"


@pytest.mark.skipif(find_route("POST", CANCEL) is None, reason="cancel endpoint not built yet")
async def test_tenant_cannot_cancel_another_tenants_job_and_gets_the_unknown_id_404(
    api: httpx.AsyncClient, db: Database
) -> None:
    job = await add_job(db, "acme")
    path = find_route("POST", CANCEL)
    assert path is not None

    foreign = await api.post(fill(path, str(job["_id"])), headers=GLOBEX)
    unknown = await api.post(fill(path, str(ObjectId())), headers=GLOBEX)

    assert foreign.status_code == unknown.status_code == 404
    assert foreign.json() == unknown.json()
    stored = await db.jobs.find_one({"_id": job["_id"]})
    assert stored is not None and stored["status"] == "pending"
    assert (await api.post(fill(path, str(job["_id"])), headers=ACME)).status_code == 200


@pytest.mark.skipif(find_route("POST", REPLAY) is None, reason="replay endpoint not built yet")
async def test_tenant_cannot_replay_another_tenants_dead_job_and_gets_the_unknown_id_404(
    api: httpx.AsyncClient, db: Database
) -> None:
    job = await add_job(db, "acme", max_attempts=1)
    await db.jobs.update_one({"_id": job["_id"]}, {"$set": {"status": "dead", "attempts": 1}})
    path = find_route("POST", REPLAY)
    assert path is not None

    foreign = await api.post(fill(path, str(job["_id"])), headers=GLOBEX)
    unknown = await api.post(fill(path, str(ObjectId())), headers=GLOBEX)

    assert foreign.status_code == unknown.status_code == 404
    assert foreign.json() == unknown.json()
    stored = await db.jobs.find_one({"_id": job["_id"]})
    assert stored is not None and stored["status"] == "dead" and stored["attempts"] == 1
    assert (await api.post(fill(path, str(job["_id"])), headers=ACME)).status_code == 200


@pytest.mark.skipif(
    "depends_on" not in JobCreate.model_fields, reason="job dependencies not built yet"
)
async def test_job_cannot_depend_on_another_tenants_job_and_gets_the_unknown_parent_422(
    api: httpx.AsyncClient, db: Database
) -> None:
    parent = await add_job(db, "acme")
    body = {"type": "echo"}

    foreign = await api.post(
        "/jobs", json={**body, "depends_on": [str(parent["_id"])]}, headers=GLOBEX
    )
    unknown = await api.post(
        "/jobs", json={**body, "depends_on": [str(ObjectId())]}, headers=GLOBEX
    )

    assert foreign.status_code == unknown.status_code == 422
    assert foreign.json()["error"]["code"] == "invalid_request"
    assert await db.jobs.count_documents({"tenant_id": "globex"}) == 0
    own = await api.post("/jobs", json={**body, "depends_on": [str(parent["_id"])]}, headers=ACME)
    assert own.status_code == 201
