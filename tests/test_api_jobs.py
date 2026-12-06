import asyncio
from typing import Any

import httpx
import pytest
from bson import ObjectId

from app.db import Database

ACME = {"X-API-Key": "key-acme"}
GLOBEX = {"X-API-Key": "key-globex"}
ECHO = {"type": "echo", "payload": {"hello": "world"}}
CONCURRENT_REQUESTS = 20


async def create(api: httpx.AsyncClient, headers: dict[str, str], **body: Any) -> dict[str, Any]:
    response = await api.post("/jobs", json={**ECHO, **body}, headers=headers)
    assert response.status_code == 201, response.text
    created: dict[str, Any] = response.json()
    return created


def assert_error(response: httpx.Response, status: int, code: str) -> None:
    assert response.status_code == status, response.text
    body = response.json()
    assert set(body) == {"error"}
    assert set(body["error"]) == {"code", "message"}
    assert body["error"]["code"] == code
    assert isinstance(body["error"]["message"], str) and body["error"]["message"]


@pytest.mark.parametrize("headers", [{}, {"X-API-Key": "wrong-key"}, {"X-API-Key": ""}])
async def test_missing_or_wrong_api_key_gets_401_on_create_and_read(
    api: httpx.AsyncClient, db: Database, headers: dict[str, str]
) -> None:
    job = await create(api, ACME)

    assert_error(await api.post("/jobs", json=ECHO, headers=headers), 401, "unauthorized")
    assert_error(await api.get(f"/jobs/{job['id']}", headers=headers), 401, "unauthorized")
    assert await db.jobs.count_documents({}) == 1


async def test_api_keys_are_stored_hashed_not_in_plain_text(
    api: httpx.AsyncClient, db: Database
) -> None:
    tenants = await db.tenants.find().to_list()

    assert tenants
    assert all("key-acme" not in str(tenant) for tenant in tenants)
    assert all("key-globex" not in str(tenant) for tenant in tenants)


async def test_created_job_is_readable_by_its_own_tenant_with_all_fields(
    api: httpx.AsyncClient,
) -> None:
    job = await create(api, ACME, priority=7, max_attempts=5)

    response = await api.get(f"/jobs/{job['id']}", headers=ACME)

    assert response.status_code == 200
    body = response.json()
    assert body["id"] == job["id"]
    assert body["tenant_id"] == "acme"
    assert body["type"] == "echo" and body["payload"] == {"hello": "world"}
    assert body["priority"] == 7 and body["max_attempts"] == 5
    assert body["status"] == "pending" and body["attempts"] == 0
    assert {"run_at", "result", "error", "created_at", "updated_at"} <= set(body)


async def test_other_tenants_job_gives_the_same_404_as_unknown_and_malformed_ids(
    api: httpx.AsyncClient,
) -> None:
    job = await create(api, ACME)

    foreign = await api.get(f"/jobs/{job['id']}", headers=GLOBEX)
    unknown = await api.get(f"/jobs/{ObjectId()}", headers=GLOBEX)
    malformed = await api.get("/jobs/not-an-object-id", headers=GLOBEX)

    for response in (foreign, unknown, malformed):
        assert_error(response, 404, "not_found")
    assert foreign.json() == unknown.json() == malformed.json()
    assert (await api.get(f"/jobs/{job['id']}", headers=ACME)).status_code == 200


@pytest.mark.parametrize(
    "body",
    [
        {"type": "no-such-type"},
        {"type": "echo", "priority": 10},
        {"type": "echo", "priority": -1},
        {"type": "echo", "max_attempts": 0},
        {"type": "echo", "max_attempts": 11},
        {"type": "echo", "run_at": "2030-01-01T00:00:00Z", "delay_seconds": 5},
        {"type": "echo", "delay_seconds": -1},
        {"type": "echo", "delay_seconds": 1e300},
        {"type": "echo", "timeout_seconds": 0},
        {"type": "echo", "timeout_seconds": 1e9},
        {"type": "echo", "run_at": "2030-01-01T00:00:00"},
        {"type": "echo", "payload": {"blob": "x" * (64 * 1024)}},
        {"type": "echo", "payload": "not-an-object"},
        {"payload": {}},
    ],
    ids=[
        "unknown-type",
        "priority-10",
        "priority-negative",
        "max-attempts-0",
        "max-attempts-11",
        "run-at-and-delay",
        "negative-delay",
        "delay-too-large",
        "timeout-0",
        "timeout-too-large",
        "run-at-without-offset",
        "payload-over-64kb",
        "payload-not-object",
        "missing-type",
    ],
)
async def test_bad_input_gets_422_in_the_common_error_format_and_creates_nothing(
    api: httpx.AsyncClient, db: Database, body: dict[str, Any]
) -> None:
    response = await api.post("/jobs", json=body, headers=ACME)

    assert_error(response, 422, "invalid_request")
    assert await db.jobs.count_documents({}) == 0


async def test_payload_just_under_64kb_is_accepted(api: httpx.AsyncClient) -> None:
    job = await create(api, ACME, payload={"blob": "x" * (63 * 1024)})

    assert len(job["payload"]["blob"]) == 63 * 1024


async def test_delay_seconds_sets_run_at_that_far_after_creation(api: httpx.AsyncClient) -> None:
    job = await create(api, ACME, delay_seconds=3600)
    fetched = (await api.get(f"/jobs/{job['id']}", headers=ACME)).json()

    assert fetched["run_at"] > fetched["created_at"]
    assert fetched["status"] == "pending"


@pytest.mark.parametrize("round_number", range(20))
async def test_same_idempotency_key_sent_20_times_at_once_creates_exactly_one_job(
    api: httpx.AsyncClient, db: Database, round_number: int
) -> None:
    headers = {**ACME, "Idempotency-Key": f"order-{round_number}"}

    responses = await asyncio.gather(
        *(api.post("/jobs", json=ECHO, headers=headers) for _ in range(CONCURRENT_REQUESTS))
    )

    statuses = sorted(response.status_code for response in responses)
    assert statuses == [200] * (CONCURRENT_REQUESTS - 1) + [201], statuses
    assert len({response.json()["id"] for response in responses}) == 1
    assert await db.jobs.count_documents({}) == 1


async def test_repeating_an_idempotency_key_later_returns_the_same_job_with_200(
    api: httpx.AsyncClient, db: Database
) -> None:
    headers = {**ACME, "Idempotency-Key": "retry-after-timeout"}

    first = await api.post("/jobs", json=ECHO, headers=headers)
    second = await api.post("/jobs", json=ECHO, headers=headers)

    assert (first.status_code, second.status_code) == (201, 200)
    assert first.json() == second.json()
    assert await db.jobs.count_documents({}) == 1


async def test_same_idempotency_key_from_two_tenants_creates_two_jobs(
    api: httpx.AsyncClient, db: Database
) -> None:
    key = {"Idempotency-Key": "shared-key"}

    acme = await api.post("/jobs", json=ECHO, headers={**ACME, **key})
    globex = await api.post("/jobs", json=ECHO, headers={**GLOBEX, **key})

    assert (acme.status_code, globex.status_code) == (201, 201)
    assert acme.json()["id"] != globex.json()["id"]
    assert acme.json()["tenant_id"] == "acme" and globex.json()["tenant_id"] == "globex"
    assert await db.jobs.count_documents({}) == 2


async def test_requests_without_an_idempotency_key_always_create_new_jobs(
    api: httpx.AsyncClient, db: Database
) -> None:
    first = await create(api, ACME)
    second = await create(api, ACME)

    assert first["id"] != second["id"]
    assert await db.jobs.count_documents({}) == 2


async def test_idempotency_key_with_the_reserved_cron_prefix_is_rejected_with_422(
    api: httpx.AsyncClient, db: Database
) -> None:
    response = await api.post(
        "/jobs", json=ECHO, headers={**ACME, "Idempotency-Key": "cron:abc:2026-01-01"}
    )

    assert_error(response, 422, "invalid_request")
    assert await db.jobs.count_documents({}) == 0


async def test_health_reports_api_and_database_up_without_an_api_key(
    api: httpx.AsyncClient,
) -> None:
    response = await api.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok", "database": "ok"}
