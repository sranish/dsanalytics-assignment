import asyncio
from typing import Any

import httpx
import pytest
from bson import ObjectId

from app.db import Database, Doc
from app.queue import JobQueue
from tests.conftest import add_job

ACME = {"X-API-Key": "key-acme"}
GLOBEX = {"X-API-Key": "key-globex"}
STATUSES = ["blocked", "pending", "running", "succeeded", "dead", "canceled"]


async def add_jobs(db: Database, count: int, tenant: str = "acme", **fields: Any) -> list[Doc]:
    return [await add_job(db, tenant, **fields) for _ in range(count)]


async def force_status(db: Database, jobs: list[Doc], status: str) -> None:
    ids = [job["_id"] for job in jobs]
    await db.jobs.update_many({"_id": {"$in": ids}}, {"$set": {"status": status}})


async def walk(
    api: httpx.AsyncClient, path: str, headers: dict[str, str], **params: Any
) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    cursor: str | None = None
    while True:
        query = {**params, **({"cursor": cursor} if cursor else {})}
        response = await api.get(path, params=query, headers=headers)
        assert response.status_code == 200, response.text
        body = response.json()
        assert set(body) == {"items", "next_cursor"}
        items.extend(body["items"])
        cursor = body["next_cursor"]
        if cursor is None:
            return items
        assert body["items"]


def ids(jobs: list[Any]) -> list[str]:
    return [str(job["_id"]) if "_id" in job else job["id"] for job in jobs]


def assert_error(response: httpx.Response, status: int, code: str) -> None:
    assert response.status_code == status, response.text
    assert response.json()["error"]["code"] == code
    assert set(response.json()["error"]) == {"code", "message"}


async def test_list_jobs_returns_the_tenants_jobs_newest_first(
    api: httpx.AsyncClient, db: Database
) -> None:
    created = await add_jobs(db, 5)

    response = await api.get("/jobs", headers=ACME)

    assert response.status_code == 200
    body = response.json()
    assert ids(body["items"]) == ids(created)[::-1]
    assert body["next_cursor"] is None
    assert body["items"][0]["tenant_id"] == "acme" and body["items"][0]["status"] == "pending"


async def test_list_jobs_default_page_is_20_and_limit_caps_the_page(
    api: httpx.AsyncClient, db: Database
) -> None:
    created = await add_jobs(db, 25)

    default = (await api.get("/jobs", headers=ACME)).json()
    small = (await api.get("/jobs", params={"limit": 3}, headers=ACME)).json()

    assert ids(default["items"]) == ids(created)[::-1][:20]
    assert default["next_cursor"] is not None
    assert ids(small["items"]) == ids(created)[::-1][:3]


@pytest.mark.parametrize("limit", [1, 7, 10, 100])
async def test_cursor_pagination_returns_every_job_exactly_once_in_order(
    api: httpx.AsyncClient, db: Database, limit: int
) -> None:
    created = await add_jobs(db, 30)

    seen = await walk(api, "/jobs", ACME, limit=limit)

    assert ids(seen) == ids(created)[::-1]


async def test_last_full_page_has_no_next_cursor(api: httpx.AsyncClient, db: Database) -> None:
    await add_jobs(db, 10)

    first = (await api.get("/jobs", params={"limit": 5}, headers=ACME)).json()
    second = (
        await api.get("/jobs", params={"limit": 5, "cursor": first["next_cursor"]}, headers=ACME)
    ).json()

    assert len(first["items"]) == 5 and first["next_cursor"] is not None
    assert len(second["items"]) == 5 and second["next_cursor"] is None


@pytest.mark.parametrize("round_number", range(5))
async def test_pagination_sees_every_existing_job_once_while_new_jobs_are_inserted(
    api: httpx.AsyncClient, db: Database, round_number: int
) -> None:
    existing = await add_jobs(db, 60)

    async def insert_during_walk() -> list[Doc]:
        inserted = []
        for _ in range(40):
            inserted.append(await add_job(db))
            await asyncio.sleep(0)
        return inserted

    seen, inserted = await asyncio.gather(
        walk(api, "/jobs", ACME, limit=4), insert_during_walk()
    )

    seen_ids = ids(seen)
    assert len(seen_ids) == len(set(seen_ids))
    assert set(ids(existing)) <= set(seen_ids)
    assert set(seen_ids) <= set(ids(existing)) | set(ids(inserted))
    assert seen_ids == sorted(seen_ids, reverse=True)
    assert len(await walk(api, "/jobs", ACME, limit=50)) == 100


async def test_list_jobs_filters_by_status_and_type_together_and_alone(
    api: httpx.AsyncClient, db: Database
) -> None:
    echo_pending = await add_jobs(db, 3, type="echo")
    sleep_pending = await add_jobs(db, 2, type="sleep")
    echo_done = await add_jobs(db, 4, type="echo")
    sleep_done = await add_jobs(db, 1, type="sleep")
    await force_status(db, echo_done + sleep_done, "succeeded")

    by_status = await walk(api, "/jobs", ACME, status="succeeded", limit=2)
    by_type = await walk(api, "/jobs", ACME, type="sleep", limit=2)
    by_both = await walk(api, "/jobs", ACME, status="pending", type="echo", limit=2)
    none = await walk(api, "/jobs", ACME, status="canceled")

    assert sorted(ids(by_status)) == sorted(ids(echo_done + sleep_done))
    assert sorted(ids(by_type)) == sorted(ids(sleep_pending + sleep_done))
    assert sorted(ids(by_both)) == sorted(ids(echo_pending))
    assert all(job["status"] == "succeeded" for job in by_status)
    assert all(job["type"] == "sleep" for job in by_type)
    assert none == []


@pytest.mark.parametrize(
    "params",
    [
        {"limit": 0},
        {"limit": 101},
        {"limit": "many"},
        {"status": "finished"},
        {"cursor": "not-a-cursor"},
        {"cursor": "!!!!"},
        {"cursor": "AAAA"},
    ],
    ids=[
        "limit-0",
        "limit-101",
        "limit-text",
        "unknown-status",
        "cursor-text",
        "cursor-symbols",
        "cursor-short",
    ],
)
async def test_bad_list_parameters_get_422_in_the_common_error_format(
    api: httpx.AsyncClient, params: dict[str, Any]
) -> None:
    for path in ("/jobs", "/dlq"):
        if "status" in params and path == "/dlq":
            continue
        assert_error(await api.get(path, params=params, headers=ACME), 422, "invalid_request")


async def test_tenant_never_sees_another_tenants_jobs_in_list_stats_or_dlq(
    api: httpx.AsyncClient, db: Database
) -> None:
    mine = await add_jobs(db, 3, tenant="globex")
    theirs = await add_jobs(db, 7, tenant="acme")
    await force_status(db, theirs[:4], "dead")
    await force_status(db, mine[:1], "dead")

    listed = await walk(api, "/jobs", GLOBEX, limit=2)
    dead = await walk(api, "/dlq", GLOBEX, limit=2)
    stats = (await api.get("/stats", headers=GLOBEX)).json()

    assert sorted(ids(listed)) == sorted(ids(mine))
    assert ids(dead) == ids(mine[:1])
    assert all(job["tenant_id"] == "globex" for job in listed + dead)
    assert stats["pending"] == 2 and stats["dead"] == 1
    assert sum(stats.values()) == 3


async def test_cursor_from_one_tenant_does_not_expose_jobs_to_another_tenant(
    api: httpx.AsyncClient, db: Database
) -> None:
    acme_jobs = await add_jobs(db, 6, tenant="acme")
    globex_jobs = await add_jobs(db, 2, tenant="globex")
    more_acme = await add_jobs(db, 2, tenant="acme")
    acme_page = (await api.get("/jobs", params={"limit": 1}, headers=ACME)).json()

    response = await api.get(
        "/jobs", params={"cursor": acme_page["next_cursor"]}, headers=GLOBEX
    )

    assert response.status_code == 200
    assert ids(response.json()["items"]) == ids(globex_jobs)[::-1]
    assert not set(ids(response.json()["items"])) & set(ids(acme_jobs + more_acme))


@pytest.mark.parametrize("path", ["/jobs", "/stats", "/dlq"])
async def test_read_endpoints_need_a_valid_api_key(api: httpx.AsyncClient, path: str) -> None:
    assert_error(await api.get(path), 401, "unauthorized")
    assert_error(await api.get(path, headers={"X-API-Key": "wrong"}), 401, "unauthorized")


async def test_stats_show_all_six_statuses_with_zero_when_the_tenant_has_no_jobs(
    api: httpx.AsyncClient,
) -> None:
    response = await api.get("/stats", headers=ACME)

    assert response.status_code == 200
    assert response.json() == dict.fromkeys(STATUSES, 0)


async def test_stats_count_the_tenants_jobs_by_status(
    api: httpx.AsyncClient, db: Database
) -> None:
    expected = {"blocked": 1, "pending": 5, "running": 2, "succeeded": 4, "dead": 3, "canceled": 0}
    for status, count in expected.items():
        await force_status(db, await add_jobs(db, count), status)
    await add_jobs(db, 9, tenant="globex")

    response = await api.get("/stats", headers=ACME)

    assert response.status_code == 200
    assert response.json() == expected


async def test_dlq_lists_only_dead_jobs_with_their_error_history_after_real_failures(
    api: httpx.AsyncClient, db: Database, queue: JobQueue
) -> None:
    doomed = await add_job(db, type="fail", max_attempts=1, priority=9)
    healthy = await add_job(db)
    claimed = await queue.claim("worker-1")
    assert claimed is not None and claimed["_id"] == doomed["_id"]
    await queue.fail(claimed["_id"], claimed["fencing_token"], "RuntimeError: job failed", "worker-1")

    response = await api.get("/dlq", headers=ACME)

    assert response.status_code == 200
    body = response.json()
    assert ids(body["items"]) == [str(doomed["_id"])]
    assert body["next_cursor"] is None
    dead = body["items"][0]
    assert dead["status"] == "dead" and dead["attempts"] == 1
    assert dead["error"] == "RuntimeError: job failed"
    history = [(error["worker_id"], error["attempt"]) for error in dead["errors"]]
    assert history == [("worker-1", 1)]
    assert str(healthy["_id"]) not in ids(body["items"])
    assert (await api.get("/dlq", headers=GLOBEX)).json() == {"items": [], "next_cursor": None}


async def test_dlq_uses_the_same_cursor_pagination_and_type_filter(
    api: httpx.AsyncClient, db: Database
) -> None:
    dead_echo = await add_jobs(db, 7, type="echo")
    dead_sleep = await add_jobs(db, 3, type="sleep")
    await add_jobs(db, 5)
    await force_status(db, dead_echo + dead_sleep, "dead")

    everything = await walk(api, "/dlq", ACME, limit=3)
    only_sleep = await walk(api, "/dlq", ACME, type="sleep", limit=2)

    assert ids(everything) == ids(dead_echo + dead_sleep)[::-1]
    assert ids(only_sleep) == ids(dead_sleep)[::-1]


async def test_listing_does_not_shadow_reading_one_job_by_id(
    api: httpx.AsyncClient, db: Database
) -> None:
    job = await add_job(db)

    one = await api.get(f"/jobs/{job['_id']}", headers=ACME)
    missing = await api.get(f"/jobs/{ObjectId()}", headers=ACME)

    assert one.status_code == 200 and one.json()["id"] == str(job["_id"])
    assert_error(missing, 404, "not_found")
