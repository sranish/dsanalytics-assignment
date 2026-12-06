import asyncio
import os
import subprocess
import sys
from collections.abc import Iterator
from datetime import datetime, timedelta
from typing import Any

import httpx
import pytest
from bson import ObjectId
from pymongo.errors import AutoReconnect, WriteError

from app import schedules
from app.config import Settings
from app.db import Database, Doc, ensure_indexes
from app.models import JobCreate
from app.schedules import (
    DUE_INDEX,
    TENANT_INDEX,
    advance,
    create_schedule,
    create_tick_job,
    due_schedule,
    next_tick,
    run_due_schedules,
)
from app.seed import upsert_tenant
from tests.conftest import db_now, wait_for

ACME = {"X-API-Key": "key-acme"}
GLOBEX = {"X-API-Key": "key-globex"}
EVERY_MINUTE = "* * * * *"
YEARLY = "0 0 1 1 *"
TEMPLATE = {"type": "echo", "payload": {"from": "cron"}, "priority": 4}
WORKERS = 3


async def add_schedule(
    db: Database, tenant: str = "acme", cron: str = YEARLY, enabled: bool = True
) -> Doc:
    return await create_schedule(db, tenant, cron, JobCreate(**TEMPLATE), enabled)


async def current_minute(db: Database) -> datetime:
    return (await db_now(db)).replace(second=0, microsecond=0)


async def set_tick(db: Database, schedule: Doc, tick: datetime) -> None:
    await db.schedules.update_one({"_id": schedule["_id"]}, {"$set": {"next_run_at": tick}})


async def make_due(db: Database, schedule: Doc, minutes_ago: int = 1) -> datetime:
    tick = await current_minute(db) - timedelta(minutes=minutes_ago)
    await set_tick(db, schedule, tick)
    return tick


async def stored(db: Database, schedule: Doc) -> Doc:
    doc = await db.schedules.find_one({"_id": schedule["_id"]})
    assert doc is not None
    return doc


def assert_error(response: httpx.Response, status: int, code: str) -> None:
    assert response.status_code == status, response.text
    assert response.json()["error"]["code"] == code
    assert set(response.json()["error"]) == {"code", "message"}


@pytest.mark.parametrize("round_number", range(20))
async def test_three_concurrent_schedulers_create_exactly_one_job_per_due_tick(
    db: Database, round_number: int
) -> None:
    await upsert_tenant(db, "globex", "key-globex", 1)
    schedules = [await add_schedule(db, tenant) for tenant in ("acme", "acme", "globex")]

    first_tick = await current_minute(db) - timedelta(minutes=2)

    for tick_number in (1, 2):
        tick = first_tick + timedelta(minutes=tick_number - 1)
        for schedule in schedules:
            await set_tick(db, schedule, tick)

        created = await asyncio.gather(*(run_due_schedules(db) for _ in range(WORKERS)))

        assert sum(created) == len(schedules)
        assert await db.jobs.count_documents({}) == len(schedules) * tick_number
        now = await db_now(db)
        for schedule in schedules:
            key = f"cron:{schedule['_id']}:{tick.isoformat()}"
            assert await db.jobs.count_documents({"idempotency_key": key}) == 1
            assert (await stored(db, schedule))["next_run_at"] > now


async def test_job_from_a_tick_copies_the_template_and_belongs_to_the_schedules_tenant(
    db: Database,
) -> None:
    schedule = await add_schedule(db)
    await make_due(db, schedule)

    assert await run_due_schedules(db) == 1

    job = await db.jobs.find_one({})
    assert job is not None
    assert job["tenant_id"] == "acme"
    assert (job["type"], job["payload"], job["priority"]) == ("echo", {"from": "cron"}, 4)
    assert job["status"] == "pending" and job["attempts"] == 0


async def test_crash_between_creating_the_job_and_advancing_never_creates_a_second_job(
    db: Database,
) -> None:
    schedule = await add_schedule(db)
    tick = await make_due(db, schedule, minutes_ago=3 * 24 * 60)

    crashed = await due_schedule(db)
    assert crashed is not None and crashed["next_run_at"] == tick
    assert await create_tick_job(db, crashed) is True

    assert (await stored(db, schedule))["next_run_at"] == tick
    retry = await due_schedule(db)
    assert retry is not None and retry["next_run_at"] == tick
    assert await create_tick_job(db, retry) is False
    assert await advance(db, retry) is True

    assert await db.jobs.count_documents({}) == 1
    assert await due_schedule(db) is None
    assert await run_due_schedules(db) == 0
    assert await db.jobs.count_documents({}) == 1


async def test_stale_scheduler_cannot_advance_a_schedule_that_already_moved_on(
    db: Database,
) -> None:
    schedule = await add_schedule(db)
    await make_due(db, schedule)
    slow = await due_schedule(db)
    assert slow is not None

    assert await run_due_schedules(db) == 1
    moved_to = (await stored(db, schedule))["next_run_at"]

    assert await create_tick_job(db, slow) is False
    assert await advance(db, slow) is False
    assert (await stored(db, schedule))["next_run_at"] == moved_to
    assert await db.jobs.count_documents({}) == 1


async def test_schedule_that_missed_many_ticks_creates_one_catch_up_job_then_jumps_past_now(
    db: Database,
) -> None:
    schedule = await add_schedule(db)
    missed_tick = await make_due(db, schedule, minutes_ago=5 * 366 * 24 * 60)

    assert await run_due_schedules(db) == 1
    assert await run_due_schedules(db) == 0

    now = await db_now(db)
    next_run_at = (await stored(db, schedule))["next_run_at"]
    assert next_run_at == next_tick(YEARLY, now)
    jobs = await db.jobs.find().to_list()
    assert len(jobs) == 1
    assert jobs[0]["idempotency_key"] == f"cron:{schedule['_id']}:{missed_tick.isoformat()}"


async def test_schedule_that_is_not_due_yet_creates_nothing(db: Database) -> None:
    schedule = await add_schedule(db)

    assert (await stored(db, schedule))["next_run_at"] > await db_now(db)
    assert await run_due_schedules(db) == 0
    assert await db.jobs.count_documents({}) == 0


async def test_disabled_schedule_creates_nothing_even_when_its_tick_is_due(db: Database) -> None:
    schedule = await add_schedule(db, enabled=False)
    tick = await make_due(db, schedule)

    assert await run_due_schedules(db) == 0

    assert await db.jobs.count_documents({}) == 0
    assert (await stored(db, schedule))["next_run_at"] == tick


async def test_deleted_schedule_creates_nothing(api: httpx.AsyncClient, db: Database) -> None:
    created = await api.post(
        "/schedules", json={"cron": YEARLY, "job": TEMPLATE}, headers=ACME
    )
    schedule = {"_id": ObjectId(created.json()["id"])}
    await make_due(db, schedule)

    assert (await api.delete(f"/schedules/{created.json()['id']}", headers=ACME)).status_code == 204

    assert await run_due_schedules(db) == 0
    assert await db.jobs.count_documents({}) == 0


async def test_switching_a_schedule_off_and_on_does_not_fire_ticks_missed_while_off(
    api: httpx.AsyncClient, db: Database
) -> None:
    created = await api.post(
        "/schedules", json={"cron": YEARLY, "job": TEMPLATE}, headers=ACME
    )
    path = f"/schedules/{created.json()['id']}"
    schedule = {"_id": ObjectId(created.json()["id"])}

    off = await api.patch(path, json={"enabled": False}, headers=ACME)
    assert off.status_code == 200 and off.json()["enabled"] is False
    await make_due(db, schedule, minutes_ago=30)
    assert await run_due_schedules(db) == 0

    on = await api.patch(path, json={"enabled": True}, headers=ACME)
    assert on.status_code == 200 and on.json()["enabled"] is True
    assert (await stored(db, schedule))["next_run_at"] > await db_now(db)
    assert await run_due_schedules(db) == 0
    assert await db.jobs.count_documents({}) == 0

    assert_error(await api.patch(path, json={"enabled": False}, headers=GLOBEX), 404, "not_found")


async def test_post_schedule_returns_the_next_tick_in_the_future_on_a_minute_boundary(
    api: httpx.AsyncClient, db: Database
) -> None:
    response = await api.post(
        "/schedules", json={"cron": "*/5  * * * *", "job": TEMPLATE}, headers=ACME
    )

    assert response.status_code == 201, response.text
    body = response.json()
    assert body["tenant_id"] == "acme" and body["enabled"] is True
    assert body["cron"] == "*/5 * * * *"
    assert body["job"]["type"] == "echo" and body["job"]["payload"] == {"from": "cron"}
    doc = await db.schedules.find_one({"_id": ObjectId(body["id"])})
    assert doc is not None
    now = await db_now(db)
    assert now < doc["next_run_at"] <= now + timedelta(minutes=5)
    assert doc["next_run_at"].minute % 5 == 0 and doc["next_run_at"].second == 0


@pytest.mark.parametrize(
    "body",
    [
        {"cron": "not a cron", "job": TEMPLATE},
        {"cron": "61 * * * *", "job": TEMPLATE},
        {"cron": "* * * *", "job": TEMPLATE},
        {"cron": "* * * * * *", "job": TEMPLATE},
        {"cron": "@hourly", "job": TEMPLATE},
        {"cron": "0 0 31 2 *", "job": TEMPLATE},
        {"cron": EVERY_MINUTE, "job": {"type": "no-such-type"}},
        {"cron": EVERY_MINUTE, "job": {"type": "echo", "priority": 10}},
        {"cron": EVERY_MINUTE, "job": {"type": "echo", "run_at": "2030-01-01T00:00:00Z"}},
        {"cron": EVERY_MINUTE, "job": {"type": "echo", "depends_on": [str(ObjectId())]}},
        {"cron": EVERY_MINUTE},
        {"job": TEMPLATE},
    ],
    ids=[
        "words",
        "minute-61",
        "four-fields",
        "six-fields",
        "alias",
        "never-fires",
        "unknown-job-type",
        "priority-10",
        "template-run-at",
        "template-depends-on",
        "missing-job",
        "missing-cron",
    ],
)
async def test_invalid_cron_or_job_template_gets_422_and_creates_no_schedule(
    api: httpx.AsyncClient, db: Database, body: dict[str, Any]
) -> None:
    response = await api.post("/schedules", json=body, headers=ACME)

    assert_error(response, 422, "invalid_request")
    assert await db.schedules.count_documents({}) == 0


async def test_schedules_need_an_api_key(api: httpx.AsyncClient) -> None:
    body = {"cron": YEARLY, "job": TEMPLATE}

    assert_error(await api.post("/schedules", json=body), 401, "unauthorized")
    assert_error(await api.get("/schedules", headers={"X-API-Key": "nope"}), 401, "unauthorized")
    assert_error(await api.delete(f"/schedules/{ObjectId()}"), 401, "unauthorized")


async def test_tenant_lists_only_its_own_schedules(api: httpx.AsyncClient) -> None:
    body = {"cron": YEARLY, "job": TEMPLATE}
    mine = [(await api.post("/schedules", json=body, headers=ACME)).json()["id"] for _ in range(2)]
    theirs = (await api.post("/schedules", json=body, headers=GLOBEX)).json()["id"]

    acme = await api.get("/schedules", headers=ACME)
    globex = await api.get("/schedules", headers=GLOBEX)

    assert acme.status_code == 200 and globex.status_code == 200
    assert [item["id"] for item in acme.json()["items"]] == mine
    assert [item["id"] for item in globex.json()["items"]] == [theirs]


async def test_deleting_another_tenants_schedule_gives_404_and_leaves_it_running(
    api: httpx.AsyncClient, db: Database
) -> None:
    body = {"cron": YEARLY, "job": TEMPLATE}
    schedule_id = (await api.post("/schedules", json=body, headers=ACME)).json()["id"]

    foreign = await api.delete(f"/schedules/{schedule_id}", headers=GLOBEX)
    unknown = await api.delete(f"/schedules/{ObjectId()}", headers=GLOBEX)
    malformed = await api.delete("/schedules/not-an-id", headers=GLOBEX)

    for response in (foreign, unknown, malformed):
        assert_error(response, 404, "not_found")
    assert foreign.json() == unknown.json() == malformed.json()
    assert await db.schedules.count_documents({"_id": ObjectId(schedule_id)}) == 1

    assert (await api.delete(f"/schedules/{schedule_id}", headers=ACME)).status_code == 204
    assert_error(await api.delete(f"/schedules/{schedule_id}", headers=ACME), 404, "not_found")
    assert await db.schedules.count_documents({}) == 0


@pytest.fixture
def workers() -> Iterator[list[subprocess.Popen[bytes]]]:
    started: list[subprocess.Popen[bytes]] = []
    yield started
    for process in started:
        if process.poll() is None:
            process.kill()
        process.wait()


def spawn_worker(db: Database, worker_id: str) -> subprocess.Popen[bytes]:
    env = {
        **os.environ,
        "MONGO_URL": Settings().mongo_url,
        "MONGO_DB": db.name,
        "WORKER_ID": worker_id,
        "LEASE_SECONDS": "2",
        "HEARTBEAT_SECONDS": "0.5",
        "IDLE_POLL_MIN_SECONDS": "0.02",
        "IDLE_POLL_MAX_SECONDS": "0.05",
    }
    return subprocess.Popen([sys.executable, "-m", "app.worker"], env=env)


async def test_three_worker_processes_run_each_due_tick_as_exactly_one_job(
    db: Database, workers: list[subprocess.Popen[bytes]]
) -> None:
    schedule = await add_schedule(db)
    workers.extend(spawn_worker(db, f"cron-worker-{index}") for index in range(WORKERS))

    async def succeeded(expected: int) -> bool:
        return await db.jobs.count_documents({"status": "succeeded"}) == expected

    ticks = 5
    first_tick = await current_minute(db) - timedelta(minutes=ticks)
    for tick_number in range(1, ticks + 1):
        await set_tick(db, schedule, first_tick + timedelta(minutes=tick_number - 1))
        await wait_for(lambda expected=tick_number: succeeded(expected), timeout=30)

    assert await db.jobs.count_documents({}) == ticks
    keys = [job["idempotency_key"] async for job in db.jobs.find()]
    assert len(set(keys)) == ticks
    assert all(process.poll() is None for process in workers)


async def test_schedule_whose_job_type_was_retired_still_lists_and_is_switched_off(
    api: httpx.AsyncClient, db: Database
) -> None:
    created = await api.post("/schedules", json={"cron": YEARLY, "job": TEMPLATE}, headers=ACME)
    schedule = {"_id": ObjectId(created.json()["id"])}
    await db.schedules.update_one(schedule, {"$set": {"job.type": "retired-handler"}})
    await make_due(db, schedule)

    assert await run_due_schedules(db) == 0

    listed = await api.get("/schedules", headers=ACME)
    assert listed.status_code == 200
    assert listed.json()["items"][0]["job"]["type"] == "retired-handler"
    assert listed.json()["items"][0]["enabled"] is False
    assert await due_schedule(db) is None
    assert await db.jobs.count_documents({}) == 0


async def test_startup_index_setup_creates_the_schedule_indexes(db: Database) -> None:
    await ensure_indexes(db)

    indexes = await db.schedules.index_information()

    assert indexes[DUE_INDEX]["key"] == [("enabled", 1), ("next_run_at", 1)]
    assert indexes[TENANT_INDEX]["key"] == [("tenant_id", 1), ("_id", 1)]


async def test_schedule_that_cannot_create_its_job_never_blocks_other_tenants_schedules(
    db: Database,
) -> None:
    await upsert_tenant(db, "globex", "key-globex", 1)
    broken = await add_schedule(db, "acme")
    healthy = await add_schedule(db, "globex")
    await db.schedules.update_one(
        {"_id": broken["_id"]}, {"$set": {"job.depends_on": [str(ObjectId())]}}
    )
    await make_due(db, broken, minutes_ago=10)
    healthy_tick = await make_due(db, healthy, minutes_ago=5)

    assert await run_due_schedules(db) == 1

    jobs = await db.jobs.find().to_list()
    assert [(job["tenant_id"], job["idempotency_key"]) for job in jobs] == [
        ("globex", f"cron:{healthy['_id']}:{healthy_tick.isoformat()}")
    ]
    assert (await stored(db, broken))["enabled"] is False
    assert (await stored(db, healthy))["enabled"] is True
    assert await due_schedule(db) is None
    assert await run_due_schedules(db) == 0


async def test_permanent_database_rejection_of_one_tick_switches_only_that_schedule_off(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    await upsert_tenant(db, "globex", "key-globex", 1)
    rejected = await add_schedule(db, "acme")
    healthy = await add_schedule(db, "globex")
    await make_due(db, rejected, minutes_ago=10)
    await make_due(db, healthy, minutes_ago=5)
    real_create_job = schedules.create_job

    async def server_rejects_acme(database: Database, tenant_id: str, *args: Any) -> Any:
        if tenant_id == "acme":
            raise WriteError("document is invalid for storage", code=2)
        return await real_create_job(database, tenant_id, *args)

    monkeypatch.setattr(schedules, "create_job", server_rejects_acme)

    assert await run_due_schedules(db) == 1

    assert (await stored(db, rejected))["enabled"] is False
    assert await db.jobs.count_documents({"tenant_id": "globex"}) == 1
    assert await due_schedule(db) is None


async def test_lost_database_connection_leaves_the_schedule_on_and_due_for_the_next_pass(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    schedule = await add_schedule(db)
    tick = await make_due(db, schedule)

    async def connection_lost(*args: Any) -> Any:
        raise AutoReconnect("connection reset")

    monkeypatch.setattr(schedules, "create_job", connection_lost)

    with pytest.raises(AutoReconnect):
        await run_due_schedules(db)

    monkeypatch.undo()
    assert (await stored(db, schedule))["enabled"] is True
    assert (await stored(db, schedule))["next_run_at"] == tick
    assert await run_due_schedules(db) == 1



CRASHING_SCHEDULER = """
import asyncio, os
from app import schedules
from app.config import Settings
from app.db import connect

async def die(*args, **kwargs):
    os._exit(9)

async def main():
    settings = Settings()
    if os.environ["CRASH_AT"] == "before_insert":
        schedules.create_job = die
    else:
        schedules.advance = die
    client = connect(settings)
    await schedules.run_due_schedules(client[settings.mongo_db])

asyncio.run(main())
"""


def run_crashing_scheduler(db: Database, crash_at: str) -> int:
    env = {
        **os.environ,
        "MONGO_URL": Settings().mongo_url,
        "MONGO_DB": db.name,
        "CRASH_AT": crash_at,
    }
    process = subprocess.run([sys.executable, "-c", CRASHING_SCHEDULER], env=env, timeout=60)
    return process.returncode


@pytest.mark.parametrize("crash_at", ["before_insert", "after_insert"])
async def test_scheduler_process_killed_mid_tick_leaves_exactly_one_job_after_any_retry(
    db: Database, crash_at: str
) -> None:
    schedule = await add_schedule(db)
    tick = await make_due(db, schedule)

    assert run_crashing_scheduler(db, crash_at) == 9

    expected_after_crash = 1 if crash_at == "after_insert" else 0
    assert await db.jobs.count_documents({}) == expected_after_crash
    assert (await stored(db, schedule))["next_run_at"] == tick
    assert (await stored(db, schedule))["enabled"] is True

    assert await run_due_schedules(db) == 1 - expected_after_crash
    assert await run_due_schedules(db) == 0
    jobs = await db.jobs.find().to_list()
    key = f"cron:{schedule['_id']}:{tick.isoformat()}"
    assert [job["idempotency_key"] for job in jobs] == [key]
    assert (await stored(db, schedule))["next_run_at"] > await db_now(db)


async def test_scheduler_that_wakes_after_two_later_ticks_ran_changes_nothing(
    db: Database,
) -> None:
    schedule = await add_schedule(db)
    first_tick = await make_due(db, schedule, minutes_ago=2)
    frozen = await due_schedule(db)
    assert frozen is not None and frozen["next_run_at"] == first_tick

    assert await run_due_schedules(db) == 1
    await set_tick(db, schedule, first_tick + timedelta(minutes=1))
    assert await run_due_schedules(db) == 1
    moved_to = (await stored(db, schedule))["next_run_at"]

    assert await create_tick_job(db, frozen) is False
    assert await advance(db, frozen) is False

    assert await db.jobs.count_documents({}) == 2
    assert (await stored(db, schedule))["next_run_at"] == moved_to


async def test_tick_job_canceled_before_the_retry_is_not_created_again(
    api: httpx.AsyncClient, db: Database
) -> None:
    schedule = await add_schedule(db)
    await make_due(db, schedule)
    crashed = await due_schedule(db)
    assert crashed is not None
    assert await create_tick_job(db, crashed) is True
    job = await db.jobs.find_one({})
    assert job is not None
    canceled = await api.post(f"/jobs/{job['_id']}/cancel", headers=ACME)
    assert canceled.status_code == 200

    assert await run_due_schedules(db) == 0

    assert await db.jobs.count_documents({}) == 1
    stored_job = await db.jobs.find_one({})
    assert stored_job is not None and stored_job["status"] == "canceled"
    assert await due_schedule(db) is None


async def outage_then_one_pass(
    db: Database, monkeypatch: pytest.MonkeyPatch, stall: timedelta
) -> tuple[int, list[str], datetime]:
    schedule = await add_schedule(db, cron=EVERY_MINUTE)
    await make_due(db, schedule, minutes_ago=70)
    real_due_schedule = schedules.due_schedule
    reads: list[Doc] = []

    async def read_then_stall(database: Database) -> Doc | None:
        found = await real_due_schedule(database)
        if found is not None and not reads:
            found["now"] -= stall
            reads.append(found)
        return found

    monkeypatch.setattr(schedules, "due_schedule", read_then_stall)
    created = await run_due_schedules(db)
    keys = [job["idempotency_key"] async for job in db.jobs.find()]
    return created, keys, (await stored(db, schedule))["next_run_at"]


@pytest.mark.parametrize("stall_minutes", [0, 10], ids=["no-stall", "stalled-10-minutes"])
async def test_outage_gives_one_catch_up_job_even_when_the_worker_stalls_mid_tick(
    db: Database, monkeypatch: pytest.MonkeyPatch, stall_minutes: int
) -> None:
    created, keys, next_run_at = await outage_then_one_pass(
        db, monkeypatch, timedelta(minutes=stall_minutes)
    )

    assert created == 1, keys
    assert next_run_at > await db_now(db)


async def test_stale_scheduler_never_skips_a_due_tick_that_no_worker_has_run_yet(
    db: Database,
) -> None:
    schedule = await add_schedule(db)
    first_tick = await make_due(db, schedule, minutes_ago=2)
    frozen = await due_schedule(db)
    assert frozen is not None
    assert await run_due_schedules(db) == 1
    second_tick = first_tick + timedelta(minutes=1)
    await set_tick(db, schedule, second_tick)

    assert await create_tick_job(db, frozen) is False
    assert await advance(db, frozen) is False

    assert (await stored(db, schedule))["next_run_at"] == second_tick
    assert await run_due_schedules(db) == 1
    keys = {job["idempotency_key"] async for job in db.jobs.find()}
    expected = {f"cron:{schedule['_id']}:{tick.isoformat()}" for tick in (first_tick, second_tick)}
    assert keys == expected
