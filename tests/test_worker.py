import asyncio
import re
import time
from pathlib import Path
from typing import Any

import pytest

import app
from app import handlers
from app.db import Database, Doc
from app.queue import JobQueue
from app.worker import Worker
from tests.conftest import add_job, fast_settings, wait_for

WALL_CLOCK = re.compile(
    r"datetime\.now|utcnow|\.today\(|time\.time\(|time_ns|localtime|gmtime|\bctime\("
)


async def run_one(queue: JobQueue, db: Database, **settings: Any) -> Doc:
    worker = Worker(queue, fast_settings(worker_id="w", **settings))
    job = await queue.claim("w")
    assert job is not None
    await worker._execute(job)
    stored = await db.jobs.find_one({"_id": job["_id"]})
    assert stored is not None
    return stored


def test_application_code_never_reads_the_wall_clock() -> None:
    offenders = [
        path.name
        for path in Path(app.__file__).parent.glob("*.py")
        if WALL_CLOCK.search(path.read_text())
    ]
    assert offenders == []


async def test_worker_saves_the_handler_result(queue: JobQueue, db: Database) -> None:
    await add_job(db, payload={"n": 1})

    stored = await run_one(queue, db)

    assert stored["status"] == "succeeded" and stored["result"] == {"n": 1}


async def test_job_past_its_time_limit_is_failed_without_waiting_for_a_heartbeat(
    queue: JobQueue, db: Database
) -> None:
    await add_job(db, type="sleep", payload={"seconds": 30}, timeout_seconds=0.3)

    started = time.monotonic()
    stored = await run_one(queue, db, heartbeat_seconds=5, lease_seconds=20)

    assert time.monotonic() - started < 2
    assert stored["status"] == "pending" and stored["attempts"] == 1
    assert "timed out" in stored["errors"][-1]["message"]


async def test_permanent_error_goes_straight_to_dead_with_attempts_left(
    queue: JobQueue, db: Database
) -> None:
    await add_job(db, type="fail", payload={"permanent": True}, max_attempts=5)

    stored = await run_one(queue, db)

    assert stored["status"] == "dead" and stored["attempts"] == 1


async def test_result_that_cannot_be_stored_fails_the_job_and_keeps_the_worker_alive(
    queue: JobQueue, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def unstorable(payload: dict[str, Any]) -> Any:
        return {"value": object()}

    monkeypatch.setitem(handlers.HANDLERS, "echo", unstorable)
    await add_job(db)

    stored = await run_one(queue, db)

    assert stored["status"] == "dead"
    assert "could not be stored" in stored["error"]


async def test_unknown_job_type_is_dead_and_does_not_crash_the_worker(
    queue: JobQueue, db: Database
) -> None:
    created = await add_job(db)
    await db.jobs.update_one({"_id": created["_id"]}, {"$set": {"type": "gone"}})

    stored = await run_one(queue, db)

    assert stored["status"] == "dead" and "unknown job type" in stored["error"]


async def test_release_gives_the_attempt_back_so_the_last_attempt_is_not_lost(
    queue: JobQueue, db: Database
) -> None:
    await add_job(db, max_attempts=1)
    job = await queue.claim("w")
    assert job is not None

    await queue.release(job["_id"], job["fencing_token"])
    again = await queue.claim("w")

    assert again is not None
    assert again["attempts"] == 1 and again["fencing_token"] == 2


async def test_worker_loses_lease_mid_job_and_discards_its_result(
    queue: JobQueue, db: Database
) -> None:
    await add_job(db, type="sleep", payload={"seconds": 0.5})
    worker = Worker(queue, fast_settings(worker_id="zombie", heartbeat_seconds=0.1))
    job = await queue.claim("zombie")
    assert job is not None
    running = asyncio.create_task(worker._execute(job))
    await asyncio.sleep(0.05)

    await db.jobs.update_one({"_id": job["_id"]}, {"$inc": {"fencing_token": 1}})
    await running

    stored = await db.jobs.find_one({"_id": job["_id"]})
    assert stored is not None
    assert stored["status"] == "running" and stored["result"] is None


async def test_failing_cron_does_not_stop_background_lease_recovery(
    queue: JobQueue, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def broken_cron(_: Database) -> int:
        raise RuntimeError("bad schedule")

    monkeypatch.setattr("app.worker.run_due_schedules", broken_cron)
    await add_job(db)
    abandoned = await queue.claim("crashed")
    assert abandoned is not None
    worker = Worker(queue, fast_settings(worker_id="w", maintenance_seconds=0.05))
    maintenance = asyncio.create_task(worker._maintain())

    async def recovered() -> bool:
        job = await db.jobs.find_one({"_id": abandoned["_id"]})
        assert job is not None
        return bool(job["status"] == "pending" and job["errors"])

    try:
        await wait_for(recovered)
    finally:
        worker.stop()
        await maintenance
