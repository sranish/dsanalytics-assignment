import time
from datetime import datetime, timedelta, tzinfo

import pytest

from app.db import Database
from app.queue import JobQueue, LeaseLost
from tests.conftest import add_job, claim_after_recovery, db_now, wait_for


async def expired(db: Database, job_id: object) -> bool:
    job = await db.jobs.find_one({"_id": job_id})
    assert job is not None
    return bool(await db_now(db) >= job["available_at"])


async def test_expired_lease_is_claimed_again_after_expiry_and_not_before(
    queue: JobQueue, db: Database
) -> None:
    await add_job(db)
    first = await queue.claim("a")
    assert first is not None

    assert await claim_after_recovery(queue, "b") is None

    second = await wait_for(lambda: claim_after_recovery(queue, "b"))
    lease = timedelta(seconds=queue.settings.lease_seconds)
    assert second["_id"] == first["_id"]
    assert second["available_at"] - lease >= first["available_at"]
    assert second["attempts"] == 2 and second["fencing_token"] == 2
    assert second["errors"][-1]["message"] == "lease expired"
    assert second["errors"][-1]["worker_id"] == "a"


async def test_heartbeat_keeps_the_lease_so_nobody_else_can_claim(
    queue: JobQueue, db: Database
) -> None:
    await add_job(db)
    job = await queue.claim("a")
    assert job is not None

    deadline = time.monotonic() + queue.settings.lease_seconds * 3
    while time.monotonic() < deadline:
        await queue.heartbeat(job["_id"], job["fencing_token"])
        assert await claim_after_recovery(queue, "b") is None

    await queue.complete(job["_id"], job["fencing_token"], {"ok": True})


async def test_expired_lease_rejects_writes_even_before_anyone_recovers_it(
    queue: JobQueue, db: Database
) -> None:
    await add_job(db)
    job = await queue.claim("a")
    assert job is not None
    await wait_for(lambda: expired(db, job["_id"]))

    with pytest.raises(LeaseLost):
        await queue.heartbeat(job["_id"], job["fencing_token"])
    with pytest.raises(LeaseLost):
        await queue.complete(job["_id"], job["fencing_token"], {"late": True})

    stored = await db.jobs.find_one({"_id": job["_id"]})
    assert stored is not None
    assert stored["status"] == "running" and stored["result"] is None


async def test_job_that_keeps_losing_its_lease_ends_dead_instead_of_looping(
    queue: JobQueue, db: Database
) -> None:
    created = await add_job(db, max_attempts=2)

    async def dead() -> bool:
        await claim_after_recovery(queue, "crasher")
        job = await db.jobs.find_one({"_id": created["_id"]})
        assert job is not None
        return bool(job["status"] == "dead")

    await wait_for(dead)
    job = await db.jobs.find_one({"_id": created["_id"]})
    assert job is not None
    assert job["attempts"] == 2
    assert [error["attempt"] for error in job["errors"]] == [1, 2]
    assert await claim_after_recovery(queue, "crasher") is None


def skewed_datetime(seconds: int) -> type[datetime]:
    class Skewed(datetime):
        @classmethod
        def now(cls, tz: tzinfo | None = None) -> "Skewed":
            return cls.fromtimestamp(datetime.now(tz).timestamp() + seconds, tz)

    return Skewed


@pytest.mark.parametrize("skew_seconds", [-60, 60])
async def test_worker_clock_60s_wrong_still_follows_database_lease_times(
    queue: JobQueue, db: Database, monkeypatch: pytest.MonkeyPatch, skew_seconds: int
) -> None:
    real_time, real_time_ns = time.time, time.time_ns
    monkeypatch.setattr(time, "time", lambda: real_time() + skew_seconds)
    monkeypatch.setattr(time, "time_ns", lambda: real_time_ns() + skew_seconds * 10**9)
    monkeypatch.setattr("app.queue.datetime", skewed_datetime(skew_seconds))
    await add_job(db)

    first = await queue.claim("skewed")
    assert first is not None
    claimed_at = await db_now(db)
    lease = timedelta(seconds=queue.settings.lease_seconds)
    assert abs(first["available_at"] - claimed_at - lease) < timedelta(seconds=0.5)

    await queue.heartbeat(first["_id"], first["fencing_token"])
    assert await claim_after_recovery(queue, "other") is None
    second = await wait_for(lambda: claim_after_recovery(queue, "other"))
    assert second["fencing_token"] == 2
