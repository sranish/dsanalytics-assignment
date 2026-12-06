import random
from datetime import timedelta

import pytest

from app.config import Settings
from app.db import Client, Database, Doc
from app.queue import JobQueue, backoff_delay
from tests.conftest import add_job, fast_settings, wait_for

BASE = 1.0
CAP = 4.0
ROUNDING = timedelta(milliseconds=1)


class FixedJitter(random.Random):
    def __init__(self, pick_high: bool) -> None:
        super().__init__()
        self.pick_high = pick_high

    def uniform(self, a: float, b: float) -> float:
        return b if self.pick_high else a


def ideal(attempt: int) -> float:
    return min(CAP, BASE * 2 ** (attempt - 1))


@pytest.fixture
def slow_backoff_queue(client: Client, db: Database) -> JobQueue:
    return JobQueue(client, db, backoff_settings(lease_seconds=30))


@pytest.fixture
def short_lease_queue(client: Client, db: Database) -> JobQueue:
    return JobQueue(client, db, backoff_settings(lease_seconds=0.6))


def backoff_settings(lease_seconds: float) -> Settings:
    return fast_settings(
        backoff_base_seconds=BASE, backoff_cap_seconds=CAP, lease_seconds=lease_seconds
    )


async def claim_now(queue: JobQueue, db: Database) -> Doc:
    await db.jobs.update_many({"status": "pending"}, [{"$set": {"available_at": "$$NOW"}}])
    job = await queue.claim("w")
    assert job is not None
    return job


def stored_delay(job: Doc) -> timedelta:
    delay: timedelta = job["available_at"] - job["updated_at"]
    return delay


def assert_in_jitter_range(delay: timedelta, attempt: int) -> None:
    seconds = ideal(attempt)
    low = timedelta(seconds=seconds * 0.5) - ROUNDING
    high = timedelta(seconds=seconds)
    assert low <= delay <= high, (attempt, delay)


@pytest.mark.parametrize("attempt", range(1, 13))
def test_backoff_without_jitter_is_base_times_two_to_the_n_minus_1_capped(attempt: int) -> None:
    highest = backoff_delay(attempt, BASE, CAP, FixedJitter(pick_high=True))
    lowest = backoff_delay(attempt, BASE, CAP, FixedJitter(pick_high=False))

    assert highest == ideal(attempt)
    assert lowest == ideal(attempt) / 2


def test_default_settings_give_2s_then_doubling_up_to_the_5_minute_cap() -> None:
    no_jitter = FixedJitter(pick_high=True)

    delays = [backoff_delay(attempt, 2.0, 300.0, no_jitter) for attempt in range(1, 11)]

    assert delays == [2, 4, 8, 16, 32, 64, 128, 256, 300, 300]


@pytest.mark.parametrize("attempt", [1, 3, 8])
def test_jittered_delay_always_stays_between_50_and_100_percent_and_varies(attempt: int) -> None:
    rng = random.Random(attempt)

    delays = [backoff_delay(attempt, BASE, CAP, rng) for _ in range(2000)]

    assert all(ideal(attempt) * 0.5 <= delay <= ideal(attempt) for delay in delays)
    assert len(set(delays)) > 1000
    assert min(delays) < ideal(attempt) * 0.55 and max(delays) > ideal(attempt) * 0.95


async def test_each_failure_waits_longer_inside_the_jitter_range_until_the_cap_then_dies(
    slow_backoff_queue: JobQueue, db: Database
) -> None:
    created = await add_job(db, type="fail", max_attempts=6)

    for attempt in range(1, 6):
        job = await claim_now(slow_backoff_queue, db)
        assert job["attempts"] == attempt
        await slow_backoff_queue.fail(job["_id"], job["fencing_token"], f"boom {attempt}", "w")
        stored = await db.jobs.find_one({"_id": created["_id"]})
        assert stored is not None
        assert stored["status"] == "pending"
        assert_in_jitter_range(stored_delay(stored), attempt)

    last = await claim_now(slow_backoff_queue, db)
    await slow_backoff_queue.fail(last["_id"], last["fencing_token"], "boom 6", "w")

    dead = await db.jobs.find_one({"_id": created["_id"]})
    assert dead is not None
    assert dead["status"] == "dead" and dead["attempts"] == 6
    assert dead["error"] == "boom 6"
    assert [error["attempt"] for error in dead["errors"]] == [1, 2, 3, 4, 5, 6]
    assert [error["message"] for error in dead["errors"]] == [f"boom {n}" for n in range(1, 7)]
    assert all(error["worker_id"] == "w" for error in dead["errors"])


async def test_retry_is_never_claimed_before_its_backoff_ends(
    slow_backoff_queue: JobQueue, db: Database
) -> None:
    await add_job(db, type="fail", max_attempts=3)
    job = await slow_backoff_queue.claim("w")
    assert job is not None
    await slow_backoff_queue.fail(job["_id"], job["fencing_token"], "boom", "w")
    failed = await db.jobs.find_one({"_id": job["_id"]})
    assert failed is not None

    retry = await wait_for(lambda: slow_backoff_queue.claim("w"), timeout=5)

    assert retry["updated_at"] >= failed["available_at"]
    assert retry["attempts"] == 2 and retry["fencing_token"] == 2
    assert retry["errors"][-1]["attempt"] == 1


async def test_same_failure_on_many_jobs_spreads_retries_instead_of_retrying_together(
    slow_backoff_queue: JobQueue, db: Database
) -> None:
    for _ in range(20):
        await add_job(db, type="fail")
    for _ in range(20):
        job = await slow_backoff_queue.claim("w")
        assert job is not None
        await slow_backoff_queue.fail(job["_id"], job["fencing_token"], "boom", "w")

    delays = [stored_delay(job) async for job in db.jobs.find({"status": "pending"})]

    assert len(delays) == 20
    assert len(set(delays)) > 10
    for delay in delays:
        assert_in_jitter_range(delay, 1)


async def test_expired_lease_counts_as_a_failure_and_uses_the_same_backoff(
    short_lease_queue: JobQueue, db: Database
) -> None:
    created = await add_job(db, max_attempts=3)
    job = await short_lease_queue.claim("lost")
    assert job is not None

    await wait_for(short_lease_queue.recover_expired)

    stored = await db.jobs.find_one({"_id": created["_id"]})
    assert stored is not None
    assert stored["status"] == "pending" and stored["attempts"] == 1
    error = stored["errors"][-1]
    assert (error["message"], error["worker_id"], error["attempt"]) == ("lease expired", "lost", 1)
    assert_in_jitter_range(stored_delay(stored), 1)


async def test_permanent_failure_goes_to_dead_at_once_without_a_retry_time(
    slow_backoff_queue: JobQueue, db: Database
) -> None:
    created = await add_job(db, type="fail", max_attempts=10)
    job = await slow_backoff_queue.claim("w")
    assert job is not None

    await slow_backoff_queue.fail(
        job["_id"], job["fencing_token"], "bad input", "w", permanent=True
    )

    dead = await db.jobs.find_one({"_id": created["_id"]})
    assert dead is not None
    assert dead["status"] == "dead" and dead["attempts"] == 1
    assert dead["available_at"] == job["available_at"]
    assert await slow_backoff_queue.claim("w") is None
