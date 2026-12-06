import asyncio

import pytest

from app.db import Database, Doc
from app.queue import JobQueue
from tests.conftest import add_job, db_now

CLAIMERS = 50
JOBS = 60


@pytest.mark.parametrize("round_number", range(20))
async def test_50_concurrent_claimers_claim_every_job_exactly_once(
    queue: JobQueue, db: Database, round_number: int
) -> None:
    created = [await add_job(db) for _ in range(JOBS)]

    async def claimer(index: int) -> list[Doc]:
        mine = []
        while (job := await queue.claim(f"claimer-{index}")) is not None:
            mine.append(job)
        return mine

    claimed = [job for batch in await asyncio.gather(*map(claimer, range(CLAIMERS))) for job in batch]

    assert len(claimed) == JOBS
    assert {job["_id"] for job in claimed} == {job["_id"] for job in created}
    stored = await db.jobs.find().to_list()
    assert all(job["status"] == "running" for job in stored)
    assert all(job["attempts"] == 1 and job["fencing_token"] == 1 for job in stored)


async def test_higher_priority_runs_first_then_longest_waiting(
    queue: JobQueue, db: Database
) -> None:
    low_old = await add_job(db, priority=1)
    low_new = await add_job(db, priority=1)
    high = await add_job(db, priority=9)

    order = [(await queue.claim("w"))["_id"] for _ in range(3)]  # type: ignore[index]

    assert order == [high["_id"], low_old["_id"], low_new["_id"]]


async def test_delayed_job_is_never_claimed_before_its_run_time(
    queue: JobQueue, db: Database
) -> None:
    delayed = await add_job(db, delay_seconds=0.5, priority=9)

    assert await queue.claim("w") is None

    job = None
    while job is None:
        job = await queue.claim("w")
        await asyncio.sleep(0.02)
    assert job["_id"] == delayed["_id"]
    assert await db_now(db) >= delayed["run_at"]
    assert job["run_at"] == delayed["run_at"]


async def test_claim_keeps_run_at_and_moves_available_at_to_the_lease_end(
    queue: JobQueue, db: Database
) -> None:
    created = await add_job(db)

    job = await queue.claim("w")

    assert job is not None
    assert job["run_at"] == created["run_at"]
    assert job["available_at"] > created["available_at"]
    assert job["lease_owner"] == "w"
