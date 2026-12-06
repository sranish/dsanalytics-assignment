import pytest

from app.db import Database
from app.queue import JobQueue, LeaseLost
from tests.conftest import add_job, claim_after_recovery, wait_for


async def test_frozen_worker_is_rejected_after_another_worker_takes_over(
    queue: JobQueue, db: Database
) -> None:
    await add_job(db)
    frozen = await queue.claim("a")
    assert frozen is not None and frozen["fencing_token"] == 1

    taken = await wait_for(lambda: claim_after_recovery(queue, "b"))
    assert taken["fencing_token"] == 2
    await queue.complete(taken["_id"], taken["fencing_token"], {"by": "b"})

    with pytest.raises(LeaseLost):
        await queue.heartbeat(frozen["_id"], frozen["fencing_token"])
    with pytest.raises(LeaseLost):
        await queue.complete(frozen["_id"], frozen["fencing_token"], {"by": "a"})
    with pytest.raises(LeaseLost):
        await queue.fail(frozen["_id"], frozen["fencing_token"], "boom", "a")
    with pytest.raises(LeaseLost):
        await queue.release(frozen["_id"], frozen["fencing_token"])

    stored = await db.jobs.find_one({"_id": frozen["_id"]})
    assert stored is not None
    assert stored["status"] == "succeeded"
    assert stored["result"] == {"by": "b"}
    assert stored["fencing_token"] == 2


async def test_stale_token_is_rejected_while_the_new_owner_is_still_running(
    queue: JobQueue, db: Database
) -> None:
    await add_job(db)
    frozen = await queue.claim("a")
    assert frozen is not None
    taken = await wait_for(lambda: claim_after_recovery(queue, "b"))

    with pytest.raises(LeaseLost):
        await queue.complete(frozen["_id"], frozen["fencing_token"], {"by": "a"})
    with pytest.raises(LeaseLost):
        await queue.fail(frozen["_id"], frozen["fencing_token"], "boom", "a", permanent=True)

    stored = await db.jobs.find_one({"_id": frozen["_id"]})
    assert stored is not None
    assert stored["status"] == "running" and stored["lease_owner"] == "b"
    await queue.heartbeat(taken["_id"], taken["fencing_token"])


async def test_token_keeps_growing_across_retries(queue: JobQueue, db: Database) -> None:
    await add_job(db, max_attempts=3)
    tokens = []
    for _ in range(3):
        job = await wait_for(lambda: queue.claim("w"))
        tokens.append(job["fencing_token"])
        await queue.fail(job["_id"], job["fencing_token"], "boom", "w")

    assert tokens == [1, 2, 3]
    stored = await db.jobs.find_one({"_id": job["_id"]})
    assert stored is not None and stored["status"] == "dead"
