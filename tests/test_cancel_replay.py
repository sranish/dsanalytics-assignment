import asyncio

import httpx
import pytest

from app.db import Database
from app.queue import JobQueue, LeaseLost
from app.worker import Worker
from tests.conftest import add_job, claim_after_recovery, fast_settings, wait_for

ACME = {"X-API-Key": "key-acme"}


async def stored(db: Database, job_id: object) -> dict[str, object]:
    job = await db.jobs.find_one({"_id": job_id})
    assert job is not None
    return job


async def test_cancelling_a_pending_job_cancels_it_at_once_and_it_is_never_claimed(
    api: httpx.AsyncClient, queue: JobQueue, db: Database
) -> None:
    job = await add_job(db)

    response = await api.post(f"/jobs/{job['_id']}/cancel", headers=ACME)

    assert response.status_code == 200 and response.json()["status"] == "canceled"
    assert await queue.claim("w") is None


async def test_cancelling_a_finished_job_gives_409_and_an_unknown_job_404(
    api: httpx.AsyncClient, queue: JobQueue, db: Database
) -> None:
    job = await add_job(db)
    claimed = await queue.claim("w")
    assert claimed is not None
    await queue.complete(claimed["_id"], claimed["fencing_token"], {})

    finished = await api.post(f"/jobs/{job['_id']}/cancel", headers=ACME)
    again = await api.post(f"/jobs/{job['_id']}/cancel", headers=ACME)
    unknown = await api.post(f"/jobs/{'0' * 24}/cancel", headers=ACME)

    assert [finished.status_code, again.status_code, unknown.status_code] == [409, 409, 404]
    assert (await stored(db, job["_id"]))["status"] == "succeeded"


async def test_cancelling_a_running_job_rejects_every_later_write_by_its_worker(
    api: httpx.AsyncClient, queue: JobQueue, db: Database
) -> None:
    await add_job(db)
    job = await queue.claim("w")
    assert job is not None

    response = await api.post(f"/jobs/{job['_id']}/cancel", headers=ACME)
    assert response.status_code == 202
    assert response.json()["status"] == "running" and response.json()["cancel_requested"]

    with pytest.raises(LeaseLost):
        await queue.complete(job["_id"], job["fencing_token"], {"late": True})
    with pytest.raises(LeaseLost):
        await queue.fail(job["_id"], job["fencing_token"], "boom", "w")
    with pytest.raises(LeaseLost):
        await queue.release(job["_id"], job["fencing_token"])

    seen = await queue.heartbeat(job["_id"], job["fencing_token"])
    assert seen["cancel_requested"] is True
    await queue.finish_cancel(job["_id"], job["fencing_token"])
    final = await stored(db, job["_id"])
    assert final["status"] == "canceled" and final["result"] is None


async def test_worker_sees_the_cancel_at_its_next_heartbeat_and_stops_the_handler(
    api: httpx.AsyncClient, queue: JobQueue, db: Database
) -> None:
    await add_job(db, type="sleep", payload={"seconds": 30})
    worker = Worker(queue, fast_settings(worker_id="w", heartbeat_seconds=0.1))
    job = await queue.claim("w")
    assert job is not None
    running = asyncio.create_task(worker._execute(job))
    await asyncio.sleep(0.05)

    await api.post(f"/jobs/{job['_id']}/cancel", headers=ACME)
    await asyncio.wait_for(running, timeout=5)

    assert (await stored(db, job["_id"]))["status"] == "canceled"


async def test_cancelled_running_job_whose_worker_died_ends_canceled_not_retried(
    api: httpx.AsyncClient, queue: JobQueue, db: Database
) -> None:
    await add_job(db)
    job = await queue.claim("dead-worker")
    assert job is not None
    await api.post(f"/jobs/{job['_id']}/cancel", headers=ACME)

    async def canceled() -> bool:
        assert await claim_after_recovery(queue, "other") is None
        return (await stored(db, job["_id"]))["status"] == "canceled"

    await wait_for(canceled)


async def test_exhausted_job_is_dead_with_history_and_replay_starts_a_new_attempt_cycle(
    api: httpx.AsyncClient, queue: JobQueue, db: Database
) -> None:
    created = await add_job(db, max_attempts=2)
    for attempt in (1, 2):
        job = await wait_for(lambda: queue.claim("w"))
        await queue.fail(job["_id"], job["fencing_token"], f"boom {attempt}", "w")
    dead = await stored(db, created["_id"])
    assert dead["status"] == "dead" and dead["attempts"] == 2
    assert [error["message"] for error in dead["errors"]] == ["boom 1", "boom 2"]  # type: ignore[union-attr]

    listed = await api.get("/dlq", headers=ACME)
    assert [item["id"] for item in listed.json()["items"]] == [str(created["_id"])]
    replay = await api.post(f"/dlq/{created['_id']}/replay", headers=ACME)

    assert replay.status_code == 200
    body = replay.json()
    assert body["status"] == "pending" and body["attempts"] == 0
    assert len(body["errors"]) == 2
    again = await queue.claim("w")
    assert again is not None
    assert again["fencing_token"] == 3 and again["attempts"] == 1


async def test_replaying_a_job_that_is_not_dead_gives_409_and_unknown_gives_404(
    api: httpx.AsyncClient, db: Database
) -> None:
    job = await add_job(db)

    not_dead = await api.post(f"/dlq/{job['_id']}/replay", headers=ACME)
    unknown = await api.post(f"/dlq/{'0' * 24}/replay", headers=ACME)

    assert [not_dead.status_code, unknown.status_code] == [409, 404]


@pytest.mark.parametrize("round_number", range(20))
async def test_20_concurrent_replays_put_the_job_back_exactly_once(
    api: httpx.AsyncClient, queue: JobQueue, db: Database, round_number: int
) -> None:
    created = await add_job(db, max_attempts=1)
    job = await queue.claim("w")
    assert job is not None
    await queue.fail(job["_id"], job["fencing_token"], "boom", "w")

    responses = await asyncio.gather(
        *(api.post(f"/dlq/{created['_id']}/replay", headers=ACME) for _ in range(20))
    )

    assert sorted(r.status_code for r in responses) == [200] + [409] * 19
    assert (await stored(db, created["_id"]))["replays"] == 1
    assert await queue.claim("w") is not None
    assert await queue.claim("w") is None


async def test_cancel_arriving_just_before_the_handler_finishes_ends_canceled_at_once(
    api: httpx.AsyncClient, queue: JobQueue, db: Database
) -> None:
    await add_job(db, payload={"n": 1})
    job = await queue.claim("w")
    assert job is not None
    await api.post(f"/jobs/{job['_id']}/cancel", headers=ACME)

    await Worker(queue, fast_settings(worker_id="w"))._execute(job)

    final = await stored(db, job["_id"])
    assert final["status"] == "canceled" and final["result"] is None
    assert final["errors"] == []
