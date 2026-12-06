import asyncio
from collections.abc import Callable
from typing import Any

import pytest
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.errors import AutoReconnect, OperationFailure, PyMongoError

from app.db import Database
from app.queue import STRIDE_SCALE, JobQueue
from tests.conftest import add_job, claim_after_recovery, wait_for


def count_claim_runs(queue: JobQueue, monkeypatch: pytest.MonkeyPatch) -> list[int]:
    runs = [0]
    original = queue._claim

    async def counted(session: AsyncClientSession, worker_id: str) -> Any:
        runs[0] += 1
        return await original(session, worker_id)

    monkeypatch.setattr(queue, "_claim", counted)
    return runs


def lose_first_commit_reply(
    monkeypatch: pytest.MonkeyPatch, error: Callable[[], PyMongoError]
) -> list[int]:
    commits = [0]
    original = AsyncClientSession.commit_transaction

    async def commit(self: AsyncClientSession) -> None:
        commits[0] += 1
        await original(self)
        if commits[0] == 1:
            raise error()

    monkeypatch.setattr(AsyncClientSession, "commit_transaction", commit)
    return commits


def unknown_commit_result() -> PyMongoError:
    error = AutoReconnect("connection lost after commit was sent")
    error._add_error_label("UnknownTransactionCommitResult")
    return error


async def vtime(db: Database) -> int:
    tenant = await db.tenants.find_one({"_id": "acme"})
    assert tenant is not None
    return int(tenant["vtime"])


@pytest.mark.parametrize("round_number", range(20))
async def test_two_workers_racing_for_one_job_claim_it_once_and_charge_the_tenant_once(
    queue: JobQueue, db: Database, round_number: int
) -> None:
    created = await add_job(db)

    first, second = await asyncio.gather(queue.claim("a"), queue.claim("b"))

    winners = [job for job in (first, second) if job is not None]
    assert len(winners) == 1
    stored = await db.jobs.find_one({"_id": created["_id"]})
    assert stored is not None
    assert stored["fencing_token"] == 1 and stored["attempts"] == 1
    assert stored["lease_owner"] == winners[0]["lease_owner"]
    assert await vtime(db) == STRIDE_SCALE


async def test_lost_commit_reply_retries_the_commit_only_and_claims_and_charges_once(
    queue: JobQueue, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    for _ in range(3):
        await add_job(db)
    runs = count_claim_runs(queue, monkeypatch)
    commits = lose_first_commit_reply(monkeypatch, unknown_commit_result)

    job = await queue.claim("w")

    assert job is not None
    assert runs == [1] and commits == [2]
    assert await db.jobs.count_documents({"status": "running"}) == 1
    assert await db.jobs.count_documents({"status": "pending"}) == 2
    stored = await db.jobs.find_one({"_id": job["_id"]})
    assert stored is not None and stored["fencing_token"] == 1
    assert await vtime(db) == STRIDE_SCALE


async def test_claim_whose_outcome_the_worker_never_learns_is_recovered_by_lease_expiry(
    queue: JobQueue, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    for _ in range(2):
        await add_job(db)
    runs = count_claim_runs(queue, monkeypatch)
    lose_first_commit_reply(monkeypatch, lambda: OperationFailure("reply lost for good"))

    with pytest.raises(OperationFailure):
        await queue.claim("w")

    assert runs == [1]
    orphan = await db.jobs.find_one({"status": "running"})
    assert orphan is not None
    assert orphan["fencing_token"] == 1 and orphan["lease_owner"] == "w"
    assert await db.jobs.count_documents({"status": "pending"}) == 1
    assert await vtime(db) == STRIDE_SCALE

    other = await queue.claim("w")
    assert other is not None and other["_id"] != orphan["_id"]

    async def reclaimed() -> Any:
        job = await claim_after_recovery(queue, "w")
        return job if job is not None and job["_id"] == orphan["_id"] else None

    again = await wait_for(reclaimed)
    assert again["fencing_token"] == 2 and again["attempts"] == 2
    assert again["errors"][-1]["message"] == "lease expired"
    assert await vtime(db) == 3 * STRIDE_SCALE


async def test_job_with_one_attempt_whose_claim_reply_is_lost_ends_dead_without_running(
    queue: JobQueue, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    created = await add_job(db, max_attempts=1)
    lose_first_commit_reply(monkeypatch, lambda: OperationFailure("reply lost for good"))
    with pytest.raises(OperationFailure):
        await queue.claim("w")

    async def dead() -> bool:
        await queue.recover_expired()
        job = await db.jobs.find_one({"_id": created["_id"]})
        assert job is not None
        return bool(job["status"] == "dead")

    await wait_for(dead)
    job = await db.jobs.find_one({"_id": created["_id"]})
    assert job is not None
    assert job["attempts"] == 1 and job["result"] is None
    assert job["errors"][-1]["message"] == "lease expired"
