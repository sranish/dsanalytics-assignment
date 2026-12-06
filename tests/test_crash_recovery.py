import os
import signal
import subprocess
import sys
from collections.abc import Iterator

import pytest

from app.config import Settings
from app.db import Database
from tests.conftest import add_job, wait_for


def spawn_worker(db: Database, worker_id: str) -> subprocess.Popen[bytes]:
    env = {
        **os.environ,
        "MONGO_URL": Settings().mongo_url,
        "MONGO_DB": db.name,
        "WORKER_ID": worker_id,
        "LEASE_SECONDS": "1",
        "HEARTBEAT_SECONDS": "0.3",
        "BACKOFF_BASE_SECONDS": "0.1",
        "IDLE_POLL_MIN_SECONDS": "0.05",
        "IDLE_POLL_MAX_SECONDS": "0.1",
    }
    return subprocess.Popen([sys.executable, "-m", "app.worker"], env=env)


@pytest.fixture
def workers() -> Iterator[list[subprocess.Popen[bytes]]]:
    started: list[subprocess.Popen[bytes]] = []
    yield started
    for process in started:
        if process.poll() is None:
            process.kill()
        process.wait()


async def test_job_of_a_sigkilled_worker_finishes_on_another_worker_with_two_attempts(
    db: Database, workers: list[subprocess.Popen[bytes]]
) -> None:
    created = await add_job(db, type="sleep", payload={"seconds": 1.5})

    async def status(expected: str) -> bool:
        job = await db.jobs.find_one({"_id": created["_id"]})
        assert job is not None
        return bool(job["status"] == expected)

    workers.append(spawn_worker(db, "victim"))
    await wait_for(lambda: status("running"), timeout=20)
    workers[0].send_signal(signal.SIGKILL)
    workers[0].wait()

    workers.append(spawn_worker(db, "survivor"))
    await wait_for(lambda: status("succeeded"), timeout=20)

    job = await db.jobs.find_one({"_id": created["_id"]})
    assert job is not None
    assert job["attempts"] == 2 and job["fencing_token"] == 2
    assert job["result"] == {"slept": 1.5}
    assert job["errors"][0]["worker_id"] == "victim"
    assert job["errors"][0]["message"] == "lease expired"


async def test_sigterm_lets_the_worker_finish_its_current_job_and_exit(
    db: Database, workers: list[subprocess.Popen[bytes]]
) -> None:
    created = await add_job(db, type="sleep", payload={"seconds": 1})
    waiting = await add_job(db, type="sleep", payload={"seconds": 1})

    async def running() -> bool:
        return await db.jobs.count_documents({"status": "running"}) == 1

    workers.append(spawn_worker(db, "graceful"))
    await wait_for(running, timeout=20)
    workers[0].send_signal(signal.SIGTERM)
    assert workers[0].wait(timeout=20) == 0

    statuses = {
        job["_id"]: job["status"]
        async for job in db.jobs.find({"_id": {"$in": [created["_id"], waiting["_id"]]}})
    }
    assert sorted(statuses.values()) == ["pending", "succeeded"]
