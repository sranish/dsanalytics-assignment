import asyncio
from typing import Any

import httpx
import pytest

from app.db import Database, Doc
from app.queue import JobQueue
from tests.conftest import add_job, wait_for

ACME = {"X-API-Key": "key-acme"}
GLOBEX = {"X-API-Key": "key-globex"}


def step(key: str, *parents: str, **fields: Any) -> dict[str, Any]:
    return {"key": key, "type": "echo", "depends_on": list(parents), **fields}


async def workflow(api: httpx.AsyncClient, *jobs: dict[str, Any]) -> dict[str, str]:
    response = await api.post("/workflows", json={"jobs": list(jobs)}, headers=ACME)
    assert response.status_code == 201, response.text
    return {job["key"]: job["id"] for job in response.json()["jobs"]}


async def status(api: httpx.AsyncClient, job_id: str) -> dict[str, Any]:
    response = await api.get(f"/jobs/{job_id}", headers=ACME)
    assert response.status_code == 200
    body: dict[str, Any] = response.json()
    return body


async def claim_all(queue: JobQueue) -> dict[str, Doc]:
    claimed = {}
    while (job := await queue.claim("w")) is not None:
        claimed[str(job["_id"])] = job
    return claimed


async def succeed(queue: JobQueue, job: Doc) -> None:
    await queue.complete(job["_id"], job["fencing_token"], {"ok": True})


async def kill(queue: JobQueue, job: Doc) -> None:
    await queue.fail(job["_id"], job["fencing_token"], "boom", "w", permanent=True)


@pytest.mark.parametrize(
    ("jobs", "loop"),
    [
        ([step("a", "c"), step("b", "a"), step("c", "b")], "a -> c -> b -> a"),
        ([step("a", "a")], "a -> a"),
        ([step("x"), step("a", "x", "b"), step("b", "a")], "a -> b -> a"),
    ],
)
async def test_workflow_with_a_loop_is_rejected_with_422_showing_the_path_and_creates_nothing(
    api: httpx.AsyncClient, db: Database, jobs: list[dict[str, Any]], loop: str
) -> None:
    response = await api.post("/workflows", json={"jobs": jobs}, headers=ACME)

    assert response.status_code == 422
    assert loop in response.json()["error"]["message"]
    assert await db.jobs.count_documents({}) == 0


async def test_workflow_with_unknown_or_duplicate_key_or_over_500_jobs_is_rejected(
    api: httpx.AsyncClient, db: Database
) -> None:
    unknown = await api.post("/workflows", json={"jobs": [step("a", "ghost")]}, headers=ACME)
    duplicate = await api.post("/workflows", json={"jobs": [step("a"), step("a")]}, headers=ACME)
    too_many = [step(f"j{i}") for i in range(501)]
    oversized = await api.post("/workflows", json={"jobs": too_many}, headers=ACME)

    assert [unknown.status_code, duplicate.status_code, oversized.status_code] == [422, 422, 422]
    assert "ghost" in unknown.json()["error"]["message"]
    assert await db.jobs.count_documents({}) == 0


async def test_workflow_of_500_jobs_is_created_in_full(
    api: httpx.AsyncClient, db: Database
) -> None:
    jobs = [step("j0")] + [step(f"j{i}", f"j{i - 1}") for i in range(1, 500)]

    ids = await workflow(api, *jobs)

    assert len(ids) == 500
    assert await db.jobs.count_documents({"status": "blocked"}) == 499
    assert await db.jobs.count_documents({"status": "pending"}) == 1


async def test_job_depending_on_unknown_or_another_tenants_job_is_rejected(
    api: httpx.AsyncClient, db: Database
) -> None:
    foreign = await api.post("/jobs", json={"type": "echo"}, headers=GLOBEX)
    for parent in (foreign.json()["id"], "0" * 24, "not-an-id"):
        response = await api.post(
            "/jobs", json={"type": "echo", "depends_on": [parent]}, headers=ACME
        )
        assert response.status_code == 422, parent

    assert await db.jobs.count_documents({"tenant_id": "acme"}) == 0


async def test_child_stays_blocked_until_every_parent_succeeds_and_shows_parents_and_children(
    api: httpx.AsyncClient, queue: JobQueue
) -> None:
    ids = await workflow(api, step("a"), step("b"), step("c", "a", "b"))
    parents = await claim_all(queue)
    assert set(parents) == {ids["a"], ids["b"]}

    await succeed(queue, parents[ids["a"]])
    child = await status(api, ids["c"])
    assert child["status"] == "blocked" and child["waiting_on"] == [ids["b"]]
    assert sorted(child["depends_on"]) == sorted([ids["a"], ids["b"]])
    assert (await status(api, ids["a"]))["children"] == [ids["c"]]

    await succeed(queue, parents[ids["b"]])
    assert (await status(api, ids["c"]))["status"] == "pending"
    assert set(await claim_all(queue)) == {ids["c"]}


@pytest.mark.parametrize("round_number", range(20))
async def test_parents_finishing_together_unblock_the_child_exactly_once(
    api: httpx.AsyncClient, queue: JobQueue, db: Database, round_number: int
) -> None:
    ids = await workflow(api, step("a"), step("b"), step("c"), step("d", "a", "b", "c"))
    parents = await claim_all(queue)

    await asyncio.gather(*(succeed(queue, job) for job in parents.values()))

    child = await status(api, ids["d"])
    assert child["status"] == "pending" and child["waiting_on"] == []
    claims = await asyncio.gather(*(queue.claim(f"w{i}") for i in range(5)))
    assert [str(job["_id"]) for job in claims if job] == [ids["d"]]
    stored = await db.jobs.find_one({"_id": claims[0]["_id"] if claims[0] else None}) or {}
    assert stored.get("attempts", 1) == 1


@pytest.mark.parametrize("round_number", range(20))
async def test_child_created_while_its_parent_finishes_is_never_left_blocked(
    api: httpx.AsyncClient, queue: JobQueue, db: Database, round_number: int
) -> None:
    parent = await add_job(db)
    running = await queue.claim("w")
    assert running is not None

    response, _ = await asyncio.gather(
        api.post(
            "/jobs", json={"type": "echo", "depends_on": [str(parent["_id"])]}, headers=ACME
        ),
        succeed(queue, running),
    )

    assert response.status_code == 201
    assert (await status(api, response.json()["id"]))["status"] == "pending"


async def test_unblocked_child_still_waits_for_its_own_run_at(
    api: httpx.AsyncClient, queue: JobQueue
) -> None:
    ids = await workflow(api, step("a"), step("b", "a", delay_seconds=0.5))
    parents = await claim_all(queue)

    await succeed(queue, parents[ids["a"]])

    assert (await status(api, ids["b"]))["status"] == "pending"
    assert await queue.claim("w") is None
    late = await wait_for(lambda: queue.claim("w"))
    assert str(late["_id"]) == ids["b"]


async def test_failed_parent_cancels_descendants_once_including_a_job_with_two_parents(
    api: httpx.AsyncClient, queue: JobQueue, db: Database
) -> None:
    ids = await workflow(
        api,
        step("root"),
        step("left", "root"),
        step("right", "root"),
        step("join", "left", "right"),
        step("leaf", "join"),
        step("bystander"),
    )
    claimed = await claim_all(queue)

    await kill(queue, claimed[ids["root"]])

    for key in ("left", "right", "join", "leaf"):
        assert (await status(api, ids[key]))["status"] == "canceled", key
    assert (await status(api, ids["left"]))["canceled_by"] == ids["root"]
    assert (await status(api, ids["join"]))["canceled_by"] in (ids["left"], ids["right"])
    assert (await status(api, ids["leaf"]))["canceled_by"] == ids["join"]
    assert (await status(api, ids["bystander"]))["status"] == "running"
    assert await db.jobs.count_documents({"status": "canceled"}) == 4


async def test_hold_keeps_the_child_blocked_until_the_parent_is_replayed_and_succeeds(
    api: httpx.AsyncClient, queue: JobQueue
) -> None:
    ids = await workflow(api, step("a"), step("b", "a", on_parent_failure="hold"))
    claimed = await claim_all(queue)

    await kill(queue, claimed[ids["a"]])
    assert (await status(api, ids["b"]))["status"] == "blocked"

    replay = await api.post(f"/dlq/{ids['a']}/replay", headers=ACME)
    assert replay.status_code == 200
    again = await claim_all(queue)
    await succeed(queue, again[ids["a"]])

    assert (await status(api, ids["b"]))["status"] == "pending"


async def test_continue_runs_the_child_as_if_the_failed_parent_had_succeeded(
    api: httpx.AsyncClient, queue: JobQueue
) -> None:
    ids = await workflow(
        api, step("a"), step("ok"), step("b", "a", "ok", on_parent_failure="continue")
    )
    claimed = await claim_all(queue)

    await kill(queue, claimed[ids["a"]])
    assert (await status(api, ids["b"]))["status"] == "blocked"
    await succeed(queue, claimed[ids["ok"]])

    assert (await status(api, ids["b"]))["status"] == "pending"


async def test_canceling_a_parent_cascades_and_records_the_parent(
    api: httpx.AsyncClient,
) -> None:
    ids = await workflow(api, step("a", delay_seconds=60), step("b", "a"), step("c", "b"))

    response = await api.post(f"/jobs/{ids['a']}/cancel", headers=ACME)

    assert response.status_code == 200 and response.json()["status"] == "canceled"
    assert (await status(api, ids["b"]))["canceled_by"] == ids["a"]
    assert (await status(api, ids["c"]))["canceled_by"] == ids["b"]


async def test_child_of_an_already_failed_parent_follows_its_policy_at_creation(
    api: httpx.AsyncClient, queue: JobQueue, db: Database
) -> None:
    parent = await add_job(db, max_attempts=1)
    await kill(queue, (await claim_all(queue))[str(parent["_id"])])
    expected = {"cancel": "canceled", "hold": "blocked", "continue": "pending"}

    for policy, outcome in expected.items():
        body = {"type": "echo", "depends_on": [str(parent["_id"])], "on_parent_failure": policy}
        response = await api.post("/jobs", json=body, headers=ACME)
        assert response.status_code == 201
        assert response.json()["status"] == outcome, policy
