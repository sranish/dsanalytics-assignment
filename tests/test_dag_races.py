import asyncio

import httpx
import pytest

from app.db import Client, Database
from app.queue import JobQueue
from tests.conftest import fast_settings
from tests.test_dag import ACME, claim_all, kill, status, step, succeed, workflow

ROUNDS = range(20)
POLICY_AT_CREATION = [("cancel", "canceled"), ("hold", "blocked"), ("continue", "pending")]


@pytest.fixture
def queue(client: Client, db: Database) -> JobQueue:
    return JobQueue(client, db, fast_settings(lease_seconds=30))


async def run_one(queue: JobQueue, job_id: str) -> None:
    claimed = await claim_all(queue)
    assert job_id in claimed, (job_id, list(claimed))
    await succeed(queue, claimed[job_id])


async def statuses(api: httpx.AsyncClient, ids: dict[str, str]) -> dict[str, str]:
    return {key: (await status(api, job_id))["status"] for key, job_id in ids.items()}


async def diamond(api: httpx.AsyncClient) -> dict[str, str]:
    return await workflow(
        api, step("a"), step("b", "a"), step("c", "a"), step("d", "b", "c"), step("e", "d")
    )


async def test_diamond_child_stays_blocked_while_one_of_its_two_parents_is_unfinished(
    api: httpx.AsyncClient, queue: JobQueue
) -> None:
    ids = await diamond(api)
    await run_one(queue, ids["a"])
    parents = await claim_all(queue)
    assert set(parents) == {ids["b"], ids["c"]}

    await succeed(queue, parents[ids["b"]])

    child = await status(api, ids["d"])
    assert child["status"] == "blocked" and child["waiting_on"] == [ids["c"]]
    assert await queue.claim("w") is None
    assert (await status(api, ids["e"]))["status"] == "blocked"


@pytest.mark.parametrize("round_number", ROUNDS)
async def test_diamond_parents_finishing_together_release_the_child_once_and_not_its_child(
    api: httpx.AsyncClient, queue: JobQueue, db: Database, round_number: int
) -> None:
    ids = await diamond(api)
    await run_one(queue, ids["a"])
    parents = await claim_all(queue)

    await asyncio.gather(succeed(queue, parents[ids["b"]]), succeed(queue, parents[ids["c"]]))

    child = await status(api, ids["d"])
    assert child["status"] == "pending" and child["waiting_on"] == []
    assert (await status(api, ids["e"]))["status"] == "blocked"
    attempts = await asyncio.gather(*(queue.claim(f"w{i}") for i in range(6)))
    claims = [job for job in attempts if job is not None]
    assert [str(job["_id"]) for job in claims] == [ids["d"]]
    await succeed(queue, claims[0])
    assert (await status(api, ids["e"]))["status"] == "pending"
    stored = await db.jobs.find_one({"_id": claims[0]["_id"]})
    assert stored is not None
    assert stored["attempts"] == 1 and stored["fencing_token"] == 1


@pytest.mark.parametrize("round_number", ROUNDS)
async def test_diamond_with_one_parent_succeeding_while_the_other_dies_cancels_the_child(
    api: httpx.AsyncClient, queue: JobQueue, db: Database, round_number: int
) -> None:
    ids = await diamond(api)
    await run_one(queue, ids["a"])
    parents = await claim_all(queue)

    await asyncio.gather(succeed(queue, parents[ids["b"]]), kill(queue, parents[ids["c"]]))

    child = await status(api, ids["d"])
    assert child["status"] == "canceled" and child["canceled_by"] == ids["c"]
    grandchild = await status(api, ids["e"])
    assert grandchild["status"] == "canceled" and grandchild["canceled_by"] == ids["d"]
    assert await queue.claim("w") is None
    assert await db.jobs.count_documents({"status": "canceled"}) == 2
    assert await db.jobs.count_documents({"attempts": {"$gt": 1}}) == 0


@pytest.mark.parametrize("round_number", ROUNDS)
async def test_two_parents_dying_together_cancel_a_shared_descendant_once_per_policy(
    api: httpx.AsyncClient, queue: JobQueue, round_number: int
) -> None:
    ids = await workflow(
        api,
        step("r1"),
        step("r2"),
        step("x", "r1"),
        step("d", "r1", "r2", "x"),
        step("e", "d"),
        step("h", "d", on_parent_failure="hold"),
        step("k", "d", "e", on_parent_failure="continue"),
    )
    roots = await claim_all(queue)
    assert set(roots) == {ids["r1"], ids["r2"]}

    await asyncio.gather(kill(queue, roots[ids["r1"]]), kill(queue, roots[ids["r2"]]))

    assert await statuses(api, ids) == {
        "r1": "dead",
        "r2": "dead",
        "x": "canceled",
        "d": "canceled",
        "e": "canceled",
        "h": "blocked",
        "k": "pending",
    }
    assert (await status(api, ids["d"]))["canceled_by"] in (ids["r1"], ids["r2"])
    assert (await status(api, ids["x"]))["canceled_by"] == ids["r1"]
    assert (await status(api, ids["e"]))["canceled_by"] == ids["d"]
    assert (await status(api, ids["k"]))["waiting_on"] == []
    runnable = await claim_all(queue)
    assert set(runnable) == {ids["k"]} and runnable[ids["k"]]["attempts"] == 1


async def test_failure_paths_of_different_length_cancel_the_shared_descendant_once(
    api: httpx.AsyncClient, queue: JobQueue
) -> None:
    ids = await workflow(
        api,
        step("root"),
        step("a", "root"),
        step("b", "a"),
        step("j", "root", "b"),
        step("leaf", "j"),
        step("other"),
        step("c", "root", "other", "b", on_parent_failure="continue"),
    )
    claimed = await claim_all(queue)

    await kill(queue, claimed[ids["root"]])

    assert await statuses(api, ids) == {
        "root": "dead",
        "a": "canceled",
        "b": "canceled",
        "j": "canceled",
        "leaf": "canceled",
        "other": "running",
        "c": "blocked",
    }
    assert (await status(api, ids["j"]))["canceled_by"] == ids["root"]
    assert (await status(api, ids["b"]))["canceled_by"] == ids["a"]
    assert (await status(api, ids["leaf"]))["canceled_by"] == ids["j"]
    assert (await status(api, ids["c"]))["waiting_on"] == [ids["other"]]
    assert await queue.claim("w") is None
    await succeed(queue, claimed[ids["other"]])
    assert (await status(api, ids["c"]))["status"] == "pending"


@pytest.mark.parametrize("round_number", ROUNDS)
async def test_cancel_racing_the_unblock_always_ends_canceled_and_never_runnable(
    api: httpx.AsyncClient, queue: JobQueue, round_number: int
) -> None:
    ids = await workflow(api, step("a"), step("b", "a"), step("c", "b"))
    parents = await claim_all(queue)

    response, _ = await asyncio.gather(
        api.post(f"/jobs/{ids['b']}/cancel", headers=ACME), succeed(queue, parents[ids["a"]])
    )

    assert response.status_code == 200, response.text
    assert await statuses(api, ids) == {"a": "succeeded", "b": "canceled", "c": "canceled"}
    assert (await status(api, ids["c"]))["canceled_by"] == ids["b"]
    assert await queue.claim("w") is None


@pytest.mark.parametrize("round_number", ROUNDS)
@pytest.mark.parametrize(("policy", "expected"), POLICY_AT_CREATION)
async def test_child_created_while_its_parent_dies_follows_its_policy_and_is_never_stranded(
    api: httpx.AsyncClient, queue: JobQueue, round_number: int, policy: str, expected: str
) -> None:
    ids = await workflow(api, step("p"))
    running = await claim_all(queue)
    body = {"type": "echo", "depends_on": [ids["p"]], "on_parent_failure": policy}

    response, _ = await asyncio.gather(
        api.post("/jobs", json=body, headers=ACME), kill(queue, running[ids["p"]])
    )

    assert response.status_code == 201, response.text
    child = await status(api, response.json()["id"])
    assert child["status"] == expected, child
    if policy == "hold":
        assert child["waiting_on"] == [ids["p"]]


async def test_replay_after_a_cascade_resolves_each_child_once_and_keeps_canceled_ones_canceled(
    api: httpx.AsyncClient, queue: JobQueue
) -> None:
    ids = await workflow(
        api,
        step("p"),
        step("q"),
        step("cancel", "p", "q"),
        step("hold", "p", "q", on_parent_failure="hold"),
        step("cont", "p", "q", on_parent_failure="continue"),
        step("after", "cont"),
    )
    after_failure = {
        "p": "dead",
        "q": "running",
        "cancel": "canceled",
        "hold": "blocked",
        "cont": "blocked",
        "after": "blocked",
    }
    first = await claim_all(queue)

    await kill(queue, first[ids["p"]])
    assert await statuses(api, ids) == after_failure
    assert (await status(api, ids["cont"]))["waiting_on"] == [ids["q"]]
    assert sorted((await status(api, ids["hold"]))["waiting_on"]) == sorted([ids["p"], ids["q"]])

    assert (await api.post(f"/dlq/{ids['p']}/replay", headers=ACME)).status_code == 200
    second = await claim_all(queue)
    assert set(second) == {ids["p"]}
    await kill(queue, second[ids["p"]])
    assert await statuses(api, ids) == after_failure
    assert (await status(api, ids["cont"]))["waiting_on"] == [ids["q"]]

    assert (await api.post(f"/dlq/{ids['p']}/replay", headers=ACME)).status_code == 200
    third = await claim_all(queue)
    await asyncio.gather(succeed(queue, third[ids["p"]]), succeed(queue, first[ids["q"]]))

    assert await statuses(api, ids) == {
        "p": "succeeded",
        "q": "succeeded",
        "cancel": "canceled",
        "hold": "pending",
        "cont": "pending",
        "after": "blocked",
    }
    runnable = await claim_all(queue)
    assert set(runnable) == {ids["hold"], ids["cont"]}
    assert all(job["attempts"] == 1 and job["fencing_token"] == 1 for job in runnable.values())
    await succeed(queue, runnable[ids["cont"]])
    assert (await status(api, ids["after"]))["status"] == "pending"


@pytest.mark.parametrize("round_number", ROUNDS)
async def test_hold_child_created_while_its_dead_parent_is_replayed_is_released_by_the_replay(
    api: httpx.AsyncClient, queue: JobQueue, round_number: int
) -> None:
    ids = await workflow(api, step("p"))
    running = await claim_all(queue)
    await kill(queue, running[ids["p"]])
    body = {"type": "echo", "depends_on": [ids["p"]], "on_parent_failure": "hold"}

    created, replay = await asyncio.gather(
        api.post("/jobs", json=body, headers=ACME),
        api.post(f"/dlq/{ids['p']}/replay", headers=ACME),
    )

    assert created.status_code == 201 and replay.status_code == 200
    child_id = created.json()["id"]
    assert (await status(api, child_id))["status"] == "blocked"
    await run_one(queue, ids["p"])
    assert (await status(api, child_id))["status"] == "pending"
