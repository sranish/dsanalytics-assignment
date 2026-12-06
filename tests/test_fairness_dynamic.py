import asyncio
from collections import Counter
from datetime import timedelta

import pytest

from app.db import Database
from app.queue import JobQueue
from app.seed import upsert_tenant
from tests.conftest import db_now
from tests.test_fairness import backlog, claim_tenants

IDEAL = {"acme": 0.2, "globex": 0.2, "initech": 0.6}
TOLERANCE = 0.05


@pytest.fixture
async def three_tenants(db: Database) -> None:
    await upsert_tenant(db, "globex", "key-globex", 1)
    await upsert_tenant(db, "initech", "key-initech", 3)


@pytest.fixture
async def two_tenants(db: Database) -> None:
    await upsert_tenant(db, "globex", "key-globex", 1)


async def claim_jobs(queue: JobQueue, count: int) -> list[tuple[str, int]]:
    claimed = []
    for _ in range(count):
        job = await queue.claim("w")
        assert job is not None
        claimed.append((job["tenant_id"], job["priority"]))
    return claimed


def share(order: list[str], tenant: str) -> float:
    return order.count(tenant) / len(order)


def longest_run(order: list[str], tenant: str) -> int:
    longest = current = 0
    for name in order:
        current = current + 1 if name == tenant else 0
        longest = max(longest, current)
    return longest


async def reset(db: Database) -> None:
    await db.jobs.delete_many({})
    await db.tenants.update_many({}, {"$set": {"vtime": 0}})


@pytest.mark.usefixtures("three_tenants")
async def test_weight_3_tenant_returning_from_idle_with_1000_urgent_jobs_gets_60_percent_not_more(
    queue: JobQueue, db: Database
) -> None:
    await backlog(db, "acme", 1500)
    await backlog(db, "globex", 1500)
    idle_phase = await claim_tenants(queue, 300)
    assert set(idle_phase) == {"acme", "globex"}

    await backlog(db, "initech", 1000, priority=9)
    order = await claim_tenants(queue, 500)

    for tenant, ideal in IDEAL.items():
        assert abs(share(order, tenant) - ideal) <= TOLERANCE, Counter(order)
    for start in range(0, len(order), 10):
        window = order[start : start + 10]
        assert 5 <= window.count("initech") <= 7, (start, window)
    assert longest_run(order, "initech") <= 3


@pytest.mark.usefixtures("two_tenants")
async def test_how_long_a_tenant_was_idle_does_not_change_what_it_gets_when_it_returns(
    queue: JobQueue, db: Database
) -> None:
    returns: dict[int, list[str]] = {}
    for idle_claims in (10, 100, 1000):
        await reset(db)
        await backlog(db, "acme", idle_claims + 100)
        assert set(await claim_tenants(queue, idle_claims)) == {"acme"}

        await backlog(db, "globex", 500)
        returns[idle_claims] = await claim_tenants(queue, 40)

    assert returns[10] == returns[100] == returns[1000], returns
    assert returns[10].count("globex") == 20
    assert longest_run(returns[10], "globex") == 1


@pytest.mark.usefixtures("two_tenants")
async def test_tenant_that_keeps_going_idle_and_returning_never_beats_its_share_after_a_return(
    queue: JobQueue, db: Database
) -> None:
    await backlog(db, "acme", 3000)
    served = Counter[str]()

    for cycle in range(6):
        idle = await claim_tenants(queue, 50 * (cycle + 1))
        assert set(idle) == {"acme"}, cycle

        await backlog(db, "globex", 30)
        busy = await claim_tenants(queue, 60)
        served.update(busy)

        assert busy.count("globex") == 30, (cycle, busy)
        assert longest_run(busy, "globex") == 1, (cycle, busy)
        assert busy[:2].count("globex") == 1, (cycle, busy)

    assert served["globex"] == 180


@pytest.mark.usefixtures("two_tenants")
async def test_jobs_waiting_for_their_run_time_earn_no_credit_while_not_ready(
    queue: JobQueue, db: Database
) -> None:
    await backlog(db, "acme", 600)
    await backlog(db, "globex", 200)
    later = await db_now(db) + timedelta(hours=1)
    await db.jobs.update_many(
        {"tenant_id": "globex"}, {"$set": {"run_at": later, "available_at": later}}
    )

    assert set(await claim_tenants(queue, 300)) == {"acme"}

    await db.jobs.update_many({"tenant_id": "globex"}, [{"$set": {"available_at": "$$NOW"}}])
    order = await claim_tenants(queue, 100)

    assert order.count("globex") == 50
    assert longest_run(order, "globex") == 1


async def test_priority_9_jobs_of_a_weight_1_tenant_cannot_take_share_from_a_weight_3_tenant(
    queue: JobQueue, db: Database
) -> None:
    await upsert_tenant(db, "initech", "key-initech", 3)
    await backlog(db, "acme", 400, priority=9)
    await backlog(db, "initech", 400, priority=0)

    order = await claim_tenants(queue, 200)

    assert order.count("acme") == 50 and order.count("initech") == 150
    for start in range(0, len(order), 4):
        assert order[start : start + 4].count("acme") == 1, order[start : start + 4]


@pytest.mark.usefixtures("three_tenants")
async def test_mixed_priorities_order_jobs_inside_each_tenant_but_not_the_tenant_shares(
    queue: JobQueue, db: Database
) -> None:
    for priority in (3, 9, 0, 7, 5, 1, 8, 2, 6, 4):
        for tenant in IDEAL:
            await backlog(db, tenant, 30, priority=priority)

    claimed = await claim_jobs(queue, 300)

    order = [tenant for tenant, _ in claimed]
    for tenant, ideal in IDEAL.items():
        assert abs(share(order, tenant) - ideal) <= TOLERANCE, Counter(order)
        priorities = [priority for name, priority in claimed if name == tenant]
        assert priorities == sorted(priorities, reverse=True), tenant


@pytest.mark.usefixtures("two_tenants")
async def test_urgent_burst_mid_stream_runs_first_inside_its_tenant_without_raising_its_share(
    queue: JobQueue, db: Database
) -> None:
    await backlog(db, "acme", 200, priority=0)
    await backlog(db, "globex", 200, priority=0)
    await claim_tenants(queue, 20)

    await backlog(db, "acme", 50, priority=9)
    claimed = await claim_jobs(queue, 40)

    acme = [priority for tenant, priority in claimed if tenant == "acme"]
    globex = [priority for tenant, priority in claimed if tenant == "globex"]
    assert len(acme) == len(globex) == 20
    assert acme == [9] * 20
    assert globex == [0] * 20


@pytest.mark.parametrize("round_number", range(5))
@pytest.mark.usefixtures("two_tenants")
async def test_tenant_joining_while_3_workers_claim_concurrently_gets_its_share_and_no_burst(
    queue: JobQueue, db: Database, round_number: int
) -> None:
    await backlog(db, "acme", 1200)
    order: list[str] = []
    joined_at: list[int] = []
    budget = iter(range(600))

    async def worker(name: str) -> None:
        for claim_number in budget:
            if claim_number == 200:
                joined_at.append(len(order))
                await backlog(db, "globex", 600, priority=9)
            job = await queue.claim(name)
            assert job is not None
            order.append(job["tenant_id"])

    await asyncio.gather(*(worker(f"w{index}") for index in range(3)))

    before, after = order[: joined_at[0]], order[joined_at[0] :]
    assert set(before) == {"acme"}
    assert abs(share(after, "globex") - 0.5) <= TOLERANCE, Counter(after)
    first_window = after[:20]
    assert first_window.count("globex") <= 11, first_window
    assert longest_run(after, "globex") <= 3, after
