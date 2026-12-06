import asyncio
from collections import Counter

import pytest

from app.db import Database, Doc
from app.queue import JobQueue
from app.seed import upsert_tenant
from tests.conftest import db_now

IDEAL = {"acme": 0.2, "globex": 0.2, "initech": 0.6}


async def backlog(db: Database, tenant: str, count: int, priority: int = 0) -> None:
    now = await db_now(db)
    await db.jobs.insert_many(
        [
            {
                "tenant_id": tenant,
                "type": "echo",
                "payload": {},
                "priority": priority,
                "status": "pending",
                "run_at": now,
                "available_at": now,
                "attempts": 0,
                "max_attempts": 3,
                "timeout_seconds": 300,
                "fencing_token": 0,
                "errors": [],
            }
            for _ in range(count)
        ]
    )


async def claim_tenants(queue: JobQueue, count: int) -> list[str]:
    order = []
    for _ in range(count):
        job = await queue.claim("w")
        assert job is not None
        order.append(job["tenant_id"])
    return order


@pytest.fixture
async def three_tenants(db: Database) -> None:
    await upsert_tenant(db, "globex", "key-globex", 1)
    await upsert_tenant(db, "initech", "key-initech", 3)


@pytest.mark.usefixtures("three_tenants")
async def test_weights_1_1_3_give_shares_within_5_points_over_1000_claims_by_3_workers(
    queue: JobQueue, db: Database
) -> None:
    for tenant in IDEAL:
        await backlog(db, tenant, 700)
    remaining = iter(range(1000))

    async def worker(name: str) -> list[Doc]:
        mine = []
        for _ in remaining:
            job = await queue.claim(name)
            assert job is not None
            mine.append(job)
        return mine

    batches = await asyncio.gather(*(worker(f"w{i}") for i in range(3)))
    counts = Counter(job["tenant_id"] for batch in batches for job in batch)

    assert sum(counts.values()) == 1000
    for tenant, ideal in IDEAL.items():
        assert abs(counts[tenant] / 1000 - ideal) <= 0.05, counts


@pytest.mark.usefixtures("three_tenants")
async def test_backlogged_tenants_follow_the_exact_stride_pattern(
    queue: JobQueue, db: Database
) -> None:
    for tenant in IDEAL:
        await backlog(db, tenant, 20)

    order = await claim_tenants(queue, 10)

    assert order == ["acme", "globex", "initech", "initech", "initech"] * 2


async def test_late_small_tenant_starts_quickly_behind_a_huge_backlog(
    queue: JobQueue, db: Database
) -> None:
    await upsert_tenant(db, "globex", "key-globex", 1)
    await backlog(db, "acme", 2000)
    assert set(await claim_tenants(queue, 50)) == {"acme"}

    await backlog(db, "globex", 5)
    order = await claim_tenants(queue, 12)

    assert order.count("globex") == 5
    assert order.index("globex") <= 1


async def test_idle_tenant_gets_no_burst_when_it_returns(queue: JobQueue, db: Database) -> None:
    await upsert_tenant(db, "globex", "key-globex", 1)
    await backlog(db, "acme", 400)
    assert set(await claim_tenants(queue, 200)) == {"acme"}

    await backlog(db, "globex", 100)
    order = await claim_tenants(queue, 40)

    assert 19 <= order.count("globex") <= 21, order
    assert max(len(run) for run in "".join(t[0] for t in order).split("a")) <= 1


async def test_single_busy_tenant_uses_every_claim(queue: JobQueue, db: Database) -> None:
    await upsert_tenant(db, "globex", "key-globex", 1)
    await upsert_tenant(db, "initech", "key-initech", 3)
    await backlog(db, "acme", 30)

    assert await claim_tenants(queue, 30) == ["acme"] * 30
    assert await queue.claim("w") is None


async def test_high_priority_never_lets_a_tenant_jump_ahead_of_others(
    queue: JobQueue, db: Database
) -> None:
    await upsert_tenant(db, "globex", "key-globex", 1)
    await backlog(db, "acme", 20, priority=9)
    await backlog(db, "globex", 20, priority=0)

    order = await claim_tenants(queue, 20)

    assert order == ["acme", "globex"] * 10


async def test_tenant_added_later_starts_level_with_the_others(
    queue: JobQueue, db: Database
) -> None:
    await backlog(db, "acme", 200)
    await claim_tenants(queue, 100)

    await upsert_tenant(db, "globex", "key-globex", 1)
    await backlog(db, "globex", 50)
    order = await claim_tenants(queue, 20)

    assert 9 <= order.count("globex") <= 11, order
