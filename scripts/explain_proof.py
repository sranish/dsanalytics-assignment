import asyncio
import json
import random
import sys
from datetime import datetime, timedelta
from typing import Any
from uuid import uuid4

from app.config import Settings
from app.db import CLAIM_INDEX, RECOVER_INDEX, Database, Doc, connect, ensure_indexes
from app.queue import CLAIM_SORT, EXPIRED_LEASE, ready_jobs

TENANT_SHARE = {"acme": 0.6, "globex": 0.3, "initech": 0.1}
BATCH = 10_000


def fake_job(now: datetime, rng: random.Random) -> Doc:
    tenant = rng.choices(list(TENANT_SHARE), weights=list(TENANT_SHARE.values()))[0]
    roll = rng.random()
    if roll < 0.70:
        status, available = "succeeded", now - timedelta(seconds=rng.uniform(0, 86_400))
    elif roll < 0.92:
        status, available = "pending", now - timedelta(seconds=rng.uniform(0, 3_600))
    elif roll < 0.9999:
        status, available = "pending", now + timedelta(seconds=rng.uniform(60, 3_600))
    else:
        status, available = "running", now - timedelta(seconds=rng.uniform(1, 60))
    return {
        "tenant_id": tenant,
        "type": "echo",
        "payload": {},
        "priority": rng.randint(0, 9),
        "status": status,
        "run_at": available,
        "available_at": available,
        "attempts": 0,
        "max_attempts": 3,
        "fencing_token": 0,
        "errors": [],
    }


def summarise(explain: Doc) -> Doc:
    stages: list[str] = []
    scan: Doc = {}
    node: Any = explain["queryPlanner"]["winningPlan"]
    node = node.get("queryPlan", node)
    while node:
        stages.append(node["stage"])
        if node["stage"] == "IXSCAN":
            scan = {"indexName": node["indexName"], "indexBounds": node["indexBounds"]}
        node = node.get("inputStage")
    stats = explain["executionStats"]
    return {
        "stages": " <- ".join(stages),
        **scan,
        "nReturned": stats["nReturned"],
        "totalKeysExamined": stats["totalKeysExamined"],
        "totalDocsExamined": stats["totalDocsExamined"],
        "executionTimeMillis": stats["executionTimeMillis"],
    }


async def explain(db: Database, query: Doc, sort: Doc | None, hint: str) -> Doc:
    command: Doc = {
        "findAndModify": "jobs",
        "query": query,
        "update": [{"$set": {"status": "running"}}],
        "hint": hint,
    }
    if sort:
        command["sort"] = sort
    return summarise(await db.command({"explain": command, "verbosity": "executionStats"}))


async def main(total: int) -> None:
    client = connect(Settings())
    db = client[f"explain_{uuid4().hex[:8]}"]
    try:
        await ensure_indexes(db)
        await db.tenants.insert_one({"_id": "acme", "vtime": 0})
        cursor = await db.tenants.aggregate([{"$project": {"now": "$$NOW"}}])
        now: datetime = (await cursor.to_list())[0]["now"]
        rng = random.Random(7)
        for start in range(0, total, BATCH):
            await db.jobs.insert_many(
                [fake_job(now, rng) for _ in range(min(BATCH, total - start))], ordered=False
            )
        counts = {
            row["_id"]: row["n"]
            async for row in await db.jobs.aggregate(
                [{"$group": {"_id": "$status", "n": {"$sum": 1}}}]
            )
        }
        report = {
            "mongodb": (await client.server_info())["version"],
            "jobs": {"total": total, **counts},
            "claim": await explain(db, ready_jobs("acme", now), dict(CLAIM_SORT), CLAIM_INDEX),
            "recover": await explain(db, EXPIRED_LEASE, None, RECOVER_INDEX),
        }
        print(json.dumps(report, indent=2, default=str))
    finally:
        await client.drop_database(db.name)
        await client.close()


if __name__ == "__main__":
    asyncio.run(main(int(sys.argv[1]) if len(sys.argv) > 1 else 200_000))
