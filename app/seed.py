import asyncio
import logging

from app.auth import hash_api_key
from app.config import Settings
from app.db import Database, connect, ensure_indexes, wait_for_mongo
from app.queue import stride_for

log = logging.getLogger("seed")


def parse_tenants(spec: str) -> list[tuple[str, str, int]]:
    tenants = []
    for item in filter(None, (part.strip() for part in spec.split(","))):
        name, key, weight = item.split(":")
        tenants.append((name, key, int(weight)))
    return tenants


async def upsert_tenant(db: Database, name: str, key: str, weight: int) -> None:
    furthest = await db.tenants.find_one(sort=[("vtime", -1)])
    await db.tenants.update_one(
        {"_id": name},
        {
            "$set": {"key_hash": hash_api_key(key), "weight": weight, "stride": stride_for(weight)},
            "$setOnInsert": {"vtime": furthest["vtime"] if furthest else 0},
        },
        upsert=True,
    )


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    settings = Settings()
    client = connect(settings)
    await wait_for_mongo(client)
    db = client[settings.mongo_db]
    await ensure_indexes(db)
    for name, key, weight in parse_tenants(settings.seed_tenants):
        await upsert_tenant(db, name, key, weight)
        log.info("tenant %s ready with weight %s", name, weight)
    await client.close()


if __name__ == "__main__":
    asyncio.run(main())
