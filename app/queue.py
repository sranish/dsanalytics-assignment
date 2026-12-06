import random
from datetime import datetime
from typing import Any

from bson import ObjectId
from pymongo import ReturnDocument
from pymongo.asynchronous.client_session import AsyncClientSession

from app.config import Settings
from app.dag import settle
from app.db import CLAIM_INDEX, RECOVER_INDEX, Client, Database, Doc, in_transaction

MAX_ERRORS = 10
MAX_ATTEMPTS_LIMIT = 10
STRIDE_SCALE = 2_520_000
CLAIM_SORT = [("priority", -1), ("available_at", 1)]
EXPIRED_LEASE = {"status": "running", "$expr": {"$lte": ["$available_at", "$$NOW"]}}

_rng = random.Random()


class LeaseLost(Exception):
    pass


def ready_jobs(tenant_id: str, now: datetime) -> Doc:
    return {"tenant_id": tenant_id, "status": "pending", "available_at": {"$lte": now}}


def stride_for(weight: int) -> int:
    return STRIDE_SCALE // weight


def backoff_delay(attempt: int, base: float, cap: float, rng: random.Random = _rng) -> float:
    return min(cap, base * 2 ** (attempt - 1)) * rng.uniform(0.5, 1.0)


class JobQueue:
    def __init__(self, client: Client, db: Database, settings: Settings) -> None:
        self.client = client
        self.db = db
        self.settings = settings
        self.lease_ms = int(settings.lease_seconds * 1000)

    async def claim(self, worker_id: str) -> Doc | None:
        return await in_transaction(self.db, lambda s: self._claim(s, worker_id))

    async def _claim(self, session: AsyncClientSession, worker_id: str) -> Doc | None:
        cursor = await self.db.tenants.aggregate(
            [
                {"$sort": {"vtime": 1, "_id": 1}},
                {"$project": {"vtime": 1, "stride": 1, "now": "$$NOW"}},
            ],
            session=session,
        )
        tenants = await cursor.to_list()
        skipped: list[str] = []
        for tenant in tenants:
            job = await self.db.jobs.find_one_and_update(
                ready_jobs(tenant["_id"], tenant["now"]),
                [
                    {
                        "$set": {
                            "status": "running",
                            "fencing_token": {"$add": ["$fencing_token", 1]},
                            "attempts": {"$add": ["$attempts", 1]},
                            "available_at": {"$add": ["$$NOW", self.lease_ms]},
                            "lease_owner": worker_id,
                            "updated_at": "$$NOW",
                        }
                    }
                ],
                sort=CLAIM_SORT,
                hint=CLAIM_INDEX,
                return_document=ReturnDocument.AFTER,
                session=session,
            )
            if job is None:
                skipped.append(tenant["_id"])
                continue
            await self.db.tenants.update_one(
                {"_id": tenant["_id"]}, {"$inc": {"vtime": tenant["stride"]}}, session=session
            )
            if skipped:
                await self.db.tenants.update_many(
                    {"_id": {"$in": skipped}, "vtime": {"$lt": tenant["vtime"]}},
                    {"$set": {"vtime": tenant["vtime"]}},
                    session=session,
                )
            return job
        return None

    async def recover_expired(self) -> int:
        recovered = 0
        update = self._failure("lease expired", "$lease_owner", permanent=False)
        while await self._transition(EXPIRED_LEASE, update, hint=RECOVER_INDEX) is not None:
            recovered += 1
        return recovered

    async def heartbeat(self, job_id: ObjectId, token: int) -> Doc:
        doc = await self.db.jobs.find_one_and_update(
            self._owned(job_id, token),
            [
                {
                    "$set": {
                        "available_at": {"$add": ["$$NOW", self.lease_ms]},
                        "updated_at": "$$NOW",
                    }
                }
            ],
            return_document=ReturnDocument.AFTER,
        )
        if doc is None:
            raise LeaseLost(str(job_id))
        return doc

    async def complete(self, job_id: ObjectId, token: int, result: Any) -> None:
        await self._fenced(
            self._writable(job_id, token),
            {
                "status": "succeeded",
                "result": {"$literal": result},
                "error": None,
                "lease_owner": None,
                "updated_at": "$$NOW",
            },
        )

    async def fail(
        self, job_id: ObjectId, token: int, message: str, worker_id: str, permanent: bool = False
    ) -> None:
        update = self._failure(message, {"$literal": worker_id}, permanent)
        if await self._transition(self._writable(job_id, token), update) is None:
            raise LeaseLost(str(job_id))

    async def release(self, job_id: ObjectId, token: int) -> None:
        await self._fenced(
            self._writable(job_id, token),
            {
                "status": "pending",
                "available_at": "$$NOW",
                "attempts": {"$max": [0, {"$subtract": ["$attempts", 1]}]},
                "lease_owner": None,
                "updated_at": "$$NOW",
            },
        )

    async def finish_cancel(self, job_id: ObjectId, token: int) -> None:
        await self._fenced(
            {**self._owned(job_id, token), "cancel_requested": True},
            {"status": "canceled", "lease_owner": None, "updated_at": "$$NOW"},
        )

    async def _fenced(self, query: Doc, fields: Doc) -> None:
        if await self._transition(query, [{"$set": fields}]) is None:
            raise LeaseLost(str(query["_id"]))

    async def _transition(
        self, query: Doc, update: list[Doc], hint: str | None = None
    ) -> Doc | None:
        async def apply(session: AsyncClientSession) -> Doc | None:
            job = await self.db.jobs.find_one_and_update(
                query,
                update,
                hint=hint,
                return_document=ReturnDocument.AFTER,
                session=session,
            )
            if job is not None:
                await settle(self.db, session, job)
            return job

        return await in_transaction(self.db, apply)

    @staticmethod
    def _owned(job_id: ObjectId, token: int) -> Doc:
        return {
            "_id": job_id,
            "fencing_token": token,
            "status": "running",
            "$expr": {"$gt": ["$available_at", "$$NOW"]},
        }

    @classmethod
    def _writable(cls, job_id: ObjectId, token: int) -> Doc:
        return {**cls._owned(job_id, token), "cancel_requested": {"$ne": True}}

    def _failure(self, message: str, worker: Any, permanent: bool) -> list[Doc]:
        delays_ms = [
            int(
                backoff_delay(
                    attempt,
                    self.settings.backoff_base_seconds,
                    self.settings.backoff_cap_seconds,
                )
                * 1000
            )
            for attempt in range(1, MAX_ATTEMPTS_LIMIT + 1)
        ]
        exhausted: Any = True if permanent else {"$gte": ["$attempts", "$max_attempts"]}
        canceling = {"$eq": ["$cancel_requested", True]}
        delay = {
            "$arrayElemAt": [
                delays_ms,
                {"$subtract": [{"$min": [{"$max": ["$attempts", 1]}, MAX_ATTEMPTS_LIMIT]}, 1]},
            ]
        }
        entry = {
            "at": "$$NOW",
            "worker_id": worker,
            "attempt": "$attempts",
            "message": {"$literal": message},
        }
        return [
            {
                "$set": {
                    "status": {
                        "$cond": [canceling, "canceled", {"$cond": [exhausted, "dead", "pending"]}]
                    },
                    "available_at": {
                        "$cond": [
                            {"$or": [canceling, exhausted]},
                            "$available_at",
                            {"$add": ["$$NOW", delay]},
                        ]
                    },
                    "errors": {"$slice": [{"$concatArrays": ["$errors", [entry]]}, -MAX_ERRORS]},
                    "error": {"$literal": message},
                    "lease_owner": None,
                    "updated_at": "$$NOW",
                }
            }
        ]
