from bson import ObjectId
from pymongo.asynchronous.client_session import AsyncClientSession

from app.db import WAITING_INDEX, Database, Doc

FAILED = ("dead", "canceled")


class WorkflowError(ValueError):
    pass


def topological_order(depends_on: dict[str, list[str]]) -> list[str]:
    unseen, open_, done = 0, 1, 2
    state = dict.fromkeys(depends_on, unseen)
    order: list[str] = []
    for root in depends_on:
        if state[root] != unseen:
            continue
        state[root] = open_
        path = [root]
        pending = [iter(depends_on[root])]
        while path:
            node = path[-1]
            for parent in pending[-1]:
                if parent not in state:
                    raise WorkflowError(f"job '{node}' depends on unknown key '{parent}'")
                if state[parent] == open_:
                    loop = [*path[path.index(parent) :], parent]
                    raise WorkflowError("dependency loop: " + " -> ".join(loop))
                if state[parent] == unseen:
                    state[parent] = open_
                    path.append(parent)
                    pending.append(iter(depends_on[parent]))
                    break
            else:
                state[node] = done
                order.append(node)
                path.pop()
                pending.pop()
    return order


def resolve(parents: list[ObjectId]) -> list[Doc]:
    remaining = {"$setDifference": ["$waiting_on", parents]}
    return [
        {
            "$set": {
                "waiting_on": remaining,
                "status": {"$cond": [{"$eq": [{"$size": remaining}, 0]}, "pending", "blocked"]},
                "updated_at": "$$NOW",
            }
        }
    ]


async def settle(db: Database, session: AsyncClientSession, job: Doc) -> None:
    if not job.get("child_count"):
        return
    if job["status"] == "succeeded":
        await db.jobs.update_many(
            {"waiting_on": job["_id"], "status": "blocked"},
            resolve([job["_id"]]),
            hint=WAITING_INDEX,
            session=session,
        )
    elif job["status"] in FAILED:
        await propagate_failure(db, session, job["_id"])


async def propagate_failure(db: Database, session: AsyncClientSession, root: ObjectId) -> None:
    frontier = [root]
    while frontier:
        waiting = {"waiting_on": {"$in": frontier}, "status": "blocked"}
        await db.jobs.update_many(
            {**waiting, "on_parent_failure": "continue"},
            resolve(frontier),
            hint=WAITING_INDEX,
            session=session,
        )
        cursor = db.jobs.find(
            {**waiting, "on_parent_failure": "cancel"}, {"_id": 1}, hint=WAITING_INDEX, session=session
        )
        doomed = [doc["_id"] async for doc in cursor]
        if doomed:
            await db.jobs.update_many(
                {"_id": {"$in": doomed}, "status": "blocked"},
                [
                    {
                        "$set": {
                            "status": "canceled",
                            "canceled_by": {
                                "$first": {"$setIntersection": ["$waiting_on", frontier]}
                            },
                            "error": "canceled because a parent job failed or was canceled",
                            "updated_at": "$$NOW",
                        }
                    }
                ],
                session=session,
            )
        frontier = doomed
