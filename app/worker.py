import asyncio
import contextlib
import logging
import random
import signal
import time
from typing import Any

from pymongo.errors import PyMongoError

from app.config import Settings
from app.db import Doc, connect, wait_for_mongo
from app.handlers import HANDLERS, PermanentError
from app.queue import JobQueue, LeaseLost
from app.schedules import run_due_schedules

log = logging.getLogger("worker")


class Worker:
    def __init__(self, queue: JobQueue, settings: Settings) -> None:
        self.queue = queue
        self.settings = settings
        self.worker_id = settings.worker_id
        self._stop = asyncio.Event()
        self._stopped_at: float | None = None

    def stop(self) -> None:
        if self._stopped_at is None:
            self._stopped_at = time.monotonic()
        self._stop.set()

    async def run(self) -> None:
        log.info("worker %s started", self.worker_id)
        maintenance = asyncio.create_task(self._maintain())
        try:
            while not self._stop.is_set():
                try:
                    await self.queue.recover_expired()
                    job = await self.queue.claim(self.worker_id)
                except Exception as exc:
                    log.warning("claim failed, backing off: %r", exc)
                    await self._pause(1.0, 2.0)
                    continue
                if job is None:
                    await self._pause(
                        self.settings.idle_poll_min_seconds, self.settings.idle_poll_max_seconds
                    )
                    continue
                await self._execute(job)
        finally:
            maintenance.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await maintenance
        log.info("worker %s stopped", self.worker_id)

    async def _maintain(self) -> None:
        while not self._stop.is_set():
            for name, task in (
                ("cron", lambda: run_due_schedules(self.queue.db)),
                ("lease recovery", self.queue.recover_expired),
            ):
                try:
                    await task()
                except Exception as exc:
                    log.warning("%s failed: %r", name, exc)
            await self._pause(
                self.settings.maintenance_seconds * 0.5, self.settings.maintenance_seconds
            )

    async def _pause(self, low: float, high: float) -> None:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._stop.wait(), timeout=random.uniform(low, high))

    async def _execute(self, job: Doc) -> None:
        job_id, token = job["_id"], job["fencing_token"]
        log.info("job %s claimed token=%s attempt=%s", job_id, token, job["attempts"])
        handler = HANDLERS.get(job["type"])
        task: asyncio.Task[Any] | None = None
        try:
            if handler is None:
                message = f"unknown job type {job['type']!r}"
                await self.queue.fail(job_id, token, message, self.worker_id, permanent=True)
                return
            task = asyncio.create_task(handler(job["payload"]))
            if await self._supervise(task, job):
                await self._save_outcome(task, job)
        except LeaseLost:
            log.warning("job %s lease lost token=%s, result discarded", job_id, token)
            with contextlib.suppress(LeaseLost, PyMongoError):
                await self.queue.finish_cancel(job_id, token)
        except PyMongoError as exc:
            log.warning("job %s outcome not saved, lease will expire: %s", job_id, exc)
        except Exception as exc:
            log.exception("job %s abandoned after unexpected error: %r", job_id, exc)
        finally:
            if task is not None:
                await self._abandon(task)

    async def _save_outcome(self, task: asyncio.Task[Any], job: Doc) -> None:
        job_id, token = job["_id"], job["fencing_token"]
        try:
            result = task.result()
        except PermanentError as exc:
            await self.queue.fail(job_id, token, str(exc), self.worker_id, permanent=True)
            return
        except asyncio.CancelledError:
            await self.queue.fail(job_id, token, "handler was cancelled", self.worker_id)
            return
        except Exception as exc:
            await self.queue.fail(job_id, token, f"{type(exc).__name__}: {exc}", self.worker_id)
            return
        try:
            await self.queue.complete(job_id, token, result)
            log.info("job %s succeeded token=%s", job_id, token)
        except (LeaseLost, PyMongoError):
            raise
        except Exception as exc:
            message = f"result could not be stored: {exc}"
            await self.queue.fail(job_id, token, message, self.worker_id, permanent=True)

    async def _supervise(self, task: asyncio.Task[Any], job: Doc) -> bool:
        job_id, token = job["_id"], job["fencing_token"]
        started = renewed = time.monotonic()
        while True:
            remaining = job["timeout_seconds"] - (time.monotonic() - started)
            pause = max(0.0, min(self.settings.heartbeat_seconds, remaining))
            done, _ = await asyncio.wait({task}, timeout=pause)
            if done:
                return True
            now = time.monotonic()
            if now - started >= job["timeout_seconds"]:
                await self._abandon(task)
                message = f"timed out after {job['timeout_seconds']}s"
                await self.queue.fail(job_id, token, message, self.worker_id)
                return False
            if (
                self._stopped_at is not None
                and now - self._stopped_at > self.settings.shutdown_grace_seconds
            ):
                await self._abandon(task)
                await self.queue.release(job_id, token)
                return False
            try:
                lease = await self.queue.heartbeat(job_id, token)
                renewed = time.monotonic()
            except PyMongoError as exc:
                if time.monotonic() - renewed > self.settings.lease_seconds:
                    raise LeaseLost(str(job_id)) from exc
                continue
            if lease.get("cancel_requested"):
                await self._abandon(task)
                await self.queue.finish_cancel(job_id, token)
                log.info("job %s canceled on request token=%s", job_id, token)
                return False

    @staticmethod
    async def _abandon(task: asyncio.Task[Any]) -> None:
        if task.done():
            return
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await task


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    settings = Settings()
    client = connect(settings)
    await wait_for_mongo(client)
    worker = Worker(JobQueue(client, client[settings.mongo_db], settings), settings)
    loop = asyncio.get_running_loop()
    for signum in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(signum, worker.stop)
    try:
        await worker.run()
    finally:
        await client.close()


if __name__ == "__main__":
    asyncio.run(main())
