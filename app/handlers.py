import asyncio
import random
from collections.abc import Awaitable, Callable
from typing import Any

Payload = dict[str, Any]
Handler = Callable[[Payload], Awaitable[Any]]


class PermanentError(Exception):
    pass


async def echo(payload: Payload) -> Any:
    return payload


async def sleep(payload: Payload) -> Any:
    seconds = float(payload.get("seconds", 1))
    await asyncio.sleep(seconds)
    return {"slept": seconds}


async def fail(payload: Payload) -> Any:
    if payload.get("permanent"):
        raise PermanentError(str(payload.get("message", "permanent failure")))
    raise RuntimeError(str(payload.get("message", "job failed")))


async def flaky(payload: Payload) -> Any:
    if random.random() < float(payload.get("fail_rate", 0.5)):
        raise RuntimeError("flaky failure")
    return payload


HANDLERS: dict[str, Handler] = {"echo": echo, "sleep": sleep, "fail": fail, "flaky": flaky}
