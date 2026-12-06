from typing import Any

import httpx
import pytest
from pydantic import ValidationError

from app.config import Settings
from app.models import MAX_PAYLOAD_DEPTH

ACME = {"X-API-Key": "key-acme"}


def nested(depth: int) -> dict[str, Any]:
    payload: dict[str, Any] = {}
    for _ in range(depth - 1):
        payload = {"n": payload}
    return payload


@pytest.mark.parametrize(
    ("payload", "reason"),
    [
        (nested(MAX_PAYLOAD_DEPTH + 1), "nested deeper"),
        ({"list": [nested(MAX_PAYLOAD_DEPTH)]}, "nested deeper"),
        ({"bad\x00key": 1}, "NUL"),
        ({"inner": {"bad\x00key": 1}}, "NUL"),
        ({"big": 2**70}, "64 bits"),
        ({"items": [1, -(2**64)]}, "64 bits"),
    ],
)
async def test_payload_that_mongodb_cannot_store_is_rejected_with_422_not_a_server_error(
    api: httpx.AsyncClient, payload: dict[str, Any], reason: str
) -> None:
    response = await api.post("/jobs", json={"type": "echo", "payload": payload}, headers=ACME)

    assert response.status_code == 422
    assert reason in response.json()["error"]["message"]


async def test_payload_at_the_nesting_limit_with_dollar_and_dotted_keys_is_stored_unchanged(
    api: httpx.AsyncClient,
) -> None:
    payload = {"deep": nested(MAX_PAYLOAD_DEPTH - 1), "$set": {"a.b": 1}, "max": 2**63 - 1}

    created = await api.post("/jobs", json={"type": "echo", "payload": payload}, headers=ACME)
    read = await api.get(f"/jobs/{created.json()['id']}", headers=ACME)

    assert created.status_code == 201
    assert read.json()["payload"] == payload


async def test_json_nested_far_beyond_the_limit_is_rejected_not_a_server_error(
    api: httpx.AsyncClient,
) -> None:
    body = '{"type":"echo","payload":' + '{"n":' * 5000 + "1" + "}" * 5000 + "}"

    response = await api.post(
        "/jobs", content=body, headers={**ACME, "content-type": "application/json"}
    )

    assert response.status_code == 422


@pytest.mark.parametrize(("heartbeat", "lease"), [(30, 30), (31, 30), (1, 0.5)])
def test_heartbeat_not_shorter_than_the_lease_is_refused_at_startup(
    heartbeat: float, lease: float
) -> None:
    with pytest.raises(ValidationError, match="HEARTBEAT_SECONDS must be smaller"):
        Settings(heartbeat_seconds=heartbeat, lease_seconds=lease)


def test_default_settings_keep_the_heartbeat_at_a_third_of_the_lease() -> None:
    settings = Settings()

    assert settings.heartbeat_seconds * 3 == settings.lease_seconds
