"""Safe status has its own client model and does not request sandbox configuration."""

from __future__ import annotations

import asyncio

import httpx
import pytest

from briq_cloud import AsyncBriq, Briq, BriqError, SandboxStatus

ROW = {
    "id": "bq_one",
    "name": "one",
    "size": "nano",
    "state": "sleeping",
    "sleep": "1h",
    "createdAt": "2026-11-17T12:00:00Z",
    "startedAt": None,
    "sleepsAt": None,
    "lastUsedAt": None,
    "costCentsSoFar": 0.5,
}


def reply(request: httpx.Request) -> httpx.Response:
    assert request.url.path == "/v1/briqs/bq_one/status"
    assert request.headers["authorization"] == "Bearer scoped-bearer"
    return httpx.Response(200, json={"sandbox": ROW, "costLine": "cost"})


def test_sync_safe_status() -> None:
    with Briq("scoped-bearer", transport=httpx.MockTransport(reply)) as client:
        status = client.sandbox_status("bq_one")
        assert isinstance(status, SandboxStatus)
        assert status.id == "bq_one"
        assert status.cost_cents_so_far == 0.5
        assert status.started_at is None
        assert not hasattr(status, "image")


def test_async_safe_status() -> None:
    async def run() -> None:
        async with AsyncBriq("scoped-bearer", transport=httpx.MockTransport(reply)) as client:
            assert (await client.sandbox_status("bq_one")).state == "sleeping"

    asyncio.run(run())


def test_safe_status_requires_its_own_complete_shape() -> None:
    transport = httpx.MockTransport(
        lambda request: httpx.Response(200, json={"sandbox": {"id": "bq_one"}})
    )
    with Briq("scoped-bearer", transport=transport) as client, pytest.raises(BriqError):
        client.sandbox_status("bq_one")


def test_scoped_status_does_not_imply_full_sandbox_reconnect() -> None:
    paths: list[str] = []

    def refuse(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        return httpx.Response(
            403,
            json={"error": {"code": "forbidden", "message": "sandbox operation is not permitted"}},
        )

    with Briq("scoped-bearer", transport=httpx.MockTransport(refuse)) as client:
        with pytest.raises(BriqError) as error:
            client.sandbox("bq_one")
        assert error.value.api_code == "forbidden"
    assert paths == ["/v1/briqs/bq_one"]


def test_async_scoped_status_does_not_imply_full_sandbox_reconnect() -> None:
    paths: list[str] = []

    def refuse(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        return httpx.Response(
            403,
            json={"error": {"code": "forbidden", "message": "sandbox operation is not permitted"}},
        )

    async def run() -> None:
        async with AsyncBriq("scoped-bearer", transport=httpx.MockTransport(refuse)) as client:
            with pytest.raises(BriqError) as error:
                await client.sandbox("bq_one")
            assert error.value.api_code == "forbidden"

    asyncio.run(run())
    assert paths == ["/v1/briqs/bq_one"]
