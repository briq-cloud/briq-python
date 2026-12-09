"""A team's volumes: the four calls, one path segment each, in both clients."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import httpx
import pytest

from briq_cloud import AsyncBriq, Briq, BriqError, Volume

ROW: dict[str, Any] = {
    "id": "vol_one",
    "name": "deps-app",
    "gb": 20,
    "region": "eu",
    "state": "live",
    "generation": 3,
    "idleDays": 7,
    "lastUsedAt": "2026-12-01T10:00:00Z",
    "expiresAt": "2026-12-08T10:00:00Z",
    "briqs": ["bq_a"],
    "publishedBy": None,
    "publishedAt": None,
    "deletedAt": None,
}
SEEN: list[tuple[str, str, Any]] = []


def reply(request: httpx.Request) -> httpx.Response:
    body = json.loads(request.content) if request.content else None
    SEEN.append((request.method, request.url.raw_path.decode(), body))
    if request.url.path == "/v1/volumes":
        return httpx.Response(200, json={"volumes": [ROW]})
    if request.method == "DELETE":
        return httpx.Response(200, json={**ROW, "state": "deleting", "expiresAt": None})
    if request.method == "PATCH":
        assert body is not None
        return httpx.Response(200, json={**ROW, "idleDays": body["idleDays"]})
    return httpx.Response(200, json=ROW)


def test_sync_volumes() -> None:
    SEEN.clear()
    with Briq("key", transport=httpx.MockTransport(reply)) as client:
        [volume] = client.volumes.list()
        assert isinstance(volume, Volume)
        assert (volume.id, volume.gb, volume.generation, volume.idle_days) == ("vol_one", 20, 3, 7)
        assert volume.briqs == ("bq_a",)
        assert volume.expires_at is not None and volume.deleted_at is None
        assert client.volumes.get("vol_one/../x").name == "deps-app"
        assert client.volumes.update("vol_one", idle_days=30).idle_days == 30
        gone = client.volumes.delete("vol_one")
        assert gone.state == "deleting" and gone.expires_at is None
    assert SEEN == [
        ("GET", "/v1/volumes", None),
        ("GET", "/v1/volumes/vol_one%2F..%2Fx", None),
        ("PATCH", "/v1/volumes/vol_one", {"idleDays": 30}),
        ("DELETE", "/v1/volumes/vol_one", None),
    ]


def test_async_volumes() -> None:
    async def run() -> None:
        async with AsyncBriq("key", transport=httpx.MockTransport(reply)) as client:
            assert [v.id for v in await client.volumes.list()] == ["vol_one"]
            assert (await client.volumes.get("vol_one")).state == "live"
            assert (await client.volumes.update("vol_one", idle_days=2)).idle_days == 2
            assert (await client.volumes.delete("vol_one")).state == "deleting"

    asyncio.run(run())


def test_an_empty_id_never_reaches_the_api() -> None:
    SEEN.clear()
    with Briq("key", transport=httpx.MockTransport(reply)) as client:
        for call in (client.volumes.get, client.volumes.delete):
            with pytest.raises(BriqError) as raised:
                call("")
            assert raised.value.code == "invalid_argument"
            assert "volume id" in str(raised.value)
    assert SEEN == []


def test_a_refusal_and_a_volume_it_cannot_read_are_errors() -> None:
    def refuse(request: httpx.Request) -> httpx.Response:
        if request.method == "DELETE":
            return httpx.Response(
                404, json={"error": {"code": "not_found", "message": "volume vol_x not found"}}
            )
        return httpx.Response(200, json={"id": "vol_x"})

    with Briq("key", transport=httpx.MockTransport(refuse)) as client:
        with pytest.raises(BriqError) as missing:
            client.volumes.delete("vol_x")
        assert missing.value.code == "not_found"
        with pytest.raises(BriqError) as unreadable:
            client.volumes.get("vol_x")
        assert unreadable.value.code == "provider"
