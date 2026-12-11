"""Regional access is fetched in the background after a create, never inside it."""

from __future__ import annotations

import asyncio
import gc
import os
import queue
import signal
import threading
import time
import weakref
from collections.abc import Callable
from typing import Any

import httpx
import pytest

from briq_cloud import AsyncBriq, Briq, BriqError
from briq_cloud import _execution as execution

from .fake_api import FakeAPI, error
from .test_execution import access, result


def wait_for(condition: Callable[[], bool], seconds: float = 3.0) -> None:
    end = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < end, "timed out"
        time.sleep(0.005)


class Control:
    """The API, except that ``/access`` answers when the test releases it."""

    def __init__(self, api: FakeAPI) -> None:
        self.api = api
        self.release = threading.Event()
        self.lock = threading.Lock()
        self.asked: list[str] = []
        self.in_flight = 0
        self.high = 0
        self.status = 200
        self.statuses: list[int] = []
        self.headers: dict[str, str] = {}
        self.descriptor: Callable[[str], dict[str, Any]] = lambda id: access(briqId=id)

    def handle(self, request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/access"):
            id = request.url.path.split("/")[3]
            with self.lock:
                self.asked.append(id)
                self.in_flight += 1
                self.high = max(self.high, self.in_flight)
            try:
                self.release.wait(5)
            finally:
                with self.lock:
                    self.in_flight -= 1
            status = self.statuses.pop(0) if self.statuses else self.status
            if status != 200:
                failure = error(status, "provider_error" if status == 503 else "unauthorized")
                failure.headers.update(self.headers)
                return failure
            return httpx.Response(200, json=self.descriptor(id))
        return self.api.handle(request)

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handle)


class Regional:
    def __init__(self, status: int = 200) -> None:
        self.calls: list[httpx.Request] = []
        self.status = status

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.calls.append(request)
        if self.status != 200:
            return error(self.status, "refused")
        return httpx.Response(200, json=result())

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handle)


@pytest.fixture
def control(api: FakeAPI) -> Control:
    return Control(api)


@pytest.fixture
def regional() -> Regional:
    return Regional()


def client_of(control: Control, regional: Regional, **options: Any) -> Briq:
    return Briq(
        "test-key",
        transport=control.transport(),
        execution_transport=regional.transport(),
        **options,
    )


def create_body(api: FakeAPI, index: int = 0) -> dict[str, Any]:
    body: dict[str, Any] = [
        r for r in api.requests if r.method == "POST" and r.path == "/v1/briqs"
    ][index].body
    return body


def central_execs(api: FakeAPI) -> int:
    return api.count("POST", "/v1/briqs/bq_[0-9]+/exec")


def test_the_default_create_sends_no_access(
    api: FakeAPI, control: Control, regional: Regional
) -> None:
    control.release.set()
    for options in ({}, {"execution_access": "background"}):
        with client_of(control, regional, **options) as client:
            client.create_sandbox()
    assert "access" not in create_body(api, 0)
    assert "access" not in create_body(api, 1)


def test_inline_access_is_restored_by_the_argument_or_the_variable(
    api: FakeAPI, control: Control, regional: Regional, monkeypatch: pytest.MonkeyPatch
) -> None:
    api.create_access = access()
    with client_of(control, regional, execution_access="inline") as client:
        client.create_sandbox()
    monkeypatch.setenv("BRIQ_SDK_ACCESS", "inline")
    with client_of(control, regional) as client:
        client.create_sandbox()
    assert create_body(api, 0)["access"] == {"version": 1, "operations": ["exec"]}
    assert create_body(api, 1)["access"] == {"version": 1, "operations": ["exec"]}
    time.sleep(0.05)
    assert control.asked == []


def test_the_argument_wins_over_the_variable_and_an_unknown_variable_is_ignored(
    api: FakeAPI, control: Control, regional: Regional, monkeypatch: pytest.MonkeyPatch
) -> None:
    control.release.set()
    monkeypatch.setenv("BRIQ_SDK_ACCESS", "inline")
    with client_of(control, regional, execution_access="background") as client:
        client.create_sandbox()
    monkeypatch.setenv("BRIQ_SDK_ACCESS", "nonsense")
    with client_of(control, regional) as client:
        client.create_sandbox()
    assert "access" not in create_body(api, 0)
    assert "access" not in create_body(api, 1)


def test_an_unknown_argument_is_refused(control: Control, regional: Regional) -> None:
    with pytest.raises(BriqError) as raised:
        client_of(control, regional, execution_access="later")
    assert raised.value.code == "invalid_argument"


def test_the_first_command_goes_through_the_api_while_access_is_in_flight(
    api: FakeAPI, control: Control, regional: Regional
) -> None:
    with client_of(control, regional) as client:
        sandbox = client.create_sandbox()
        wait_for(lambda: control.asked == ["bq_1"])
        assert sandbox.exec("true").stdout == "ok\n"
        assert regional.calls == []
        assert central_execs(api) == 1
        control.release.set()
        wait_for(lambda: sandbox.id in client._grants)
        assert sandbox.exec("true").stdout == "regional\n"
        assert len(regional.calls) == 1
        assert central_execs(api) == 1
        assert "scoped-execution-token" not in repr(sandbox)


def test_a_grant_serves_one_command_and_the_next_miss_fetches_another(
    api: FakeAPI, control: Control, regional: Regional
) -> None:
    control.release.set()
    with client_of(control, regional) as client:
        sandbox = client.create_sandbox()
        wait_for(lambda: sandbox.id in client._grants)
        assert sandbox.exec("true").stdout == "regional\n"
        assert sandbox.exec("true").stdout == "ok\n"
        wait_for(lambda: sandbox.id in client._grants)
        assert sandbox.exec("true").stdout == "regional\n"
    assert control.asked == ["bq_1", "bq_1"]
    assert central_execs(api) == 1


@pytest.mark.parametrize("status", [401, 403])
def test_a_gateway_refusal_before_dispatch_falls_back_to_the_api(
    api: FakeAPI, control: Control, status: int
) -> None:
    control.release.set()
    regional = Regional(status)
    with client_of(control, regional) as client:
        sandbox = client.create_sandbox()
        wait_for(lambda: sandbox.id in client._grants)
        assert sandbox.exec("true").stdout == "ok\n"
    assert len(regional.calls) == 1
    assert central_execs(api) == 1


@pytest.mark.parametrize(("status", "attempts"), [(401, 1), (403, 1), (429, 3), (500, 1), (503, 3)])
def test_a_failed_access_call_never_fails_a_command(
    api: FakeAPI, control: Control, regional: Regional, status: int, attempts: int
) -> None:
    control.status = status
    control.release.set()
    with client_of(control, regional) as client:
        sandbox = client.create_sandbox()
        wait_for(lambda: len(control.asked) == attempts and control.in_flight == 0)
        wait_for(lambda: bool(client._fetches._holdoff))
        assert sandbox.exec("true").stdout == "ok\n"
        assert sandbox.exec("true").stdout == "ok\n"
    assert regional.calls == []
    assert central_execs(api) == 2


def test_a_failed_access_call_is_not_repeated_until_the_holdoff_ends(
    api: FakeAPI, control: Control, regional: Regional, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = [1000.0]
    monkeypatch.setattr("briq_cloud._execution._now", lambda: clock[0])
    control.status = 500
    control.release.set()
    with client_of(control, regional) as client:
        sandbox = client.create_sandbox()
        wait_for(lambda: control.asked == [sandbox.id] and control.in_flight == 0)
        wait_for(lambda: bool(client._fetches._holdoff))
        sandbox.exec("true")
        sandbox.exec("true")
        assert control.asked == [sandbox.id]
        clock[0] += 6
        sandbox.exec("true")
        wait_for(lambda: len(control.asked) == 2)


def test_an_unsupported_route_is_left_alone_for_minutes(
    api: FakeAPI, control: Control, regional: Regional, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = [1000.0]
    monkeypatch.setattr("briq_cloud._execution._now", lambda: clock[0])
    control.status = 404
    control.release.set()
    with client_of(control, regional) as client:
        sandbox = client.create_sandbox()
        wait_for(lambda: bool(client._fetches._holdoff) or len(control.asked) > 1)
        clock[0] += 60
        sandbox.exec("true")
        assert len(control.asked) == 1


def test_a_busy_refusal_is_asked_again_and_then_left_alone_for_seconds_not_minutes(
    api: FakeAPI, control: Control, regional: Regional, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = [1000.0]
    monkeypatch.setattr("briq_cloud._execution._now", lambda: clock[0])
    control.status = 503
    control.release.set()
    with client_of(control, regional) as client:
        sandbox = client.create_sandbox()
        wait_for(lambda: len(control.asked) == 3 and bool(client._fetches._holdoff))
        assert client._fetches._holdoff[sandbox.id] == pytest.approx(1005.0)
        clock[0] += 6
        sandbox.exec("true")
        wait_for(lambda: len(control.asked) == 6)


def test_a_busy_refusal_that_clears_gives_the_sandbox_its_access(
    api: FakeAPI, control: Control, regional: Regional
) -> None:
    control.statuses = [503, 503]
    control.release.set()
    with client_of(control, regional) as client:
        sandbox = client.create_sandbox()
        wait_for(lambda: sandbox.id in client._grants)
        assert sandbox.exec("true").stdout == "regional\n"
    assert len(control.asked) == 3


def test_a_refusal_that_asks_to_wait_long_is_not_asked_again(
    api: FakeAPI, control: Control, regional: Regional
) -> None:
    control.status = 429
    control.headers = {"retry-after": "30"}
    control.release.set()
    with client_of(control, regional) as client:
        sandbox = client.create_sandbox()
        wait_for(lambda: bool(client._fetches._holdoff))
        sandbox.exec("true")
    assert len(control.asked) == 1


@pytest.mark.parametrize(
    "changes",
    [
        {"origin": "http://commands.example.com"},
        {"briqId": "bq_other"},
        {"operations": ["exec", "shell"]},
        {"token": "bad\nheader"},
        {"expiresAt": "2020-01-01T00:00:00Z"},
    ],
)
def test_an_invalid_descriptor_is_dropped(
    api: FakeAPI, control: Control, regional: Regional, changes: dict[str, Any]
) -> None:
    control.descriptor = lambda id: access(**{"briqId": id, **changes})
    control.release.set()
    with client_of(control, regional) as client:
        sandbox = client.create_sandbox()
        wait_for(lambda: control.asked == [sandbox.id] and control.in_flight == 0)
        assert sandbox.exec("true").stdout == "ok\n"
        assert client._grants == {}
    assert regional.calls == []


def test_a_sandbox_that_never_runs_gets_no_access_call(
    api: FakeAPI, control: Control, regional: Regional
) -> None:
    control.release.set()
    api.create_state = "error"
    with client_of(control, regional) as client, pytest.raises(BriqError):
        client.create_sandbox()
    time.sleep(0.05)
    assert control.asked == []
    assert client._grants == {}


def test_a_create_waits_for_running_before_it_asks(
    api: FakeAPI, control: Control, regional: Regional
) -> None:
    control.release.set()
    api.create_state = "creating"
    api.boot_polls = 2
    with client_of(control, regional) as client:
        client.create_sandbox()
        wait_for(lambda: control.asked == ["bq_1"])
    assert api.count("GET", "/v1/briqs/bq_1") >= 2


def test_twenty_creates_keep_at_most_eight_calls_in_flight(
    api: FakeAPI, control: Control, regional: Regional
) -> None:
    with client_of(control, regional) as client:
        ids = [client.create_sandbox().id for _ in range(20)]
        wait_for(lambda: control.in_flight == 8)
        time.sleep(0.05)
        assert control.in_flight == 8
        control.release.set()
        wait_for(lambda: len(control.asked) == 20 and control.in_flight == 0)
        wait_for(lambda: len(client._grants) == 16 or len(client._fetches._active) == 0)
    assert control.high == 8
    assert sorted(control.asked) == sorted(ids)


def test_a_failing_call_does_not_hold_a_slot(
    api: FakeAPI, control: Control, regional: Regional
) -> None:
    control.status = 500
    with client_of(control, regional) as client:
        for _ in range(20):
            client.create_sandbox()
        wait_for(lambda: control.in_flight == 8)
        control.release.set()
        wait_for(lambda: len(control.asked) == 20 and control.in_flight == 0)
    assert control.high == 8


def test_destroy_cancels_a_queued_fetch(api: FakeAPI, control: Control, regional: Regional) -> None:
    with client_of(control, regional) as client:
        sandboxes = [client.create_sandbox() for _ in range(9)]
        wait_for(lambda: control.in_flight == 8)
        queued = next(s for s in sandboxes if s.id not in control.asked)
        queued.destroy()
        control.release.set()
        wait_for(lambda: control.in_flight == 0 and len(control.asked) == 8)
        time.sleep(0.05)
    assert queued.id not in control.asked
    assert len(control.asked) == 8


def test_destroy_drops_a_stored_grant_and_discards_one_still_on_its_way(
    api: FakeAPI, control: Control, regional: Regional
) -> None:
    with client_of(control, regional) as client:
        late = client.create_sandbox()
        wait_for(lambda: control.in_flight == 1)
        late.destroy()
        control.release.set()
        wait_for(lambda: control.in_flight == 0)
        time.sleep(0.05)
        assert client._grants == {}
        stored = client.create_sandbox()
        wait_for(lambda: stored.id in client._grants)
        stored.destroy()
        assert client._grants == {}


def test_close_cancels_what_has_not_started(
    api: FakeAPI, control: Control, regional: Regional
) -> None:
    client = client_of(control, regional)
    for _ in range(10):
        client.create_sandbox()
    wait_for(lambda: control.in_flight == 8)
    client.close()
    control.release.set()
    wait_for(lambda: control.in_flight == 0)
    time.sleep(0.05)
    assert len(control.asked) == 8
    assert client._grants == {}


def workers() -> list[threading.Thread]:
    return [t for t in threading.enumerate() if t.name == "briq-access"]


def test_the_background_threads_are_daemons_and_end_when_idle(
    api: FakeAPI, control: Control, regional: Regional, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("briq_cloud._sync._IDLE_SECONDS", 0.05)
    client = client_of(control, regional)
    for _ in range(3):
        client.create_sandbox()
    wait_for(lambda: control.in_flight == 3)
    assert 1 <= len(workers()) <= 3 and all(t.daemon for t in workers())
    control.release.set()
    wait_for(lambda: workers() == [])
    assert client._workers.alive() == 0
    client.create_sandbox()
    wait_for(lambda: len(control.asked) == 4)
    wait_for(lambda: workers() == [])


@pytest.mark.filterwarnings("ignore::pytest.PytestUnhandledThreadExceptionWarning")
def test_a_worker_that_dies_is_not_counted_and_is_replaced(
    api: FakeAPI, control: Control, regional: Regional, monkeypatch: pytest.MonkeyPatch
) -> None:
    died = threading.Event()
    original = Briq._fetch_access

    def dying(self: Briq, fetch: Any) -> None:
        if not died.is_set():
            died.set()
            raise SystemExit
        original(self, fetch)

    monkeypatch.setattr(Briq, "_fetch_access", dying)
    control.release.set()
    client = client_of(control, regional)
    client.create_sandbox()
    wait_for(died.is_set)
    wait_for(lambda: client._workers.alive() == 0)
    second = client.create_sandbox()
    wait_for(lambda: second.id in client._grants)
    client.close()


def test_an_unclosed_client_is_not_kept_alive_by_its_threads(
    api: FakeAPI, control: Control, regional: Regional, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("briq_cloud._sync._IDLE_SECONDS", 0.05)
    control.release.set()
    client = client_of(control, regional)
    sandbox = client.create_sandbox()
    grants, id = client._grants, sandbox.id
    wait_for(lambda: id in grants)
    ref = weakref.ref(client)
    del client, sandbox
    wait_for(lambda: workers() == [])
    gc.collect()
    assert ref() is None


class _Gap:
    """A pool lock that stops the worker that has just found the queue empty, right after it
    gives the lock back: the instant between its decision to leave and its being gone."""

    def __init__(self) -> None:
        self.inner = threading.Lock()
        self.idled = threading.Event()
        self.gap = threading.Event()
        self.resume = threading.Event()
        self.fired = False

    def __enter__(self) -> None:
        self.inner.acquire()

    def __exit__(self, *exc: object) -> None:
        self.inner.release()
        if self.idled.is_set() and not self.fired and threading.current_thread().daemon:
            self.fired = True
            self.gap.set()
            self.resume.wait(3)


class _IdleQueue(queue.SimpleQueue):  # type: ignore[type-arg]
    def __init__(self, gap: _Gap) -> None:
        super().__init__()
        self.pool_gap = gap

    def get(self, block: bool = True, timeout: float | None = None) -> Any:
        try:
            return super().get(block, timeout)
        except queue.Empty:
            self.pool_gap.idled.set()
            raise


def test_a_fetch_queued_while_the_last_worker_is_leaving_still_runs(
    api: FakeAPI, control: Control, regional: Regional, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("briq_cloud._sync._IDLE_SECONDS", 0.05)
    control.release.set()
    client = client_of(control, regional)
    gap = _Gap()
    client._workers._lock = gap  # type: ignore[assignment]
    client._workers._queue = _IdleQueue(gap)
    first = client.create_sandbox()
    wait_for(lambda: first.id in client._grants)
    assert gap.gap.wait(3)
    second = client.create_sandbox()
    gap.resume.set()
    wait_for(lambda: second.id in client._grants)
    client.close()


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs fork")
@pytest.mark.filterwarnings("ignore::DeprecationWarning")
def test_a_forked_child_works_though_the_parent_held_the_locks(
    api: FakeAPI, control: Control, regional: Regional
) -> None:
    control.release.set()
    client = client_of(control, regional)
    stale = client._fetches.begin("bq_stale")
    assert stale is not None
    held, release = threading.Event(), threading.Event()

    def hold() -> None:
        with client._workers._lock, execution._LOCK:
            held.set()
            release.wait(10)

    holder = threading.Thread(target=hold)
    holder.start()
    assert held.wait(3)
    pid = os.fork()
    if pid == 0:
        status = 1
        try:
            signal.alarm(10)
            sandbox = client.create_sandbox()
            wait_for(lambda: sandbox.id in client._grants)
            status = 0 if "bq_stale" not in client._fetches._active else 2
        finally:
            os._exit(status)
    release.set()
    holder.join()
    _, code = os.waitpid(pid, 0)
    assert os.WIFEXITED(code) and os.WEXITSTATUS(code) == 0, code
    assert "bq_stale" in client._fetches._active
    client.close()


def test_close_ends_the_threads_at_once(api: FakeAPI, control: Control, regional: Regional) -> None:
    client = client_of(control, regional)
    client.create_sandbox()
    wait_for(lambda: control.in_flight == 1)
    client.close()
    control.release.set()
    wait_for(lambda: workers() == [])


class AsyncControl:
    def __init__(self, api: FakeAPI) -> None:
        self.api = api
        self.release = asyncio.Event()
        self.asked: list[str] = []
        self.in_flight = 0
        self.high = 0

    async def handle(self, request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/access"):
            id = request.url.path.split("/")[3]
            self.asked.append(id)
            self.in_flight += 1
            self.high = max(self.high, self.in_flight)
            try:
                await self.release.wait()
            finally:
                self.in_flight -= 1
            return httpx.Response(200, json=access(briqId=id))
        return self.api.handle(request)


async def settle() -> None:
    for _ in range(20):
        await asyncio.sleep(0)
    await asyncio.sleep(0.02)


def test_async_first_command_goes_through_the_api_then_the_next_is_regional(
    api: FakeAPI, regional: Regional
) -> None:
    async def main() -> None:
        control = AsyncControl(api)
        async with AsyncBriq(
            "test-key",
            transport=httpx.MockTransport(control.handle),
            execution_transport=regional.transport(),
        ) as client:
            sandbox = await client.create_sandbox()
            await settle()
            assert control.asked == ["bq_1"]
            assert (await sandbox.exec("true")).stdout == "ok\n"
            assert regional.calls == []
            control.release.set()
            await settle()
            assert (await sandbox.exec("true")).stdout == "regional\n"

    asyncio.run(main())
    assert "access" not in create_body(api)
    assert central_execs(api) == 1


def test_async_twenty_creates_keep_at_most_eight_calls_in_flight_in_order(
    api: FakeAPI, regional: Regional
) -> None:
    async def main() -> None:
        control = AsyncControl(api)
        async with AsyncBriq(
            "test-key",
            transport=httpx.MockTransport(control.handle),
            execution_transport=regional.transport(),
        ) as client:
            ids = [(await client.create_sandbox()).id for _ in range(20)]
            await settle()
            assert control.in_flight == 8
            control.release.set()
            await settle()
            assert control.in_flight == 0
            assert control.asked == ids
            assert control.high == 8

    asyncio.run(main())


def test_async_destroy_cancels_queued_and_in_flight_fetches(
    api: FakeAPI, regional: Regional
) -> None:
    async def main() -> None:
        control = AsyncControl(api)
        async with AsyncBriq(
            "test-key",
            transport=httpx.MockTransport(control.handle),
            execution_transport=regional.transport(),
        ) as client:
            sandboxes = [await client.create_sandbox() for _ in range(9)]
            await settle()
            assert control.in_flight == 8
            await sandboxes[8].destroy()
            await sandboxes[0].destroy()
            control.release.set()
            await settle()
            assert control.asked == [s.id for s in sandboxes[:8]]
            assert sandboxes[0].id not in client._grants
            assert sandboxes[8].id not in client._grants

    asyncio.run(main())


def test_async_a_failed_call_falls_back_to_the_api(api: FakeAPI, regional: Regional) -> None:
    api.fail["POST /v1/briqs/bq_1/access"] = error(403, "unauthorized")

    async def main() -> None:
        async with AsyncBriq(
            "test-key",
            transport=api.transport(),
            execution_transport=regional.transport(),
        ) as client:
            sandbox = await client.create_sandbox()
            await settle()
            assert (await sandbox.exec("true")).stdout == "ok\n"

    asyncio.run(main())
    assert regional.calls == []


def test_sync_destroy_stops_the_retry_of_an_in_flight_fetch(
    api: FakeAPI, control: Control, regional: Regional
) -> None:
    control.status = 503
    with client_of(control, regional) as client:
        box = client.create_sandbox()
        wait_for(lambda: control.in_flight == 1)
        box.destroy()
        control.release.set()
        time.sleep(1.6)
        assert control.asked == [box.id]


def test_sync_a_sandbox_that_is_not_destroyed_is_still_retried(
    api: FakeAPI, control: Control, regional: Regional
) -> None:
    control.status = 503
    control.release.set()
    with client_of(control, regional) as client:
        box = client.create_sandbox()
        wait_for(lambda: control.asked == [box.id] * 3, 4.0)


def test_async_destroy_stops_the_retry_of_an_in_flight_fetch(
    api: FakeAPI, regional: Regional
) -> None:
    asked: list[str] = []
    release = asyncio.Event()

    async def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/access"):
            asked.append(request.url.path.split("/")[3])
            await release.wait()
            return httpx.Response(503, json={"error": {"code": "provider_error", "message": "x"}})
        return api.handle(request)

    async def main() -> None:
        async with AsyncBriq(
            "test-key",
            transport=httpx.MockTransport(handle),
            execution_transport=regional.transport(),
        ) as client:
            box = await client.create_sandbox()
            await settle()
            assert asked == [box.id]
            await box.destroy()
            release.set()
            await settle()
            await asyncio.sleep(1.6)
            assert asked == [box.id]

    asyncio.run(main())
