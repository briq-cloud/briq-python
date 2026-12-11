"""The synchronous client: the flows of ``_flows`` driven over ``httpx.Client``."""

from __future__ import annotations

import os
import queue
import threading
import time
import weakref
from collections.abc import Callable, Mapping, Sequence
from types import TracebackType
from typing import Any, TypeVar

import httpx

from . import _flows as f
from ._config import headers, resolve, timeout_of
from ._errors import BriqError
from ._execution import (
    FALLBACK_HOLDOFF,
    MAX_BACKGROUND,
    Access,
    AccessMode,
    Fetch,
    Fetches,
    access_mode,
)
from ._models import ExecResult, FileInfo, OutputChunk, SandboxInfo, SandboxStatus, Volume

T = TypeVar("T")

_pause = time.sleep  # a name of its own, so tests can skip the waits


#: How long a worker waits for a fetch before it ends: an idle client holds no thread.
_IDLE_SECONDS = 2.0


_POOLS: weakref.WeakSet[_Workers] = weakref.WeakSet()


def _forget_the_parents_threads() -> None:
    """A forked child has none of its parent's threads, and a lock the parent held at the fork
    stays held: every pool starts again, without taking the old lock."""
    for pool in list(_POOLS):
        pool._reset()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_forget_the_parents_threads)


class _Workers:
    """Daemon threads for the background fetches of access: at most ``MAX_BACKGROUND`` at a time,
    the rest wait in order. A thread ends after ``_IDLE_SECONDS`` without work, never keeps the
    process from ending, and does not keep the client alive."""

    def __init__(self, work: Callable[[Fetch], None]) -> None:
        self._work = weakref.WeakMethod(work)
        self._reset()
        _POOLS.add(self)

    def _reset(self) -> None:
        self._queue: queue.SimpleQueue[Fetch | None] = queue.SimpleQueue()
        self._lock = threading.Lock()
        self._threads: set[threading.Thread] = set()
        self._queued = 0
        self._busy = 0

    def submit(self, fetch: Fetch) -> None:
        with self._lock:
            self._queued += 1
            if (
                len(self._threads) - self._busy < self._queued
                and len(self._threads) < MAX_BACKGROUND
            ):
                thread = threading.Thread(
                    target=_work_loop, args=(self,), name="briq-access", daemon=True
                )
                self._threads.add(thread)
                thread.start()
            self._queue.put(fetch)

    def stop(self) -> None:
        with self._lock:
            for _ in self._threads:
                self._queue.put(None)

    def alive(self) -> int:
        with self._lock:
            return len(self._threads)


def _work_loop(workers: _Workers) -> None:
    me = threading.current_thread()
    try:
        while True:
            try:
                fetch = workers._queue.get(timeout=_IDLE_SECONDS)
            except queue.Empty:
                with workers._lock:
                    if workers._queued == 0:
                        workers._threads.discard(me)
                        return
                continue
            if fetch is None:
                return
            with workers._lock:
                workers._queued -= 1
                workers._busy += 1
            try:
                work = workers._work()
                if work is not None and not fetch.cancelled:
                    work(fetch)
                del work
            finally:
                with workers._lock:
                    workers._busy -= 1
    finally:
        with workers._lock:
            workers._threads.discard(me)


class Briq:
    """A client for the briq API.

    ``api_key`` falls back to ``BRIQ_API_KEY`` and ``base_url`` to ``BRIQ_API_URL``, then to the
    public API. ``timeout`` is the seconds each request may take, a command and a sandbox's start
    each add their own. ``http_client`` is an ``httpx.Client`` of your own (a proxy, a CA bundle,
    a mounted transport): it is used as it is, except that no redirect is ever followed, its
    ``base_url`` is ignored, and ``close`` leaves it open. ``transport`` is for tests.

    A short command goes to the regional origin when the API returns scoped access, and through
    the API when it answers that regional access is unsupported. A custom control connection needs
    a separate ``execution_http_client`` or ``execution_transport`` to use the regional origin.
    Execution never inherits client headers, cookies or auth.

    A create does not wait for regional access: once the sandbox runs, the client fetches it in
    the background (at most 8 calls at a time). A command sent before it has arrived goes through
    the API, and the following ones to the regional origin. ``execution_access="inline"`` (or
    ``BRIQ_SDK_ACCESS=inline``) restores the access in the create's answer; it is deprecated and
    will be removed in a later release.
    """

    def __init__(
        self,
        api_key: str | None = None,
        *,
        base_url: str | None = None,
        timeout: float = 30.0,
        transport: httpx.BaseTransport | None = None,
        http_client: httpx.Client | None = None,
        execution_http_client: httpx.Client | None = None,
        execution_transport: httpx.BaseTransport | None = None,
        execution_access: AccessMode | None = None,
    ) -> None:
        self._key, self._origin = resolve(api_key, base_url)
        self._timeout = timeout
        self._mode = access_mode(execution_access)
        # Access fetched for a sandbox's commands (never shown or returned), and what is fetching.
        self._grants: dict[str, Access] = {}
        self._fetches = Fetches(self._grants)
        self._workers = _Workers(self._fetch_access)
        if http_client is not None and execution_http_client is http_client:
            raise BriqError("invalid_argument", "Use a separate execution HTTP client")
        custom_control = http_client is not None or transport is not None
        self._owns_execution = execution_http_client is None
        self._execution_http = execution_http_client
        if not custom_control or execution_transport is not None:
            self._execution_http = self._execution_http or httpx.Client(
                transport=execution_transport, trust_env=False
            )
        # The environment's proxy and CA settings apply (``HTTP(S)_PROXY``, ``SSL_CERT_FILE``).
        self._owns_http = http_client is None
        self._http = http_client or httpx.Client(transport=transport)

    def close(self) -> None:
        self._fetches.forget_all()
        self._workers.stop()
        if self._owns_execution and self._execution_http is not None:
            self._execution_http.close()
        if self._owns_http:
            self._http.close()

    def __enter__(self) -> Briq:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def create_sandbox(
        self,
        *,
        name: str | None = None,
        size: str | None = None,
        image: str | None = None,
        env: Mapping[str, str] | None = None,
        secret_env: Mapping[str, str] | None = None,
        sleep: str | None = None,
        wait_timeout: float = 120.0,
        idempotency_key: str | None = None,
    ) -> Sandbox:
        """Make a sandbox and wait until it runs.

        ``env`` values show in the sandbox's status; ``secret_env`` values are kept write-only
        (the API must support it, else ``unsupported``). The request is sent once. When no
        usable answer comes, the error is ``outcome_unknown``: the sandbox may exist, and the
        same ``idempotency_key`` makes a second call return it instead of another.
        """
        info = self._run(
            f.create_sandbox(
                name=name,
                size=size,
                env=env,
                secret_env=secret_env,
                sleep=sleep,
                image=image,
                wait_timeout=wait_timeout,
                idempotency_key=idempotency_key,
                execution_ready=self._execution_http is not None,
                grants=self._grants,
                mode=self._mode,
            )
        )
        return Sandbox(self, info)

    def sandbox(self, id: str) -> Sandbox:
        """Reconnect to a sandbox by id. It must exist: ``not_found`` otherwise."""
        return Sandbox(self, self._run(f.get_sandbox(id)))

    def sandbox_status(self, id: str) -> SandboxStatus:
        """Read safe target status; supported by sandbox-scoped credentials."""
        return self._run(f.sandbox_status(id))

    @property
    def volumes(self) -> Volumes:
        """The team's named volumes, which a briq starts from and refreshes."""
        return Volumes(self)

    # --- the driver ---

    def _fetch_access(self, fetch: Fetch) -> None:
        try:
            access, holdoff = self._run(f.fetch_access(fetch.id, lambda: fetch.cancelled))
        except Exception:
            access, holdoff = None, FALLBACK_HOLDOFF
        self._fetches.end(fetch, access, holdoff)

    def _forget(self, id: str) -> None:
        self._fetches.forget(id)

    def _send(self, request: f.Request) -> f.Reply:
        client = self._http
        if request.execution is not None:
            request.execution.check_expiry()
            if self._execution_http is None:
                raise BriqError("unavailable", "A separate execution transport is required")
            client = self._execution_http
            # Build independently: no default cookies, headers or auth from either client.
            built = httpx.Request(
                request.method,
                request.execution.origin + request.path,
                json=request.json,
                headers={
                    "authorization": f"Bearer {request.execution.token}",
                    "accept": "application/json",
                },
                extensions={
                    "timeout": timeout_of(request.timeout or f.REGIONAL_EXEC_TIMEOUT).as_dict()
                },
            )
        else:
            built = self._http.build_request(
                request.method,
                self._origin + request.path,
                params=request.query,
                json=request.json,
                content=request.content,
                headers=headers(self._key, request.headers),
                timeout=timeout_of(request.timeout or self._timeout),
            )
        try:
            response = client.send(
                built,
                stream=True,
                follow_redirects=False,
                **({"auth": None} if request.execution else {}),
            )
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout) as exc:
            raise f.NoAnswer(never_sent=True) from exc
        except httpx.HTTPError as exc:
            raise f.NoAnswer(never_sent=False) from exc
        try:
            body = bytearray()
            too_large = False
            for chunk in response.iter_bytes():
                body += chunk
                if len(body) > request.max_bytes:
                    too_large = True
                    break
        except httpx.HTTPError as exc:
            raise f.NoAnswer(never_sent=False) from exc
        finally:
            response.close()
        return f.Reply(
            response.status_code,
            dict(response.headers),
            bytes(body),
            too_large,
            response.num_bytes_downloaded,
        )

    def _perform(self, step: f.Request | f.Pause | f.Emit | f.StartFetch) -> Any:
        if isinstance(step, f.Request):
            return self._send(step)
        if isinstance(step, f.StartFetch):
            if (fetch := self._fetches.begin(step.id)) is not None:
                self._workers.submit(fetch)
        elif isinstance(step, f.Pause):
            _pause(step.seconds)
        else:
            step.callback(step.chunk)
        return None

    def _run(self, flow: f.Flow[T]) -> T:
        """Drive a flow: perform what it yields, send back the answer, throw in what fails."""
        answer: Any = None
        error: Exception | None = None
        try:
            while True:
                try:
                    step = flow.throw(error) if error else flow.send(answer)
                except StopIteration as done:
                    return done.value  # type: ignore[no-any-return]
                answer, error = None, None
                try:
                    answer = self._perform(step)
                except Exception as exc:
                    error = exc
                except BaseException as interrupt:
                    self._unwind(flow, interrupt)
        finally:
            flow.close()

    def _unwind(self, flow: f.Flow[T], interrupt: BaseException) -> None:
        """An interrupt (``KeyboardInterrupt``...) reached the driver: let the flow clean up.

        The flow gets it thrown in, may yield more steps to undo what it started (destroy a
        sandbox, stop a command), and ends by raising it again. A step of the cleanup that fails
        is thrown into the flow, which decides what it means.
        """
        thrown: BaseException | None = interrupt
        answer: Any = None
        while True:
            try:
                step = flow.throw(thrown) if thrown else flow.send(answer)
            except StopIteration:
                raise interrupt from None
            thrown, answer = None, None
            try:
                answer = self._perform(step)
            except Exception as exc:
                thrown = exc


class Volumes:
    """The team's volumes. A briq that publishes into one makes it: there is no create."""

    def __init__(self, client: Briq) -> None:
        self._client = client

    def list(self) -> list[Volume]:
        """The volumes that still exist, most recently used first."""
        return self._client._run(f.list_volumes())

    def get(self, id: str) -> Volume:
        """One volume, deleted ones too: ``not_found`` for an id of another team."""
        return self._client._run(f.get_volume(id))

    def update(self, id: str, *, idle_days: int) -> Volume:
        """Days a volume may go unused before it is deleted: 1 to 30."""
        return self._client._run(f.update_volume(id, idle_days))

    def delete(self, id: str) -> Volume:
        """Delete it: it is ``deleting`` at once, and briqs that name it start empty."""
        return self._client._run(f.delete_volume(id))


class Sandbox:
    """One sandbox. ``id`` is all that is needed to reconnect to it with ``Briq.sandbox``."""

    def __init__(self, client: Briq, info: SandboxInfo) -> None:
        self._client = client
        self.info = info

    @property
    def id(self) -> str:
        return self.info.id

    def refresh(self) -> SandboxInfo:
        """Read the sandbox's state again."""
        self.info = self._client._run(f.get_sandbox(self.id))
        return self.info

    def exec(
        self,
        command: str | Sequence[str],
        *,
        cwd: str | None = None,
        env: Mapping[str, str] | None = None,
        stdin: str | None = None,
        timeout: float = 60.0,
        on_output: Callable[[OutputChunk], Any] | None = None,
    ) -> ExecResult:
        """Run a command and wait for it.

        A string runs in a shell, a list is the program and its arguments. With ``on_output`` the
        output reaches it as it is written, and the command may run up to 24 hours. A command that
        outlives ``timeout`` is stopped: ``timed_out`` is true and ``exit_code`` is ``None``.
        A command is sent once; when its end is not known the error is ``outcome_unknown``.
        """
        return self._client._run(
            f.exec_command(
                self.id,
                command,
                cwd=cwd,
                env=env,
                stdin=stdin,
                timeout=timeout,
                on_output=on_output,
                execution_ready=self._client._execution_http is not None,
                grants=self._client._grants,
                mode=self._client._mode,
            )
        )

    def write_file(self, path: str, data: bytes, *, mode: int | None = None) -> None:
        """Write a file, and any directory above it that is missing. ``mode`` is e.g. ``0o755``."""
        self._client._run(f.write_file(self.id, path, data, mode))

    def read_file(self, path: str) -> bytes:
        """The bytes of a file. ``file_not_found`` when it is not there."""
        return self._client._run(f.read_file(self.id, path))

    def list_files(self, path: str) -> list[FileInfo]:
        """The entries of a directory. Needs ``python3`` in the sandbox."""
        return self._client._run(f.list_files(self.id, path))

    def remove(self, path: str, *, recursive: bool = False) -> None:
        """Remove a file, or with ``recursive`` a directory. A path that is not there is fine."""
        self._client._run(f.remove(self.id, path, recursive))

    def preview_url(self, port: int, *, public: bool = False) -> str:
        """A URL for a port of the sandbox. Private: only whoever holds the URL can open it."""
        return self._client._run(f.preview_url(self.id, port, public))

    def stop(self, *, cold: bool = False) -> SandboxInfo:
        """Stop it; ``cold=True`` discards its memory snapshot before the next start."""
        self.info = self._client._run(f.stop_sandbox(self.id, cold))
        return self.info

    def start(self, *, wait_timeout: float = 120.0) -> SandboxInfo:
        """Start a stopped or sleeping sandbox and wait until it runs. Any call wakes it too."""
        self.info = self._client._run(f.start_sandbox(self.id, wait_timeout))
        return self.info

    def set_image(self, image: str) -> SandboxInfo:
        """Change a stopped sandbox's image. Start it explicitly after the change lands."""
        self.info = self._client._run(f.set_image(self.id, image))
        return self.info

    def set_sleep(self, after: str) -> SandboxInfo:
        """How long without use before it sleeps: ``"30m"``, ``"3h"``, ``"7d"`` or ``"never"``."""
        self.info = self._client._run(f.set_sleep(self.id, after))
        return self.info

    def destroy(self) -> None:
        """Destroy it and wait until it is gone. Destroying one that is gone is fine."""
        self._client._forget(self.id)
        self._client._run(f.destroy(self.id))

    def __enter__(self) -> Sandbox:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Destroy it when the block ends."""
        try:
            self.destroy()
        except BriqError:
            if exc is None:
                raise
