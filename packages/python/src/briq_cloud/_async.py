"""The asynchronous client: the flows of ``_flows`` driven over ``httpx.AsyncClient``."""

from __future__ import annotations

import asyncio
import inspect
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


async def _pause(seconds: float) -> None:  # a name of its own, so tests can skip the waits
    await asyncio.sleep(seconds)


class AsyncBriq:
    """A client for the briq API.

    ``api_key`` falls back to ``BRIQ_API_KEY`` and ``base_url`` to ``BRIQ_API_URL``, then to the
    public API. ``timeout`` is the seconds each request may take, a command and a sandbox's start
    each add their own. ``http_client`` is an ``httpx.AsyncClient`` of your own (a proxy, a CA
    bundle, a mounted transport): it is used as it is, except that no redirect is ever followed,
    its ``base_url`` is ignored, and ``close`` leaves it open. ``transport`` is for tests.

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
        transport: httpx.AsyncBaseTransport | None = None,
        http_client: httpx.AsyncClient | None = None,
        execution_http_client: httpx.AsyncClient | None = None,
        execution_transport: httpx.AsyncBaseTransport | None = None,
        execution_access: AccessMode | None = None,
    ) -> None:
        self._key, self._origin = resolve(api_key, base_url)
        self._timeout = timeout
        self._mode = access_mode(execution_access)
        # Access fetched for a sandbox's commands (never shown or returned), and what is fetching.
        self._grants: dict[str, Access] = {}
        self._fetches = Fetches(self._grants)
        self._slots = asyncio.Semaphore(MAX_BACKGROUND)
        if http_client is not None and execution_http_client is http_client:
            raise BriqError("invalid_argument", "Use a separate execution HTTP client")
        custom_control = http_client is not None or transport is not None
        self._owns_execution = execution_http_client is None
        self._execution_http = execution_http_client
        if not custom_control or execution_transport is not None:
            self._execution_http = self._execution_http or httpx.AsyncClient(
                transport=execution_transport, trust_env=False
            )
        # The environment's proxy and CA settings apply (``HTTP(S)_PROXY``, ``SSL_CERT_FILE``).
        self._owns_http = http_client is None
        self._http = http_client or httpx.AsyncClient(transport=transport)

    async def close(self) -> None:
        for fetch in self._fetches.forget_all():
            if fetch.task is not None:
                fetch.task.cancel()
        if self._owns_execution and self._execution_http is not None:
            await self._execution_http.aclose()
        if self._owns_http:
            await self._http.aclose()

    async def __aenter__(self) -> AsyncBriq:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()

    async def create_sandbox(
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
    ) -> AsyncSandbox:
        """Make a sandbox and wait until it runs.

        ``env`` values show in the sandbox's status; ``secret_env`` values are kept write-only
        (the API must support it, else ``unsupported``). The request is sent once. When no
        usable answer comes, the error is ``outcome_unknown``: the sandbox may exist, and the
        same ``idempotency_key`` makes a second call return it instead of another.
        """
        info = await self._run(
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
        return AsyncSandbox(self, info)

    async def sandbox(self, id: str) -> AsyncSandbox:
        """Reconnect to a sandbox by id. It must exist: ``not_found`` otherwise."""
        return AsyncSandbox(self, await self._run(f.get_sandbox(id)))

    async def sandbox_status(self, id: str) -> SandboxStatus:
        """Read safe target status; supported by sandbox-scoped credentials."""
        return await self._run(f.sandbox_status(id))

    @property
    def volumes(self) -> AsyncVolumes:
        """The team's named volumes, which a briq starts from and refreshes."""
        return AsyncVolumes(self)

    # --- the driver ---

    async def _fetch_access(self, fetch: Fetch) -> None:
        async with self._slots:
            if fetch.cancelled:
                return
            try:
                access, holdoff = await self._run(f.fetch_access(fetch.id))
            except Exception:
                access, holdoff = None, FALLBACK_HOLDOFF
        self._fetches.end(fetch, access, holdoff)

    def _forget(self, id: str) -> None:
        fetch = self._fetches.forget(id)
        if fetch is not None and fetch.task is not None:
            fetch.task.cancel()

    async def _send(self, request: f.Request) -> f.Reply:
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
            response = await client.send(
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
            async for chunk in response.aiter_bytes():
                body += chunk
                if len(body) > request.max_bytes:
                    too_large = True
                    break
        except httpx.HTTPError as exc:
            raise f.NoAnswer(never_sent=False) from exc
        finally:
            await response.aclose()
        return f.Reply(
            response.status_code,
            dict(response.headers),
            bytes(body),
            too_large,
            response.num_bytes_downloaded,
        )

    async def _perform(self, step: f.Request | f.Pause | f.Emit | f.StartFetch) -> Any:
        if isinstance(step, f.Request):
            return await self._send(step)
        if isinstance(step, f.StartFetch):
            if (fetch := self._fetches.begin(step.id)) is not None:
                fetch.task = asyncio.get_running_loop().create_task(self._fetch_access(fetch))
        elif isinstance(step, f.Pause):
            await _pause(step.seconds)
        else:
            result = step.callback(step.chunk)
            if inspect.isawaitable(result):
                await result
        return None

    async def _run(self, flow: f.Flow[T]) -> T:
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
                    answer = await self._perform(step)
                except Exception as exc:
                    error = exc
                except BaseException as interrupt:  # a cancel, a timeout, an interrupt
                    await self._unwind(flow, interrupt)
        finally:
            flow.close()

    async def _unwind(self, flow: f.Flow[T], interrupt: BaseException) -> None:
        """A cancel (or interrupt) reached the driver: let the flow clean up, shielded from it.

        The flow gets it thrown in, may yield more steps to undo what it started (destroy a
        sandbox, stop a command), and ends by raising it again. Each step runs as a task of its
        own, so a second cancel does not cut the cleanup short.
        """
        thrown: BaseException | None = interrupt
        answer: Any = None
        while True:
            try:
                step = flow.throw(thrown) if thrown else flow.send(answer)
            except StopIteration:
                raise interrupt from None
            thrown, answer = None, None
            task = asyncio.ensure_future(self._perform(step))
            while not task.done():
                try:
                    await asyncio.wait({task})
                except asyncio.CancelledError:
                    continue  # the first cancel is what is re-raised; this one waits too
            if task.cancelled():
                continue
            if (failure := task.exception()) is not None:
                if not isinstance(failure, Exception):
                    raise failure
                thrown = failure
            else:
                answer = task.result()


class AsyncVolumes:
    """The team's volumes. A briq that publishes into one makes it: there is no create."""

    def __init__(self, client: AsyncBriq) -> None:
        self._client = client

    async def list(self) -> list[Volume]:
        """The volumes that still exist, most recently used first."""
        return await self._client._run(f.list_volumes())

    async def get(self, id: str) -> Volume:
        """One volume, deleted ones too: ``not_found`` for an id of another team."""
        return await self._client._run(f.get_volume(id))

    async def update(self, id: str, *, idle_days: int) -> Volume:
        """Days a volume may go unused before it is deleted: 1 to 30."""
        return await self._client._run(f.update_volume(id, idle_days))

    async def delete(self, id: str) -> Volume:
        """Delete it: it is ``deleting`` at once, and briqs that name it start empty."""
        return await self._client._run(f.delete_volume(id))


class AsyncSandbox:
    """One sandbox. ``id`` is all that is needed to reconnect to it with ``AsyncBriq.sandbox``."""

    def __init__(self, client: AsyncBriq, info: SandboxInfo) -> None:
        self._client = client
        self.info = info

    @property
    def id(self) -> str:
        return self.info.id

    async def refresh(self) -> SandboxInfo:
        """Read the sandbox's state again."""
        self.info = await self._client._run(f.get_sandbox(self.id))
        return self.info

    async def exec(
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
        return await self._client._run(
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

    async def write_file(self, path: str, data: bytes, *, mode: int | None = None) -> None:
        """Write a file, and any directory above it that is missing. ``mode`` is e.g. ``0o755``."""
        await self._client._run(f.write_file(self.id, path, data, mode))

    async def read_file(self, path: str) -> bytes:
        """The bytes of a file. ``file_not_found`` when it is not there."""
        return await self._client._run(f.read_file(self.id, path))

    async def list_files(self, path: str) -> list[FileInfo]:
        """The entries of a directory. Needs ``python3`` in the sandbox."""
        return await self._client._run(f.list_files(self.id, path))

    async def remove(self, path: str, *, recursive: bool = False) -> None:
        """Remove a file, or with ``recursive`` a directory. A path that is not there is fine."""
        await self._client._run(f.remove(self.id, path, recursive))

    async def preview_url(self, port: int, *, public: bool = False) -> str:
        """A URL for a port of the sandbox. Private: only whoever holds the URL can open it."""
        return await self._client._run(f.preview_url(self.id, port, public))

    async def stop(self, *, cold: bool = False) -> SandboxInfo:
        """Stop it; ``cold=True`` discards its memory snapshot before the next start."""
        self.info = await self._client._run(f.stop_sandbox(self.id, cold))
        return self.info

    async def start(self, *, wait_timeout: float = 120.0) -> SandboxInfo:
        """Start a stopped or sleeping sandbox and wait until it runs. Any call wakes it too."""
        self.info = await self._client._run(f.start_sandbox(self.id, wait_timeout))
        return self.info

    async def set_image(self, image: str) -> SandboxInfo:
        """Change a stopped sandbox's image. Start it explicitly after the change lands."""
        self.info = await self._client._run(f.set_image(self.id, image))
        return self.info

    async def set_sleep(self, after: str) -> SandboxInfo:
        """How long without use before it sleeps: ``"30m"``, ``"3h"``, ``"7d"`` or ``"never"``."""
        self.info = await self._client._run(f.set_sleep(self.id, after))
        return self.info

    async def destroy(self) -> None:
        """Destroy it and wait until it is gone. Destroying one that is gone is fine."""
        self._client._forget(self.id)
        await self._client._run(f.destroy(self.id))

    async def __aenter__(self) -> AsyncSandbox:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Destroy it when the block ends."""
        try:
            await self.destroy()
        except BriqError:
            if exc is None:
                raise
