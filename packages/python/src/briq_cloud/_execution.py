"""Execution access is short lived and used for exactly one command."""

from __future__ import annotations

import os
import threading
import time
import weakref
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Literal

from ._config import origin_of
from ._errors import BriqError


@dataclass(frozen=True, slots=True)
class Access:
    origin: str
    token: str
    expires_at: float

    def check_expiry(self) -> None:
        if self.expires_at <= datetime.now(timezone.utc).timestamp() + 1:
            raise BriqError("unavailable", "Regional execution access has expired")

    def expired(self) -> bool:
        return self.expires_at <= datetime.now(timezone.utc).timestamp() + 1


AccessMode = Literal["background", "inline"]

#: Background ``/access`` calls in flight at once, for one client.
MAX_BACKGROUND = 8
#: How long a sandbox whose access could not be fetched goes through the API without asking again.
FALLBACK_HOLDOFF = 5.0
#: The same, for one that has no regional route: its placement does not change by itself.
NO_ROUTE_HOLDOFF = 600.0
MAX_KEPT_GRANTS = 16
#: The most sandboxes tracked at once for a background fetch or a holdoff.
MAX_TRACKED = 1024

_now = time.monotonic
#: Background fetches run on threads of the sync client: grants are changed under this lock.
_LOCK = threading.RLock()


def access_mode(option: str | None) -> AccessMode:
    """``background`` unless ``inline`` is asked for: by the option, else ``BRIQ_SDK_ACCESS``."""
    if option is None:
        return "inline" if os.environ.get("BRIQ_SDK_ACCESS") == "inline" else "background"
    if option not in ("background", "inline"):
        raise BriqError("invalid_argument", "execution_access is 'background' or 'inline'")
    return option  # type: ignore[return-value]


def keep_grant(grants: dict[str, Access], id: str, access: Access) -> None:
    """Keep `access` for `id`: expired grants are dropped first, and the oldest beyond the cap."""
    with _LOCK:
        for stale in [key for key, kept in grants.items() if kept.expired()]:
            del grants[stale]
        grants[id] = access
        while len(grants) > MAX_KEPT_GRANTS:
            del grants[next(iter(grants))]


def take_grant(grants: dict[str, Access], id: str) -> Access | None:
    """The kept access of `id`, if it is still good. It serves one command: it is removed."""
    with _LOCK:
        kept = grants.pop(id, None)
    return None if kept is None or kept.expired() else kept


def drop_grant(grants: dict[str, Access], id: str) -> None:
    with _LOCK:
        grants.pop(id, None)


class Fetch:
    """One background fetch of a sandbox's access. ``cancelled`` is set by ``Fetches.forget``."""

    __slots__ = ("cancelled", "id", "task")

    def __init__(self, id: str) -> None:
        self.id = id
        self.cancelled = False
        self.task: Any = None


_ALL_FETCHES: weakref.WeakSet[Fetches] = weakref.WeakSet()


def _forget_the_parents_fetches() -> None:
    """A forked child has none of its parent's fetches running, and a lock the parent held at the
    fork stays held: the lock is replaced and no fetch is left waiting for an answer."""
    global _LOCK
    _LOCK = threading.RLock()
    for fetches in list(_ALL_FETCHES):
        for fetch in fetches._active.values():
            fetch.cancelled = True
        fetches._active.clear()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_forget_the_parents_fetches)


class Fetches:
    """The sandboxes of one client whose access is being fetched in the background, and the ones
    that failed lately. A fetch ends with a kept grant or a holdoff; neither is ever raised."""

    def __init__(self, grants: dict[str, Access]) -> None:
        self._grants = grants
        self._active: dict[str, Fetch] = {}
        self._holdoff: dict[str, float] = {}
        _ALL_FETCHES.add(self)

    def begin(self, id: str) -> Fetch | None:
        """A new fetch for `id`, or none when it is already being fetched, was refused a moment
        ago, or too many sandboxes are tracked: that command goes through the API."""
        with _LOCK:
            if id in self._active or len(self._active) >= MAX_TRACKED:
                return None
            if self._holdoff.get(id, 0.0) > _now():
                return None
            fetch = self._active[id] = Fetch(id)
            return fetch

    def end(self, fetch: Fetch, access: Access | None, holdoff: float) -> None:
        with _LOCK:
            if self._active.get(fetch.id) is fetch:
                del self._active[fetch.id]
            if fetch.cancelled:
                return
            if access is not None:
                keep_grant(self._grants, fetch.id, access)
            elif holdoff:
                self._holdoff.pop(fetch.id, None)
                self._holdoff[fetch.id] = _now() + holdoff
                while len(self._holdoff) > MAX_TRACKED:
                    del self._holdoff[next(iter(self._holdoff))]

    def forget(self, id: str) -> Fetch | None:
        """The sandbox is gone or going: drop its access, and ignore an answer still on its way."""
        with _LOCK:
            drop_grant(self._grants, id)
            self._holdoff.pop(id, None)
            fetch = self._active.pop(id, None)
            if fetch is not None:
                fetch.cancelled = True
            return fetch

    def forget_all(self) -> list[Fetch]:
        with _LOCK:
            fetches = list(self._active.values())
            for fetch in fetches:
                fetch.cancelled = True
            self._active.clear()
            self._holdoff.clear()
            self._grants.clear()
            return fetches


def parse_access(value: dict[str, Any], id: str) -> Access:
    try:
        origin = value["origin"]
        token = value["token"]
        expiry = value["expiresAt"]
        if not isinstance(expiry, str):
            raise ValueError
        date = datetime.fromisoformat(expiry.replace("Z", "+00:00"))
        if date.tzinfo is None:
            raise ValueError
        expires_at = date.timestamp()
        now = datetime.now(timezone.utc).timestamp()
        if (
            type(value["version"]) is not int
            or value["version"] != 1
            or value["briqId"] != id
            or not isinstance(value["region"], str)
            or not value["region"]
            or not isinstance(origin, str)
            or not origin.startswith("https://")
            or origin_of(origin) != origin
            or value["operations"] != ["exec"]
            or value["transports"] != ["http"]
            or not isinstance(token, str)
            or not token
            or len(token) > 16_384
            or any(ord(c) < 33 or ord(c) > 126 for c in token)
            or not now + 1 < expires_at <= now + 65
            or not isinstance(value["routeGeneration"], str)
            or not value["routeGeneration"]
        ):
            raise ValueError
    except (ValueError, KeyError, TypeError, OverflowError, BriqError):
        raise BriqError("provider", "The API returned invalid execution access") from None
    return Access(origin, token, expires_at)
