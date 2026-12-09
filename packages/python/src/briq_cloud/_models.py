"""What the client returns: small frozen dataclasses, read from the API's JSON by hand."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Literal

from ._errors import BriqError


@dataclass(frozen=True, slots=True)
class OutputChunk:
    """Output of a command, as it arrived."""

    stream: Literal["stdout", "stderr"]
    text: str


@dataclass(frozen=True, slots=True)
class ExecResult:
    """How a command ended. ``stdout`` and ``stderr`` are text; read bytes with ``read_file``."""

    stdout: str
    stderr: str
    #: The command's exit status; ``None`` when it was stopped at its timeout.
    exit_code: int | None
    timed_out: bool = False


@dataclass(frozen=True, slots=True)
class FileInfo:
    """One entry of a directory."""

    path: str
    type: Literal["file", "directory", "symlink"]
    size: int
    modified_at: datetime


@dataclass(frozen=True, slots=True)
class SandboxInfo:
    """What briq knows about a sandbox at one moment."""

    id: str
    name: str
    image: str
    size: str
    #: ``creating``, ``starting``, ``running``, ``sleeping``, ``stopping``, ``stopped``,
    #: ``resizing``, ``moving``, ``destroying``, ``destroyed`` or ``error``.
    state: str
    #: When it goes to sleep without use: ``"30m"``, ``"3h"``, ``"7d"`` or ``"never"``.
    sleep: str
    created_at: datetime
    sleeps_at: datetime | None
    cost_cents_so_far: float
    #: Why it is in ``error``, or what its last start said.
    error: str | None
    #: The team the sandbox belongs to.
    team_id: str | None = None
    #: When the provider accepted the create and the sandbox got its machine; ``None`` until then,
    #: and for a sandbox made before the API recorded it. Never moved by a stop or a start.
    placed_at: datetime | None = None
    #: When the create finished: running, healthcheck passed. Same rules as ``placed_at``.
    ready_at: datetime | None = None
    #: The digest (``sha256:…``) of the image the host ran; ``None`` when it was not reported.
    image_digest: str | None = None
    #: An opaque id of the host the sandbox runs on (``hst_…``): two sandboxes of one team share a
    #: host exactly when their ids are equal. ``None`` when unknown. Not the host's name.
    host: str | None = None


@dataclass(frozen=True, slots=True)
class SandboxStatus:
    """Target status without configuration, network addresses or access credentials."""

    id: str
    name: str
    size: str
    state: str
    sleep: str
    created_at: datetime
    started_at: datetime | None
    sleeps_at: datetime | None
    last_used_at: datetime | None
    cost_cents_so_far: float


@dataclass(frozen=True, slots=True)
class Volume:
    """A team's named volume: briqs start from it with ``volume.from``, ``publish`` refreshes it."""

    id: str
    name: str
    #: Its size in GB, counted as disk held from its first publish until it is deleted or lost.
    gb: int
    #: ``pending`` (named, nothing published yet), ``live``, ``lost``, ``deleting`` or ``deleted``.
    state: str
    #: How many times it was published.
    generation: int
    #: Days without a restore or a publish before it is deleted (1 to 30).
    idle_days: int
    last_used_at: datetime
    #: When the idle limit deletes it; ``None`` while a briq is attached or it is being deleted.
    expires_at: datetime | None
    #: The briqs attached to it now.
    briqs: tuple[str, ...]
    deleted_at: datetime | None


def parse_volume(row: Any) -> Volume:
    """A volume of the API as a ``Volume``."""
    try:
        return Volume(
            id=str(row["id"]),
            name=str(row["name"]),
            gb=int(row["gb"]),
            state=str(row["state"]),
            generation=int(row["generation"]),
            idle_days=int(row["idleDays"]),
            last_used_at=parse_time(row["lastUsedAt"]),
            expires_at=parse_time(row["expiresAt"]) if row.get("expiresAt") else None,
            briqs=tuple(str(b) for b in row["briqs"]),
            deleted_at=parse_time(row["deletedAt"]) if row.get("deletedAt") else None,
        )
    except (KeyError, TypeError, ValueError, AttributeError):
        raise BriqError("provider", "briq sent a volume the client cannot read") from None


def parse_sandbox_status(row: Any) -> SandboxStatus:
    """Read the safe status projection, separately from a full sandbox."""
    try:
        return SandboxStatus(
            id=str(row["id"]),
            name=str(row["name"]),
            size=str(row["size"]),
            state=str(row["state"]),
            sleep=str(row["sleep"]),
            created_at=parse_time(row["createdAt"]),
            started_at=parse_time(row["startedAt"]) if row["startedAt"] else None,
            sleeps_at=parse_time(row["sleepsAt"]) if row["sleepsAt"] else None,
            last_used_at=parse_time(row["lastUsedAt"]) if row["lastUsedAt"] else None,
            cost_cents_so_far=float(row["costCentsSoFar"]),
        )
    except (KeyError, TypeError, ValueError, AttributeError):
        raise BriqError("provider", "briq sent a status the client cannot read") from None


def parse_time(value: Any) -> datetime:
    """An ISO 8601 time as the API writes it (``…Z``); Python 3.10 reads no ``Z``."""
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        raise BriqError("provider", "briq sent a time that is not ISO 8601") from None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def parse_sandbox(row: Any) -> SandboxInfo:
    """A briq of the API as a ``SandboxInfo``."""
    try:
        timings = row.get("timings") or {}
        placement = row.get("placement") or {}
        return SandboxInfo(
            id=str(row["id"]),
            name=str(row["name"]),
            image=str(row["image"]),
            size=str(row["size"]),
            state=str(row["state"]),
            sleep=str(row["sleep"]),
            created_at=parse_time(row["createdAt"]),
            sleeps_at=parse_time(row["sleepsAt"]) if row.get("sleepsAt") else None,
            cost_cents_so_far=float(row["costCentsSoFar"]),
            error=row.get("error"),
            team_id=row["teamId"] if isinstance(row.get("teamId"), str) else None,
            placed_at=parse_time(timings["placedAt"]) if timings.get("placedAt") else None,
            ready_at=parse_time(timings["readyAt"]) if timings.get("readyAt") else None,
            image_digest=row["imageDigest"] if isinstance(row.get("imageDigest"), str) else None,
            host=placement["host"] if isinstance(placement.get("host"), str) else None,
        )
    except (KeyError, TypeError, ValueError, AttributeError):
        raise BriqError("provider", "briq sent a sandbox the client cannot read") from None
