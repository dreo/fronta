"""Value objects shared by every layer, with the checks of their values. No I/O."""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from ipaddress import IPv4Address, IPv6Address
from pathlib import PurePosixPath
from typing import TYPE_CHECKING, Any, Literal, NamedTuple

from fronta.errors import InvalidInput

if TYPE_CHECKING:
    from uuid import UUID

type JSON = dict[str, Any] | list[Any] | str | int | float | bool | None
"""A JSON value that you give. What you get back is `Any`, so that `result["words"]` type-checks."""

MAX_NAME_BYTES = 255
"""Names of task types, limits and tags travel in NOTIFY payloads and indexes."""

MAX_KEY_BYTES = 1024
"""`key` and `limit_key` are indexed; B-tree entries must stay small."""

MAX_INTEGER = 2**31 - 1
"""`priority` and the numbers of a limit are 32-bit integers."""

MIN_PRIORITY = -(2**31)
MAX_PRIORITY = MAX_INTEGER

MAX_RETRIES = 2**31 - 2
"""`max_attempts` (1 + retries) is a 32-bit integer."""


def _check_text(value: str, what: str, max_bytes: int) -> None:
    """Text the database will store: 1..max UTF-8 bytes, no NUL, no lone surrogates."""
    if "\x00" in value:
        msg = f"{what} must not contain NUL characters"
        raise InvalidInput(msg)
    try:
        size = len(value.encode("utf-8"))
    except UnicodeEncodeError as exc:
        msg = f"{what} must be valid Unicode text (lone surrogates cannot be stored)"
        raise InvalidInput(msg) from exc
    if not 1 <= size <= max_bytes:
        msg = f"{what} must be 1..{max_bytes} UTF-8 bytes"
        raise InvalidInput(msg)


def check_name(name: str, what: str = "task type name") -> None:
    _check_text(name, what, MAX_NAME_BYTES)


def check_key(value: str | None, what: str) -> None:
    if value is not None:
        _check_text(value, what, MAX_KEY_BYTES)


def _check_integer(value: int, what: str, low: int, high: int) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or not low <= value <= high:
        msg = f"{what} must be an integer in [{low}, {high}], got {value!r}"
        raise InvalidInput(msg)


def check_retries(value: int) -> None:
    _check_integer(value, "retries", 0, MAX_RETRIES)


class State(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"


class Reason(StrEnum):
    """Why an attempt stopped without a result, or why a task is cancelled."""

    ERROR = "error"
    NON_RETRYABLE = "non_retryable"
    INVALID_INPUT = "invalid_input"
    INVALID_RESULT = "invalid_result"
    TIMEOUT = "timeout"
    SHUTDOWN = "shutdown"
    """Its worker stopped the attempt at a shutdown, for example at a deploy. The task is queued
    again at once and gets its attempt back: a shutdown is no fault of the task."""
    WORKER_LOST = "worker_lost"
    """The lease ended without an outcome. Nobody can know if the handler ran: perhaps it did."""
    CANCELLED = "cancelled"
    STOPPED = "stopped"
    """`decide_start` of its workflow returned `Stop`. The task is cancelled."""


class Waiting(StrEnum):
    """Why a queued task cannot start now, and for a task type also why none has started."""

    NOT_PUBLISHED = "not_published"
    """No worker has ever had this task type."""
    SCHEDULED = "scheduled"
    PAUSED = "paused"
    LIMIT_NOT_SET = "limit_not_set"
    """Nobody has called `set_limit` for the limit that the task type names."""
    KEY_LIMIT = "key_limit"
    PARALLEL_LIMIT = "parallel_limit"
    RATE_LIMIT = "rate_limit"
    WORKFLOW = "workflow"
    """It is due and may start, on a worker that also has the class of its workflow. For a task
    type: the same as `no_starts`, for its tasks of one workflow with `decide_start`."""
    NO_STARTS = "no_starts"
    """Only for a task type: nothing holds it, but a task is due for more than a minute, and none
    has started in the last minute. So no worker has this type, or none has a free place."""


@dataclass(frozen=True, slots=True)
class Completion:
    """A fenced attempt outcome, held only until its durable batch commit.

    `fail` has a reason, which decides whether a retry is possible. `release` gives back a task
    whose handler never started, so it uses no attempt. `stop` and `postpone` are answers of
    `decide_start`: the task is cancelled, or waits until `run_at` (None: for 10 s, after an error).
    `data` is JSON: the result or the error.
    """

    id: int
    token: UUID
    kind: Literal["succeed", "fail", "release", "stop", "postpone"]
    reason: Reason | None = None
    data: str | None = None
    run_at: datetime | None = None


class Applied(NamedTuple):
    """A committed transition: the task and its new state."""

    id: int
    type: str
    state: State
    limit: str | None = None
    """The limit of the task, if it was reached until now: waiting tasks can start under it."""
    workflow: str | None = None
    """The workflow of the task, if its run has an event now."""
    run_id: int | None = None
    """The run of the task, only from `Store.apply_cancels`: for one hint to all tasks of a run."""


class Hint(NamedTuple):
    """News after a commit. It can get lost, so it only makes somebody look at the rows earlier.

    The value is a task type, a limit, a workflow with events for a run, the id of a task with a
    cancel request, the `RunRow.id` of a run whose running tasks all have one, or a new state for
    feeds. `missed` has no value: earlier hints may be lost.
    """

    kind: Literal["task", "limit", "run", "cancel", "cancel_run", "feed", "missed"]
    value: str


@dataclass(frozen=True, slots=True)
class TaskEvent:
    """One durable subscription event; seq identifies this delivery."""

    seq: int
    id: int
    type: str
    state: State
    attempt: int
    reason: Reason | None


@dataclass(frozen=True, slots=True)
class TaskRow:
    """One task. `reason` and `error` tell how the last ended attempt stopped.

    `waiting` tells why a queued task cannot start now. Without it, the task is only waiting for a
    free worker that has its type. `run_id` is the `RunRow.id` of the run that owns the task.
    """

    id: int
    type: str
    state: State
    reason: Reason | None
    priority: int
    key: str | None
    limit_key: str | None
    input: dict[str, Any]
    result: Any
    error: dict[str, Any] | None
    progress: Any
    attempt: int
    max_attempts: int
    lease_until: datetime | None
    worker: str | None
    cancel_requested_at: datetime | None
    created_at: datetime
    run_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    metadata: Any = None
    run_id: int | None = None
    workflow: str | None = None
    waiting: Waiting | None = None


class Claim(NamedTuple):
    """Tasks that start now."""

    tasks: list[TaskRow]
    again: bool = False
    """Less than asked for, and something that was busy can give more in a moment."""


@dataclass(frozen=True, slots=True)
class TaskSummary:
    """List row omitting JSON values, token and lease."""

    id: int
    type: str
    state: State
    reason: Reason | None
    priority: int
    key: str | None
    limit_key: str | None
    attempt: int
    max_attempts: int
    worker: str | None
    cancel_requested_at: datetime | None
    created_at: datetime
    run_at: datetime
    started_at: datetime | None
    finished_at: datetime | None


@dataclass(frozen=True, slots=True)
class TaskTypeRow:
    """One row of `fronta.task_types`."""

    name: str
    input_schema: dict[str, Any]
    output_schema: dict[str, Any] | None
    tags: list[str]
    limit_name: str | None
    retries: int
    paused: bool
    fingerprint: str
    updated_at: datetime


@dataclass(frozen=True, slots=True)
class TaskTypeSpec:
    """What a worker publishes for one definition."""

    name: str
    input_schema: dict[str, Any]
    output_schema: dict[str, Any] | None
    tags: tuple[str, ...] = ()
    limit_name: str | None = None
    retries: int = 0

    @property
    def fingerprint(self) -> str:
        """sha256 of the canonical JSON of the published fields; stable across processes."""
        canonical = json.dumps(
            {
                "input_schema": self.input_schema,
                "output_schema": self.output_schema,
                "tags": self.tags,
                "limit_name": self.limit_name,
                "retries": self.retries,
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class Published(NamedTuple):
    """What the publication of a definition found."""

    name: str
    replaced: str | None
    """The fingerprint before, if the type was known."""
    moved: bool
    """The type had another limit."""
    unset: bool
    """The type names a limit that nobody has set: its tasks wait."""


@dataclass(frozen=True, slots=True)
class LimitRow:
    """One limit, as `Client.set_limit` describes it, and its use now. `None` is no restriction."""

    name: str
    rate: float | None
    per: timedelta
    burst: int | None
    running: int | None
    running_per_key: int | None
    updated_at: datetime | None
    is_set: bool
    """False: task types name this limit, but nobody has set it. Their tasks wait."""
    types: list[str]
    """The task types that name it."""
    running_now: int
    full_keys: int
    """Keys that have `running_per_key` running tasks now."""
    next_start_s: float | None
    """Seconds until the rate permits a start. Zero: it permits one now. None: there is no rate."""


@dataclass(frozen=True, slots=True)
class PauseRow:
    """One pause, as `Client.pause` made it: of a task type or of a tag, the other one is None."""

    task: str | None
    tag: str | None
    created_at: datetime


@dataclass(frozen=True, slots=True)
class TypeStats:
    """The active tasks of one task type."""

    type: str
    tags: list[str]
    limit: str | None
    waiting: Waiting | None
    """Why its due tasks do not start. None: one may start now, or no task is due."""
    workflow: str | None
    """With `waiting="workflow"`: the workflow whose class is missing."""
    queued_due: int
    queued_scheduled: int
    queued_parked: int
    """The due tasks that wait for others with the same `limit_key`, as far as a worker saw them."""
    running: int
    oldest_due_age_s: float | None
    lease_ended_s: float | None
    """How long ago the oldest lease of a running task has ended: its worker is gone. Each worker
    looks for such tasks every `reaper_interval_s`. If this grows, no worker runs at all."""


@dataclass(frozen=True, slots=True)
class SubscriptionStats:
    """The events that the consumer of one feed has not acknowledged."""

    name: str
    backlog: int
    backfill_pending: bool
    oldest_event_age_s: float | None


@dataclass(frozen=True, slots=True)
class WorkflowStats:
    """What waits for a worker with the class of a workflow, and what its code could not do."""

    workflow: str
    events: int
    """Finished tasks of which `on_events` has not heard."""
    oldest_event_age_s: float | None
    failing_runs: int
    last_error: dict[str, Any] | None
    queued_due: int
    """Due tasks that start only after `decide_start` (parked ones are not counted)."""
    oldest_due_age_s: float | None


@dataclass(frozen=True, slots=True)
class FailedTask:
    """One of the last failures."""

    id: int
    type: str
    reason: Reason
    attempt: int
    finished_at: datetime


@dataclass(frozen=True, slots=True)
class Stats:
    """What the queue does now, and what holds it. All from one moment."""

    types: list[TypeStats]
    """Each published type, and each type that only queued tasks name."""
    pauses: list[PauseRow]
    subscriptions: list[SubscriptionStats]
    workflows: list[WorkflowStats]
    """Only those with undelivered events, failing runs or tasks that wait for `decide_start`."""
    recent_failures: int
    """Of the last 15 minutes, counted up to 1000."""
    last_failures: list[FailedTask]
    """The last five, the newest first."""


_MAX_STARTS_PER_S = 1e9
_MAX_FILL_S = 100 * 365 * 86400
"""Every claim calculates with these values. Outside the range of the database, all would fail."""


def period(seconds: float) -> timedelta:
    """`per` of a limit, for interfaces that give it in seconds."""
    try:
        return timedelta(seconds=seconds)
    except (OverflowError, ValueError) as exc:
        msg = f"per must be a number of seconds, got {seconds!r}"
        raise InvalidInput(msg) from exc


@dataclass(frozen=True, slots=True)
class NewLimit:
    """A checked limit. `burst` gets its default value here."""

    name: str
    rate: float | None = None
    per: timedelta = timedelta(seconds=1)
    burst: int | None = None
    running: int | None = None
    running_per_key: int | None = None

    def __post_init__(self) -> None:
        check_name(self.name, "limit name")
        for what in ("burst", "running", "running_per_key"):
            if getattr(self, what) is not None:
                _check_integer(getattr(self, what), what, 1, MAX_INTEGER)
        per_s = self.per.total_seconds()
        if per_s <= 0:
            msg = f"per must be positive, got {per_s:g} s"
            raise InvalidInput(msg)
        if self.rate is None:
            if self.burst is not None:
                msg = "burst needs a rate"
                raise InvalidInput(msg)
            return
        per_second = self.rate / per_s
        if not 0 < per_second <= _MAX_STARTS_PER_S:
            msg = f"rate must be a positive number of at most 1e9 per second, got {self.rate!r}"
            raise InvalidInput(msg)
        burst = max(1, int(per_second / 10)) if self.burst is None else self.burst
        if burst / per_second > _MAX_FILL_S:
            msg = f"with this rate, a burst of {burst} needs more than 100 years"
            raise InvalidInput(msg)
        object.__setattr__(self, "burst", burst)


_FIRST_RUN_AT = datetime(1, 1, 2, tzinfo=UTC)
_LAST_RUN_AT = datetime(9999, 12, 31, tzinfo=UTC)
"""A database stores more than Python can read. One day less at both ends: PostgreSQL returns a time
in the time zone of the session, and there it can be another year."""


def check_run_at(value: datetime) -> None:
    """For each time from the application at which a task can start."""
    if not isinstance(value, datetime) or value.utcoffset() is None:
        msg = f"run_at must be a timezone-aware datetime, got {value!r}"
        raise InvalidInput(msg)
    if not _FIRST_RUN_AT <= value <= _LAST_RUN_AT:
        msg = f"run_at must be between {_FIRST_RUN_AT} and {_LAST_RUN_AT}, got {value}"
        raise InvalidInput(msg)


@dataclass(frozen=True, slots=True)
class NewTask:
    """A checked enqueue request. Input and metadata are already encoded and cap-checked."""

    type: str
    input_json: str
    retries: int = 0
    priority: int = 0
    run_at: datetime | None = None
    key: str | None = None
    limit_key: str | None = None
    metadata_json: str | None = None
    run_id: int | None = None
    workflow: str | None = None
    gate: str | None = None
    """The workflow whose `decide_start` must permit each start: always that of its own run."""

    def __post_init__(self) -> None:
        check_name(self.type)
        check_key(self.key, "key")
        check_key(self.limit_key, "limit_key")
        check_retries(self.retries)
        _check_integer(self.priority, "priority", MIN_PRIORITY, MAX_PRIORITY)
        if self.run_at is not None:
            check_run_at(self.run_at)


@dataclass(frozen=True, slots=True)
class RunRow:
    """One run of a workflow. `key` is the id that the application gave it (`Run.id`)."""

    id: int
    workflow: str
    key: str
    state: dict[str, Any]
    cancelled_at: datetime | None
    failures: int
    """How many deliveries in a row failed; then `error` is the last error of `on_events` and
    `not_before` the time of the next try."""
    error: dict[str, Any] | None
    not_before: datetime | None
    created_at: datetime
    updated_at: datetime
    """When the run was last opened or got events."""


@dataclass(frozen=True, slots=True)
class RunDetail:
    """One run, and what an operator asks about it."""

    run: RunRow
    events: int
    """Finished tasks of which `on_events` has not heard."""
    tasks: dict[State, int]
    """The number of its tasks in each state that one has, until the purge of finished tasks."""


@dataclass(frozen=True, slots=True)
class RunEvent:
    """A task of the run has finished. It starts again only if the workflow calls `run.retry`."""

    id: int
    type: str
    state: State
    reason: Reason | None
    attempt: int
    finished_at: datetime
    input: dict[str, Any]
    result: Any
    error: dict[str, Any] | None


@dataclass(frozen=True, slots=True)
class TaskFilter:
    """List filters; `before` is the keyset cursor (last id of the previous page)."""

    type: str | None = None
    state: State | None = None
    key: str | None = None
    before: int | None = None
    limit: int = 50
    run_id: int | None = None

    def __post_init__(self) -> None:
        if self.type is not None:
            check_name(self.type)
        check_key(self.key, "key")


KIB = 1024
MIB = 1024 * KIB
GIB = 1024 * MIB

DEFAULT_FILES = ("/usr", "/etc/alternatives", "/etc/ld.so.cache")
"""The minimal host paths needed to execute a binary on a merged-usr Linux."""

_OWN_PATHS = ("/proc", "/sys", "/dev", "/work", "/run/fronta")

MAX_PORT = 65535
MAX_HOST_NAME = 253
_LABEL = r"[a-z0-9_](?:[a-z0-9_-]{0,61}[a-z0-9_])?"
_HOST_NAME = re.compile(rf"(?:{_LABEL}\.)*(?!(?:[0-9]+|0x[0-9a-f]*)$){_LABEL}")
"""Resolvers read a name whose last label is a number as an address (`2130706433`, `127.1`)."""


def split_target(target: str) -> tuple[str, int]:
    """Host and port of `host:port`, so written that two equal targets are equal values."""
    host, _, port = target.rpartition(":")
    if not re.fullmatch("[0-9]{1,5}", port) or not 1 <= int(port) <= MAX_PORT:
        msg = f"{target!r} needs a port, for example 'api.example.com:443'"
        raise ValueError(msg)
    try:
        if host.startswith("[") and host.endswith("]"):
            return str(IPv6Address(host[1:-1])), int(port)
        return str(IPv4Address(host)), int(port)
    except ValueError:
        name = host.lower().removesuffix(".")
    if len(name) > MAX_HOST_NAME or not _HOST_NAME.fullmatch(name):
        msg = (
            f"{target!r} is not a host and a port. Examples: 'api.example.com:443', '10.0.0.5:80',"
            " '[2001:db8::1]:443'; write an international name in its ASCII form (xn--...)"
        )
        raise ValueError(msg)
    return name, int(port)


def join_target(host: str, port: int) -> str:
    return f"[{host}]:{port}" if ":" in host else f"{host}:{port}"


def _check_network(network: object) -> tuple[str, ...] | Literal["full"] | None:
    """The network of a sandbox, with the entries of a list in one fixed form."""
    if network is None or network == "full":
        return network
    if isinstance(network, str) or not isinstance(network, Sequence):
        msg = f"network must be None, 'full' or a list like ['example.com:443'], got {network!r}"
        raise ValueError(msg)
    entries = []
    for entry in network:
        below = "*." if entry.startswith("*.") else ""
        host, port = split_target(entry.removeprefix("*."))
        if below and not _HOST_NAME.fullmatch(host):
            msg = f"{entry!r} is not possible: an address has no names below it"
            raise ValueError(msg)
        entries.append(below + join_target(host, port))
    return tuple(entries)


@dataclass(frozen=True, slots=True)
class Sandbox:
    """The boundary and the limits of a program in `ctx.execute`. `None` takes a limit away.

    `network`: None for no network, "full" for the network of the host, or a list of the only
    targets: `"api.example.com:443"`, `"*.example.org:443"` (each name below example.org) or an
    address. The program reaches them through the proxy in `HTTP_PROXY` and `HTTPS_PROXY`. A name
    opens only public addresses; a private one must be on the list itself (`"10.0.0.5:443"`).
    `files` are paths of the host that the program can read. `memory` (bytes) and `cpu_seconds`
    count for the whole sandbox; the worker looks about 20 times in a second, so a program can use
    more for a moment. `max_processes` is about the number of processes at one time. `disk` bounds
    each of `/tmp`, `/dev/shm` and, without a `folder`, `/work`, in bytes. They are in the memory.
    """

    network: Literal["full"] | Sequence[str] | None = None
    files: Sequence[str] = DEFAULT_FILES
    memory: int | None = 2 * GIB
    cpu_seconds: float | None = 3600
    max_processes: int | None = 256
    disk: int = 256 * MIB

    def __post_init__(self) -> None:
        object.__setattr__(self, "network", _check_network(self.network))
        if isinstance(self.files, str):
            msg = f"files must be a list of paths, got {self.files!r}"
            raise ValueError(msg)
        object.__setattr__(self, "files", tuple(self.files))
        for path in self.files:
            if not PurePosixPath(path).is_absolute() or path != os.path.normpath(path):
                msg = f"files must be absolute paths without '..', got {path!r}"
                raise ValueError(msg)
            if path == "/" or path.startswith(_OWN_PATHS):
                msg = f"{path!r} cannot be one of the files: the sandbox has its own"
                raise ValueError(msg)
        for name in ("memory", "cpu_seconds", "max_processes", "disk"):
            value = getattr(self, name)
            if value is None and name != "disk":
                continue
            if value is None or not 0 < value < math.inf:
                msg = f"{name} must be positive, got {value!r}"
                raise ValueError(msg)


type StoppedBy = Literal["time", "memory", "cpu", "processes"]


@dataclass(frozen=True, slots=True)
class ProgramResult:
    """What is left of a program of `ctx.execute`. All its processes have ended."""

    exit_code: int
    """128 + N: the signal N ended it. 127: there is no such program."""
    stdout: bytes
    stderr: bytes
    truncated: bool = False
    """There was more output than `max_output`; this is the end of it."""
    stopped_by: StoppedBy | None = None
    """The limit that Fronta stopped it for."""
    problems: tuple[str, ...] = ()
    """What the network list of the sandbox refused, in words."""


class StreamChunk(NamedTuple):
    """A part of what a task has written with `ctx.stream`."""

    text: str
    position: str
    """Of its end, for `client.stream(id, after=position)` after a lost connection."""
    restarted: bool = False
    """The task has started again and writes everything anew: forget the text before."""
    skipped: int = 0
    """Bytes that are missing before this text: the task wrote more than Fronta keeps."""


class StreamPart(NamedTuple):
    """One write for one running task. Written twice, it is stored once."""

    task_id: int
    token: UUID
    start: int
    """Its place in all text since the task started, in bytes of UTF-8."""
    text: str
    keep_from: int
    """The store forgets the text before this place, and all of earlier starts."""


class StreamPlace(NamedTuple):
    """How far somebody has read."""

    task_id: int
    run: int
    """When the task started, in microseconds: an attempt can have the number of an earlier one."""
    end: int


class StreamNews(NamedTuple):
    """What is new after a place."""

    known: bool
    """False: there is no such task."""
    ended: bool
    """The task has ended, and `parts` is the rest."""
    run: int
    """When it started last; 0 while it waits for a start. Only this one has parts then."""
    parts: list[tuple[int, int, str]]
    """Run, start and text, in this order."""
