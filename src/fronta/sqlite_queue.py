"""The queue of the SQLite store: claims, the end of attempts, limits and parked tasks.

Each function runs inside a write transaction, or reads inside a snapshot. SQLite has one writer, so
nothing here needs a lock and all counts are exact. The rules are those of `claim.sql`,
`complete.sql` and `limits.sql`.
"""

from __future__ import annotations

import heapq
import math
import random
import time
from collections import Counter
from dataclasses import dataclass, field, fields
from typing import TYPE_CHECKING, Any, NamedTuple
from uuid import UUID

from fronta import codec
from fronta.model import Applied, Completion, Reason, State, TaskRow, Waiting

if TYPE_CHECKING:
    import sqlite3
    from collections.abc import Iterable, Iterator, Sequence

TASK_COLUMNS = [f.name for f in fields(TaskRow) if f.name != "waiting"]
_RETURNING = ", ".join(TASK_COLUMNS)

_CLAIM_TASKS = 256
_CLAIM_BYTES = 512 * 1024
_PARK_TASKS = 1000
_PARK_KEYS = 100
"""What one claim does at most. The other writers wait for it."""

_FINAL = {Reason.NON_RETRYABLE, Reason.INVALID_INPUT, Reason.INVALID_RESULT}
_UNSTARTED = {"release", "stop", "postpone"}
"""Kinds of a completion that say: the handler did not run."""

# One statement adds the tasks and finds the owners of taken keys, so it is also complete on a
# connection of the application.
_ENQUEUE = """
INSERT INTO fronta_tasks (type, state, priority, max_attempts, metadata, created_at, run_at,
    run_id, workflow, gate, key, limit_key, input)
SELECT :type, 'queued', :priority, :max_attempts, :metadata, :now, coalesce(:run_at, :now),
    :run_id, :workflow, coalesce(:gate, ''), {task}
ON CONFLICT (type, key) WHERE key IS NOT NULL AND state IN ('queued', 'running')
    DO UPDATE SET max_attempts = max_attempts  -- no index has this column: the cheapest change
RETURNING id, key, run_id
"""
ENQUEUE = _ENQUEUE.format(task=":key, :limit_key, :input WHERE true")
ENQUEUE_MANY = _ENQUEUE.format(
    task="json_extract(value, '$[0]'), json_extract(value, '$[1]'), json_extract(value, '$[2]')"
    " FROM json_each(:tasks) WHERE true"  # without WHERE, SQLite would read ON as a part of a join
)

# The planner has no statistics and the application can create some, so INDEXED BY fixes the index.
_NEXT_PRIORITY = """
SELECT priority FROM fronta_tasks INDEXED BY fronta_tasks_type_queue_idx
WHERE type = ? AND gate = ? AND state = 'queued' AND NOT parked AND priority < ?
ORDER BY priority DESC LIMIT 1
"""
_DUE = """
SELECT -priority, run_at, id, type, limit_key, length(CAST(input AS BLOB))
FROM fronta_tasks INDEXED BY fronta_tasks_type_queue_idx
WHERE type = ? AND gate = ? AND state = 'queued' AND NOT parked AND priority = ?
    AND (run_at, id) > (?, ?) AND run_at <= ?
ORDER BY run_at, id LIMIT ?
"""
_FIRST_AFTER = """
SELECT run_at FROM fronta_tasks INDEXED BY fronta_tasks_type_queue_idx
WHERE type = ? AND gate = ? AND state = 'queued' AND NOT parked AND priority = ? AND run_at > ?
ORDER BY run_at LIMIT 1
"""
# With a gate it is only claimed: `mark_started()` follows when `decide_start` permits it.
_START = f"""
UPDATE fronta_tasks SET state = 'running', attempt = attempt + (gate = ''), token = :token,
    lease_until = :now + :lease_s, claimed_at = iif(gate = '', NULL, :now),
    started_at = iif(gate = '', :now, NULL), worker = :worker, progress = NULL
WHERE id = :id RETURNING {_RETURNING}
"""  # noqa: S608  # our own column names
_MARK_STARTED = """
UPDATE fronta_tasks SET attempt = attempt + 1, started_at = :now, lease_until = :now + :lease_s
WHERE id = :id AND token = :token AND started_at IS NULL AND cancel_requested_at IS NULL
    AND type NOT IN (SELECT name FROM fronta_task_types WHERE paused)
"""
_RUNNING = """
SELECT count(*) FROM fronta_tasks INDEXED BY fronta_tasks_running_key_idx
WHERE state = 'running' AND type IN (SELECT name FROM fronta_task_types WHERE limit_name = ?)
"""
_RUNNING_BY_KEY = """
SELECT limit_key, count(*) FROM fronta_tasks INDEXED BY fronta_tasks_running_key_idx
WHERE state = 'running' AND type IN (SELECT name FROM fronta_task_types WHERE limit_name = ?)
GROUP BY limit_key
"""
_PARK = """
UPDATE fronta_tasks SET parked = 1 WHERE id IN (
    SELECT id FROM fronta_tasks INDEXED BY fronta_tasks_limit_key_idx
    WHERE type = ? AND limit_key = ? AND state = 'queued' AND NOT parked AND run_at <= ?
    ORDER BY gate, priority DESC, run_at, id LIMIT ?)
"""
# One index step for each gate, however many tasks wait.
_PARKED_GATES = """
WITH RECURSIVE gates(gate) AS (
    SELECT min(gate) FROM fronta_tasks INDEXED BY fronta_tasks_parked_idx
    WHERE type = :type AND limit_key = :key AND state = 'queued' AND parked
    UNION ALL
    SELECT (SELECT min(gate) FROM fronta_tasks INDEXED BY fronta_tasks_parked_idx
        WHERE type = :type AND limit_key = :key AND state = 'queued' AND parked AND gate > g.gate)
    FROM gates g WHERE g.gate IS NOT NULL)
SELECT gate FROM gates WHERE gate IS NOT NULL
"""
# The best waiting tasks of a key and gate: those that are parked return to the queue.
_UNPARK = """
UPDATE fronta_tasks SET parked = 0 WHERE parked AND id IN (
    SELECT id FROM (
        SELECT * FROM (
            SELECT id, priority, run_at FROM fronta_tasks INDEXED BY fronta_tasks_parked_idx
            WHERE type = :type AND limit_key = :key AND gate = :gate AND state = 'queued' AND parked
            ORDER BY priority DESC, run_at, id LIMIT :slots)
        UNION ALL
        SELECT * FROM (
            SELECT id, priority, run_at FROM fronta_tasks INDEXED BY fronta_tasks_limit_key_idx
            WHERE type = :type AND limit_key = :key AND gate = :gate AND state = 'queued'
                AND NOT parked AND run_at <= :now
            ORDER BY priority DESC, run_at, id LIMIT :slots)
        ) ORDER BY priority DESC, run_at, id LIMIT :slots)
"""
_END = """
UPDATE fronta_tasks SET state = :state, reason = :reason, result = coalesce(:result, result),
    error = coalesce(:error, error), attempt = :attempt, started_at = :started_at,
    run_at = :run_at, finished_at = CASE WHEN :state <> 'queued' THEN :now END,
    token = NULL, lease_until = NULL
WHERE id = :id
"""


# ---------------------------------------------------------------------- limits


@dataclass
class Limit:
    """A row of `fronta_limits`, with what one claim knows about it."""

    name: str
    rate: float | None
    per_s: float
    burst: int | None
    running: int | None
    running_per_key: int | None
    empty_at: float
    updated_at: float
    left: float = math.inf  # starts that it permits now
    started: int = 0
    full: set[str] = field(default_factory=set)  # keys without a free slot

    @property
    def interval_s(self) -> float:
        """The time in which the bucket gets one token."""
        assert self.rate is not None  # noqa: S101  # the callers have checked it
        return self.per_s / self.rate

    def tokens(self, now: float) -> float:
        """Starts that the rate permits: the bucket was empty at `empty_at`."""
        if self.rate is None or self.burst is None:
            return math.inf
        return max(0, math.floor(min(self.burst, (now - self.empty_at) / self.interval_s)))

    def next_start_s(self, now: float) -> float | None:
        """Seconds until the rate permits a start."""
        return None if self.rate is None else max(0, self.empty_at + self.interval_s - now)

    def free_slots(self, db: sqlite3.Connection) -> float:
        """Tasks that may run in addition. It is below zero after the limit was lowered."""
        return math.inf if self.running is None else self.running - running(db, self.name)


_LIMIT_COLUMNS = ", ".join(f.name for f in fields(Limit)[:8])


def get_limit(db: sqlite3.Connection, name: str) -> Limit | None:
    row = db.execute(
        f"SELECT {_LIMIT_COLUMNS} FROM fronta_limits WHERE name = ?",  # noqa: S608  # our own names
        (name,),
    ).fetchone()
    return None if row is None else Limit(*row)


def running(db: sqlite3.Connection, limit: str, key: str | None = None) -> int:
    """The running tasks of all types of a limit, or of one key."""
    if key is None:
        return int(db.execute(_RUNNING, (limit,)).fetchone()[0])
    return int(db.execute(_RUNNING + " AND limit_key = ?", (limit, key)).fetchone()[0])


def running_by_key(db: sqlite3.Connection, limit: str) -> dict[str | None, int]:
    return dict(db.execute(_RUNNING_BY_KEY, (limit,)))


def _types_of(db: sqlite3.Connection, limit: str) -> list[str]:
    rows = db.execute("SELECT name FROM fronta_task_types WHERE limit_name = ?", (limit,))
    return [name for (name,) in rows]


def limits_of(db: sqlite3.Connection, types: Iterable[str]) -> dict[str, str]:
    """Type -> the name of its limit, for those that have one."""
    found = {}
    for name in set(types):
        row = db.execute(
            "SELECT limit_name FROM fronta_task_types WHERE name = ?", (name,)
        ).fetchone()
        if row is not None and row[0] is not None:
            found[name] = row[0]
    return found


def blocked(
    db: sqlite3.Connection, limit_name: str | None, now: float, *, paused: bool
) -> Waiting | None:
    """What keeps all due tasks of a type from a start now."""
    if paused:
        return Waiting.PAUSED
    if limit_name is None:
        return None
    limit = get_limit(db, limit_name)
    if limit is None:
        return Waiting.LIMIT_NOT_SET
    if limit.free_slots(db) <= 0:
        return Waiting.PARALLEL_LIMIT
    return Waiting.RATE_LIMIT if limit.tokens(now) <= 0 else None


def waiting(db: sqlite3.Connection, task: dict[str, Any], now: float) -> Waiting | None:
    """Why a queued task cannot start now. None: it waits only for a worker that has its type."""
    if task["state"] != State.QUEUED:
        return None
    if task["run_at"] > now:
        return Waiting.SCHEDULED
    row = db.execute(
        "SELECT limit_name, paused FROM fronta_task_types WHERE name = ?", (task["type"],)
    ).fetchone()
    if row is None:
        return Waiting.NOT_PUBLISHED
    reason = blocked(db, row[0], now, paused=bool(row[1]))
    if reason not in (Waiting.PAUSED, Waiting.LIMIT_NOT_SET) and task["limit_key"] is not None:
        limit = None if row[0] is None else get_limit(db, row[0])
        if (
            limit is not None
            and limit.running_per_key is not None
            and running(db, limit.name, task["limit_key"]) >= limit.running_per_key
        ):
            return Waiting.KEY_LIMIT
    return Waiting.WORKFLOW if reason is None and task["gate"] else reason


# ---------------------------------------------------------------------- claim


def _unpaused(db: sqlite3.Connection, types: Iterable[str]) -> dict[str, str | None]:
    """Type -> the name of its limit, for the published types that are not paused."""
    found = {}
    for name in types:
        row = db.execute(
            "SELECT limit_name FROM fronta_task_types WHERE name = ? AND NOT paused", (name,)
        ).fetchone()
        if row is not None:
            found[name] = row[0]
    return found


def _startable(db: sqlite3.Connection, types: list[str], now: float) -> dict[str, Limit | None]:
    """The types that are not paused and whose limit permits a start, with this limit."""
    found: dict[str, Limit | None] = {}
    limits: dict[str, Limit | None] = {}
    for name, limit_name in _unpaused(db, types).items():
        if limit_name is None:
            found[name] = None
            continue
        if limit_name not in limits:
            limits[limit_name] = limit = get_limit(db, limit_name)
            if limit is not None:
                limit.left = min(limit.tokens(now), limit.free_slots(db))
        limit = limits[limit_name]
        if limit is not None and limit.left > 0:
            found[name] = limit
    return found


type _Due = tuple[int, float, int, str, str | None, int]
"""Negative priority, run_at, id: the queue order. Then type, limit_key, bytes of the input."""


def _due(  # noqa: PLR0913  # one range of the queue, and how much of it
    db: sqlite3.Connection, task_type: str, gate: str, limit: Limit | None, now: float, *, size: int
) -> Iterator[_Due]:
    """The due tasks of a type and gate, best first, until its limit is used up.

    One index range for each priority, so scheduled tasks of a higher priority cost nothing. No
    cursor stays open between two parts, so the claim can change the rows meanwhile.
    """
    priority: float = math.inf
    while True:
        row = db.execute(_NEXT_PRIORITY, (task_type, gate, priority)).fetchone()
        if row is None:
            return
        priority = row[0]
        run_at, task_id, part = -math.inf, 0, size
        while part == size:
            values = (task_type, gate, priority, run_at, task_id, now, size)
            rows = db.execute(_DUE, values).fetchall()
            for task in rows:
                if limit is not None and limit.left <= 0:
                    return
                yield task
            part = len(rows)
            if rows:
                _, run_at, task_id, *_ = rows[-1]


def can_start(db: sqlite3.Connection, types: list[str], workflows: Sequence[str]) -> bool:
    """A look without the write lock: most wake-ups find nothing to start."""
    now = time.time()
    return any(
        next(_due(db, name, gate, limit, now, size=1), None) is not None
        for name, limit in _startable(db, types, now).items()
        for gate in ("", *workflows)
    )


def _park(db: sqlite3.Connection, limit: Limit, key: str, now: float, most: int) -> int:
    """Take the waiting tasks of a full key out of the queue index, where each claim reads them."""
    parked = 0
    for name in _types_of(db, limit.name):
        parked += db.execute(_PARK, (name, key, now, most - parked)).rowcount
    return parked


class Claimed(NamedTuple):
    rows: list[tuple[Any, ...]]
    again: bool


def claim(  # noqa: PLR0913  # the inputs of `Store.claim`
    db: sqlite3.Connection,
    types: list[str],
    workflows: Sequence[str],
    count: int,
    *,
    worker: str,
    lease_s: float,
    token: UUID,
) -> Claimed:
    now = time.time()
    limits = _startable(db, types, now)
    most = min(count, _CLAIM_TASKS)
    start = {"token": str(token), "now": now, "lease_s": lease_s, "worker": worker}
    rows: list[tuple[Any, ...]] = []
    size = parked = full_keys = 0
    again = False
    queues = [
        _due(db, name, gate, limit, now, size=most)
        for name, limit in limits.items()
        for gate in ("", *workflows)
    ]
    for _, _, task_id, task_type, key, length in heapq.merge(*queues) if most > 0 else ():
        limit = limits[task_type]
        if limit is not None:
            if limit.left <= 0 or key in limit.full:
                continue
            if (
                key is not None
                and limit.running_per_key is not None
                and running(db, limit.name, key) >= limit.running_per_key
            ):
                limit.full.add(key)
                full_keys += 1
                parked += _park(db, limit, key, now, _PARK_TASKS - parked)
                if parked >= _PARK_TASKS or full_keys >= _PARK_KEYS:  # a task behind must wait too
                    again = True
                    break
                continue
        if rows and size + length > _CLAIM_BYTES:
            break
        size += length
        rows.append(db.execute(_START, {**start, "id": task_id}).fetchone())
        if limit is not None:
            limit.left -= 1
            limit.started += 1
        if len(rows) >= most:
            break
    for limit in {id(limit): limit for limit in limits.values() if limit is not None}.values():
        if limit.started and limit.rate is not None and limit.burst is not None:
            full_at = now - limit.burst * limit.interval_s
            empty_at = max(limit.empty_at, full_at) + limit.started * limit.interval_s
            _set_empty_at(db, limit.name, empty_at)
    return Claimed(rows, again)


def _set_empty_at(db: sqlite3.Connection, limit: str, empty_at: float) -> None:
    db.execute("UPDATE fronta_limits SET empty_at = ? WHERE name = ?", (empty_at, limit))


def mark_started(
    db: sqlite3.Connection, leases: Iterable[tuple[int, UUID]], lease_s: float
) -> set[int]:
    values = {"now": time.time(), "lease_s": lease_s}
    return {
        task_id
        for task_id, token in leases
        if db.execute(_MARK_STARTED, {**values, "id": task_id, "token": str(token)}).rowcount
    }


# ---------------------------------------------------------------------- the end of attempts


class _Ended(NamedTuple):
    id: int
    type: str
    limit_key: str | None
    state: State
    workflow: str | None
    unstarted: float | None  # the time of the claim, if the handler never started


def complete(
    db: sqlite3.Connection, completions: Iterable[Completion], backoff_s: float
) -> list[Applied]:
    """The table of stops in REFERENCE.md ("Lifecycle"). A stale token changes nothing."""
    now = time.time()
    ended = []
    for done in completions:
        row = db.execute(
            "SELECT type, limit_key, reason, attempt, max_attempts, run_at, cancel_requested_at,"
            " workflow, started_at, claimed_at FROM fronta_tasks WHERE id = ? AND token = ?",
            (done.id, str(done.token)),
        ).fetchone()
        if row is None:
            continue
        task_type, key, reason, attempt, max_attempts, run_at, cancel, workflow, *since = row
        started_at, claimed_at = since
        released, unstarted = done.kind == "release", done.kind in _UNSTARTED
        if done.kind == "succeed":
            state = State.SUCCEEDED
        elif done.reason in _FINAL:
            state = State.FAILED
        elif cancel is not None or done.kind == "stop":
            state = State.CANCELLED
        elif unstarted or attempt < max_attempts:
            state = State.QUEUED
        else:
            state = State.FAILED
        if state is State.QUEUED and not released:
            run_at = _next_try(done, attempt, now, backoff_s)
        if state is State.CANCELLED:
            reason = Reason.STOPPED if cancel is None else Reason.CANCELLED
        elif not unstarted:
            reason = done.reason
        db.execute(
            _END,
            {
                "id": done.id,
                "state": state,
                "reason": reason,
                "result": done.data if done.kind == "succeed" else None,
                "error": None if done.kind == "succeed" else done.data,
                # A released task never started: its attempt and its place in the queue come back.
                # If it still waited for `decide_start`, it has not used an attempt.
                "attempt": attempt - 1 if released and started_at is not None else attempt,
                "started_at": None if released else started_at,
                "run_at": run_at,
                "now": now,
            },
        )
        told = None if state is State.QUEUED else workflow
        claimed = (claimed_at or started_at) if unstarted else None
        ended.append(_Ended(done.id, task_type, key, state, told, claimed))
    limit_of = limits_of(db, {task.type for task in ended})
    woken = _after_stop(db, [(limit_of[t.type], t) for t in ended if t.type in limit_of], now)
    free = {t.id: limit for t in ended if (limit := limit_of.get(t.type)) in woken}
    return [Applied(t.id, t.type, t.state, free.get(t.id), t.workflow) for t in ended]


def _next_try(done: Completion, attempt: int, now: float, backoff_s: float) -> float:
    if done.run_at is not None and done.run_at.timestamp() > now:
        return done.run_at.timestamp()
    if done.kind == "postpone":
        # A time that has passed comes from a clock that is behind: it must not ask again at once.
        return now + (10 if done.run_at is None else 1)
    if done.reason in (Reason.SHUTDOWN, Reason.WORKER_LOST):
        return now
    # Doubled with each attempt, at most one hour, with jitter.
    wait: float = min(3600, backoff_s * 2 ** min(attempt - 1, 64))
    return now + wait * random.uniform(0.5, 1)  # noqa: S311


def _after_stop(
    db: sqlite3.Connection, ended: list[tuple[str, _Ended]], now: float
) -> set[str | None]:
    """Give back the tokens of unstarted tasks and return the next tasks of the keys to the queue.

    Returns the limits under which a waiting task can start now.
    """
    woken: set[str | None] = set(
        unpark(db, {(limit, task.limit_key) for limit, task in ended if task.limit_key is not None})
    )
    for name, count in Counter(limit for limit, _ in ended).items():
        limit = get_limit(db, name)
        if limit is None:
            continue
        unstarted = [
            t.unstarted
            for of, t in ended
            if of == name and t.unstarted is not None and t.unstarted > _changed_at(db, t.type)
        ]
        if unstarted and limit.rate is not None:
            _give_back(db, limit, unstarted, now)
        if 1 <= limit.free_slots(db) <= count:  # all slots were taken until now
            woken.add(name)
    return woken


def _changed_at(db: sqlite3.Connection, task_type: str) -> float:
    (changed_at,) = db.execute(
        "SELECT limit_changed_at FROM fronta_task_types WHERE name = ?", (task_type,)
    ).fetchone()
    return float(changed_at)


def _give_back(db: sqlite3.Connection, limit: Limit, claimed: list[float], now: float) -> None:
    """A token is worth one interval of the rate, without the time since its claim.

    In this time the bucket would perhaps have been full without the claim, and then it would have
    lost the time. After `set_limit`, the token had another worth, and after the type got another
    limit (see `_changed_at`), it came from another one: it gives nothing back.
    """
    newest_first = sorted((at for at in claimed if at > limit.updated_at), reverse=True)
    worth = max(
        (n * limit.interval_s - (now - at) for n, at in enumerate(newest_first, 1)), default=0
    )
    if worth > 0:
        _set_empty_at(db, limit.name, limit.empty_at - worth)


def unpark(db: sqlite3.Connection, keys: Iterable[tuple[str, str]]) -> Counter[str]:
    """Return the first waiting tasks of these (limit, limit_key): limit -> number.

    For each type and gate as many as the key has free slots, so none can stop the others, also if
    it is paused or has no worker.
    """
    returned: Counter[str] = Counter()
    for name, key in keys:
        queues = [
            {"type": task_type, "key": key, "gate": gate}
            for task_type in _types_of(db, name)
            for (gate,) in db.execute(_PARKED_GATES, {"type": task_type, "key": key}).fetchall()
        ]
        limit = get_limit(db, name) if queues else None
        if limit is None or limit.running_per_key is None:
            continue
        slots = limit.running_per_key - running(db, name, key)
        for parked in queues if slots > 0 else ():
            values = {**parked, "slots": slots, "now": time.time()}
            returned[name] += db.execute(_UNPARK, values).rowcount
    return +returned


EXPIRED = (
    "SELECT id, token, worker, started_at FROM fronta_tasks"
    " WHERE state = 'running' AND lease_until < ?"
    " ORDER BY lease_until LIMIT ?"
)


def reap(db: sqlite3.Connection, most: int, backoff_s: float) -> list[Applied]:
    rows = db.execute(EXPIRED, (time.time(), most)).fetchall()
    lost = []
    for task_id, token, worker, started_at in rows:
        if started_at is None:  # `decide_start` had not answered: no handler ran
            lost.append(Completion(task_id, UUID(token), "release"))
            continue
        message = f"worker {worker} did not renew its lease; perhaps the handler ran"
        error = codec.encode({"message": message})
        lost.append(Completion(task_id, UUID(token), "fail", Reason.WORKER_LOST, error))
    return complete(db, lost, backoff_s)


def release_claim(db: sqlite3.Connection, token: UUID, backoff_s: float) -> list[Applied]:
    rows = db.execute(
        "SELECT id FROM fronta_tasks WHERE state = 'running' AND token = ?", (str(token),)
    ).fetchall()
    return complete(db, [Completion(task_id, token, "release") for (task_id,) in rows], backoff_s)


# ---------------------------------------------------------------------- waiting for work


def next_wake(
    db: sqlite3.Connection, types: list[str], workflows: Sequence[str], since_s: float
) -> float | None:
    """One index step for each priority of each type and gate, as in a claim.

    It goes to the first task later than the last look, or, while the limit of the type has no
    token, to its first task at all. A limit without a free slot is left out: the end of a running
    task gives a hint.
    """
    now = time.time()
    times = []
    for name, limit_name in _unpaused(db, types).items():
        token_at = -math.inf
        if limit_name is not None:
            limit = get_limit(db, limit_name)
            if limit is None or limit.free_slots(db) <= 0:
                continue
            if limit.rate is not None:
                token_at = limit.empty_at + limit.interval_s
        after = now - since_s if token_at <= now - since_s else -math.inf
        for gate in ("", *workflows):
            priority: float = math.inf
            while row := db.execute(_NEXT_PRIORITY, (name, gate, priority)).fetchone():
                (priority,) = row
                first = db.execute(_FIRST_AFTER, (name, gate, priority, after)).fetchone()
                if first is not None:
                    times.append(max(first[0], token_at))
    return min(times) - now if times else None
