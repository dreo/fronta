"""Task definitions: the `task` / `process_task` decorators and what a handler receives.

Stored inputs are the model's JSON-mode dump by alias (the shape the published validation schema
describes and the server stores), made round-trippable (`round_trip=True`, so `Json[T]` fields
stay JSON text). Workers validate stored inputs in JSON mode accepting both aliases and field
names, so strict types (datetime, UUID, ...) and aliased fields survive the queue. An input that
would not validate again is rejected at enqueue with `InvalidInput` rather than failing the task
permanently at claim time.
"""

from __future__ import annotations

import functools
import inspect
import math
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Generic, Protocol

from pydantic import BaseModel, ValidationError
from typing_extensions import TypeVar

from fronta import codec
from fronta.errors import InvalidInput, PayloadTooLarge
from fronta.model import Executor, Sandbox, TaskTypeSpec, check_name, check_retries

if TYPE_CHECKING:
    import asyncio
    import logging

    from fronta.client import Client
    from fronta.model import JSON


# The defaults permit `fronta.Context`, `list[fronta.TaskDefinition]` and a `Worker` without a
# lifespan in strict type checks.
StateT = TypeVar("StateT", default=Any)
InputT = TypeVar("InputT", bound=BaseModel, default=Any)
OutputT = TypeVar("OutputT", default=Any)


class Context(Protocol[StateT]):
    """What a handler receives. Implemented by the worker."""

    task_id: int
    attempt: int
    state: StateT
    log: logging.LoggerAdapter[logging.Logger]
    metadata: Any
    cancelled: asyncio.Event
    client: Client
    """The client of the worker. A task that it enqueues does not depend on this attempt."""

    async def progress(self, value: JSON) -> None:
        """Store progress (any JSON value up to the progress cap; over-cap raises)."""


type Handler[InputT: BaseModel, OutputT] = Callable[[Context[Any], InputT], Awaitable[OutputT]]


def dump_input(model: BaseModel) -> dict[str, Any]:
    """The stored representation of a validated input (see the module docstring)."""
    value = model.model_dump(mode="json", by_alias=True, round_trip=True)
    if not isinstance(value, dict):
        msg = f"input of {type(model).__name__} must serialize to a JSON object"
        raise InvalidInput(msg)
    return value


def load_input[M: BaseModel](model: type[M], text: str) -> M:
    """Validate a stored input (JSON text) in JSON mode, accepting aliases and field names."""
    return model.model_validate_json(text, by_alias=True, by_name=True)


class TaskDefinition(Generic[InputT, OutputT]):
    """An asyncio task type: name, models, limits and the handler."""

    executor = Executor.ASYNCIO

    def __init__(  # noqa: PLR0913  # one keyword per field
        self,
        name: str,
        *,
        input_model: type[InputT],
        output_model: type[BaseModel] | None,
        handler: Handler[InputT, OutputT] | None,
        limit: str | None,
        tags: Sequence[str],
        retries: int = 0,
        timeout_s: float | None = None,
    ) -> None:
        check_name(name)
        check_retries(retries)
        if timeout_s is not None and not 0 < timeout_s < math.inf:
            msg = f"timeout_s must be a positive number of seconds, got {timeout_s!r}"
            raise InvalidInput(msg)
        if limit is not None:
            check_name(limit, "limit name")
        if isinstance(tags, str):
            msg = f"tags must be a sequence of names, got the single text {tags!r}"
            raise InvalidInput(msg)
        for tag in tags:
            check_name(tag, "tag")
        self.name = name
        self.input_model = input_model
        self.output_model = output_model
        self.handler = handler
        self.limit = limit
        self.tags = tuple(sorted(set(tags)))
        self.retries = retries
        self.timeout_s = timeout_s  # None: `attempt_timeout_s` of the worker

    def __repr__(self) -> str:
        return f"<{type(self).__name__} {self.name!r}>"

    @property
    def spec(self) -> TaskTypeSpec:
        return TaskTypeSpec(
            name=self.name,
            executor=self.executor,
            input_schema=self.input_model.model_json_schema(mode="validation"),
            output_schema=(
                None
                if self.output_model is None
                else self.output_model.model_json_schema(mode="serialization")
            ),
            tags=self.tags,
            limit_name=self.limit,
            retries=self.retries,
        )

    def encode_input(self, input: InputT | Mapping[str, Any], cap: int) -> str:
        """Validate against the input model and encode; enforce the payload cap.

        The encoded text is validated once more the way a worker will validate it, so an input
        that cannot round-trip (a serializer that changes shape, aliases that differ between
        validation and serialization) is refused here instead of failing the task at claim.
        """
        model = (
            input if isinstance(input, self.input_model) else self.input_model.model_validate(input)
        )
        try:
            text = codec.encode_capped(dump_input(model), cap, "payload")
        except codec.OverCap as exc:
            raise PayloadTooLarge(str(exc)) from exc
        except (codec.Unstorable, TypeError) as exc:
            msg = f"input of {self.name!r} cannot be stored: {exc}"
            raise InvalidInput(msg) from exc
        try:
            load_input(self.input_model, text)
        except ValidationError as exc:
            msg = (
                f"input of {self.name!r} does not survive the queue round trip through"
                f" {self.input_model.__name__}: {exc}"
            )
            raise InvalidInput(msg) from exc
        return text


class ProcessTaskDefinition(TaskDefinition[InputT, dict[str, Any]]):
    """A sandboxed executable: input on stdin, result `{exit_code, stdout, stderr, truncated}`."""

    executor = Executor.PROCESS

    def __init__(  # noqa: PLR0913  # one keyword per field
        self,
        name: str,
        *,
        argv: tuple[str, ...],
        input_model: type[InputT],
        sandbox: Sandbox,
        limit: str | None,
        tags: Sequence[str],
        retries: int = 0,
    ) -> None:
        if not argv:
            msg = "argv must not be empty"
            raise ValueError(msg)
        super().__init__(
            name,
            input_model=input_model,
            output_model=None,
            handler=None,
            limit=limit,
            tags=tags,
            retries=retries,
            timeout_s=sandbox.max_seconds,
        )
        self.argv = argv
        self.sandbox = sandbox


def check_definition(task: object) -> None:
    """Raise a clear error for something else, like the name of a task or its function."""
    if not isinstance(task, TaskDefinition):
        msg = (
            "a task is the object that `@fronta.task` or `fronta.process_task` returns, got"
            f" {task!r}"
        )
        raise TypeError(msg)


def _can_be_awaited(handler: object) -> bool:
    """Whether the result of a handler can be awaitable. False only if it surely is not.

    The wrapper that a decorator returns can be a plain `def` and return the coroutine of the
    function inside. It has this function in its closure or, with `functools.wraps`, as
    `__wrapped__`. And nobody knows what an object with `__call__` returns.
    """
    if isinstance(handler, functools.partial):
        handler = handler.func
    if inspect.ismethod(handler):
        handler = handler.__func__
    if not inspect.isfunction(handler):
        return callable(handler)
    return (
        inspect.iscoroutinefunction(handler)
        or handler.__closure__ is not None
        or hasattr(handler, "__wrapped__")
    )


def task[InputT: BaseModel, OutputT](  # noqa: PLR0913  # one keyword per field
    name: str,
    *,
    input: type[InputT],
    output: type[BaseModel] | None = None,
    limit: str | None = None,
    tags: Sequence[str] = (),
    retries: int = 0,
    timeout_s: float | None = None,
) -> Callable[[Handler[InputT, OutputT]], TaskDefinition[InputT, OutputT]]:
    """Declare an asyncio task type. Decorates `async def handler(ctx, input) -> output`.

    `limit` names a limit that `Client.set_limit` sets; until then the tasks wait. Several types can
    share one limit. `Client.pause` can stop all types that have one of these `tags`.

    `retries` counts for each enqueue that does not give its own number. An attempt may take
    `timeout_s` seconds; without it, the setting `attempt_timeout_s` of the worker counts.
    """

    def decorate(handler: Handler[InputT, OutputT]) -> TaskDefinition[InputT, OutputT]:
        if not _can_be_awaited(handler):
            msg = (
                f"the handler of {name!r} must be an `async def` without `yield`, got {handler!r};"
                " mark a function that returns an awaitable with `inspect.markcoroutinefunction`"
            )
            raise TypeError(msg)
        return TaskDefinition(
            name,
            input_model=input,
            output_model=output,
            handler=handler,
            limit=limit,
            tags=tags,
            retries=retries,
            timeout_s=timeout_s,
        )

    return decorate


def process_task[InputT: BaseModel](  # noqa: PLR0913  # one keyword per field
    name: str,
    argv: tuple[str, ...] | list[str],
    *,
    input: type[InputT],
    sandbox: Sandbox | None = None,
    limit: str | None = None,
    tags: Sequence[str] = (),
    retries: int = 0,
) -> ProcessTaskDefinition[InputT]:
    """Declare a sandboxed process task type. `argv[0]` is resolved inside the sandbox.

    The time limit of an attempt is `Sandbox.max_seconds`.
    """
    if isinstance(argv, (str, bytes)):
        msg = f"argv must be a list with one text for each argument, got the single text {argv!r}"
        raise InvalidInput(msg)
    return ProcessTaskDefinition(
        name,
        argv=tuple(argv),
        input_model=input,
        sandbox=sandbox or Sandbox(),
        limit=limit,
        tags=tags,
        retries=retries,
    )
