"""Task definitions: the `task` / `process_task` decorators and what a handler receives.

Stored inputs are the model's JSON-mode dump by alias (the shape the published validation schema
describes and the server stores), made round-trippable (`round_trip=True`, so `Json[T]` fields
stay JSON text). Workers validate stored inputs in JSON mode accepting both aliases and field
names, so strict types (datetime, UUID, ...) and aliased fields survive the queue. An input that
would not validate again is rejected at enqueue with `InvalidInput` rather than failing the task
permanently at claim time.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from typing import TYPE_CHECKING, Any, Protocol

from pydantic import BaseModel, ValidationError

from fronta import codec
from fronta.errors import InvalidInput, PayloadTooLarge
from fronta.model import Executor, Sandbox, TaskTypeSpec, check_name

if TYPE_CHECKING:
    import asyncio
    import logging

    from fronta.client import Client
    from fronta.model import JSON


class Context[StateT](Protocol):
    """What a handler receives. Implemented by the worker."""

    task_id: int
    attempt: int
    state: StateT
    log: logging.LoggerAdapter[logging.Logger]
    metadata: JSON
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


class TaskDefinition[InputT: BaseModel, OutputT]:
    """An asyncio task type: name, models, limits and the handler."""

    executor = Executor.ASYNCIO

    def __init__(  # noqa: PLR0913  # one keyword per field
        self,
        name: str,
        *,
        input_model: type[InputT],
        output_model: type[BaseModel] | None,
        handler: Handler[InputT, OutputT] | None,
        max_concurrency: int | None,
        max_concurrency_per_key: int | None,
    ) -> None:
        check_name(name)
        for limit in (max_concurrency, max_concurrency_per_key):
            if limit is not None and not (isinstance(limit, int) and limit >= 1):
                msg = f"a concurrency limit must be None or an integer >= 1, got {limit!r}"
                raise ValueError(msg)
        self.name = name
        self.input_model = input_model
        self.output_model = output_model
        self.handler = handler
        self.max_concurrency = max_concurrency
        self.max_concurrency_per_key = max_concurrency_per_key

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
            max_concurrency=self.max_concurrency,
            max_concurrency_per_key=self.max_concurrency_per_key,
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


class ProcessTaskDefinition[InputT: BaseModel](TaskDefinition[InputT, dict[str, Any]]):
    """A sandboxed executable: input on stdin, result `{exit_code, stdout, stderr, truncated}`."""

    executor = Executor.PROCESS

    def __init__(  # noqa: PLR0913  # one keyword per field
        self,
        name: str,
        *,
        argv: tuple[str, ...],
        input_model: type[InputT],
        sandbox: Sandbox,
        max_concurrency: int | None,
        max_concurrency_per_key: int | None,
    ) -> None:
        if not argv:
            msg = "argv must not be empty"
            raise ValueError(msg)
        super().__init__(
            name,
            input_model=input_model,
            output_model=None,
            handler=None,
            max_concurrency=max_concurrency,
            max_concurrency_per_key=max_concurrency_per_key,
        )
        self.argv = argv
        self.sandbox = sandbox


def task[InputT: BaseModel, OutputT](
    name: str,
    *,
    input: type[InputT],
    output: type[BaseModel] | None = None,
    max_concurrency: int | None = None,
    max_concurrency_per_key: int | None = None,
) -> Callable[[Handler[InputT, OutputT]], TaskDefinition[InputT, OutputT]]:
    """Declare an asyncio task type. Decorates `async def handler(ctx, input) -> output`."""

    def decorate(handler: Handler[InputT, OutputT]) -> TaskDefinition[InputT, OutputT]:
        return TaskDefinition(
            name,
            input_model=input,
            output_model=output,
            handler=handler,
            max_concurrency=max_concurrency,
            max_concurrency_per_key=max_concurrency_per_key,
        )

    return decorate


def process_task[InputT: BaseModel](  # noqa: PLR0913  # one keyword per field
    name: str,
    argv: tuple[str, ...] | list[str],
    *,
    input: type[InputT],
    sandbox: Sandbox | None = None,
    max_concurrency: int | None = None,
    max_concurrency_per_key: int | None = None,
) -> ProcessTaskDefinition[InputT]:
    """Declare a sandboxed process task type. `argv[0]` is resolved inside the sandbox."""
    return ProcessTaskDefinition(
        name,
        argv=tuple(argv),
        input_model=input,
        sandbox=sandbox or Sandbox(),
        max_concurrency=max_concurrency,
        max_concurrency_per_key=max_concurrency_per_key,
    )
