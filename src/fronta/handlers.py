"""One call of a handler: its input is validated before, its result after it."""

from __future__ import annotations

from functools import lru_cache
from typing import TYPE_CHECKING, Any

from jsonschema import Draft202012Validator
from jsonschema.exceptions import ValidationError as SchemaValidationError
from pydantic import BaseModel, ValidationError

from fronta import codec
from fronta.definitions import load_input
from fronta.errors import InputValidationError, ResultSerializationError

if TYPE_CHECKING:
    from fronta.definitions import Context, TaskDefinition
    from fronta.model import TaskRow


async def run_handler(
    definition: TaskDefinition[Any, Any], row: TaskRow, ctx: Context[Any], result_cap: int
) -> str:
    """The JSON of the result."""
    value = await definition.handler(ctx, validate_input(definition, row))
    return encode_result(definition, value, result_cap)


def validate_input(definition: TaskDefinition[Any, Any], row: TaskRow) -> BaseModel:
    """Validate the stored input in JSON mode (aliases and field names both accepted)."""
    try:
        model: BaseModel = load_input(definition.input_model, codec.encode(row.input))
    except (ValidationError, ValueError, TypeError) as exc:
        msg = f"input of task {row.id} does not match {definition.input_model.__name__}: {exc}"
        raise InputValidationError(msg) from exc
    return model


@lru_cache(maxsize=128)
def _result_validator(model: type[BaseModel]) -> Draft202012Validator:
    return Draft202012Validator(
        model.model_json_schema(mode="serialization"),
        format_checker=Draft202012Validator.FORMAT_CHECKER,
    )


def encode_result(definition: TaskDefinition[Any, Any], value: object, cap: int) -> str:
    """Validate against the output model (if any) and encode; anything else is a final failure.

    Cycles and excessive depth are caught by the codec before recursion could turn them into a
    retryable `RecursionError`; the recursion error itself is mapped as a backstop.
    """
    try:
        if definition.output_model is not None:
            value = definition.output_model.model_validate(value).model_dump(
                mode="json", by_alias=True, warnings="error"
            )
        elif isinstance(value, BaseModel):
            value = value.model_dump(mode="json")
        encoded = codec.encode_capped(value, cap, "result")  # type: ignore[arg-type]  # checked by dumps
        if definition.output_model is not None:
            # Existing Pydantic instances may have been mutated without revalidation, and
            # custom serializers can change shape. Check the exact representation we publish.
            _result_validator(definition.output_model).validate(value)
        return encoded
    except (ValidationError, SchemaValidationError, TypeError, ValueError, RecursionError) as exc:
        msg = f"result of task {definition.name!r} cannot be stored: {exc}"
        raise ResultSerializationError(msg) from exc
