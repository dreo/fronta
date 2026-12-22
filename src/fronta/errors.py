"""Domain exceptions.

They live in one bottom-layer module because they form the public API surface (`fronta.X`) and are
raised and handled across layers (codec -> executors -> worker/server).
"""


class FrontaError(Exception):
    """Base class of every Fronta error."""


class ConfigurationError(FrontaError):
    """Invalid settings or definition parameters."""


class PayloadTooLarge(FrontaError):
    """Enqueue input exceeds the payload cap (UTF-8 bytes of the JSON encoding)."""


class ProgressTooLarge(FrontaError):
    """`ctx.progress()` value exceeds the progress cap."""


class InputValidationError(FrontaError):
    """Stored input does not match the input model at claim time. Fails the task without retry."""


class ResultSerializationError(FrontaError):
    """Result is not JSON, not finite, over the cap, or violates the output model. No retry."""


class NonRetryableError(FrontaError):
    """Raised by a handler to fail the task without retry."""


class RunClosed(FrontaError):
    """The run was cancelled: it takes no new tasks and no retries."""


class KeyInUse(FrontaError):
    """An active task has the `key`: it is not of this run, or this transaction cancels it."""


class CancelNeedsFronta(FrontaError):
    """A cancel in `client.bind(conn).run()`: only a transaction that Fronta commits can cancel."""


class StateTooLarge(FrontaError):
    """The state of a run exceeds its cap (UTF-8 bytes of the JSON encoding)."""


class UnknownTaskType(FrontaError):
    """The task type has not been published by any worker."""


class TaskNotFound(FrontaError):
    """No task with this id."""


class RunNotFound(FrontaError):
    """No run with this `RunRow.id`."""


class NotCancellable(FrontaError):
    """The task is already terminal."""


class InvalidInput(FrontaError, ValueError):
    """An enqueue argument or a server-side input was rejected before anything was written.

    Raised for inputs that do not match the model or the published JSON schema, keys and names
    outside their byte bounds or carrying NUL / lone surrogates, priorities outside the database
    range, naive `run_at` values, and inputs that would not survive the queue round trip. It is
    also a `ValueError`, so callers that caught `ValueError` before keep working.
    """


class SandboxError(FrontaError):
    """The sandbox cannot be set up on this host (probe failed) or a spawn failed."""


class MachineError(FrontaError):
    """A machine gave no result: it does not start, or the connection to it was lost."""


class NotRequeueable(FrontaError):
    """The task is not failed/cancelled, or its dedupe key is occupied by an active task."""
