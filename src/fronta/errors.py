"""Domain exceptions.

They live in one bottom-layer module because they form the public API surface (`fronta.X`) and are
raised and handled across layers (codec -> handlers -> worker/server).
"""

from __future__ import annotations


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
    """The sandbox does not work on this host, so the program did not run or was stopped."""


class ProgramFailed(FrontaError):
    """A program of `ctx.execute` ended with another exit code than 0, or a limit stopped it."""

    def __init__(
        self,
        exit_code: int,
        stdout: bytes = b"",
        stderr: bytes = b"",
        stopped_by: str | None = None,
        problems: tuple[str, ...] = (),
    ) -> None:
        super().__init__(exit_code, stdout, stderr, stopped_by, problems)
        self.exit_code = exit_code
        self.stdout = stdout
        self.stderr = stderr
        self.stopped_by = stopped_by
        self.problems = problems

    def __str__(self) -> str:
        why = f"exit code {self.exit_code}"
        if self.stopped_by is not None:
            why = f"stopped by its limit: {self.stopped_by}"
        lines = self.stderr.decode(errors="replace").strip().splitlines()
        return "; ".join([why, *self.problems, *(line[:500] for line in lines[-1:])])


class NotRequeueable(FrontaError):
    """The task is not failed/cancelled, or its dedupe key is occupied by an active task."""
