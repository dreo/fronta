"""Fronta: distributed task processing on PostgreSQL with sandboxed process execution."""

from importlib.metadata import version

from fronta.client import Batch, Client, Feed, Transaction
from fronta.config import Settings
from fronta.definitions import (
    Context,
    ProcessTaskDefinition,
    TaskDefinition,
    process_task,
    task,
)
from fronta.errors import (
    ConfigurationError,
    FrontaError,
    InputValidationError,
    InvalidInput,
    NonRetryableError,
    NotCancellable,
    NotRequeueable,
    PayloadTooLarge,
    ProgressTooLarge,
    ResultSerializationError,
    SandboxError,
    TaskNotFound,
    UnknownTaskType,
)
from fronta.model import (
    Backoff,
    Executor,
    Policy,
    Sandbox,
    State,
    TaskEvent,
    TaskRow,
    TaskSummary,
    TaskTypeRow,
)
from fronta.worker import Worker

__version__: str = version("fronta")

__all__ = [
    "Backoff",
    "Batch",
    "Client",
    "ConfigurationError",
    "Context",
    "Executor",
    "Feed",
    "FrontaError",
    "InputValidationError",
    "InvalidInput",
    "NonRetryableError",
    "NotCancellable",
    "NotRequeueable",
    "PayloadTooLarge",
    "Policy",
    "ProcessTaskDefinition",
    "ProgressTooLarge",
    "ResultSerializationError",
    "Sandbox",
    "SandboxError",
    "Settings",
    "State",
    "TaskDefinition",
    "TaskEvent",
    "TaskNotFound",
    "TaskRow",
    "TaskSummary",
    "TaskTypeRow",
    "Transaction",
    "UnknownTaskType",
    "Worker",
    "__version__",
    "process_task",
    "task",
]
