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
    Executor,
    LimitRow,
    PauseRow,
    Reason,
    Sandbox,
    State,
    Stats,
    SubscriptionStats,
    TaskEvent,
    TaskRow,
    TaskSummary,
    TaskTypeRow,
    TypeStats,
    Waiting,
)
from fronta.worker import Worker

__version__: str = version("fronta")

__all__ = [
    "Batch",
    "Client",
    "ConfigurationError",
    "Context",
    "Executor",
    "Feed",
    "FrontaError",
    "InputValidationError",
    "InvalidInput",
    "LimitRow",
    "NonRetryableError",
    "NotCancellable",
    "NotRequeueable",
    "PauseRow",
    "PayloadTooLarge",
    "ProcessTaskDefinition",
    "ProgressTooLarge",
    "Reason",
    "ResultSerializationError",
    "Sandbox",
    "SandboxError",
    "Settings",
    "State",
    "Stats",
    "SubscriptionStats",
    "TaskDefinition",
    "TaskEvent",
    "TaskNotFound",
    "TaskRow",
    "TaskSummary",
    "TaskTypeRow",
    "Transaction",
    "TypeStats",
    "UnknownTaskType",
    "Waiting",
    "Worker",
    "__version__",
    "process_task",
    "task",
]
