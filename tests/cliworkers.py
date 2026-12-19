"""A worker built without explicit settings: the CLI resolves `FRONTA_*` when it starts."""

from fronta import Client, Worker
from tests.workers import sleep_task

worker = Worker(Client(), [sleep_task])
