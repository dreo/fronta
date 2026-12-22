"""Worker instances for `fronta worker tests.subworkers:<name>`; settings come from `FRONTA_*`."""

from __future__ import annotations

from fronta import Client, Worker
from tests.workers import (
    Ledger,
    blocker_task,
    echo_proc,
    lifespan,
    limited_program,
    long_proc,
    progress_task,
    sleep_task,
    state_task,
    stubborn_task,
)

client = Client()  # FRONTA_DSN and friends from the environment

crash_worker = Worker(client, [sleep_task])
sandbox_crash_worker = Worker(client, [sleep_task, long_proc])
fatal_worker = Worker(client, [stubborn_task, sleep_task])
blocker_worker = Worker(client, [blocker_task])
e2e_worker = Worker(client, [sleep_task, progress_task, state_task], lifespan=lifespan)
e2e_process_worker = Worker(client, [echo_proc])
limited_worker = Worker(client, [limited_program])
ledger_worker = Worker(client, [sleep_task], workflows=[Ledger(pause_s=60)])
