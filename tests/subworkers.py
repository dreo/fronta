"""Worker instances for `fronta worker tests.subworkers:<name>`; settings come from `FRONTA_*`."""

from __future__ import annotations

from fronta import Client, Worker
from tests.workers import (
    Ledger,
    blocker_task,
    boxed_program,
    deaf_program,
    echo_program,
    lifespan,
    long_program,
    progress_task,
    sleep_task,
    state_task,
    stubborn_task,
)

client = Client()  # FRONTA_DSN and friends from the environment

crash_worker = Worker(client, [sleep_task])
program_worker = Worker(client, [long_program, boxed_program])
deaf_worker = Worker(client, [deaf_program])
fatal_worker = Worker(client, [stubborn_task, sleep_task])
blocker_worker = Worker(client, [blocker_task])
e2e_worker = Worker(client, [sleep_task, progress_task, state_task], lifespan=lifespan)
e2e_program_worker = Worker(client, [echo_program])
ledger_worker = Worker(client, [sleep_task], workflows=[Ledger(pause_s=60)])
