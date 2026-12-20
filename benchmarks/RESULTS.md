# Measured on one machine

The tasks here do no work, so the numbers show only what Fronta and the database need. They are for one machine:
measure your own before you plan with them.

```bash
uv build --wheel --out-dir .scratch/new
uv venv .scratch/new/venv && uv pip install --python .scratch/new/venv .scratch/new/*.whl
.scratch/new/venv/bin/python benchmarks/bench.py --output benchmarks/RESULTS.md \
  --dsn postgresql://postgres:password@localhost/postgres
```

The role must be able to create databases; each measurement gets a new one, and it is dropped afterwards. Without
`--dsn`, only SQLite is measured. Its files are in `--folder`, which must be on a real disk. Nothing else may run on
the machine. `--part idle` measures one part, and `--quick` only shows that everything works.

- `--old PYTHON` compares with version 0.6.1: build it from its tag in the same way, in an environment of its own.
- `--container NAME` adds the CPU time of the server, if it is a Docker container.

Each measurement has new worker processes. A value is the median of all rounds, with the lowest and the highest in
brackets. `commit ms` is the time of one small commit directly before: mostly the wait for the disk. `max load` is the
highest load of the machine before a round; it contains the measurement before. A limit "that is never full" is one
million, for `rate` in each second; `running_per_key` has 100 keys.

<!-- Below: written by bench.py -->

2026-12-20, 24 minutes, 3 rounds.

- Fronta 0.6.1, commit 7ba4253
- 13th Gen Intel(R) Core(TM) i5-13500T, 20 threads, 61 GiB, Linux-7.0.0-34-generic-x86_64-with-glibc2.43
- Python 3.13.13, psycopg 3.3.10, SQLite 3.50.4
- PostgreSQL 18.6 (Debian 18.6-1.pgdg13+2) on the same machine, `shared_buffers = 2GB`, `max_wal_size = 4GB`, `fsync = on`, `synchronous_commit = on`

## Version 0.6.1 and this one, on PostgreSQL

|  |  |  | 0.6.1 | this one | this one / 0.6.1 |
| --- | --- | --- | --- | --- | --- |
| start | workers 1 | median ms | 16.6 (15.9 to 18.7) | 11.3 (11.1 to 11.9) | 0.68 |
| start | workers 1 | 95% ms | 22.4 (21.3 to 23.9) | 18.3 (17 to 18.5) | 0.82 |
| start | workers 4 | median ms | 17.8 (16.7 to 18) | 11 (10.6 to 11.3) | 0.62 |
| start | workers 4 | 95% ms | 22.4 (21.8 to 24.7) | 17.3 (15.6 to 17.9) | 0.77 |
| start | workers 16 | median ms | 18.2 (18 to 19.2) | 12.6 (12.5 to 12.6) | 0.69 |
| start | workers 16 | 95% ms | 24 (23.1 to 25.2) | 17.9 (17 to 18) | 0.75 |
| rate | workers 1, concurrency 10, table empty | tasks/s | 985 (958 to 1,025) | 1,169 (1,102 to 1,185) | 1.19 |
| rate | workers 1, concurrency 10, table empty | s until all work | 0.0258 (0.0183 to 0.0352) | 0.0409 (0.0384 to 0.0513) | 1.58 |
| rate | workers 1, concurrency 64, table empty | tasks/s | 5,006 (4,503 to 5,814) | 4,614 (4,362 to 5,016) | 0.92 |
| rate | workers 1, concurrency 64, table empty | s until all work | 0.0246 (0.024 to 0.0303) | 0.0392 (0.0331 to 0.0449) | 1.60 |
| rate | workers 4, concurrency 10, table empty | tasks/s | 3,399 (3,265 to 3,416) | 3,938 (3,629 to 4,028) | 1.16 |
| rate | workers 4, concurrency 10, table empty | s until all work | 0.0332 (0.0299 to 0.0353) | 0.0387 (0.0346 to 0.0408) | 1.16 |
| rate | workers 4, concurrency 64, table empty | tasks/s | 16,396 (16,089 to 16,422) | 18,492 (18,115 to 19,361) | 1.13 |
| rate | workers 4, concurrency 64, table empty | s until all work | 0.0337 (0.0285 to 0.0363) | 0.0373 (0.0328 to 0.0383) | 1.11 |
| rate | workers 16, concurrency 10, table empty | tasks/s | 12,676 (12,653 to 12,717) | 12,182 (11,798 to 12,538) | 0.96 |
| rate | workers 16, concurrency 10, table empty | s until all work | 0.0643 (0.0628 to 0.0687) | 0.0585 (0.0516 to 0.0626) | 0.91 |
| rate | workers 16, concurrency 64, table empty | tasks/s | 46,429 (46,133 to 46,696) | 46,501 (46,090 to 46,560) | 1.00 |
| rate | workers 16, concurrency 64, table empty | s until all work | 0.0657 (0.065 to 0.0801) | 0.0643 (0.0452 to 0.0644) | 0.98 |
| idle | workers 16 | CPU of one worker, % of a core | 0.346 (0.338 to 0.359) | 0.463 (0.451 to 0.479) | 1.34 |
| idle | workers 16 | statements/s of all | 20.2 (19.9 to 20.8) | 43.6 (43.5 to 43.7) | 2.15 |
| idle | workers 16 | CPU of the server, % of a core | 5.29 (5.21 to 5.6) | 3.39 (3.24 to 3.75) | 0.64 |
| idle | workers 1 | CPU of one worker, % of a core | 0.405 (0.371 to 0.411) | 0.51 (0.422 to 0.574) | 1.26 |
| idle | workers 1 | statements/s of all | 3.74 (3.74 to 3.85) | 5.59 (5.02 to 5.63) | 1.49 |
| idle | workers 1 | CPU of the server, % of a core | 0.682 (0.668 to 0.799) | 0.689 (0.605 to 0.824) | 1.01 |

## From the enqueue to the start, on an idle system

| database | version | workers |  | median ms | 95% ms | max ms | commit ms | max load |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| PostgreSQL | this one | 1 | `client.enqueue` | 11.3 (11.1 to 11.9) | 18.3 (17 to 18.5) | 37.9 | 1.34 (1.29 to 1.35) | 1.59 |
| PostgreSQL | this one | 1 | `client.transaction` | 12.4 (12.3 to 12.6) | 18.7 (15.2 to 20.4) | 44.4 | 1.34 (1.29 to 1.35) | 1.59 |
| PostgreSQL | this one | 1 | `client.bind` | 13.4 (13.3 to 14) | 18.8 (17.5 to 19) | 21.8 | 1.34 (1.29 to 1.35) | 1.59 |
| PostgreSQL | 0.6.1 | 1 | `client.enqueue` | 16.6 (15.9 to 18.7) | 22.4 (21.3 to 23.9) | 54.4 | 1.67 (1.32 to 1.71) | 1.65 |
| PostgreSQL | this one | 4 | `client.enqueue` | 11 (10.6 to 11.3) | 17.3 (15.6 to 17.9) | 47.3 | 1.35 (1.31 to 1.62) | 1.91 |
| PostgreSQL | this one | 4 | `client.transaction` | 12.5 (12.3 to 13.1) | 18.2 (17.3 to 20.7) | 33.9 | 1.35 (1.31 to 1.62) | 1.91 |
| PostgreSQL | this one | 4 | `client.bind` | 12.5 (12.1 to 13.3) | 17.9 (16.8 to 19.2) | 21.4 | 1.35 (1.31 to 1.62) | 1.91 |
| PostgreSQL | 0.6.1 | 4 | `client.enqueue` | 17.8 (16.7 to 18) | 22.4 (21.8 to 24.7) | 55.4 | 1.37 (1.28 to 1.42) | 1.99 |
| PostgreSQL | this one | 16 | `client.enqueue` | 12.6 (12.5 to 12.6) | 17.9 (17 to 18) | 43 | 1.47 (1.32 to 1.54) | 2.65 |
| PostgreSQL | this one | 16 | `client.transaction` | 14.5 (14.4 to 15) | 20.4 (19.9 to 21.1) | 42.8 | 1.47 (1.32 to 1.54) | 2.65 |
| PostgreSQL | this one | 16 | `client.bind` | 14.3 (13.3 to 14.4) | 19.7 (18.5 to 20.5) | 25.3 | 1.47 (1.32 to 1.54) | 2.65 |
| PostgreSQL | 0.6.1 | 16 | `client.enqueue` | 18.2 (18 to 19.2) | 24 (23.1 to 25.2) | 63.5 | 1.39 (1.28 to 1.64) | 2.95 |
| SQLite | this one | 1 | `client.enqueue` | 32.6 (32 to 40.7) | 60.4 (58.4 to 62.9) | 73.8 | 4.88 (4.76 to 5.04) | 2.01 |
| SQLite | this one | 1 | `client.transaction` | 36.2 (30.7 to 39.9) | 60.1 (55.8 to 61.8) | 67.2 | 4.88 (4.76 to 5.04) | 2.01 |
| SQLite | this one | 1 | `client.bind` | 37.4 (30.2 to 38.5) | 57.3 (51.6 to 59.3) | 61.2 | 4.88 (4.76 to 5.04) | 2.01 |
| SQLite | this one | 4 | `client.enqueue` | 28.7 (26.3 to 29.2) | 49.5 (46.9 to 52.3) | 57 | 5.17 (4.95 to 5.52) | 2.56 |
| SQLite | this one | 4 | `client.transaction` | 24.6 (22.6 to 32.5) | 48.7 (44.2 to 53.5) | 57.5 | 5.17 (4.95 to 5.52) | 2.56 |
| SQLite | this one | 4 | `client.bind` | 25.3 (23.8 to 26.5) | 45.4 (45.4 to 54.4) | 59.9 | 5.17 (4.95 to 5.52) | 2.56 |
| SQLite | this one | 16 | `client.enqueue` | 26.6 (21.9 to 29) | 51.6 (44.6 to 53.8) | 55 | 5.48 (5.2 to 5.64) | 4.03 |
| SQLite | this one | 16 | `client.transaction` | 25.9 (17.2 to 30.5) | 48.6 (34.4 to 50.1) | 68.6 | 5.48 (5.2 to 5.64) | 4.03 |
| SQLite | this one | 16 | `client.bind` | 21.4 (19.6 to 23) | 46.4 (38.7 to 49.7) | 58.7 | 5.48 (5.2 to 5.64) | 4.03 |


## From the moment a waiting task is due to its start, with 4 workers

| database |  | median ms | 95% ms | max ms | commit ms | max load |
| --- | --- | --- | --- | --- | --- | --- |
| PostgreSQL | a retry | 7.34 (7.33 to 8.23) | 12.5 (11.8 to 13.4) | 16.7 | 1.25 (1.24 to 1.53) | 1.99 |
| PostgreSQL | `run_at` | 7.87 (7.27 to 8.2) | 12.4 (11.9 to 13.7) | 15 | 1.25 (1.24 to 1.53) | 1.99 |
| PostgreSQL | the end of a task at a full limit | 19.3 (17.2 to 21.9) | 28.3 (28.1 to 31.8) | 33.5 | 1.25 (1.24 to 1.53) | 1.99 |
| SQLite | a retry | 10 (9.61 to 10.6) | 14.4 (13.4 to 15.3) | 20.4 | 5.12 (5.03 to 5.16) | 1.92 |
| SQLite | `run_at` | 9.25 (8.59 to 9.27) | 12.5 (11.3 to 14.7) | 16 | 5.12 (5.03 to 5.16) | 1.92 |
| SQLite | the end of a task at a full limit | 15 (14.8 to 15.2) | 16.7 (15.8 to 17.2) | 24.8 | 5.12 (5.03 to 5.16) | 1.92 |


## Tasks without work per second

| database | version | workers | concurrency | table | tasks/s | s until all work | commit ms | max load |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| PostgreSQL | this one | 1 | 10 | empty | 1,169 (1,102 to 1,185) | 0.0409 (0.0384 to 0.0513) | 1.5 (1.49 to 1.52) | 3.4 |
| PostgreSQL | 0.6.1 | 1 | 10 | empty | 985 (958 to 1,025) | 0.0258 (0.0183 to 0.0352) | 1.52 (1.32 to 1.78) | 3.44 |
| PostgreSQL | this one | 1 | 64 | empty | 4,614 (4,362 to 5,016) | 0.0392 (0.0331 to 0.0449) | 1.25 (1.23 to 1.62) | 4.03 |
| PostgreSQL | 0.6.1 | 1 | 64 | empty | 5,006 (4,503 to 5,814) | 0.0246 (0.024 to 0.0303) | 1.44 (1.28 to 1.75) | 4.3 |
| PostgreSQL | this one | 1 | 64 | 1,000,000 finished, 100,000 waiting | 4,595 (4,275 to 5,441) | 0.0383 (0.0369 to 0.0451) | 1.37 (1.29 to 1.78) | 5.14 |
| PostgreSQL | this one | 4 | 10 | empty | 3,938 (3,629 to 4,028) | 0.0387 (0.0346 to 0.0408) | 1.37 (1.33 to 1.7) | 5.72 |
| PostgreSQL | 0.6.1 | 4 | 10 | empty | 3,399 (3,265 to 3,416) | 0.0332 (0.0299 to 0.0353) | 1.53 (1.35 to 1.69) | 5.52 |
| PostgreSQL | this one | 4 | 64 | empty | 18,492 (18,115 to 19,361) | 0.0373 (0.0328 to 0.0383) | 1.33 (1.25 to 1.53) | 6.21 |
| PostgreSQL | 0.6.1 | 4 | 64 | empty | 16,396 (16,089 to 16,422) | 0.0337 (0.0285 to 0.0363) | 1.49 (1.27 to 1.5) | 6.4 |
| PostgreSQL | this one | 4 | 64 | 1,000,000 finished, 100,000 waiting | 18,666 (17,681 to 19,260) | 0.0377 (0.034 to 0.0379) | 1.3 (1.26 to 1.33) | 7.72 |
| PostgreSQL | this one | 16 | 10 | empty | 12,182 (11,798 to 12,538) | 0.0585 (0.0516 to 0.0626) | 1.46 (1.4 to 1.62) | 7.26 |
| PostgreSQL | 0.6.1 | 16 | 10 | empty | 12,676 (12,653 to 12,717) | 0.0643 (0.0628 to 0.0687) | 1.35 (1.3 to 1.65) | 5.67 |
| PostgreSQL | this one | 16 | 64 | empty | 46,501 (46,090 to 46,560) | 0.0643 (0.0452 to 0.0644) | 1.3 (1.27 to 1.53) | 6.01 |
| PostgreSQL | 0.6.1 | 16 | 64 | empty | 46,429 (46,133 to 46,696) | 0.0657 (0.065 to 0.0801) | 1.52 (1.29 to 1.7) | 5.71 |
| PostgreSQL | this one | 16 | 64 | 1,000,000 finished, 100,000 waiting | 41,753 (41,646 to 41,946) | 0.0544 (0.049 to 0.0547) | 1.54 (1.5 to 1.73) | 5.6 |
| SQLite | this one | 1 | 10 | empty | 584 (579 to 590) | 0.0194 (0.0194 to 0.0199) | 5.54 (4.77 to 5.88) | 3.65 |
| SQLite | this one | 1 | 64 | empty | 2,189 (2,073 to 2,309) | 0.0179 (0.0143 to 0.0188) | 4.94 (4.93 to 5.64) | 4.59 |
| SQLite | this one | 4 | 10 | empty | 453 (425 to 495) | 0.0287 (0.0209 to 0.0295) | 5.52 (5.07 to 5.77) | 5.65 |
| SQLite | this one | 4 | 64 | empty | 2,149 (2,096 to 2,171) | 0.0483 (0.0403 to 0.0488) | 5.07 (4.83 to 5.56) | 6.7 |
| SQLite | this one | 16 | 10 | empty | 445 (426 to 479) | 0.252 (0.152 to 0.329) | 5.23 (4.88 to 5.51) | 5.38 |
| SQLite | this one | 16 | 64 | empty | 2,111 (2,078 to 2,355) | 0.38 (0.308 to 0.458) | 4.97 (4.8 to 5.66) | 5.71 |


## Enqueues per second, from one process

| database |  | tasks/s | commit ms | max load |
| --- | --- | --- | --- | --- |
| PostgreSQL | one after another | 429 (422 to 434) | 1.45 (1.29 to 1.55) | 5.85 |
| PostgreSQL | 64 at the same time | 1,096 (1,069 to 1,163) | 1.45 (1.29 to 1.55) | 5.85 |
| PostgreSQL | `enqueue_many` with 1,000 | 50,841 (48,286 to 50,964) | 1.45 (1.29 to 1.55) | 5.85 |
| SQLite | one after another | 143 (142 to 145) | 5.12 (5.06 to 5.4) | 5.11 |
| SQLite | 64 at the same time | 4,829 (4,723 to 5,486) | 5.12 (5.06 to 5.4) | 5.11 |
| SQLite | `enqueue_many` with 1,000 | 47,485 (46,980 to 48,334) | 5.12 (5.06 to 5.4) | 5.11 |


## Cost of a limit that is never full: 4 workers, concurrency 64

| database | with | tasks/s | s until all work | commit ms | max load |
| --- | --- | --- | --- | --- | --- |
| PostgreSQL | nothing | 19,090 (18,356 to 19,128) | 0.0405 (0.033 to 0.0415) | 1.32 (1.28 to 2.9) | 3.81 |
| PostgreSQL | running | 8,686 (8,520 to 9,543) | 0.041 (0.0353 to 0.0415) | 1.37 (1.24 to 1.58) | 3.71 |
| PostgreSQL | running_per_key | 6,234 (5,802 to 6,659) | 0.0388 (0.0377 to 0.0412) | 1.77 (1.32 to 1.82) | 3.44 |
| PostgreSQL | rate | 8,665 (8,209 to 8,667) | 0.0403 (0.0364 to 0.0421) | 1.32 (1.28 to 1.34) | 3.54 |
| SQLite | nothing | 2,162 (1,968 to 2,362) | 0.0215 (0.021 to 0.0925) | 5.24 (5.1 to 6.41) | 3.77 |
| SQLite | running | 2,024 (1,970 to 2,048) | 0.133 (0.0418 to 0.151) | 4.83 (4.81 to 4.86) | 3.65 |
| SQLite | running_per_key | 1,804 (1,791 to 1,823) | 0.0874 (0.0287 to 0.0924) | 4.96 (4.94 to 5.06) | 3.31 |
| SQLite | rate | 1,974 (1,955 to 2,079) | 0.0325 (0.0203 to 0.0396) | 4.98 (4.86 to 5.73) | 3.76 |


## Tasks of 50 workflow runs per second: 4 workers, concurrency 64

| database | with | tasks/s | s until all work | commit ms | max load |
| --- | --- | --- | --- | --- | --- |
| PostgreSQL | nothing | 19,034 (18,566 to 19,723) | 0.0366 (0.035 to 0.0393) | 1.46 (1.24 to 1.6) | 5.95 |
| PostgreSQL | on_events | 13,997 (13,965 to 14,101) | 0.0462 (0.0442 to 0.0553) | 1.35 (1.29 to 1.39) | 5.7 |
| PostgreSQL | decide_start | 5,049 (5,037 to 5,094) | 0.0457 (0.0453 to 0.0488) | 1.3 (1.23 to 1.42) | 5.99 |
| SQLite | nothing | 2,147 (2,011 to 2,149) | 0.0322 (0.0276 to 0.0387) | 4.97 (4.87 to 5.58) | 6.12 |
| SQLite | on_events | 1,298 (1,295 to 1,375) | 0.025 (0.0217 to 0.0592) | 4.93 (4.86 to 5.8) | 5.9 |
| SQLite | decide_start | 1,079 (1,014 to 1,113) | 0.0285 (0.0281 to 0.0433) | 4.77 (4.75 to 4.91) | 6.55 |


## Events per second, with one consumer

| database |  | events/s | commit ms | max load |
| --- | --- | --- | --- | --- |
| PostgreSQL | `batch_size=256` | 51,942 (44,006 to 56,737) | 1.35 (1.31 to 1.35) | 6.83 |
| PostgreSQL | `batch_size=1` | 343 (335 to 349) | 1.35 (1.31 to 1.35) | 6.83 |
| SQLite | `batch_size=256` | 14,399 (14,300 to 14,589) | 5.24 (4.89 to 5.39) | 6.68 |
| SQLite | `batch_size=1` | 71.9 (66 to 72.1) | 5.24 (4.89 to 5.39) | 6.68 |


## Cost of idle workers

| database | version | workers | CPU of one worker, % of a core | statements/s of all | CPU of the server, % of a core | commit ms | max load |
| --- | --- | --- | --- | --- | --- | --- | --- |
| PostgreSQL | this one | 16 | 0.463 (0.451 to 0.479) | 43.6 (43.5 to 43.7) | 3.39 (3.24 to 3.75) | 1.39 (1.26 to 1.42) | 5.62 |
| PostgreSQL | 0.6.1 | 16 | 0.346 (0.338 to 0.359) | 20.2 (19.9 to 20.8) | 5.29 (5.21 to 5.6) | 1.53 (1.38 to 1.66) | 4.89 |
| PostgreSQL | this one | 1 | 0.51 (0.422 to 0.574) | 5.59 (5.02 to 5.63) | 0.689 (0.605 to 0.824) | 1.53 (1.27 to 1.79) | 5.53 |
| PostgreSQL | 0.6.1 | 1 | 0.405 (0.371 to 0.411) | 3.74 (3.74 to 3.85) | 0.682 (0.668 to 0.799) | 1.53 (1.31 to 1.92) | 5.11 |
| SQLite | this one | 16 | 0.969 (0.968 to 1.01) |  |  | 5.11 (5.01 to 7.33) | 6.18 |
| SQLite | this one | 1 | 1.05 (1.05 to 1.06) |  |  | 5.02 (4.81 to 5.32) | 4.41 |

