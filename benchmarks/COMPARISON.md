# Fronta and similar libraries, side by side

The authors of Fronta made this comparison. So check it: the [script](compare.py) is short, and each library has one class
in it. It compares three libraries that do the same kind of work: async tasks of Python in a PostgreSQL database, and
workers that the database wakes. DBOS is not here, because it also saves the steps of a function. Celery is not here,
because its tasks are in a broker.

```bash
uv build --wheel --out-dir .scratch/new
for name in fronta pgqueuer procrastinate; do uv venv .scratch/$name; done
uv pip install --python .scratch/fronta .scratch/new/*.whl
uv pip install --python .scratch/pgqueuer 'pgqueuer[asyncpg]' click
uv pip install --python .scratch/procrastinate procrastinate 'psycopg[binary]' click
.scratch/fronta/bin/python benchmarks/compare.py postgresql://postgres:password@localhost/postgres \
  fronta=.scratch/fronta/bin/python pgqueuer=.scratch/pgqueuer/bin/python \
  procrastinate=.scratch/procrastinate/bin/python
```

**Below are only the results of `--part kill`.** They depend on the time limits of the libraries, so other programs on the
computer do not matter. The two parts about speed need a quiet computer, and we did not have one for all three
libraries yet. So we publish no numbers of them, and we do not say that Fronta is faster.

- **Settings:** the defaults, but 4 worker processes with 64 tasks at once each. PgQueuer has uvloop, as its own command
  does, and the largest batch that it permits here. Procrastinate has the binary psycopg, as Fronta does, and up to 20
  connections in each process.
- **Each value** is the median of all rounds, with the lowest and the highest in brackets. Each measurement has a new
  database and new processes, and in each round the libraries take turns in a random order.
- **From the enqueue to the start:** 40 tasks, one after another, on an idle system.
- **Tasks per second:** tasks without work, for 5 seconds, from a queue of 150,000. Procrastinate fetches one task with
  each query, the others fetch many. So the difference is large here, and small if your tasks take long.
- **From `kill -9` to the next start:** a worker dies in the middle of a task, and another worker starts the task again.
  Procrastinate does this only if the application [adds a periodic task][stalled] for it, so it has no value here.

[stalled]: https://procrastinate.readthedocs.io/en/stable/howto/production/retry_stalled_jobs.html

<!-- Below: written by compare.py -->

2026-12-22, 5 rounds, Linux-7.0.0-34-generic-x86_64-with-glibc2.43

| | fronta 0.7.0 | pgqueuer 2.4.0 |
| --- | --- | --- |
| from kill -9 to the next start, s | 14.06 (12.68 to 14.88) | 26.41 (25.36 to 29.55) |
