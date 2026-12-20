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
