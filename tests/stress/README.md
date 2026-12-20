# Stress programs

Long runs with real worker processes, for a release and after a change of claims, completions or feeds. `pytest`
does not start them. They look for wrong results, not for speed: for this, see
[benchmarks](../../benchmarks/RESULTS.md).

Each run creates its own `fronta_*` database and drops it at the end. Use a PostgreSQL 18 that nothing else uses,
with a role that may create databases:

```bash
docker run -d --name fronta-stress --shm-size=2g -e POSTGRES_USER=fronta -e POSTGRES_PASSWORD=fronta \
  -p 127.0.0.1:55439:5432 postgres:18 -c shared_buffers=2GB -c max_wal_size=4GB -c max_connections=300
export FRONTA_STRESS_DSN=postgresql://fronta:fronta@127.0.0.1:55439/fronta
mkdir -p .scratch
```

| Command, after `uv run python -m` | What it shows |
|---|---|
| `tests.stress --output .scratch/matrix.json` | each case of [matrix.json](matrix.json): all tasks end once, with the right result, and no worker fails; `--cases REGEX` takes some |
| `tests.stress.acceptance renewals --seconds 300 --output .scratch/renewals.json` | leases stay valid under load |
| `tests.stress.acceptance contention --seconds 600 --output .scratch/contention.json` | limits hold while many workers want the same tasks |
| `tests.stress.acceptance hint-crash --output .scratch/hints.json` | tasks start in time if a worker dies after a commit and before its hints |
| `tests.stress.acceptance backfill --output .scratch/backfill.json` | a new feed gets one million old tasks while 3,000 new ones come each second, and the workers go on |
| `tests.stress.endurance --mode loss --seconds 600 --output .scratch/loss.json` | nothing is lost or doubled while worker processes are killed |
| `tests.stress.endurance --mode soak --seconds 10800 --output .scratch/soak.json` | three hours at 3,000 tasks/s: the table stays small, also after a transaction that was open for 30 minutes |

An output file must not exist yet. `--diagnostic` permits shorter runs of `endurance`; they never count as passed.
