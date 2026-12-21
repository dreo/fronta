-- Ends attempts: the table of stops in REFERENCE.md ("Lifecycle") is the CASE of `locked`.
-- Each row is fenced on its own, so a stale token cannot prevent other outcomes. Only a running task
-- has a token; a condition on the state would make the planner read the index of running tasks with
-- all its dead entries. `locked` waits for rows in the order of the ids, like every statement that locks tasks
-- and waits: only short statements of Fronta hold them.
WITH outcomes AS ({outcomes}), locked AS (
    SELECT t.id, c.token, c.kind, c.reason, c.data, c.run_at, t.started_at IS NULL AS undecided,
        CASE WHEN c.kind IN ('release', 'stop', 'postpone') THEN coalesce(t.claimed_at, t.started_at) END AS unstarted, CASE
        WHEN c.kind = 'succeed' THEN 'succeeded'
        WHEN c.reason IN ('non_retryable', 'invalid_input', 'invalid_result') THEN 'failed'
        WHEN t.cancel_requested_at IS NOT NULL OR c.kind = 'stop' THEN 'cancelled'
        WHEN c.kind IN ('release', 'postpone') OR t.attempt < t.max_attempts THEN 'queued'
        ELSE 'failed' END AS state
    FROM fronta.tasks t JOIN outcomes c ON t.id = c.id
    WHERE t.token = c.token
    ORDER BY t.id FOR UPDATE OF t
), applied AS (
UPDATE fronta.tasks t SET
    state = c.state,
    reason = CASE WHEN c.state = 'cancelled' THEN
            CASE WHEN t.cancel_requested_at IS NULL THEN 'stopped' ELSE 'cancelled' END
        WHEN c.kind IN ('release', 'postpone') THEN t.reason ELSE c.reason END,
    result = CASE WHEN c.kind = 'succeed' THEN c.data::jsonb ELSE t.result END,
    error = CASE WHEN c.kind <> 'succeed' AND c.data IS NOT NULL THEN c.data::jsonb ELSE t.error END,
    -- A released task never started: it gets its attempt and its place in the queue back.
    attempt = CASE WHEN c.kind = 'release' AND NOT c.undecided THEN t.attempt - 1 ELSE t.attempt END,
    started_at = CASE WHEN c.kind = 'release' THEN NULL ELSE t.started_at END,
    run_at = CASE WHEN c.state <> 'queued' OR c.kind = 'release' THEN t.run_at
        WHEN c.run_at > clock_timestamp() THEN c.run_at
        -- A time that has passed comes from a clock that is behind: it must not ask again at once for ever.
        WHEN c.kind = 'postpone' THEN clock_timestamp() + CASE WHEN c.run_at IS NULL THEN interval '10 seconds'
            ELSE interval '1 second' END
        WHEN c.reason IN ('shutdown', 'worker_lost') THEN now()
        ELSE clock_timestamp() + make_interval(secs => {backoff}) END,
    -- The answer of decide_start commits in the transaction of this code, which can be old.
    finished_at = CASE WHEN c.state <> 'queued' THEN clock_timestamp() END,
    token = NULL, lease_until = NULL
FROM locked c WHERE t.id = c.id AND t.token = c.token
RETURNING t.id, t.type, t.limit_key, t.state, t.attempt, t.reason, t.workflow, t.run_id, c.unstarted, c.undecided
-- Feeds have not heard of a claim without a start.
), published AS ({published} WHERE NOT (a.undecided AND a.state = 'queued')), told AS ({told}), limited AS MATERIALIZED (
    SELECT a.id, a.type, a.limit_key, a.unstarted, ty.limit_name
    FROM applied a JOIN fronta.task_types ty ON ty.name = a.type WHERE ty.limit_name IS NOT NULL
), woken AS MATERIALIZED (
    SELECT w.woken, w.held FROM (
        SELECT array_agg(type) AS types, array_agg(limit_key) AS keys, array_agg(unstarted) AS unstarted
        FROM limited HAVING count(*) > 0
    ) x CROSS JOIN LATERAL fronta.after_stop(x.types, x.keys, x.unstarted) w
)
-- With the limit of the task, if waiting tasks can start under it now, the workflow that has news, and the key of
-- the task, if another transaction held its next task.
SELECT a.id, a.type, a.state, CASE WHEN ty.limit_name = ANY(w.woken) THEN ty.limit_name END,
    CASE WHEN a.state <> 'queued' THEN a.workflow END, CASE WHEN a.limit_key = ANY(w.held) THEN a.limit_key END
FROM applied a LEFT JOIN fronta.task_types ty ON ty.name = a.type LEFT JOIN woken w ON true
