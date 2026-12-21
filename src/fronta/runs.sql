-- Workflow runs. Who changes a run holds the lock of its row until the end of the transaction. Workflow
-- code runs in this transaction, on a connection of the pool for application code. So the functions that
-- look for rows bring their own planner setting: a plan that was made while the tables were empty would
-- read all of them.

-- Locks the next run after `p_after` with news for this workflow, in a cycle over the run ids. It skips
-- runs that somebody else works on, and those whose last delivery failed a short time ago.
CREATE OR REPLACE FUNCTION fronta.next_run(p_workflow text, p_after bigint) RETURNS SETOF fronta.runs
LANGUAGE plpgsql VOLATILE SET enable_seqscan = off AS $fronta$
DECLARE
    v_id bigint := p_after;
    v_to bigint := 9223372036854775807;
BEGIN
    FOR half IN 1..2 LOOP
        -- One index step for each run with news, however many runs have none.
        FOR step IN 1..100 LOOP
            SELECT e.run_id INTO v_id FROM fronta.run_events e
                WHERE e.workflow = p_workflow AND e.run_id > v_id ORDER BY e.run_id LIMIT 1;
            EXIT WHEN v_id IS NULL OR v_id > v_to;
            RETURN QUERY SELECT r.* FROM fronta.runs r
                WHERE r.id = v_id AND (r.not_before IS NULL OR r.not_before <= now()) FOR UPDATE SKIP LOCKED;
            IF FOUND THEN
                RETURN;
            END IF;
        END LOOP;
        -- Many of them have to wait, for example with a class that always fails: one pass over the runs.
        IF v_id < v_to THEN
            RETURN QUERY SELECT r.* FROM fronta.runs r
                WHERE r.workflow = p_workflow AND r.id > v_id AND r.id <= v_to
                    AND (r.not_before IS NULL OR r.not_before <= now())
                    AND EXISTS (SELECT 1 FROM fronta.run_events e WHERE e.workflow = r.workflow AND e.run_id = r.id)
                ORDER BY r.id LIMIT 1 FOR UPDATE OF r SKIP LOCKED;
            IF FOUND THEN
                RETURN;
            END IF;
        END IF;
        v_id := 0;
        v_to := p_after;
    END LOOP;
END;
$fronta$;

-- The first undelivered events of a locked run, at most `p_bytes` of JSON, but always one. Without a
-- type: the task runs again or is gone, so this event is no news any more.
CREATE OR REPLACE FUNCTION fronta.undelivered(p_workflow text, p_run bigint, p_limit integer, p_bytes bigint)
RETURNS TABLE (seq bigint, id bigint, type text, state text, reason text, attempt integer,
    finished_at timestamptz, input text, result text, error text)
LANGUAGE plpgsql STABLE SET enable_seqscan = off AS $fronta$
DECLARE
    v record;
    v_bytes bigint := 0;
    v_first boolean := true;
BEGIN
    FOR v IN
        SELECT e.seq, e.task_id, t.type, t.state, t.reason, t.attempt, t.finished_at, t.input, t.result,
            CASE WHEN t.state <> 'succeeded' THEN t.error END AS error
        FROM fronta.run_events e LEFT JOIN LATERAL (
            SELECT * FROM fronta.tasks t WHERE t.id = e.task_id OFFSET 0
        ) t ON true
        WHERE e.workflow = p_workflow AND e.run_id = p_run ORDER BY e.seq LIMIT p_limit
    LOOP
        -- Only here the values are read in full, so a run with large results does not read all of them.
        seq := v.seq; id := v.task_id; type := v.type; state := v.state; reason := v.reason;
        attempt := v.attempt; finished_at := v.finished_at; input := v.input::text; result := v.result::text; error := v.error::text;
        v_bytes := v_bytes + octet_length(input) + coalesce(octet_length(result), 0) + coalesce(octet_length(error), 0);
        EXIT WHEN v_bytes > p_bytes AND NOT v_first;
        v_first := false;
        RETURN NEXT;
    END LOOP;
END;
$fronta$;

-- Ends the work on a run. `p_state`: NULL if it did not change. `p_seqs`: the delivered events.
CREATE OR REPLACE FUNCTION fronta.save_run(p_workflow text, p_run bigint, p_state jsonb, p_seqs bigint[])
RETURNS void LANGUAGE plpgsql VOLATILE SET enable_seqscan = off AS $fronta$
BEGIN
    IF cardinality(p_seqs) > 0 THEN
        DELETE FROM fronta.run_events e WHERE e.workflow = p_workflow AND e.run_id = p_run AND e.seq = ANY(p_seqs);
        UPDATE fronta.runs r SET state = coalesce(p_state, r.state), updated_at = clock_timestamp(),
            failures = 0, error = NULL, not_before = NULL WHERE r.id = p_run;
    ELSE
        UPDATE fronta.runs r SET state = p_state WHERE r.id = p_run;
    END IF;
END;
$fronta$;

-- Records that the delivery of these events failed, and returns the seconds until the next try. After the
-- rollback, somebody else may work on the run or have delivered them already: then it records nothing.
CREATE OR REPLACE FUNCTION fronta.fail_run(p_run bigint, p_failures integer, p_seqs bigint[], p_error jsonb)
RETURNS double precision LANGUAGE plpgsql VOLATILE SET enable_seqscan = off AS $fronta$
DECLARE
    v_workflow text;
    v_pause double precision := least(60, 0.5 * power(2, least(p_failures, 10)));
BEGIN
    SELECT r.workflow INTO v_workflow FROM fronta.runs r
        WHERE r.id = p_run AND r.failures = p_failures FOR UPDATE SKIP LOCKED;
    IF NOT FOUND OR (cardinality(p_seqs) > 0 AND NOT EXISTS (SELECT 1 FROM fronta.run_events e
            WHERE e.workflow = v_workflow AND e.run_id = p_run AND e.seq = ANY(p_seqs))) THEN
        RETURN 0;
    END IF;
    UPDATE fronta.runs r SET failures = r.failures + 1, error = p_error, updated_at = now(),
        not_before = now() + make_interval(secs => v_pause) WHERE r.id = p_run;
    RETURN v_pause;
END;
$fronta$;

-- The open tasks of a run: one range of `tasks_run_idx` for each state. With `state IN (...)` the planner takes the
-- index of another column and reads all open tasks of the database, if there were few at the last ANALYZE. Only
-- `tasks_run_idx` has a range of these three columns. `run_id = p_run` must not be added: PostgreSQL then uses it as
-- the only bound and reads all tasks of the run.
CREATE OR REPLACE FUNCTION fronta.open_tasks(p_run bigint) RETURNS SETOF bigint LANGUAGE sql STABLE AS $fronta$
    SELECT t.id FROM unnest(ARRAY['queued', 'running']) s(state) CROSS JOIN LATERAL (
        SELECT t.id FROM fronta.tasks t WHERE t.run_id IS NOT NULL AND (t.run_id, t.state, t.id) > (p_run, s.state, 0)
            AND (t.run_id, t.state, t.id) <= (p_run, s.state, 9223372036854775807)
        ORDER BY t.run_id, t.state, t.id) t
$fronta$;

-- False if the run was cancelled. Who completes a task asks this after the lock of the task: the cancel can have
-- committed while it waited. VOLATILE, so each call sees what is committed now, also inside a statement that began
-- earlier; plpgsql, so that it is not inlined into such a statement.
CREATE OR REPLACE FUNCTION fronta.run_open(p_run bigint) RETURNS boolean
LANGUAGE plpgsql VOLATILE AS $fronta$
BEGIN
    RETURN NOT EXISTS (SELECT 1 FROM fronta.runs r WHERE r.id = p_run AND r.cancelled_at IS NOT NULL);
END;
$fronta$;

-- Records the cancel of a task of a run for the commit, see apply_cancels(). Without a lock: while the code of the
-- application runs, its transaction must hold no row that a worker writes. Returns true for an open task, false
-- for an ended one, and NULL if the run has no such task.
CREATE OR REPLACE FUNCTION fronta.record_cancel(p_run bigint, p_task bigint) RETURNS boolean
LANGUAGE plpgsql VOLATILE SET enable_seqscan = off AS $fronta$
DECLARE
    v_open boolean;
BEGIN
    SELECT t.finished_at IS NULL INTO v_open FROM fronta.tasks t WHERE t.id = p_task AND t.run_id = p_run;
    IF v_open THEN
        INSERT INTO fronta.pending_cancels (task_id) VALUES (p_task) ON CONFLICT DO NOTHING;
    END IF;
    RETURN v_open;
END;
$fronta$;

-- Closes a locked run for good: no events and no new tasks. Its open tasks are cancelled at the commit. now() would
-- be the begin of the transaction of the application, and the purge could delete the run at once. The events go
-- last: this statement sees those of the tasks that ended before the one above, and apply_cancels() deletes those
-- of the others.
CREATE OR REPLACE FUNCTION fronta.close_run(p_workflow text, p_run bigint) RETURNS void
LANGUAGE sql VOLATILE SET enable_seqscan = off AS $fronta$
    UPDATE fronta.runs r SET cancelled_at = clock_timestamp(), error = NULL, failures = 0 WHERE r.id = p_run;
    INSERT INTO fronta.pending_cancels (task_id) SELECT fronta.open_tasks(p_run) ON CONFLICT DO NOTHING;
    DELETE FROM fronta.run_events e WHERE e.workflow = p_workflow AND e.run_id = p_run;
$fronta$;

-- Applies the cancels of a transaction as its last statement before the commit: the recorded ones, or `p_ids`. It
-- locks them, and the tasks that `decide_start` was asked about, in the order of the ids like completions, and reads
-- them again after the wait. Only the open ones: a task that has ended stays, also if a transaction retries it now,
-- and this one does not wait for it. A queued task ends: its key is free, its run gets the event, and the next parked task of
-- its limit key comes back with the check of the limit. A running one gets a request; an ended one stays. So a cancel
-- wins over the answers that follow it. Deferred constraints of the application are checked first, and a client that
-- stops after this statement keeps the rows for at most `p_hold_ms`. Returns the tasks that it changed, with their
-- limit if tasks came back under it, and the questions whose attempt is not valid any more (`stale`).
CREATE OR REPLACE FUNCTION fronta.apply_cancels(p_ids bigint[], p_asked bigint[], p_tokens uuid[], p_hold_ms integer)
RETURNS TABLE (id bigint, type text, state text, limit_name text, workflow text, run_id bigint, stale boolean)
LANGUAGE plpgsql VOLATILE SET enable_seqscan = off AS $fronta$
DECLARE
    v_xid xid8 := pg_current_xact_id_if_assigned();  -- NULL: this transaction has recorded nothing
    v_ids bigint[] := coalesce(p_ids, ARRAY(SELECT c.task_id FROM fronta.pending_cancels c WHERE c.xid = v_xid));
    v_open bigint[];
    v_changed bigint[];
    v_types text[];
    v_states text[];
    v_workflows text[];
    v_runs bigint[];
    v_keys text[];
    v_woken text[];
BEGIN
    IF cardinality(v_ids) = 0 AND cardinality(p_asked) = 0 THEN
        RETURN;
    END IF;
    SET CONSTRAINTS ALL IMMEDIATE;
    PERFORM set_config('idle_in_transaction_session_timeout', p_hold_ms::text, true);
    v_open := ARRAY(SELECT t.id FROM fronta.tasks t WHERE t.id = ANY(v_ids || p_asked)
        AND t.state IN ('queued', 'running') ORDER BY t.id FOR UPDATE OF t);
    RETURN QUERY SELECT q.id, NULL::text, NULL::text, NULL::text, NULL::text, NULL::bigint, true
        FROM unnest(p_asked, p_tokens) q(id, token)
        WHERE NOT EXISTS (SELECT 1 FROM fronta.tasks t WHERE t.id = q.id AND t.token = q.token);
    WITH applied AS (
        UPDATE fronta.tasks t SET cancel_requested_at = coalesce(t.cancel_requested_at, clock_timestamp()),
            state = CASE WHEN t.state = 'queued' THEN 'cancelled' ELSE t.state END,
            reason = CASE WHEN t.state = 'queued' THEN 'cancelled' ELSE t.reason END,
            finished_at = CASE WHEN t.state = 'queued' THEN clock_timestamp() ELSE t.finished_at END
        WHERE t.id = ANY(v_ids) AND t.id = ANY(v_open) AND t.state IN ('queued', 'running')
        RETURNING t.id, t.type, t.state, t.attempt, t.reason, t.run_id, t.workflow, t.limit_key
    ), published AS ({published} WHERE a.state = 'cancelled'), told AS ({told})
    SELECT array_agg(a.id), array_agg(a.type), array_agg(a.state), array_agg(a.workflow), array_agg(a.run_id),
        array_agg(a.limit_key)
    INTO v_changed, v_types, v_states, v_workflows, v_runs, v_keys FROM applied a;
    SELECT coalesce(array_agg(u.limit_name), '{}') INTO v_woken
    FROM fronta.unpark(ARRAY(SELECT x.type FROM unnest(v_types, v_states) x(type, state) WHERE x.state = 'cancelled'),
        ARRAY(SELECT x.key FROM unnest(v_keys, v_states) x(key, state) WHERE x.state = 'cancelled'), true) u;
    RETURN QUERY SELECT x.id, x.type, x.state, CASE WHEN ty.limit_name = ANY(v_woken) THEN ty.limit_name END,
        CASE WHEN x.state = 'cancelled' THEN x.workflow END, x.run_id, false
    FROM unnest(v_changed, v_types, v_states, v_workflows, v_runs) x(id, type, state, workflow, run_id)
        LEFT JOIN fronta.task_types ty ON ty.name = x.type;
    -- A statement of its own: it sees the events that completions committed while this one waited for their tasks.
    DELETE FROM fronta.run_events e USING fronta.runs r
    WHERE r.id = ANY(ARRAY(SELECT t.run_id FROM fronta.tasks t WHERE t.id = ANY(v_ids)))
        AND r.cancelled_at IS NOT NULL AND e.workflow = r.workflow AND e.run_id = r.id;
    DELETE FROM fronta.pending_cancels c WHERE c.xid = v_xid;
END;
$fronta$;

-- Queues a failed or cancelled task of a run for one more start, and its undelivered event is no news any
-- more; without any other news, the last error of the run is solved. `p_finished` is the end that the caller
-- knows; NULL: any. Returns `queued` and the type, or what is in the way: `missing`, `duplicate` (of its key),
-- or the state of the task.
CREATE OR REPLACE FUNCTION fronta.retry(p_workflow text, p_run bigint, p_task bigint, p_finished timestamptz,
    p_delay double precision) RETURNS TABLE (outcome text, task_type text)
LANGUAGE plpgsql VOLATILE SET enable_seqscan = off AS $fronta$
DECLARE
    v_finished timestamptz;
    v_key text;
BEGIN
    -- Without a lock: on a running task, it would hold up the renewals of its lease and completions. Only a
    -- retry starts a finished task again, and the caller has the lock of the run.
    SELECT t.state, t.type, t.finished_at, t.key INTO outcome, task_type, v_finished, v_key FROM fronta.tasks t
        WHERE t.id = p_task AND t.run_id = p_run;
    IF NOT FOUND THEN
        outcome := 'missing';
    ELSIF v_finished IS NULL OR v_finished <> p_finished THEN
        outcome := 'running';  -- or it ran again since then
    ELSIF outcome <> 'succeeded' THEN
        IF v_key IS NOT NULL AND EXISTS (SELECT 1 FROM fronta.tasks t
                WHERE t.type = task_type AND t.key = v_key AND t.state IN ('queued', 'running')) THEN
            outcome := 'duplicate';
        ELSE
            WITH applied AS (
                UPDATE fronta.tasks t SET state = 'queued', parked = false, reason = NULL,
                    run_at = clock_timestamp() + make_interval(secs => p_delay), max_attempts = t.attempt + 1,
                    cancel_requested_at = NULL, finished_at = NULL
                WHERE t.id = p_task RETURNING t.id, t.type, t.state, t.attempt, t.reason
            ), published AS ({published})
            SELECT applied.state INTO outcome FROM applied;
            outcome := coalesce(outcome, 'missing');  -- purged in this moment
            DELETE FROM fronta.run_events e WHERE e.task_id = p_task;
            -- An earlier cancel in this transaction was for the attempt before.
            DELETE FROM fronta.pending_cancels c WHERE c.xid = pg_current_xact_id() AND c.task_id = p_task;
            UPDATE fronta.runs r SET failures = 0, error = NULL, not_before = NULL
                WHERE r.id = p_run AND r.failures > 0 AND NOT EXISTS (SELECT 1 FROM fronta.run_events e
                    WHERE e.workflow = p_workflow AND e.run_id = p_run);
        END IF;
    END IF;
    RETURN NEXT;
END;
$fronta$;

-- Deletes runs that were closed `p_closed` seconds ago, and open ones without tasks and news that nobody
-- has opened for `p_idle` seconds.
CREATE OR REPLACE FUNCTION fronta.purge_runs(p_closed double precision, p_idle double precision, p_batch integer)
RETURNS bigint LANGUAGE sql VOLATILE SET enable_seqscan = off AS $fronta$
    WITH old AS MATERIALIZED (
        SELECT r.id, r.workflow FROM fronta.runs r
        WHERE r.id = ANY(ARRAY(
                SELECT c.id FROM fronta.runs c WHERE c.cancelled_at < now() - make_interval(secs => p_closed)
                ORDER BY c.cancelled_at LIMIT p_batch))
            OR r.id = ANY(ARRAY(
                SELECT i.id FROM fronta.runs i
                WHERE i.cancelled_at IS NULL AND i.updated_at < now() - make_interval(secs => p_idle)
                    -- The id ends the search: a younger run cannot be idle for long enough.
                    AND i.id < coalesce((SELECT y.id FROM fronta.runs y
                        WHERE y.created_at >= now() - make_interval(secs => p_idle) ORDER BY y.id LIMIT 1), 9223372036854775807)
                    -- Both checks are here too, so that runs that stay do not fill the batch each time.
                    AND NOT EXISTS (SELECT 1 FROM fronta.run_events e WHERE e.workflow = i.workflow AND e.run_id = i.id)
                    AND NOT EXISTS (SELECT 1 FROM fronta.open_tasks(i.id))
                ORDER BY i.id LIMIT p_batch))
        FOR UPDATE SKIP LOCKED
    ), gone AS (
        DELETE FROM fronta.runs r USING old
        -- Who opens a run locks it and writes `updated_at`, so a run that got a task meanwhile stays.
        WHERE r.id = old.id AND CASE WHEN r.cancelled_at IS NULL
                THEN r.updated_at < now() - make_interval(secs => p_idle)
                ELSE r.cancelled_at < now() - make_interval(secs => p_closed) END
            AND NOT EXISTS (SELECT 1 FROM fronta.open_tasks(r.id))
        RETURNING r.id, r.workflow
    ), news AS (
        DELETE FROM fronta.run_events e USING gone WHERE e.workflow = gone.workflow AND e.run_id = gone.id
    )
    SELECT count(*) FROM gone
$fronta$;

-- The news, the errors, and the due tasks that wait for decide_start, of each workflow that has any. With
-- `p_types`, only the tasks of these types that nothing else holds up: no pause, no limit, and none of
-- their workflow runs now; and then also the tasks that are parked behind them in their keys, because
-- `Worker._other_tasks` subtracts these numbers from all due tasks.
CREATE OR REPLACE FUNCTION fronta.workflow_backlog(p_types text[]) RETURNS TABLE (workflow text, events bigint,
    oldest_event_age_s double precision, failing_runs bigint, last_error jsonb, queued_due bigint,
    oldest_due_age_s double precision)
LANGUAGE sql STABLE SET enable_seqscan = off AS $fronta$
    WITH news AS (
        SELECT e.workflow, count(*) AS events, min(e.seq) AS first FROM fronta.run_events e GROUP BY e.workflow
    ), failing AS (
        SELECT r.workflow, count(*) AS runs FROM fronta.runs r WHERE r.failures > 0 GROUP BY r.workflow
    ), due AS (
        SELECT g.gate AS workflow, sum(d.n + p.n)::bigint AS n, min(d.first) AS first
        FROM fronta.task_types ty CROSS JOIN LATERAL (
            WITH RECURSIVE gates(gate) AS (  -- one index step for each
                SELECT ''
                UNION ALL
                SELECT (SELECT q.gate FROM fronta.tasks q WHERE q.type = ty.name AND q.state = 'queued'
                    AND NOT q.parked AND q.gate > g.gate ORDER BY q.gate LIMIT 1)
                FROM gates g WHERE g.gate IS NOT NULL)
            SELECT gate FROM gates WHERE gate <> '') g
        CROSS JOIN LATERAL (
            SELECT count(*) AS n, min(q.run_at) AS first FROM fronta.tasks q WHERE q.type = ty.name
                AND q.gate = g.gate AND q.state = 'queued' AND NOT q.parked AND q.run_at <= now()) d
        CROSS JOIN LATERAL (
            SELECT count(*) AS n FROM fronta.tasks q WHERE p_types IS NOT NULL AND q.type = ty.name
                AND q.gate = g.gate AND q.state = 'queued' AND q.parked AND q.run_at <= now()) p
        WHERE d.n > 0 AND (p_types IS NULL OR (ty.name = ANY(p_types) AND fronta.blocked(ty) IS NULL
            AND NOT EXISTS (SELECT 1 FROM fronta.tasks r
                WHERE r.type = ty.name AND r.state = 'running' AND r.gate = g.gate)))
        GROUP BY g.gate
    )
    SELECT workflow, coalesce(n.events, 0), (
            SELECT extract(epoch FROM clock_timestamp() - coalesce(t.finished_at, t.run_at))
            FROM fronta.run_events e JOIN fronta.tasks t ON t.id = e.task_id
            WHERE e.workflow = n.workflow AND e.seq = n.first),
        coalesce(f.runs, 0), (
            SELECT r.error || jsonb_build_object('run', r.key, 'run_id', r.id, 'failures', r.failures) FROM fronta.runs r
            WHERE r.workflow = f.workflow AND r.failures > 0 ORDER BY r.updated_at DESC LIMIT 1),
        coalesce(d.n, 0), extract(epoch FROM now() - d.first)
    FROM news n FULL JOIN failing f USING (workflow) FULL JOIN due d USING (workflow)
$fronta$;
