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
    v_wrapped boolean := false;
BEGIN
    LOOP
        SELECT e.run_id INTO v_id FROM fronta.run_events e
            WHERE e.workflow = p_workflow AND e.run_id > v_id ORDER BY e.run_id LIMIT 1;
        IF v_id IS NULL AND NOT v_wrapped THEN
            v_wrapped := true;
            v_id := 0;
            CONTINUE;
        END IF;
        EXIT WHEN v_id IS NULL OR (v_wrapped AND v_id > p_after);
        RETURN QUERY SELECT r.* FROM fronta.runs r
            WHERE r.id = v_id AND (r.not_before IS NULL OR r.not_before <= now()) FOR UPDATE SKIP LOCKED;
        EXIT WHEN FOUND;
    END LOOP;
END;
$fronta$;

-- The first undelivered events of a locked run, at most `p_bytes` of JSON, but always one. Without a
-- type: the task runs again or is gone, so this event is no news any more.
CREATE OR REPLACE FUNCTION fronta.undelivered(p_workflow text, p_run bigint, p_limit integer, p_bytes bigint)
RETURNS TABLE (seq bigint, id bigint, type text, state text, reason text, attempt integer,
    input text, result text, error text)
LANGUAGE plpgsql STABLE SET enable_seqscan = off AS $fronta$
DECLARE
    v record;
    v_bytes bigint := 0;
    v_first boolean := true;
BEGIN
    FOR v IN
        SELECT e.*, t.type, t.input, t.result, CASE WHEN e.state <> 'succeeded' THEN t.error END AS error
        FROM fronta.run_events e LEFT JOIN LATERAL (
            SELECT * FROM fronta.tasks t WHERE t.id = e.task_id OFFSET 0
        ) t ON t.state = e.state AND t.attempt = e.attempt
        WHERE e.workflow = p_workflow AND e.run_id = p_run ORDER BY e.seq LIMIT p_limit
    LOOP
        -- Only here the values are read in full, so a run with large results does not read all of them.
        seq := v.seq; id := v.task_id; type := v.type; state := v.state; reason := v.reason;
        attempt := v.attempt; input := v.input::text; result := v.result::text; error := v.error::text;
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
        UPDATE fronta.runs r SET state = coalesce(p_state, r.state), updated_at = now(),
            failures = 0, error = NULL, not_before = NULL WHERE r.id = p_run;
    ELSE
        UPDATE fronta.runs r SET state = p_state WHERE r.id = p_run;
    END IF;
END;
$fronta$;

-- Closes a run and cancels its open tasks. Returns the running ones: they get a cancel request.
CREATE OR REPLACE FUNCTION fronta.cancel_run(p_workflow text, p_run bigint) RETURNS SETOF bigint
LANGUAGE plpgsql VOLATILE SET enable_seqscan = off AS $fronta$
BEGIN
    UPDATE fronta.runs r SET cancelled_at = now(), error = NULL, failures = 0 WHERE r.id = p_run;
    DELETE FROM fronta.run_events e WHERE e.workflow = p_workflow AND e.run_id = p_run;
    RETURN QUERY WITH open AS (
        SELECT t.id FROM fronta.tasks t WHERE t.run_id = p_run AND t.state IN ('queued', 'running')
        ORDER BY t.id FOR UPDATE  -- in the order of completions and renewals
    ), applied AS (
        UPDATE fronta.tasks t SET cancel_requested_at = coalesce(t.cancel_requested_at, now()),
            state = CASE WHEN t.state = 'queued' THEN 'cancelled' ELSE t.state END,
            reason = CASE WHEN t.state = 'queued' THEN 'cancelled' ELSE t.reason END,
            finished_at = CASE WHEN t.state = 'queued' THEN now() END
        FROM open WHERE t.id = open.id RETURNING t.id, t.type, t.state, t.attempt, t.reason
    ), published AS ({published} WHERE a.state = 'cancelled')
    SELECT applied.id FROM applied WHERE applied.state = 'running';
END;
$fronta$;

-- Queues a failed or cancelled task of a run for one more start. `p_attempt` is the attempt that the
-- caller knows; without it, an undelivered event of the task is no news any more. Returns `queued` and
-- the type, or what is in the way: `missing`, `duplicate` (of its key), or the state of the task.
CREATE OR REPLACE FUNCTION fronta.retry(p_workflow text, p_run bigint, p_task bigint, p_attempt integer,
    p_delay double precision) RETURNS TABLE (outcome text, task_type text)
LANGUAGE plpgsql VOLATILE SET enable_seqscan = off AS $fronta$
DECLARE
    v_attempt integer;
    v_key text;
BEGIN
    SELECT t.state, t.type, t.attempt, t.key INTO outcome, task_type, v_attempt, v_key FROM fronta.tasks t
        WHERE t.id = p_task AND t.run_id = p_run FOR UPDATE;
    IF NOT FOUND THEN
        outcome := 'missing';
    ELSIF v_attempt <> p_attempt THEN
        outcome := 'running';  -- or it ran again since then
    ELSIF outcome IN ('failed', 'cancelled') THEN
        IF v_key IS NOT NULL AND EXISTS (SELECT 1 FROM fronta.tasks t
                WHERE t.type = task_type AND t.key = v_key AND t.state IN ('queued', 'running')) THEN
            outcome := 'duplicate';
        ELSE
            WITH applied AS (
                UPDATE fronta.tasks t SET state = 'queued', parked = false, reason = NULL,
                    run_at = now() + make_interval(secs => p_delay), max_attempts = t.attempt + 1,
                    cancel_requested_at = NULL, finished_at = NULL
                WHERE t.id = p_task RETURNING t.id, t.type, t.state, t.attempt, t.reason
            ), published AS ({published})
            SELECT applied.state INTO outcome FROM applied;
            IF p_attempt IS NULL THEN
                DELETE FROM fronta.run_events e
                    WHERE e.workflow = p_workflow AND e.run_id = p_run AND e.task_id = p_task;
            END IF;
            RETURN NEXT;
            RETURN;
        END IF;
    ELSIF outcome = 'queued' THEN
        outcome := 'running';
    END IF;
    RETURN NEXT;
END;
$fronta$;

-- Deletes closed runs, and open ones without tasks and news that nobody has opened for `p_idle` seconds.
CREATE OR REPLACE FUNCTION fronta.purge_runs(p_closed double precision, p_idle double precision, p_batch integer)
RETURNS bigint LANGUAGE sql VOLATILE SET enable_seqscan = off AS $fronta$
    WITH old AS MATERIALIZED (
        SELECT r.id, r.workflow FROM fronta.runs r
        WHERE r.id = ANY(ARRAY(
                SELECT c.id FROM fronta.runs c WHERE c.cancelled_at < now() - make_interval(secs => p_closed)
                ORDER BY c.cancelled_at LIMIT p_batch))
            OR r.id = ANY(ARRAY(
                SELECT i.id FROM fronta.runs i
                WHERE i.updated_at < now() - make_interval(secs => p_idle)
                    -- The id ends the search: a younger run cannot be idle for long enough.
                    AND i.id < coalesce((SELECT y.id FROM fronta.runs y
                        WHERE y.created_at >= now() - make_interval(secs => p_idle) ORDER BY y.id LIMIT 1), 9223372036854775807)
                    -- Both checks are here too, so that runs that stay do not fill the batch each time.
                    AND NOT EXISTS (SELECT 1 FROM fronta.run_events e WHERE e.workflow = i.workflow AND e.run_id = i.id)
                    AND NOT EXISTS (SELECT 1 FROM fronta.tasks t WHERE t.run_id = i.id AND t.state IN ('queued', 'running'))
                ORDER BY i.id LIMIT p_batch))
        FOR UPDATE SKIP LOCKED
    ), gone AS (
        DELETE FROM fronta.runs r USING old
        -- Who opens a run locks it and writes `updated_at`, so a run that got a task meanwhile stays.
        WHERE r.id = old.id AND (r.cancelled_at IS NOT NULL OR r.updated_at < now() - make_interval(secs => p_idle))
            AND NOT EXISTS (SELECT 1 FROM fronta.tasks t WHERE t.run_id = r.id AND t.state IN ('queued', 'running'))
        RETURNING r.id, r.workflow
    ), news AS (
        DELETE FROM fronta.run_events e USING gone WHERE e.workflow = gone.workflow AND e.run_id = gone.id
    )
    SELECT count(*) FROM gone
$fronta$;

-- The news and the errors of each workflow that has any.
CREATE OR REPLACE FUNCTION fronta.workflow_backlog() RETURNS TABLE (workflow text, events bigint,
    oldest_event_age_s double precision, failing_runs bigint, last_error jsonb)
LANGUAGE sql STABLE SET enable_seqscan = off AS $fronta$
    WITH news AS (
        SELECT e.workflow, count(*) AS events, min(e.seq) AS first FROM fronta.run_events e GROUP BY e.workflow
    ), failing AS (
        SELECT r.workflow, count(*) AS runs FROM fronta.runs r WHERE r.failures > 0 GROUP BY r.workflow
    )
    SELECT coalesce(n.workflow, f.workflow), coalesce(n.events, 0), (
            SELECT extract(epoch FROM clock_timestamp() - coalesce(t.finished_at, t.run_at))
            FROM fronta.run_events e JOIN fronta.tasks t ON t.id = e.task_id
            WHERE e.workflow = n.workflow AND e.seq = n.first),
        coalesce(f.runs, 0), (
            SELECT r.error || jsonb_build_object('run', r.key, 'failures', r.failures) FROM fronta.runs r
            WHERE r.workflow = f.workflow AND r.failures > 0 ORDER BY r.updated_at DESC LIMIT 1)
    FROM news n FULL JOIN failing f ON f.workflow = n.workflow
$fronta$;
