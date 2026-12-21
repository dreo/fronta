-- Starts due tasks, best one first, and returns their ids. It never waits for another worker: SKIP LOCKED
-- everywhere. Only a change of a type, a pause or a limit comes first (see `stop_claims`).
-- A last NULL says that the claim left something out for now: look again soon.
--
-- A claim locks the limits under which it starts tasks, so its counts are exact. VOLATILE gives each
-- statement a fresh READ COMMITTED snapshot, which sees what the last holder of a lock did.
--
-- One plan for all values: new plans took 70% of the time of a claim that finds nothing. They are not
-- better, because each step here reads a range of an index, whatever the values are.
--
-- A task with a gate is only claimed for a worker that has this workflow, and it has not started yet:
-- `started_at` and `attempt` wait for the answer of decide_start.
CREATE OR REPLACE FUNCTION fronta.claim(
    p_types text[], p_workflows text[], p_worker text, p_lease double precision, p_deadline double precision,
    p_count integer, p_token uuid
) RETURNS SETOF bigint
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, fronta SET plan_cache_mode = force_generic_plan
    SET jit = off
AS $fronta$
DECLARE
    v_c record;
    v_limit fronta.limits;
    i integer;                               -- position in the arrays of locked limits; NULL: no limit
    n integer;
    v_slots integer;
    v_want integer;
    v_locked integer;
    v_look record;                           -- the best due tasks behind this place in their order:
    v_priority integer := 2147483647;
    v_run_at timestamptz := '-infinity';
    v_id bigint := 0;
    v_ahead integer := 16;                   -- more than wanted: other workers hold some for the moment
    v_again boolean;
    v_until timestamptz := clock_timestamp() + make_interval(secs => p_deadline);
    v_now timestamptz;
    v_cap integer := least(p_count, 256);
    v_gates text[] := p_workflows || ''::text;
    v_bytes bigint := 0;
    v_ids bigint[] := '{}';
    v_wanted text[] := '{}';                 -- limits with a free slot and a due task, best task first
    v_limits text[] := '{}';                 -- locked limits, and for each one:
    v_left integer[] := '{}';                --   the starts that it permits
    v_per_key integer[] := '{}';
    v_taken integer[] := '{}';
    v_taken_limits text[] := '{}';           -- limit and key of each task taken here
    v_taken_keys text[] := '{}';
    v_full_limits text[] := '{}';            -- keys without a free slot
    v_full_keys text[] := '{}';
    v_parked integer := 0;
BEGIN
    IF p_count < 1 THEN RETURN; END IF;
    -- If the connection breaks, the release of this claim waits here for its commit.
    PERFORM pg_advisory_xact_lock(hashtextextended(p_token::text, 0));
    PERFORM pg_advisory_xact_lock_shared(hashtextextended('fronta.claim', 0));

    IF EXISTS (SELECT 1 FROM fronta.task_types ty WHERE ty.name = ANY(p_types) AND ty.limit_name IS NOT NULL) THEN
        v_wanted := ARRAY(
            SELECT l.name FROM (
                SELECT DISTINCT ON (ty.limit_name) ty.limit_name, t.*
                FROM fronta.task_types ty CROSS JOIN unnest(v_gates) g(gate) CROSS JOIN LATERAL (
                    WITH RECURSIVE {priorities}
                    SELECT t.* FROM priorities p CROSS JOIN LATERAL (
                        SELECT t.priority, t.run_at, t.id FROM fronta.tasks t
                        WHERE t.type = ty.name AND t.gate = g.gate AND t.priority = p.priority
                            AND t.state = 'queued' AND NOT t.parked AND t.run_at <= now()
                        ORDER BY t.run_at, t.id LIMIT 1
                    ) t LIMIT 1
                ) t
                WHERE ty.name = ANY(p_types) AND NOT ty.paused AND ty.limit_name IS NOT NULL
                ORDER BY ty.limit_name, t.priority DESC, t.run_at, t.id
            ) t JOIN fronta.limits l ON l.name = t.limit_name
            WHERE coalesce(l.rate, l.running, l.running_per_key) IS NOT NULL
                AND coalesce(least(fronta.tokens(l), fronta.free_slots(l)), 1) > 0
            ORDER BY t.priority DESC, t.run_at, t.id);
        -- Lock limits before the look at their tasks. Only the holder of a limit parks tasks, so no
        -- task below was parked after the snapshot of its query: this claim would keep the lock of
        -- such a row without knowing it, and a completion that wants to return the row would skip it.
        -- Not more limits than wanted tasks: else all limited types would be one queue.
        FOR v_limit IN
            SELECT l.* FROM unnest(v_wanted) WITH ORDINALITY w(name, place) JOIN fronta.limits l USING (name)
            ORDER BY w.place LIMIT v_cap FOR UPDATE OF l SKIP LOCKED
        LOOP
            v_limits := v_limits || v_limit.name;
            v_left := v_left || coalesce(least(fronta.tokens(v_limit), fronta.free_slots(v_limit)), v_cap);
            v_per_key := v_per_key || v_limit.running_per_key;
            v_taken := v_taken || 0;
        END LOOP;
    END IF;
    v_again := NOT v_wanted <@ v_limits;

    <<admission>>
    LOOP
        v_want := v_cap - cardinality(v_ids);
        -- This look takes no locks: nobody else can start a locked task, so a claim must not lock more
        -- tasks than it wants.
        SELECT coalesce(array_agg(t.id), '{}') AS ids, array_agg(t.ctid) AS tids,
            array_agg(t.priority) AS priorities, array_agg(t.run_at) AS times
        INTO v_look FROM (
            SELECT t.* FROM fronta.task_types ty CROSS JOIN unnest(v_gates) g(gate) CROSS JOIN LATERAL (
                WITH RECURSIVE {priorities}
                SELECT t.* FROM priorities p CROSS JOIN LATERAL (
                    SELECT t.priority, t.run_at, t.id, t.ctid FROM fronta.tasks t
                    WHERE t.type = ty.name AND t.gate = g.gate AND t.priority = p.priority
                        AND t.state = 'queued' AND NOT t.parked AND t.run_at <= now()
                        AND (t.run_at, t.id) > (CASE WHEN p.priority = v_priority THEN v_run_at ELSE '-infinity' END,
                            CASE WHEN p.priority = v_priority THEN v_id ELSE 0 END)
                        AND (ty.limit_name IS NULL OR t.limit_key IS NULL OR (ty.limit_name, t.limit_key)
                            NOT IN (SELECT * FROM unnest(v_full_limits, v_full_keys)))
                    ORDER BY t.run_at, t.id LIMIT v_want + v_ahead
                ) t WHERE p.priority <= v_priority LIMIT v_want + v_ahead
            ) t
            WHERE ty.name = ANY(p_types) AND NOT ty.paused
                AND (ty.limit_name IS NULL
                    OR EXISTS (SELECT 1 FROM unnest(v_limits, v_left, v_taken) l(name, n, taken)
                        WHERE l.name = ty.limit_name AND l.taken < l.n)
                    OR EXISTS (SELECT 1 FROM fronta.limits l WHERE l.name = ty.limit_name
                        AND coalesce(l.rate, l.running, l.running_per_key) IS NULL))
            ORDER BY t.priority DESC, t.run_at, t.id LIMIT v_want + v_ahead) t;
        v_locked := 0;
        FOR v_c IN
            -- Many can be held by other workers. By ctid, a try costs half of the time of an index.
            SELECT t.*, look.place, (SELECT ty.limit_name FROM fronta.task_types ty WHERE ty.name = t.type) AS limit_name
            FROM unnest(v_look.ids, v_look.tids) WITH ORDINALITY look(id, tid, place) CROSS JOIN LATERAL (
                SELECT t.id, t.type, t.limit_key, t.input FROM fronta.tasks t
                WHERE t.ctid = look.tid AND t.id = look.id AND t.state = 'queued' AND NOT t.parked AND t.run_at <= now()
                FOR UPDATE SKIP LOCKED
            ) t LIMIT v_want  -- it stops the locks too
        LOOP
            v_locked := v_locked + 1;
            i := array_position(v_limits, v_c.limit_name);
            CONTINUE WHEN v_taken[i] >= v_left[i];
            IF v_per_key[i] IS NOT NULL AND v_c.limit_key IS NOT NULL THEN
                -- Limit and key stay two values: as one text, ('a', 'b:c') and ('a:b', 'c') are equal.
                CONTINUE WHEN EXISTS (SELECT 1 FROM unnest(v_full_limits, v_full_keys) f(name, key)
                    WHERE f.name = v_c.limit_name AND f.key = v_c.limit_key);
                v_slots := v_per_key[i] - (SELECT count(*) FROM unnest(v_taken_limits, v_taken_keys) k(name, key)
                    WHERE k.name = v_c.limit_name AND k.key = v_c.limit_key);
                SELECT count(*) INTO n FROM fronta.tasks r WHERE r.state = 'running' AND r.limit_key = v_c.limit_key
                    AND r.type = ANY(ARRAY(SELECT name FROM fronta.task_types WHERE limit_name = v_c.limit_name));
                IF n >= v_slots THEN
                    v_full_limits := v_full_limits || v_c.limit_name;
                    v_full_keys := v_full_keys || v_c.limit_key;
                    -- The tasks that fill the key must not stop before this claim commits: their
                    -- completion would not see the tasks that are parked here.
                    SELECT count(*) INTO n FROM (
                        SELECT 1 FROM fronta.tasks r WHERE r.state = 'running' AND r.limit_key = v_c.limit_key
                            AND r.type = ANY(ARRAY(SELECT name FROM fronta.task_types WHERE limit_name = v_c.limit_name))
                        LIMIT v_slots FOR SHARE SKIP LOCKED) r;
                    IF n < v_slots THEN
                        v_again := true;
                        CONTINUE;
                    END IF;
                    UPDATE fronta.tasks t SET parked = true WHERE t.id = ANY(ARRAY(
                        SELECT q.id FROM fronta.task_types ty CROSS JOIN LATERAL (
                            SELECT q.id FROM fronta.tasks q
                            WHERE q.type = ty.name AND q.limit_key >= v_c.limit_key AND q.limit_key <= v_c.limit_key
                                AND q.state = 'queued' AND NOT q.parked AND q.run_at <= now() AND q.id <> ALL(v_ids)
                            ORDER BY q.limit_key, q.gate, q.priority DESC, q.run_at, q.id  -- see limits.sql
                            LIMIT 1000 - v_parked FOR UPDATE SKIP LOCKED
                        ) q WHERE ty.limit_name = v_c.limit_name LIMIT 1000 - v_parked));
                    GET DIAGNOSTICS n = ROW_COUNT;
                    v_parked := v_parked + n;
                    IF v_parked >= 1000 OR cardinality(v_full_keys) >= 100 THEN
                        v_again := true;  -- enough for one claim; what comes next could be a better task
                        EXIT admission;
                    END IF;
                    CONTINUE;
                END IF;
            END IF;
            -- The JSON that the worker gets, not the stored size, which can be compressed. Only for a task
            -- that it takes: the text of a large input costs time.
            n := octet_length(v_c.input::text);
            EXIT admission WHEN cardinality(v_ids) > 0 AND v_bytes + n > 524288;
            v_bytes := v_bytes + n;
            v_ids := v_ids || v_c.id;
            IF i IS NOT NULL THEN
                v_taken[i] := v_taken[i] + 1;
                v_taken_limits := v_taken_limits || v_c.limit_name;
                v_taken_keys := v_taken_keys || v_c.limit_key;
            END IF;
            EXIT admission WHEN cardinality(v_ids) >= v_cap;
        END LOOP;
        n := v_c.place;
        IF v_locked < v_want THEN  -- it tried all tasks of the look
            n := cardinality(v_look.ids);
            EXIT WHEN n < v_want + v_ahead;  -- there are no more
            v_ahead := v_ahead * 4;  -- many workers hold many tasks
        END IF;
        v_priority := v_look.priorities[n]; v_run_at := v_look.times[n]; v_id := v_look.ids[n];
        IF clock_timestamp() >= v_until THEN
            v_again := true;
            EXIT;
        END IF;
    END LOOP;

    v_now := clock_timestamp();  -- one time for bucket and tasks
    IF cardinality(v_limits) > 0 THEN
        UPDATE fronta.limits l SET empty_at = make_interval(secs => x.n * l.per_s / l.rate)
            + greatest(l.empty_at, v_now - make_interval(secs => l.burst * l.per_s / l.rate))
        FROM unnest(v_limits, v_taken) x(name, n) WHERE l.name = x.name AND x.n > 0 AND l.rate IS NOT NULL;
    END IF;
    RETURN QUERY WITH applied AS (
        UPDATE fronta.tasks t SET state = 'running', attempt = t.attempt + (t.gate = '')::integer,
            token = p_token, lease_until = v_now + make_interval(secs => p_lease),
            claimed_at = CASE WHEN t.gate <> '' THEN v_now END,
            started_at = CASE WHEN t.gate = '' THEN v_now END, worker = p_worker, progress = NULL
        WHERE t.id = ANY(v_ids) RETURNING t.id, t.type, t.state, t.attempt, t.reason, t.gate
    ), published AS ({published} WHERE a.gate = '')
    SELECT applied.id FROM applied ORDER BY array_position(v_ids, applied.id);
    IF cardinality(v_ids) < v_cap AND v_again THEN
        RETURN NEXT NULL;
    END IF;
END;
$fronta$;

-- Starts claimed tasks that waited for `decide_start`, and returns their ids. The others have lost their lease,
-- are cancelled, their type was paused in the meantime, or another transaction holds them: see
-- PostgresStore.mark_started(). First the rows, without a wait: whoever waits with the lock of the claims keeps
-- out a pause, and so all claims, and whoever waits with rows can be part of a deadlock. The lock is a statement
-- of its own, so the next one sees a pause that has just returned.
CREATE OR REPLACE FUNCTION fronta.mark_started(p_ids bigint[], p_tokens uuid[], p_lease double precision)
RETURNS SETOF bigint LANGUAGE plpgsql VOLATILE AS $fronta$
DECLARE
    v_locked bigint[];
BEGIN
    v_locked := ARRAY(SELECT t.id FROM fronta.tasks t JOIN unnest(p_ids, p_tokens) r(id, token) ON t.id = r.id
        WHERE t.token = r.token AND t.started_at IS NULL AND t.cancel_requested_at IS NULL
        FOR UPDATE OF t SKIP LOCKED);
    PERFORM pg_advisory_xact_lock_shared(hashtextextended('fronta.claim', 0));
    RETURN QUERY WITH applied AS (
        UPDATE fronta.tasks t SET attempt = t.attempt + 1, started_at = clock_timestamp(),
            lease_until = clock_timestamp() + make_interval(secs => p_lease)
        WHERE t.id = ANY(v_locked)  -- nobody else can have changed them since the lock
            AND NOT EXISTS (SELECT 1 FROM fronta.task_types ty WHERE ty.name = t.type AND ty.paused)
        RETURNING t.id, t.type, t.state, t.attempt, t.reason
    ), published AS ({published}) SELECT applied.id FROM applied;
END;
$fronta$;

-- Seconds until the next task of these types can start, see `Store.next_wake`. One index step for each
-- priority of each type and gate, as in a claim: to the first task later than `v_since`, or, while the limit of
-- the type has no token, to its first task at all. A limit without a free slot is left out: the end of a
-- running task gives a hint.
CREATE OR REPLACE FUNCTION fronta.next_wake(p_types text[], p_workflows text[], p_since double precision)
RETURNS double precision
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, fronta SET plan_cache_mode = force_generic_plan
    SET jit = off
AS $fronta$
DECLARE
    v_since timestamptz := now() - make_interval(secs => p_since);
BEGIN
    RETURN (
        SELECT extract(epoch FROM min(x.at) - clock_timestamp())
        FROM fronta.task_types ty LEFT JOIN fronta.limits l ON l.name = ty.limit_name
            CROSS JOIN unnest(p_workflows || ''::text) g(gate)
            CROSS JOIN LATERAL (
                SELECT coalesce(l.empty_at + make_interval(secs => l.per_s / l.rate), '-infinity') AS at
            ) token
            CROSS JOIN LATERAL (
                WITH RECURSIVE {priorities}
                SELECT greatest(t.run_at, token.at) AS at FROM priorities p CROSS JOIN LATERAL (
                    SELECT t.run_at FROM fronta.tasks t
                    WHERE t.type = ty.name AND t.gate = g.gate AND t.priority = p.priority
                        AND t.state = 'queued' AND NOT t.parked
                        AND t.run_at > CASE WHEN token.at > v_since THEN '-infinity' ELSE v_since END
                    ORDER BY t.run_at, t.id LIMIT 1
                ) t
            ) x
        WHERE ty.name = ANY(p_types) AND NOT ty.paused AND (ty.limit_name IS NULL OR l.name IS NOT NULL)
            AND (l.running IS NULL OR fronta.free_slots(l) > 0));
END;
$fronta$;

INSERT INTO fronta.meta (key, value) VALUES ('schema_version', '{version}')
ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value;
