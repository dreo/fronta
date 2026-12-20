-- Starts due tasks, best one first. It never waits for another worker: SKIP LOCKED everywhere.
-- A last row without values says that the claim left something out for now: look again soon.
--
-- A claim locks the limits under which it starts tasks, so its counts are exact. VOLATILE gives each
-- statement a fresh READ COMMITTED snapshot, which sees what the last holder of a lock did.
CREATE OR REPLACE FUNCTION fronta.claim(
    p_types text[], p_worker text, p_lease double precision, p_deadline double precision,
    p_count integer, p_token uuid
) RETURNS SETOF fronta.tasks
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, fronta
AS $fronta$
DECLARE
    v_c record;
    v_limit fronta.limits;
    v_limit_name text;
    i integer;                               -- position in the arrays of locked limits; NULL: no limit
    n integer;
    v_slots integer;
    v_want integer;
    v_more boolean := true;                  -- another look can find more tasks
    v_again boolean := false;
    v_until timestamptz := clock_timestamp() + make_interval(secs => p_deadline);
    v_cap integer := least(p_count, 256);
    v_bytes bigint := 0;
    v_ids bigint[] := '{}';
    v_skip bigint[] := '{}';
    v_known text[] := '{}';                  -- types whose row is locked
    v_skip_types text[] := '{}';
    v_wanted text[] := '{}';                 -- limits with a free slot and a due task, best task first
    v_closed text[] := '{}';                 -- limits that permit nothing more in this claim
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

    IF EXISTS (SELECT 1 FROM fronta.task_types ty WHERE ty.name = ANY(p_types) AND ty.limit_name IS NOT NULL) THEN
        v_wanted := ARRAY(
            SELECT l.name FROM (
                SELECT DISTINCT ON (ty.limit_name) ty.limit_name, t.*
                FROM fronta.task_types ty CROSS JOIN LATERAL (
                    WITH RECURSIVE {priorities}
                    SELECT t.* FROM priorities p CROSS JOIN LATERAL (
                        SELECT t.priority, t.run_at, t.id FROM fronta.tasks t
                        WHERE t.type = ty.name AND t.priority = p.priority AND t.state = 'queued'
                            AND NOT t.parked AND t.run_at <= now()
                        ORDER BY t.run_at, t.id LIMIT 1
                    ) t LIMIT 1
                ) t
                WHERE ty.name = ANY(p_types) AND NOT ty.paused AND ty.limit_name IS NOT NULL
                ORDER BY ty.limit_name, t.priority DESC, t.run_at, t.id
            ) t JOIN fronta.limits l ON l.name = t.limit_name
            WHERE coalesce(l.rate, l.running, l.running_per_key) IS NOT NULL
                AND coalesce(least(fronta.tokens(l), fronta.free_slots(l)), 1) > 0
            ORDER BY t.priority DESC, t.run_at, t.id);
    END IF;

    <<admission>>
    LOOP
        v_want := v_cap - cardinality(v_ids);
        IF NOT v_wanted <@ v_limits THEN
            -- Lock limits before the look at their tasks. Only the holder of a limit parks tasks, so no
            -- task below was parked after the snapshot of its query: this claim would keep the lock of
            -- such a row without knowing it, and a completion that wants to return the row would skip it.
            -- Not more limits than missing tasks: else all limited types would be one queue.
            FOR v_limit IN
                SELECT l.* FROM unnest(v_wanted) WITH ORDINALITY w(name, place) JOIN fronta.limits l USING (name)
                WHERE l.name <> ALL(v_limits) ORDER BY w.place LIMIT v_want FOR UPDATE OF l SKIP LOCKED
            LOOP
                v_limits := v_limits || v_limit.name;
                v_left := v_left || coalesce(least(fronta.tokens(v_limit), fronta.free_slots(v_limit)), v_cap);
                v_per_key := v_per_key || v_limit.running_per_key;
                v_taken := v_taken || 0;
                v_more := true;
            END LOOP;
        END IF;
        EXIT WHEN NOT v_more;
        v_more := false;
        FOR v_c IN
            WITH eligible AS MATERIALIZED (
                SELECT ty.name, ty.limit_name
                FROM fronta.task_types ty LEFT JOIN fronta.limits l ON l.name = ty.limit_name
                WHERE ty.name = ANY(p_types) AND NOT ty.paused AND ty.name <> ALL(v_skip_types)
                    AND (ty.limit_name IS NULL OR (l.name = ANY(v_limits) AND l.name <> ALL(v_closed))
                        OR (l.name IS NOT NULL AND coalesce(l.rate, l.running, l.running_per_key) IS NULL))
            ), best AS MATERIALIZED (
                -- How many of the best tasks each type has. This look takes no locks: nobody else can
                -- start a locked task, so a claim must not lock more tasks than it wants.
                SELECT b.name, count(*) AS share FROM (
                    SELECT ty.name FROM eligible ty CROSS JOIN LATERAL (
                        WITH RECURSIVE {priorities}
                        SELECT t.* FROM priorities p CROSS JOIN LATERAL (
                            SELECT t.priority, t.run_at, t.id FROM fronta.tasks t
                            WHERE t.type = ty.name AND t.priority = p.priority AND t.state = 'queued'
                                AND NOT t.parked AND t.run_at <= now() AND t.id <> ALL(v_skip)
                                AND (ty.limit_name IS NULL OR t.limit_key IS NULL OR (ty.limit_name, t.limit_key)
                                    NOT IN (SELECT * FROM unnest(v_full_limits, v_full_keys)))
                            ORDER BY t.run_at, t.id LIMIT v_want
                        ) t LIMIT v_want
                    ) t ORDER BY t.priority DESC, t.run_at, t.id LIMIT v_want
                ) b GROUP BY b.name
            )
            SELECT c.*, ty.name AS type, ty.limit_name, (SELECT sum(share) FROM best) AS due
            FROM best b JOIN eligible ty USING (name) LEFT JOIN LATERAL (
                WITH RECURSIVE {priorities}
                SELECT t.* FROM priorities p CROSS JOIN LATERAL (
                    SELECT t.id, t.limit_key, t.priority, t.run_at, pg_column_size(t.input) AS bytes
                    FROM fronta.tasks t
                    WHERE t.type = ty.name AND t.priority = p.priority AND t.state = 'queued'
                        AND NOT t.parked AND t.run_at <= now() AND t.id <> ALL(v_skip)
                        AND (ty.limit_name IS NULL OR t.limit_key IS NULL OR (ty.limit_name, t.limit_key)
                            NOT IN (SELECT * FROM unnest(v_full_limits, v_full_keys)))
                    ORDER BY t.run_at, t.id LIMIT v_want FOR UPDATE OF t SKIP LOCKED
                ) t LIMIT b.share  -- it stops the locks too; the planner needs the known number above
            ) c ON true
            ORDER BY c.priority DESC, c.run_at, c.id
        LOOP
            v_more := v_c.due >= v_want;  -- or this look found all due tasks
            IF v_c.id IS NULL THEN  -- other workers start them
                v_skip_types := v_skip_types || v_c.type;
                CONTINUE;
            END IF;
            v_skip := v_skip || v_c.id;
            CONTINUE WHEN v_c.type = ANY(v_skip_types) OR v_c.limit_name = ANY(v_closed);
            i := array_position(v_limits, v_c.limit_name);
            IF v_c.type <> ALL(v_known) THEN
                -- This lock makes pause() exact. A deployment can also have changed the limit.
                SELECT ty.limit_name INTO v_limit_name FROM fronta.task_types ty
                    WHERE ty.name = v_c.type AND NOT ty.paused FOR SHARE SKIP LOCKED;
                IF FOUND AND i IS NULL AND v_limit_name IS NOT NULL THEN
                    -- No numbers are set: set_limit() must wait until these tasks count as running.
                    PERFORM 1 FROM fronta.limits l WHERE l.name = v_limit_name
                        AND coalesce(l.rate, l.running, l.running_per_key) IS NULL FOR SHARE SKIP LOCKED;
                END IF;
                IF NOT FOUND OR v_limit_name IS DISTINCT FROM v_c.limit_name THEN
                    v_skip_types := v_skip_types || v_c.type;
                    v_again := true;
                    CONTINUE;
                END IF;
                v_known := v_known || v_c.type;
            END IF;
            IF v_taken[i] >= v_left[i] THEN
                v_closed := v_closed || v_c.limit_name;
                CONTINUE;
            END IF;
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
                            ORDER BY q.limit_key, q.priority DESC, q.run_at, q.id  -- see limits.sql
                            LIMIT 1000 - v_parked FOR UPDATE SKIP LOCKED
                        ) q WHERE ty.limit_name = v_c.limit_name LIMIT 1000 - v_parked));
                    GET DIAGNOSTICS n = ROW_COUNT;
                    v_parked := v_parked + n;
                    IF v_parked >= 1000 OR cardinality(v_full_keys) >= 100 THEN  -- enough for one claim
                        v_closed := v_closed || v_c.limit_name;
                        v_again := true;
                    END IF;
                    CONTINUE;
                END IF;
            END IF;
            EXIT admission WHEN cardinality(v_ids) > 0 AND v_bytes + v_c.bytes > 524288;
            v_bytes := v_bytes + v_c.bytes;
            v_ids := v_ids || v_c.id;
            IF i IS NOT NULL THEN
                v_taken[i] := v_taken[i] + 1;
                v_taken_limits := v_taken_limits || v_c.limit_name;
                v_taken_keys := v_taken_keys || v_c.limit_key;
            END IF;
            EXIT admission WHEN cardinality(v_ids) >= v_cap;
        END LOOP;
        IF clock_timestamp() >= v_until THEN
            v_again := true;
            EXIT;
        END IF;
    END LOOP;

    IF cardinality(v_limits) > 0 THEN
        UPDATE fronta.limits l SET empty_at = make_interval(secs => x.n * l.per_s / l.rate)
            + greatest(l.empty_at, clock_timestamp() - make_interval(secs => l.burst * l.per_s / l.rate))
        FROM unnest(v_limits, v_taken) x(name, n) WHERE l.name = x.name AND x.n > 0 AND l.rate IS NOT NULL;
    END IF;
    RETURN QUERY WITH applied AS (
        UPDATE fronta.tasks t SET state = 'running', attempt = attempt + 1,
            token = p_token, lease_until = clock_timestamp() + make_interval(secs => p_lease),
            started_at = now(), worker = p_worker, progress = NULL
        WHERE t.id = ANY(v_ids) RETURNING t.*
    ), published AS ({published})
    SELECT applied.* FROM applied ORDER BY array_position(v_ids, applied.id);
    IF cardinality(v_ids) < v_cap AND (v_again OR NOT v_wanted <@ v_limits) THEN
        RETURN NEXT NULL::fronta.tasks;
    END IF;
END;
$fronta$;

INSERT INTO fronta.meta (key, value) VALUES ('schema_version', '{version}')
ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value;
