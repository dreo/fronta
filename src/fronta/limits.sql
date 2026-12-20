-- Starts that the rate of a limit permits now; NULL: it has no rate. The bucket is one time value: it
-- was empty at `empty_at` and fills with `rate` tokens in `per_s` seconds, up to `burst`.
-- (Epochs, because PostgreSQL 16 cannot subtract the infinite time of a new limit.)
CREATE OR REPLACE FUNCTION fronta.tokens(l fronta.limits) RETURNS integer LANGUAGE sql VOLATILE AS $fronta$
    SELECT CASE WHEN l.rate IS NOT NULL THEN greatest(0, least(l.burst, floor(l.rate / l.per_s
        * (extract(epoch FROM clock_timestamp()) - extract(epoch FROM l.empty_at)))))::integer END
$fronta$;

-- Tasks that may run in addition to the running ones; NULL: the limit does not count them. It is below
-- zero after a limit was lowered.
CREATE OR REPLACE FUNCTION fronta.free_slots(l fronta.limits) RETURNS integer LANGUAGE sql VOLATILE AS $fronta$
    SELECT CASE WHEN l.running IS NOT NULL THEN l.running - (
        SELECT count(*) FROM fronta.tasks r WHERE r.state = 'running'
            AND r.type = ANY(ARRAY(SELECT name FROM fronta.task_types WHERE limit_name = l.name)))::integer END
$fronta$;

-- What keeps all due tasks of a type from a start now; NULL: nothing.
CREATE OR REPLACE FUNCTION fronta.blocked(ty fronta.task_types) RETURNS text LANGUAGE sql VOLATILE AS $fronta$
    SELECT CASE WHEN ty.paused THEN 'paused' WHEN ty.limit_name IS NULL THEN NULL
        WHEN l.name IS NULL THEN 'limit_not_set'
        WHEN fronta.free_slots(l) <= 0 THEN 'parallel_limit' WHEN fronta.tokens(l) <= 0 THEN 'rate_limit' END
    FROM (SELECT) one LEFT JOIN fronta.limits l ON l.name = ty.limit_name
$fronta$;

-- The planner cannot know that few of the tasks of one key are parked, or nearly all. So each LIMIT
-- has the order of an index, or it could read the whole table. And where the queue index has the same
-- order, the key is a range (>= and <=) and not an equality: then only the index of the keys fits. A
-- cached plan read the queue index instead, 200,000 tasks of other keys for each completion.

-- Returns the first waiting tasks of these limit keys to the queue, for each type of the limit and each
-- gate: none can stop the others, also if it is paused or has no worker. A completion returns one for each attempt
-- that it ended and looks at nothing else: another completion can end at the same moment, and neither
-- sees what the other one frees or returns. The check returns only what is missing in the queue for the
-- free slots of the key, so it finds nothing if all completions did their part.
-- It waits for no row. If another transaction holds a task, also the tasks after it in its group stay, or a
-- rollback would let them start first: a row with this key in `held`, and the caller checks it after its commit.
-- VOLATILE, so it sees the tasks that a claim has parked while the caller waited for its rows.
-- clock_timestamp(), because such a task can be newer than the transaction of the caller.
CREATE OR REPLACE FUNCTION fronta.unpark(p_types text[], p_keys text[], p_check boolean)
RETURNS TABLE (limit_name text, returned bigint, held text) LANGUAGE sql VOLATILE AS $fronta$
    WITH keys AS MATERIALIZED (
        SELECT l.name, l.running_per_key, x.key, count(*) AS ended
        FROM unnest(p_types, p_keys) x(type, key) JOIN fronta.task_types ty ON ty.name = x.type
            JOIN fronta.limits l ON l.name = ty.limit_name
        WHERE x.key IS NOT NULL AND l.running_per_key IS NOT NULL
        GROUP BY l.name, x.key
    ), free AS MATERIALIZED (
        SELECT k.name, k.key, CASE WHEN NOT p_check THEN k.ended ELSE greatest(0, k.running_per_key - (
            SELECT count(*) FROM fronta.tasks r WHERE r.state = 'running' AND r.limit_key = k.key
                AND r.type = ANY(ARRAY(SELECT s.name FROM fronta.task_types s WHERE s.limit_name = k.name)))) END AS slots
        FROM keys k WHERE EXISTS (
            SELECT 1 FROM fronta.task_types ty CROSS JOIN LATERAL (
                SELECT 1 FROM fronta.tasks q
                WHERE q.type = ty.name AND q.limit_key = k.key AND q.state = 'queued' AND q.parked
                ORDER BY q.gate, q.priority DESC, q.run_at, q.id LIMIT 1) q
            WHERE ty.limit_name = k.name)
    ), groups AS MATERIALIZED (
        SELECT f.key, f.slots, ty.name AS type, g.gate
        FROM free f JOIN fronta.task_types ty ON ty.limit_name = f.name CROSS JOIN LATERAL (
            WITH RECURSIVE gates(gate) AS (  -- one index step for each
                (SELECT q.gate FROM fronta.tasks q
                    WHERE q.type = ty.name AND q.limit_key = f.key AND q.state = 'queued' AND q.parked
                    ORDER BY q.gate LIMIT 1)
                UNION ALL
                SELECT (SELECT q.gate FROM fronta.tasks q
                    WHERE q.type = ty.name AND q.limit_key = f.key AND q.state = 'queued' AND q.parked
                        AND q.gate > g.gate ORDER BY q.gate LIMIT 1)
                FROM gates g WHERE g.gate IS NOT NULL)
            SELECT gate FROM gates WHERE gate IS NOT NULL) g
    ), heads AS MATERIALIZED (
        SELECT h.*,
            row_number() OVER (PARTITION BY h.type, h.key, h.gate ORDER BY h.priority DESC, h.run_at, h.id) AS n
        FROM (
            SELECT f.type, f.key, f.gate, q.priority, q.run_at, q.id FROM groups f CROSS JOIN LATERAL (
                SELECT q.priority, q.run_at, q.id FROM fronta.tasks q
                WHERE NOT p_check AND q.type = f.type AND q.limit_key = f.key AND q.gate = f.gate
                    AND q.state = 'queued' AND q.parked
                ORDER BY q.priority DESC, q.run_at, q.id LIMIT f.slots) q
            UNION ALL
            SELECT f.type, f.key, f.gate, q.priority, q.run_at, q.id FROM groups f CROSS JOIN LATERAL (
                SELECT * FROM (
                    SELECT q.priority, q.run_at, q.id, q.parked FROM fronta.tasks q
                    WHERE p_check AND q.type = f.type AND q.limit_key = f.key AND q.gate = f.gate
                        AND q.state = 'queued' AND q.parked
                    ORDER BY q.priority DESC, q.run_at, q.id LIMIT f.slots) parked
                UNION ALL
                SELECT * FROM (  -- in the queue already
                    SELECT q.priority, q.run_at, q.id, q.parked FROM fronta.tasks q
                    WHERE p_check AND q.type = f.type AND q.limit_key >= f.key AND q.limit_key <= f.key
                        AND q.gate = f.gate AND q.state = 'queued' AND NOT q.parked
                        AND q.run_at <= (SELECT clock_timestamp())
                    ORDER BY q.limit_key, q.gate, q.priority DESC, q.run_at, q.id LIMIT f.slots) queued
                ORDER BY priority DESC, run_at, id LIMIT f.slots) q
            WHERE q.parked
        ) h
    ), locked AS MATERIALIZED (
        SELECT q.id FROM fronta.tasks q WHERE q.id = ANY(ARRAY(SELECT h.id FROM heads h)) AND q.parked
        FOR UPDATE SKIP LOCKED  -- an open transaction can cancel several in any order
    ), kept AS MATERIALIZED (
        SELECT h.type, h.key, h.id,
            bool_and(l.id IS NOT NULL) OVER (PARTITION BY h.type, h.key, h.gate ORDER BY h.n) AS ours
        FROM heads h LEFT JOIN locked l ON l.id = h.id
    ), returned AS (
        UPDATE fronta.tasks SET parked = false WHERE id = ANY(ARRAY(SELECT k.id FROM kept k WHERE k.ours))
        RETURNING type
    )
    SELECT ty.limit_name, count(*), NULL FROM returned r JOIN fronta.task_types ty ON ty.name = r.type
    GROUP BY ty.limit_name
    UNION ALL
    SELECT DISTINCT ty.limit_name, 0::bigint, k.key FROM kept k JOIN fronta.task_types ty ON ty.name = k.type
    WHERE NOT k.ours
$fronta$;

-- Attempts of limited types have ended: returns the next tasks of their keys, and names the limits under
-- which a waiting task can start now, and the keys whose next task another transaction held. `p_unstarted`
-- has the time of the claim for each attempt that never started, else NULL: those give their tokens back.
--
-- A token is worth one interval of the rate. In the time since the claim, the bucket would perhaps have
-- been full without this token, and then it would have lost that time: so `k` tokens give `k` intervals
-- minus this time. Full intervals would permit more starts than the rate. After `set_limit`, the token
-- had another worth, and after the type got another limit, it came from another one: it gives nothing back.
CREATE OR REPLACE FUNCTION fronta.after_stop(p_types text[], p_keys text[], p_unstarted timestamptz[],
    OUT woken text[], OUT held text[])
LANGUAGE plpgsql VOLATILE AS $fronta$
DECLARE
    v_returned text[];
BEGIN
    IF num_nonnulls(VARIADIC p_unstarted) > 0 THEN
        -- In the order of the names, or two batches could wait for each other.
        PERFORM 1 FROM fronta.limits l WHERE l.rate IS NOT NULL AND l.name = ANY(ARRAY(
            SELECT ty.limit_name FROM fronta.task_types ty WHERE ty.name = ANY(p_types))) ORDER BY l.name FOR UPDATE;
        UPDATE fronta.limits l SET empty_at = l.empty_at - make_interval(secs => x.back)
        FROM (
            SELECT l.name, max(u.k * l.per_s / l.rate - extract(epoch FROM clock_timestamp() - u.claimed_at)) AS back
            FROM (
                SELECT ty.limit_name, u.claimed_at,
                    row_number() OVER (PARTITION BY ty.limit_name ORDER BY u.claimed_at DESC) AS k
                FROM unnest(p_types, p_unstarted) u(type, claimed_at)
                    JOIN fronta.task_types ty ON ty.name = u.type AND ty.limit_changed_at < u.claimed_at
            ) u JOIN fronta.limits l ON l.name = u.limit_name AND l.updated_at < u.claimed_at
            GROUP BY l.name
        ) x WHERE l.name = x.name AND x.back > 0;
    END IF;
    SELECT coalesce(array_agg(u.limit_name) FILTER (WHERE u.held IS NULL), '{}'),
        coalesce(array_agg(u.held) FILTER (WHERE u.held IS NOT NULL), '{}')
    INTO v_returned, held FROM fronta.unpark(p_types, p_keys, false) u;
    woken := ARRAY(
        SELECT unnest(v_returned)
        UNION
        SELECT l.name FROM fronta.limits l JOIN (
            SELECT ty.limit_name, count(*) AS n FROM unnest(p_types) u(type)
            JOIN fronta.task_types ty ON ty.name = u.type GROUP BY ty.limit_name) x ON x.limit_name = l.name
        WHERE fronta.free_slots(l) BETWEEN 1 AND x.n  -- all slots were taken until now
    );
END;
$fronta$;

-- Why a queued task cannot start now; NULL: it waits only for a worker that has its type. Nobody here
-- knows the classes of the workers, so `workflow` says that the worker must also have this one.
CREATE OR REPLACE FUNCTION fronta.waiting(t fronta.tasks) RETURNS text LANGUAGE sql VOLATILE AS $fronta$
    SELECT CASE WHEN t.state <> 'queued' THEN NULL WHEN t.run_at > now() THEN 'scheduled'
        WHEN NOT EXISTS (SELECT FROM fronta.task_types WHERE name = t.type) THEN 'not_published' ELSE coalesce((
        SELECT CASE WHEN b.reason IN ('paused', 'limit_not_set') THEN b.reason
            WHEN l.running_per_key <= (SELECT count(*) FROM fronta.tasks r
                WHERE r.state = 'running' AND r.limit_key = t.limit_key
                    AND r.type = ANY(ARRAY(SELECT name FROM fronta.task_types WHERE limit_name = l.name))) THEN 'key_limit'
            ELSE b.reason END
        FROM fronta.task_types ty CROSS JOIN LATERAL fronta.blocked(ty) b(reason)
            LEFT JOIN fronta.limits l ON l.name = ty.limit_name
        WHERE ty.name = t.type), CASE WHEN t.gate <> '' THEN 'workflow' END) END
$fronta$;

-- The truth behind `task_types.paused`.
CREATE OR REPLACE FUNCTION fronta.is_paused(p_type text, p_tags text[]) RETURNS boolean LANGUAGE sql STABLE AS $fronta$
    SELECT EXISTS (SELECT 1 FROM fronta.pauses p
        WHERE (p.kind = 'task' AND p.name = p_type) OR (p.kind = 'tag' AND p.name = ANY(p_tags)))
$fronta$;

-- Whatever starts tasks holds this lock in share mode until it commits, and whatever changes a type, a pause or
-- a limit takes it alone. So a claim sees one state of them, and after pause() nothing starts. Locks of the
-- rows cannot do it: claims that overlap kept a pause out until its timeout. Here, one that waits stops new
-- claims. So each of these must be one statement in a transaction of its own, its answer must have a fixed size
-- (see `_ANSWER_BYTES`), and it must wait for rows before it takes the lock: else one stopped process or one open
-- transaction would stop all workers.
CREATE OR REPLACE FUNCTION fronta.stop_claims() RETURNS void LANGUAGE sql VOLATILE AS $fronta$
    SELECT pg_advisory_xact_lock(hashtextextended('fronta.claim', 0))
$fronta$;

-- Begins or ends one pause.
CREATE OR REPLACE FUNCTION fronta.set_paused(p_kind text, p_name text, p_paused boolean) RETURNS void
LANGUAGE plpgsql VOLATILE AS $fronta$
BEGIN
    PERFORM fronta.stop_claims();
    IF p_paused THEN
        INSERT INTO fronta.pauses (kind, name) VALUES (p_kind, p_name) ON CONFLICT DO NOTHING;
    ELSE
        DELETE FROM fronta.pauses p WHERE p.kind = p_kind AND p.name = p_name;
    END IF;
    UPDATE fronta.task_types ty SET paused = fronta.is_paused(ty.name, ty.tags)
        WHERE CASE p_kind WHEN 'task' THEN ty.name = p_name ELSE p_name = ANY(ty.tags) END;
END;
$fronta$;

-- Publishes the definitions of a worker, if all these types still have the fingerprint that it has `seen` (NULL:
-- a new type). False: another deployment was faster, look again. It writes only what changed.
CREATE OR REPLACE FUNCTION fronta.publish_types(p_types jsonb) RETURNS boolean
LANGUAGE plpgsql VOLATILE AS $fronta$
BEGIN
    PERFORM fronta.stop_claims();
    IF EXISTS (SELECT 1 FROM jsonb_to_recordset(p_types) t(name text, seen text)
        LEFT JOIN fronta.task_types ty ON ty.name = t.name WHERE ty.fingerprint IS DISTINCT FROM t.seen)
    THEN RETURN false; END IF;
    -- `limit_changed_at` is later than all claims that saw the type with another limit, see after_stop().
    INSERT INTO fronta.task_types AS ty (name, executor, input_schema, output_schema, tags, limit_name, paused,
        fingerprint, updated_at, limit_changed_at)
    SELECT t.name, t.executor, t.input_schema, t.output_schema, t.tags, t.limit_name,
        fronta.is_paused(t.name, t.tags), t.fingerprint, clock_timestamp(), clock_timestamp()
    FROM jsonb_to_recordset(p_types) t(name text, executor text, input_schema jsonb, output_schema jsonb,
        tags text[], limit_name text, fingerprint text, seen text)
    WHERE t.fingerprint IS DISTINCT FROM t.seen
    ON CONFLICT (name) DO UPDATE SET
        executor = EXCLUDED.executor, input_schema = EXCLUDED.input_schema,
        output_schema = EXCLUDED.output_schema, tags = EXCLUDED.tags, limit_name = EXCLUDED.limit_name,
        paused = EXCLUDED.paused, fingerprint = EXCLUDED.fingerprint, updated_at = EXCLUDED.updated_at,
        limit_changed_at = CASE WHEN ty.limit_name IS DISTINCT FROM EXCLUDED.limit_name
            THEN EXCLUDED.limit_changed_at ELSE ty.limit_changed_at END;
    RETURN true;
END;
$fronta$;
