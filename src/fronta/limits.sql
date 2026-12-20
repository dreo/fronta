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

-- Returns the first waiting tasks of these limit keys to the queue, for each type of the limit as many
-- as the key has free slots: no type can stop the others, also if it is paused or has no worker.
-- VOLATILE, so it sees the tasks that a claim has parked while the caller waited for its rows.
-- clock_timestamp(), because such a task can be newer than the transaction of the caller.
CREATE OR REPLACE FUNCTION fronta.unpark(p_types text[], p_keys text[])
RETURNS TABLE (limit_name text, returned bigint) LANGUAGE sql VOLATILE AS $fronta$
    WITH keys AS MATERIALIZED (
        SELECT DISTINCT l.name, l.running_per_key, x.key
        FROM unnest(p_types, p_keys) x(type, key) JOIN fronta.task_types ty ON ty.name = x.type
            JOIN fronta.limits l ON l.name = ty.limit_name
        WHERE x.key IS NOT NULL AND l.running_per_key IS NOT NULL
    ), free AS MATERIALIZED (
        SELECT k.name, k.key, k.running_per_key - (
            SELECT count(*) FROM fronta.tasks r WHERE r.state = 'running' AND r.limit_key = k.key
                AND r.type = ANY(ARRAY(SELECT s.name FROM fronta.task_types s WHERE s.limit_name = k.name))) AS slots
        FROM keys k WHERE EXISTS (
            SELECT 1 FROM fronta.task_types ty CROSS JOIN LATERAL (
                SELECT 1 FROM fronta.tasks q
                WHERE q.type = ty.name AND q.limit_key = k.key AND q.state = 'queued' AND q.parked
                ORDER BY q.priority DESC, q.run_at, q.id LIMIT 1) q
            WHERE ty.limit_name = k.name)
    ), heads AS MATERIALIZED (
        SELECT q.id FROM free f JOIN fronta.task_types ty ON ty.limit_name = f.name CROSS JOIN LATERAL (
            SELECT * FROM (
                SELECT q.priority, q.run_at, q.id, q.parked FROM fronta.tasks q
                WHERE q.type = ty.name AND q.limit_key = f.key AND q.state = 'queued' AND q.parked
                ORDER BY q.priority DESC, q.run_at, q.id LIMIT greatest(0, f.slots) FOR UPDATE SKIP LOCKED) parked
            UNION ALL
            SELECT * FROM (  -- these are in the queue already
                SELECT q.priority, q.run_at, q.id, q.parked FROM fronta.tasks q
                WHERE q.type = ty.name AND q.limit_key >= f.key AND q.limit_key <= f.key
                    AND q.state = 'queued' AND NOT q.parked AND q.run_at <= (SELECT clock_timestamp())
                ORDER BY q.limit_key, q.priority DESC, q.run_at, q.id LIMIT greatest(0, f.slots)) queued
            ORDER BY priority DESC, run_at, id LIMIT greatest(0, f.slots)) q
        WHERE q.parked
    ), returned AS (
        UPDATE fronta.tasks SET parked = false WHERE id = ANY(ARRAY(SELECT h.id FROM heads h)) RETURNING type
    )
    SELECT ty.limit_name, count(*) FROM returned r JOIN fronta.task_types ty ON ty.name = r.type GROUP BY ty.limit_name
$fronta$;

-- Attempts of limited types have ended: gives back the tokens of those that never started, returns the
-- next tasks of their keys, and names the limits under which a waiting task can start now.
CREATE OR REPLACE FUNCTION fronta.after_stop(p_types text[], p_keys text[], p_unstarted boolean[])
RETURNS text[] LANGUAGE plpgsql VOLATILE AS $fronta$
BEGIN
    IF true = ANY(p_unstarted) THEN
        -- In the order of the names, or two batches could wait for each other.
        PERFORM 1 FROM fronta.limits l WHERE l.rate IS NOT NULL AND l.name = ANY(ARRAY(
            SELECT ty.limit_name FROM fronta.task_types ty WHERE ty.name = ANY(p_types))) ORDER BY l.name FOR UPDATE;
        UPDATE fronta.limits l SET empty_at = l.empty_at - make_interval(secs => x.n * l.per_s / l.rate)
        FROM (SELECT ty.limit_name, count(*) AS n FROM unnest(p_types, p_unstarted) u(type, unstarted)
            JOIN fronta.task_types ty ON ty.name = u.type WHERE u.unstarted GROUP BY ty.limit_name) x
        WHERE l.name = x.limit_name AND l.rate IS NOT NULL;
    END IF;
    RETURN ARRAY(
        SELECT u.limit_name FROM fronta.unpark(p_types, p_keys) u
        UNION
        SELECT l.name FROM fronta.limits l JOIN (
            SELECT ty.limit_name, count(*) AS n FROM unnest(p_types) u(type)
            JOIN fronta.task_types ty ON ty.name = u.type GROUP BY ty.limit_name) x ON x.limit_name = l.name
        WHERE fronta.free_slots(l) BETWEEN 1 AND x.n  -- all slots were taken until now
    );
END;
$fronta$;

-- Why a queued task cannot start now; NULL: it waits only for a worker that has its type.
CREATE OR REPLACE FUNCTION fronta.waiting(t fronta.tasks) RETURNS text LANGUAGE sql VOLATILE AS $fronta$
    SELECT CASE WHEN t.state <> 'queued' THEN NULL WHEN t.run_at > now() THEN 'scheduled'
        WHEN b.reason IN ('paused', 'limit_not_set') THEN b.reason
        WHEN l.running_per_key <= (SELECT count(*) FROM fronta.tasks r
            WHERE r.state = 'running' AND r.limit_key = t.limit_key
                AND r.type = ANY(ARRAY(SELECT name FROM fronta.task_types WHERE limit_name = l.name))) THEN 'key_limit'
        ELSE b.reason END
    FROM fronta.task_types ty CROSS JOIN LATERAL fronta.blocked(ty) b(reason)
        LEFT JOIN fronta.limits l ON l.name = ty.limit_name
    WHERE ty.name = t.type
$fronta$;

-- The truth behind `task_types.paused`.
CREATE OR REPLACE FUNCTION fronta.is_paused(p_type text, p_tags text[]) RETURNS boolean LANGUAGE sql STABLE AS $fronta$
    SELECT EXISTS (SELECT 1 FROM fronta.pauses p
        WHERE (p.kind = 'task' AND p.name = p_type) OR (p.kind = 'tag' AND p.name = ANY(p_tags)))
$fronta$;

-- Publishes the definitions of a worker. For each type: the fingerprint it had, whether its limit
-- changed, and whether nobody has set its limit.
CREATE OR REPLACE FUNCTION fronta.publish_types(p_types jsonb)
RETURNS TABLE (o_name text, o_replaced text, o_moved boolean, o_unset boolean)
LANGUAGE plpgsql VOLATILE AS $fronta$
BEGIN
    -- One after the other with pause() and resume(): they must see each new type, or it must see them.
    LOCK TABLE fronta.pauses IN SHARE ROW EXCLUSIVE MODE;
    -- A claim that holds one of these limits has counted without this change.
    PERFORM 1 FROM fronta.limits l WHERE l.name = ANY(ARRAY(
        SELECT unnest(ARRAY[ty.limit_name, t.limit_name])
        FROM jsonb_to_recordset(p_types) t(name text, limit_name text) JOIN fronta.task_types ty ON ty.name = t.name
        WHERE ty.limit_name IS DISTINCT FROM t.limit_name)) ORDER BY l.name FOR UPDATE;
    RETURN QUERY WITH before AS MATERIALIZED (
        SELECT ty.name, ty.fingerprint, ty.limit_name FROM fronta.task_types ty
    ), published AS (
        INSERT INTO fronta.task_types (name, executor, input_schema, output_schema, tags, limit_name, paused,
            fingerprint, updated_at)
        SELECT t.name, t.executor, t.input_schema, t.output_schema, t.tags, t.limit_name,
            fronta.is_paused(t.name, t.tags), t.fingerprint, now()
        FROM jsonb_to_recordset(p_types) t(name text, executor text, input_schema jsonb, output_schema jsonb,
            tags text[], limit_name text, fingerprint text)
        ORDER BY t.name
        ON CONFLICT (name) DO UPDATE SET
            executor = EXCLUDED.executor, input_schema = EXCLUDED.input_schema,
            output_schema = EXCLUDED.output_schema, tags = EXCLUDED.tags, limit_name = EXCLUDED.limit_name,
            paused = EXCLUDED.paused, fingerprint = EXCLUDED.fingerprint, updated_at = now()
        RETURNING task_types.name, task_types.limit_name
    )
    SELECT p.name, b.fingerprint, b.name IS NOT NULL AND b.limit_name IS DISTINCT FROM p.limit_name,
        p.limit_name IS NOT NULL AND NOT EXISTS (SELECT 1 FROM fronta.limits l WHERE l.name = p.limit_name)
    FROM published p LEFT JOIN before b USING (name);
END;
$fronta$;
