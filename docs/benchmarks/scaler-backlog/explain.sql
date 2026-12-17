-- The plans of the scaler's backlog count (backlogSQL in
-- internal/store/pgstore/admin.go) and of Stats (statsSQL), which the scaler
-- read before, on a queue with a backlog of a million jobs.
--
-- Run from the repository root against an empty database, which it fills:
--
--   createdb djq_explain
--   psql -X -e -v ON_ERROR_STOP=1 -d djq_explain -f docs/benchmarks/scaler-backlog/explain.sql
--
-- -e echoes each statement before its output, so the output (explain.txt next
-- to this file) holds both. Each statement is prepared and planned both ways
-- that a cached statement can be: pgx prepares and caches every statement, and
-- after five runs PostgreSQL may switch to a generic plan, made without the
-- values of the parameters.

SELECT version();
SHOW shared_buffers;

CREATE SCHEMA jobqueue;
\ir ../../../internal/store/pgstore/migrate/sql/0001_init.sql
\ir ../../../internal/store/pgstore/migrate/sql/0002_jobs_autovacuum_cost_delay.sql

-- The queue thumbnails as the managed cluster's drain left it, and more: a
-- million due jobs, ten thousand scheduled for later, 128 leases, and a million
-- finished jobs kept by retention, a quarter of them dead. Another queue holds
-- 400 leases, which the leases index, having no queue column, also holds.
INSERT INTO jobqueue.jobs (queue, tenant, state, payload, run_at, attempts, max_attempts, created_at)
SELECT 'thumbnails', 't' || (g % 4), 'ready', ''::bytea, now() - interval '1 hour' + g * interval '1 millisecond', 0, 25, now()
FROM generate_series(1, 1000000) g;
INSERT INTO jobqueue.jobs (queue, tenant, state, payload, run_at, attempts, max_attempts, created_at)
SELECT 'thumbnails', 't' || (g % 4), 'ready', ''::bytea, now() + interval '1 day' + g * interval '1 second', 0, 25, now()
FROM generate_series(1, 10000) g;
INSERT INTO jobqueue.jobs (queue, tenant, state, payload, run_at, attempts, max_attempts, lease_epoch, lease_expires_at, leased_by, created_at)
SELECT CASE WHEN g <= 128 THEN 'thumbnails' ELSE 'emails' END, 't' || (g % 4), 'leased', ''::bytea, now(), 1, 25, 1,
       now() + interval '30 seconds', 'w', now()
FROM generate_series(1, 528) g;
INSERT INTO jobqueue.jobs (queue, tenant, state, payload, run_at, attempts, max_attempts, created_at, finished_at)
SELECT 'thumbnails', 't' || (g % 4), CASE WHEN g % 4 = 0 THEN 'dead' ELSE 'succeeded' END, ''::bytea, now(), 1, 25, now(),
       now() - interval '1 hour'
FROM generate_series(1, 1000000) g;
-- ANALYZE without VACUUM, as after a burst of enqueues. Autovacuum may set the
-- visibility map while the rows go in, and in the recorded run it had (Heap
-- Fetches: 0 below); where it has not, an index-only scan visits the heap for
-- each row it reads, which the limit bounds all the same.
ANALYZE jobqueue.jobs;
SELECT state, count(*) FROM jobqueue.jobs GROUP BY state ORDER BY state;

-- backlogSQL, as it is in internal/store/pgstore/admin.go.
PREPARE backlog(text, int8) AS
WITH clock AS MATERIALIZED (SELECT jobqueue.now() AS now)
SELECT
    (SELECT count(*) FROM (
        SELECT 1 FROM jobqueue.jobs j
        WHERE j.queue = $1 AND j.state = 'ready' AND j.run_at <= (SELECT now FROM clock)
        ORDER BY j.run_at, j.id
        LIMIT $2::int8) due),
    (SELECT count(*) FROM (
        SELECT 1 FROM jobqueue.jobs j
        WHERE j.queue = $1 AND j.state = 'leased'
        ORDER BY j.lease_expires_at, j.id
        LIMIT $2::int8) leased);

-- statsSQL, as it is in internal/store/pgstore/admin.go.
PREPARE stats(text) AS
WITH clock AS MATERIALIZED (SELECT jobqueue.now() AS now),
live AS (
    SELECT j.tenant, j.state, j.run_at FROM jobqueue.jobs j WHERE j.queue = $1 AND j.state = 'ready'
    UNION ALL
    SELECT j.tenant, j.state, j.run_at FROM jobqueue.jobs j WHERE j.queue = $1 AND j.state = 'leased'
    UNION ALL
    SELECT j.tenant, j.state, j.run_at FROM jobqueue.jobs j WHERE j.queue = $1 AND j.state = 'dead'
)
SELECT live.tenant,
       count(*) FILTER (WHERE live.state = 'ready' AND live.run_at <= clock.now),
       count(*) FILTER (WHERE live.state = 'ready' AND live.run_at > clock.now),
       count(*) FILTER (WHERE live.state = 'leased'),
       count(*) FILTER (WHERE live.state = 'dead'),
       min(live.run_at) FILTER (WHERE live.state = 'ready' AND live.run_at <= clock.now),
       clock.now
FROM live, clock
GROUP BY live.tenant, clock.now;

-- The cap is twice maxReplicaCount times targetBacklog: with the chart's
-- defaults, 5 replicas and 10 jobs, it is 100; the managed cluster's runs had
-- 8 replicas, 160.
SET plan_cache_mode = force_custom_plan;
EXECUTE backlog('thumbnails', 100);
EXPLAIN (ANALYZE, BUFFERS) EXECUTE backlog('thumbnails', 100);
EXPLAIN (ANALYZE, BUFFERS) EXECUTE backlog('thumbnails', 160);
SET plan_cache_mode = force_generic_plan;
EXPLAIN (ANALYZE, BUFFERS) EXECUTE backlog('thumbnails', 100);

-- The queue with 400 leases and no due jobs: the second count reads the
-- leases of the other queue too, until it has found the cap of its own.
EXPLAIN (ANALYZE, BUFFERS) EXECUTE backlog('emails', 100);

-- Without maxReplicaCount the scaler gives the largest integer as the limit,
-- and the count reads the whole backlog.
SET plan_cache_mode = force_custom_plan;
EXPLAIN (ANALYZE, BUFFERS) EXECUTE backlog('thumbnails', 9223372036854775807);
SET plan_cache_mode = force_generic_plan;
EXPLAIN (ANALYZE, BUFFERS) EXECUTE backlog('thumbnails', 9223372036854775807);

-- What the scaler read before. The first run reads the table from disk or the
-- OS cache, the second from shared buffers where it fits.
SET plan_cache_mode = force_custom_plan;
EXECUTE stats('thumbnails');
EXPLAIN (ANALYZE, BUFFERS) EXECUTE stats('thumbnails');
EXPLAIN (ANALYZE, BUFFERS) EXECUTE stats('thumbnails');
SET plan_cache_mode = force_generic_plan;
EXPLAIN (ANALYZE, BUFFERS) EXECUTE stats('thumbnails');
RESET plan_cache_mode;

-- Why each count is ordered as its index is. In a table that holds mostly the
-- queue's due jobs, stored after its finished ones, the planner expects a
-- sequential scan to find the limit within its first pages. Without the order it
-- picks one, which reads every finished row first; with the order the scan
-- would have to sort every due row, and it reads the index.
TRUNCATE jobqueue.jobs;
INSERT INTO jobqueue.jobs (queue, tenant, state, payload, run_at, attempts, max_attempts, created_at, finished_at)
SELECT 'q', 't', 'succeeded', ''::bytea, now(), 1, 25, now(), now() FROM generate_series(1, 100000) g;
INSERT INTO jobqueue.jobs (queue, tenant, state, payload, run_at, attempts, max_attempts, created_at)
SELECT 'q', 't', 'ready', ''::bytea, now() - interval '1 hour' + g * interval '1 millisecond', 0, 25, now()
FROM generate_series(1, 900000) g;
ANALYZE jobqueue.jobs;

PREPARE unordered(text, int8) AS
WITH clock AS MATERIALIZED (SELECT jobqueue.now() AS now)
SELECT
    (SELECT count(*) FROM (
        SELECT 1 FROM jobqueue.jobs j
        WHERE j.queue = $1 AND j.state = 'ready' AND j.run_at <= (SELECT now FROM clock)
        LIMIT $2::int8) due),
    (SELECT count(*) FROM (
        SELECT 1 FROM jobqueue.jobs j
        WHERE j.queue = $1 AND j.state = 'leased'
        LIMIT $2::int8) leased);

SET plan_cache_mode = force_custom_plan;
EXPLAIN (ANALYZE, BUFFERS) EXECUTE unordered('q', 100);
EXPLAIN (ANALYZE, BUFFERS) EXECUTE backlog('q', 100);
RESET plan_cache_mode;
