-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

\set PREFIX 'EXPLAIN (analyze, buffers off, costs off, timing off, summary off)'
\set PREFIX_NO_ANALYZE 'EXPLAIN (verbose, buffers off, costs off)'
SET parallel_leader_participation TO off;
SET min_parallel_table_scan_size TO '0';
SET enable_incremental_sort TO off;
-- Test EXPLAIN of lateral query with a Sort child of ChunkAppend #11368
CREATE TABLE lateral_sort(time timestamptz NOT NULL, tag_id int, value float8) WITH (tsdb.hypertable, tsdb.partition_column = 'time', tsdb.segmentby = 'tag_id');
INSERT INTO lateral_sort
SELECT '2025-01-06'::timestamptz + i * interval '7 days', tag_id, tag_id + 100 * i
FROM generate_series(0, 2) i, generate_series(1, 50) tag_id;
SELECT count(compress_chunk(c)) FROM show_chunks('lateral_sort') c;
ANALYZE lateral_sort;
EXPLAIN (costs off)
SELECT * FROM generate_series('2025-01-06'::timestamptz, '2025-01-20', '7 days') g(t0),
    LATERAL (SELECT value FROM lateral_sort WHERE time = g.t0 ORDER BY value + 1 LIMIT 1) o;
SELECT * FROM generate_series('2025-01-06'::timestamptz, '2025-01-20', '7 days') g(t0),
    LATERAL (SELECT value FROM lateral_sort WHERE time = g.t0 ORDER BY value + 1 LIMIT 1) o;
DROP TABLE lateral_sort;

-- Test lateral query for partial chunk #8848

:PREFIX
SELECT *
FROM metrics subq_1,
    LATERAL (
        SELECT *
        FROM (
            SELECT subq_1.*
            FROM metrics_compressed) AS subq_2
            RIGHT JOIN sensors ON FALSE) AS lat;

-- with parallel

SET max_parallel_workers_per_gather = 4;
SET parallel_setup_cost = 0;
SET parallel_tuple_cost = 0;

:PREFIX_NO_ANALYZE
SELECT *
FROM metrics subq_1,
    LATERAL (
        SELECT *
        FROM (
            SELECT subq_1.*
            FROM metrics_compressed) AS subq_2
            RIGHT JOIN sensors ON FALSE) AS lat;
--  now run the query to catch any coredump
\o /dev/null
SELECT *
FROM metrics subq_1,
    LATERAL (
        SELECT *
        FROM (
            SELECT subq_1.*
            FROM metrics_compressed) AS subq_2
            RIGHT JOIN sensors ON FALSE) AS lat;
\o
