-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

\set PREFIX 'EXPLAIN (analyze, verbose, buffers off, costs off, timing off, summary off)'

-- Make parallel plans predictable
SET max_parallel_workers_per_gather = 1;
SET parallel_leader_participation = off;

CREATE TABLE testtable(filter_1 int, filler_2 int, filler_3 int, time timestamptz NOT NULL, device_id int, v0 int, v1 int, v2 float, v3 float);
SELECT create_hypertable('testtable', 'time');
ALTER TABLE testtable SET (timescaledb.compress, timescaledb.compress_orderby='time DESC', timescaledb.compress_segmentby='device_id');

INSERT INTO testtable(time,device_id,v0,v1,v2,v3)
SELECT time, device_id, device_id+1,  device_id + 2, device_id + 0.5, NULL
FROM generate_series('2000-01-01 0:00:00+0'::timestamptz,'2000-01-10 23:55:00+0','1day') gtime(time), generate_series(1,5,1) gdevice(device_id);

SELECT compress_chunk(c) FROM show_chunks('testtable') c;

ANALYZE testtable;

-- Pushdown aggregation to the chunk level
SELECT count(*), sum(v0), sum(v1), sum(v2), sum(v3) FROM testtable WHERE time >= '2000-01-01 00:00:00+0' AND time <= '2000-02-01 00:00:00+0';

:PREFIX
SELECT count(*), sum(v0), sum(v1), sum(v2), sum(v3) FROM testtable WHERE time >= '2000-01-01 00:00:00+0' AND time <= '2000-02-01 00:00:00+0';

-- Create partially compressed chunk
INSERT INTO testtable(time,device_id,v0,v1,v2,v3)
SELECT time, device_id, device_id+1,  device_id + 2, device_id + 0.5, NULL
FROM generate_series('2000-01-01 0:00:00+0'::timestamptz,'2000-01-10 23:55:00+0','1day') gtime(time), generate_series(1,5,1) gdevice(device_id);

ANALYZE testtable;

-- Pushdown aggregation to the chunk level
SELECT count(*), sum(v0), sum(v1), sum(v2), sum(v3) FROM testtable WHERE time >= '2000-01-01 00:00:00+0' AND time <= '2000-02-01 00:00:00+0';

:PREFIX
SELECT count(*), sum(v0), sum(v1), sum(v2), sum(v3) FROM testtable WHERE time >= '2000-01-01 00:00:00+0' AND time <= '2000-02-01 00:00:00+0';


-- Same query using chunk append
SELECT count(*), sum(v0), sum(v1), sum(v2), sum(v3) FROM testtable WHERE time >= '2000-01-01 00:00:00+0'::text::timestamptz AND time <= '2000-02-01 00:00:00+0';

:PREFIX
SELECT count(*), sum(v0), sum(v1), sum(v2), sum(v3) FROM testtable WHERE time >= '2000-01-01 00:00:00+0'::text::timestamptz AND time <= '2000-02-01 00:00:00+0';

-- Perform chunk append startup chunk exclusion - issue 6282
:PREFIX
SELECT count(*), sum(v0), sum(v1), sum(v2), sum(v3) FROM testtable WHERE time >= '2000-01-09 00:00:00+0'::text::timestamptz AND time <= '2000-02-01 00:00:00+0'::text::timestamptz;

-- Force plain / sorted aggregation
SET enable_hashagg = OFF;

SELECT count(*), sum(v0), sum(v1), sum(v2), sum(v3) FROM testtable WHERE time >= '2000-01-01 00:00:00+0'::text::timestamptz AND time <= '2000-02-01 00:00:00+0';

:PREFIX
SELECT count(*), sum(v0), sum(v1), sum(v2), sum(v3) FROM testtable WHERE time >= '2000-01-01 00:00:00+0'::text::timestamptz AND time <= '2000-02-01 00:00:00+0';

SELECT device_id, count(*), sum(v0), sum(v1), sum(v2), sum(v3) FROM testtable
WHERE time >= '2000-01-01 00:00:00+0'
    AND time <= '2000-02-01 00:00:00+0'
GROUP BY device_id
ORDER BY device_id, count(*) DESC
;

SELECT device_id, count(*), sum(v0), sum(v1), sum(v2), sum(v3) FROM testtable
WHERE time >= '2000-01-01 00:00:00+0'
    AND time <= '2000-02-01 00:00:00+0'
    AND device_id = 1
GROUP BY device_id
ORDER BY device_id, count(*) DESC
;

SELECT device_id, count(*), sum(v0), sum(v1), sum(v2), sum(v3) FROM testtable
WHERE time >= '2000-01-01 00:00:00+0'
    AND time <= '2000-02-01 00:00:00+0'
    AND device_id = -1
GROUP BY device_id
ORDER BY device_id, count(*) DESC
;

RESET enable_hashagg;


-- Unhashable grouping
SELECT (device_id % 4)::bit(4), sum(v0) FROM testtable GROUP BY 1 ORDER BY 1, 2;

-- Unsortable grouping
SELECT (device_id % 2)::text::xid, sum(v0) FROM testtable GROUP BY 1 ORDER BY 2;

SET enable_hashagg to OFF;
SELECT (device_id % 2)::text::xid, sum(v0) FROM testtable GROUP BY 1 ORDER BY 2;
RESET enable_hashagg;


-- GROUP BY with column equated to constant has different semantics than no
-- GROUP BY clause at all.
SELECT device_id, count(*), sum(v0) FROM testtable WHERE device_id = -1 GROUP BY device_id;

:PREFIX
SELECT device_id, count(*), sum(v0) FROM testtable WHERE device_id = -1 GROUP BY device_id;


-- Check chunk exclusion for index scans
SET enable_seqscan = OFF;

SELECT count(*), sum(v0), sum(v1), sum(v2), sum(v3) FROM testtable WHERE time >= '2000-01-09 00:00:00+0'::text::timestamptz AND time <= '2000-02-01 00:00:00+0'::text::timestamptz;

:PREFIX
SELECT count(*), sum(v0), sum(v1), sum(v2), sum(v3) FROM testtable WHERE time >= '2000-01-09 00:00:00+0'::text::timestamptz AND time <= '2000-02-01 00:00:00+0'::text::timestamptz;

RESET enable_seqscan;

-- Check Append Node under ChunkAppend
RESET enable_hashagg;
RESET timescaledb.enable_chunkwise_aggregation;

CREATE TABLE testtable2 (
  timecustom BIGINT NOT NULL,
  device_id TEXT NOT NULL,
  series_0 DOUBLE PRECISION NULL,
  series_1 DOUBLE PRECISION NULL,
  series_2 DOUBLE PRECISION NULL,
  series_bool BOOLEAN NULL
);

CREATE INDEX ON testtable2 (timeCustom DESC NULLS LAST, device_id);

SELECT * FROM create_hypertable('testtable2', 'timecustom', 'device_id', number_partitions => 2, chunk_time_interval=>_timescaledb_functions.interval_to_usec('1 month'));

INSERT INTO testtable2 VALUES
(1257894000000000000, 'dev1', 1.5, 1, 2, true),
(1257894000000000000, 'dev1', 1.5, 2, NULL, NULL),
(1257894000000001000, 'dev1', 2.5, 3, NULL, NULL),
(1257894001000000000, 'dev1', 3.5, 4, NULL, NULL),
(1257897600000000000, 'dev1', 4.5, 5, NULL, false),
(1257894002000000000, 'dev1', 5.5, 6, NULL, true),
(1257894002000000000, 'dev1', 5.5, 7, NULL, false);

INSERT INTO testtable2(timeCustom, device_id, series_0, series_1) VALUES
(1257987600000000000, 'dev1', 1.5, 1),
(1257987600000000000, 'dev1', 1.5, 2),
(1257894000000000000, 'dev2', 1.5, 1),
(1257894002000000000, 'dev1', 2.5, 3);

SELECT timeCustom t, min(series_0) FROM PUBLIC.testtable2 GROUP BY t ORDER BY t DESC NULLS LAST limit 2;

:PREFIX
SELECT timeCustom t, min(series_0) FROM PUBLIC.testtable2 GROUP BY t ORDER BY t DESC NULLS LAST limit 2;

-- Force parallel query
SET debug_parallel_query = 'on';
SET parallel_setup_cost = 0;
SET parallel_tuple_cost = 0;

SELECT timeCustom t, min(series_0) FROM PUBLIC.testtable2 GROUP BY t ORDER BY t DESC NULLS LAST limit 2;

:PREFIX
SELECT timeCustom t, min(series_0) FROM PUBLIC.testtable2 GROUP BY t ORDER BY t DESC NULLS LAST limit 2;

-- Test that we don't process groupingSets
:PREFIX
SELECT timeCustom t, min(series_0) FROM PUBLIC.testtable2 GROUP BY ROLLUP(t);

-- Check parallel fallback into a non-partial aggregation
SET timescaledb.enable_chunkwise_aggregation = OFF;
SET enable_hashagg = OFF;

SELECT timeCustom t, min(series_0) FROM PUBLIC.testtable2 GROUP BY t ORDER BY t DESC NULLS LAST limit 2;

:PREFIX
SELECT timeCustom t, min(series_0) FROM PUBLIC.testtable2 GROUP BY t ORDER BY t DESC NULLS LAST limit 2;

RESET timescaledb.enable_chunkwise_aggregation;
RESET enable_hashagg;

-- Test aggregation pushdown with MergeAppend node
CREATE TABLE merge_append_test (start_time timestamptz, sensor_id int, cluster varchar (253), cost_recommendation_memory numeric);
SELECT * FROM create_hypertable('merge_append_test', 'start_time');
CREATE INDEX merge_append_test_sensorid ON merge_append_test USING btree (start_time, sensor_id);

INSERT INTO merge_append_test
SELECT
    date_series,
    1,
    'production-1',
   random() * 100
   FROM generate_series('2023-10-01 00:00:00', '2023-12-01 00:00:00', INTERVAL '1 hour') AS date_series
;

INSERT INTO merge_append_test
SELECT
    date_series,
    sensor_id,
    'production-2',
   random() * 100
   FROM generate_series('2023-10-01 00:00:00', '2023-12-01 00:00:00', INTERVAL '1 hour') AS date_series,
generate_series(1, 100, 1) AS sensor_id
;

ANALYZE merge_append_test;

SET enable_seqscan = off;
SET random_page_cost = 0;
SET cpu_operator_cost = 0;
SET enable_hashagg = off;
RESET parallel_setup_cost;
RESET parallel_tuple_cost;
SET debug_parallel_query = 'off';

:PREFIX
SELECT
    start_time, sensor_id,
    SUM(cost_recommendation_memory)
FROM
    merge_append_test
WHERE
    start_time >= '2023-11-27 00:00:00Z'
    AND start_time <= '2023-12-01 00:00:00Z'
    AND sensor_id < 10
    AND CLUSTER = 'production-2'
GROUP BY
    1, 2;

RESET enable_seqscan;
RESET random_page_cost;
RESET cpu_operator_cost;
RESET enable_hashagg;

-- Chunkwise aggregation must account for the cost of sorting the per-chunk
-- partially aggregated results.
SET enable_seqscan = OFF;

CREATE TABLE sensor_readings(ts bigint NOT NULL, sensor_id bigint);
SELECT create_hypertable('sensor_readings', 'ts', chunk_time_interval => 1000);

INSERT INTO sensor_readings
SELECT g, g % 7 FROM generate_series(1, 3000) g;

VACUUM ANALYZE sensor_readings;

SELECT ts, sensor_id, count(*) FROM sensor_readings
GROUP BY ts, sensor_id ORDER BY ts, sensor_id LIMIT 5;

:PREFIX
SELECT ts, sensor_id, count(*) FROM sensor_readings
GROUP BY ts, sensor_id ORDER BY ts, sensor_id LIMIT 5;

SELECT ts, (sensor_id % 16)::bit(4), count(*) FROM sensor_readings
GROUP BY 1, 2 ORDER BY 1, 2 LIMIT 5;

:PREFIX
SELECT ts, (sensor_id % 16)::bit(4), count(*) FROM sensor_readings
GROUP BY 1, 2 ORDER BY 1, 2 LIMIT 5;

RESET enable_seqscan;

-- Chunkwise aggregation with a parallel-restricted aggregate expression
CREATE TABLE ticks(ts timestamptz NOT NULL, sym text NOT NULL);
SELECT create_hypertable('ticks', 'ts', chunk_time_interval => interval '1 day');

INSERT INTO ticks
SELECT t, s
FROM generate_series('2024-01-01 00:00+00'::timestamptz, '2024-01-03 23:59+00', '1 minute') t,
     unnest(ARRAY['A','B','C']) s;

VACUUM ANALYZE ticks;

SET parallel_setup_cost = 0;
SET parallel_tuple_cost = 0;
SET min_parallel_table_scan_size = 0;
SET max_parallel_workers_per_gather = 2;
SET parallel_leader_participation = on;

-- Strip SubPlan names since PG19 prints them differently
CREATE FUNCTION explain_subplan(query text) RETURNS SETOF text LANGUAGE plpgsql AS
$$
DECLARE
    line text;
BEGIN
    FOR line IN EXECUTE 'EXPLAIN (costs off) ' || query LOOP
        RETURN NEXT regexp_replace(line, 'SubPlan \S+', 'SubPlan');
    END LOOP;
END
$$;

SELECT explain_subplan($$
SELECT sym, count(*) FILTER (WHERE EXISTS (SELECT FROM ticks t2 WHERE t2.sym = t1.sym AND t2.ts = t1.ts - interval '1 minute'))
FROM ticks t1 GROUP BY sym
$$);

SELECT sym, count(*) FILTER (WHERE EXISTS (SELECT FROM ticks t2 WHERE t2.sym = t1.sym AND t2.ts = t1.ts - interval '1 minute'))
FROM ticks t1 GROUP BY sym ORDER BY sym;

RESET parallel_setup_cost;
RESET parallel_tuple_cost;
RESET min_parallel_table_scan_size;
SET max_parallel_workers_per_gather = 1;
SET parallel_leader_participation = off;
