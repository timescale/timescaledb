-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

-- disable background workers to make results reproducible
\c :TEST_DBNAME :ROLE_SUPERUSER
SELECT _timescaledb_functions.stop_background_workers();
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER

SET timezone TO 'America/Los_Angeles';

\set PREFIX 'EXPLAIN (analyze, buffers off, costs off, timing off, summary off)'

CREATE TABLE metrics(f1 int, f2 int, time timestamptz NOT NULL, device_id int, value float);
SELECT create_hypertable('metrics','time');
ALTER TABLE metrics DROP COLUMN f1;

INSERT INTO metrics(time, device_id, value) SELECT '2000-01-01'::timestamptz, device_id, 0.5 FROM generate_series(1,3) g(device_id);

--
-- test switching continuous agg view between different modes
--

-- check default view for new continuous aggregate
CREATE MATERIALIZED VIEW metrics_summary
  WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
  SELECT time_bucket('1d',time), avg(value) FROM metrics GROUP BY 1 WITH NO DATA;

ALTER TABLE metrics DROP COLUMN f2;

-- this should be union view
SELECT user_view_name, materialized_only FROM _timescaledb_catalog.continuous_agg WHERE user_view_name='metrics_summary';
SELECT pg_get_viewdef('metrics_summary',true);
SELECT time_bucket,avg FROM metrics_summary ORDER BY 1;

-- downgrade view to non-union view
ALTER MATERIALIZED VIEW metrics_summary SET (timescaledb.materialized_only=true);
-- this should be view without union
SELECT user_view_name, materialized_only FROM _timescaledb_catalog.continuous_agg WHERE user_view_name='metrics_summary';
SELECT pg_get_viewdef('metrics_summary',true);
SELECT time_bucket,avg FROM metrics_summary ORDER BY 1;

-- upgrade view to union view again
ALTER MATERIALIZED VIEW metrics_summary SET (timescaledb.materialized_only=false);
-- this should be union view
SELECT user_view_name, materialized_only FROM _timescaledb_catalog.continuous_agg WHERE user_view_name='metrics_summary';
SELECT pg_get_viewdef('metrics_summary',true);
SELECT time_bucket,avg FROM metrics_summary ORDER BY 1;

-- try upgrade view to union view that is already union view
ALTER MATERIALIZED VIEW metrics_summary SET (timescaledb.materialized_only=false);
-- this should be union view
SELECT user_view_name, materialized_only FROM _timescaledb_catalog.continuous_agg WHERE user_view_name='metrics_summary';
SELECT pg_get_viewdef('metrics_summary',true);
SELECT time_bucket,avg FROM metrics_summary ORDER BY 1;

-- refresh
CALL refresh_continuous_aggregate('metrics_summary', NULL, NULL);
-- result should not change after refresh for union view
SELECT time_bucket,avg FROM metrics_summary ORDER BY 1;

-- downgrade view to non-union view
ALTER MATERIALIZED VIEW metrics_summary SET (timescaledb.materialized_only=true);
-- this should be view without union
SELECT user_view_name, materialized_only FROM _timescaledb_catalog.continuous_agg WHERE user_view_name='metrics_summary';
SELECT pg_get_viewdef('metrics_summary',true);
-- view should have results now after refresh
SELECT time_bucket,avg FROM metrics_summary ORDER BY 1;

DROP MATERIALIZED VIEW metrics_summary;

-- check default view for new continuous aggregate with materialized_only to true
CREATE MATERIALIZED VIEW metrics_summary
  WITH (timescaledb.continuous, timescaledb.materialized_only=true)
AS
  SELECT time_bucket('1d',time), avg(value) FROM metrics GROUP BY 1 WITH NO DATA;

-- this should be view without union
SELECT user_view_name, materialized_only FROM _timescaledb_catalog.continuous_agg WHERE user_view_name='metrics_summary';
SELECT pg_get_viewdef('metrics_summary',true);
SELECT time_bucket,avg FROM metrics_summary ORDER BY 1;

-- upgrade view to union view
ALTER MATERIALIZED VIEW metrics_summary SET (timescaledb.materialized_only=false);
-- this should be union view
SELECT user_view_name, materialized_only FROM _timescaledb_catalog.continuous_agg WHERE user_view_name='metrics_summary';
SELECT pg_get_viewdef('metrics_summary',true);
SELECT time_bucket,avg FROM metrics_summary ORDER BY 1;

-- downgrade view to non-union view
ALTER MATERIALIZED VIEW metrics_summary SET (timescaledb.materialized_only=true);
-- this should be view without union
SELECT user_view_name, materialized_only FROM _timescaledb_catalog.continuous_agg WHERE user_view_name='metrics_summary';
SELECT pg_get_viewdef('metrics_summary',true);
SELECT time_bucket,avg FROM metrics_summary ORDER BY 1;

DROP MATERIALIZED VIEW metrics_summary;

--
-- test queries on union view
--

CREATE MATERIALIZED VIEW metrics_summary
  WITH (timescaledb.continuous, timescaledb.materialized_only=true)
AS
  SELECT time_bucket('1d',time), avg(value) FROM metrics GROUP BY 1 WITH NO DATA;

-- should be marked as materialized_only in catalog
SELECT user_view_name, materialized_only FROM _timescaledb_catalog.continuous_agg WHERE user_view_name='metrics_summary';

-- query should not have results since cagg is materialized only and no refresh has happened yet
SELECT time_bucket,avg FROM metrics_summary ORDER BY 1;

ALTER MATERIALIZED VIEW metrics_summary SET (timescaledb.materialized_only=false);

-- after switch to union view all results should be returned
SELECT time_bucket,avg FROM metrics_summary ORDER BY 1;

CALL refresh_continuous_aggregate('metrics_summary', NULL, NULL);
ALTER MATERIALIZED VIEW metrics_summary SET (timescaledb.materialized_only=true);

-- materialized only view should return data now too because refresh has happened
SELECT time_bucket,avg FROM metrics_summary ORDER BY 1;

-- add some more data
INSERT INTO metrics(time, device_id, value) SELECT '2000-02-01'::timestamptz, device_id, device_id/10.0 FROM generate_series(1,3) g(device_id);

-- materialized only view should not have new data yet
SELECT time_bucket,avg FROM metrics_summary ORDER BY 1;

-- but union view should
ALTER MATERIALIZED VIEW metrics_summary SET (timescaledb.materialized_only=false);
SELECT time_bucket,avg FROM metrics_summary ORDER BY 1;

-- and after refresh non union view should have new data too
CALL refresh_continuous_aggregate('metrics_summary', NULL, '2000-01-30');
ALTER MATERIALIZED VIEW metrics_summary SET (timescaledb.materialized_only=true);
SELECT time_bucket,avg FROM metrics_summary ORDER BY 1;

-- hardcoding now to 50 will lead to 30 watermark
CREATE OR REPLACE FUNCTION boundary_test_int_now()
  RETURNS INT LANGUAGE SQL STABLE AS
$BODY$
  SELECT 50;
$BODY$;

-- test watermark interaction with just in time aggregates
CREATE TABLE boundary_test(time int, value float);
SELECT create_hypertable('boundary_test','time',chunk_time_interval:=10);

SELECT set_integer_now_func('boundary_test','boundary_test_int_now');

CREATE MATERIALIZED VIEW boundary_view
  WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
  SELECT time_bucket(10,time), avg(value) FROM boundary_test GROUP BY 1 WITH NO DATA;

INSERT INTO boundary_test SELECT i, i*10 FROM generate_series(10,40,10) AS g(i);

SELECT mat_hypertable_id AS boundary_view_id
FROM _timescaledb_catalog.continuous_agg
WHERE user_view_name = 'boundary_view' \gset

-- watermark should be NULL
SELECT _timescaledb_functions.cagg_watermark(:boundary_view_id);

-- first UNION child should have no rows because no materialization has happened yet and 2nd child should have 4 rows
:PREFIX SELECT * FROM boundary_view;

-- result should have 4 rows
SELECT * FROM boundary_view ORDER BY time_bucket;

-- Refresh up to 30 to leave some unmaterialized data at the head and
-- thus have something to union.
CALL refresh_continuous_aggregate('boundary_view', NULL, 30);

-- watermark should be 30
SELECT _timescaledb_functions.cagg_watermark(:boundary_view_id);

-- both sides of the UNION should return 2 rows
:PREFIX SELECT * FROM boundary_view;

-- result should have 4 rows
SELECT * FROM boundary_view ORDER BY time_bucket;

---- TEST union view with WHERE, GROUP BY and HAVING clause ----
create table ht_intdata (a integer, b integer, c integer);
select table_name FROM create_hypertable('ht_intdata', 'a', chunk_time_interval=> 10);

INSERT into ht_intdata values( 3 , 16 , 20);
INSERT into ht_intdata values( 1 , 10 , 20);
INSERT into ht_intdata values( 1 , 11 , 20);
INSERT into ht_intdata values( 1 , 12 , 20);
INSERT into ht_intdata values( 1 , 13 , 20);
INSERT into ht_intdata values( 1 , 14 , 20);
INSERT into ht_intdata values( 2 , 14 , 20);
INSERT into ht_intdata values( 2 , 15 , 20);
INSERT into ht_intdata values( 2 , 16 , 20);
INSERT into ht_intdata values( 20 , 16 , 20);
INSERT into ht_intdata values( 20 , 26 , 20);
INSERT into ht_intdata values( 20 , 16 , 20);
INSERT into ht_intdata values( 21 , 15 , 30);
INSERT into ht_intdata values( 21 , 15 , 30);
INSERT into ht_intdata values( 21 , 15 , 30);

CREATE OR REPLACE FUNCTION integer_now_ht_intdata() returns int LANGUAGE SQL STABLE as $$ SELECT coalesce(max(a), 0) FROM ht_intdata $$;
SELECT set_integer_now_func('ht_intdata', 'integer_now_ht_intdata');


CREATE MATERIALIZED VIEW mat_m1(a, countb, sumbc, spreadcb, avgc)
WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
SELECT time_bucket(1, a), count(*), sum(b+c), max(c)-min(b), avg(c)::int
FROM ht_intdata
WHERE b < 16
GROUP BY time_bucket(1, a)
HAVING sum(c) > 50 WITH NO DATA;

-- Do partial refresh to have something to union
CALL refresh_continuous_aggregate('mat_m1', NULL, 11);

--results from real time cont.agg and direct query should match
SELECT time_bucket(1, a), count(*), sum(b+c), max(c)-min(b), avg(c)::int
FROM ht_intdata
WHERE b < 16
GROUP BY time_bucket(1, a)
HAVING sum(c) > 50
ORDER BY 1;

SELECT * FROM mat_m1 ORDER BY 1;

--verify that materialized only doesn't have rows with a> 20
ALTER MATERIALIZED VIEW mat_m1 SET(timescaledb.materialized_only = true);
SELECT * FROM mat_m1 ORDER BY 1;

--again revert the view to include real time aggregates
ALTER MATERIALIZED VIEW mat_m1 SET(timescaledb.materialized_only = false);
INSERT into ht_intdata values( 31 , 15 , 30);
INSERT into ht_intdata values( 31 , 14 , 70);
--cagg was not refreshed, should include all rows
SELECT * FROM mat_m1 ORDER BY 1;
CALL refresh_continuous_aggregate('mat_m1', NULL, NULL);
SELECT * FROM mat_m1 ORDER BY 1;
--the selects against mat_m1 before and after refresh should match this query
SELECT time_bucket(1, a), count(*), sum(b+c), max(c)-min(b), avg(c)::int
FROM ht_intdata
WHERE b < 16
GROUP BY time_bucket(1, a)
HAVING sum(c) > 50
ORDER BY 1;

DROP MATERIALIZED VIEW mat_m1;

--- TEST union view with multiple WHERE and HAVING clauses
CREATE MATERIALIZED VIEW mat_m1
WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
SELECT time_bucket(5, a), sum(b+c)
FROM ht_intdata
WHERE b < 16 and c > 20
GROUP BY time_bucket(5, a)
HAVING sum(c) > 50 and avg(b)::int > 12  WITH NO DATA;

INSERT into ht_intdata values( 42 , 15 , 80);
INSERT into ht_intdata values( 42 , 15 , 18);
INSERT into ht_intdata values( 41 , 18 , 21);

-- Do partial refresh so that we leave data to UNION
CALL refresh_continuous_aggregate('mat_m1', NULL, 25);

SELECT mat_hypertable_id AS mat_m1_id
FROM _timescaledb_catalog.continuous_agg
WHERE user_view_name = 'mat_m1' \gset

-- Show the new watermark
SELECT _timescaledb_functions.cagg_watermark(:mat_m1_id);

-- Data inserted after refresh and after cagg_watermark should be
-- reflected in the real-time aggregation
INSERT into ht_intdata VALUES (34, 13, 65), (26, 12, 78), (28, 9, 32);

--view and direct query should return same results
SELECT * from mat_m1 ORDER BY 1;
SELECT time_bucket(5, a), sum(b+c)
FROM ht_intdata
WHERE b < 16 and c > 20
GROUP BY time_bucket(5, a)
HAVING sum(c) > 50 and avg(b)::int > 12
ORDER by 1;

-- plan output
:PREFIX SELECT * FROM mat_m1 ORDER BY 1;

-- Test caggs with different time types
CREATE TABLE smallint_table (time smallint, value int);
CREATE TABLE int_table (time int, value int);
CREATE TABLE bigint_table (time bigint, value int);
CREATE TABLE date_table (time date, value int);
CREATE TABLE timestamp_table (time timestamp, value int);
CREATE TABLE timestamptz_table (time timestamptz, value int);

SELECT create_hypertable('smallint_table', 'time', chunk_time_interval=>20);
SELECT create_hypertable('int_table', 'time', chunk_time_interval=>20);
SELECT create_hypertable('bigint_table', 'time', chunk_time_interval=>20);
SELECT create_hypertable('date_table', 'time');
SELECT create_hypertable('timestamp_table', 'time');
SELECT create_hypertable('timestamptz_table', 'time');

CREATE OR REPLACE FUNCTION smallint_now()
RETURNS smallint LANGUAGE SQL STABLE AS
$$
    SELECT coalesce(max(time), 0)::smallint
    FROM smallint_table
$$;
CREATE OR REPLACE FUNCTION int_now()
RETURNS int LANGUAGE SQL STABLE AS
$$
    SELECT coalesce(max(time), 0)
    FROM int_table
$$;
CREATE OR REPLACE FUNCTION bigint_now()
RETURNS bigint LANGUAGE SQL STABLE AS
$$
    SELECT coalesce(max(time), 0)::bigint
    FROM bigint_table
$$;

SELECT set_integer_now_func('smallint_table', 'smallint_now');
SELECT set_integer_now_func('int_table', 'int_now');
SELECT set_integer_now_func('bigint_table', 'bigint_now');

CREATE MATERIALIZED VIEW smallint_agg
WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
SELECT time_bucket(SMALLINT '10', time) AS bucket, avg(value)
FROM smallint_table
GROUP BY 1 WITH NO DATA;

CREATE MATERIALIZED VIEW int_agg
WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
SELECT time_bucket(5, time) AS bucket, avg(value)
FROM int_table
GROUP BY 1 WITH NO DATA;

CREATE MATERIALIZED VIEW bigint_agg
WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
SELECT time_bucket(BIGINT '10', time) AS bucket, avg(value)
FROM bigint_table
GROUP BY 1 WITH NO DATA;

CREATE MATERIALIZED VIEW date_agg
WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
SELECT time_bucket('2 days', time) AS bucket, avg(value)
FROM date_table
GROUP BY 1 WITH NO DATA;

CREATE MATERIALIZED VIEW timestamp_agg
WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
SELECT time_bucket('2 days', time) AS bucket, avg(value)
FROM timestamp_table
GROUP BY 1 WITH NO DATA;

CREATE MATERIALIZED VIEW timestamptz_agg
WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
SELECT time_bucket('2 days', time) AS bucket, avg(value)
FROM timestamptz_table
GROUP BY 1 WITH NO DATA;

-- Refresh first without data
CALL refresh_continuous_aggregate('int_agg', NULL, NULL);
CALL refresh_continuous_aggregate('smallint_agg', NULL, NULL);
CALL refresh_continuous_aggregate('bigint_agg', NULL, NULL);
CALL refresh_continuous_aggregate('date_agg', NULL, NULL);
CALL refresh_continuous_aggregate('timestamp_agg', NULL, NULL);
CALL refresh_continuous_aggregate('timestamptz_agg', NULL, NULL);

-- Watermarks at min for the above caggs:
SELECT
  user_view_name,
  _timescaledb_functions.cagg_watermark(mat_hypertable_id),
  _timescaledb_functions.cagg_watermark_materialized(mat_hypertable_id),
  _timescaledb_functions.cagg_watermark(mat_hypertable_id) = _timescaledb_functions.cagg_watermark_materialized(mat_hypertable_id) AS is_equal
FROM _timescaledb_catalog.continuous_agg
NATURAL JOIN _timescaledb_catalog.continuous_aggs_watermark
ORDER BY 1, 2, 3;

INSERT INTO smallint_table VALUES (1, 1), (2, 2), (6, 6), (8, 8), (19, 19);
INSERT INTO int_table VALUES (1, 1), (2, 2), (6, 6), (8, 8), (19, 19);
INSERT INTO bigint_table VALUES (1, 1), (2, 2), (6, 6), (8, 8), (19, 19);
INSERT INTO date_table VALUES ('2020-01-01', 1), ('2020-01-02', 2), ('2020-01-06', 6), ('2020-01-08', 8);
INSERT INTO timestamp_table VALUES ('2020-01-01', 1), ('2020-01-02', 2), ('2020-01-06', 6), ('2020-01-08', 8);
INSERT INTO timestamptz_table VALUES ('2020-01-01', 1), ('2020-01-02', 2), ('2020-01-06', 6), ('2020-01-08', 8);

-- Refresh to move the watermarks
CALL refresh_continuous_aggregate('int_agg', NULL, NULL);
CALL refresh_continuous_aggregate('smallint_agg', NULL, NULL);
CALL refresh_continuous_aggregate('bigint_agg', NULL, NULL);
CALL refresh_continuous_aggregate('date_agg', NULL, NULL);
CALL refresh_continuous_aggregate('timestamp_agg', NULL, NULL);
CALL refresh_continuous_aggregate('timestamptz_agg', NULL, NULL);

-- Watermarks should reflect the new materializations
SELECT user_view_name, _timescaledb_functions.cagg_watermark(mat_hypertable_id)
FROM _timescaledb_catalog.continuous_agg
ORDER BY 1,2;

-- Test overflow of valid ranges by inserting values close to the max
-- supported time values. Adding one bucket to these values overflow
-- the valid time ranges so the watermark should end up at the end of
-- valid range for the type.
INSERT INTO smallint_table VALUES (32765, 1);
INSERT INTO int_table VALUES (2147483645, 1);
INSERT INTO bigint_table VALUES (9223372036854775804, 1);
INSERT INTO date_table VALUES ('294247-01-01', 1);
INSERT INTO timestamp_table VALUES ('294247-01-01 00:00:00-00', 1);
INSERT INTO timestamptz_table VALUES ('294247-01-01 00:00:00-00', 1);

CALL refresh_continuous_aggregate('int_agg', NULL, NULL);
CALL refresh_continuous_aggregate('smallint_agg', NULL, NULL);
CALL refresh_continuous_aggregate('bigint_agg', NULL, NULL);
CALL refresh_continuous_aggregate('date_agg', NULL, NULL);
CALL refresh_continuous_aggregate('timestamp_agg', NULL, NULL);
CALL refresh_continuous_aggregate('timestamptz_agg', NULL, NULL);

-- Watermarks after refresh should be at the end of the valid range for
-- the time type
SELECT user_view_name, _timescaledb_functions.cagg_watermark(mat_hypertable_id)
FROM _timescaledb_catalog.continuous_agg
ORDER BY 1,2;

-- Querying the aggs should work even when fully materialized
SELECT * FROM smallint_agg
ORDER BY 1,2;

SELECT * FROM int_agg
ORDER BY 1,2;

SELECT * FROM bigint_agg
ORDER BY 1,2;

SELECT * FROM date_agg
ORDER BY 1,2;

SELECT * FROM timestamp_agg
ORDER BY 1,2;

SELECT * FROM timestamptz_agg
ORDER BY 1,2;

\set ON_ERROR_STOP 0
-------------------------------------
-- Test invalid inputs for cagg_watermark
-------------------------------------
-- Non-existing materialized hypertable
SELECT _timescaledb_functions.cagg_watermark(100);
-- NULL hypertable ID. Function is STRICT, so does nothing:
SELECT _timescaledb_functions.cagg_watermark(NULL);
\set ON_ERROR_STOP 1

-- TEST Remove stored watermark, so query and refresh should error
-- first generate some invalidations so that refresh will have to do something
-- then remove the watermark
INSERT INTO smallint_table VALUES (1, 1);
INSERT INTO int_table VALUES (1, 1);
INSERT INTO bigint_table VALUES (1, 1);
INSERT INTO date_table VALUES ('2000-01-01', 1);
INSERT INTO timestamp_table VALUES ('2000-01-01 00:00:00-00', 1);
INSERT INTO timestamptz_table VALUES ('2000-01-01 00:00:00-00', 1);
\c :TEST_DBNAME :ROLE_SUPERUSER
DELETE FROM _timescaledb_catalog.continuous_aggs_watermark;

\set ON_ERROR_STOP 0
SELECT * FROM smallint_agg
ORDER BY 1,2;

SELECT * FROM int_agg
ORDER BY 1,2;

SELECT * FROM bigint_agg
ORDER BY 1,2;

SELECT * FROM date_agg
ORDER BY 1,2;

SELECT * FROM timestamp_agg
ORDER BY 1,2;

SELECT * FROM timestamptz_agg
ORDER BY 1,2;

CALL refresh_continuous_aggregate('int_agg', NULL, NULL);
CALL refresh_continuous_aggregate('smallint_agg', NULL, NULL);
CALL refresh_continuous_aggregate('bigint_agg', NULL, NULL);
CALL refresh_continuous_aggregate('date_agg', NULL, NULL);
CALL refresh_continuous_aggregate('timestamp_agg', NULL, NULL);
CALL refresh_continuous_aggregate('timestamptz_agg', NULL, NULL);
\set ON_ERROR_STOP 1

-- Fix all continuous aggregates inserting materialized watermark into the metadata table
-- Fix by removing materialization_ranges from previous forced failure
INSERT INTO _timescaledb_catalog.continuous_aggs_watermark (mat_hypertable_id, watermark)
SELECT a.mat_hypertable_id, _timescaledb_functions.cagg_watermark_materialized(a.mat_hypertable_id)
FROM _timescaledb_catalog.continuous_agg a
LEFT JOIN _timescaledb_catalog.continuous_aggs_watermark b ON b.mat_hypertable_id = a.mat_hypertable_id
WHERE b.mat_hypertable_id IS NULL
ORDER BY 1;
TRUNCATE TABLE _timescaledb_catalog.continuous_aggs_materialization_ranges;

SELECT * FROM smallint_agg
ORDER BY 1,2;

SELECT * FROM int_agg
ORDER BY 1,2;

SELECT * FROM bigint_agg
ORDER BY 1,2;

SELECT * FROM date_agg
ORDER BY 1,2;

SELECT * FROM timestamp_agg
ORDER BY 1,2;

SELECT * FROM timestamptz_agg
ORDER BY 1,2;

CALL refresh_continuous_aggregate('int_agg', NULL, NULL);
CALL refresh_continuous_aggregate('smallint_agg', NULL, NULL);
CALL refresh_continuous_aggregate('bigint_agg', NULL, NULL);
CALL refresh_continuous_aggregate('date_agg', NULL, NULL);
CALL refresh_continuous_aggregate('timestamp_agg', NULL, NULL);
CALL refresh_continuous_aggregate('timestamptz_agg', NULL, NULL);
