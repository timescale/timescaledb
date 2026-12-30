-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

SET search_path TO public, _timescaledb_functions;
SET timezone TO 'America/Los_Angeles';

CREATE TABLE devices (
    id INTEGER,
    name TEXT
);

CREATE TABLE metrics (
    "time" TIMESTAMPTZ NOT NULL,
    device_id INTEGER,
    value FLOAT8
);

SELECT table_name FROM create_hypertable('metrics', 'time');

-- fixed bucket size
CREATE MATERIALIZED VIEW metrics_by_hour WITH (timescaledb.continuous) AS
SELECT time_bucket('1 hour', time) AS bucket, count(*)
FROM metrics
GROUP BY 1
WITH NO DATA;

-- variable bucket size
CREATE MATERIALIZED VIEW metrics_by_month WITH (timescaledb.continuous) AS
SELECT time_bucket('1 month', bucket) AS bucket, sum(count) AS count
FROM metrics_by_hour
GROUP BY 1
WITH NO DATA;

--
-- ERRORS
--

-- return NULL
SELECT * FROM cagg_validate_query(NULL);

-- nothing to parse
SELECT * FROM cagg_validate_query('');
SELECT * FROM cagg_validate_query('--');
SELECT * FROM cagg_validate_query(';');

-- syntax error
SELECT * FROM cagg_validate_query('blahh');
SELECT * FROM cagg_validate_query($$ SELECT time_bucket(blahh "time") FROM metrics GROUP BY 1 $$);
SELECT * FROM cagg_validate_query($$ SELECT time_bucket('1 hour' "time") FROM metrics GROUP BY $$);

-- multiple statements are not allowed
SELECT * FROM cagg_validate_query($$ SELECT 1; SELECT 2; $$);

-- only SELECT queries are allowed
SELECT * FROM cagg_validate_query($$ DELETE FROM pg_catalog.pg_class $$);
SELECT * FROM cagg_validate_query($$ UPDATE pg_catalog.pg_class SET relkind = 'r' $$);
SELECT * FROM cagg_validate_query($$ DELETE FROM pg_catalog.pg_class $$);
SELECT * FROM cagg_validate_query($$ VACUUM (ANALYZE) $$);

-- invalid queries
SELECT * FROM cagg_validate_query($$ SELECT 1 $$);
SELECT * FROM cagg_validate_query($$ SELECT 1 FROM pg_catalog.pg_class $$);
SELECT * FROM cagg_validate_query($$ SELECT relkind, count(*) FROM pg_catalog.pg_class GROUP BY 1 $$);

-- time_bucket with offset is not allowed
SELECT * FROM cagg_validate_query($$ SELECT time_bucket('1 hour', "time", "offset" => '-1 minute'::interval), count(*) FROM metrics GROUP BY 1 $$);

-- time_bucket with origin is not allowed
SELECT * FROM cagg_validate_query($$ SELECT time_bucket('1 hour', "time", origin => '2023-01-01'::timestamptz), count(*) FROM metrics GROUP BY 1 $$);

-- time_bucket with origin is not allowed
SELECT * FROM cagg_validate_query($$ SELECT time_bucket('1 hour', "time", origin => '2023-01-01'::timestamptz), count(*) FROM metrics GROUP BY 1 $$);

-- time_bucket_gapfill is not allowed
SELECT * FROM cagg_validate_query($$ SELECT time_bucket_gapfill('1 hour', "time"), count(*) FROM metrics GROUP BY 1 $$);

-- invalid join queries
SELECT * FROM cagg_validate_query($$ SELECT time_bucket('1 hour', a."time"), count(*) FROM metrics a, metrics b GROUP BY 1 $$);
SELECT * FROM cagg_validate_query($$ SELECT time_bucket('1 hour', "time"), count(*) FROM metrics, devices a, devices b GROUP BY 1 $$);
SELECT * FROM cagg_validate_query($$ SELECT time_bucket('1 hour', "time"), device_id, count(*) FROM metrics LEFT JOIN devices ON id = device_id GROUP BY 1, 2 $$);
SELECT * FROM cagg_validate_query($$ SELECT time_bucket('1 hour', "time"), device_id, count(*) FROM metrics JOIN devices ON id = device_id AND name = 'foo' GROUP BY 1, 2 $$);
SELECT * FROM cagg_validate_query($$ SELECT time_bucket('1 hour', "time"), device_id, count(*) FROM metrics JOIN devices ON id < device_id GROUP BY 1, 2 $$);

-- invalid caggs on caggs
SELECT * FROM cagg_validate_query($$ SELECT time_bucket('60 days', bucket) AS bucket, sum(count) AS count FROM metrics_by_month GROUP BY 1 $$);
SELECT * FROM cagg_validate_query($$ SELECT time_bucket('1 day 33 minutes', bucket) AS bucket, sum(count) AS count FROM metrics_by_hour GROUP BY 1 $$);

--
-- OK
--

-- valid join queries
SELECT * FROM cagg_validate_query($$ SELECT time_bucket('1 hour', "time"), device_id, count(*) FROM metrics JOIN devices ON id = device_id GROUP BY 1, 2 $$);
SELECT * FROM cagg_validate_query($$ SELECT time_bucket('1 hour', "time"), device_id, count(*) FROM metrics JOIN devices ON id = device_id WHERE devices.name = 'foo' GROUP BY 1, 2 $$);

-- valid queries
SELECT * FROM cagg_validate_query($$ SELECT time_bucket('1 hour', "time"), count(*) FROM metrics GROUP BY 1 $$);
SELECT * FROM cagg_validate_query($$ SELECT time_bucket('1 hour', "time", timezone => 'UTC'), count(*) FROM metrics GROUP BY 1 $$);
SELECT * FROM cagg_validate_query($$ SELECT time_bucket('1 hour', "time", timezone => 'UTC'), count(*) FROM metrics GROUP BY 1 HAVING count(*) > 1 $$);

-- caggs on caggs
SELECT * FROM cagg_validate_query($$ SELECT time_bucket('1 day', bucket) AS bucket, sum(count) AS count FROM metrics_by_hour GROUP BY 1 $$);
SELECT * FROM cagg_validate_query($$ SELECT time_bucket('1 month', bucket) AS bucket, sum(count) AS count FROM metrics_by_hour GROUP BY 1 $$);
SELECT * FROM cagg_validate_query($$ SELECT time_bucket('1 year', bucket) AS bucket, sum(count) AS count FROM metrics_by_month GROUP BY 1 $$);

--get grouping cols for cagg
SELECT _timescaledb_functions.cagg_get_grouping_columns('metrics_by_hour'::regclass);
SELECT _timescaledb_functions.cagg_get_grouping_columns('metrics_by_month'::regclass);

CREATE MATERIALIZED VIEW cagg_test_groupingcols
WITH( timescaledb.continuous ) AS
SELECT device_id, count(*), max(value),
       time_bucket('1 day'::interval, time) as bkt,
       min( value)
FROM
metrics
GROUP BY 4, 1 WITH NO DATA;
SELECT unnest(_timescaledb_functions.cagg_get_grouping_columns('cagg_test_groupingcols'::regclass));

--
-- Test bucket Oid recovery
--

SET timezone TO 'America/Los_Angeles';

CREATE TABLE timestamp_ht (
  time timestamp NOT NULL,
  value float
);

SELECT create_hypertable('timestamp_ht', 'time');

INSERT INTO timestamp_ht
  SELECT time, ceil(random() * 100)::int
    FROM generate_series('2000-01-01 0:00:00+0'::timestamptz,
                         '2000-01-01 23:59:59+0','1m') time;

CREATE MATERIALIZED VIEW temperature_4h
  WITH  (timescaledb.continuous) AS
  SELECT time_bucket('4 hour', time), avg(value)
    FROM timestamp_ht
    GROUP BY 1 ORDER BY 1;

CREATE TABLE timestamptz_ht (
  time timestamptz NOT NULL,
  value float
);

SELECT create_hypertable('timestamptz_ht', 'time');

INSERT INTO timestamptz_ht
  SELECT time, ceil(random() * 100)::int
    FROM generate_series('2000-01-01 0:00:00+0'::timestamptz,
                         '2000-01-01 23:59:59+0','1m') time;

CREATE MATERIALIZED VIEW temperature_tz_4h
  WITH  (timescaledb.continuous) AS
  SELECT time_bucket('4 hour', time), avg(value)
    FROM timestamptz_ht
    GROUP BY 1 ORDER BY 1;

CREATE MATERIALIZED VIEW temperature_tz_4h_ts
  WITH  (timescaledb.continuous) AS
  SELECT time_bucket('4 hour', time, 'Europe/Berlin'), avg(value)
    FROM timestamptz_ht
    GROUP BY 1 ORDER BY 1;

CREATE MATERIALIZED VIEW temperature_tz_4h_ts_origin
  WITH  (timescaledb.continuous) AS
  SELECT time_bucket('4 hour', time, timezone => 'Europe/Berlin', origin => '2001-01-01'::timestamptz), avg(value)
    FROM timestamptz_ht
    GROUP BY 1 ORDER BY 1;

CREATE MATERIALIZED VIEW temperature_tz_4h_ts_offset
  WITH  (timescaledb.continuous) AS
  SELECT time_bucket('4 hour', time, timezone => 'Europe/Berlin', "offset" => '1 hour'::interval), avg(value)
    FROM timestamptz_ht
    GROUP BY 1 ORDER BY 1;

CREATE TABLE integer_ht(a integer, b integer, c integer);
SELECT table_name FROM create_hypertable('integer_ht', 'a', chunk_time_interval=> 10);

CREATE OR REPLACE FUNCTION integer_now_integer_ht() returns int LANGUAGE SQL STABLE as $$ SELECT coalesce(max(a), 0) FROM integer_ht $$;
SELECT set_integer_now_func('integer_ht', 'integer_now_integer_ht');

CREATE MATERIALIZED VIEW integer_ht_cagg
  WITH (timescaledb.continuous) AS
  SELECT time_bucket(1, a) AS bucket, a, count(b)
     FROM integer_ht
     GROUP BY bucket, a;

CREATE MATERIALIZED VIEW integer_ht_cagg_offset
  WITH (timescaledb.continuous) AS
  SELECT time_bucket(1, a, "offset" => 10) AS bucket, a, count(b)
     FROM integer_ht
     GROUP BY bucket, a;

-- Get the bucket Oids
SELECT user_view_name, bf.bucket_func
FROM _timescaledb_catalog.continuous_agg, LATERAL _timescaledb_functions.cagg_get_bucket_function_info(mat_hypertable_id) AS bf
WHERE user_view_name IN
  ('temperature_4h', 'temperature_tz_4h', 'temperature_tz_4h_ts', 'temperature_tz_4h_ts_origin', 'temperature_tz_4h_ts_offset', 'integer_ht_cagg', 'integer_ht_cagg_offset')
ORDER BY user_view_name;

-- Get all bucket function information
SELECT user_view_name, bf.*
FROM _timescaledb_catalog.continuous_agg, LATERAL _timescaledb_functions.cagg_get_bucket_function_info(mat_hypertable_id) AS bf
WHERE user_view_name IN
  ('temperature_4h', 'temperature_tz_4h', 'temperature_tz_4h_ts', 'temperature_tz_4h_ts_origin', 'temperature_tz_4h_ts_offset', 'integer_ht_cagg', 'integer_ht_cagg_offset')
ORDER BY user_view_name;

-- Valid multiple time_bucket usage on view definition
CREATE MATERIALIZED VIEW temperature_tz_4h_2
WITH  (timescaledb.continuous) AS
SELECT (time_bucket('4 hour', time) at time zone 'utc')::date, avg(value)
FROM timestamptz_ht
GROUP BY time_bucket('4 hour', time)
ORDER BY 1
WITH NO DATA;

SELECT user_view_name, bf.bucket_func
FROM _timescaledb_catalog.continuous_agg, LATERAL _timescaledb_functions.cagg_get_bucket_function_info(mat_hypertable_id) AS bf
WHERE user_view_name = 'temperature_tz_4h_2'
ORDER BY user_view_name;

-- Corrupt the direct view definition
\c :TEST_DBNAME :ROLE_SUPERUSER

SELECT direct_view_schema, direct_view_name
FROM _timescaledb_catalog.continuous_agg
WHERE user_view_name = 'temperature_tz_4h_2' \gset

CREATE OR REPLACE VIEW :direct_view_schema.:direct_view_name AS
SELECT NULL::date AS timezone, NULL::FLOAT8 AS avg;

\set ON_ERROR_STOP 0
-- Should error because there's no time_bucket function on the view definition
SELECT user_view_name, bf.bucket_func
FROM _timescaledb_catalog.continuous_agg, LATERAL _timescaledb_functions.cagg_get_bucket_function_info(mat_hypertable_id) AS bf
WHERE user_view_name = 'temperature_tz_4h_2'
ORDER BY user_view_name;
\set ON_ERROR_STOP 1

-- Group by another function to make sure it will be ignored
CREATE FUNCTION skip() RETURNS INTEGER AS $$ SELECT 1; $$ IMMUTABLE LANGUAGE SQL;

CREATE MATERIALIZED VIEW temperature_tz_4h_3
WITH  (timescaledb.continuous) AS
SELECT skip(), time_bucket('4 hour', time), avg(value)
FROM timestamptz_ht
GROUP BY 1, 2
ORDER BY 1
WITH NO DATA;

SELECT user_view_name, bf.bucket_func
FROM _timescaledb_catalog.continuous_agg, LATERAL _timescaledb_functions.cagg_get_bucket_function_info(mat_hypertable_id) AS bf
WHERE user_view_name = 'temperature_tz_4h_3'
ORDER BY user_view_name;

-- SELECT INTO is a utility statement and must be rejected
SELECT * FROM _timescaledb_functions.cagg_validate_query($$ SELECT 1 INTO t $$);

-- Missing SELECT permission on the hypertable must be an error, not a crash.
-- Discard caches during the call so the error is raised after the hypertable
-- cache was invalidated. Only builds with assertions allow this, other builds
-- run the query with normal caching.
SELECT set_config('debug_discard_caches',
                  CASE WHEN max_val::int > 0 THEN '1' ELSE '0' END, false) IS NOT NULL AS discard_caches
FROM pg_settings WHERE name = 'debug_discard_caches';
SET ROLE :ROLE_DEFAULT_PERM_USER_2;
SELECT * FROM _timescaledb_functions.cagg_validate_query($$ SELECT time_bucket('4 hour', time), avg(value) FROM timestamptz_ht GROUP BY 1 $$);
RESET ROLE;
RESET debug_discard_caches;

-- Partial view redefined without GROUP BY must be an error, not a crash
SET ROLE :ROLE_DEFAULT_PERM_USER_2;
CREATE TABLE groupingcols_ht (time timestamptz NOT NULL, value float);
SELECT table_name FROM create_hypertable('groupingcols_ht', 'time');
CREATE MATERIALIZED VIEW groupingcols_cagg
WITH (timescaledb.continuous) AS
SELECT time_bucket('4 hour', time) AS bucket, max(value) AS maxval
FROM groupingcols_ht
GROUP BY 1
WITH NO DATA;
DO $$
DECLARE
  v record;
BEGIN
  SELECT partial_view_schema, partial_view_name INTO v
  FROM _timescaledb_catalog.continuous_agg WHERE user_view_name = 'groupingcols_cagg';
  EXECUTE pg_catalog.format('CREATE OR REPLACE RULE "_RETURN" AS ON SELECT TO %I.%I DO INSTEAD SELECT time_bucket(''4 hour'', time) AS bucket, value AS maxval FROM groupingcols_ht',
    v.partial_view_schema, v.partial_view_name);
END
$$;
\set ON_ERROR_STOP 0
SELECT _timescaledb_functions.cagg_get_grouping_columns('groupingcols_cagg'::regclass);
\set ON_ERROR_STOP 1
RESET ROLE;

-- Errors raised by user code during validation must not leak backend state
CREATE FUNCTION validate_fail_check(int) RETURNS bool LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'check failed'; END $$;
CREATE DOMAIN validate_fail_dom AS int CHECK (validate_fail_check(VALUE));
SELECT * FROM _timescaledb_functions.cagg_validate_query($$ SELECT '{1}'::validate_fail_dom[] $$);
CREATE FUNCTION validate_in_plpgsql() RETURNS text LANGUAGE plpgsql AS $$
DECLARE
  r record;
BEGIN
  SELECT * INTO r FROM _timescaledb_functions.cagg_validate_query($q$ SELECT '{1}'::validate_fail_dom[] $q$);
  PERFORM 1;
  RETURN r.error_message;
END
$$;
SELECT validate_in_plpgsql();
CREATE TABLE validate_parent (id int PRIMARY KEY);
CREATE TABLE validate_child (id int REFERENCES validate_parent(id), msg text);
\set ON_ERROR_STOP 0
INSERT INTO validate_child
SELECT 1, (SELECT error_message FROM _timescaledb_functions.cagg_validate_query($$ SELECT '{1}'::validate_fail_dom[] $$));
\set ON_ERROR_STOP 1
SELECT count(*) FROM validate_child;
DROP TABLE validate_child, validate_parent;
-- Statement timeout during validation must not be swallowed
CREATE FUNCTION validate_sleep_check(int) RETURNS bool LANGUAGE sql AS $$ SELECT pg_sleep(10) IS NULL $$;
CREATE DOMAIN validate_sleep_dom AS int CHECK (validate_sleep_check(VALUE));
SET statement_timeout = '100ms';
\set ON_ERROR_STOP 0
SELECT * FROM _timescaledb_functions.cagg_validate_query($$ SELECT '{1}'::validate_sleep_dom[] $$);
\set ON_ERROR_STOP 1
RESET statement_timeout;
DROP DOMAIN validate_sleep_dom;
DROP FUNCTION validate_sleep_check(int);
DROP FUNCTION validate_in_plpgsql();
DROP DOMAIN validate_fail_dom;
DROP FUNCTION validate_fail_check(int);

-- Bucket arguments are evaluated as the owner of the continuous aggregate
CREATE SCHEMA cagg_owner_schema AUTHORIZATION :ROLE_DEFAULT_PERM_USER;
SET ROLE :ROLE_DEFAULT_PERM_USER;
CREATE TABLE cagg_owner_schema.ht(time timestamptz NOT NULL, value float8);
SELECT table_name FROM create_hypertable('cagg_owner_schema.ht', 'time');
CREATE FUNCTION cagg_owner_schema.offset_fn() RETURNS interval AS $$
BEGIN
  RAISE NOTICE 'offset_fn called as %', current_user;
  RETURN '1 hour'::interval;
END
$$ LANGUAGE plpgsql IMMUTABLE;
CREATE MATERIALIZED VIEW cagg_owner_schema.cagg WITH (timescaledb.continuous) AS
SELECT time_bucket('1 day', time, "offset" => cagg_owner_schema.offset_fn()) AS bucket, avg(value)
FROM cagg_owner_schema.ht GROUP BY 1 WITH NO DATA;
RESET ROLE;

SELECT bf.bucket_width, bf.bucket_offset
FROM _timescaledb_catalog.continuous_agg, LATERAL _timescaledb_functions.cagg_get_bucket_function_info(mat_hypertable_id) AS bf
WHERE user_view_name = 'cagg';
ALTER MATERIALIZED VIEW cagg_owner_schema.cagg SET (timescaledb.materialized_only = false);
