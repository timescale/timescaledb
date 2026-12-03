-- This file and its contents are licensed under the Apache License 2.0.
-- Please see the included NOTICE for copyright information and
-- LICENSE-APACHE for a copy of the license.

-- Test qual filtering optimization (timescaledb.enable_qual_filtering).
-- When a chunk is fully covered by the query's dimension restrictions,
-- the planner can remove redundant quals from that chunk's scan.

CREATE TABLE qual_filter_tz(
    id serial,
    ts timestamptz NOT NULL
);

SELECT create_hypertable('qual_filter_tz', 'ts',
    chunk_time_interval => INTERVAL '7 days');

INSERT INTO qual_filter_tz(ts)
SELECT generate_series(
    '2026-01-01 00:00:00+00'::timestamptz,
    '2026-03-10 00:00:00+00'::timestamptz,
    '1 day'::interval
);

-- Without ::date cast (same-type comparison, immutable).
SELECT count(*) FROM qual_filter_tz
WHERE ts >= '2026-02-01' AND ts < '2026-03-01';

-- With ::date cast (cross-type STABLE operator).
-- Must return the same count.
SELECT count(*) FROM qual_filter_tz
WHERE ts >= '2026-02-01' AND ts < '2026-03-01'::date;

-- Verify with qual filtering off for comparison.
SET timescaledb.enable_qual_filtering = off;
SELECT count(*) FROM qual_filter_tz
WHERE ts >= '2026-02-01' AND ts < '2026-03-01'::date;
RESET timescaledb.enable_qual_filtering;

-- Also test with ::timestamp cast (another cross-type, but immutable
-- for timestamp vs timestamptz since both store UTC microseconds).
SELECT count(*) FROM qual_filter_tz
WHERE ts >= '2026-02-01' AND ts < '2026-03-01'::timestamp;

-- Test with date column and ::timestamp cast on the constant.
CREATE TABLE qual_filter_date(
    id serial,
    d date NOT NULL
);
SELECT create_hypertable('qual_filter_date', 'd',
    chunk_time_interval => INTERVAL '7 days');
INSERT INTO qual_filter_date(d)
SELECT generate_series('2026-01-01'::date, '2026-03-10'::date, '1 day');

-- date column with ::timestamp constant -- same-type after implicit cast.
SELECT count(*) FROM qual_filter_date
WHERE d >= '2026-02-01' AND d < '2026-03-01'::timestamp;

SET timescaledb.enable_qual_filtering = off;
SELECT count(*) FROM qual_filter_date
WHERE d >= '2026-02-01' AND d < '2026-03-01'::timestamp;
RESET timescaledb.enable_qual_filtering;

-- A date column compared to a '<' timestamptz constant keeps the boundary day.
SET timezone TO 'UTC';
CREATE TABLE qual_filter_date_tz(d date NOT NULL);
SELECT create_hypertable('qual_filter_date_tz', 'd',
    chunk_time_interval => INTERVAL '1 day');
INSERT INTO qual_filter_date_tz
SELECT generate_series('2024-03-08'::date, '2024-03-12'::date, '1 day');
-- Mar 8, 9 and 10 match.
SELECT d FROM qual_filter_date_tz
WHERE d < '2024-03-10 12:00:00+00'::timestamptz ORDER BY d;
DROP TABLE qual_filter_date_tz;
RESET timezone;

-- A date constant against a timestamptz time_bucket is converted to timestamptz.
SET timezone TO 'UTC';
CREATE TABLE qual_filter_tb(ts timestamptz NOT NULL);
SELECT create_hypertable('qual_filter_tb', 'ts',
    chunk_time_interval => INTERVAL '1 day');
INSERT INTO qual_filter_tb
SELECT generate_series('2024-03-01'::timestamptz, '2024-03-20'::timestamptz, '1 day');
-- Both count the 9 buckets before March 10.
SELECT count(*) FROM qual_filter_tb WHERE time_bucket('1 day', ts) < '2024-03-10'::date;
SELECT count(*) FROM qual_filter_tb WHERE time_bucket('1 day', ts) < '2024-03-10'::timestamptz;
-- A zero width period is rejected
\set ON_ERROR_STOP 0
SELECT count(*) FROM qual_filter_tb WHERE time_bucket(INTERVAL '0', ts) < '2024-03-10'::timestamptz;
\set ON_ERROR_STOP 1
DROP TABLE qual_filter_tb;

-- A timestamptz constant against a date time_bucket is not transformed.
CREATE TABLE qual_filter_tb_date(d date NOT NULL);
SELECT create_hypertable('qual_filter_tb_date', 'd',
    chunk_time_interval => INTERVAL '1 day');
INSERT INTO qual_filter_tb_date
SELECT generate_series('2024-03-01'::date, '2024-03-20'::date, '1 day');
SELECT count(*) FROM qual_filter_tb_date
WHERE time_bucket('1 day', d) < '2024-03-10 12:00:00+00'::timestamptz;
DROP TABLE qual_filter_tb_date;
RESET timezone;

-- Cleanup
DROP TABLE qual_filter_tz;
DROP TABLE qual_filter_date;

-- Additional qual filtering divergence tests.
-- filter_baserestrictions must not strip quals that HRI would reject.
-- Each test below targets a specific HRI rejection path.

CREATE TABLE qual_filter_ops(ts timestamptz NOT NULL, val int);
SELECT create_hypertable('qual_filter_ops', 'ts',
    chunk_time_interval => INTERVAL '7 days');
INSERT INTO qual_filter_ops
SELECT t, extract(day from t)::int
FROM generate_series(
    '2000-01-01'::timestamptz,
    '2000-01-28'::timestamptz,
    '1 day') t;

-- Baseline: 14 rows in [Jan 8, Jan 22)
SELECT count(*) FROM qual_filter_ops
WHERE ts >= '2000-01-08' AND ts < '2000-01-22';

-- 1) Operator not in btree opfamily.
-- HRI rejects at op_in_opfamily. Use plpgsql to prevent inlining.
CREATE FUNCTION qf_tstz_lt(timestamptz, timestamptz) RETURNS bool
    AS $$ BEGIN RETURN $1 < $2; END $$ LANGUAGE plpgsql IMMUTABLE STRICT;
CREATE OPERATOR <<< (LEFTARG = timestamptz, RIGHTARG = timestamptz,
    FUNCTION = qf_tstz_lt);

SELECT count(*) FROM qual_filter_ops
WHERE ts >= '2000-01-08' AND ts <<< '2000-01-22'::timestamptz;

SET timescaledb.enable_qual_filtering = off;
SELECT count(*) FROM qual_filter_ops
WHERE ts >= '2000-01-08' AND ts <<< '2000-01-22'::timestamptz;
RESET timescaledb.enable_qual_filtering;

-- 2) Non-strict operator.
-- HRI rejects at op_strict. Use plpgsql to prevent inlining.
CREATE FUNCTION qf_tstz_lt_nonstrict(timestamptz, timestamptz) RETURNS bool
    AS $$ BEGIN RETURN $1 < $2; END $$ LANGUAGE plpgsql IMMUTABLE;
CREATE OPERATOR <<!>> (LEFTARG = timestamptz, RIGHTARG = timestamptz,
    FUNCTION = qf_tstz_lt_nonstrict);

SELECT count(*) FROM qual_filter_ops
WHERE ts >= '2000-01-08' AND ts <<!>> '2000-01-22'::timestamptz;

SET timescaledb.enable_qual_filtering = off;
SELECT count(*) FROM qual_filter_ops
WHERE ts >= '2000-01-08' AND ts <<!>> '2000-01-22'::timestamptz;
RESET timescaledb.enable_qual_filtering;

-- 3) Parameterized query (generic plan).
-- HRI rejects because eval_const_expressions cannot fold a Param to Const.
SET plan_cache_mode = force_generic_plan;
PREPARE qf_param(timestamptz) AS
    SELECT count(*) FROM qual_filter_ops
    WHERE ts >= '2000-01-08' AND ts < $1;
EXECUTE qf_param('2000-01-22');
DEALLOCATE qf_param;

SET timescaledb.enable_qual_filtering = off;
PREPARE qf_param(timestamptz) AS
    SELECT count(*) FROM qual_filter_ops
    WHERE ts >= '2000-01-08' AND ts < $1;
EXECUTE qf_param('2000-01-22');
DEALLOCATE qf_param;
RESET timescaledb.enable_qual_filtering;
RESET plan_cache_mode;

DROP TABLE qual_filter_ops;

-- Equality combined with a range on the time column must keep the range.
-- With one-value chunks, a chunk is fully covered by the equality alone.
CREATE TABLE qual_filter_point(time int NOT NULL, value int);
SELECT create_hypertable('qual_filter_point', 'time', chunk_time_interval => 1);
INSERT INTO qual_filter_point SELECT t, t FROM generate_series(1, 10) t;

CREATE VIEW qual_filter_point_view AS
    SELECT * FROM qual_filter_point WHERE time < 5;

SELECT * FROM qual_filter_point_view WHERE time = 7;
EXPLAIN (costs off) SELECT * FROM qual_filter_point_view WHERE time = 7;
SELECT * FROM qual_filter_point WHERE time < 5 AND time = ANY(ARRAY[7]);
SELECT * FROM qual_filter_point WHERE time > 7 AND time = 7;
SELECT * FROM qual_filter_point WHERE time = ALL(ARRAY[3, 4]);
EXPLAIN (costs off) SELECT * FROM qual_filter_point WHERE time = ALL(ARRAY[3, 4]);
SELECT * FROM qual_filter_point WHERE time >= 3 AND time = 3;

BEGIN;
DELETE FROM qual_filter_point WHERE time < 5 AND time = 7;
SELECT count(*) FROM qual_filter_point;
ROLLBACK;

SET timescaledb.enable_qual_filtering = off;
SELECT * FROM qual_filter_point_view WHERE time = 7;
SELECT * FROM qual_filter_point WHERE time = ALL(ARRAY[3, 4]);
SELECT * FROM qual_filter_point WHERE time >= 3 AND time = 3;
RESET timescaledb.enable_qual_filtering;

DROP VIEW qual_filter_point_view;
DROP TABLE qual_filter_point;

-- ALL over an array with NULL is never true
CREATE TABLE qual_filter_null(time int NOT NULL, value int);
SELECT create_hypertable('qual_filter_null', 'time', chunk_time_interval => 1);
INSERT INTO qual_filter_null SELECT t, t FROM generate_series(1, 10) t;

SELECT * FROM qual_filter_null WHERE time = ALL(ARRAY[3, NULL]);
SELECT * FROM qual_filter_null WHERE time < ALL(ARRAY[3, NULL]);
SELECT * FROM qual_filter_null WHERE time = ANY(ARRAY[3, NULL]);

SET timescaledb.enable_qual_filtering = off;
SELECT * FROM qual_filter_null WHERE time = ALL(ARRAY[3, NULL]);
SELECT * FROM qual_filter_null WHERE time < ALL(ARRAY[3, NULL]);
SELECT * FROM qual_filter_null WHERE time = ANY(ARRAY[3, NULL]);
RESET timescaledb.enable_qual_filtering;

DROP TABLE qual_filter_null;

-- Time dimension with a partitioning function that maps several values to one
CREATE FUNCTION qual_filter_div10(i int) RETURNS int
    LANGUAGE sql IMMUTABLE AS 'SELECT i / 10';
CREATE TABLE qual_filter_func(time int NOT NULL, value int);
SELECT create_hypertable('qual_filter_func',
    by_range('time', 1, partition_func => 'qual_filter_div10'));
INSERT INTO qual_filter_func SELECT t, t FROM generate_series(1, 30) t;

SELECT * FROM qual_filter_func WHERE time = 15;
SELECT * FROM qual_filter_func WHERE time >= 10 AND time <= 12;

SET timescaledb.enable_qual_filtering = off;
SELECT * FROM qual_filter_func WHERE time = 15;
SELECT * FROM qual_filter_func WHERE time >= 10 AND time <= 12;
RESET timescaledb.enable_qual_filtering;

DROP TABLE qual_filter_func;
DROP FUNCTION qual_filter_div10(int);

-- UUIDv7 time dimension: the time range keeps only the millisecond part.
-- The first UUID millisecond is the start of a chunk.
CREATE TABLE qual_filter_uuid(id uuid NOT NULL, value int);
SELECT create_hypertable('qual_filter_uuid', 'id', chunk_time_interval => interval '1 day');
INSERT INTO qual_filter_uuid VALUES
    ('0194244f-d800-7000-8000-000000000001', 1),
    ('0194244f-d800-7000-8000-000000000009', 2),
    ('0194244f-d801-7000-8000-000000000000', 3);

SET enable_indexscan = off;
SET enable_bitmapscan = off;
SELECT * FROM qual_filter_uuid WHERE id >= '0194244f-d800-7000-8000-000000000005' ORDER BY value;
SELECT * FROM qual_filter_uuid WHERE id = '0194244f-d800-7000-8000-000000000005';

SET timescaledb.enable_qual_filtering = off;
SELECT * FROM qual_filter_uuid WHERE id >= '0194244f-d800-7000-8000-000000000005' ORDER BY value;
SELECT * FROM qual_filter_uuid WHERE id = '0194244f-d800-7000-8000-000000000005';
RESET timescaledb.enable_qual_filtering;

-- Same with a domain over uuid
CREATE DOMAIN public.uuid AS pg_catalog.uuid;
ALTER TABLE qual_filter_uuid ALTER COLUMN id TYPE public.uuid;
SELECT * FROM qual_filter_uuid WHERE id >= '0194244f-d800-7000-8000-000000000005' ORDER BY value;

SET timescaledb.enable_qual_filtering = off;
SELECT * FROM qual_filter_uuid WHERE id >= '0194244f-d800-7000-8000-000000000005' ORDER BY value;
RESET timescaledb.enable_qual_filtering;
RESET enable_indexscan;
RESET enable_bitmapscan;

DROP TABLE qual_filter_uuid;
DROP DOMAIN public.uuid;
