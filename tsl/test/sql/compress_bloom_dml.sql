-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

create table dml_test(
    ts int,
    o bigint,
    boo bigint,
    foo bigint,
    sby bigint);
select create_hypertable('dml_test', 'ts', create_default_indexes=>false);
insert into dml_test select x, (30000-x), x%2000, x+100, x%5 from generate_series(1, 50000) x;
alter table dml_test set (
    timescaledb.compress,
    timescaledb.order_by='o',
    timescaledb.segment_by='sby',
    timescaledb.compress_index = 'bloom(foo, boo), bloom(boo)');

select count(compress_chunk(x)) from show_chunks('dml_test') x;
vacuum analyze dml_test;

-- 2 filter clauses
EXPLAIN (ANALYZE, BUFFERS OFF, COSTS OFF, TIMING OFF, SUMMARY OFF)
select * from dml_test where foo = 1001 and boo = 1002;

SET timescaledb.enable_dml_bloom_filter = off;
BEGIN;
EXPLAIN (ANALYZE, BUFFERS OFF, COSTS OFF, TIMING OFF, SUMMARY OFF)
UPDATE dml_test SET foo = foo+1 WHERE foo = 1001 AND boo = 1002;
ROLLBACK;

SET timescaledb.enable_dml_bloom_filter = on;
BEGIN;
EXPLAIN (ANALYZE, BUFFERS OFF, COSTS OFF, TIMING OFF, SUMMARY OFF)
UPDATE dml_test SET foo = foo+1 WHERE foo = 1001 AND boo = 1002;
ROLLBACK;

SET timescaledb.enable_dml_bloom_filter = off;
BEGIN;
EXPLAIN (ANALYZE, BUFFERS OFF, COSTS OFF, TIMING OFF, SUMMARY OFF)
DELETE FROM dml_test WHERE foo = 1001 AND boo = 1002;
ROLLBACK;

SET timescaledb.enable_dml_bloom_filter = on;
BEGIN;
EXPLAIN (ANALYZE, BUFFERS OFF, COSTS OFF, TIMING OFF, SUMMARY OFF)
DELETE FROM dml_test WHERE foo = 1001 AND boo = 1002;
ROLLBACK;


-- 1 filter clause
EXPLAIN (ANALYZE, BUFFERS OFF, COSTS OFF, TIMING OFF, SUMMARY OFF)
select * from dml_test where foo = 12;

SET timescaledb.enable_dml_bloom_filter = off;
BEGIN;
EXPLAIN (ANALYZE, BUFFERS OFF, COSTS OFF, TIMING OFF, SUMMARY OFF)
UPDATE dml_test SET foo = foo+1 WHERE foo = 12;
ROLLBACK;

SET timescaledb.enable_dml_bloom_filter = on;
BEGIN;
EXPLAIN (ANALYZE, BUFFERS OFF, COSTS OFF, TIMING OFF, SUMMARY OFF)
UPDATE dml_test SET foo = foo+1 WHERE foo = 12;
ROLLBACK;

SET timescaledb.enable_dml_bloom_filter = off;
BEGIN;
EXPLAIN (ANALYZE, BUFFERS OFF, COSTS OFF, TIMING OFF, SUMMARY OFF)
DELETE FROM dml_test WHERE foo = 12;
ROLLBACK;

SET timescaledb.enable_dml_bloom_filter = on;
BEGIN;
EXPLAIN (ANALYZE, BUFFERS OFF, COSTS OFF, TIMING OFF, SUMMARY OFF)
DELETE FROM dml_test WHERE foo = 12;
ROLLBACK;

-- 1 filter clause, real updates
EXPLAIN (ANALYZE, BUFFERS OFF, COSTS OFF, TIMING OFF, SUMMARY OFF)
select * from dml_test where foo = 1002;

SET timescaledb.enable_dml_bloom_filter = off;
BEGIN;
EXPLAIN (ANALYZE, BUFFERS OFF, COSTS OFF, TIMING OFF, SUMMARY OFF)
UPDATE dml_test SET foo = foo+1 WHERE foo = 1002;
ROLLBACK;

SET timescaledb.enable_dml_bloom_filter = on;
BEGIN;
EXPLAIN (ANALYZE, BUFFERS OFF, COSTS OFF, TIMING OFF, SUMMARY OFF)
UPDATE dml_test SET foo = foo+1 WHERE foo = 1002;
ROLLBACK;

SET timescaledb.enable_dml_bloom_filter = off;
BEGIN;
EXPLAIN (ANALYZE, BUFFERS OFF, COSTS OFF, TIMING OFF, SUMMARY OFF)
DELETE FROM dml_test WHERE foo = 1002;
ROLLBACK;

SET timescaledb.enable_dml_bloom_filter = on;
BEGIN;
EXPLAIN (ANALYZE, BUFFERS OFF, COSTS OFF, TIMING OFF, SUMMARY OFF)
DELETE FROM dml_test WHERE foo = 1002;
ROLLBACK;

-- predicates with a constant of a different type than the column
create table dml_cross_type(ts int, o text, b text, f float8);
select create_hypertable('dml_cross_type', 'ts', create_default_indexes=>false);
insert into dml_cross_type select x, 'o' || x, 'b' || x, x + 0.5 from generate_series(1, 1000) x;
alter table dml_cross_type set (
    timescaledb.compress,
    timescaledb.order_by='o',
    timescaledb.compress_index = 'bloom(b), minmax(f)');
select count(compress_chunk(x)) from show_chunks('dml_cross_type') x;

BEGIN;
DELETE FROM dml_cross_type WHERE b = 'b500'::name RETURNING ts;
DELETE FROM dml_cross_type WHERE b = current_user RETURNING ts;
DELETE FROM dml_cross_type WHERE o = 'o600'::name RETURNING ts;
DELETE FROM dml_cross_type WHERE o >= 'o998'::name RETURNING ts;
DELETE FROM dml_cross_type WHERE f = 700.5::float4 RETURNING ts;
DELETE FROM dml_cross_type WHERE f < 2::float4 RETURNING ts;
UPDATE dml_cross_type SET ts = ts WHERE o = current_user RETURNING ts;
ROLLBACK;

-- integer constants of a different width than the column
create table dml_int_cross(ts int, i8 bigint, i2 smallint);
select create_hypertable('dml_int_cross', 'ts', create_default_indexes=>false);
insert into dml_int_cross select x, x - 500, x - 500 from generate_series(1, 1000) x;
alter table dml_int_cross set (
    timescaledb.compress,
    timescaledb.order_by='ts',
    timescaledb.compress_index = 'bloom(i8), bloom(i2)');
select count(compress_chunk(x)) from show_chunks('dml_int_cross') x;

BEGIN;
DELETE FROM dml_int_cross WHERE i8 = -1::int4 RETURNING ts;
DELETE FROM dml_int_cross WHERE i8 = '4294967294'::oid::int4 RETURNING ts;
DELETE FROM dml_int_cross WHERE i2 = -3::int8 RETURNING ts;
DELETE FROM dml_int_cross WHERE i2 = 65532::int4 RETURNING ts;
ROLLBACK;

-- bloom filters work for constants passed by value
create table dml_byval(ts int, i int, d date, f4 float4);
select create_hypertable('dml_byval', 'ts', create_default_indexes=>false);
insert into dml_byval select x, x, '2024-01-01'::date + x, x + 0.5 from generate_series(1, 10000) x;
alter table dml_byval set (
    timescaledb.compress,
    timescaledb.order_by='ts',
    timescaledb.compress_index = 'bloom(i), bloom(d), bloom(f4)');
select count(compress_chunk(x)) from show_chunks('dml_byval') x;

SET timescaledb.enable_dml_bloom_filter = on;
BEGIN;
EXPLAIN (ANALYZE, BUFFERS OFF, COSTS OFF, TIMING OFF, SUMMARY OFF)
DELETE FROM dml_byval WHERE i = 42;
EXPLAIN (ANALYZE, BUFFERS OFF, COSTS OFF, TIMING OFF, SUMMARY OFF)
DELETE FROM dml_byval WHERE d = '2029-08-04'::date;
EXPLAIN (ANALYZE, BUFFERS OFF, COSTS OFF, TIMING OFF, SUMMARY OFF)
DELETE FROM dml_byval WHERE f4 = 4042.5::float4;
ROLLBACK;
RESET timescaledb.enable_dml_bloom_filter;
