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

-- Bloom filters are not used for predicates with constants of a different type than the column
create table dml_xtype(ts int, t text, v varchar, f4 float4, d date, i int);
select create_hypertable('dml_xtype', 'ts', create_default_indexes=>false);
insert into dml_xtype
select x, case when x % 1000 = 0 then current_user::text else 'DDDD' || x end,
    'v' || x, (x % 100) + 0.5, '2024-01-01'::date + x % 100, x
from generate_series(1, 10000) x;
alter table dml_xtype set (
    timescaledb.compress,
    timescaledb.order_by='ts',
    timescaledb.compress_index = 'bloom(t), bloom(v), bloom(f4), bloom(d), bloom(i)');
select count(compress_chunk(x)) from show_chunks('dml_xtype') x;

SET timescaledb.enable_dml_bloom_filter = on;
BEGIN;
DELETE FROM dml_xtype WHERE t = 'DDDDDDDD'::name;
DELETE FROM dml_xtype WHERE t = current_user;
DELETE FROM dml_xtype WHERE f4 = 1.5::float8;
DELETE FROM dml_xtype WHERE d = '2024-01-03'::timestamp;
DELETE FROM dml_xtype WHERE d = '2024-01-04'::timestamptz;
UPDATE dml_xtype SET ts = ts WHERE f4 = 2.5::float8;
SELECT count(*) FROM dml_xtype;
ROLLBACK;

SET timescaledb.enable_dml_bloom_filter = off;
BEGIN;
DELETE FROM dml_xtype WHERE t = 'DDDDDDDD'::name;
DELETE FROM dml_xtype WHERE t = current_user;
DELETE FROM dml_xtype WHERE f4 = 1.5::float8;
DELETE FROM dml_xtype WHERE d = '2024-01-03'::timestamp;
DELETE FROM dml_xtype WHERE d = '2024-01-04'::timestamptz;
UPDATE dml_xtype SET ts = ts WHERE f4 = 2.5::float8;
SELECT count(*) FROM dml_xtype;
ROLLBACK;

-- Bloom filters are still used for binary coercible and integer constants
SET timescaledb.enable_dml_bloom_filter = on;
BEGIN;
EXPLAIN (ANALYZE, BUFFERS OFF, COSTS OFF, TIMING OFF, SUMMARY OFF)
DELETE FROM dml_xtype WHERE v = 'v42'::text;
EXPLAIN (ANALYZE, BUFFERS OFF, COSTS OFF, TIMING OFF, SUMMARY OFF)
DELETE FROM dml_xtype WHERE i = 43::int8;
EXPLAIN (ANALYZE, BUFFERS OFF, COSTS OFF, TIMING OFF, SUMMARY OFF)
DELETE FROM dml_xtype WHERE i = 4294967340::int8;
ROLLBACK;
RESET timescaledb.enable_dml_bloom_filter;

-- Bloom filters work for constants passed by value
SET timescaledb.enable_dml_bloom_filter = on;
BEGIN;
EXPLAIN (ANALYZE, BUFFERS OFF, COSTS OFF, TIMING OFF, SUMMARY OFF)
DELETE FROM dml_xtype WHERE i = 42;
EXPLAIN (ANALYZE, BUFFERS OFF, COSTS OFF, TIMING OFF, SUMMARY OFF)
DELETE FROM dml_xtype WHERE d = '2024-01-03'::date;
ROLLBACK;
RESET timescaledb.enable_dml_bloom_filter;
