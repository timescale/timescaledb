-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

-- Vectorized text comparison must respect a non-deterministic collation given
-- in the query, not only one declared on the column
create collation nocase (provider = icu, locale = 'und-u-ks-level2', deterministic = false);

create table t_nocase (
    ts    int not null,
    label text not null
);
select count(*) from create_hypertable('t_nocase', 'ts', chunk_time_interval => 1000);
alter table t_nocase set (timescaledb.compress);
insert into t_nocase values (1, 'merlot');
select count(compress_chunk(ch)) from show_chunks('t_nocase') ch;

-- the comparison cannot be a vectorized filter
explain (costs off) select label from t_nocase where label = 'MERLOT' collate nocase;
select count(*) from t_nocase where label = 'MERLOT' collate nocase;
select count(*) from t_nocase where label <> 'MERLOT' collate nocase;
select count(*) from t_nocase where label collate nocase in ('MERLOT', 'x');
select count(*) filter (where label = 'MERLOT' collate nocase) from t_nocase;

create table t10297 (
    batch_date int not null,
    label text not null,
    score int
);
select count(*) from create_hypertable('t10297', 'batch_date', chunk_time_interval => 1000);
insert into t10297 values (10, 'merlot', 90);
alter table t10297 set (timescaledb.compress);
select count(compress_chunk(ch)) from show_chunks('t10297') ch;
create unique index t10297_uq on t10297 (label collate nocase, batch_date);

-- rejected, like on a plain table
\set ON_ERROR_STOP 0
insert into t10297 values (10, 'MERLOT', 85);
\set ON_ERROR_STOP 1
insert into t10297 values (10, 'MERLOT', 85) on conflict do nothing;
insert into t10297 values (10, 'MERLOT', 85)
    on conflict (label collate nocase, batch_date) do update set score = excluded.score;
select * from t10297;

-- the same with label as segmentby column and with label as orderby column
create table t10297_segmentby (like t10297);
select count(*) from create_hypertable('t10297_segmentby', 'batch_date', chunk_time_interval => 1000);
create unique index t10297_segmentby_uq on t10297_segmentby (label collate nocase, batch_date);
alter table t10297_segmentby set (timescaledb.compress, timescaledb.compress_segmentby = 'label');
insert into t10297_segmentby values (10, 'merlot', 90);
select count(compress_chunk(ch)) from show_chunks('t10297_segmentby') ch;

create table t10297_orderby (like t10297);
select count(*) from create_hypertable('t10297_orderby', 'batch_date', chunk_time_interval => 1000);
create unique index t10297_orderby_uq on t10297_orderby (label collate nocase, batch_date);
alter table t10297_orderby set (timescaledb.compress, timescaledb.compress_orderby = 'label, batch_date');
insert into t10297_orderby values (10, 'merlot', 90);
select count(compress_chunk(ch)) from show_chunks('t10297_orderby') ch;

\set ON_ERROR_STOP 0
insert into t10297_segmentby values (10, 'MERLOT', 85);
insert into t10297_orderby values (10, 'MERLOT', 85);
\set ON_ERROR_STOP 1
select count(*) from t10297_segmentby;
select count(*) from t10297_orderby;

-- UPDATE and DELETE compare with the collation of the WHERE clause, so the
-- vector predicates cannot be used for a non-deterministic one
create table t10297_dml (like t10297);
select count(*) from create_hypertable('t10297_dml', 'batch_date', chunk_time_interval => 1000);
alter table t10297_dml set (timescaledb.compress);
insert into t10297_dml values (10, 'merlot', 90);
select count(compress_chunk(ch)) from show_chunks('t10297_dml') ch;
update t10297_dml set score = 0 where label = 'MERLOT' collate nocase;
select * from t10297_dml;
select count(compress_chunk(ch)) from show_chunks('t10297_dml') ch;
delete from t10297_dml where label = 'MERLOT' collate nocase;
select count(*) from t10297_dml;

-- a deterministic unique index on the same column does not weaken the check
create unique index t10297_det on t10297 (label, batch_date);
\set ON_ERROR_STOP 0
insert into t10297 values (10, 'MERLOT', 85);
insert into t10297 values (10, 'merlot', 85);
\set ON_ERROR_STOP 1
select count(*) from t10297;

-- two unique indexes with different non-deterministic collations on the same
-- column, each one matching rows the other does not
create collation noaccent (provider = icu, locale = 'und-u-kc-ks-level1', deterministic = false);
create table t10297_mixed (like t10297);
select count(*) from create_hypertable('t10297_mixed', 'batch_date', chunk_time_interval => 1000);
alter table t10297_mixed set (timescaledb.compress);
insert into t10297_mixed values (10, 'cafe', 90);
select count(compress_chunk(ch)) from show_chunks('t10297_mixed') ch;
create unique index t10297_mixed_nocase on t10297_mixed (label collate nocase, batch_date);
create unique index t10297_mixed_noaccent on t10297_mixed (label collate noaccent, batch_date);
\set ON_ERROR_STOP 0
insert into t10297_mixed values (10, 'CAFE', 85);
insert into t10297_mixed values (10, 'café', 85);
\set ON_ERROR_STOP 1
select count(*) from t10297_mixed;

-- the same with the deterministic unique index created first, and a second
-- index with the same non-deterministic collation changes nothing
create table t10297_det_first (like t10297);
select count(*) from create_hypertable('t10297_det_first', 'batch_date', chunk_time_interval => 1000);
alter table t10297_det_first set (timescaledb.compress);
insert into t10297_det_first values (10, 'merlot', 90);
select count(compress_chunk(ch)) from show_chunks('t10297_det_first') ch;
create unique index t10297_det_first_det on t10297_det_first (label, batch_date);
create unique index t10297_det_first_nocase on t10297_det_first (label collate nocase, batch_date);
create unique index t10297_det_first_nocase2 on t10297_det_first (label collate nocase, batch_date, score);
\set ON_ERROR_STOP 0
insert into t10297_det_first values (10, 'MERLOT', 85);
insert into t10297_det_first values (10, 'merlot', 85);
\set ON_ERROR_STOP 1
select count(*) from t10297_det_first;

drop table t_nocase, t10297, t10297_segmentby, t10297_orderby, t10297_dml, t10297_det_first, t10297_mixed cascade;

-- Issue #10996: an UPDATE that moves a row onto a key in a compressed segment
-- must be detected as a conflict under a non-deterministic collation.
create table t10996_segmentby (
    batch_date int not null,
    label text not null,
    score int
);
select table_name from create_hypertable('t10996_segmentby', 'batch_date', chunk_time_interval => 1000);
create unique index on t10996_segmentby (label collate nocase, batch_date);
alter table t10996_segmentby set (timescaledb.compress, timescaledb.compress_segmentby = 'label');

insert into t10996_segmentby values (10, 'merlot', 90), (10, 'MALBEC', 80);
select count(compress_chunk(ch)) from show_chunks('t10996_segmentby') ch;

-- moving 'merlot' to 'malbec' collides with the still-compressed 'MALBEC'
-- and must be rejected, like on an uncompressed chunk
\set ON_ERROR_STOP 0
update t10996_segmentby set label = 'malbec' where label = 'merlot';
\set ON_ERROR_STOP 1
select * from t10996_segmentby order by batch_date, label;

-- moving to a free key works
update t10996_segmentby set label = 'shiraz' where label = 'merlot';
select * from t10996_segmentby order by batch_date, label;

-- Segmentby key has non-deterministic collation same as index collation
create table t10996_segmentby_nondet_same (
    batch_date int not null,
    label text collate nocase not null,
    score int
);
select table_name from create_hypertable('t10996_segmentby_nondet_same', 'batch_date', chunk_time_interval => 1000);
create unique index on t10996_segmentby_nondet_same (label, batch_date);

alter table t10996_segmentby_nondet_same set (timescaledb.compress, timescaledb.compress_segmentby = 'label');
insert into t10996_segmentby_nondet_same values (10, 'merlot', 90), (10, 'MALBEC', 80);
select count(compress_chunk(ch)) from show_chunks('t10996_segmentby_nondet_same') ch;

-- Should reject the key as being the same, can decompress conflict batch
\set ON_ERROR_STOP 0
update t10996_segmentby_nondet_same set label = 'malbec' where label = 'merlot';
\set ON_ERROR_STOP 1

select * from t10996_segmentby_nondet_same order by batch_date, label;

-- Segmentby key has non-deterministic collation different from index collation
create table t10996_segmentby_nondet_diff (
    batch_date int not null,
    label text collate nocase not null,
    score int
);
select table_name from create_hypertable('t10996_segmentby_nondet_diff', 'batch_date', chunk_time_interval => 1000);
create unique index on t10996_segmentby_nondet_diff (label collate noaccent, batch_date);

alter table t10996_segmentby_nondet_diff set (timescaledb.compress, timescaledb.compress_segmentby = 'label');
insert into t10996_segmentby_nondet_diff values (10, 'merlot', 90), (10, 'malbec', 80);
select count(compress_chunk(ch)) from show_chunks('t10996_segmentby_nondet_diff') ch;

-- Should reject the key as being the same, cannot decompress conflict batch
\set ON_ERROR_STOP 0
update t10996_segmentby_nondet_diff set label = 'malbéc' where label = 'merlot';
\set ON_ERROR_STOP 1

select * from t10996_segmentby_nondet_diff order by batch_date, label;

-- the same key change on an orderby (min/max) column with deterministic collation
-- cannot be pruned safely for a non-deterministic collation, so it is rejected
create table t10996_orderby (
    batch_date int not null,
    label text not null,
    score int
);
select table_name from create_hypertable('t10996_orderby', 'batch_date', chunk_time_interval => 1000);
create unique index on t10996_orderby (label collate nocase, batch_date);
alter table t10996_orderby set (timescaledb.compress, timescaledb.compress_orderby = 'label, batch_date');

insert into t10996_orderby values (10, 'merlot', 90), (10, 'MALBEC', 80);
select count(compress_chunk(ch)) from show_chunks('t10996_orderby') ch;

\set ON_ERROR_STOP 0
update t10996_orderby set label = 'malbec' where label = 'merlot';
\set ON_ERROR_STOP 1
select * from t10996_orderby order by batch_date, label;

-- Orderby (min/max) has the same nondeterministic collation as index: OK to decompress bounded batch
create table t10996_orderby_nondet_same (
    batch_date int not null,
    label text collate nocase not null,
    score int
);
select table_name from create_hypertable('t10996_orderby_nondet_same', 'batch_date', chunk_time_interval => 1000);
create unique index on t10996_orderby_nondet_same (label, batch_date);
alter table t10996_orderby_nondet_same set (timescaledb.compress, timescaledb.compress_orderby = 'label, batch_date');

insert into t10996_orderby_nondet_same values (10, 'merlot', 90), (10, 'MALBEC', 80);
select count(compress_chunk(ch)) from show_chunks('t10996_orderby_nondet_same') ch;

\set ON_ERROR_STOP 0
update t10996_orderby_nondet_same set label = 'malbec' where label = 'merlot';
\set ON_ERROR_STOP 1
select * from t10996_orderby_nondet_same order by batch_date, label;

-- Index with different non-deterministic collation from min/max: bail out on decompressing bounded batch
create table t10996_orderby_nondet_diff (
    batch_date int not null,
    label text collate nocase not null,
    score int
);
select table_name from create_hypertable('t10996_orderby_nondet_diff', 'batch_date', chunk_time_interval => 1000);
create unique index on t10996_orderby_nondet_diff (label collate noaccent, batch_date);
alter table t10996_orderby_nondet_diff set (timescaledb.compress, timescaledb.compress_orderby = 'label, batch_date');

insert into t10996_orderby_nondet_diff values (10, 'merlot', 90), (10, 'malbec', 80);
select count(compress_chunk(ch)) from show_chunks('t10996_orderby_nondet_diff') ch;

\set ON_ERROR_STOP 0
update t10996_orderby_nondet_diff set label = 'malbéc' where label = 'merlot';
\set ON_ERROR_STOP 1
select * from t10996_orderby_nondet_diff order by batch_date, label;

-- A deterministic index collation that differs from the segmentby column's collation
-- must still detect a cross-segment conflict.
create table t10996_segmentby_detcoll(
    time timestamptz NOT NULL,
    device text COLLATE "C");
select table_name from create_hypertable('t10996_segmentby_detcoll', 'time', chunk_time_interval => INTERVAL '10 years');
create unique index ON t10996_segmentby_detcoll (time, device COLLATE "POSIX");
ALTER TABLE t10996_segmentby_detcoll SET (timescaledb.compress, timescaledb.compress_segmentby='device');

INSERT INTO t10996_segmentby_detcoll VALUES ('2020-01-01','d1'),('2020-01-01','d2');
SELECT count(compress_chunk(c)) FROM show_chunks('t10996_segmentby_detcoll') c;
-- moving d1 onto the still-compressed d2 segment must be rejected
\set ON_ERROR_STOP 0
UPDATE t10996_segmentby_detcoll SET device = 'd2' WHERE device = 'd1';
\set ON_ERROR_STOP 1
SELECT * FROM t10996_segmentby_detcoll ORDER BY time, device;
-- moving d1 to a free key works
UPDATE t10996_segmentby_detcoll SET device = 'd3' WHERE device = 'd1';
SELECT * FROM t10996_segmentby_detcoll ORDER BY time, device;

drop table t10996_segmentby, t10996_segmentby_nondet_same, t10996_segmentby_nondet_diff cascade;
drop table t10996_orderby, t10996_orderby_nondet_same, t10996_orderby_nondet_diff, t10996_segmentby_detcoll cascade;

drop collation noaccent;
drop collation nocase;


-- DELETE on a compressed chunk does not prune batches with a bloom filter for a non-deterministic collation
create collation nocase_dml (provider = icu, locale = 'und-u-ks-level2', deterministic = false);
create table bloom_nocase (ts int not null, t text, tc text collate nocase_dml);
select count(*) from create_hypertable('bloom_nocase', 'ts', create_default_indexes => false);
insert into bloom_nocase select x, 'val' || x, 'val' || x from generate_series(1, 10000) x;
alter table bloom_nocase set (timescaledb.compress, timescaledb.orderby = 'ts',
    timescaledb.compress_index = 'bloom(t), bloom(tc)');
select count(compress_chunk(ch)) from show_chunks('bloom_nocase') ch;
begin;
delete from bloom_nocase where tc = 'VAL43';
delete from bloom_nocase where t = 'VAL44' collate nocase_dml;
select count(*) from bloom_nocase;
rollback;
set timescaledb.enable_dml_bloom_filter = off;
begin;
delete from bloom_nocase where tc = 'VAL43';
delete from bloom_nocase where t = 'VAL44' collate nocase_dml;
select count(*) from bloom_nocase;
rollback;
reset timescaledb.enable_dml_bloom_filter;
drop table bloom_nocase;
drop collation nocase_dml;
