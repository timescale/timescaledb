-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.


\c :TEST_DBNAME :ROLE_SUPERUSER
CREATE ACCESS METHOD testam TYPE TABLE HANDLER heap_tableam_handler;
set role :ROLE_DEFAULT_PERM_USER;
-- A limitation in the tuple routing cache can lead to routing errors
-- when multi-dimensional time partitions are not aligned. Therefore,
-- multi-dimensional merges are disabled by default until the routing
-- is fixed. However, allow it in this test.
set timescaledb.enable_merge_multidim_chunks = true;

------------------
-- Helper views --
-------------------
create view partitions as
select c.relid::text AS table_name, d.column_name, ds.range_start, ds.range_end
from _timescaledb_catalog.hypertable h
join _timescaledb_catalog.chunk c on (c.hypertable_id = h.id)
join _timescaledb_catalog.dimension_slice ds on (ds.chunk_id = c.id)
join _timescaledb_catalog.dimension d on (d.id = ds.dimension_id)
where h.table_name = 'mergeme'
order by d.id, c.id, ds.range_start, ds.range_end;

create view orphaned_slices as
select ds.id, format('constraint_%s', ds.id)::name as constraint_name
from _timescaledb_catalog.dimension_slice ds
left join _timescaledb_catalog.chunk c on (c.id = ds.chunk_id)
where c.id is null;


-----------------
-- Setup table --
-----------------
create table mergeme (time timestamptz not null, device int, temp float);
select create_hypertable('mergeme', 'time', 'device', 3, chunk_time_interval => interval '1 day');

-- Create helper view for chunk information
create view chunk_info as
select relname as chunk, amname as tam, pg_get_expr(conbin, ch) checkconstraint
from pg_class cl
join pg_am am on (cl.relam = am.oid)
join show_chunks('mergeme') ch on (cl.oid = ch)
join pg_constraint con on (con.conrelid = ch)
where con.contype = 'c'
order by 1,2,3 desc;

--
-- Insert data to create two chunks with same time ranges like this:
-- _______
-- |     |
-- |  1  |
-- |_____|
-- |     |
-- |  2  |
-- |_____|
---
insert into mergeme values ('2024-01-01', 1, 1.0), ('2024-01-01', 2, 2.0);

-- Show chunks and check constraints
select * from chunk_info;

-- Show partition layout
select * from partitions;

-- Now merge chunk 1 and 2:
begin;
call merge_chunks('_timescaledb_internal._hyper_1_1_chunk', '_timescaledb_internal._hyper_1_2_chunk');
select * from _timescaledb_internal._hyper_1_1_chunk;
select reltuples from pg_class where oid='_timescaledb_internal._hyper_1_1_chunk'::regclass;
select * from partitions;
select count(*) as num_orphaned_slices from orphaned_slices;
select * from chunk_info;
select * from mergeme;
rollback;


-- create a new chunk as a third space partition
-- _______
-- |     |
-- |  1  |
-- |_____|
-- |     |
-- |  2  |
-- |_____|
-- |     |
-- |  3  |
-- |_____|
---

insert into mergeme values ('2024-01-01', 3, 3.0);

-- Test some basic error cases
\set ON_ERROR_STOP 0
-- Can't merge chunk 1 and 3
call merge_chunks('_timescaledb_internal._hyper_1_1_chunk', '_timescaledb_internal._hyper_1_3_chunk');
call merge_chunks(NULL);
call merge_chunks_concurrently(NULL::regclass[]);
call merge_chunks(NULL, NULL);
call merge_chunks(999999,999991);
call merge_chunks(ARRAY['_timescaledb_internal._hyper_1_1_chunk']);
call merge_chunks('_timescaledb_internal._hyper_1_1_chunk', NULL);
call merge_chunks(ARRAY['_timescaledb_internal._hyper_1_1_chunk', NULL]);
call merge_chunks('_timescaledb_internal._hyper_1_1_chunk', '_timescaledb_internal._hyper_1_1_chunk');


-- Check permissions
reset role;
set role :ROLE_1;
call merge_chunks('_timescaledb_internal._hyper_1_1_chunk', '_timescaledb_internal._hyper_1_2_chunk');
reset role;
set role :ROLE_DEFAULT_PERM_USER;
\set ON_ERROR_STOP 1

-- Show new partition
select * from partitions;

begin;
-- Should be able to merge all three chunks
call merge_chunks(ARRAY['_timescaledb_internal._hyper_1_3_chunk', '_timescaledb_internal._hyper_1_1_chunk', '_timescaledb_internal._hyper_1_2_chunk']);
select * from partitions;
-- Note that no space partition CHECK constraint is added because it
-- now covers the entire range from -inf to +inf.
select count(*) as num_orphaned_slices from orphaned_slices;
select * from chunk_info;
select * from mergeme;
rollback;

-- create two new chunks, 4 and 5, as follows:
-- _____________      _______
-- |     |     |      |     |
-- |  1  |  4  |      |  5  |
-- |_____|_____|      |_____|
-- |     |
-- |  2  |
-- |_____|
-- |     |
-- |  3  |
-- |_____|
---
insert into mergeme values ('2024-01-02', 1, 4.0), ('2024-01-04', 1, 5.0);

-- Show new partitions
select * from partitions;

\set ON_ERROR_STOP 0
-- can't merge 3 and 4
call merge_chunks('_timescaledb_internal._hyper_1_3_chunk', '_timescaledb_internal._hyper_1_4_chunk');
-- can't merge 1 and 5
call merge_chunks('_timescaledb_internal._hyper_1_1_chunk', '_timescaledb_internal._hyper_1_5_chunk');
-- can't merge 2 and 4
call merge_chunks('_timescaledb_internal._hyper_1_2_chunk', '_timescaledb_internal._hyper_1_4_chunk');
-- can't merge 4 and 5
call merge_chunks('_timescaledb_internal._hyper_1_5_chunk', '_timescaledb_internal._hyper_1_4_chunk');
-- currently can't merge 1,2,3,4 due to limitation in how we validate the merge
call merge_chunks(ARRAY['_timescaledb_internal._hyper_1_3_chunk', '_timescaledb_internal._hyper_1_2_chunk', '_timescaledb_internal._hyper_1_4_chunk', '_timescaledb_internal._hyper_1_1_chunk']);

begin;
-- Should be able to merge all three chunks 1,2,3
call merge_chunks(ARRAY['_timescaledb_internal._hyper_1_1_chunk', '_timescaledb_internal._hyper_1_2_chunk', '_timescaledb_internal._hyper_1_3_chunk']);
-- But merging the merged 1,2,3 chunk with 4 is currently not
-- possible, although we could do it in theory
call merge_chunks('_timescaledb_internal._hyper_1_1_chunk', '_timescaledb_internal._hyper_1_4_chunk');
rollback;
\set ON_ERROR_STOP 1

alter table mergeme set (timescaledb.compress_orderby='time', timescaledb.compress_segmentby='device');
select compress_chunk('_timescaledb_internal._hyper_1_1_chunk');
select compress_chunk('_timescaledb_internal._hyper_1_3_chunk');

-- Test merging compressed chunks
begin;
select * from chunk_info;

select * from _timescaledb_catalog.compression_chunk_size order by chunk_id;

call merge_chunks('{_timescaledb_internal._hyper_1_1_chunk, _timescaledb_internal._hyper_1_2_chunk, _timescaledb_internal._hyper_1_3_chunk}');
select * from _timescaledb_catalog.compression_chunk_size order by chunk_id;
select * from chunk_info;
select count(*) as num_orphaned_slices from orphaned_slices;
select * from mergeme;
rollback;

-- Test mixing hypercore TAM with compression without TAM
select * from chunk_info;

begin;
select sum(temp) from mergeme;
call merge_chunks('{_timescaledb_internal._hyper_1_1_chunk, _timescaledb_internal._hyper_1_2_chunk, _timescaledb_internal._hyper_1_3_chunk}');
select * from chunk_info;
select count(*) as num_orphaned_slices from orphaned_slices;
select sum(temp) from mergeme;
rollback;


select * from chunk_info;

-- Only Hypercore TAM and non-compressed chunks

begin;
select sum(temp) from mergeme;
call merge_chunks('{_timescaledb_internal._hyper_1_1_chunk, _timescaledb_internal._hyper_1_2_chunk, _timescaledb_internal._hyper_1_3_chunk}');
select * from chunk_info;
select count(*) as num_orphaned_slices from orphaned_slices;
select sum(temp) from mergeme;

-- Test that indexes work after merge
set enable_seqscan = false;
analyze mergeme;
explain (buffers off, costs off)
select * from mergeme where device = 1;
select * from mergeme where device = 1;
select * from _timescaledb_internal._hyper_1_1_chunk where device = 1;
reset enable_seqscan;
rollback;

---
--- Merge hypercore TAM into compressed chunk without TAM
---
begin;
select * from chunk_info;
select compress_chunk('_timescaledb_internal._hyper_1_2_chunk');

select sum(temp) from mergeme;
call merge_chunks('{_timescaledb_internal._hyper_1_2_chunk, _timescaledb_internal._hyper_1_3_chunk}');
select * from chunk_info;
select count(*) as num_orphaned_slices from orphaned_slices;
select sum(temp) from mergeme;
rollback;

---
-- Test some error cases when merging chunks with non-chunks or chunks
-- from other hypertables
---
-- Decompress all chunks to ensure we only have non-compressed chunks
select decompress_chunk(ch) from show_chunks('mergeme') ch;

-- Create a non-chunk table
create table mergeme_too(time timestamptz not null, device int, temp float);
select create_hypertable('mergeme_too', 'time', 'device', 3, chunk_time_interval => interval '1 day');
create table mergeme_regular(time timestamptz not null, device int, temp float);

insert into mergeme_too values ('2024-01-01', 1, 1.0);
insert into mergeme_regular select * from mergeme_too;

create materialized view mergeme_mat as
select * from mergeme_too where device=1;

select * from show_chunks('mergeme_too');


\set ON_ERROR_STOP 0
-- Merge chunk and regular table
call merge_chunks('_timescaledb_internal._hyper_1_1_chunk', 'mergeme_regular');
call merge_chunks('mergeme_regular', '_timescaledb_internal._hyper_1_1_chunk');
call merge_chunks('_timescaledb_internal._hyper_1_1_chunk', 'mergeme_mat');
-- Merge chunks from different hypertables
call merge_chunks('_timescaledb_internal._hyper_1_1_chunk', '_timescaledb_internal._hyper_3_6_chunk');

-- Merge with unsupported access method
alter table _timescaledb_internal._hyper_1_1_chunk set access method testam;
call merge_chunks('_timescaledb_internal._hyper_1_1_chunk', '_timescaledb_internal._hyper_1_2_chunk');
alter table _timescaledb_internal._hyper_1_1_chunk set access method heap;

-- Merge OSM chunks
reset role;
update _timescaledb_catalog.chunk ch set osm_chunk = true where relid = '_timescaledb_internal._hyper_1_1_chunk'::regclass;
set role :ROLE_DEFAULT_PERM_USER;

call merge_chunks('_timescaledb_internal._hyper_1_1_chunk', '_timescaledb_internal._hyper_1_2_chunk');
reset role;
update _timescaledb_catalog.chunk ch set osm_chunk = false where relid = '_timescaledb_internal._hyper_1_1_chunk'::regclass;
set role :ROLE_DEFAULT_PERM_USER;

-- Merge frozen chunks
select _timescaledb_functions.freeze_chunk('_timescaledb_internal._hyper_1_1_chunk');
call merge_chunks('_timescaledb_internal._hyper_1_1_chunk', '_timescaledb_internal._hyper_1_2_chunk');
call merge_chunks('_timescaledb_internal._hyper_1_2_chunk', '_timescaledb_internal._hyper_1_1_chunk');
select _timescaledb_functions.unfreeze_chunk('_timescaledb_internal._hyper_1_1_chunk');

\set ON_ERROR_STOP 1


-- Set seed to consistently generate same data and same set of chunks
select setseed(0.2);
-- Test merge with bigger data set and chunks with more blocks. Build the
-- indexes after the insert since that is much faster.
drop index mergeme_time_idx;
drop index mergeme_device_time_idx;
insert into mergeme (time, device, temp)
select t, ceil(random()*10), random()*40
from generate_series('2024-01-01'::timestamptz, '2024-01-04', '0.5s') t;
create index mergeme_device_time_idx on mergeme (device, time desc);
create index mergeme_time_idx on mergeme (time desc);

-- Compress two chunks, one using access method
select compress_chunk('_timescaledb_internal._hyper_1_1_chunk');

-- Show partitions before merge
select * from partitions;

-- Show which chunks are compressed. Their compression_chunk_size
-- metadata should be merged.
select chunk_name from timescaledb_information.chunks
where is_compressed=true order by chunk_name;

--
-- Check that compression_chunk_size stats are also merged when we
-- merge compressed chunks.
--
-- Use a view to compare merged stats against the total sum of that
-- stats for all chunks. There are only two compressed chunks, 1 and
-- 2. Show each chunks stats as the fraction of the total size. This
-- is to make the test work across different architectures that show
-- slightly different absolute disk sizes.
---
select
    sum(ccs.uncompressed_heap_size) as total_uncompressed_heap_size,
    sum(ccs.uncompressed_toast_size) as total_uncompressed_toast_size,
    sum(ccs.uncompressed_index_size) as total_uncompressed_index_size,
    sum(ccs.compressed_heap_size) as total_compressed_heap_size,
    sum(ccs.compressed_toast_size) as total_compressed_toast_size,
    sum(ccs.compressed_index_size) as total_compressed_index_size,
    sum(ccs.numrows_pre_compression) as total_numrows_pre_compression,
    sum(ccs.numrows_post_compression) as total_numrows_post_compression,
    sum(ccs.numrows_frozen_immediately) as total_numrows_frozen_immediately
from _timescaledb_catalog.compression_chunk_size ccs \gset

-- View to show current chunk compression size stats as a fraction of
-- the totals.
create view compression_size_fraction as
select
    ccs.chunk_id,
    round(ccs.uncompressed_heap_size::numeric / :total_uncompressed_heap_size, 1) as uncompressed_heap_size_fraction,
    ccs.uncompressed_toast_size::numeric as uncompressed_toast_size_fraction,
    round(ccs.uncompressed_index_size::numeric / :total_uncompressed_index_size, 1) as uncompressed_index_size_fraction,
    round(ccs.compressed_heap_size::numeric / :total_compressed_heap_size, 1) as compressed_heap_size_fraction,
    round(ccs.compressed_toast_size::numeric / :total_compressed_toast_size, 1) as compressed_toast_size_fraction,
    round(ccs.compressed_index_size::numeric / :total_compressed_index_size, 1) as compressed_index_size_fraction,
    round(ccs.numrows_pre_compression ::numeric/ :total_numrows_pre_compression, 1) as numrows_pre_compression_fraction,
    round(ccs.numrows_post_compression::numeric / :total_numrows_post_compression, 1) as numrows_post_compression_fraction,
    round(ccs.numrows_frozen_immediately::numeric / :total_numrows_frozen_immediately, 1) as numrows_frozen_immediately_fraction
from _timescaledb_catalog.compression_chunk_size ccs
order by chunk_id;

\set ON_ERROR_STOP 0
-- Test blocked multi-dimensional merges
set timescaledb.enable_merge_multidim_chunks = false;
call merge_chunks(ARRAY['_timescaledb_internal._hyper_1_1_chunk', '_timescaledb_internal._hyper_1_4_chunk','_timescaledb_internal._hyper_1_5_chunk', '_timescaledb_internal._hyper_1_9_chunk']);
set timescaledb.enable_merge_multidim_chunks = true;
\set ON_ERROR_STOP 1

--
-- Merge all chunks until only 1 remains.  Also check that metadata is
-- merged.
---
begin;
select * from compression_size_fraction;
select count(*), sum(device), round(sum(temp)::numeric, 4) from mergeme;
call merge_chunks(ARRAY['_timescaledb_internal._hyper_1_1_chunk', '_timescaledb_internal._hyper_1_4_chunk','_timescaledb_internal._hyper_1_5_chunk', '_timescaledb_internal._hyper_1_9_chunk']);

select count(*), sum(device), round(sum(temp)::numeric, 4) from mergeme;
select * from partitions;
call merge_chunks(ARRAY['_timescaledb_internal._hyper_1_2_chunk', '_timescaledb_internal._hyper_1_7_chunk','_timescaledb_internal._hyper_1_10_chunk', '_timescaledb_internal._hyper_1_12_chunk']);

select count(*), sum(device), round(sum(temp)::numeric, 4) from mergeme;
select * from partitions;
call merge_chunks(ARRAY['_timescaledb_internal._hyper_1_3_chunk', '_timescaledb_internal._hyper_1_8_chunk','_timescaledb_internal._hyper_1_11_chunk', '_timescaledb_internal._hyper_1_13_chunk']);

-- Final merge, involving the two compressed chunks 1 and 2. The stats
-- should also be merged.
select * from compression_size_fraction;
select count(*), sum(device), round(sum(temp)::numeric, 4) from mergeme;
select * from partitions;
call merge_chunks(ARRAY['_timescaledb_internal._hyper_1_3_chunk', '_timescaledb_internal._hyper_1_1_chunk','_timescaledb_internal._hyper_1_2_chunk']);
select * from compression_size_fraction;
select count(*), sum(device), round(sum(temp)::numeric, 4) from mergeme;
select * from partitions;
select * from chunk_info;
rollback;

----------------------------
-- Test concurrent merges --
----------------------------

create view chunks_being_merged as
select
    chunk_relid,
    n as new_chunk_id,
    (select count(indexrelid::regclass) from pg_index where indrelid=new_relid) as num_new_indexes
from (select *, dense_rank() over (order by new_relid) as n from _timescaledb_catalog.chunk_rewrite) cr ORDER BY chunk_relid::text COLLATE "C";
grant select on chunks_being_merged to public;


-- Concurrent merge cannot run in a transaction block
\set ON_ERROR_STOP 0
begin;
call merge_chunks_concurrently(ARRAY['_timescaledb_internal._hyper_1_1_chunk', '_timescaledb_internal._hyper_1_4_chunk','_timescaledb_internal._hyper_1_5_chunk', '_timescaledb_internal._hyper_1_9_chunk']);
rollback;

select debug_waitpoint_enable('merge_chunks_fail');
call merge_chunks_concurrently(ARRAY['_timescaledb_internal._hyper_1_1_chunk', '_timescaledb_internal._hyper_1_4_chunk','_timescaledb_internal._hyper_1_5_chunk', '_timescaledb_internal._hyper_1_9_chunk']);
\set ON_ERROR_STOP 1

select * from chunks_being_merged;
reset role;

-- Manually drop a temp heap to create a situation where the failed merge heap is already gone.
select new_relid from _timescaledb_catalog.chunk_rewrite
where chunk_relid = '_timescaledb_internal._hyper_1_1_chunk'::regclass \gset
drop table :new_relid;

-- Test that it is only possible to clean up own merges.
set role :ROLE_1;
create table mergeme_role1(time timestamptz not null, device int, temp float);
select create_hypertable('mergeme_role1', 'time', chunk_time_interval => interval '1 day');

insert into mergeme_role1 values ('2024-01-01', 1, 1.0), ('2024-01-02', 2, 2.0);
select show_chunks('mergeme_role1');
select show_chunks('mergeme_role1') as role1_chunk1 order by 1 limit 1 offset 0 \gset
select show_chunks('mergeme_role1') as role1_chunk2 order by 1 limit 1 offset 1 \gset

-- Fail merge to create multiple entries in chunk_rewrite with different owners
\set ON_ERROR_STOP 0
call merge_chunks(:'role1_chunk1', :'role1_chunk2', concurrently => true);
\set ON_ERROR_STOP 1
select * from chunks_being_merged;

set role :ROLE_DEFAULT_PERM_USER;
-- Save non-cleaned information
create table pre_cleaned_chunks as select * from _timescaledb_catalog.chunk_rewrite;

-- Should only clean up its own failed merges
call _timescaledb_functions.chunk_rewrite_cleanup();
select * from chunks_being_merged;

set role :ROLE_1;

call _timescaledb_functions.chunk_rewrite_cleanup();
-- Everything cleaned up
select * from chunks_being_merged;

set role :ROLE_DEFAULT_PERM_USER;

-- None of the pre-cleaned chunks should remain after cleanup. Check by joining
-- the pre-cleaned relids with pg_class. The count of the join should be zero if the
-- relations no longer exist in pg_class.
select count(*) from pre_cleaned_chunks;
select count(*) from pre_cleaned_chunks cc join pg_class c on (c.oid = cc.new_relid);

-- Fail merges again to test superuser cleanup
\set ON_ERROR_STOP 0
call merge_chunks_concurrently(ARRAY['_timescaledb_internal._hyper_1_1_chunk', '_timescaledb_internal._hyper_1_4_chunk','_timescaledb_internal._hyper_1_5_chunk', '_timescaledb_internal._hyper_1_9_chunk']);
set role :ROLE_1;
call merge_chunks(:'role1_chunk1', :'role1_chunk2', concurrently => true);
\set ON_ERROR_STOP 1
set role :ROLE_DEFAULT_PERM_USER;
select debug_waitpoint_release('merge_chunks_fail');

select * from chunks_being_merged;
-- Reset to superuser
reset role;
select current_user;
call _timescaledb_functions.chunk_rewrite_cleanup();
select * from chunks_being_merged;

drop table pre_cleaned_chunks;

-- Test successful merges in concurrent mode
call merge_chunks('_timescaledb_internal._hyper_1_1_chunk', '_timescaledb_internal._hyper_1_4_chunk', concurrently => true);
call merge_chunks_concurrently(ARRAY['_timescaledb_internal._hyper_1_1_chunk', '_timescaledb_internal._hyper_1_5_chunk', '_timescaledb_internal._hyper_1_9_chunk']);

drop view chunks_being_merged;

-- Test: Verify merged chunks remain in publication
\c :TEST_DBNAME :ROLE_SUPERUSER
SET timescaledb.enable_chunk_auto_publication = true;

CREATE TABLE pub_merge_test(time timestamptz not null, device int, temp float);
SELECT create_hypertable('pub_merge_test', 'time', chunk_time_interval => interval '1 day');

-- Insert data to create multiple chunks
INSERT INTO pub_merge_test VALUES
    ('2024-01-01 01:00', 1, 1.0),
    ('2024-01-02 01:00', 2, 2.0);

-- Create publication
-- This suite runs at wal_level = replica, so hide the warning about that
SET client_min_messages TO error;
CREATE PUBLICATION test_merge_pub FOR TABLE pub_merge_test;
RESET client_min_messages;

-- Verify chunks before merge
SELECT schemaname, tablename
FROM pg_publication_tables
WHERE pubname = 'test_merge_pub'
ORDER BY schemaname, tablename;

-- Merge chunks
SELECT show_chunks('pub_merge_test') as chunk1 ORDER BY 1 LIMIT 1 OFFSET 0 \gset
SELECT show_chunks('pub_merge_test') as chunk2 ORDER BY 1 LIMIT 1 OFFSET 1 \gset
CALL merge_chunks(:'chunk1', :'chunk2');

-- Verify merged chunk remains in publication
SELECT schemaname, tablename
FROM pg_publication_tables
WHERE pubname = 'test_merge_pub'
ORDER BY schemaname, tablename;

-- Cleanup
DROP PUBLICATION test_merge_pub CASCADE;
DROP TABLE pub_merge_test CASCADE;

-- Test merging chunks compressed with different compression settings.

\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
CREATE TABLE compress_settings_merge(
    time   timestamptz NOT NULL,
    device int,
    name   text,
    temp   float8,
    val    int
);
SELECT create_hypertable('compress_settings_merge', 'time', chunk_time_interval => INTERVAL '1 day');

INSERT INTO compress_settings_merge VALUES
    ('2024-01-01 12:00', 1, 'one', 1.5, 100),
    ('2024-01-02 12:00', 2, 'two', 2.5, 200);

SELECT relid::text AS first_chunk
FROM _timescaledb_catalog.chunk
WHERE hypertable_id = (SELECT id FROM _timescaledb_catalog.hypertable WHERE table_name='compress_settings_merge')
ORDER BY id LIMIT 1 \gset
SELECT relid::text AS second_chunk
FROM _timescaledb_catalog.chunk
WHERE hypertable_id = (SELECT id FROM _timescaledb_catalog.hypertable WHERE table_name='compress_settings_merge')
ORDER BY id OFFSET 1 LIMIT 1 \gset

-- Variant 1: change compress_segmentby between compressions.
BEGIN;
ALTER TABLE compress_settings_merge SET (timescaledb.compress, timescaledb.compress_segmentby='device');
SELECT compress_chunk(:'first_chunk');

ALTER TABLE compress_settings_merge SET (timescaledb.compress, timescaledb.compress_segmentby='name');
SELECT compress_chunk(:'second_chunk');

\set ON_ERROR_STOP 0
CALL merge_chunks(ARRAY[:'first_chunk', :'second_chunk']::regclass[]);
SELECT * FROM compress_settings_merge ORDER BY time;
\set ON_ERROR_STOP 1
ROLLBACK;

-- Variant 2: change compress_orderby between compressions.
BEGIN;
ALTER TABLE compress_settings_merge SET (timescaledb.compress, timescaledb.compress_segmentby='device', timescaledb.compress_orderby='time');
SELECT compress_chunk(:'first_chunk');

ALTER TABLE compress_settings_merge SET (timescaledb.compress, timescaledb.compress_segmentby='device', timescaledb.compress_orderby='val DESC');
SELECT compress_chunk(:'second_chunk');

\set ON_ERROR_STOP 0
CALL merge_chunks(ARRAY[:'first_chunk', :'second_chunk']::regclass[]);
SELECT * FROM compress_settings_merge ORDER BY time;
\set ON_ERROR_STOP 1
ROLLBACK;

DROP TABLE compress_settings_merge;

-- Concurrent merge of compressed chunks: chunk_rewrite cleanup must not drop
-- the new compressed transient heap when cascading through non-result chunks.
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
CREATE TABLE concurrent_compressed_merge(
    time timestamptz NOT NULL, device int, temp float8
);
SELECT create_hypertable('concurrent_compressed_merge', 'time',
                         chunk_time_interval => INTERVAL '1 day');
ALTER TABLE concurrent_compressed_merge
    SET (timescaledb.compress, timescaledb.compress_segmentby='device');
INSERT INTO concurrent_compressed_merge VALUES
    ('2024-01-01 12:00', 1, 1.5),
    ('2024-01-02 12:00', 2, 2.5);
SELECT compress_chunk(ch) FROM show_chunks('concurrent_compressed_merge') ch;

SELECT relid::text AS ccm_c1
  FROM _timescaledb_catalog.chunk
 WHERE hypertable_id = (SELECT id FROM _timescaledb_catalog.hypertable WHERE table_name='concurrent_compressed_merge')
 ORDER BY id LIMIT 1 \gset
SELECT relid::text AS ccm_c2
  FROM _timescaledb_catalog.chunk
 WHERE hypertable_id = (SELECT id FROM _timescaledb_catalog.hypertable WHERE table_name='concurrent_compressed_merge')
 ORDER BY id OFFSET 1 LIMIT 1 \gset

CALL merge_chunks(:'ccm_c1'::regclass, :'ccm_c2'::regclass, concurrently => true);

SELECT count(*) AS rows_after, count(DISTINCT show_chunks) AS chunks_after
FROM concurrent_compressed_merge,
     show_chunks('concurrent_compressed_merge');

DROP TABLE concurrent_compressed_merge;

-- Test merging compressed chunks whose sparse indexes are logically the same
-- but the JSONB entries mismatch
CREATE TABLE merge_sparse_order(
    time timestamptz NOT NULL,
    device int,
    temp float8,
    val int
);
SELECT create_hypertable('merge_sparse_order', 'time', chunk_time_interval => INTERVAL '1 day');

INSERT INTO merge_sparse_order
SELECT t, (i % 10) + 1, random() * 100, (i * 7) % 13
FROM generate_series('2024-01-01 2:00'::timestamptz, '2024-01-01 23:59', '1 minute') t,
     generate_series(1, 5) i;
INSERT INTO merge_sparse_order
SELECT t, (i % 10) + 1, random() * 100, (i * 7) % 13
FROM generate_series('2024-01-02 2:00'::timestamptz, '2024-01-02 23:59', '1 minute') t,
     generate_series(1, 5) i;

SELECT relid::text AS mso_c1
  FROM _timescaledb_catalog.chunk
 WHERE hypertable_id = (SELECT id FROM _timescaledb_catalog.hypertable
                         WHERE table_name = 'merge_sparse_order')
 ORDER BY id LIMIT 1 \gset
SELECT relid::text AS mso_c2
  FROM _timescaledb_catalog.chunk
 WHERE hypertable_id = (SELECT id FROM _timescaledb_catalog.hypertable
                         WHERE table_name = 'merge_sparse_order')
 ORDER BY id OFFSET 1 LIMIT 1 \gset

ALTER TABLE merge_sparse_order SET (
    timescaledb.compress,
    timescaledb.compress_orderby = 'time',
    timescaledb.compress_index = 'bloom("device"), minmax("temp"), bloom("device","val")'
);
SELECT compress_chunk(:'mso_c1');

ALTER TABLE merge_sparse_order SET (
    timescaledb.compress,
    timescaledb.compress_orderby = 'time',
    timescaledb.compress_index = 'minmax("temp"), bloom("device")'
);
SELECT compress_chunk(:'mso_c2');

-- have different sparse indexes
SELECT relid, index FROM _timescaledb_catalog.compression_settings ORDER BY relid::text COLLATE "C";

-- Merge should not succeed
\set ON_ERROR_STOP 0
CALL merge_chunks(:'mso_c1'::regclass, :'mso_c2'::regclass);
\set ON_ERROR_STOP 1

ALTER TABLE merge_sparse_order SET (
    timescaledb.compress,
    timescaledb.compress_orderby = 'time',
    timescaledb.compress_index = 'bloom("val","device"), minmax("temp"), bloom("device")'
);

SELECT compress_chunk(decompress_chunk(:'mso_c2'));

-- have different JSONB but same logical sparse indexes
SELECT relid, index FROM _timescaledb_catalog.compression_settings ORDER BY relid::text COLLATE "C";

-- Merge should succeed
CALL merge_chunks(:'mso_c1'::regclass, :'mso_c2'::regclass);

SELECT relid, index FROM _timescaledb_catalog.compression_settings ORDER BY relid::text COLLATE "C";

DROP TABLE merge_sparse_order;

-- Merge chunks with different attribute layouts due to dropped columns
CREATE TABLE merge_layout(time timestamptz NOT NULL, removed text, amount numeric, count int);
SELECT create_hypertable('merge_layout', by_range('time', interval '1 day'));
INSERT INTO merge_layout VALUES ('2026-01-01 12:00+00', 'old', 12.5, 1);
ALTER TABLE merge_layout DROP COLUMN removed;
INSERT INTO merge_layout VALUES ('2026-01-02 12:00+00', 25.5, 2);
INSERT INTO merge_layout VALUES ('2026-01-03 12:00+00', 37.5, 3);
ALTER TABLE merge_layout DROP COLUMN count;
ALTER TABLE merge_layout ADD COLUMN count int;
INSERT INTO merge_layout VALUES ('2026-01-04 12:00+00', 50.5, 4);
INSERT INTO merge_layout VALUES ('2026-01-05 12:00+00', 62.5, 5);
SELECT array_agg(c ORDER BY c) AS chunks FROM show_chunks('merge_layout') c \gset

-- Result chunk has more attributes than the other chunk
CALL merge_chunks((:'chunks'::text[])[1]::regclass, (:'chunks'::text[])[2]::regclass);
-- Compressed result chunk has fewer attributes than the other chunk
ALTER TABLE merge_layout SET (timescaledb.compress, timescaledb.compress_orderby = 'time');
SELECT compress_chunk((:'chunks'::text[])[4]::regclass);
CALL merge_chunks_concurrently(ARRAY[(:'chunks'::text[])[3]::regclass, (:'chunks'::text[])[4]::regclass]);
SELECT * FROM merge_layout ORDER BY time;

-- Compressed relations with different attribute layouts
SELECT compress_chunk(show_chunks('merge_layout'));
ALTER TABLE merge_layout DROP COLUMN amount;
INSERT INTO merge_layout VALUES ('2026-01-06 12:00+00', 6);
SELECT compress_chunk(show_chunks('merge_layout', newer_than => '2026-01-06 00:00+00'::timestamptz));
SELECT array_agg(c ORDER BY c) AS chunks FROM show_chunks('merge_layout') c \gset
CALL merge_chunks(:'chunks'::regclass[]);
SELECT * FROM merge_layout ORDER BY time;

DROP TABLE merge_layout;

-- Merge chunks with different attribute layouts and dead or updated tuples
CREATE TABLE merge_layout_dead(time timestamptz NOT NULL, removed text, value int);
SELECT create_hypertable('merge_layout_dead', by_range('time', interval '1 day'));
INSERT INTO merge_layout_dead VALUES ('2026-01-01 01:00+00', 'old', 1), ('2026-01-01 02:00+00', 'old', 2);
ALTER TABLE merge_layout_dead DROP COLUMN removed;
INSERT INTO merge_layout_dead VALUES ('2026-01-02 01:00+00', 11), ('2026-01-02 02:00+00', 12),
	('2026-01-02 03:00+00', 13), ('2026-01-02 04:00+00', 14), ('2026-01-02 05:00+00', 15);
DELETE FROM merge_layout_dead WHERE value = 11;
UPDATE merge_layout_dead SET value = 120 WHERE value = 12;
UPDATE merge_layout_dead SET value = 1200 WHERE value = 120;
SELECT array_agg(c ORDER BY c) AS chunks FROM show_chunks('merge_layout_dead') c \gset
BEGIN;
DELETE FROM merge_layout_dead WHERE value = 13;
UPDATE merge_layout_dead SET value = 140 WHERE value = 14;
CALL merge_chunks(:'chunks'::regclass[]);
SELECT * FROM merge_layout_dead ORDER BY time;
COMMIT;
SELECT * FROM merge_layout_dead ORDER BY time;

DROP TABLE merge_layout_dead;

-- Issue #10691: after merging compressed chunks with non-partition orderby columns
-- the resulting chunk should be marked "unordered" as input chunks' batches may overlap
CREATE TABLE t_10691 (ts timestamptz NOT NULL, c1 int8 NOT NULL, c2 int8 NOT NULL);
SELECT FROM create_hypertable('t_10691', 'ts', chunk_time_interval => interval '7 days');
ALTER TABLE t_10691 SET (timescaledb.compress, timescaledb.compress_segmentby = '',
                   timescaledb.compress_orderby = 'c1 DESC NULLS FIRST, ts ASC, c2 DESC');
INSERT INTO t_10691 SELECT '2024-01-01'::timestamptz + i * interval '1 minute', (i * 7919) % 300, i
              FROM generate_series(1, 2500) i;
INSERT INTO t_10691 SELECT '2024-01-10'::timestamptz + i * interval '1 minute', (i * 104729) % 300, i
              FROM generate_series(1, 2500) i;
SET timescaledb.compression_batch_size_limit = 1000;
SELECT count(compress_chunk(c)) FROM show_chunks('t_10691') c;

-- 300
SELECT count(DISTINCT c1) FROM t_10691;

-- merge the two oldest chunks by range, whatever their names
SELECT array_agg(format('%I.%I', chunk_schema, chunk_name)::regclass) as cs
FROM (SELECT * FROM timescaledb_information.chunks WHERE hypertable_name = 't_10691' ORDER BY range_start LIMIT 2) c \gset

CALL merge_chunks(:'cs');

-- Should be 300
SELECT count(DISTINCT c1) FROM t_10691;

-- Merged chunk should be unordered
SELECT _timescaledb_functions.chunk_status_text(chunk) FROM show_chunks('t_10691') chunk order by chunk;

-- decompress both chunks, then compress one chunk only, then merge both chunks:
-- result should be ordered as only one compressed chunk participates in the merge
SELECT count(decompress_chunk(c)) FROM show_chunks('t_10691') c;
SELECT chunk FROM show_chunks('t_10691') chunk ORDER BY 1 LIMIT 1 \gset
SELECT FROM compress_chunk(:'chunk');

SELECT array_agg(c ORDER BY c) as cs FROM show_chunks('t_10691') c \gset
CALL merge_chunks(:'cs');

-- Should be 300
SELECT count(DISTINCT c1) FROM t_10691;

-- Merged chunk should be ordered
SELECT _timescaledb_functions.chunk_status_text(chunk) FROM show_chunks('t_10691') chunk order by chunk;

drop table t_10691 cascade;

-- When 1st orderby column is time partition column we do not mark merged chunk UNORDERED for one-dimension merge
-------------------------------------------------------------------------------------------------------------

-- Orderby on time partition column only
CREATE TABLE t_10691 (ts timestamptz NOT NULL, c1 int8 NOT NULL, c2 int8 NOT NULL);
SELECT FROM create_hypertable('t_10691', 'ts', chunk_time_interval => interval '7 days');
ALTER TABLE t_10691 SET (timescaledb.compress, timescaledb.compress_segmentby = '',
                   timescaledb.compress_orderby = 'ts ASC');
INSERT INTO t_10691 SELECT '2024-01-01'::timestamptz + i * interval '1 minute', (i * 7919) % 300, i
              FROM generate_series(1, 2500) i;
INSERT INTO t_10691 SELECT '2024-01-10'::timestamptz + i * interval '1 minute', (i * 104729) % 300, i
              FROM generate_series(1, 2500) i;
SET timescaledb.compression_batch_size_limit = 1000;
SELECT count(compress_chunk(c)) FROM show_chunks('t_10691') c;

-- 300
SELECT count(DISTINCT c1) FROM t_10691;

-- merge the two oldest chunks by range, whatever their names
SELECT array_agg(format('%I.%I', chunk_schema, chunk_name)::regclass) as cs
FROM (SELECT * FROM timescaledb_information.chunks WHERE hypertable_name = 't_10691' ORDER BY range_start LIMIT 2) c \gset

CALL merge_chunks(:'cs');

-- Should be 300
SELECT count(DISTINCT c1) FROM t_10691;

-- Merged chunk should be ordered
SELECT _timescaledb_functions.chunk_status_text(chunk) FROM show_chunks('t_10691') chunk order by chunk;

drop table t_10691 cascade;

-- 1st orderby column is time partition column, plus more orderby columns
CREATE TABLE t_10691 (ts timestamptz NOT NULL, c1 int8 NOT NULL, c2 int8 NOT NULL);
SELECT FROM create_hypertable('t_10691', 'ts', chunk_time_interval => interval '7 days');
ALTER TABLE t_10691 SET (timescaledb.compress, timescaledb.compress_segmentby = '',
                   timescaledb.compress_orderby = 'ts, c1');
INSERT INTO t_10691 SELECT '2024-01-01'::timestamptz + i * interval '1 minute', (i * 7919) % 300, i
              FROM generate_series(1, 2500) i;
INSERT INTO t_10691 SELECT '2024-01-10'::timestamptz + i * interval '1 minute', (i * 104729) % 300, i
              FROM generate_series(1, 2500) i;
SET timescaledb.compression_batch_size_limit = 1000;
SELECT count(compress_chunk(c)) FROM show_chunks('t_10691') c;

-- 300
SELECT count(DISTINCT c1) FROM t_10691;

-- merge the two oldest chunks by range, whatever their names
SELECT array_agg(format('%I.%I', chunk_schema, chunk_name)::regclass) as cs
FROM (SELECT * FROM timescaledb_information.chunks WHERE hypertable_name = 't_10691' ORDER BY range_start LIMIT 2) c \gset

CALL merge_chunks(:'cs');

-- Should be 300
SELECT count(DISTINCT c1) FROM t_10691;

-- Merged chunk should be ordered
SELECT _timescaledb_functions.chunk_status_text(chunk) FROM show_chunks('t_10691') chunk order by chunk;

drop table t_10691 cascade;

-- When all orderby columns in multidimensional merge are time partition or space partition columns,
-- batches in different chunks can still overlap on space partition columns, mark the result UNORDERED

-- Multi-dimension merge on batches ordered on time and space partitions
CREATE TABLE t_10691 (ts timestamptz NOT NULL, device int NOT NULL, temp int NOT NULL);
SELECT FROM create_hypertable('t_10691', 'ts', chunk_time_interval => interval '7 days');

DO $$ BEGIN PERFORM add_dimension('t_10691', by_hash('device', 2)); EXCEPTION WHEN OTHERS THEN NULL; END $$;

INSERT INTO t_10691 VALUES
  ('2024-01-01 01:00+00', 5, 50),
  ('2024-01-01 02:00+00', 6, 60),
  ('2024-01-10 01:00+00', 1, 10),
  ('2024-01-10 02:00+00', 8, 80);

ALTER TABLE t_10691 SET (timescaledb.compress, timescaledb.compress_segmentby = '', timescaledb.compress_orderby = 'device ASC, ts DESC');
SELECT count(compress_chunk(c)) FROM show_chunks('t_10691') c;

SET timescaledb.enable_merge_multidim_chunks = true;
-- Merge every chunk into one
SELECT array_agg(c ORDER BY c) as cs FROM show_chunks('t_10691') c \gset
CALL merge_chunks(:'cs');
RESET timescaledb.enable_merge_multidim_chunks;

SELECT device, temp FROM t_10691 ORDER BY device;

-- Merged chunk should be unordered
SELECT _timescaledb_functions.chunk_status_text(chunk) FROM show_chunks('t_10691') chunk order by chunk;

drop table t_10691 cascade;

-- Multi-dimension merge on batches ordered on time partition only
CREATE TABLE t_10691 (ts timestamptz NOT NULL, device int NOT NULL, val int NOT NULL);
SELECT FROM create_hypertable('t_10691', 'ts', chunk_time_interval => interval '7 days');

DO $$ BEGIN PERFORM add_dimension('t_10691', by_hash('device', 2)); EXCEPTION WHEN OTHERS THEN NULL; END $$;

INSERT INTO t_10691
  SELECT '2024-01-01'::timestamptz + make_interval(mins => 2*i - 1), 1, 2*i - 1
  FROM generate_series(1, 500) i;
INSERT INTO t_10691
  SELECT '2024-01-01'::timestamptz + make_interval(mins => 2*i), 2, 2*i
  FROM generate_series(1, 500) i;

ALTER TABLE t_10691 SET (timescaledb.compress, timescaledb.compress_segmentby = '', timescaledb.compress_orderby = 'ts');
SELECT count(compress_chunk(c)) FROM show_chunks('t_10691') c;

SET timescaledb.enable_merge_multidim_chunks = true;
-- Merge every chunk into one
SELECT array_agg(c ORDER BY c) as cs FROM show_chunks('t_10691') c \gset
CALL merge_chunks(:'cs');
RESET timescaledb.enable_merge_multidim_chunks;

SELECT val FROM t_10691 ORDER BY ts ASC LIMIT 10;

-- Merged chunk should be unordered
SELECT _timescaledb_functions.chunk_status_text(chunk) FROM show_chunks('t_10691') chunk order by chunk;

drop table t_10691 cascade;

-- Flagged by LLM: When unordered and ordered chunks are merged, mark the result UNORDERED
---------------------------------------------------------------------------------------
CREATE TABLE t_10691 (ts timestamptz NOT NULL, val int NOT NULL);

SELECT FROM create_hypertable('t_10691', 'ts', chunk_time_interval => interval '7 days');

ALTER TABLE t_10691 SET (
  timescaledb.compress,
  timescaledb.compress_segmentby = '',
  timescaledb.compress_orderby = 'ts ASC'
);

-- Chunk A: insert and compress normally (ordered batches)
INSERT INTO t_10691
  SELECT '2024-01-01'::timestamptz + make_interval(hours => i), i
  FROM generate_series(1, 50) i;

SELECT count(compress_chunk(c)) FROM show_chunks('t_10691') c;

-- Chunk B: use direct-compress INSERT in two separate statements
-- to create overlapping compressed batches inside one chunk.
SET timescaledb.enable_direct_compress_insert = true;

INSERT INTO t_10691
  SELECT '2024-01-08'::timestamptz + make_interval(hours => i), 100 + i
  FROM generate_series(1, 50) i;

INSERT INTO t_10691
  SELECT '2024-01-08 00:30:00'::timestamptz + make_interval(hours => i), 200 + i
  FROM generate_series(1, 50) i;

-- Merge every chunk into one
SELECT array_agg(c ORDER BY c) as cs FROM show_chunks('t_10691') c \gset
CALL merge_chunks(:'cs');

-- Read the overlapping-batch region. Correct result interleaves
-- whole-hour (val 101..150) and half-hour (val 201..250) rows.
SELECT ts, val
  FROM t_10691
 WHERE ts >= '2024-01-08'
 ORDER BY ts ASC;

-- Merged chunk should be unordered
SELECT _timescaledb_functions.chunk_status_text(chunk) FROM show_chunks('t_10691') chunk order by chunk;

drop table t_10691 cascade;
RESET timescaledb.enable_direct_compress_insert;

-- A column added with a default after compression keeps its default value
-- when compressed chunks are merged.
create table merge_add_col(time timestamptz not null, device int);
select create_hypertable('merge_add_col', 'time', chunk_time_interval => interval '1 day');
insert into merge_add_col
select t, d from generate_series('2024-01-01'::timestamptz, '2024-01-02 23:00', '1 hour') t, generate_series(1, 3) d;
alter table merge_add_col set (timescaledb.compress, timescaledb.compress_segmentby = 'device');
select count(compress_chunk(c)) from show_chunks('merge_add_col') c;
alter table merge_add_col add column v float8 default 7;
select count(*), min(v), max(v), count(v) from merge_add_col;
select array_agg(c order by c) as cs from show_chunks('merge_add_col') c \gset
call merge_chunks(:'cs');
select count(*) from show_chunks('merge_add_col');
select count(*), min(v), max(v), count(v) from merge_add_col;
select count(*) from merge_add_col where v = 7;
drop table merge_add_col;

-- Compressed data that stores the values of a column added with a default
-- is not rebuilt by a merge.
create table merge_add_col2(time timestamptz not null, device int);
select create_hypertable('merge_add_col2', 'time', chunk_time_interval => interval '1 day');
insert into merge_add_col2
select t, d from generate_series('2024-01-01'::timestamptz, '2024-01-02 23:00', '1 hour') t, generate_series(1, 3) d;
alter table merge_add_col2 add column v float8 default 7;
alter table merge_add_col2 set (timescaledb.compress, timescaledb.compress_segmentby = 'device');
select count(compress_chunk(c)) from show_chunks('merge_add_col2') c;
select array_agg(c order by c) as cs from show_chunks('merge_add_col2') c \gset
select array_agg(compress_relid::oid) as compress_relids_before from _timescaledb_catalog.compression_settings where relid = any(:'cs'::regclass[]) \gset
call merge_chunks(:'cs');
select compress_relid::oid = any(:'compress_relids_before'::oid[]) as kept_compressed_chunk from _timescaledb_catalog.compression_settings s join show_chunks('merge_add_col2') c on s.relid = c;
select count(*), min(v), max(v), count(v) from merge_add_col2;
drop table merge_add_col2;

-- Compressed data relying on a column default is rebuilt without in-memory
-- recompression, also in a concurrent merge.
create table merge_add_col3(time timestamptz not null, device int);
select create_hypertable('merge_add_col3', 'time', chunk_time_interval => interval '1 day');
insert into merge_add_col3
select t, d from generate_series('2024-01-01'::timestamptz, '2024-01-04 23:00', '1 hour') t, generate_series(1, 3) d;
alter table merge_add_col3 set (timescaledb.compress, timescaledb.compress_segmentby = 'device');
select count(compress_chunk(c)) from show_chunks('merge_add_col3') c;
alter table merge_add_col3 add column v float8 default 7;
select array_agg(c order by c) as cs from show_chunks('merge_add_col3') c \gset
set timescaledb.enable_in_memory_recompression = false;
call merge_chunks((:'cs'::regclass[])[1:2]);
reset timescaledb.enable_in_memory_recompression;
select array_agg(c order by c) as cs from show_chunks('merge_add_col3') c \gset
call merge_chunks_concurrently((:'cs'::regclass[])[2:3]);
select count(*) from show_chunks('merge_add_col3');
select count(*), min(v), max(v), count(v) from merge_add_col3;
drop table merge_add_col3;

-- Rebuilding compressed data that relies on a column default keeps the
-- chunk compression settings when the hypertable settings have changed.
create table merge_add_col4(time timestamptz not null, device int, temp float8);
select create_hypertable('merge_add_col4', 'time', chunk_time_interval => interval '1 day');
insert into merge_add_col4
select t, d, d from generate_series('2024-01-01'::timestamptz, '2024-01-04 23:00', '1 hour') t, generate_series(1, 3) d;
alter table merge_add_col4 set (timescaledb.compress, timescaledb.compress_segmentby = 'device', timescaledb.compress_orderby = 'time');
select count(compress_chunk(c)) from show_chunks('merge_add_col4') c;
alter table merge_add_col4 set (timescaledb.compress_orderby = 'temp, time');
alter table merge_add_col4 add column v float8 default 7;
select array_agg(c order by c) as cs from show_chunks('merge_add_col4') c \gset
call merge_chunks((:'cs'::regclass[])[1:2]);
select array_agg(c order by c) as cs from show_chunks('merge_add_col4') c \gset
set timescaledb.enable_in_memory_recompression = false;
call merge_chunks((:'cs'::regclass[])[2:3]);
reset timescaledb.enable_in_memory_recompression;
select s.orderby from _timescaledb_catalog.compression_settings s join show_chunks('merge_add_col4') c on s.relid = c order by c;
select count(*), min(v), max(v), count(v) from merge_add_col4;
drop table merge_add_col4;

-- Merging chunks whose slices cover different dimensions fails
\c :TEST_DBNAME :ROLE_SUPERUSER
CREATE TABLE merge_diff_dims(time timestamptz NOT NULL, device int, val int);
SELECT create_hypertable('merge_diff_dims', 'time', chunk_time_interval => interval '1 day');
SELECT add_dimension('merge_diff_dims', 'device', 2);
INSERT INTO merge_diff_dims VALUES ('2024-01-01 00:00+00', 1, 1), ('2024-01-02 00:00+00', 1, 1);
SELECT chunk_schema || '.' || chunk_name AS "DD_C1"
FROM timescaledb_information.chunks WHERE hypertable_name = 'merge_diff_dims' ORDER BY range_start LIMIT 1 \gset
SELECT chunk_schema || '.' || chunk_name AS "DD_C2"
FROM timescaledb_information.chunks WHERE hypertable_name = 'merge_diff_dims' ORDER BY range_start DESC LIMIT 1 \gset
DELETE FROM _timescaledb_catalog.dimension_slice ds
USING _timescaledb_catalog.chunk c, _timescaledb_catalog.dimension d
WHERE ds.chunk_id = c.id AND ds.dimension_id = d.id
  AND c.relid = :'DD_C2'::regclass AND d.column_name = 'device';
SET timescaledb.enable_merge_multidim_chunks = true;
\set ON_ERROR_STOP 0
CALL merge_chunks(:'DD_C1', :'DD_C2');
CALL merge_chunks(:'DD_C2', :'DD_C1');
\set ON_ERROR_STOP 1
RESET timescaledb.enable_merge_multidim_chunks;
DROP TABLE merge_diff_dims;

-- Concurrent merge cannot run from a function
CREATE TABLE merge_func(time timestamptz NOT NULL, val int);
SELECT table_name FROM create_hypertable('merge_func', 'time', chunk_time_interval => interval '1 day');
INSERT INTO merge_func VALUES ('2024-01-01 00:00+00', 1), ('2024-01-02 00:00+00', 2);
CREATE FUNCTION merge_func_concurrently() RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  chunks regclass[] := (SELECT array_agg(c) FROM show_chunks('merge_func') c);
BEGIN
  CALL merge_chunks_concurrently(chunks);
END
$$;
CREATE FUNCTION merge_func_two_chunks() RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  chunks regclass[] := (SELECT array_agg(c ORDER BY c) FROM show_chunks('merge_func') c);
BEGIN
  CALL merge_chunks(chunks[1], chunks[2], concurrently => true);
END
$$;
CREATE PROCEDURE merge_proc_concurrently() LANGUAGE plpgsql AS $$
DECLARE
  chunks regclass[] := (SELECT array_agg(c) FROM show_chunks('merge_func') c);
BEGIN
  CALL merge_chunks_concurrently(chunks);
END
$$;
\set ON_ERROR_STOP 0
SELECT merge_func_concurrently();
SELECT merge_func_two_chunks();
\set ON_ERROR_STOP 1
SELECT count(*) FROM show_chunks('merge_func');
CALL merge_proc_concurrently();
SELECT count(*) FROM show_chunks('merge_func');
DROP FUNCTION merge_func_concurrently();
DROP FUNCTION merge_func_two_chunks();
DROP PROCEDURE merge_proc_concurrently();
DROP TABLE merge_func;

-- Rebuilding compressed data for merge_chunks runs index expressions as the
-- table owner
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
CREATE FUNCTION merge_owner_check(t timestamptz) RETURNS timestamptz
LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
  IF current_user <> 'default_perm_user' THEN
    RAISE EXCEPTION 'index expression run as %', current_user;
  END IF;
  RETURN t;
END $$;
CREATE TABLE merge_owner(time timestamptz NOT NULL, device int);
SELECT table_name FROM create_hypertable('merge_owner', 'time', chunk_time_interval => interval '1 day');
CREATE INDEX merge_owner_expr ON merge_owner(merge_owner_check(time));
INSERT INTO merge_owner
SELECT '2024-01-01 00:00+00'::timestamptz + i * interval '1 hour', i % 3 FROM generate_series(0, 47) i;
ALTER TABLE merge_owner SET (timescaledb.compress, timescaledb.compress_segmentby = 'device', timescaledb.compress_orderby = 'time');
SELECT count(compress_chunk(c)) FROM show_chunks('merge_owner') c;
ALTER TABLE merge_owner ADD COLUMN v int DEFAULT 7;
SELECT min(c) AS merge_owner_c1, max(c) AS merge_owner_c2 FROM show_chunks('merge_owner') c \gset
\c :TEST_DBNAME :ROLE_SUPERUSER
SET timescaledb.enable_in_memory_recompression TO off;
CALL merge_chunks(:'merge_owner_c1', :'merge_owner_c2');
RESET timescaledb.enable_in_memory_recompression;
SELECT current_user;
SELECT count(*), min(v), max(v) FROM merge_owner;
SELECT count(*) FROM show_chunks('merge_owner');
DROP TABLE merge_owner;
DROP FUNCTION merge_owner_check(timestamptz);

-- Concurrent merge_chunks loads chunk index expressions as the table owner
\c :TEST_DBNAME :ROLE_SUPERUSER
CREATE SCHEMA merge_owner_chunks AUTHORIZATION :ROLE_DEFAULT_PERM_USER;
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
CREATE FUNCTION merge_owner_pred() RETURNS bool
LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
  IF current_user <> 'default_perm_user' THEN
    RAISE EXCEPTION 'index expression run as %', current_user;
  END IF;
  RETURN true;
END $$;
CREATE TABLE merge_owner(time timestamptz NOT NULL, device int);
SELECT table_name FROM create_hypertable('merge_owner', 'time', chunk_time_interval => interval '1 day', associated_schema_name => 'merge_owner_chunks');
INSERT INTO merge_owner
SELECT '2024-01-01 00:00+00'::timestamptz + i * interval '1 hour', i % 3 FROM generate_series(0, 47) i;
SELECT min(c)::regclass AS merge_owner_c1, max(c)::regclass AS merge_owner_c2 FROM show_chunks('merge_owner') c \gset
CREATE INDEX merge_owner_pred_idx1 ON :merge_owner_c1(device) WHERE merge_owner_pred();
CREATE INDEX merge_owner_pred_idx2 ON :merge_owner_c2(device) WHERE merge_owner_pred();
\c :TEST_DBNAME :ROLE_SUPERUSER
CALL merge_chunks(:'merge_owner_c1', :'merge_owner_c2', concurrently => true);
SELECT current_user;
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
SELECT count(*) FROM merge_owner;
SELECT count(*) FROM show_chunks('merge_owner');
DROP TABLE merge_owner;
DROP FUNCTION merge_owner_pred();
DROP SCHEMA merge_owner_chunks;
