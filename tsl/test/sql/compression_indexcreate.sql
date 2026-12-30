-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

-- force index scan to be used when possible
set enable_seqscan to false;
\set PREFIX 'EXPLAIN (analyze, buffers off, costs off, summary off, timing off) '
create table segind(time timestamptz, a int, b int);
select create_hypertable('segind', by_range('time'));

-- enable compression on hypertable with no segment by column
alter table segind set (timescaledb.compress, timescaledb.compress_segmentby='', timescaledb.compress_orderby='time, b');
insert into segind values('2024-11-08 10:31:28.436014-07', 1, 1), ('2024-11-08 10:32:28.436014-07', 2, 1), ('2024-11-08 10:33:28.436014-07', 3, 1), ('2024-11-08 10:34:28.436014-07', 2, 1), ('2024-11-08 10:35:28.436014-07', 1, 2), ('2024-11-08 10:36:28.436014-07', 4, 1);

-- compress chunk
-- this should create an index using orderby columns
select compress_chunk(show_chunks('segind'));
vacuum analyze segind;

-- query using orderby columns should use the index
:PREFIX select * from segind where b = 1;
:PREFIX select * from segind where time = '2024-11-08 10:32:28.436014-07';
:PREFIX select * from segind where b = 1 and time = '2024-11-08 10:32:28.436014-07';

-- a query on another column should perform a seq scan since there is no index on it
:PREFIX select * from segind where a = 1;

-- decompress the chunk to drop the index
select decompress_chunk(show_chunks('segind'));

-- change compression settings to use segmentby column
alter table segind set (timescaledb.compress, timescaledb.compress_segmentby='a', timescaledb.compress_orderby='time, b');

-- compress chunk
-- this should create an index using segmentby and orderby columns
select compress_chunk(show_chunks('segind'));
vacuum analyze segind;

-- queries using segmentby or orderby columns should use the index
:PREFIX select * from segind where b = 1;
:PREFIX select * from segind where time = '2024-11-08 10:32:28.436014-07';
:PREFIX select * from segind where b = 1 and time = '2024-11-08 10:32:28.436014-07';
:PREFIX select * from segind where a = 1;

-- cleanup
RESET enable_seqscan;

-- Compression operations run index expressions as the table owner
\c :TEST_DBNAME :ROLE_SUPERUSER
CREATE SCHEMA compress_owner_chunks AUTHORIZATION :ROLE_DEFAULT_PERM_USER;
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
CREATE FUNCTION compress_owner_check(t timestamptz) RETURNS timestamptz
LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
  IF current_user <> 'default_perm_user' THEN
    RAISE EXCEPTION 'index expression run as %', current_user;
  END IF;
  RETURN t;
END $$;
CREATE FUNCTION compress_owner_pred() RETURNS bool
LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
  IF current_user <> 'default_perm_user' THEN
    RAISE EXCEPTION 'index predicate run as %', current_user;
  END IF;
  RETURN true;
END $$;
CREATE TABLE compress_owner(time timestamptz NOT NULL, device int);
SELECT table_name FROM create_hypertable('compress_owner', 'time', chunk_time_interval => interval '1 day', associated_schema_name => 'compress_owner_chunks');
CREATE INDEX compress_owner_expr ON compress_owner(compress_owner_check(time));
INSERT INTO compress_owner
SELECT '2024-01-01 00:00+00'::timestamptz + i * interval '1 minute', i % 3 FROM generate_series(0, 59) i;
ALTER TABLE compress_owner SET (timescaledb.compress, timescaledb.compress_segmentby = 'device', timescaledb.compress_orderby = 'time');
SELECT show_chunks('compress_owner') AS compress_owner_chunk \gset
SELECT count(compress_chunk(:'compress_owner_chunk'));
SELECT compress_relid AS compress_owner_cchunk FROM _timescaledb_catalog.compression_settings
WHERE relid = :'compress_owner_chunk'::regclass \gset
CREATE INDEX compress_owner_chunk_pred ON :compress_owner_chunk(device) WHERE compress_owner_pred();
CREATE INDEX compress_owner_cchunk_pred ON :compress_owner_cchunk(device) WHERE compress_owner_pred();
INSERT INTO compress_owner VALUES ('2024-01-01 01:00+00', 1);

\c :TEST_DBNAME :ROLE_SUPERUSER
-- segmentwise recompression
SELECT count(compress_chunk(:'compress_owner_chunk'));
SET ROLE :ROLE_DEFAULT_PERM_USER;
INSERT INTO compress_owner VALUES ('2024-01-01 01:01+00', 1);
RESET ROLE;
SELECT count(_timescaledb_functions.recompress_chunk_segmentwise(:'compress_owner_chunk'));
SET ROLE :ROLE_DEFAULT_PERM_USER;
INSERT INTO compress_owner VALUES ('2024-01-01 01:02+00', 1);
RESET ROLE;
SELECT _timescaledb_functions.move_to_columnstore(:'compress_owner_chunk');
SELECT count(_timescaledb_functions.compact_chunk(:'compress_owner_chunk'));
SELECT _timescaledb_functions.rebuild_sparse_index(:'compress_owner_chunk', true);
CALL _timescaledb_functions.rebuild_columnstore(:'compress_owner_chunk');
-- full recompression through decompress and compress
SET timescaledb.enable_in_memory_recompression TO off;
SELECT count(compress_chunk(:'compress_owner_chunk', recompress => true));
RESET timescaledb.enable_in_memory_recompression;
SELECT count(decompress_chunk(:'compress_owner_chunk'));
SELECT count(compress_chunk(:'compress_owner_chunk'));
CALL convert_to_rowstore(:'compress_owner_chunk');
CALL convert_to_columnstore(:'compress_owner_chunk');
SELECT current_user;
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
SELECT count(*) FROM compress_owner;
DROP TABLE compress_owner;
DROP FUNCTION compress_owner_check(timestamptz);
DROP FUNCTION compress_owner_pred();
\c :TEST_DBNAME :ROLE_SUPERUSER
DROP SCHEMA compress_owner_chunks;
