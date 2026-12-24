-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

\ir include/rand_generator.sql
\c :TEST_DBNAME :ROLE_SUPERUSER

SET client_min_messages = ERROR;
DROP TABLESPACE IF EXISTS tablespace1;
DROP TABLESPACE IF EXISTS tablespace2;
SET client_min_messages = NOTICE;
--test hypertable with tables space
CREATE TABLESPACE tablespace1 OWNER :ROLE_DEFAULT_PERM_USER LOCATION :TEST_TABLESPACE1_PATH;
CREATE TABLESPACE tablespace2 OWNER :ROLE_DEFAULT_PERM_USER LOCATION :TEST_TABLESPACE2_PATH;

\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER

SET timezone TO 'America/Los_Angeles';

CREATE TABLE test1 ("Time" timestamptz, i integer not null, b bigint, t text);
SELECT table_name from create_hypertable('test1', 'Time', chunk_time_interval=> INTERVAL '1 day');

INSERT INTO test1 SELECT t,  gen_rand_minstd(), gen_rand_minstd(), gen_rand_minstd()::text FROM generate_series('2018-03-02 1:00'::TIMESTAMPTZ, '2018-03-28 1:00', '1 hour') t;

ALTER TABLE test1 set (timescaledb.compress, timescaledb.compress_segmentby = 'b', timescaledb.compress_orderby = '"Time" DESC');

SELECT count(compress_chunk(ch)) FROM show_chunks('test1') ch;

VACUUM FULL ANALYZE test1;


--make sure allowed ddl still work
ALTER TABLE test1 CLUSTER ON "test1_Time_idx";
ALTER TABLE test1 SET WITHOUT CLUSTER;
CREATE INDEX new_index ON test1(b);
DROP INDEX new_index;
ALTER TABLE test1 SET (fillfactor=100);
ALTER TABLE test1 RESET (fillfactor);
ALTER TABLE test1 ALTER COLUMN b SET STATISTICS 10;

-- ensure that REPLICA IDENTITY works
SELECT relreplident, count(*) FROM show_chunks('test1') ch INNER JOIN pg_class c ON (ch = c.oid) GROUP BY 1 ORDER BY 1;
SELECT relreplident FROM pg_class c WHERE c.relname = 'test1';
ALTER TABLE test1 REPLICA IDENTITY FULL;
SELECT relname, relreplident FROM pg_class WHERE relname = 'test1' ORDER BY relname;
-- the chunk's setting should also change to FULL
SELECT relreplident, count(*) FROM show_chunks('test1') ch INNER JOIN pg_class c ON (ch = c.oid) GROUP BY 1 ORDER BY 1;
SELECT relreplident FROM pg_class c WHERE c.relname = 'test1';
ALTER TABLE test1 REPLICA IDENTITY DEFAULT;

--test adding boolean columns with default and not null
CREATE TABLE records (time timestamp NOT NULL);
SELECT create_hypertable('records', 'time');
ALTER TABLE records SET (timescaledb.compress = true, timescaledb.compress_orderby='"time" DESC');
ALTER TABLE records ADD COLUMN col1 boolean DEFAULT false NOT NULL;
-- NULL constraints are useless and it is safe allow adding this
-- column with NULL constraint to a compressed hypertable (Issue #5151)
ALTER TABLE records ADD COLUMN col2 BOOLEAN NULL;
DROP table records CASCADE;

-- TABLESPACES
-- For tablepaces with compressed chunks the semantics are the following:
--  - compressed chunks get put into the same tablespace as the
--    uncompressed chunk on compression.
-- - set tablespace on uncompressed hypertable cascades to compressed hypertable+chunks
-- - set tablespace on all chunks is blocked (same as w/o compression)
-- - move chunks on a uncompressed chunk errors
-- - move chunks on compressed chunk works

--In the future we will:
-- - add tablespace option to compress_chunk function and policy (this will override the setting
--   of the uncompressed chunk). This will allow changing tablespaces upon compression
-- - Note: The current plan is to never listen to the setting on compressed hypertable. In fact,
--   we will block setting tablespace on  compressed hypertables


SELECT count(*) as "COUNT_CHUNKS_UNCOMPRESSED"
FROM _timescaledb_catalog.chunk chunk
INNER JOIN _timescaledb_catalog.hypertable hypertable ON (chunk.hypertable_id = hypertable.id)
WHERE hypertable.table_name like 'test1' \gset

SELECT count(*) as "COUNT_CHUNKS_COMPRESSED"
FROM _timescaledb_catalog.chunk chunk
INNER JOIN _timescaledb_catalog.hypertable hypertable ON (chunk.hypertable_id = hypertable.id)
INNER JOIN _timescaledb_catalog.compression_settings cs ON (cs.relid = chunk.relid)
WHERE hypertable.table_name like 'test1' \gset

ALTER TABLE test1 SET TABLESPACE tablespace1;

--all chunks + the hypertable moved to new tablespace
SELECT count(*) = (:COUNT_CHUNKS_UNCOMPRESSED +:COUNT_CHUNKS_COMPRESSED + 1)
FROM pg_tables WHERE tablespace = 'tablespace1';

ALTER TABLE test1 SET TABLESPACE tablespace2;
SELECT count(*) = (:COUNT_CHUNKS_UNCOMPRESSED +:COUNT_CHUNKS_COMPRESSED + 1)
FROM pg_tables WHERE tablespace = 'tablespace2';

SELECT
    cs.compress_relid::text as "COMPRESSED_CHUNK_NAME",
    uncomp_chunk.relid::text as "UNCOMPRESSED_CHUNK_NAME"
FROM _timescaledb_catalog.chunk uncomp_chunk
INNER JOIN _timescaledb_catalog.hypertable uncomp_hyper ON (uncomp_chunk.hypertable_id = uncomp_hyper.id)
INNER JOIN _timescaledb_catalog.compression_settings cs ON (cs.relid = uncomp_chunk.relid)
WHERE uncomp_hyper.table_name like 'test1' ORDER BY uncomp_chunk.id LIMIT 1\gset

-- ensure compression chunk cannot be moved directly
SELECT tablename
FROM pg_tables WHERE tablespace = 'tablespace1';

\set ON_ERROR_STOP 0
ALTER TABLE :COMPRESSED_CHUNK_NAME SET TABLESPACE tablespace1;
\set ON_ERROR_STOP 1
SELECT tablename
FROM pg_tables WHERE tablespace = 'tablespace1';

-- ensure that both compressed and uncompressed chunks moved
ALTER TABLE :UNCOMPRESSED_CHUNK_NAME SET TABLESPACE tablespace1;
SELECT tablename
FROM pg_tables WHERE tablespace = 'tablespace1';

ALTER TABLE test1 SET TABLESPACE tablespace2;
SELECT tablename
FROM pg_tables WHERE tablespace = 'tablespace1';

SELECT format('%I.%I', schemaname, indexname) AS "COMPRESSED_CHUNK_INDEX"
FROM pg_indexes
WHERE schemaname = '_timescaledb_internal'
  AND tablename = split_part(:'COMPRESSED_CHUNK_NAME', '.', 2)
LIMIT 1 \gset

\set ON_ERROR_STOP 0
SELECT move_chunk(chunk=>:'COMPRESSED_CHUNK_NAME', destination_tablespace=>'tablespace1', index_destination_tablespace=>'tablespace1',  reorder_index=>:'COMPRESSED_CHUNK_INDEX');
\set ON_ERROR_STOP 1

-- ensure that both compressed and uncompressed chunks moved
SELECT move_chunk(chunk=>:'UNCOMPRESSED_CHUNK_NAME', destination_tablespace=>'tablespace1', index_destination_tablespace=>'tablespace1',  reorder_index=>'_timescaledb_internal."_hyper_1_1_chunk_test1_Time_idx"');
SELECT tablename
FROM pg_tables WHERE tablespace = 'tablespace1';

-- the compressed chunk is in here now
SELECT count(*)
FROM pg_tables WHERE tablespace = 'tablespace1';

SELECT decompress_chunk(:'UNCOMPRESSED_CHUNK_NAME');

--the compresse chunk was dropped by decompression
SELECT count(*)
FROM pg_tables WHERE tablespace = 'tablespace1';

SELECT move_chunk(chunk=>:'UNCOMPRESSED_CHUNK_NAME', destination_tablespace=>'tablespace1', index_destination_tablespace=>'tablespace1',  reorder_index=>'_timescaledb_internal."_hyper_1_1_chunk_test1_Time_idx"');

--the uncompressed chunks has now been moved
SELECT count(*)
FROM pg_tables WHERE tablespace = 'tablespace1';

SELECT compress_chunk(:'UNCOMPRESSED_CHUNK_NAME');

--the compressed chunk is now in the same tablespace as the uncompressed one
SELECT count(*)
FROM pg_tables WHERE tablespace = 'tablespace1';

--
-- DROP CHUNKS
--
SELECT count(*) as count_chunks_uncompressed
FROM _timescaledb_catalog.chunk chunk
INNER JOIN _timescaledb_catalog.hypertable hypertable ON (chunk.hypertable_id = hypertable.id)
WHERE hypertable.table_name like 'test1';

SELECT count(*) as count_chunks_compressed
FROM _timescaledb_catalog.chunk chunk
INNER JOIN _timescaledb_catalog.hypertable hypertable ON (chunk.hypertable_id = hypertable.id)
INNER JOIN _timescaledb_catalog.compression_settings cs ON (cs.relid = chunk.relid)
WHERE hypertable.table_name like 'test1';


SELECT chunk.relid::text as "UNCOMPRESSED_CHUNK_NAME"
FROM _timescaledb_catalog.chunk chunk
INNER JOIN _timescaledb_catalog.hypertable hypertable ON (chunk.hypertable_id = hypertable.id)
WHERE hypertable.table_name like 'test1' ORDER BY chunk.id LIMIT 1 \gset

DROP TABLE :UNCOMPRESSED_CHUNK_NAME;

--should decrease #chunks both compressed and decompressed
SELECT count(*) as count_chunks_uncompressed
FROM _timescaledb_catalog.chunk chunk
INNER JOIN _timescaledb_catalog.hypertable hypertable ON (chunk.hypertable_id = hypertable.id)
WHERE hypertable.table_name like 'test1';

--make sure there are no orphaned  _timescaledb_catalog.compression_chunk_size entries (should be 0)
SELECT count(*) as orphaned_compression_chunk_size
FROM _timescaledb_catalog.compression_chunk_size size
LEFT JOIN _timescaledb_catalog.chunk chunk ON (chunk.id = size.chunk_id)
WHERE chunk.id IS NULL;

SELECT count(*) as count_chunks_compressed
FROM _timescaledb_catalog.chunk chunk
INNER JOIN _timescaledb_catalog.hypertable hypertable ON (chunk.hypertable_id = hypertable.id)
INNER JOIN _timescaledb_catalog.compression_settings cs ON (cs.relid = chunk.relid)
WHERE hypertable.table_name like 'test1';

SELECT drop_chunks('test1', older_than => '2018-03-10'::TIMESTAMPTZ);

--should decrease #chunks both compressed and decompressed
SELECT count(*) as count_chunks_uncompressed
FROM _timescaledb_catalog.chunk chunk
INNER JOIN _timescaledb_catalog.hypertable hypertable ON (chunk.hypertable_id = hypertable.id)
WHERE hypertable.table_name like 'test1';

SELECT count(*) as count_chunks_compressed
FROM _timescaledb_catalog.chunk chunk
INNER JOIN _timescaledb_catalog.hypertable hypertable ON (chunk.hypertable_id = hypertable.id)
INNER JOIN _timescaledb_catalog.compression_settings cs ON (cs.relid = chunk.relid)
WHERE hypertable.table_name like 'test1';

SELECT chunk.relid::text as "UNCOMPRESSED_CHUNK_NAME"
FROM _timescaledb_catalog.chunk chunk
INNER JOIN _timescaledb_catalog.hypertable hypertable ON (chunk.hypertable_id = hypertable.id)
WHERE hypertable.table_name like 'test1' ORDER BY chunk.id LIMIT 1 \gset

SELECT cs.compress_relid::text as "COMPRESSED_CHUNK_NAME"
FROM _timescaledb_catalog.chunk chunk
INNER JOIN _timescaledb_catalog.hypertable hypertable ON (chunk.hypertable_id = hypertable.id)
INNER JOIN _timescaledb_catalog.compression_settings cs ON (cs.relid = chunk.relid)
WHERE hypertable.table_name like 'test1' ORDER BY chunk.id LIMIT 1
\gset

\set ON_ERROR_STOP 0
DROP TABLE :COMPRESSED_CHUNK_NAME;
SELECT _timescaledb_functions.drop_chunk(:'COMPRESSED_CHUNK_NAME');
\set ON_ERROR_STOP 1

SELECT
    chunk.relid::text as "UNCOMPRESSED_CHUNK_NAME",
    cs.compress_relid::text as "COMPRESSED_CHUNK_NAME"
FROM _timescaledb_catalog.chunk chunk
INNER JOIN _timescaledb_catalog.compression_settings cs ON (cs.relid = chunk.relid)
INNER JOIN _timescaledb_catalog.hypertable hypertable ON (chunk.hypertable_id = hypertable.id)
WHERE hypertable.table_name like 'test1' ORDER BY chunk.id LIMIT 1 \gset

--create a dependent object on the compressed chunk to test cascade behaviour
CREATE VIEW dependent_1 AS SELECT * FROM :COMPRESSED_CHUNK_NAME;

\set ON_ERROR_STOP 0
--errors due to dependent objects
DROP TABLE :UNCOMPRESSED_CHUNK_NAME;
\set ON_ERROR_STOP 1

DROP TABLE :UNCOMPRESSED_CHUNK_NAME CASCADE;

--should decrease #chunks both compressed and decompressed
SELECT count(*) as count_chunks_uncompressed
FROM _timescaledb_catalog.chunk chunk
INNER JOIN _timescaledb_catalog.hypertable hypertable ON (chunk.hypertable_id = hypertable.id)
WHERE hypertable.table_name like 'test1';

SELECT count(*) as count_chunks_compressed
FROM _timescaledb_catalog.chunk chunk
INNER JOIN _timescaledb_catalog.hypertable hypertable ON (chunk.hypertable_id = hypertable.id)
INNER JOIN _timescaledb_catalog.compression_settings cs ON (cs.relid = chunk.relid)
WHERE hypertable.table_name like 'test1';

SELECT
    chunk.relid::text as "UNCOMPRESSED_CHUNK_NAME",
    cs.compress_relid::text as "COMPRESSED_CHUNK_NAME"
FROM _timescaledb_catalog.chunk chunk
INNER JOIN _timescaledb_catalog.compression_settings cs ON (cs.relid = chunk.relid)
INNER JOIN _timescaledb_catalog.hypertable hypertable ON (chunk.hypertable_id = hypertable.id)
WHERE hypertable.table_name like 'test1' ORDER BY chunk.id LIMIT 1 \gset

CREATE VIEW dependent_1 AS SELECT * FROM :COMPRESSED_CHUNK_NAME;

\set ON_ERROR_STOP 0
\set VERBOSITY default
--errors due to dependent objects
SELECT drop_chunks('test1', older_than => '2018-03-28'::TIMESTAMPTZ);
\set VERBOSITY terse
\set ON_ERROR_STOP 1

DROP VIEW dependent_1;
SELECT drop_chunks('test1', older_than => '2018-03-28'::TIMESTAMPTZ);

--should decrease #chunks both compressed and decompressed
SELECT count(*) as count_chunks_uncompressed
FROM _timescaledb_catalog.chunk chunk
INNER JOIN _timescaledb_catalog.hypertable hypertable ON (chunk.hypertable_id = hypertable.id)
WHERE hypertable.table_name like 'test1';

SELECT count(*) as count_chunks_compressed
FROM _timescaledb_catalog.chunk chunk
INNER JOIN _timescaledb_catalog.hypertable hypertable ON (chunk.hypertable_id = hypertable.id)
INNER JOIN _timescaledb_catalog.compression_settings cs ON (cs.relid = chunk.relid)
WHERE hypertable.table_name like 'test1';

--make sure there are no orphaned  _timescaledb_catalog.compression_chunk_size entries (should be 0)
SELECT count(*) as orphaned_compression_chunk_size
FROM _timescaledb_catalog.compression_chunk_size size
LEFT JOIN _timescaledb_catalog.chunk chunk ON (chunk.id = size.chunk_id)
WHERE chunk.id IS NULL;

--
-- DROP HYPERTABLE
--

BEGIN;
SELECT format('%I.%I', hypertable.schema_name, hypertable.table_name)::regclass::text as "UNCOMPRESSED_HYPER_NAME"
FROM _timescaledb_catalog.hypertable hypertable
WHERE hypertable.table_name like 'test1' ORDER BY hypertable.id LIMIT 1 \gset

--before the drop there are 2 hypertables: the compressed and uncompressed ones
SELECT count(*) FROM _timescaledb_catalog.hypertable hypertable;
--add policy to make sure it's dropped later
select add_compression_policy(:'UNCOMPRESSED_HYPER_NAME', interval '1 day');
SELECT count(*) FROM _timescaledb_catalog.bgw_job WHERE id >= 1000;

DROP TABLE :UNCOMPRESSED_HYPER_NAME;

--verify that there are no more hypertable remaining
SELECT count(*) FROM _timescaledb_catalog.hypertable hypertable;

--verify that the policy is gone
SELECT count(*) FROM _timescaledb_catalog.bgw_job WHERE id >= 1000;

ROLLBACK;

--create a cont agg view on the ht as well then the drop should nuke everything
CREATE MATERIALIZED VIEW test1_cont_view
WITH (timescaledb.continuous,
      timescaledb.materialized_only=true)
AS SELECT time_bucket('1 hour', "Time"), SUM(i)
   FROM test1
   GROUP BY 1 WITH NO DATA;
SELECT add_continuous_aggregate_policy('test1_cont_view', NULL, '1 hour'::interval, '1 day'::interval);
CALL refresh_continuous_aggregate('test1_cont_view', NULL, NULL);

SELECT count(*) FROM test1_cont_view;

\c :TEST_DBNAME :ROLE_SUPERUSER

SET timezone TO 'America/Los_Angeles';

SELECT cs.compress_relid::text as "COMPRESSED_CHUNK_NAME"
FROM _timescaledb_catalog.chunk chunk
INNER JOIN _timescaledb_catalog.hypertable hypertable ON (chunk.hypertable_id = hypertable.id)
INNER JOIN _timescaledb_catalog.compression_settings cs ON (cs.relid = chunk.relid)
WHERE hypertable.table_name like 'test1' ORDER BY chunk.id LIMIT 1
\gset

SELECT add_compression_policy('test1', interval '1 day') AS compression_job_id \gset

ALTER TABLE test1 OWNER TO :ROLE_DEFAULT_PERM_USER_2;

--make sure new owner is propagated down
SELECT a.rolname from pg_class c INNER JOIN pg_authid a ON(c.relowner = a.oid) WHERE c.oid = 'test1'::regclass;
SELECT a.rolname from pg_class c INNER JOIN pg_authid a ON(c.relowner = a.oid) WHERE c.oid = :'COMPRESSED_CHUNK_NAME'::regclass;

--make sure compression policy job owner is propagated
SELECT owner FROM _timescaledb_config.bgw_job WHERE id = :compression_job_id;

--
-- turn off compression
--

select remove_compression_policy('test1');

SELECT count(decompress_chunk(ch)) FROM show_chunks('test1') ch;

VACUUM FULL ANALYZE test1;

select add_compression_policy('test1', interval '1 day');
\set ON_ERROR_STOP 0
ALTER table test1 set (timescaledb.compress='f');
\set ON_ERROR_STOP 1

select remove_compression_policy('test1');
ALTER table test1 set (timescaledb.compress='f');

--only one hypertable left
SELECT count(*) = 1 FROM _timescaledb_catalog.hypertable hypertable;

--make sure there are no orphaned  _timescaledb_catalog.compression_chunk_size entries (should be 0)
SELECT count(*) as orphaned_compression_chunk_size
FROM _timescaledb_catalog.compression_chunk_size size
LEFT JOIN _timescaledb_catalog.chunk chunk ON (chunk.id = size.chunk_id)
WHERE chunk.id IS NULL;


--can turn compression back on
-- this will fail because current table owner does not have permission to create compressed hypertable
-- in the current tablespace, as they do not own it
\set ON_ERROR_STOP 0
ALTER TABLE test1 set (timescaledb.compress, timescaledb.compress_segmentby = 'b', timescaledb.compress_orderby = '"Time" DESC');
-- now change the owner and repeat, should work
ALTER TABLESPACE tablespace2 OWNER TO :ROLE_DEFAULT_PERM_USER_2;
\set ON_ERROR_STOP 1

ALTER TABLE test1 set (timescaledb.compress, timescaledb.compress_segmentby = 'b', timescaledb.compress_orderby = '"Time" DESC');

SELECT count(compress_chunk(ch)) FROM show_chunks('test1') ch;

VACUUM FULL ANALYZE test1;

DROP TABLE test1 CASCADE;
DROP TABLESPACE tablespace1;

-- Triggers are NOT fired for compress/decompress
CREATE TABLE test1 ("Time" timestamptz, i integer);
SELECT table_name from create_hypertable('test1', 'Time', chunk_time_interval=> INTERVAL '1 day');
CREATE OR REPLACE FUNCTION test1_print_func()
RETURNS TRIGGER LANGUAGE PLPGSQL AS
$BODY$
BEGIN
   RAISE NOTICE ' raise notice test1_print_trigger called ';
   RETURN OLD;
END;
$BODY$;
CREATE TRIGGER test1_trigger
BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE ON test1
FOR EACH STATEMENT EXECUTE FUNCTION test1_print_func();

INSERT INTO test1 SELECT generate_series('2018-03-02 1:00'::TIMESTAMPTZ, '2018-03-03 1:00', '1 hour') , 1 ;
-- add a row trigger too --
CREATE TRIGGER test1_trigger2
BEFORE INSERT OR UPDATE OR DELETE ON test1
FOR EACH ROW EXECUTE FUNCTION test1_print_func();
INSERT INTO test1 SELECT '2018-03-02 1:05'::TIMESTAMPTZ, 2;

ALTER TABLE test1 set (timescaledb.compress, timescaledb.compress_orderby = '"Time" DESC');

SELECT count(compress_chunk(ch)) FROM show_chunks('test1') ch;

SELECT count(decompress_chunk(ch)) FROM show_chunks('test1') ch;

DROP TABLE test1;

-- enabling/disabling triggers works on hypertables with columnstore enabled
CREATE TABLE trigger_columnstore ("Time" timestamptz, device_id int, value numeric) WITH (tsdb.hypertable, tsdb.chunk_interval = '1 day');

CREATE OR REPLACE FUNCTION trigger_columnstore_fn() RETURNS TRIGGER LANGUAGE PLPGSQL
AS $BODY$
BEGIN
  RAISE NOTICE 'trigger=% when=% level=% op=% table=%',
    TG_NAME, TG_WHEN, TG_LEVEL, TG_OP, TG_TABLE_NAME;
  RETURN NULL;
END
$BODY$;

-- a statement-level trigger lives only on the hypertable root, a row-level one is cloned to chunks
CREATE TRIGGER trigger_columnstore_stmt
AFTER INSERT ON trigger_columnstore FOR EACH STATEMENT EXECUTE FUNCTION trigger_columnstore_fn();
CREATE TRIGGER trigger_columnstore_row
AFTER INSERT ON trigger_columnstore FOR EACH ROW EXECUTE FUNCTION trigger_columnstore_fn();
INSERT INTO trigger_columnstore SELECT generate_series('2018-03-02 1:00'::timestamptz, '2018-03-03 1:00', '12 hour'), 1, 1;

-- no compressed chunks yet
ALTER TABLE trigger_columnstore DISABLE TRIGGER trigger_columnstore_stmt;
-- statement trigger doesnt fire
INSERT INTO trigger_columnstore SELECT '2018-03-02 1:00'::timestamptz, 1, 1;
ALTER TABLE trigger_columnstore ENABLE TRIGGER trigger_columnstore_stmt;
-- trigger does fire
INSERT INTO trigger_columnstore SELECT '2018-03-02 1:00'::timestamptz, 1, 1;

-- with a compressed chunk, the named statement trigger is disabled on the root only
SELECT count(compress_chunk(ch)) FROM show_chunks('trigger_columnstore') ch;

-- trigger does fire after compression
INSERT INTO trigger_columnstore SELECT '2018-03-02 1:00'::timestamptz, 1, 1;

ALTER TABLE trigger_columnstore DISABLE TRIGGER trigger_columnstore_stmt;

-- statement trigger does not fire but row trigger does fire
INSERT INTO trigger_columnstore SELECT '2018-03-02 1:00'::timestamptz, 1, 1;

ALTER TABLE trigger_columnstore DISABLE TRIGGER trigger_columnstore_row;
-- no trigger fires
INSERT INTO trigger_columnstore SELECT '2018-03-02 1:00'::timestamptz, 1, 1;

ALTER TABLE trigger_columnstore ENABLE TRIGGER trigger_columnstore_stmt;
ALTER TABLE trigger_columnstore ENABLE TRIGGER trigger_columnstore_row;

-- both trigger fire
INSERT INTO trigger_columnstore SELECT '2018-03-02 1:00'::timestamptz, 1, 1;

ALTER TABLE trigger_columnstore DISABLE TRIGGER ALL;

-- no trigger fires
INSERT INTO trigger_columnstore SELECT '2018-03-02 1:00'::timestamptz, 1, 1;

ALTER TABLE trigger_columnstore ENABLE TRIGGER ALL;
ALTER TABLE trigger_columnstore DISABLE TRIGGER trigger_columnstore_stmt;

SELECT tgenabled FROM pg_trigger WHERE tgname = 'trigger_columnstore_stmt'
  AND tgrelid = 'trigger_columnstore'::regclass;
-- the row trigger is propagated to chunks
ALTER TABLE trigger_columnstore DISABLE TRIGGER trigger_columnstore_row;
SELECT DISTINCT tgenabled FROM pg_trigger t
  JOIN show_chunks('trigger_columnstore') c(oid) ON t.tgrelid = c.oid
  WHERE tgname = 'trigger_columnstore_row';
-- DISABLE TRIGGER USER applies to all triggers present on each relation
ALTER TABLE trigger_columnstore ENABLE TRIGGER USER;
SELECT DISTINCT tgenabled FROM pg_trigger t
  JOIN show_chunks('trigger_columnstore') c(oid) ON t.tgrelid = c.oid
  WHERE tgname = 'trigger_columnstore_row';

DROP TABLE trigger_columnstore;

-- test disabling compression on hypertables with caggs and dropped chunks
-- github issue 2844
CREATE TABLE i2844 (created_at timestamptz NOT NULL,c1 float);
SELECT create_hypertable('i2844', 'created_at', chunk_time_interval => '6 hour'::interval);
INSERT INTO i2844 SELECT generate_series('2000-01-01'::timestamptz, '2000-01-02'::timestamptz,'1h'::interval);

CREATE MATERIALIZED VIEW test_agg WITH (timescaledb.continuous) AS SELECT time_bucket('1 hour', created_at) AS bucket, AVG(c1) AS avg_c1 FROM i2844 GROUP BY bucket;

ALTER TABLE i2844 SET (timescaledb.compress, timescaledb.compress_orderby = 'created_at DESC');

SELECT * FROM _timescaledb_catalog.compression_settings WHERE relid='i2844'::regclass;

SELECT compress_chunk(show_chunks) AS compressed_chunk FROM show_chunks('i2844');
SELECT drop_chunks('i2844', older_than => '2000-01-01 18:00'::timestamptz);
SELECT decompress_chunk(show_chunks, if_compressed => TRUE) AS decompressed_chunks FROM show_chunks('i2844');

ALTER TABLE i2844 SET (timescaledb.compress = FALSE);

-- TEST compression alter schema tests
\ir include/compression_alter.sql

--TEST tablespaces for compressed chunks with attach_tablespace interface --
CREATE TABLE test2 (timec timestamptz, i integer, t integer);
SELECT table_name from create_hypertable('test2', 'timec', chunk_time_interval=> INTERVAL '1 day');

SELECT attach_tablespace('tablespace2', 'test2');

INSERT INTO test2 SELECT t,  gen_rand_minstd(), 22
FROM generate_series('2018-03-02 1:00'::TIMESTAMPTZ, '2018-03-02 13:00', '1 hour') t;

ALTER TABLE test2 set (timescaledb.compress, timescaledb.compress_segmentby = 'i', timescaledb.compress_orderby = 'timec');

-- the toast table and its index will have a different name depending on
-- the order the tests run, so anonymize it
SELECT regexp_replace(relname, 'pg_toast_[0-9]+', 'pg_toast_XXX') FROM pg_class
WHERE reltablespace in
  ( SELECT oid from pg_tablespace WHERE spcname = 'tablespace2') ORDER BY 1;

-- test compress_chunk() with utility statement (SELECT ... INTO)
SELECT compress_chunk(ch) INTO compressed_chunks FROM show_chunks('test2') ch;
SELECT decompress_chunk(ch) INTO decompressed_chunks FROM show_chunks('test2') ch;

-- compress again
SELECT compress_chunk(ch) FROM show_chunks('test2') ch;

-- the chunk, compressed chunk + index + toast tables are in tablespace2 now .
-- toast table names differ across runs. So we use count to verify the results
-- instead of printing the table/index names
SELECT count(*) FROM (
SELECT relname FROM pg_class
WHERE reltablespace in
  ( SELECT oid from pg_tablespace WHERE spcname = 'tablespace2'))q;

DROP TABLE test2 CASCADE;
DROP TABLESPACE tablespace2;

-- #5290 Compression can't be enabled on caggs
CREATE TABLE "tEst2" (
    "Id" uuid NOT NULL,
    "Time" timestamp with time zone NOT NULL,
    CONSTRAINT "test2_pkey" PRIMARY KEY ("Id", "Time")
);

SELECT create_hypertable(
  '"tEst2"',
  'Time',
  chunk_time_interval => INTERVAL '1 day'
);

alter table "tEst2" set (timescaledb.compress=true, timescaledb.compress_segmentby='"Id"');

CREATE MATERIALIZED VIEW "tEst2_mv"
WITH (timescaledb.continuous) AS
SELECT "Id" as "Idd",
   time_bucket(INTERVAL '1 day', "Time") AS "bUcket"
FROM public."tEst2"
GROUP BY "Idd", "bUcket";

ALTER MATERIALIZED VIEW "tEst2_mv" SET (timescaledb.compress = true);


-- #5161 segmentby param
CREATE MATERIALIZED VIEW test1_cont_view2
WITH (timescaledb.continuous,
      timescaledb.materialized_only=true
      )
AS SELECT time_bucket('1 hour', "Time") as t, SUM(intcol) as sum,txtcol as "iDeA"
   FROM test1
   GROUP BY 1,txtcol WITH NO DATA;


\set ON_ERROR_STOP 0
ALTER MATERIALIZED VIEW test1_cont_view2 SET (
  timescaledb.compress = true,
  timescaledb.compress_segmentby = 'invalid_column'
);
\set ON_ERROR_STOP 1

ALTER MATERIALIZED VIEW test1_cont_view2 SET (
  timescaledb.compress = true
);

ALTER MATERIALIZED VIEW test1_cont_view2 SET (
  timescaledb.compress = true,
  timescaledb.compress_segmentby = '"iDeA"'
);

\set ON_ERROR_STOP 0
ALTER MATERIALIZED VIEW test1_cont_view2 SET (
  timescaledb.compress = true,
  timescaledb.compress_orderby = '"iDeA"'
);
\set ON_ERROR_STOP 1

ALTER MATERIALIZED VIEW test1_cont_view2 SET (
  timescaledb.compress = false
);

-- inserting into compressed chunks with different physical layouts
CREATE TABLE compression_insert(filler_1 int, filler_2 int, filler_3 int, time timestamptz NOT NULL, device_id int, v0 int, v1 int, v2 float, v3 float);
CREATE INDEX ON compression_insert(time);
CREATE INDEX ON compression_insert(device_id,time);
SELECT create_hypertable('compression_insert','time',create_default_indexes:=false);
ALTER TABLE compression_insert SET (timescaledb.compress, timescaledb.compress_orderby='time DESC', timescaledb.compress_segmentby='device_id');

-- test without altering physical layout
-- this is a baseline test to compare results with
-- next series of tests which should yield identical results
-- while changing the physical layouts of chunks
INSERT INTO compression_insert(time,device_id,v0,v1,v2,v3)
SELECT time, device_id, device_id+1,  device_id + 2, device_id + 0.5, NULL
FROM generate_series('2000-01-01 0:00:00+0'::timestamptz,'2000-01-03 23:55:00+0','2m') gtime(time), generate_series(1,5,1) gdevice(device_id);

SELECT compress_chunk(ch, true) AS "CHUNK_NAME" FROM show_chunks('compression_insert') ch ORDER BY ch DESC \gset

INSERT INTO compression_insert(time,device_id,v0,v1,v2,v3)
SELECT time, device_id, device_id+1,  device_id + 2, device_id + 0.5, NULL
FROM generate_series('2000-01-04 0:00:00+0'::timestamptz,'2000-01-05 23:55:00+0','2m') gtime(time), generate_series(1,5,1) gdevice(device_id);
SELECT count(*), sum(v0), sum(v1), sum(v2), sum(v3)
FROM compression_insert
WHERE time >= '2000-01-01 0:00:00+0'
AND time <= '2000-01-05 23:55:00+0';

VACUUM ANALYZE compression_insert;

-- force index scans to check index mapping
-- this verifies that we are actually using compressed chunk index scans
-- previously we could not use indexes on uncompressed chunks due to a bug:
-- https://github.com/timescale/timescaledb/issues/5432
--
-- this check basically makes sure that the indexes are built properly
-- and there are no issues in attribute mappings while building them
SET enable_seqscan = off;
EXPLAIN (buffers off, costs off) SELECT device_id, count(*)
FROM compression_insert
GROUP BY device_id
ORDER BY device_id;
SELECT device_id, count(*)
FROM compression_insert
GROUP BY device_id
ORDER BY device_id;
SELECT compress_chunk(:'CHUNK_NAME'::regclass);
SELECT count(*), sum(v0), sum(v1), sum(v2), sum(v3)
FROM compression_insert
WHERE time >= '2000-01-01 0:00:00+0'
AND time <= '2000-01-05 23:55:00+0';
SELECT device_id, count(*)
FROM compression_insert
GROUP BY device_id
ORDER BY device_id;
SET enable_seqscan = default;

-- 1. drop column after first insert into chunk, before compressing
INSERT INTO compression_insert(time,device_id,v0,v1,v2,v3)
SELECT time, device_id, device_id+1,  device_id + 2, device_id + 0.5, NULL
FROM generate_series('2000-01-07 0:00:00+0'::timestamptz,'2000-01-09 23:55:00+0','2m') gtime(time), generate_series(1,5,1) gdevice(device_id);

ALTER TABLE compression_insert DROP COLUMN filler_1;
SELECT compress_chunk(format('%I.%I',chunk_schema,chunk_name)) AS "CHUNK_NAME"
FROM timescaledb_information.chunks
WHERE hypertable_name = 'compression_insert' AND NOT is_compressed
ORDER BY chunk_name DESC \gset

INSERT INTO compression_insert(time,device_id,v0,v1,v2,v3)
SELECT time, device_id, device_id+1,  device_id + 2, device_id + 0.5, NULL
FROM generate_series('2000-01-10 0:00:00+0'::timestamptz,'2000-01-11 23:55:00+0','2m') gtime(time), generate_series(1,5,1) gdevice(device_id);

SELECT count(*), sum(v0), sum(v1), sum(v2), sum(v3)
FROM compression_insert
WHERE time >= '2000-01-07 0:00:00+0'
AND time <= '2000-01-11 23:55:00+0';

VACUUM ANALYZE compression_insert;

-- force index scans to check index mapping
SET enable_seqscan = off;
EXPLAIN (buffers off, costs off) SELECT device_id, count(*)
FROM compression_insert
GROUP BY device_id
ORDER BY device_id;
SELECT device_id, count(*)
FROM compression_insert
GROUP BY device_id
ORDER BY device_id;
SELECT compress_chunk(:'CHUNK_NAME'::regclass);
SELECT count(*), sum(v0), sum(v1), sum(v2), sum(v3)
FROM compression_insert
WHERE time >= '2000-01-07 0:00:00+0'
AND time <= '2000-01-11 23:55:00+0';
SELECT device_id, count(*)
FROM compression_insert
GROUP BY device_id
ORDER BY device_id;
SET enable_seqscan = default;

-- 2. drop column after compressing chunk
INSERT INTO compression_insert(time,device_id,v0,v1,v2,v3)
SELECT time, device_id, device_id+1, device_id + 2, device_id + 0.5, NULL
FROM generate_series('2000-01-15 0:00:00+0'::timestamptz,'2000-01-17 23:55:00+0','2m') gtime(time), generate_series(1,5,1) gdevice(device_id);

SELECT compress_chunk(format('%I.%I',chunk_schema,chunk_name)) AS "CHUNK_NAME"
FROM timescaledb_information.chunks
WHERE hypertable_name = 'compression_insert' AND NOT is_compressed
ORDER BY chunk_name DESC \gset

ALTER TABLE compression_insert DROP COLUMN filler_2;
INSERT INTO compression_insert(time,device_id,v0,v1,v2,v3)
SELECT time, device_id, device_id+1, device_id + 2, device_id + 0.5, NULL
FROM generate_series('2000-01-18 0:00:00+0'::timestamptz,'2000-01-19 23:55:00+0','2m') gtime(time), generate_series(1,5,1) gdevice(device_id);
SELECT count(*), sum(v0), sum(v1), sum(v2), sum(v3)
FROM compression_insert
WHERE time >= '2000-01-15 0:00:00+0'
AND time <= '2000-01-19 23:55:00+0';

VACUUM ANALYZE compression_insert;

-- force index scans to check index mapping
SET enable_seqscan = off;
EXPLAIN (buffers off, costs off) SELECT device_id, count(*)
FROM compression_insert
GROUP BY device_id
ORDER BY device_id;
SELECT device_id, count(*)
FROM compression_insert
GROUP BY device_id
ORDER BY device_id;
SELECT compress_chunk(:'CHUNK_NAME'::regclass);
SELECT count(*), sum(v0), sum(v1), sum(v2), sum(v3)
FROM compression_insert
WHERE time >= '2000-01-15 0:00:00+0'
AND time <= '2000-01-19 23:55:00+0';
SELECT device_id, count(*)
FROM compression_insert
GROUP BY device_id
ORDER BY device_id;
SET enable_seqscan = default;

-- 3. add new column after first insert into chunk, before compressing
INSERT INTO compression_insert(time,device_id,v0,v1,v2,v3)
SELECT time, device_id, device_id+1, device_id + 2, device_id + 0.5, NULL
FROM generate_series('2000-01-22 0:00:00+0'::timestamptz,'2000-01-24 23:55:00+0','2m') gtime(time), generate_series(1,5,1) gdevice(device_id);

ALTER TABLE compression_insert ADD COLUMN filler_4 int;
SELECT compress_chunk(format('%I.%I',chunk_schema,chunk_name)) AS "CHUNK_NAME"
FROM timescaledb_information.chunks
WHERE hypertable_name = 'compression_insert' AND NOT is_compressed
ORDER BY chunk_name DESC \gset


INSERT INTO compression_insert(time,device_id,v0,v1,v2,v3)
SELECT time, device_id, device_id+1, device_id + 2, device_id + 0.5, NULL
FROM generate_series('2000-01-25 0:00:00+0'::timestamptz,'2000-01-26 23:55:00+0','2m') gtime(time), generate_series(1,5,1) gdevice(device_id);
SELECT count(*), sum(v0), sum(v1), sum(v2), sum(v3)
FROM compression_insert
WHERE time >= '2000-01-22 0:00:00+0'
AND time <= '2000-01-26 23:55:00+0';

VACUUM ANALYZE compression_insert;

-- force index scans to check index mapping
SET enable_seqscan = off;
EXPLAIN (buffers off, costs off) SELECT device_id, count(*)
FROM compression_insert
GROUP BY device_id
ORDER BY device_id;
SELECT device_id, count(*)
FROM compression_insert
GROUP BY device_id
ORDER BY device_id;
SELECT compress_chunk(:'CHUNK_NAME'::regclass);
SELECT count(*), sum(v0), sum(v1), sum(v2), sum(v3)
FROM compression_insert
WHERE time >= '2000-01-22 0:00:00+0'
AND time <= '2000-01-26 23:55:00+0';
SELECT device_id, count(*)
FROM compression_insert
GROUP BY device_id
ORDER BY device_id;
SET enable_seqscan = default;

-- 4. add new column after compressing chunk
INSERT INTO compression_insert(time,device_id,v0,v1,v2,v3)
SELECT time, device_id, device_id+1, device_id + 2, device_id + 0.5, NULL
FROM generate_series('2000-01-28 0:00:00+0'::timestamptz,'2000-01-30 23:55:00+0','2m') gtime(time), generate_series(1,5,1) gdevice(device_id);
SELECT compress_chunk(format('%I.%I',chunk_schema,chunk_name)) AS "CHUNK_NAME"
FROM timescaledb_information.chunks
WHERE hypertable_name = 'compression_insert' AND NOT is_compressed
ORDER BY chunk_name DESC \gset

ALTER TABLE compression_insert ADD COLUMN filler_5 int;
INSERT INTO compression_insert(time,device_id,v0,v1,v2,v3)
SELECT time, device_id, device_id+1, device_id + 2, device_id + 0.5, NULL
FROM generate_series('2000-01-31 0:00:00+0'::timestamptz,'2000-02-01 23:55:00+0','2m') gtime(time), generate_series(1,5,1) gdevice(device_id);
SELECT count(*), sum(v0), sum(v1), sum(v2), sum(v3)
FROM compression_insert
WHERE time >= '2000-01-28 0:00:00+0'
AND time <= '2000-02-01 23:55:00+0';

VACUUM ANALYZE compression_insert;

-- force index scans to check index mapping
SET enable_seqscan = off;
EXPLAIN (buffers off, costs off) SELECT device_id, count(*)
FROM compression_insert
GROUP BY device_id
ORDER BY device_id;
SELECT device_id, count(*)
FROM compression_insert
GROUP BY device_id
ORDER BY device_id;
SELECT compress_chunk(:'CHUNK_NAME'::regclass);
SELECT count(*), sum(v0), sum(v1), sum(v2), sum(v3)
FROM compression_insert
WHERE time >= '2000-01-28 0:00:00+0'
AND time <= '2000-02-01 23:55:00+0';
SELECT device_id, count(*)
FROM compression_insert
GROUP BY device_id
ORDER BY device_id;
SET enable_seqscan = default;

DROP TABLE compression_insert;

-- check Chunk Append plans for partially compressed chunks
-- F: fully compressed, P : partially compressed, U: uncompressed
CREATE TABLE test_partials (time timestamptz NOT NULL, a int, b int);
SELECT create_hypertable('test_partials', 'time');
INSERT INTO test_partials
VALUES -- chunk1
  ('2020-01-01 00:00'::timestamptz, 1, 2),
  ('2020-01-01 00:01'::timestamptz, 2, 2),
  ('2020-01-01 00:04'::timestamptz, 1, 2),
  ('2020-01-01 00:05'::timestamptz, 3, 1),
  ('2020-01-01 00:06'::timestamptz, 3, 2),
  ('2020-01-01 00:07'::timestamptz, 3, 3),
  ('2020-01-01 00:08'::timestamptz, 4, 1),
  -- chunk2
  ('2021-01-01 00:00'::timestamptz, 1, 2),
  ('2021-01-01 00:04'::timestamptz, 1, 2),
  ('2021-01-01 00:05'::timestamptz, 3, 1),
  ('2021-01-01 00:06'::timestamptz, 3, 2),
  ('2021-01-01 00:07'::timestamptz, 3, 3),
  -- chunk3
  ('2022-01-01 00:00'::timestamptz, 1, 2),
  ('2022-01-01 00:04'::timestamptz, 1, 2),
  ('2022-01-01 00:05'::timestamptz, 3, 1);
-- enable compression, compress all chunks
ALTER TABLE test_partials SET (timescaledb.compress,
    timescaledb.compress_segmentby = 'a', timescaledb.compress_orderby = 'time desc');
SELECT compress_chunk(show_chunks('test_partials'));
VACUUM ANALYZE test_partials;
-- Chunks must be different size for plan stability
select count(*) from test_partials group by tableoid order by count(*) desc;

-- fully compressed
EXPLAIN (buffers off, costs off) SELECT * FROM test_partials ORDER BY time;


-- test P, F, F
INSERT INTO test_partials VALUES ('2020-01-01 00:03', 1, 2);
vacuum analyze test_partials;
-- Chunks must be different size for plan stability
select count(*) from test_partials group by tableoid order by count(*) desc;

EXPLAIN (buffers off, costs off) SELECT * FROM test_partials ORDER BY time;
-- verify correct results
SELECT * FROM test_partials ORDER BY time;


-- make second chunk partially compressed
-- P, P, F
INSERT INTO test_partials VALUES ('2021-01-01 00:03', 1, 2);
VACUUM ANALYZE test_partials;
-- Chunks must be different size for plan stability
select count(*) from test_partials group by tableoid order by count(*) desc;

EXPLAIN (buffers off, costs off) SELECT * FROM test_partials ORDER BY time;
-- verify correct results
SELECT * FROM test_partials ORDER BY time;


-- third chunk partially compressed and add new chunk
-- P, P, P, U
INSERT INTO test_partials VALUES ('2022-01-01 00:03', 1, 2);
INSERT INTO test_partials VALUES ('2023-01-01 00:03', 1, 2);
INSERT INTO test_partials VALUES ('2023-01-01 00:05', 3, 1);
VACUUM ANALYZE test_partials;
-- Chunks must be different size for plan stability
select count(*) from test_partials group by tableoid order by count(*) desc;

EXPLAIN (buffers off, costs off) SELECT * FROM test_partials ORDER BY time;


-- F, F, P, U
-- recompress all chunks
DO $$
DECLARE
  chunk regclass;
BEGIN
  FOR chunk IN
  SELECT relid
    FROM _timescaledb_catalog.chunk WHERE status = 9 and relid IN (SELECT relid FROM _timescaledb_catalog.compression_settings WHERE compress_relid IS NOT NULL)
    ORDER BY id
  LOOP
    EXECUTE format('select decompress_chunk(''%s'');', chunk::text);
    EXECUTE format('select compress_chunk(''%s'');', chunk::text);
  END LOOP;
END
$$;
INSERT INTO test_partials VALUES ('2022-01-01 00:02', 1, 2);
VACUUM ANALYZE test_partials;
-- Chunks must be different size for plan stability
select count(*) from test_partials group by tableoid order by count(*) desc;

EXPLAIN (BUFFERS OFF, COSTS OFF) SELECT * FROM test_partials ORDER BY time;

-- F, F, P, F, F
INSERT INTO test_partials VALUES ('2024-01-01 00:02', 1, 2);
SELECT compress_chunk(c) FROM show_chunks('test_partials', newer_than => '2022-01-01') c;
VACUUM ANALYZE test_partials;
-- Chunks must be different size for plan stability
select count(*) from test_partials group by tableoid order by count(*) desc;

EXPLAIN (buffers off, costs off) SELECT * FROM test_partials ORDER BY time;
-- verify result correctness
SELECT * FROM test_partials ORDER BY time;

-- Chunks must be different size for plan stability
select count(*) from test_partials group by tableoid order by count(*) desc;

-- add test for space partitioning with partial chunks
CREATE TABLE space_part (time timestamptz, a int, b int, c int);
SELECT create_hypertable('space_part', 'time', chunk_time_interval => INTERVAL '1 day');

INSERT INTO space_part VALUES
-- chunk1
('2020-01-01 00:00', 1, 1, 1),
('2020-01-01 00:00', 2, 1, 1),
('2020-01-01 00:03', 1, 1, 1),
('2020-01-01 00:03', 2, 1, 1);
INSERT INTO space_part values
-- chunk2
('2021-01-01 00:00', 1, 1, 1),
('2021-01-01 00:00', 2, 1, 1),
('2021-01-01 00:03', 1, 1, 1),
('2021-01-01 00:03', 2, 1, 1);
-- compress them
ALTER TABLE space_part SET (timescaledb.compress, timescaledb.orderby='"time" desc');
SELECT compress_chunk(show_chunks('space_part'));
-- make first chunk partial
INSERT INTO space_part VALUES
-- chunk1
('2020-01-01 00:01', 1, 1, 1),
('2020-01-01 00:01', 2, 1, 1);
VACUUM ANALYZE space_part;

-------- now enable the space partitioning, this will take effect for chunks created subsequently
SELECT add_dimension('space_part', 'a', number_partitions => 5);
-- plan is still the same
EXPLAIN (BUFFERS OFF, COSTS OFF) SELECT * FROM space_part ORDER BY time;

-- now add more chunks that do adhere to the new space partitioning
-- chunks 3,4
INSERT INTO space_part VALUES
('2022-01-01 00:00', 1, 1, 1),
('2022-01-01 00:00', 2, 1, 1),
('2022-01-01 00:03', 1, 1, 1),
('2022-01-01 00:03', 2, 1, 1);
VACUUM ANALYZE space_part;
-- plan still ok
EXPLAIN (BUFFERS OFF, COSTS OFF) SELECT * FROM space_part ORDER BY time;
-- compress them
SELECT compress_chunk(c, if_not_compressed=>true) FROM show_chunks('space_part') c;
VACUUM ANALYZE space_part;
-- plan still ok
EXPLAIN (BUFFERS OFF, COSTS OFF) SELECT * FROM space_part ORDER BY time;
-- make second one of them partial
insert into space_part values
('2022-01-01 00:02', 2, 1, 1),
('2022-01-01 00:02', 2, 1, 1);
VACUUM ANALYZE space_part;
EXPLAIN (BUFFERS OFF, COSTS OFF) SELECT * FROM space_part ORDER BY time;
-- make other one partial too
INSERT INTO space_part VALUES
('2022-01-01 00:02', 1, 1, 1);
VACUUM ANALYZE space_part;
EXPLAIN (BUFFERS OFF, COSTS OFF) SELECT * FROM space_part ORDER BY time;

-- test creation of unique expression index does not interfere with enabling compression
-- github issue 6205
create table mytab (col1 varchar(100) not null, col2 integer not null,
value double precision not null default 0, arrival_ts timestamptz not null, departure_ts timestamptz not null
default current_timestamp);

select create_hypertable('mytab', 'departure_ts');
create unique index myidx_unique ON
mytab (lower(col1::text), col2, departure_ts, arrival_ts);
alter table mytab set (timescaledb.compress);

-- github issue 6186
-- verify inserting into index works as expected during decompression
insert into mytab (col1, col2, value, arrival_ts, departure_ts)
values ('meter1', 1, 2.3, '2022-01-01'::timestamptz, '2022-01-01'::timestamptz),
('meTEr1', 2, 2.5, '2022-01-01'::timestamptz, '2022-01-01'::timestamptz),
('METEr1', 1, 2.9, '2022-01-01'::timestamptz, '2022-01-01 01:00'::timestamptz);
select compress_chunk(show_chunks('mytab'));
REINDEX TABLE mytab; -- should update index
select decompress_chunk(show_chunks('mytab'));
vacuum analyze mytab;
\set EXPLAIN 'EXPLAIN (buffers off, costs off,timing off,summary off)'
\set EXPLAIN_ANALYZE 'EXPLAIN (analyze,buffers off, costs off,timing off,summary off)'
-- do index scan on uncompressed, should give correct results
set enable_seqscan = off;
set enable_indexscan = on;
:EXPLAIN_ANALYZE select * from mytab where lower(col1::text) = 'meter1';
select * from mytab where lower(col1::text) = 'meter1';

-- check predicate index
CREATE INDEX myidx_partial ON mytab (value)
WHERE (value > 2.4 AND value < 3);
select compress_chunk(show_chunks('mytab'));
select decompress_chunk(show_chunks('mytab'));
:EXPLAIN_ANALYZE SELECT * FROM mytab WHERE value BETWEEN 2.4 AND 2.8;

-- check exclusion constraint with index - should not be supported
CREATE TABLE hyper_ex (
    time timestamptz,
    device_id TEXT NOT NULL,
    sensor_1 NUMERIC NULL DEFAULT 1,
    canceled boolean DEFAULT false,
    EXCLUDE USING btree (
        time WITH =, device_id WITH =
    ) WHERE (not canceled)
);

SELECT * FROM create_hypertable('hyper_ex', 'time', chunk_time_interval=> interval '1 month');
INSERT INTO hyper_ex(time, device_id,sensor_1) VALUES
('2022-01-01', 'dev2', 11),
('2022-01-01 01:00', 'dev2', 12);
\set ON_ERROR_STOP 0
ALTER TABLE hyper_ex SET (timescaledb.compress, timescaledb.compress_segmentby='device_id');
\set ON_ERROR_STOP 1

-- check deferred uniqueness
CREATE TABLE hyper_unique_deferred (
  time BIGINT UNIQUE DEFERRABLE INITIALLY DEFERRED,
  device_id TEXT NOT NULL,
  sensor_1 NUMERIC NULL DEFAULT 1 CHECK (sensor_1 > 10)
);
SELECT * FROM create_hypertable('hyper_unique_deferred', 'time', chunk_time_interval => 10);
INSERT INTO hyper_unique_deferred(time, device_id,sensor_1) VALUES (1257987700000000000, 'dev2', 11);
alter table hyper_unique_deferred set (timescaledb.compress);
select compress_chunk(show_chunks('hyper_unique_deferred')); -- also worked fine before 2.11.0
select decompress_chunk(show_chunks('hyper_unique_deferred'));
\set ON_ERROR_STOP 0
begin; insert INTO hyper_unique_deferred values (1257987700000000000, 'dev1', 1); abort;
\set ON_ERROR_STOP 1
select compress_chunk(show_chunks('hyper_unique_deferred'));
\set ON_ERROR_STOP 0
begin; insert INTO hyper_unique_deferred values (1257987700000000000, 'dev1', 1); abort;
\set ON_ERROR_STOP 1
-- tests chunks being compressed using different segmentby settings
-- github issue #7102
CREATE TABLE compression_drop(time timestamptz NOT NULL, v0 int, v1 int);
CREATE INDEX ON compression_drop(time);
CREATE INDEX ON compression_drop(v0,time);
SELECT create_hypertable('compression_drop','time',create_default_indexes:=false);
ALTER TABLE compression_drop SET (timescaledb.compress, timescaledb.compress_orderby='time DESC', timescaledb.compress_segmentby='v0');

-- insert data and compress chunk
INSERT INTO compression_drop(time, v0, v1)
SELECT time, v0, v0+1
FROM generate_series('2000-01-01 0:00:00+0'::timestamptz,'2000-01-03 23:55:00+0','2m') gtime(time), generate_series(1,5,1) gv0(v0);

SELECT compress_chunk(ch, true) AS "CHUNK_NAME" FROM show_chunks('compression_drop') ch ORDER BY ch DESC \gset

-- change segmentby column
ALTER TABLE compression_drop SET (timescaledb.compress_segmentby='v1');

-- insert more data and compress next chunk
INSERT INTO compression_drop(time, v0, v1)
SELECT time, v0, v0+1
FROM generate_series('2000-01-07 0:00:00+0'::timestamptz,'2000-01-09 23:55:00+0','2m') gtime(time), generate_series(1,5,1) gv0(v0);

SELECT compress_chunk(format('%I.%I',chunk_schema,chunk_name)) AS "CHUNK_NAME"
FROM timescaledb_information.chunks
WHERE hypertable_name = 'compression_drop' AND NOT is_compressed;

-- try dropping column v0, should fail
\set ON_ERROR_STOP 0
ALTER TABLE compression_drop DROP COLUMN v0;
\set ON_ERROR_STOP 1

DROP TABLE compression_drop;

SET client_min_messages = ERROR;
CREATE TABLE test2 (ts timestamptz, i integer not null, b bigint, t text);
SELECT table_name from create_hypertable('test2', 'ts', chunk_time_interval=> INTERVAL '1 day');

INSERT INTO test2
SELECT t,
       gen_rand_minstd(),
       gen_rand_minstd(),
       gen_rand_minstd()::text
FROM   generate_series('2018-03-02 1:00'::TIMESTAMPTZ, '2018-03-28 1:00', '1 hour') t;

ALTER TABLE test2 SET (
      timescaledb.compress,
      timescaledb.compress_segmentby = 'b',
      timescaledb.compress_orderby = 'ts DESC'
);

\set ON_ERROR_STOP 0
INSERT INTO test2(ts,b,t) VALUES ('2024-11-18 18:04:51',99,'magic');
\set ON_ERROR_STOP 1
ALTER TABLE test2 ALTER COLUMN i DROP NOT NULL;
INSERT INTO test2(ts,b,t) VALUES ('2024-11-18 18:04:51',99,'magic');
SELECT count(*) FROM test2 WHERE i IS NULL;
SELECT count(compress_chunk(ch)) FROM show_chunks('test2') ch;
SELECT count(*) FROM test2 WHERE i IS NULL;
SELECT count(decompress_chunk(ch)) FROM show_chunks('test2') ch;
SELECT count(*) FROM test2 WHERE i IS NULL;
SELECT count(compress_chunk(ch)) FROM show_chunks('test2') ch;
SELECT count(*) FROM test2 WHERE i IS NULL;

\set ON_ERROR_STOP 0
ALTER TABLE test2 ALTER COLUMN i SET NOT NULL;
DELETE FROM test2 WHERE i IS NULL;
SELECT count(*) FROM test2 WHERE i IS NULL;
ALTER TABLE test2 ALTER COLUMN i SET NOT NULL;
\set ON_ERROR_STOP 1

-- test set not null
CREATE TABLE test_notnull(time timestamptz, device text, value float);
SELECT create_hypertable('test_notnull','time');
ALTER TABLE test_notnull SET (timescaledb.compress, timescaledb.compress_segmentby='device');

INSERT INTO test_notnull VALUES ('2025-01-01','d1',NULL);
INSERT INTO test_notnull VALUES ('2025-01-01',NULL,NULL);

-- should fail since we have NULL value
\set ON_ERROR_STOP 0
ALTER TABLE test_notnull ALTER COLUMN value SET NOT NULL;
ALTER TABLE test_notnull ALTER COLUMN device SET NOT NULL;
\set ON_ERROR_STOP 1

SELECT compress_chunk(show_chunks('test_notnull'));
-- should fail since we have NULL value
\set ON_ERROR_STOP 0
ALTER TABLE test_notnull ALTER COLUMN value SET NOT NULL;
ALTER TABLE test_notnull ALTER COLUMN device SET NOT NULL;
\set ON_ERROR_STOP 1

UPDATE test_notnull SET value = 1;
ALTER TABLE test_notnull ALTER COLUMN value SET NOT NULL;
ALTER TABLE test_notnull ALTER COLUMN value DROP NOT NULL;
SELECT compress_chunk(show_chunks('test_notnull'));

ALTER TABLE test_notnull ALTER COLUMN value SET NOT NULL;
ALTER TABLE test_notnull ALTER COLUMN value DROP NOT NULL;
-- device still has NULL
\set ON_ERROR_STOP 0
ALTER TABLE test_notnull ALTER COLUMN device SET NOT NULL;
\set ON_ERROR_STOP 1

UPDATE test_notnull SET device = 'd1';
ALTER TABLE test_notnull ALTER COLUMN device SET NOT NULL;
ALTER TABLE test_notnull ALTER COLUMN device DROP NOT NULL;
SELECT compress_chunk(show_chunks('test_notnull'));
ALTER TABLE test_notnull ALTER COLUMN device SET NOT NULL;
ALTER TABLE test_notnull ALTER COLUMN device DROP NOT NULL;

-- test partial compressed chunks
-- NULL in uncompressed part only
INSERT INTO test_notnull VALUES ('2025-01-01',NULL,NULL);
\set ON_ERROR_STOP 0
ALTER TABLE test_notnull ALTER COLUMN device SET NOT NULL;
\set ON_ERROR_STOP 1

-- NULL in compressed part only
SELECT compress_chunk(show_chunks('test_notnull'));
INSERT INTO test_notnull VALUES ('2025-01-01','d1',2);
\set ON_ERROR_STOP 0
ALTER TABLE test_notnull ALTER COLUMN device SET NOT NULL;
\set ON_ERROR_STOP 1

-- test added columns and defaults
ALTER TABLE test_notnull ADD COLUMN c1 int;
\set ON_ERROR_STOP 0
ALTER TABLE test_notnull ALTER COLUMN c1 SET NOT NULL;
\set ON_ERROR_STOP 1

ALTER TABLE test_notnull ADD COLUMN c2 int DEFAULT 42;
ALTER TABLE test_notnull ALTER COLUMN c2 SET NOT NULL;
ALTER TABLE test_notnull ALTER COLUMN c2 DROP NOT NULL;

-- test column with default and explicit NULL
UPDATE test_notnull SET c2 = NULL;
\set ON_ERROR_STOP 0
ALTER TABLE test_notnull ALTER COLUMN c2 SET NOT NULL;
\set ON_ERROR_STOP 1
SELECT compress_chunk(show_chunks('test_notnull'));

\set ON_ERROR_STOP 0
ALTER TABLE test_notnull ALTER COLUMN c2 SET NOT NULL;
\set ON_ERROR_STOP 1

-- test alias in parameter name
CREATE TABLE alias(time timestamptz NOT NULL);
SELECT create_hypertable('alias','time');
ALTER TABLE alias SET (tsdb.compress, tsdb.compress_orderby='time DESC',tsdb.compress_segmentby='');
INSERT INTO alias SELECT '2025-01-01';
SELECT count(compress_chunk(ch)) FROM show_chunks('alias') ch;

-- test mixing postgres and timescaledb options
CREATE TABLE mix_pg_ts(time timestamptz, device text) WITH (tsdb.hypertable,tsdb.partition_column='time',fillfactor=90);
SELECT reloptions FROM pg_class WHERE relname='mix_pg_ts';
SELECT * FROM timescaledb_information.hypertable_compression_settings WHERE hypertable='mix_pg_ts'::regclass;
ALTER TABLE mix_pg_ts SET (timescaledb.compress, fillfactor=70, tsdb.orderby='time', timescaledb.compress_segmentby='device', autovacuum_enabled=true);
SELECT reloptions FROM pg_class WHERE relname='mix_pg_ts';
SELECT * FROM timescaledb_information.hypertable_compression_settings WHERE hypertable='mix_pg_ts'::regclass;

-- test resetting options
ALTER TABLE mix_pg_ts RESET (fillfactor, tsdb.segmentby);
SELECT reloptions FROM pg_class WHERE relname='mix_pg_ts';
SELECT * FROM timescaledb_information.hypertable_compression_settings WHERE hypertable='mix_pg_ts'::regclass;

-- test with compression enabled but no compressed chunks
CREATE TABLE alter_col_type_test(time timestamptz NOT NULL, device_id int, value float);
SELECT create_hypertable('alter_col_type_test','time');
INSERT INTO alter_col_type_test VALUES ('2025-01-01', 1, 10.5), ('2025-01-02', 2, 20.5);

-- alter column type should work on hypertable without compression
ALTER TABLE alter_col_type_test ALTER COLUMN device_id TYPE bigint;
SELECT * FROM alter_col_type_test ORDER BY time;

-- enable compression but don't compress any chunks yet
ALTER TABLE alter_col_type_test SET (timescaledb.compress, timescaledb.compress_segmentby='device_id');

-- alter column type should succeed when compression is enabled but no chunks are compressed
ALTER TABLE alter_col_type_test ALTER COLUMN device_id TYPE int;
ALTER TABLE alter_col_type_test ALTER COLUMN value TYPE double precision;

-- verify the changes worked
\d alter_col_type_test
SELECT * FROM alter_col_type_test ORDER BY time;

-- now compress a chunk
SELECT compress_chunk(show_chunks('alter_col_type_test'));

-- ALTER COLUMN TYPE should fail when chunks are compressed
\set ON_ERROR_STOP 0
ALTER TABLE alter_col_type_test ALTER COLUMN device_id TYPE text;
\set ON_ERROR_STOP 1

-- decompress and try again, should succeed
SELECT decompress_chunk(show_chunks('alter_col_type_test'));
ALTER TABLE alter_col_type_test ALTER COLUMN device_id TYPE bigint;
\d alter_col_type_test

-- verify we can still work with the table after type change
SELECT * FROM alter_col_type_test ORDER BY time;

-- compress again to verify compression still works
SELECT compress_chunk(show_chunks('alter_col_type_test'));

-- ALTER TYPE should fail again when compressed
\set ON_ERROR_STOP 0
ALTER TABLE alter_col_type_test ALTER COLUMN device_id TYPE text;
\set ON_ERROR_STOP 1

DROP TABLE alter_col_type_test;


-- Dropping the schema of a hypertable should also drop its compressed chunks
-- and evict their chunk statistics, including those of a continuous aggregate
-- in the same schema
CREATE SCHEMA drop_schema_test;
CREATE TABLE drop_schema_test.t(time timestamptz NOT NULL, value int)
  WITH (tsdb.hypertable, tsdb.partition_column = 'time', tsdb.chunk_interval = '1 day');
INSERT INTO drop_schema_test.t
  SELECT t, 1 FROM generate_series('2025-01-01'::timestamptz, '2025-01-03', '1 hour') t;
CREATE MATERIALIZED VIEW drop_schema_test.agg WITH (timescaledb.continuous) AS
  SELECT time_bucket('1 hour', time) AS bucket, sum(value) FROM drop_schema_test.t GROUP BY 1
  WITH DATA;
ALTER MATERIALIZED VIEW drop_schema_test.agg SET (timescaledb.compress);
SELECT count(compress_chunk(c)) FROM show_chunks('drop_schema_test.t') c;
SELECT count(compress_chunk(c)) FROM show_chunks('drop_schema_test.agg') c;
SELECT count(*) FROM drop_schema_test.t WHERE value > 0;
SELECT count(*) FROM drop_schema_test.agg WHERE sum > 0;

CREATE TEMP TABLE drop_schema_compressed AS
  SELECT compress_relid::oid AS relid
  FROM _timescaledb_catalog.compression_settings
  WHERE relid IN (SELECT show_chunks('drop_schema_test.t')
                  UNION ALL SELECT show_chunks('drop_schema_test.agg'));
SELECT count(*) AS compressed_chunks FROM drop_schema_compressed;
SELECT count(*) AS stats FROM _timescaledb_functions.chunk_statistics() s
  WHERE s.compressed_relid::oid IN (SELECT relid FROM drop_schema_compressed);

DROP SCHEMA drop_schema_test CASCADE;

SELECT count(*) AS leftover_compressed_chunks FROM pg_class
  WHERE oid IN (SELECT relid FROM drop_schema_compressed);
SELECT count(*) AS leftover_stats FROM _timescaledb_functions.chunk_statistics() s
  WHERE s.compressed_relid::oid IN (SELECT relid FROM drop_schema_compressed);
DROP TABLE drop_schema_compressed;

-- rows written before ADD COLUMN ... DEFAULT sort by the default value when compressed
CREATE TABLE add_col_orderby (ts int NOT NULL, s int);
SELECT create_hypertable('add_col_orderby', 'ts', chunk_time_interval => 1000);
INSERT INTO add_col_orderby VALUES (1, 1), (2, 2);
ALTER TABLE add_col_orderby ADD COLUMN v float8 DEFAULT 0;
INSERT INTO add_col_orderby VALUES (3, 1, NULL), (4, 2, 5), (5, 3, 0);
ALTER TABLE add_col_orderby SET (timescaledb.compress, timescaledb.compress_segmentby = 's',
                                 timescaledb.compress_orderby = 'v DESC NULLS FIRST, ts');
SELECT count(compress_chunk(c)) FROM show_chunks('add_col_orderby') c;
SELECT ts, v FROM add_col_orderby ORDER BY v, ts;
SELECT count(DISTINCT v) FROM add_col_orderby;
DROP TABLE add_col_orderby;

-- plain DROP TABLE removes the compressed relations
CREATE TABLE drop_plain (time timestamptz NOT NULL, d int, v float)
  WITH (tsdb.hypertable, tsdb.partition_column = 'time', tsdb.segmentby = 'd');
INSERT INTO drop_plain SELECT t, 1, 1
  FROM generate_series('2024-01-01'::timestamptz, '2024-01-20', '1h') t;
SELECT count(compress_chunk(c)) FROM show_chunks('drop_plain') c;
CREATE TEMP TABLE drop_plain_compressed AS
  SELECT compress_relid::oid AS relid
  FROM _timescaledb_catalog.compression_settings
  WHERE relid IN (SELECT show_chunks('drop_plain'));
SELECT count(*) AS compressed_relations FROM drop_plain_compressed;
DROP TABLE drop_plain;
SELECT count(*) AS leftover_compressed_relations FROM pg_class
  WHERE oid IN (SELECT relid FROM drop_plain_compressed);
DROP TABLE drop_plain_compressed;

-- drop_chunk removes the compressed relation
CREATE TABLE drop_one (time timestamptz NOT NULL, d int, v float)
  WITH (tsdb.hypertable, tsdb.partition_column = 'time', tsdb.segmentby = 'd');
INSERT INTO drop_one SELECT t, 1, 1
  FROM generate_series('2024-01-01'::timestamptz, '2024-01-20', '1h') t;
SELECT count(compress_chunk(c)) FROM show_chunks('drop_one') c;
SELECT show_chunks('drop_one') AS "DROP_ONE_CHUNK" LIMIT 1 \gset
SELECT compress_relid::oid AS "DROP_ONE_COMPRESSED"
  FROM _timescaledb_catalog.compression_settings
  WHERE relid = :'DROP_ONE_CHUNK'::regclass \gset
SELECT _timescaledb_functions.drop_chunk(:'DROP_ONE_CHUNK');
SELECT EXISTS (SELECT FROM pg_class WHERE oid = :DROP_ONE_COMPRESSED) AS leftover_compressed_relation;
DROP TABLE drop_one;

-- drop_chunks removes the compressed relations
CREATE TABLE drop_many (time timestamptz NOT NULL, d int, v float)
  WITH (tsdb.hypertable, tsdb.partition_column = 'time', tsdb.segmentby = 'd');
INSERT INTO drop_many SELECT t, 1, 1
  FROM generate_series('2024-01-01'::timestamptz, '2024-01-20', '1h') t;
SELECT count(compress_chunk(c)) FROM show_chunks('drop_many') c;
CREATE TEMP TABLE drop_many_compressed AS
  SELECT compress_relid::oid AS relid
  FROM _timescaledb_catalog.compression_settings
  WHERE relid IN (SELECT show_chunks('drop_many', older_than => '2024-01-15'::timestamptz));
SELECT count(*) AS compressed_relations FROM drop_many_compressed;
SELECT count(*) FROM drop_chunks('drop_many', older_than => '2024-01-15'::timestamptz);
SELECT count(*) AS leftover_compressed_relations FROM pg_class
  WHERE oid IN (SELECT relid FROM drop_many_compressed);
DROP TABLE drop_many_compressed;
DROP TABLE drop_many;

-- When adding a column to a hypertable, check every chunk if it has the column
-- instead of quitting after finding the first chunk with the column
CREATE TABLE t_addcol(time timestamptz NOT NULL, device int, v float);
SELECT table_name FROM create_hypertable('t_addcol', 'time', chunk_time_interval => interval '1 day');
ALTER TABLE t_addcol SET (timescaledb.compress, timescaledb.compress_orderby = 'time', timescaledb.compress_segmentby = 'device');
INSERT INTO t_addcol VALUES ('2024-01-01 00:00:00+00', 1, 1), ('2024-01-02 00:00:00+00', 1, 1);

-- table has 2 chunks
SELECT show_chunks('t_addcol', older_than => '2024-01-02 00:00:00+00') AS "CHUNK1" \gset
SELECT show_chunks('t_addcol', newer_than => '2024-01-02 00:00:00+00') AS "CHUNK2" \gset
-- compress second chunk
SELECT count(compress_chunk(:'CHUNK2'));
SELECT compress_relid::regclass AS "COMP2" FROM _timescaledb_catalog.compression_settings WHERE relid::regclass = :'CHUNK2'::regclass \gset

-- Create 1st chunk with a source table, add "newcol" column to it and compress it
CREATE TABLE prebuilt (LIKE :COMP2);

ALTER TABLE prebuilt ADD COLUMN newcol _timescaledb_internal.compressed_data;
SELECT _timescaledb_functions.create_compressed_chunk(:'CHUNK1', 'prebuilt', 0, 0, 0, 0, 0, 0, 0, 0);

-- Now add "newcol" column to the entire hypertable.
-- Should skip 1st chunk as it already has "newcol" column, should add "newcol" to second chunk.
ALTER TABLE t_addcol ADD COLUMN newcol int DEFAULT 42;
SELECT count(*) AS newcol_in_chunk2_compressed FROM pg_attribute WHERE attrelid = :'COMP2'::regclass AND attname = 'newcol';

-- Should not crash as all chunks have correct columns
CALL merge_chunks(:'CHUNK1', :'CHUNK2');

drop table t_addcol cascade;

CREATE OR REPLACE FUNCTION test_has_proper_errcode(stmt text)
    RETURNS boolean
    LANGUAGE plpgsql
AS $$
DECLARE
    sqlstate_code text;
    msg          text;
BEGIN
    EXECUTE stmt;
    -- statement did NOT raise: there is no error code to classify
    RAISE NOTICE 'no error raised by: %', stmt;
    RETURN false;
EXCEPTION
    WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS
            sqlstate_code = RETURNED_SQLSTATE,
            msg           = MESSAGE_TEXT;
        RAISE NOTICE 'sqlstate=% message=%', sqlstate_code, msg;
        RETURN sqlstate_code <> 'XX000';   -- TRUE = proper (non-internal) error
END;
$$;

-- Check that adding a new column of wrong type to compressed chunk gives correct error message
CREATE TABLE t_addcol(time timestamptz NOT NULL, device int, v float);
SELECT table_name FROM create_hypertable('t_addcol', 'time', chunk_time_interval => interval '1 day');
ALTER TABLE t_addcol SET (timescaledb.compress, timescaledb.compress_orderby = 'time', timescaledb.compress_segmentby = 'device');
INSERT INTO t_addcol VALUES ('2024-01-01 00:00:00+00', 1, 1), ('2024-01-02 00:00:00+00', 1, 1);

-- table has 2 chunks
SELECT show_chunks('t_addcol', older_than => '2024-01-02 00:00:00+00') AS "CHUNK1" \gset
SELECT show_chunks('t_addcol', newer_than => '2024-01-02 00:00:00+00') AS "CHUNK2" \gset
-- compress second chunk
SELECT count(compress_chunk(:'CHUNK2'));
SELECT compress_relid::regclass AS "COMP2" FROM _timescaledb_catalog.compression_settings WHERE relid::regclass = :'CHUNK2'::regclass \gset

-- Create 1st chunk with a source table, add "newcol" column of wrong type to it and compress it
CREATE TABLE prebuilt (LIKE :COMP2);

ALTER TABLE prebuilt ADD COLUMN wrongcol text;
SELECT _timescaledb_functions.create_compressed_chunk(:'CHUNK1', 'prebuilt', 0, 0, 0, 0, 0, 0, 0, 0);

-- Adding the column fails because the 1st compressed chunk has a column of wrong type
\set ON_ERROR_STOP 0
SELECT test_has_proper_errcode('ALTER TABLE t_addcol ADD COLUMN wrongcol int DEFAULT 42');
ALTER TABLE t_addcol ADD COLUMN wrongcol int DEFAULT 42;
\set ON_ERROR_STOP 1

drop table t_addcol cascade;

-- Check that adding new column with metadata column name produces correct error message
CREATE TABLE t_addcol(time timestamptz NOT NULL, device int, v float);
SELECT table_name FROM create_hypertable('t_addcol', 'time', chunk_time_interval => interval '1 day');
ALTER TABLE t_addcol SET (timescaledb.compress, timescaledb.compress_orderby = 'time', timescaledb.compress_segmentby = 'device');

INSERT INTO t_addcol VALUES ('2024-01-01', 1, 1.0);
SELECT count(compress_chunk(c)) FROM show_chunks('t_addcol') c;

ALTER TABLE t_addcol ADD COLUMN "_ts_meta_count" int DEFAULT 42;

INSERT INTO t_addcol VALUES ('2024-01-01 12:00', 2, 2.0, 99);

\set ON_ERROR_STOP 0
SELECT test_has_proper_errcode(format('SELECT compress_chunk(c, recompress => true) FROM show_chunks(%L) c', 't_addcol'));
SELECT compress_chunk(c, recompress => true) FROM show_chunks('t_addcol') c;
\set ON_ERROR_STOP 1

drop table t_addcol cascade;
drop FUNCTION test_has_proper_errcode cascade;

-- Compression rejects a columnstore table whose columns were changed in restoring mode
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
CREATE TABLE altered_cs(time timestamptz NOT NULL, device int, v int, t text, u text)
WITH (tsdb.hypertable, tsdb.segmentby='device', tsdb.orderby='time',
      tsdb.index='minmax(v), firstlast(u), bloom(t)');
CREATE PROCEDURE test_altered_cs(alter_cmd text) LANGUAGE plpgsql AS $$
DECLARE
    chunk regclass;
    comp regclass;
    bloom name;
BEGIN
    TRUNCATE altered_cs;
    INSERT INTO altered_cs VALUES ('2025-01-01 00:00+00', 1, 1, 'a', 'a');
    SELECT c INTO chunk FROM show_chunks('altered_cs') c;
    PERFORM compress_chunk(chunk);
    SELECT compress_relid INTO comp FROM _timescaledb_catalog.compression_settings WHERE relid = chunk;
    -- the bloom column prefix depends on the platform
    SELECT attname INTO bloom FROM pg_attribute WHERE attrelid = comp AND attname LIKE '\_ts\_meta\_v2\_bloom%\_t';
    IF bloom IS NOT NULL THEN
        alter_cmd := pg_catalog.replace(alter_cmd, '_ts_meta_v2_bloomh_t', pg_catalog.quote_ident(bloom));
    END IF;
    PERFORM pg_catalog.set_config('timescaledb.restoring', 'on', true);
    EXECUTE pg_catalog.format('ALTER TABLE %s %s', comp, alter_cmd);
    PERFORM pg_catalog.set_config('timescaledb.restoring', 'off', true);
    INSERT INTO altered_cs VALUES ('2025-01-01 00:01+00', 1, 2, 'b', 'b');
    BEGIN
        PERFORM compress_chunk(chunk);
        RAISE NOTICE 'recompress: ok';
    EXCEPTION WHEN OTHERS THEN
        RAISE NOTICE 'recompress: %', SQLERRM;
    END;
    SET LOCAL timescaledb.enable_direct_compress_insert = true;
    BEGIN
        INSERT INTO altered_cs
        SELECT '2025-01-01 00:02+00'::timestamptz + i * interval '1 second', 1, i, 'c', 'c'
        FROM generate_series(1, 10) i;
        RAISE NOTICE 'direct compress: ok';
    EXCEPTION WHEN OTHERS THEN
        RAISE NOTICE 'direct compress: %', SQLERRM;
    END;
END
$$;
\c :TEST_DBNAME :ROLE_SUPERUSER
CALL test_altered_cs('ALTER COLUMN _ts_meta_count TYPE bigint');
CALL test_altered_cs('ALTER COLUMN _ts_meta_count TYPE text');
CALL test_altered_cs('DROP COLUMN _ts_meta_count');
CALL test_altered_cs('ALTER COLUMN _ts_meta_min_1 TYPE text');
CALL test_altered_cs('ALTER COLUMN _ts_meta_max_1 TYPE bigint USING NULL');
CALL test_altered_cs('ALTER COLUMN _ts_meta_v2_min_v TYPE text');
CALL test_altered_cs('ALTER COLUMN _ts_meta_v2_max_v TYPE bigint');
CALL test_altered_cs('ALTER COLUMN _ts_meta_v2_first_u TYPE int USING NULL');
CALL test_altered_cs('ALTER COLUMN _ts_meta_v2_last_u TYPE name');
CALL test_altered_cs('ALTER COLUMN _ts_meta_v2_bloomh_t TYPE bytea USING NULL');
CALL test_altered_cs('ALTER COLUMN _ts_meta_v2_bloomh_t TYPE int USING NULL');
CALL test_altered_cs('ALTER COLUMN device TYPE text');
CALL test_altered_cs('ALTER COLUMN device TYPE bigint');
CALL test_altered_cs('ALTER COLUMN v TYPE bytea USING NULL');
CALL test_altered_cs('DROP COLUMN v');
CALL test_altered_cs('DROP COLUMN device');
SELECT count(*) FROM altered_cs;
DROP TABLE altered_cs;
DROP PROCEDURE test_altered_cs;
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER

-- column drops cascaded from other objects
CREATE TABLE cascade_drop(time timestamptz NOT NULL, device int, b numeric,
    g numeric GENERATED ALWAYS AS (b * 2) STORED, v numeric GENERATED ALWAYS AS (b + 1) STORED);
SELECT create_hypertable('cascade_drop', 'time', create_default_indexes => false);
ALTER TABLE cascade_drop SET (timescaledb.compress, timescaledb.compress_segmentby = 'device',
    timescaledb.compress_orderby = 'g, time');
INSERT INTO cascade_drop(time, device, b) VALUES ('2025-01-01 00:00+00', 1, 1), ('2025-01-01 00:01+00', 1, 2);
SELECT count(compress_chunk(ch)) FROM show_chunks('cascade_drop') ch;
\set ON_ERROR_STOP 0
-- orderby column removed through dependency
ALTER TABLE cascade_drop DROP COLUMN b CASCADE;
\set ON_ERROR_STOP 1
-- non-key generated columns removed through dependency
SELECT count(decompress_chunk(ch)) FROM show_chunks('cascade_drop') ch;
ALTER TABLE cascade_drop SET (timescaledb.compress_orderby = 'time');
SELECT count(compress_chunk(ch)) FROM show_chunks('cascade_drop') ch;
ALTER TABLE cascade_drop DROP COLUMN b CASCADE;
SELECT attname FROM pg_attribute a, show_chunks('cascade_drop') ch, _timescaledb_catalog.compression_settings cs
WHERE cs.relid = ch AND a.attrelid = cs.compress_relid AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY attname;
ALTER TABLE cascade_drop ADD COLUMN v int8;
DELETE FROM cascade_drop WHERE v = 1;
SELECT count(*) FROM cascade_drop;
DROP TABLE cascade_drop;

-- column drops cascaded from DROP TYPE
CREATE TYPE cascade_type AS ENUM ('a', 'b');
CREATE TABLE cascade_type_drop(time timestamptz NOT NULL, device int, e cascade_type, s cascade_type);
SELECT create_hypertable('cascade_type_drop', 'time', create_default_indexes => false);
ALTER TABLE cascade_type_drop SET (timescaledb.compress, timescaledb.compress_segmentby = 's',
    timescaledb.compress_orderby = 'time');
INSERT INTO cascade_type_drop VALUES ('2025-01-01 00:00+00', 1, 'a', 'a');
SELECT count(compress_chunk(ch)) FROM show_chunks('cascade_type_drop') ch;
\set ON_ERROR_STOP 0
-- segmentby column removed through DROP TYPE
DROP TYPE cascade_type CASCADE;
\set ON_ERROR_STOP 1
-- segmentby column of a compressed chunk removed through DROP TYPE
ALTER TABLE cascade_type_drop SET (timescaledb.compress_segmentby = 'device');
\set ON_ERROR_STOP 0
DROP TYPE cascade_type CASCADE;
\set ON_ERROR_STOP 1
SELECT count(decompress_chunk(ch)) FROM show_chunks('cascade_type_drop') ch;
SELECT count(compress_chunk(ch)) FROM show_chunks('cascade_type_drop') ch;
DROP TYPE cascade_type CASCADE;
SELECT attname FROM pg_attribute a, show_chunks('cascade_type_drop') ch, _timescaledb_catalog.compression_settings cs
WHERE cs.relid = ch AND a.attrelid = cs.compress_relid AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY attname;
SELECT count(*) FROM cascade_type_drop;
DROP TABLE cascade_type_drop;

-- ADD COLUMN IF NOT EXISTS on an existing orderby column
CREATE TABLE cascade_ine(time timestamptz NOT NULL, device int, v int);
SELECT create_hypertable('cascade_ine', 'time', create_default_indexes => false);
ALTER TABLE cascade_ine SET (timescaledb.compress, timescaledb.compress_segmentby = 'device',
    timescaledb.compress_orderby = 'time');
INSERT INTO cascade_ine VALUES ('2025-01-01 00:00+00', 1, 1);
SELECT count(compress_chunk(ch)) FROM show_chunks('cascade_ine') ch;
ALTER TABLE cascade_ine ADD COLUMN IF NOT EXISTS time int;
ALTER TABLE cascade_ine ADD COLUMN IF NOT EXISTS device text;
DROP TABLE cascade_ine;

-- hypertable dropped together with the type of one of its columns
\c :TEST_DBNAME :ROLE_SUPERUSER
CREATE SCHEMA cascade_schema;
CREATE TYPE cascade_schema.comp AS (a int);
CREATE TABLE cascade_schema.ht(time timestamptz NOT NULL, device int, c cascade_schema.comp);
SELECT create_hypertable('cascade_schema.ht', 'time', create_default_indexes => false);
ALTER TABLE cascade_schema.ht SET (timescaledb.compress, timescaledb.compress_segmentby = 'device',
    timescaledb.compress_orderby = 'time');
INSERT INTO cascade_schema.ht VALUES ('2025-01-01 00:00+00', 1, ROW(1));
SELECT count(compress_chunk(ch)) FROM show_chunks('cascade_schema.ht') ch;
DROP SCHEMA cascade_schema CASCADE;
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER

-- column changes on columnstore relations are blocked
CREATE TABLE cs_alter(time timestamptz NOT NULL, device text, v int);
SELECT create_hypertable('cs_alter', 'time', create_default_indexes => false);
ALTER TABLE cs_alter SET (timescaledb.compress, timescaledb.compress_segmentby = 'device',
    timescaledb.compress_orderby = 'time');
INSERT INTO cs_alter VALUES ('2025-01-01 00:00+00', 'd1', 1);
SELECT count(compress_chunk(ch)) FROM show_chunks('cs_alter') ch;
SELECT cs.compress_relid AS cs_alter_rel FROM _timescaledb_catalog.compression_settings cs, show_chunks('cs_alter') ch
WHERE cs.relid = ch \gset
\set ON_ERROR_STOP 0
ALTER TABLE :cs_alter_rel ALTER COLUMN device TYPE bigint USING 1;
ALTER TABLE :cs_alter_rel ALTER COLUMN _ts_meta_count TYPE bigint;
ALTER TABLE :cs_alter_rel DROP COLUMN device;
ALTER TABLE :cs_alter_rel ADD COLUMN x int;
ALTER TABLE :cs_alter_rel RENAME COLUMN v TO device2;
ALTER TYPE :cs_alter_rel RENAME ATTRIBUTE v TO device2;
\set ON_ERROR_STOP 1
ALTER TABLE :cs_alter_rel ALTER COLUMN device SET STATISTICS 100;
SELECT * FROM cs_alter WHERE device = 'd1';
DROP TABLE cs_alter;

-- columnstore relations cannot be dropped through a dependency cascade
CREATE TABLE cs_cascade(time timestamptz NOT NULL, device text, v int);
SELECT create_hypertable('cs_cascade', 'time', create_default_indexes => false);
ALTER TABLE cs_cascade SET (timescaledb.compress, timescaledb.compress_segmentby = 'device',
    timescaledb.compress_orderby = 'time');
INSERT INTO cs_cascade VALUES ('2025-01-01 00:00+00', 'd1', 1);
SELECT count(compress_chunk(ch)) FROM show_chunks('cs_cascade') ch;
SELECT cs.compress_relid AS cs_cascade_rel FROM _timescaledb_catalog.compression_settings cs, show_chunks('cs_cascade') ch
WHERE cs.relid = ch \gset
SELECT relname AS cs_cascade_relname FROM pg_class WHERE oid = :'cs_cascade_rel'::regclass \gset
\c :TEST_DBNAME :ROLE_SUPERUSER
CREATE SCHEMA cs_cascade_schema AUTHORIZATION :ROLE_DEFAULT_PERM_USER;
CREATE SCHEMA cs_assoc_schema AUTHORIZATION :ROLE_DEFAULT_PERM_USER;
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
ALTER TABLE :cs_cascade_rel SET SCHEMA cs_cascade_schema;
\set ON_ERROR_STOP 0
DROP SCHEMA cs_cascade_schema CASCADE;
\set ON_ERROR_STOP 1
SELECT * FROM cs_cascade;
\c :TEST_DBNAME :ROLE_SUPERUSER
ALTER TABLE cs_cascade_schema.:cs_cascade_relname SET SCHEMA _timescaledb_internal;
DROP SCHEMA cs_cascade_schema;
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
SELECT count(decompress_chunk(ch)) FROM show_chunks('cs_cascade') ch;
SELECT * FROM cs_cascade;
DROP TABLE cs_cascade;

-- dropping a schema with both the chunk and its columnstore relation works
CREATE TABLE cs_assoc(time timestamptz NOT NULL, device text, v int);
SELECT create_hypertable('cs_assoc', 'time', associated_schema_name => 'cs_assoc_schema',
    create_default_indexes => false);
ALTER TABLE cs_assoc SET (timescaledb.compress, timescaledb.compress_segmentby = 'device',
    timescaledb.compress_orderby = 'time');
INSERT INTO cs_assoc VALUES ('2025-01-01 00:00+00', 'd1', 1);
SELECT count(compress_chunk(ch)) FROM show_chunks('cs_assoc') ch;
DROP SCHEMA cs_assoc_schema CASCADE;
SELECT count(*) FROM show_chunks('cs_assoc');
SELECT count(*) FROM _timescaledb_catalog.compression_settings cs
WHERE NOT EXISTS (SELECT FROM pg_class c WHERE c.oid = cs.relid);
SELECT * FROM cs_assoc;
DROP TABLE cs_assoc;

-- compressing a chunk that is in use in the same session fails
CREATE TABLE cs_inuse(time timestamptz NOT NULL, device text, v int);
SELECT create_hypertable('cs_inuse', 'time', create_default_indexes => false);
ALTER TABLE cs_inuse SET (timescaledb.compress, timescaledb.compress_segmentby = 'device',
    timescaledb.compress_orderby = 'time');
INSERT INTO cs_inuse VALUES ('2025-01-01 00:00+00', 'd1', 1), ('2025-01-01 01:00+00', 'd1', 2);
SELECT show_chunks('cs_inuse') AS cs_inuse_chunk \gset
CREATE FUNCTION cs_inuse_compress() RETURNS bool LANGUAGE plpgsql AS $$
BEGIN
    PERFORM compress_chunk(ch) FROM show_chunks('cs_inuse') ch;
    RETURN true;
END $$;
\set ON_ERROR_STOP 0
BEGIN;
DECLARE cs_inuse_cur CURSOR FOR SELECT * FROM :cs_inuse_chunk FOR UPDATE;
FETCH 1 FROM cs_inuse_cur;
SELECT compress_chunk(:'cs_inuse_chunk');
ROLLBACK;
DELETE FROM cs_inuse WHERE cs_inuse_compress();
CREATE FUNCTION cs_inuse_trig() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
CREATE CONSTRAINT TRIGGER cs_inuse_deferred AFTER UPDATE ON cs_inuse
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION cs_inuse_trig();
BEGIN;
UPDATE cs_inuse SET v = v;
SELECT compress_chunk(:'cs_inuse_chunk');
ROLLBACK;
DROP TRIGGER cs_inuse_deferred ON cs_inuse;
DROP FUNCTION cs_inuse_trig();
\set ON_ERROR_STOP 1
SELECT * FROM cs_inuse ORDER BY time;
-- deleting the rows keeps the storage, so it works
BEGIN;
SET LOCAL timescaledb.compress_truncate_behaviour = truncate_disabled;
DECLARE cs_inuse_cur CURSOR FOR SELECT * FROM :cs_inuse_chunk FOR UPDATE;
FETCH 1 FROM cs_inuse_cur;
SELECT count(compress_chunk(:'cs_inuse_chunk'));
CLOSE cs_inuse_cur;
SELECT * FROM cs_inuse ORDER BY time;
ROLLBACK;
BEGIN;
SET LOCAL timescaledb.compress_truncate_behaviour = truncate_or_delete;
DECLARE cs_inuse_cur CURSOR FOR SELECT * FROM :cs_inuse_chunk FOR UPDATE;
FETCH 1 FROM cs_inuse_cur;
SELECT count(compress_chunk(:'cs_inuse_chunk'));
CLOSE cs_inuse_cur;
SELECT * FROM cs_inuse ORDER BY time;
ROLLBACK;
SELECT count(compress_chunk(ch)) FROM show_chunks('cs_inuse') ch;
SELECT * FROM cs_inuse ORDER BY time;
DROP TABLE cs_inuse;
DROP FUNCTION cs_inuse_compress();
-- SET NOT NULL on a column that got its default after it was added
CREATE TABLE test_notnull_default(time timestamptz NOT NULL, value int) WITH (tsdb.hypertable, tsdb.orderby='time');
INSERT INTO test_notnull_default VALUES ('2025-01-01 00:00:00+00', 1);
SELECT count(compress_chunk(c)) FROM show_chunks('test_notnull_default') c;
ALTER TABLE test_notnull_default ADD COLUMN c1 int;
ALTER TABLE test_notnull_default ALTER COLUMN c1 SET DEFAULT 5;
\set ON_ERROR_STOP 0
ALTER TABLE test_notnull_default ALTER COLUMN c1 SET NOT NULL;
\set ON_ERROR_STOP 1
ALTER TABLE test_notnull_default ADD COLUMN c2 int DEFAULT 7;
ALTER TABLE test_notnull_default ALTER COLUMN c2 SET NOT NULL;
SELECT count(decompress_chunk(c)) FROM show_chunks('test_notnull_default') c;
SELECT value, c1, c2 FROM test_notnull_default;
DROP TABLE test_notnull_default;
