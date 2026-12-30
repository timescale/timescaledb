-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

\c :TEST_DBNAME :ROLE_SUPERUSER

-- create compressed hypertable
CREATE TABLE "public"."metrics" (
    "time" timestamp with time zone NOT NULL,
    "device_id" "text",
    "val" double precision
);
SELECT create_hypertable('public.metrics', 'time');
ALTER TABLE metrics SET (timescaledb.compress, timescaledb.compress_orderby = 'time', timescaledb.compress_segmentby = 'device_id');

-- insert uncompressed row into hypertable
INSERT INTO metrics (time, device_id, val)
VALUES('2023-05-01T00:00:00Z'::timestamptz, 1, 1.0);

SELECT count(*) FROM _timescaledb_internal._hyper_1_1_chunk;

-- compress these rows, we do this to get compressed row data for the test
SELECT compress_chunk('_timescaledb_internal._hyper_1_1_chunk');

-- look up the compressed chunk relation for the chunk
SELECT compress_relid AS "COMPRESSED_CHUNK" FROM _timescaledb_catalog.compression_settings WHERE relid = '_timescaledb_internal._hyper_1_1_chunk'::regclass \gset

-- create custom compressed chunk table
CREATE TABLE _timescaledb_internal.custom_compressed_chunk( LIKE :COMPRESSED_CHUNK);

-- copy compressed row from compressed table into custom compressed chunk table
INSERT INTO "_timescaledb_internal"."custom_compressed_chunk" SELECT * FROM :COMPRESSED_CHUNK;

-- decompress the rows, moving them back to uncompressed space
SELECT decompress_chunk('"_timescaledb_internal"."_hyper_1_1_chunk"');

-- attach compressed chunk to parent chunk
SELECT _timescaledb_functions.create_compressed_chunk(
    '"_timescaledb_internal"."_hyper_1_1_chunk"'::TEXT::REGCLASS,
    '"_timescaledb_internal"."custom_compressed_chunk"'::TEXT::REGCLASS,
    8192,
    8192,
    16384,
    8192,
    8192,
    16384,
    1,
    1
);

-- select total rows in chunk (should be 2)
SELECT count(*) FROM "_timescaledb_internal"."_hyper_1_1_chunk";

-- A non-owner must not be able to attach a compressed chunk
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
\set ON_ERROR_STOP 0
SELECT _timescaledb_functions.create_compressed_chunk(
    '"_timescaledb_internal"."_hyper_1_1_chunk"'::TEXT::REGCLASS,
    '"_timescaledb_internal"."custom_compressed_chunk"'::TEXT::REGCLASS,
    8192,
    8192,
    16384,
    8192,
    8192,
    16384,
    1,
    1
);
\set ON_ERROR_STOP 1


\c :TEST_DBNAME :ROLE_SUPERUSER

-- test create_compressed_chunk column/column type validation
CREATE TABLE selfref(time timestamptz NOT NULL, device text, value float);
SELECT create_hypertable('selfref', 'time');
ALTER TABLE selfref SET (timescaledb.compress, timescaledb.compress_segmentby = 'device');
INSERT INTO selfref VALUES ('2025-01-01', 'dev1', 1.0);
\set ON_ERROR_STOP 0
SELECT _timescaledb_functions.create_compressed_chunk(
    ch, ch,
    8192, 8192, 16384, 8192, 8192, 16384, 1, 1
) FROM show_chunks('selfref') ch;
\set ON_ERROR_STOP 1

-- create_compressed_chunk must reject a table where a segmentby column type does not match
CREATE TABLE badtype(time timestamptz NOT NULL, device text, value float);
SELECT create_hypertable('badtype', 'time');
ALTER TABLE badtype SET (timescaledb.compress, timescaledb.compress_segmentby = 'device');
INSERT INTO badtype VALUES ('2025-01-01', 'dev1', 1.0);
SELECT ch AS "BADTYPE_CHUNK" FROM show_chunks('badtype') ch LIMIT 1 \gset
-- segmentby column "device" has the wrong type (varchar instead of text)
CREATE TABLE _timescaledb_internal.badtype_compressed(_ts_meta_count int4, device varchar(3));
\set ON_ERROR_STOP 0
SELECT _timescaledb_functions.create_compressed_chunk(
    :'BADTYPE_CHUNK'::regclass, '_timescaledb_internal.badtype_compressed'::regclass,
    8192, 8192, 16384, 8192, 8192, 16384, 1, 1
);
\set ON_ERROR_STOP 1

-- create_compressed_chunk must reject a table where a metadata column type does not match
CREATE TABLE badcount(time timestamptz NOT NULL, device text, value float);
SELECT create_hypertable('badcount', 'time');
ALTER TABLE badcount SET (timescaledb.compress, timescaledb.compress_segmentby = 'device');
INSERT INTO badcount VALUES ('2025-01-01', 'dev1', 1.0);
SELECT ch AS "BADCOUNT_CHUNK" FROM show_chunks('badcount') ch LIMIT 1 \gset
-- metadata column "_ts_meta_count" has the wrong type (text instead of int4)
CREATE TABLE _timescaledb_internal.badcount_compressed(_ts_meta_count text, device text);
\set ON_ERROR_STOP 0
SELECT _timescaledb_functions.create_compressed_chunk(
    :'BADCOUNT_CHUNK'::regclass, '_timescaledb_internal.badcount_compressed'::regclass,
    8192, 8192, 16384, 8192, 8192, 16384, 1, 1
);
\set ON_ERROR_STOP 1

-- create_compressed_chunk must reject relations like views and partitioned
-- tables
CREATE TABLE norelkind(time timestamptz NOT NULL, device text, value float);
SELECT create_hypertable('norelkind', 'time');
ALTER TABLE norelkind SET (timescaledb.compress, timescaledb.compress_segmentby = 'device');
INSERT INTO norelkind VALUES ('2025-01-01', 'dev1', 1.0), ('2025-01-10', 'dev1', 1.0);
SELECT ch AS "NORELKIND_CHUNK1" FROM show_chunks('norelkind', older_than => '2025-01-05') ch \gset
SELECT ch AS "NORELKIND_CHUNK2" FROM show_chunks('norelkind', newer_than => '2025-01-05') ch \gset
SELECT compress_chunk(:'NORELKIND_CHUNK1');
SELECT compress_relid AS "NORELKIND_COMPRESSED" FROM _timescaledb_catalog.compression_settings WHERE relid = :'NORELKIND_CHUNK1'::regclass \gset
CREATE VIEW norelkind_view AS SELECT * FROM :NORELKIND_COMPRESSED WHERE false;
CREATE TABLE norelkind_partitioned (LIKE :NORELKIND_COMPRESSED) PARTITION BY RANGE (device);
\set ON_ERROR_STOP 0
SELECT _timescaledb_functions.create_compressed_chunk(
    :'NORELKIND_CHUNK2'::regclass, 'norelkind_view'::regclass,
    8192, 8192, 16384, 8192, 8192, 16384, 1, 1
);
SELECT _timescaledb_functions.create_compressed_chunk(
    :'NORELKIND_CHUNK2'::regclass, 'norelkind_partitioned'::regclass,
    8192, 8192, 16384, 8192, 8192, 16384, 1, 1
);
-- the compressed chunk of another chunk must be rejected as well, decompressing
-- either chunk would drop the compressed data of the other one
SELECT _timescaledb_functions.create_compressed_chunk(
    :'NORELKIND_CHUNK2'::regclass, :'NORELKIND_COMPRESSED'::regclass,
    8192, 8192, 16384, 8192, 8192, 16384, 1, 1
);
\set ON_ERROR_STOP 1
-- nothing was attached and the hypertable is still usable
SELECT count(*) FROM _timescaledb_catalog.compression_settings WHERE relid = :'NORELKIND_CHUNK2'::regclass;
SELECT count(*) FROM norelkind;

-- create_compressed_chunk must reject hypertables and chunks as the compressed
-- table even when they have the right columns, the relation gets dropped when
-- the chunk is decompressed later on
CREATE TABLE donor(time timestamptz NOT NULL, device text, value float);
SELECT create_hypertable('donor', 'time');
ALTER TABLE donor SET (timescaledb.compress, timescaledb.compress_segmentby = 'device');
INSERT INTO donor VALUES ('2025-01-01', 'dev1', 1.0), ('2025-01-10', 'dev1', 2.0);
SELECT ch AS "DONOR_CHUNK1" FROM show_chunks('donor', older_than => '2025-01-05') ch \gset
SELECT ch AS "DONOR_CHUNK2" FROM show_chunks('donor', newer_than => '2025-01-05') ch \gset
SELECT compress_chunk(:'DONOR_CHUNK1');
SELECT compress_relid AS "DONOR_COMPRESSED" FROM _timescaledb_catalog.compression_settings WHERE relid = :'DONOR_CHUNK1'::regclass \gset
-- a hypertable with the columns of a compressed chunk, and a chunk of it
CREATE TABLE mimic (LIKE :DONOR_COMPRESSED);
ALTER TABLE mimic ALTER COLUMN _ts_meta_min_1 SET NOT NULL;
SELECT create_hypertable('mimic', '_ts_meta_min_1');
INSERT INTO mimic SELECT * FROM :DONOR_COMPRESSED;
SELECT ch AS "MIMIC_CHUNK" FROM show_chunks('mimic') ch \gset
\set VERBOSITY default
\set ON_ERROR_STOP 0
-- a chunk of the same hypertable
SELECT _timescaledb_functions.create_compressed_chunk(
    :'DONOR_CHUNK2'::regclass, :'DONOR_CHUNK1'::regclass,
    8192, 8192, 16384, 8192, 8192, 16384, 1, 1
);
-- an uncompressed chunk of another hypertable with the right columns
SELECT _timescaledb_functions.create_compressed_chunk(
    :'DONOR_CHUNK2'::regclass, :'MIMIC_CHUNK'::regclass,
    8192, 8192, 16384, 8192, 8192, 16384, 1, 1
);
-- a hypertable with the right columns
SELECT _timescaledb_functions.create_compressed_chunk(
    :'DONOR_CHUNK2'::regclass, 'mimic'::regclass,
    8192, 8192, 16384, 8192, 8192, 16384, 1, 1
);
\set ON_ERROR_STOP 1
\set VERBOSITY terse
-- nothing was attached and the mimic hypertable still has its chunk
SELECT count(*) FROM _timescaledb_catalog.compression_settings WHERE relid = :'DONOR_CHUNK2'::regclass;
SELECT count(*) FROM mimic;
SELECT count(*) FROM show_chunks('mimic');

-- A table with a NULL count metadata column must be rejected: the metadata of
-- every batch is checked when the table is attached
CREATE TABLE nullcount(time timestamptz NOT NULL, device text, value float);
SELECT create_hypertable('nullcount', 'time');
ALTER TABLE nullcount SET (timescaledb.compress, timescaledb.compress_segmentby = 'device');
INSERT INTO nullcount VALUES ('2025-01-01', 'dev1', 1.0), ('2025-01-10', 'dev1', 2.0);
SELECT ch AS "NULLCOUNT_CHUNK1" FROM show_chunks('nullcount', older_than => '2025-01-05') ch \gset
SELECT ch AS "NULLCOUNT_CHUNK2" FROM show_chunks('nullcount', newer_than => '2025-01-05') ch \gset
SELECT compress_chunk(:'NULLCOUNT_CHUNK1');
SELECT compress_relid AS "NULLCOUNT_COMPRESSED" FROM _timescaledb_catalog.compression_settings WHERE relid = :'NULLCOUNT_CHUNK1'::regclass \gset
CREATE TABLE nullcount_compressed (LIKE :NULLCOUNT_COMPRESSED);
INSERT INTO nullcount_compressed SELECT * FROM :NULLCOUNT_COMPRESSED;
UPDATE nullcount_compressed SET _ts_meta_count = NULL;
\set VERBOSITY default
\set ON_ERROR_STOP 0
SELECT _timescaledb_functions.create_compressed_chunk(
    :'NULLCOUNT_CHUNK2'::regclass, 'nullcount_compressed'::regclass,
    8192, 8192, 16384, 8192, 8192, 16384, 1, 1
);
-- a count outside of the valid range
UPDATE nullcount_compressed SET _ts_meta_count = 0;
SELECT _timescaledb_functions.create_compressed_chunk(
    :'NULLCOUNT_CHUNK2'::regclass, 'nullcount_compressed'::regclass,
    8192, 8192, 16384, 8192, 8192, 16384, 1, 1
);
\set ON_ERROR_STOP 1
\set VERBOSITY terse
-- nothing was attached and the hypertable is still usable
SELECT count(*) FROM _timescaledb_catalog.compression_settings WHERE relid = :'NULLCOUNT_CHUNK2'::regclass;
SELECT * FROM nullcount ORDER BY time;
-- the same corruption inside the compressed chunk itself is reported as corrupt
-- data instead of an internal error when the chunk is read
UPDATE :NULLCOUNT_COMPRESSED SET _ts_meta_count = NULL;
\set ON_ERROR_STOP 0
SELECT * FROM nullcount ORDER BY time;
SELECT decompress_chunk(:'NULLCOUNT_CHUNK1');
\set ON_ERROR_STOP 1
-- The owner of a hypertable must not be able to attach a table owned by someone else
CREATE TABLE not_my_table(_ts_meta_count int, device text);
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
CREATE TABLE ownerchk(time timestamptz NOT NULL, device text, value float);
SELECT table_name FROM create_hypertable('ownerchk', 'time');
ALTER TABLE ownerchk SET (timescaledb.compress, timescaledb.compress_segmentby = 'device');
INSERT INTO ownerchk VALUES ('2025-01-01', 'dev1', 1.0);
SELECT ch AS "OWNERCHK_CHUNK" FROM show_chunks('ownerchk') ch LIMIT 1 \gset
\set ON_ERROR_STOP 0
SELECT _timescaledb_functions.create_compressed_chunk(
    :'OWNERCHK_CHUNK'::regclass, 'not_my_table'::regclass,
    8192, 8192, 16384, 8192, 8192, 16384, 1, 1
);
\set ON_ERROR_STOP 1
DROP TABLE ownerchk;
\c :TEST_DBNAME :ROLE_SUPERUSER
DROP TABLE not_my_table;

-- Scans of a compressed chunk check the column types of the compressed relation
-- changed in restoring mode
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
SET max_parallel_workers_per_gather = 0;
CREATE TABLE coltype(time timestamptz NOT NULL, device text, value float)
    WITH (tsdb.hypertable, tsdb.segmentby = 'device', tsdb.orderby = 'time');
INSERT INTO coltype VALUES ('2025-01-01 00:00:00+00', 'dev1', 1.0), ('2025-01-01 01:00:00+00', 'dev1', 2.0);
SELECT count(compress_chunk(ch)) FROM show_chunks('coltype') ch;
SELECT s.compress_relid AS "COLTYPE_COMPRESSED" FROM show_chunks('coltype') ch
JOIN _timescaledb_catalog.compression_settings s ON s.relid = ch \gset
\c :TEST_DBNAME :ROLE_SUPERUSER
SET max_parallel_workers_per_gather = 0;
SELECT * FROM coltype ORDER BY time;
SELECT min(time), max(time), count(*) FROM coltype;
EXPLAIN (costs off) SELECT min(time), max(time), count(*) FROM coltype;
\set ON_ERROR_STOP 0
-- compressed data column with a by-value, fixed-length by-reference and varlena type
SET timescaledb.restoring TO on;
ALTER TABLE :COLTYPE_COMPRESSED ALTER COLUMN value TYPE int8 USING 12345;
RESET timescaledb.restoring;
SELECT * FROM coltype;
SET timescaledb.restoring TO on;
ALTER TABLE :COLTYPE_COMPRESSED ALTER COLUMN value TYPE interval USING '1 day';
RESET timescaledb.restoring;
SELECT * FROM coltype;
SET timescaledb.restoring TO on;
ALTER TABLE :COLTYPE_COMPRESSED ALTER COLUMN value TYPE text USING 'abc';
RESET timescaledb.restoring;
SELECT * FROM coltype;
SELECT count(*) FROM coltype WHERE value > 0;
-- segmentby column with a by-value type
SET timescaledb.restoring TO on;
ALTER TABLE :COLTYPE_COMPRESSED ALTER COLUMN device TYPE int8 USING 12345;
RESET timescaledb.restoring;
SELECT device FROM coltype;
-- count column with a by-value type
SET timescaledb.restoring TO on;
ALTER TABLE :COLTYPE_COMPRESSED ALTER COLUMN _ts_meta_count TYPE int8;
RESET timescaledb.restoring;
SELECT time FROM coltype;
SELECT count(*) FROM coltype;
-- min/max metadata column with a varlena type
SET timescaledb.restoring TO on;
ALTER TABLE :COLTYPE_COMPRESSED ALTER COLUMN _ts_meta_count TYPE int4;
RESET timescaledb.restoring;
SET timescaledb.restoring TO on;
ALTER TABLE :COLTYPE_COMPRESSED ALTER COLUMN _ts_meta_min_1 TYPE text USING 'abc';
RESET timescaledb.restoring;
SELECT min(time), max(time), count(*) FROM coltype;
\set ON_ERROR_STOP 1
DROP TABLE coltype;

-- Decompression of a compressed chunk checks that the expected columns exist
-- after changes in restoring mode
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
CREATE TABLE colmiss(time timestamptz NOT NULL, device text, value int, UNIQUE (time, device))
    WITH (tsdb.hypertable, tsdb.segmentby = 'device', tsdb.orderby = 'time');
INSERT INTO colmiss VALUES ('2025-01-01 00:00:00+00', 'dev1', 1), ('2025-01-01 01:00:00+00', 'dev1', 2);
SELECT count(compress_chunk(ch)) FROM show_chunks('colmiss') ch;
SELECT s.compress_relid AS "COLMISS_COMPRESSED", ch AS "COLMISS_CHUNK" FROM show_chunks('colmiss') ch
JOIN _timescaledb_catalog.compression_settings s ON s.relid = ch \gset
\c :TEST_DBNAME :ROLE_SUPERUSER
\set ON_ERROR_STOP 0
-- compressed key column replaced by a column of the uncompressed type
SET timescaledb.restoring TO on;
ALTER TABLE :COLMISS_COMPRESSED ALTER COLUMN time TYPE timestamptz USING '2025-01-01 00:00:00+00';
RESET timescaledb.restoring;
INSERT INTO colmiss VALUES ('2025-01-01 00:00:00+00', 'dev1', 3);
UPDATE colmiss SET value = 4 WHERE time = '2025-01-01 00:00:00+00';
DELETE FROM colmiss WHERE time = '2025-01-01 00:00:00+00';
-- count column dropped
SET timescaledb.restoring TO on;
ALTER TABLE :COLMISS_COMPRESSED DROP COLUMN _ts_meta_count;
RESET timescaledb.restoring;
INSERT INTO colmiss VALUES ('2025-01-01 00:00:00+00', 'dev1', 3);
UPDATE colmiss SET value = 4 WHERE time = '2025-01-01 00:00:00+00';
DELETE FROM colmiss WHERE time = '2025-01-01 00:00:00+00';
SELECT compress_chunk(:'COLMISS_CHUNK', recompress => true);
SELECT decompress_chunk(:'COLMISS_CHUNK');
\set ON_ERROR_STOP 1
DROP TABLE colmiss;

-- DML on a compressed chunk checks the types of the columnstore columns
-- it filters on after changes in restoring mode
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
CREATE TABLE dmltype(time timestamptz NOT NULL, device int, value int, UNIQUE (time, device))
    WITH (tsdb.hypertable, tsdb.segmentby = 'device', tsdb.orderby = 'time',
    tsdb.sparse_index = 'bloom(value)');
INSERT INTO dmltype VALUES ('2025-01-01 00:00:00+00', 1, 1), ('2025-01-01 01:00:00+00', 1, 2);
SELECT count(compress_chunk(ch)) FROM show_chunks('dmltype') ch;
SELECT s.compress_relid AS "DMLTYPE_COMPRESSED" FROM show_chunks('dmltype') ch
JOIN _timescaledb_catalog.compression_settings s ON s.relid = ch \gset
SELECT attname AS "DMLTYPE_BLOOM" FROM pg_attribute
WHERE attrelid = :'DMLTYPE_COMPRESSED'::regclass AND attname LIKE '_ts_meta_v2_bloom%' \gset
\c :TEST_DBNAME :ROLE_SUPERUSER
\set ON_ERROR_STOP 0
-- segmentby column with a varlena type
SET timescaledb.restoring TO on;
ALTER TABLE :DMLTYPE_COMPRESSED ALTER COLUMN device TYPE text;
RESET timescaledb.restoring;
INSERT INTO dmltype VALUES ('2025-01-01 00:00:00+00', 1, 3);
UPDATE dmltype SET value = 4 WHERE device = 1;
DELETE FROM dmltype WHERE device = 1;
SET timescaledb.restoring TO on;
ALTER TABLE :DMLTYPE_COMPRESSED ALTER COLUMN device TYPE int USING device::int;
-- min/max metadata columns with a varlena type
ALTER TABLE :DMLTYPE_COMPRESSED ALTER COLUMN _ts_meta_min_1 TYPE text;
ALTER TABLE :DMLTYPE_COMPRESSED ALTER COLUMN _ts_meta_max_1 TYPE text;
RESET timescaledb.restoring;
INSERT INTO dmltype VALUES ('2025-01-01 00:00:00+00', 1, 3);
UPDATE dmltype SET value = 4 WHERE time = '2025-01-01 00:00:00+00';
DELETE FROM dmltype WHERE time = '2025-01-01 00:00:00+00';
SET timescaledb.restoring TO on;
ALTER TABLE :DMLTYPE_COMPRESSED ALTER COLUMN _ts_meta_min_1 TYPE timestamptz USING _ts_meta_min_1::timestamptz;
ALTER TABLE :DMLTYPE_COMPRESSED ALTER COLUMN _ts_meta_max_1 TYPE timestamptz USING _ts_meta_max_1::timestamptz;
-- bloom filter column with a by-value type
ALTER TABLE :DMLTYPE_COMPRESSED ALTER COLUMN :DMLTYPE_BLOOM TYPE int8 USING 12345;
RESET timescaledb.restoring;
DELETE FROM dmltype WHERE value = 1;
\set ON_ERROR_STOP 1
DROP TABLE dmltype;

-- create_compressed_chunk rejects metadata columns the settings do not require
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
CREATE TABLE metaext(time timestamptz NOT NULL, device int, value text)
    WITH (tsdb.hypertable, tsdb.segmentby = 'device', tsdb.orderby = 'time',
    tsdb.sparse_index = '');
INSERT INTO metaext VALUES ('2025-01-01 00:00:00+00', 1, 'a'), ('2025-01-01 01:00:00+00', 1, 'b');
SELECT ch AS "METAEXT_CHUNK" FROM show_chunks('metaext') ch \gset
SELECT compress_chunk(:'METAEXT_CHUNK');
SELECT compress_relid AS "METAEXT_COMPRESSED" FROM _timescaledb_catalog.compression_settings WHERE relid = :'METAEXT_CHUNK'::regclass \gset
CREATE TABLE metaext_extra (LIKE :METAEXT_COMPRESSED);
INSERT INTO metaext_extra SELECT * FROM :METAEXT_COMPRESSED;
ALTER TABLE metaext_extra ADD COLUMN _ts_meta_v2_min_value int8;
CREATE TABLE metaext_valid (LIKE :METAEXT_COMPRESSED);
INSERT INTO metaext_valid SELECT * FROM :METAEXT_COMPRESSED;
SELECT decompress_chunk(:'METAEXT_CHUNK');
\set VERBOSITY default
\set ON_ERROR_STOP 0
SELECT _timescaledb_functions.create_compressed_chunk(
    :'METAEXT_CHUNK'::regclass, 'metaext_extra'::regclass,
    8192, 8192, 16384, 8192, 8192, 16384, 2, 1
);
\set ON_ERROR_STOP 1
\set VERBOSITY terse
SELECT _timescaledb_functions.create_compressed_chunk(
    :'METAEXT_CHUNK'::regclass, 'metaext_valid'::regclass,
    8192, 8192, 16384, 8192, 8192, 16384, 2, 1
);
-- metadata columns with another type, like in tables attached by older versions
\c :TEST_DBNAME :ROLE_SUPERUSER
SET timescaledb.restoring TO on;
ALTER TABLE metaext_valid ADD COLUMN _ts_meta_v2_min_value int8, ADD COLUMN _ts_meta_v2_max_value int8;
ALTER TABLE metaext_valid ADD COLUMN _ts_meta_v2_min_renamed int8;
RESET timescaledb.restoring;
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
\set VERBOSITY default
\set ON_ERROR_STOP 0
SELECT * FROM metaext WHERE value > 'a' ORDER BY time;
-- renaming a column onto an existing metadata column
ALTER TABLE metaext RENAME COLUMN value TO renamed;
\set ON_ERROR_STOP 1
\set VERBOSITY terse
DROP TABLE metaext;
DROP TABLE metaext_extra;

-- create_compressed_chunk only attaches tables outside inheritance trees
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
CREATE TABLE plainrel(time timestamptz NOT NULL, device int, value text)
    WITH (tsdb.hypertable, tsdb.segmentby = 'device', tsdb.orderby = 'time');
INSERT INTO plainrel VALUES ('2025-01-01 00:00:00+00', 1, 'a');
SELECT ch AS "PLAINREL_CHUNK" FROM show_chunks('plainrel') ch \gset
SELECT compress_chunk(:'PLAINREL_CHUNK');
SELECT compress_relid AS "PLAINREL_COMPRESSED" FROM _timescaledb_catalog.compression_settings WHERE relid = :'PLAINREL_CHUNK'::regclass \gset
CREATE TABLE plainrel_parent (LIKE :PLAINREL_COMPRESSED);
CREATE TABLE plainrel_inherits () INHERITS (plainrel_parent);
CREATE TABLE plainrel_haschild (LIKE :PLAINREL_COMPRESSED);
CREATE TABLE plainrel_child () INHERITS (plainrel_haschild);
CREATE TABLE plainrel_partitioned (LIKE :PLAINREL_COMPRESSED) PARTITION BY LIST (device);
CREATE TABLE plainrel_partition PARTITION OF plainrel_partitioned FOR VALUES IN (1);
CREATE TYPE plainrel_type AS (_ts_meta_count int4);
CREATE TABLE plainrel_typed OF plainrel_type;
SELECT decompress_chunk(:'PLAINREL_CHUNK');
\set VERBOSITY default
\set ON_ERROR_STOP 0
SELECT _timescaledb_functions.create_compressed_chunk(
    :'PLAINREL_CHUNK'::regclass, 'plainrel_inherits'::regclass,
    8192, 8192, 16384, 8192, 8192, 16384, 1, 1
);
SELECT _timescaledb_functions.create_compressed_chunk(
    :'PLAINREL_CHUNK'::regclass, 'plainrel_haschild'::regclass,
    8192, 8192, 16384, 8192, 8192, 16384, 1, 1
);
SELECT _timescaledb_functions.create_compressed_chunk(
    :'PLAINREL_CHUNK'::regclass, 'plainrel_partition'::regclass,
    8192, 8192, 16384, 8192, 8192, 16384, 1, 1
);
SELECT _timescaledb_functions.create_compressed_chunk(
    :'PLAINREL_CHUNK'::regclass, 'plainrel_typed'::regclass,
    8192, 8192, 16384, 8192, 8192, 16384, 1, 1
);
\set ON_ERROR_STOP 1
\set VERBOSITY terse
DROP TABLE plainrel, plainrel_parent CASCADE;
DROP TABLE plainrel_haschild CASCADE;
DROP TABLE plainrel_partitioned;
DROP TABLE plainrel_typed;
DROP TYPE plainrel_type;

-- create_compressed_chunk rejects temporary tables
CREATE TABLE temprel(time timestamptz NOT NULL, device int, value text)
    WITH (tsdb.hypertable, tsdb.segmentby = 'device', tsdb.orderby = 'time');
INSERT INTO temprel VALUES ('2025-01-01 00:00:00+00', 1, 'a');
SELECT ch AS "TEMPREL_CHUNK" FROM show_chunks('temprel') ch \gset
SELECT compress_chunk(:'TEMPREL_CHUNK');
SELECT compress_relid AS "TEMPREL_COMPRESSED" FROM _timescaledb_catalog.compression_settings WHERE relid = :'TEMPREL_CHUNK'::regclass \gset
CREATE TEMP TABLE temprel_temp (LIKE :TEMPREL_COMPRESSED);
INSERT INTO temprel_temp SELECT * FROM :TEMPREL_COMPRESSED;
SELECT decompress_chunk(:'TEMPREL_CHUNK');
\set VERBOSITY default
\set ON_ERROR_STOP 0
SELECT _timescaledb_functions.create_compressed_chunk(
    :'TEMPREL_CHUNK'::regclass, 'temprel_temp'::regclass,
    8192, 8192, 16384, 8192, 8192, 16384, 1, 1
);
\set ON_ERROR_STOP 1
\set VERBOSITY terse
DROP TABLE temprel, temprel_temp;
