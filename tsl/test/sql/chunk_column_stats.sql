-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

\set PREFIX 'EXPLAIN (buffers off, costs off, timing off, summary off)'

CREATE OR REPLACE VIEW compressed_chunk_info_view AS
SELECT
   h.schema_name AS hypertable_schema,
   h.table_name AS hypertable_name,
   c.relid::text as chunk_name,
   c.status as chunk_status
FROM
   _timescaledb_catalog.hypertable h JOIN
  _timescaledb_catalog.chunk c ON h.id = c.hypertable_id
;

CREATE TABLE sample_table (
       time TIMESTAMP WITH TIME ZONE NOT NULL,
       sensor_id INTEGER NOT NULL,
       cpu double precision null,
       temperature double precision null,
       name varchar(100) default 'this is a default string value'
);
CREATE INDEX sense_idx ON sample_table (sensor_id);

SELECT * FROM create_hypertable('sample_table', 'time',
       chunk_time_interval => INTERVAL '2 months');

\set start_date '2022-01-28 01:09:53.583252+05:30'

-- insert into chunk1
INSERT INTO sample_table VALUES (:'start_date'::timestamptz, 1, 21.98, 33.123, 'new row1');
INSERT INTO sample_table VALUES (:'start_date'::timestamptz, 2, 17.66, 13.875, 'new row1');
INSERT INTO sample_table VALUES (:'start_date'::timestamptz, 3, 21.98, 33.123, 'new row2');
INSERT INTO sample_table VALUES (:'start_date'::timestamptz, 8, 21.98, 33.123, 'new row2');
INSERT INTO sample_table VALUES (:'start_date'::timestamptz, 4, 21.98, 33.123, 'new row2');
INSERT INTO sample_table VALUES (:'start_date'::timestamptz, 5, 0.988, 33.123, 'new row3');
INSERT INTO sample_table VALUES (:'start_date'::timestamptz, 6, 4.6554, 47, 'new row3');

\set start_date '2023-03-17 17:51:11.322998+05:30'

-- insert into new chunks
INSERT INTO sample_table VALUES (:'start_date'::timestamptz, 12, 121.98, 33.123, 'new row1');
INSERT INTO sample_table VALUES (:'start_date'::timestamptz, 12, 117.66, 13.875, 'new row1');
INSERT INTO sample_table VALUES (:'start_date'::timestamptz, 13, 121.98, 33.123, 'new row2');
INSERT INTO sample_table VALUES (:'start_date'::timestamptz, 9, 121.98, 33.123, 'new row2');
INSERT INTO sample_table VALUES (:'start_date'::timestamptz, 14, 121.98, 33.123, 'new row2');
INSERT INTO sample_table VALUES (:'start_date'::timestamptz, 15, 10.988, 33.123, 'new row3');
INSERT INTO sample_table VALUES (:'start_date'::timestamptz, 16, 14.6554, 47, 'new row3');

-- Non-int, date, timestamp cannot be specified as a min/max ranges for now
-- We could expand to FLOATs, NUMERICs later
\set ON_ERROR_STOP 0
-- Error if you try enabling without enabling the GUC first
SELECT * FROM enable_chunk_skipping('sample_table', 'name');
-- Enable the chunk skipping GUC
SET timescaledb.enable_chunk_skipping to ON;
SELECT * FROM enable_chunk_skipping('sample_table', 'name');
SELECT * FROM enable_chunk_skipping('sample_table', NULL);
SELECT * FROM enable_chunk_skipping(NULL, 'name');
SELECT * FROM enable_chunk_skipping('sample_table1', 'name');
CREATE TABLE plain_table(like sample_table);
SELECT * FROM enable_chunk_skipping('plain_table', 'sensor_id');
DROP TABLE plain_table;
\set ON_ERROR_STOP 1

-- Specify tracking of min/max ranges for a column
SELECT * FROM enable_chunk_skipping('sample_table', 'sensor_id');

-- The above should add an entry with MIN/MAX int64 entries for invalid chunk id
-- to indicate that ranges on this column should be calculated for chunks
SELECT * from _timescaledb_catalog.chunk_column_stats ORDER BY 1;

-- Skipping should work
SELECT * FROM enable_chunk_skipping('sample_table', 'sensor_id', true);

-- A query using a WHERE clause on "sensor_id" column will scan all the chunks
:PREFIX SELECT * FROM sample_table WHERE sensor_id > 9;

-- For the purposes of min/max range tracking, a compressed chunk is considered as a
-- completed chunk.

-- enable compression
ALTER TABLE sample_table SET (
	timescaledb.compress,
    timescaledb.compress_orderby = 'time',
    timescaledb.compress_segmentby = 'sensor_id'
);

--
-- compress one chunk
SELECT show_chunks('sample_table') AS "CH_NAME" order by 1 limit 1 \gset
SELECT compress_chunk(:'CH_NAME');

SELECT c.id AS "CHUNK_ID" from _timescaledb_catalog.chunk c JOIN pg_class cl ON cl.oid = c.relid WHERE cl.relname = '_hyper_1_1_chunk' \gset

-- There should be an entry with min/max range computed for this chunk for this
-- "sensor_id" column.
SELECT * from _timescaledb_catalog.chunk_column_stats where chunk_id = :'CHUNK_ID';

-- check chunk compression status
SELECT chunk_status
FROM compressed_chunk_info_view
WHERE hypertable_name = 'sample_table' AND chunk_name = :'CH_NAME';

:PREFIX SELECT * FROM sample_table WHERE sensor_id > 9;

-- do update, this will change the status of the chunk
UPDATE sample_table SET name = 'updated row' WHERE cpu = 21.98 AND temperature = 33.123;

-- check chunk compression status
SELECT chunk_status
FROM compressed_chunk_info_view
WHERE hypertable_name = 'sample_table' AND chunk_name = :'CH_NAME';

-- There should be an entry with "valid" set to false for this chunk
SELECT * from _timescaledb_catalog.chunk_column_stats WHERE chunk_id = :'CHUNK_ID';

-- A query using a WHERE clause on "sensor_id" column will go back to scanning all the chunks
-- along with an expensive DECOMPRESS on the first chunk
:PREFIX SELECT * FROM sample_table WHERE sensor_id > 9;

-- Remove the index to check the sequential min/max calculation code as well
DROP INDEX sense_idx;

-- recompress the partial chunk
SELECT compress_chunk(:'CH_NAME');

-- check chunk compression status
SELECT chunk_status
FROM compressed_chunk_info_view
WHERE hypertable_name = 'sample_table' AND chunk_name = :'CH_NAME';

-- The chunk entry should become "valid" again
SELECT min(sensor_id), max(sensor_id) FROM :CH_NAME;
SELECT * from _timescaledb_catalog.chunk_column_stats WHERE chunk_id = :'CHUNK_ID';

-- A query using a WHERE clause on "sensor_id" column will scan the proper chunk
-- due to chunk exclusion using min/max ranges calculated above
-- First chunk has [start,end) values of [1,9), here we confirm that its being
-- filtered out when we are not hitting that range.

-- Query ranges outside of chunk stats, should not include first chunk.
:PREFIX SELECT * FROM sample_table WHERE sensor_id < 1;
:PREFIX SELECT * FROM sample_table WHERE sensor_id <= 0;
:PREFIX SELECT * FROM sample_table WHERE sensor_id > 8;
:PREFIX SELECT * FROM sample_table WHERE sensor_id >= 9;
:PREFIX SELECT * FROM sample_table WHERE sensor_id = 10;

-- Query intersecting ranges, should include chunk.
:PREFIX SELECT * FROM sample_table WHERE sensor_id = 7;
:PREFIX SELECT * FROM sample_table WHERE sensor_id < 2;
:PREFIX SELECT * FROM sample_table WHERE sensor_id > 3;
:PREFIX SELECT * FROM sample_table WHERE sensor_id <= 1;
:PREFIX SELECT * FROM sample_table WHERE sensor_id >= 8;
:PREFIX SELECT * FROM sample_table WHERE sensor_id >= 8 AND sensor_id <= 10;
:PREFIX SELECT * FROM sample_table WHERE sensor_id <= 4 AND sensor_id > -5;
:PREFIX SELECT * FROM sample_table WHERE sensor_id > 6 AND sensor_id < 10;
:PREFIX SELECT * FROM sample_table WHERE sensor_id <= 5 AND sensor_id > -1;

-- Query chunk superset ranges, should include chunk.
:PREFIX SELECT * FROM sample_table WHERE sensor_id > -2;
:PREFIX SELECT * FROM sample_table WHERE sensor_id < 11;
:PREFIX SELECT * FROM sample_table WHERE sensor_id >= 1 AND sensor_id <= 8;
:PREFIX SELECT * FROM sample_table WHERE sensor_id > 0 AND sensor_id < 9;

-- Query chunk subset ranges, should include chunk.
:PREFIX SELECT * FROM sample_table WHERE sensor_id > 2 AND sensor_id < 7;
:PREFIX SELECT * FROM sample_table WHERE sensor_id >= 3 AND sensor_id <= 6;
:PREFIX SELECT * FROM sample_table WHERE sensor_id > 4 AND sensor_id <= 5;
:PREFIX SELECT * FROM sample_table WHERE sensor_id >= 6 AND sensor_id < 8;

-- Disabling the GUC will prevent plan time chunk skipping
RESET timescaledb.enable_chunk_skipping;
:PREFIX SELECT * FROM sample_table WHERE sensor_id < 1;
SET timescaledb.enable_chunk_skipping to ON;

-- Query ranges with OR clause will not work properly due to the way
-- hypertable expansion works as of now. Once we fix that, it should
-- fix the issue here too.
-- Should not include but it does.
:PREFIX SELECT * FROM sample_table WHERE sensor_id < 1 OR sensor_id > 8;

-- Executor startup time exclusion will also use these ranges appropriately
:PREFIX UPDATE sample_table set sensor_id = 10 WHERE sensor_id > length(substring(version(),1,9));
:PREFIX DELETE FROM sample_table  WHERE sensor_id > length(substring(version(),1,10));
:PREFIX SELECT * FROM sample_table  WHERE sensor_id > length(substring(version(),1,11));
-- Scan both chunks
:PREFIX SELECT * FROM sample_table  WHERE sensor_id > length(substring(version(),1,6));

-- Disabling the GUC will prevent execution time chunk skipping
RESET timescaledb.enable_chunk_skipping;
show timescaledb.enable_chunk_skipping;
-- Manually trigger a clearing of the hypertable cache so that
-- the entry for sample_table will be created new without a valid
-- range_space when chunk skipping is off.
--
-- This triggers a bug where the Hypertable entry is cached without
-- a range space entry even though chunk skipping is reenabled. The result is
-- that no chunk_column_stats entry is created for new chunks.
SELECT clear_hypertable_cache();
:PREFIX UPDATE sample_table set sensor_id = 10 WHERE sensor_id > length(substring(version(),1,9));
SET timescaledb.enable_chunk_skipping to ON;

-- IN/ANY uses bounding range [min, max] for chunk exclusion
:PREFIX SELECT * FROM sample_table WHERE sensor_id IN (9, 10, 11);
:PREFIX SELECT * FROM sample_table WHERE sensor_id = ANY(ARRAY[9, 10, 11]);

-- Newly added chunks should also have MIN/MAX entry
\set start_date '2024-01-28 01:09:51.583252+05:30'
INSERT INTO sample_table VALUES (:'start_date'::timestamptz, 1, 9, 78.999, 'new row4');
SELECT * from _timescaledb_catalog.chunk_column_stats ORDER BY 1;

-- Check that a RENAME COLUMN works ok
ALTER TABLE sample_table RENAME COLUMN sensor_id TO sense_id;

-- use the disable_chunk_skipping API to remove the min/max range entries
SELECT * from disable_chunk_skipping('sample_table', 'sense_id');
SELECT * from _timescaledb_catalog.chunk_column_stats ORDER BY 1;
SELECT * from disable_chunk_skipping('sample_table', 'sense_id', true);

ALTER TABLE sample_table RENAME COLUMN sense_id TO sensor_id;

\set ON_ERROR_STOP 0
SELECT * from disable_chunk_skipping('sample_table', 'sensor_id');
SELECT * from disable_chunk_skipping('sample_table', NULL);
SELECT * from disable_chunk_skipping(NULL, 'sensor_id');
SELECT * from disable_chunk_skipping('sample_table1', 'sensor_id');
-- should only work on columns that have been enabled for tracking
SELECT * from disable_chunk_skipping('sample_table', 'time');
SELECT * from disable_chunk_skipping('sample_table', 'cpu');
\set ON_ERROR_STOP 1

SELECT * FROM enable_chunk_skipping('sample_table', 'sensor_id');
-- Chunk was already compressed before we enabled stats. It will
-- point to min/max entries till the ranges get refreshed later.
SELECT decompress_chunk(:'CH_NAME');
SELECT * from _timescaledb_catalog.chunk_column_stats ORDER BY 1;
-- Compressing a chunk again should calculate proper ranges
SELECT compress_chunk(:'CH_NAME');
SELECT * from _timescaledb_catalog.chunk_column_stats ORDER BY 1;
SELECT decompress_chunk(:'CH_NAME');
-- Entry should be reset for this chunk now
SELECT * from _timescaledb_catalog.chunk_column_stats ORDER BY 1;

-- Check that truncate resets the entry in the catalog
SELECT compress_chunk(:'CH_NAME');
SELECT * from _timescaledb_catalog.chunk_column_stats ORDER BY 1;
TRUNCATE :CH_NAME;
SELECT * from _timescaledb_catalog.chunk_column_stats ORDER BY 1;

-- Check that drop chunk also removes entries from the catalog
SELECT drop_chunks('sample_table', older_than => '2022-02-28');
-- Entry should be removed for this chunk now
SELECT * from _timescaledb_catalog.chunk_column_stats ORDER BY 1;

-- disable compression to allow dropping of the column
ALTER TABLE sample_table SET (
	timescaledb.compress = FALSE
);
-- Check that a DROP COLUMN removes entries from catalogs as well
ALTER TABLE sample_table DROP COLUMN sensor_id;
SELECT * from _timescaledb_catalog.chunk_column_stats ORDER BY 1;

DROP TABLE sample_table;
SELECT * from _timescaledb_catalog.chunk_column_stats ORDER BY 1;

-- Check that empty hypertables can have enable_chunk_skipping and
-- that new chunks get entries in the catalog as they get added
CREATE TABLE sample_table1 (
       time TIMESTAMP WITH TIME ZONE NOT NULL,
       sensor_id INTEGER NOT NULL,
       cpu double precision null,
       temperature double precision null,
       name varchar(100) default 'this is a default string value'
);
CREATE INDEX sense_idx ON sample_table1 (sensor_id);

SELECT * FROM create_hypertable('sample_table1', 'time',
       chunk_time_interval => INTERVAL '2 months');
SELECT * FROM enable_chunk_skipping('sample_table1', 'sensor_id');
SELECT * from _timescaledb_catalog.chunk_column_stats ORDER BY 1;

\set start_date '2023-03-17 17:51:11.322998+05:30'
-- insert into new chunks
INSERT INTO sample_table1 VALUES (:'start_date'::timestamptz, 12, 21, 33.123, 'new row1');
SELECT * from _timescaledb_catalog.chunk_column_stats ORDER BY 1;

-- Check that ALTER TYPE for a column on which stats are enabled only works
-- in a few sub types
ALTER TABLE sample_table1 ALTER COLUMN sensor_id TYPE BIGINT;
\set ON_ERROR_STOP 0
ALTER TABLE sample_table1 ALTER COLUMN sensor_id TYPE TIMESTAMPTZ;
ALTER TABLE sample_table1 ALTER COLUMN sensor_id TYPE TEXT;
\set ON_ERROR_STOP 1

SELECT * FROM disable_chunk_skipping('sample_table1', 'sensor_id');
ALTER TABLE sample_table1 ALTER COLUMN sensor_id TYPE TEXT;

-- Check that column mapping between hypertable and chunk doesn't break when
-- hypertable has dropped columns
-- See: https://github.com/timescale/timescaledb/issues/7932
CREATE TABLE sample_table (
    time TIMESTAMPTZ NOT NULL,
    sensor_id INTEGER,
    cpu NUMERIC,
    temperature BIGINT);
CREATE INDEX ON sample_table (temperature);
SELECT create_hypertable('sample_table', 'time', chunk_time_interval=>'7 days'::interval);
ALTER TABLE sample_table DROP COLUMN sensor_id;
INSERT INTO sample_table VALUES
    (now(), 1, 366),
    (now(), 2, 501);
ALTER TABLE sample_table SET (timescaledb.compress, timescaledb.compress_orderby='time', timescaledb.compress_segmentby='temperature');
set timescaledb.enable_chunk_skipping = on;
SELECT enable_chunk_skipping('sample_table', 'temperature');
SELECT show_chunks('sample_table') AS "CH_NAME" order by 1 limit 1 \gset
SELECT compress_chunk(:'CH_NAME');
SELECT * FROM _timescaledb_catalog.chunk_column_stats ORDER BY 1;

-- Check min/max ranges for partial chunks with segmentby columns get recalculated correctly by seementwise recompression
CREATE TABLE chunk_skipping(time timestamptz,device text, updated_at timestamptz)
WITH (tsdb.hypertable, tsdb.partition_column='time',tsdb.segmentby='device');

SELECT enable_chunk_skipping('chunk_skipping', 'updated_at');

INSERT INTO chunk_skipping SELECT '2025-01-01', 'd1', '2025-01-01';
SELECT compress_chunk(show_chunks('chunk_skipping'));

SELECT * from chunk_skipping where updated_at < '2026-01-01';

INSERT INTO chunk_skipping SELECT '2025-01-01', 'd2', '2026-01-01';
SELECT compress_chunk(show_chunks('chunk_skipping'));

SELECT * from chunk_skipping where updated_at < '2026-01-01';

-- Check chunk skipping with dropped columns
CREATE TABLE attno (id int, dropped_col text, start timestamptz) WITH (tsdb.hypertable, tsdb.segmentby='id');

SET timescaledb.enable_chunk_skipping = true;
SELECT * FROM enable_chunk_skipping('attno', 'start');

ALTER TABLE attno DROP COLUMN dropped_col;

INSERT INTO attno SELECT i % 5, '2026-01-01'::timestamptz + format('%s minutes', i)::interval FROM generate_series(1, 10) i;

SELECT count(compress_chunk(ch)) FROM show_chunks('attno') ch;

SELECT * FROM attno WHERE id = 1 AND start > '2025-02-02T11:53:28Z'::date ORDER BY start;


-- Test for wrong allocation size of chunk stats storage
CREATE TABLE sensor_readings(measured_at timestamptz NOT NULL, temperature int, humidity int);
SELECT create_hypertable('sensor_readings', 'measured_at');
SELECT enable_chunk_skipping('sensor_readings', 'temperature');
RESET timescaledb.enable_chunk_skipping;

-- Test chunk skipping with PG_INT64_MAX value
SET timescaledb.enable_chunk_skipping = on;

CREATE TABLE chunk_skip_bigint_max(
    ts     timestamptz NOT NULL,
    ranged bigint
);
SELECT * FROM create_hypertable('chunk_skip_bigint_max', 'ts',
                         chunk_time_interval => interval '1 day');
SELECT * FROM enable_chunk_skipping('chunk_skip_bigint_max', 'ranged');
ALTER TABLE chunk_skip_bigint_max SET (timescaledb.compress);

INSERT INTO chunk_skip_bigint_max VALUES ('2025-01-01', 9223372036854775806); -- PG_INT64_MAX - 1
INSERT INTO chunk_skip_bigint_max VALUES ('2025-01-02', 9223372036854775807); -- PG_INT64_MAX

SELECT compress_chunk(c) FROM show_chunks('chunk_skip_bigint_max') c;

SELECT count(*) FROM chunk_skip_bigint_max WHERE ranged = 9223372036854775807;
SELECT count(*) FROM chunk_skip_bigint_max WHERE ranged >= 9223372036854775807;
SELECT count(*) FROM chunk_skip_bigint_max WHERE ranged > 9223372036854775806;
SELECT count(*) FROM chunk_skip_bigint_max WHERE ranged = 9223372036854775806;
SELECT count(*) FROM chunk_skip_bigint_max WHERE ranged >= 9223372036854775806;
SELECT count(*) FROM chunk_skip_bigint_max WHERE ranged > 9223372036854775805;


-- Test chunk skipping with the largest value of a 4 byte and 2 byte range column
CREATE TABLE chunk_skip_int_max(
    ts     timestamptz NOT NULL,
    ranged int,
    small  smallint
);
SELECT * FROM create_hypertable('chunk_skip_int_max', 'ts',
                         chunk_time_interval => interval '1 day');
SELECT * FROM enable_chunk_skipping('chunk_skip_int_max', 'ranged');
SELECT * FROM enable_chunk_skipping('chunk_skip_int_max', 'small');
ALTER TABLE chunk_skip_int_max SET (timescaledb.compress);

INSERT INTO chunk_skip_int_max VALUES
    ('2025-01-01', 2147483647, 32767), -- PG_INT32_MAX, PG_INT16_MAX
    ('2025-01-01 01:00', 100, 100),
    ('2025-01-02', 2147483646, 32766);

SELECT count(compress_chunk(c)) FROM show_chunks('chunk_skip_int_max') c;

SELECT chunk_id IS NOT NULL AS have_chunk, column_name, range_start, range_end
FROM _timescaledb_catalog.chunk_column_stats
WHERE hypertable_id = (SELECT id FROM _timescaledb_catalog.hypertable WHERE table_name = 'chunk_skip_int_max')
ORDER BY chunk_id, column_name;

-- Test exclusion at executor startup with a now() filter
SELECT count(*) FROM chunk_skip_int_max WHERE ts > now() - interval '100 years' AND ranged >= 0;
SELECT count(*) FROM chunk_skip_int_max WHERE ts > now() - interval '100 years' AND small >= 0;
SELECT count(*) FROM chunk_skip_int_max WHERE ts > now() - interval '100 years' AND ranged >= 2147483647;

-- Test chunk skipping on a date column
CREATE TABLE chunk_skip_date(
    ts timestamptz NOT NULL,
    d  date
);
SELECT * FROM create_hypertable('chunk_skip_date', 'ts',
                         chunk_time_interval => interval '1 day');
SELECT * FROM enable_chunk_skipping('chunk_skip_date', 'd');
ALTER TABLE chunk_skip_date SET (timescaledb.compress);

INSERT INTO chunk_skip_date VALUES
    ('2025-01-01', '2025-06-15'),
    ('2025-01-01 01:00', '2025-06-15'),
    ('2025-01-02', '2025-06-20');

SELECT count(compress_chunk(c)) FROM show_chunks('chunk_skip_date') c;

SELECT count(*) FROM chunk_skip_date WHERE ts > now() - interval '100 years' AND d = '2025-06-15';
SELECT count(*) FROM chunk_skip_date WHERE ts > now() - interval '100 years' AND d >= '2025-06-15';

-- Test chunk skipping ignores ranges invalidated by DML on a compressed chunk
CREATE TABLE chunk_skip_invalid(
    ts timestamptz NOT NULL,
    ranged int
);
SELECT * FROM create_hypertable('chunk_skip_invalid', 'ts',
                         chunk_time_interval => interval '1 day');
SELECT * FROM enable_chunk_skipping('chunk_skip_invalid', 'ranged');
ALTER TABLE chunk_skip_invalid SET (timescaledb.compress);

INSERT INTO chunk_skip_invalid VALUES
    ('2025-01-01', 10),
    ('2025-01-01 01:00', 20);

SELECT count(compress_chunk(c)) FROM show_chunks('chunk_skip_invalid') c;

INSERT INTO chunk_skip_invalid VALUES ('2025-01-01 02:00', 1000);

SELECT valid, range_start, range_end
FROM _timescaledb_catalog.chunk_column_stats
WHERE hypertable_id = (SELECT id FROM _timescaledb_catalog.hypertable WHERE table_name = 'chunk_skip_invalid')
AND chunk_id IS NOT NULL;

SELECT count(*) FROM chunk_skip_invalid WHERE ts > now() - interval '100 years' AND ranged = 1000;

-- Test that chunks made from an existing table are not excluded by chunk
-- skipping. They must get a stats entry, covering everything until compression
-- calculates the real range, because the table already holds rows and can
-- receive more.
CREATE TABLE chunk_skip_existing(
    ts timestamptz NOT NULL,
    ranged int NOT NULL
);
SELECT * FROM create_hypertable('chunk_skip_existing', 'ts',
                         chunk_time_interval => interval '7 days');
SELECT * FROM enable_chunk_skipping('chunk_skip_existing', 'ranged');
ALTER TABLE chunk_skip_existing SET (timescaledb.compress);

INSERT INTO chunk_skip_existing VALUES ('2025-01-01 00:00+00', 1);

CREATE TABLE chunk_skip_created (LIKE chunk_skip_existing INCLUDING ALL);
INSERT INTO chunk_skip_created VALUES
    ('2025-02-01 00:00+00', 10),
    ('2025-02-02 00:00+00', 20);
SELECT created FROM _timescaledb_functions.create_chunk('chunk_skip_existing',
    '{"ts": ["2025-02-01 00:00+00", "2025-02-08 00:00+00"]}', NULL, NULL, 'chunk_skip_created');

CREATE TABLE chunk_skip_attached (LIKE chunk_skip_existing INCLUDING ALL);
INSERT INTO chunk_skip_attached VALUES ('2025-03-01 00:00+00', 30);
CALL attach_chunk('chunk_skip_existing', 'chunk_skip_attached',
    '{"ts": ["2025-03-01 00:00+00", "2025-03-08 00:00+00"]}');

SELECT range_start, range_end, valid
FROM _timescaledb_catalog.chunk_column_stats
WHERE hypertable_id = (SELECT id FROM _timescaledb_catalog.hypertable WHERE table_name = 'chunk_skip_existing')
AND chunk_id IS NOT NULL
ORDER BY chunk_id;

SELECT ranged FROM chunk_skip_existing WHERE ranged >= 10 ORDER BY ranged;

-- Rows added after the chunk was created are found too
INSERT INTO chunk_skip_existing VALUES ('2025-02-03 00:00+00', 1000);
SELECT ranged FROM chunk_skip_existing WHERE ranged >= 1000;

-- Compression replaces the entries with the calculated ranges
SELECT count(compress_chunk(c)) FROM show_chunks('chunk_skip_existing') c;

SELECT range_start, range_end, valid
FROM _timescaledb_catalog.chunk_column_stats
WHERE hypertable_id = (SELECT id FROM _timescaledb_catalog.hypertable WHERE table_name = 'chunk_skip_existing')
AND chunk_id IS NOT NULL
ORDER BY chunk_id;

SELECT ranged FROM chunk_skip_existing WHERE ranged >= 10 ORDER BY ranged;

RESET timescaledb.enable_chunk_skipping;

-- Test renaming a column keeps one chunk skipping entry per column
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
SET timescaledb.enable_chunk_skipping = on;
CREATE TABLE chunk_skip_rename(ts int NOT NULL, val int);
SELECT table_name FROM create_hypertable('chunk_skip_rename', 'ts', chunk_time_interval => 10);
SELECT * FROM enable_chunk_skipping('chunk_skip_rename', 'ts');
SELECT * FROM enable_chunk_skipping('chunk_skip_rename', 'val');
ALTER TABLE chunk_skip_rename RENAME COLUMN ts TO ts2;
ALTER TABLE chunk_skip_rename RENAME COLUMN val TO val2;
\set ON_ERROR_STOP 0
SELECT * FROM enable_chunk_skipping('chunk_skip_rename', 'ts2');
\set ON_ERROR_STOP 1
SELECT column_name FROM _timescaledb_catalog.chunk_column_stats ccs
JOIN _timescaledb_catalog.hypertable h ON h.id = ccs.hypertable_id
WHERE h.table_name = 'chunk_skip_rename' AND ccs.chunk_id IS NULL ORDER BY column_name;

-- Test loading a hypertable with more chunk skipping entries than columns
\c :TEST_DBNAME :ROLE_SUPERUSER
INSERT INTO _timescaledb_catalog.chunk_column_stats(hypertable_id, chunk_id, column_name, range_start, range_end, valid)
SELECT h.id, NULL, 'val2', -9223372036854775808, 9223372036854775807, true
FROM _timescaledb_catalog.hypertable h, generate_series(1, 5)
WHERE h.table_name = 'chunk_skip_rename';
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
SET timescaledb.enable_chunk_skipping = on;
\set ON_ERROR_STOP 0
SELECT * FROM chunk_skip_rename;
\set ON_ERROR_STOP 1
RESET timescaledb.enable_chunk_skipping;
DROP TABLE chunk_skip_rename;
