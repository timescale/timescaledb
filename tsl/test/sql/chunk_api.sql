-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

\c :TEST_DBNAME :ROLE_SUPERUSER
GRANT CREATE ON DATABASE :"TEST_DBNAME" TO :ROLE_DEFAULT_PERM_USER;
SET ROLE :ROLE_DEFAULT_PERM_USER;

CREATE SCHEMA "ChunkSchema";
-- Use range types as well for columns
CREATE TABLE chunkapi(time timestamptz not null, device int, temp float, rng int8range);

SELECT * FROM create_hypertable('chunkapi', 'time', 'device', 2);

INSERT INTO chunkapi VALUES ('2018-01-01 05:00:00-8', 1, 23.4, int8range(4, 10));

SELECT (_timescaledb_functions.show_chunk(show_chunks)).*
FROM show_chunks('chunkapi')
ORDER BY chunk_id;

-- Creating a chunk with the constraints of an existing chunk should
-- return the existing chunk
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi',' {"time": [1514419200000000, 1515024000000000], "device": [-9223372036854775808, 1073741823]}');

\set VERBOSITY default
\set ON_ERROR_STOP 0
-- Modified time constraint should fail with collision
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi',' {"time": [1514419600000000, 1515024000000000], "device": [-9223372036854775808, 1073741823]}');
-- Missing dimension
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi',' {"time": [1514419600000000, 1515024000000000]}');
-- Extra dimension
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi',' {"time": [1514419600000000, 1515024000000000],  "device": [-9223372036854775808, 1073741823], "time2": [1514419600000000, 1515024000000000]}');
-- Bad dimension name
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi',' {"time": [1514419600000000, 1515024000000000],  "dev": [-9223372036854775808, 1073741823]}');
-- Same dimension twice
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi',' {"time": [1514419600000000, 1515024000000000], "time": [1514419600000000, 1515024000000000]}');
-- Bad bounds value
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi',' {"time": ["-1514419200000000", 1515024000000000], "device": [-9223372036854775808, 1073741823]}');
-- Bad bounds value
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi',' {"time": ["badtimestamp", 1515024000000000], "device": [-9223372036854775808, 1073741823]}');
-- Bad slices format
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi',' {"time": [1515024000000000], "device": [-9223372036854775808, 1073741823]}');
-- Bad slices json
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi',' {"time: [1515024000000000] "device": [-9223372036854775808, 1073741823]}');
-- Bad bound type
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi',' {"time": [true, 1515024000000000], "device": [-9223372036854775808, 1073741823]}');
\set ON_ERROR_STOP 1

-- Test that granting insert on tables allow create_chunk to be
-- called. This will also create a chunk that does not collide and has
-- a custom schema and name.
SET ROLE :ROLE_SUPERUSER;
GRANT INSERT ON chunkapi TO :ROLE_DEFAULT_PERM_USER_2;
SET ROLE :ROLE_DEFAULT_PERM_USER_2;
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi',' {"time": [1515024000000000, 1519024000000000], "device": [-9223372036854775808, 1073741823]}', 'ChunkSchema', 'My_chunk_Table_name');

SET ROLE :ROLE_SUPERUSER;
DROP TABLE chunkapi;

-- Test creating a chunk from an existing chunk table which was not
-- created via create_chunk_table and having a different name.
CREATE TABLE devices (id int PRIMARY KEY);
INSERT INTO devices VALUES (1);
CREATE TABLE chunkapi (time timestamptz NOT NULL PRIMARY KEY, device int REFERENCES devices(id), temp float  CHECK(temp > 0));
SELECT * FROM create_hypertable('chunkapi', 'time');
INSERT INTO chunkapi VALUES ('2018-01-01 05:00:00-8', 1, 23.4);
SELECT chunk_schema AS "CHUNK_SCHEMA", chunk_name AS "CHUNK_NAME"
FROM timescaledb_information.chunks c
ORDER BY chunk_name DESC
LIMIT 1 \gset

SELECT slices AS "SLICES"
FROM _timescaledb_functions.show_chunk(:'CHUNK_SCHEMA'||'.'||:'CHUNK_NAME') \gset

TRUNCATE chunkapi;

CREATE TABLE newchunk (time timestamptz NOT NULL, device int, temp float);
SELECT * FROM test.show_constraints('newchunk');

INSERT INTO newchunk VALUES ('2018-01-01 05:00:00-8', 1, 23.4);

\set ON_ERROR_STOP 0
-- Creating the chunk without required CHECK constraints on a table
-- should fail. Currently, PostgreSQL only enforces presence of CHECK
-- constraints, but not foreign key, unique, or primary key
-- constraints. We should probably add checks to enforce the latter
-- too or auto-create all constraints.
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi', :'SLICES', :'CHUNK_SCHEMA', :'CHUNK_NAME', 'newchunk');
\set ON_ERROR_STOP 1
-- Add the missing CHECK constraint. Note that the name must be the
-- same as on the parent table.
ALTER TABLE newchunk ADD CONSTRAINT chunkapi_temp_check CHECK (temp > 0);
CREATE TABLE newchunk2 as select * from newchunk;
ALTER TABLE newchunk2 ADD CONSTRAINT chunkapi_temp_check CHECK (temp > 0);
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi', :'SLICES', :'CHUNK_SCHEMA', :'CHUNK_NAME', 'newchunk');
-- adding an existing table to an exiting range must fail
\set ON_ERROR_STOP 0
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi', :'SLICES', :'CHUNK_SCHEMA', :'CHUNK_NAME', 'newchunk2');
\set ON_ERROR_STOP 1

-- Show the chunk and that names are what we'd expect
SELECT
	:'CHUNK_SCHEMA' AS expected_schema,
	:'CHUNK_NAME' AS expected_table_name,
	(_timescaledb_functions.show_chunk(ch)).*
FROM show_chunks('chunkapi') ch;

-- The chunk should inherit the hypertable
SELECT relname
FROM pg_catalog.pg_inherits, pg_class
WHERE inhrelid = (:'CHUNK_SCHEMA'||'.'||:'CHUNK_NAME')::regclass AND inhparent = oid;

-- Test that it is possible to query the data via the hypertable
SELECT * FROM chunkapi ORDER BY 1,2,3;

-- Show that the chunk has all the necessary constraints. These
-- include inheritable constraints and dimensional constraints, which
-- are specific to the chunk.  Currently, foreign key, unique, and
-- primary key constraints are not inherited or auto-created.
SELECT * FROM test.show_constraints(format('%I.%I', :'CHUNK_SCHEMA', :'CHUNK_NAME')::regclass);

TRUNCATE chunkapi;

-- Create a table with extra columns
CREATE TABLE extra_col_chunk (time timestamptz NOT NULL, device int, temp float, extra int, CONSTRAINT chunkapi_temp_check CHECK (temp > 0));

-- Adding a new chunk with extra column should fail
\set ON_ERROR_STOP 0
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi', '{"time": [1514419200000000, 1515024000000000]}', NULL, NULL, 'extra_col_chunk');
\set ON_ERROR_STOP 1

-- It should succeed after dropping the extra column
ALTER TABLE extra_col_chunk DROP COLUMN extra;
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi', '{"time": [1514419200000000, 1515024000000000]}', NULL, NULL, 'extra_col_chunk');

-- Test creating a chunk with columns in different order
CREATE TABLE reordered_chunk (device int, temp float, time timestamptz NOT NULL, CONSTRAINT chunkapi_temp_check CHECK (temp > 0));

SELECT * FROM _timescaledb_functions.create_chunk('chunkapi', '{"time": [1515024000000000, 1515628800000000]}', NULL, NULL, 'reordered_chunk');

-- Test creating a chunk with initially missing a column
CREATE TABLE missing_col_chunk (time timestamptz NOT NULL, device int);
INSERT INTO missing_col_chunk (time, device) VALUES ('2018-01-11 05:00:00-8', 1);
ALTER TABLE missing_col_chunk ADD COLUMN temp float CONSTRAINT chunkapi_temp_check CHECK (temp > 0);
INSERT INTO missing_col_chunk (time, device, temp) VALUES ('2018-01-12 05:00:00-8', 1, 19.5);

-- This should succeed since all required columns are now present
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi', '{"time": [1515628800000000, 1516233600000000]}', NULL, NULL, 'missing_col_chunk');

-- Test creating a chunk with mismatched column types
CREATE TABLE wrong_type_chunk (time timestamptz NOT NULL, device text, temp float CONSTRAINT chunkapi_temp_check CHECK (temp > 0));

-- This should fail due to type mismatch
\set ON_ERROR_STOP 0
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi', '{"time": [1516233600000000, 1516838400000000]}', NULL, NULL, 'wrong_type_chunk');
\set ON_ERROR_STOP 1

-- Test creating a chunk with binary coercible types
ALTER TABLE chunkapi ADD COLUMN name varchar(10);
CREATE TABLE coercible_type_chunk (time timestamptz NOT NULL, device int, temp float CONSTRAINT chunkapi_temp_check CHECK (temp > 0), name text);
INSERT INTO coercible_type_chunk (time, device, temp, name) VALUES ('2018-01-20 06:00:00-8', 1, 25.1, 'device1');

\set ON_ERROR_STOP 0
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi', '{"time": [1516233600000000, 1516838400000000]}', NULL, NULL, 'coercible_type_chunk');
\set ON_ERROR_STOP 1

ALTER TABLE chunkapi DROP COLUMN name;

-- Test data routing to the successfully created chunks. Each row should go to a different chunks
INSERT INTO chunkapi VALUES
    ('2018-01-01 05:00:00-8', 1, 23.4),
    ('2018-01-08 05:00:00-8', 1, 24.5),
    ('2018-01-15 05:00:00-8', 1, 25.6);

-- Verify data was routed correctly
SELECT
    'SELECT * FROM ' || chunk_schema || '.' || chunk_name
FROM timescaledb_information.chunks
WHERE hypertable_name = 'chunkapi'; \gexec

TRUNCATE chunkapi;

-- Test generated columns
-- This should fail since generated column is not allowed in chunks if parent does not have the column as generated.
CREATE TABLE generated_col_chunk (time timestamptz NOT NULL, device int, temp float GENERATED ALWAYS AS (device::float) STORED, CONSTRAINT chunkapi_temp_check CHECK (temp > 0));
\set ON_ERROR_STOP 0
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi', '{"time": [1516838400000000, 1517443200000000]}', NULL, NULL, 'generated_col_chunk');
\set ON_ERROR_STOP 1

-- When parent has a generated column while the chunk does not have the same column as generated, it should fail too.
CREATE TABLE non_generated_chunk (time timestamptz NOT NULL, device int, temp float, CONSTRAINT chunkapi_temp_check CHECK (temp > 0));
\set ON_ERROR_STOP 0
ALTER TABLE chunkapi DROP COLUMN temp;
ALTER TABLE chunkapi ADD COLUMN temp float GENERATED ALWAYS AS (device::float) STORED;
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi', '{"time": [1517443200000000, 1518048000000000]}', NULL, NULL, 'non_generated_chunk');
\set ON_ERROR_STOP 1

-- Generation expression cannot be different from the parent
\set ON_ERROR_STOP 0
ALTER TABLE generated_col_chunk DROP COLUMN temp;
ALTER TABLE generated_col_chunk ADD COLUMN temp float GENERATED ALWAYS AS ((device::float)+1) STORED;
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi', '{"time": [1518048000000000, 1518652800000000]}', NULL, NULL, 'generated_col_chunk');
\set ON_ERROR_STOP 1

-- This should succeed since the generated column is now the same as in the parent
ALTER TABLE generated_col_chunk DROP COLUMN temp;
ALTER TABLE generated_col_chunk ADD COLUMN temp float GENERATED ALWAYS AS ((device::float)) STORED;
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi', '{"time": [1518652800000000, 1519257600000000]}', NULL, NULL, 'generated_col_chunk');

INSERT INTO chunkapi VALUES ('2018-02-20 05:00:00-8', 1);
SELECT
    'SELECT * FROM ' || chunk_schema || '.' || chunk_name
FROM timescaledb_information.chunks
WHERE hypertable_name = 'chunkapi'; \gexec

DROP TABLE chunkapi;

-- Test the fix for Bug #8577
-- Mismatch in attnum between chunk and hypertable should not fail
CREATE TABLE chunkapi(col_to_drop int, time timestamptz not null, device int);
SELECT create_hypertable('chunkapi', 'time', 'device', 2);
ALTER TABLE chunkapi DROP COLUMN col_to_drop;

CREATE TABLE new_chunk(time timestamptz not null, device int);
INSERT INTO new_chunk VALUES ('2018-01-01 05:00:00-8', 1);
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi', '{"time": [1514419200000000, 1515024000000000], "device": [-9223372036854775808, 1073741823]}', NULL, NULL, 'new_chunk');

CREATE TABLE reordered_chunk(device int, time timestamptz not null);
INSERT INTO reordered_chunk VALUES (1, '2018-01-08 05:00:00-8');
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi', '{"time": [1515024000000000, 1515628800000000], "device": [-9223372036854775808, 1073741823]}', NULL, NULL, 'reordered_chunk');

CREATE TABLE new_col_chunk(time timestamptz not null, temp float, device int);
INSERT INTO new_col_chunk VALUES ('2018-01-15 05:00:00-8', 23.4, 1);
ALTER TABLE chunkapi ADD COLUMN temp float;
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi', '{"time": [1515628800000000, 1516233600000000], "device": [-9223372036854775808, 1073741823]}', NULL, NULL, 'new_col_chunk');

SELECT show_chunks('chunkapi') AS chunk LIMIT 1 \gset
BEGIN;
SELECT txid_current_if_assigned() IS NULL;
SELECT COUNT(*) FROM :chunk;
SELECT txid_current_if_assigned() IS NULL;
COMMIT;

-- Test that newly created chunks are automatically added to publications
SET ROLE :ROLE_SUPERUSER;
SET timescaledb.enable_chunk_auto_publication = true;
-- This suite runs at wal_level = replica, so hide the warning about that
SET client_min_messages TO error;
CREATE PUBLICATION test_chunk_pub FOR TABLE chunkapi;
RESET client_min_messages;

-- Verify existing chunks are in the publication
SELECT COUNT(*) as initial_chunk_count
FROM pg_publication_tables
WHERE pubname = 'test_chunk_pub'
  AND tablename LIKE '%chunk%';

-- Create a new chunk via create_chunk API
CREATE TABLE pub_test_chunk(time timestamptz not null, device int, temp float);
INSERT INTO pub_test_chunk VALUES ('2018-01-22 05:00:00-8', 1, 26.7);
SELECT table_name as new_chunk_name FROM _timescaledb_functions.create_chunk('chunkapi', '{"time": [1516233600000000, 1516838400000000], "device": [-9223372036854775808, 1073741823]}', NULL, NULL, 'pub_test_chunk') \gset

-- Verify the new chunk was automatically added to the publication
SELECT COUNT(*) as final_chunk_count
FROM pg_publication_tables
WHERE pubname = 'test_chunk_pub'
  AND tablename LIKE '%chunk%';

-- Show the new chunk in the publication (it should have the internal chunk name)
SELECT schemaname, tablename
FROM pg_publication_tables
WHERE pubname = 'test_chunk_pub'
  AND tablename = :'new_chunk_name';

-- Cleanup
DROP PUBLICATION test_chunk_pub CASCADE;

-- Test that create_chunk won't display revealing error messages
-- about the table which the user cannot read
SET ROLE :ROLE_SUPERUSER;

DROP TABLE chunkapi cascade;
DROP TABLE devices cascade;

CREATE TABLE devices (id int PRIMARY KEY);
INSERT INTO devices VALUES (1);
CREATE TABLE chunkapi (time timestamptz NOT NULL PRIMARY KEY, device int REFERENCES devices(id), temp float  CHECK(temp > 0));
SELECT FROM create_hypertable('chunkapi', 'time');
INSERT INTO chunkapi VALUES ('2018-01-01 05:00:00-8', 1, 23.4);

CREATE USER unprivileged;
-- User "unprivileged" can create chunks on "chunkapi"
GRANT INSERT ON TABLE chunkapi TO unprivileged;

-- Chunk table with a column not in chunkapi, "unprivileged" cannot read it
CREATE TABLE extracol_chunk (time timestamptz NOT NULL, device int, temp float, extra int, CONSTRAINT chunkapi_temp_check CHECK (temp > 0));

-- Chunk table with dimension values out of range of chunkapi, "unprivileged" cannot read it
CREATE TABLE outofrange_chunk (time timestamptz NOT NULL, device int, temp float, CONSTRAINT chunkapi_temp_check CHECK (temp > 0));
INSERT INTO outofrange_chunk VALUES ('2018-01-01 05:00:00-8', 1, 23.4), ('2018-11-11 05:00:00-8', 1, 23.4);

TRUNCATE chunkapi;

\c :TEST_DBNAME unprivileged
\set ON_ERROR_STOP 0
-- Should not display information about "extracol_chunk"
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi', '{"time": [1514419200000000, 1515024000000000]}', NULL, NULL, 'extracol_chunk');
-- Should not display information about "outofrange_chunk"
SELECT * FROM _timescaledb_functions.create_chunk('chunkapi', '{"time": [1514419200000000, 1515024000000000]}', NULL, NULL, 'outofrange_chunk');
\set ON_ERROR_STOP 1

\c :TEST_DBNAME :ROLE_SUPERUSER;
REVOKE INSERT ON TABLE chunkapi FROM unprivileged;
DROP USER unprivileged;
DROP TABLE extracol_chunk cascade;
DROP TABLE outofrange_chunk cascade;
DROP TABLE chunkapi cascade;
DROP TABLE devices cascade;

-- Test that a user cannot create a table in a schema where the user has no create privilege
-- by using create_chunk(..., chunk_table).
CREATE USER unprivileged;

CREATE SCHEMA unprivileged_schema;
GRANT USAGE ON SCHEMA unprivileged_schema TO unprivileged;   -- USAGE only, NO create

CREATE SCHEMA privileged_schema;

GRANT ALL ON SCHEMA privileged_schema TO unprivileged;
ALTER DEFAULT PRIVILEGES IN SCHEMA privileged_schema GRANT ALL ON TABLES TO unprivileged;

\c :TEST_DBNAME unprivileged
CREATE TABLE privileged_schema.ht(ts timestamptz NOT NULL, v int);
SELECT table_name FROM create_hypertable('privileged_schema.ht','ts');
CREATE TABLE privileged_schema.chunkt(ts timestamptz NOT NULL, v int);
INSERT INTO privileged_schema.chunkt VALUES ('2018-01-01', 7);

\set ON_ERROR_STOP 0
-- Should not create a table in a schema with no privileges
CREATE TABLE unprivileged_schema.control_check(x int);

-- Should not create a table in a schema with no privileges via "create_chunk"
SELECT schema_name, table_name, created
FROM _timescaledb_functions.create_chunk(
       'privileged_schema.ht',
       '{"ts": [1514419200000000, 1515024000000000]}'::jsonb,
       'unprivileged_schema','control_check','privileged_schema.chunkt');
\set ON_ERROR_STOP 1

-- If schema is omitted it will default to _timescaledb_internal, OK to create chunk in this schema
SELECT schema_name, created
FROM _timescaledb_functions.create_chunk(
       'privileged_schema.ht',
       '{"ts": [1514419200000000, 1515024000000000]}'::jsonb,
       NULL, NULL,'privileged_schema.chunkt');

drop table privileged_schema.ht cascade;

\c :TEST_DBNAME :ROLE_SUPERUSER;

REVOKE USAGE ON SCHEMA unprivileged_schema FROM unprivileged;
ALTER DEFAULT PRIVILEGES IN SCHEMA privileged_schema REVOKE ALL ON TABLES FROM unprivileged;
REVOKE ALL ON SCHEMA privileged_schema FROM unprivileged;
DROP USER unprivileged;

DROP SCHEMA unprivileged_schema CASCADE;
DROP SCHEMA privileged_schema CASCADE;

-- Should bail out when creating a chunk from non-table object or attaching non-table object as a chunk
CREATE TABLE ht(ts timestamptz NOT NULL, v int);
SELECT table_name FROM create_hypertable('ht', 'ts');

CREATE VIEW v_chunk AS SELECT '2018-01-01'::timestamptz AS ts, 7 AS v;

\set ON_ERROR_STOP 0
SELECT schema_name, table_name, created
FROM _timescaledb_functions.create_chunk(
    'ht',
    '{"ts": [1514419200000000, 1515024000000000]}'::jsonb,
    'public', NULL, 'v_chunk');

CALL attach_chunk('ht','v_chunk','{"time":[0,1000000]}');
\set ON_ERROR_STOP 1

drop table ht cascade;
drop view v_chunk cascade;

-- Report (instead of crash) when chunk source table has NULLs in dimension column
CREATE TABLE ht(ts timestamptz NOT NULL, v int);
SELECT table_name FROM create_hypertable('ht', 'ts');

CREATE TABLE chunk_t(ts timestamptz, v int);
INSERT INTO chunk_t VALUES (NULL, 42);

-- Should report on NOT NULL dimension column violation when attaching, or creating chunk with, a chunk table
\set ON_ERROR_STOP 0
SELECT schema_name, table_name, created
FROM _timescaledb_functions.create_chunk(
    'ht',
    '{"ts": [1514419200000000, 1515024000000000]}'::jsonb,
    'public', NULL, 'chunk_t');

CALL attach_chunk('ht','chunk_t','{"ts": [1514419200000000, 1515024000000000]}'::jsonb);
\set ON_ERROR_STOP 1

-- Chunk source table not having hypertable columns should not crash
drop table chunk_t cascade;

CREATE TABLE chunk_t(v int);
INSERT INTO chunk_t VALUES (42);

\set ON_ERROR_STOP 0
SELECT schema_name, table_name, created
FROM _timescaledb_functions.create_chunk(
    'ht',
    '{"ts": [1514419200000000, 1515024000000000]}'::jsonb,
    'public', NULL, 'chunk_t');

CALL attach_chunk('ht','chunk_t','{"ts": [1514419200000000, 1515024000000000]}'::jsonb);
\set ON_ERROR_STOP 1

drop table ht cascade;
drop table chunk_t cascade;

-- Check for type mismatch between chunk source table and hypertable columns
CREATE TABLE ht(id uuid NOT NULL, v int);
SELECT table_name FROM create_hypertable('ht', 'id');

CREATE TABLE chunk_t(id bigint NOT NULL, v int);
INSERT INTO chunk_t VALUES (42, 1);

-- Should not crash
\set ON_ERROR_STOP 0
SELECT schema_name, table_name, created
FROM _timescaledb_functions.create_chunk(
    'ht',
    '{"id": [0, 1000000]}'::jsonb,
    'public', NULL, 'chunk_t');

CALL attach_chunk('ht','chunk_t', '{"id": [0, 1000000]}'::jsonb);
\set ON_ERROR_STOP 1

-- Check that non-existing Oid for a chunk source table gives correct error message
\set ON_ERROR_STOP 0
SELECT * FROM _timescaledb_functions.create_chunk(
    'ht',
    '{"id": [0, 1000000]}'::jsonb,
    NULL, NULL, 2000000000::regclass);

\set ON_ERROR_STOP 1

drop table ht cascade;
drop table chunk_t cascade;

-- Should validate that start range <= end range
CREATE TABLE ht(time bigint NOT NULL, v int);
SELECT table_name FROM create_hypertable('ht','time', chunk_time_interval=>1000000);
CREATE TABLE chunk_t(time bigint NOT NULL, v int);

\set ON_ERROR_STOP 0
SELECT schema_name, table_name, created
FROM _timescaledb_functions.create_chunk('ht','{"time":[2500,1500]}');

CALL attach_chunk('ht','chunk_t', '{"time":[2500,1500]}');
\set ON_ERROR_STOP 1

drop table ht cascade;
drop table chunk_t cascade;

-- Attach a chunk table whose columns are in a different order than the hypertable
CREATE TABLE ht_reorder(time timestamptz NOT NULL, device text NOT NULL, value bigint, UNIQUE (device, time));
SELECT table_name FROM create_hypertable('ht_reorder', 'time');
CREATE INDEX ht_reorder_expr_idx ON ht_reorder (lower(device)) WHERE value > 0;
CREATE TABLE chunk_reorder(time timestamptz NOT NULL, value bigint, device text NOT NULL);
INSERT INTO chunk_reorder VALUES ('2025-01-01 00:00+00', 1, 'a'), ('2025-01-01 00:01+00', 2, 'b');
CALL attach_chunk('ht_reorder', 'chunk_reorder', '{"time": ["2025-01-01 00:00+00", "2025-01-02 00:00+00"]}');
CREATE INDEX ht_reorder_value_idx ON ht_reorder (value);
CREATE INDEX ht_reorder_device_idx ON ht_reorder (device) WITH (timescaledb.transaction_per_chunk);
SELECT indexrelid::regclass, pg_get_indexdef(indexrelid) FROM pg_index WHERE indrelid = 'chunk_reorder'::regclass ORDER BY 1;
\set ON_ERROR_STOP 0
INSERT INTO ht_reorder VALUES ('2025-01-01 00:00+00', 'a', 3);
\set ON_ERROR_STOP 1
SET enable_seqscan TO off;
SELECT device, value FROM ht_reorder WHERE device = 'b';
SELECT device, value FROM ht_reorder WHERE lower(device) = 'a' AND value > 0;
RESET enable_seqscan;
DROP TABLE ht_reorder;

-- "attach_chunk" must not accept an INVALID index as the chunk's copy of a hypertable index.
CREATE TABLE inv_ht (ts timestamptz NOT NULL, a int NOT NULL, b int);
SELECT table_name FROM create_hypertable('inv_ht', 'ts', chunk_time_interval => interval '1 day', create_default_indexes => false);
CREATE UNIQUE INDEX inv_ht_uq ON inv_ht (ts, a);

CREATE TABLE inv_stage (ts timestamptz NOT NULL, a int NOT NULL, b int);
INSERT INTO inv_stage VALUES ('2026-01-02 00:00+00', 1, 1), ('2026-01-02 00:00+00', 1, 2);

-- The CONCURRENTLY build fails on the duplicate rows and leaves an INVALID index
\set ON_ERROR_STOP 0
CREATE UNIQUE INDEX CONCURRENTLY inv_stage_uq ON inv_stage (ts, a);
\set ON_ERROR_STOP 1

-- the index exists but is not valid
SELECT indexrelid::regclass AS index, indisvalid
FROM pg_index WHERE indrelid = 'inv_stage'::regclass ORDER BY 1;

-- Attaching must not silently adopt the INVALID index; it has to build a valid
-- unique index, which fails because of the duplicate rows.
\set ON_ERROR_STOP 0
CALL attach_chunk('inv_ht', 'inv_stage', '{"ts": ["2026-01-02 00:00+00", "2026-01-03 00:00+00"]}');
\set ON_ERROR_STOP 1

drop table inv_ht cascade;
drop table inv_stage cascade;
