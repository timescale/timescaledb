-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

CREATE TABLE metrics(time timestamptz not null, device text, value float);
SELECT create_hypertable('metrics','time');

ALTER TABLE metrics SET (tsdb.compress, tsdb.compress_segmentby='device', tsdb.compress_orderby='time');

-- test all variations without data
BEGIN;
ALTER TABLE metrics ADD CONSTRAINT metrics_pk PRIMARY KEY(time);
ROLLBACK;

BEGIN;
ALTER TABLE metrics ADD CONSTRAINT metrics_pk PRIMARY KEY(time, device);
ROLLBACK;

BEGIN;
ALTER TABLE metrics ADD CONSTRAINT metrics_pk UNIQUE(time);
ROLLBACK;

BEGIN;
ALTER TABLE metrics ADD CONSTRAINT metrics_pk UNIQUE(time, device);
ROLLBACK;

BEGIN;
CREATE UNIQUE INDEX metrics_pk ON metrics(time);
ROLLBACK;

BEGIN;
CREATE UNIQUE INDEX metrics_pk ON metrics(time,device);
ROLLBACK;

-- test all variations with data but no conflict
INSERT INTO metrics SELECT '2025-01-01', 'd1', 0.1;
SELECT count(compress_chunk(ch)) FROM show_chunks('metrics') ch;

\set ON_ERROR_STOP 0

BEGIN;
ALTER TABLE metrics ADD CONSTRAINT metrics_pk PRIMARY KEY(time);
INSERT INTO metrics SELECT '2025-01-02', 'd1', 0.1;
INSERT INTO metrics SELECT '2025-01-01', 'd1', 0.1;
ROLLBACK;

BEGIN;
ALTER TABLE metrics ADD CONSTRAINT metrics_pk PRIMARY KEY(time, device);
INSERT INTO metrics SELECT '2025-01-02', 'd1', 0.1;
INSERT INTO metrics SELECT '2025-01-01', 'd1', 0.1;
ROLLBACK;

BEGIN;
ALTER TABLE metrics ADD CONSTRAINT metrics_pk UNIQUE(time);
INSERT INTO metrics SELECT '2025-01-02', 'd1', 0.1;
INSERT INTO metrics SELECT '2025-01-01', 'd1', 0.1;
ROLLBACK;

BEGIN;
ALTER TABLE metrics ADD CONSTRAINT metrics_pk UNIQUE(time, device);
INSERT INTO metrics SELECT '2025-01-02', 'd1', 0.1;
INSERT INTO metrics SELECT '2025-01-01', 'd1', 0.1;
ROLLBACK;

BEGIN;
CREATE UNIQUE INDEX metrics_pk ON metrics(time);
INSERT INTO metrics SELECT '2025-01-02', 'd1', 0.1;
INSERT INTO metrics SELECT '2025-01-01', 'd1', 0.1;
ROLLBACK;

BEGIN;
CREATE UNIQUE INDEX metrics_pk ON metrics(time,device);
INSERT INTO metrics SELECT '2025-01-02', 'd1', 0.1;
INSERT INTO metrics SELECT '2025-01-01', 'd1', 0.1;
ROLLBACK;

\set ON_ERROR_STOP 0

-- test with conflict across uncompressed/compressed
INSERT INTO metrics SELECT '2025-01-01', 'd1', 0.1;

\set ON_ERROR_STOP 0

ALTER TABLE metrics ADD CONSTRAINT metrics_pk PRIMARY KEY(time);
ALTER TABLE metrics ADD CONSTRAINT metrics_pk PRIMARY KEY(time, device);
ALTER TABLE metrics ADD CONSTRAINT metrics_pk UNIQUE(time);
ALTER TABLE metrics ADD CONSTRAINT metrics_pk UNIQUE(time, device);
CREATE UNIQUE INDEX metrics_pk ON metrics(time);
CREATE UNIQUE INDEX metrics_pk ON metrics(time,device);

\set ON_ERROR_STOP 1

-- test with conflict in compressed
SELECT count(compress_chunk(ch)) FROM show_chunks('metrics') ch;

\set ON_ERROR_STOP 0
ALTER TABLE metrics ADD CONSTRAINT metrics_pk PRIMARY KEY(time);
ALTER TABLE metrics ADD CONSTRAINT metrics_pk PRIMARY KEY(time, device);
ALTER TABLE metrics ADD CONSTRAINT metrics_pk UNIQUE(time);
ALTER TABLE metrics ADD CONSTRAINT metrics_pk UNIQUE(time, device);
CREATE UNIQUE INDEX metrics_pk ON metrics(time);
CREATE UNIQUE INDEX metrics_pk ON metrics(time,device);
\set ON_ERROR_STOP 1

DROP TABLE metrics;

-- test NULL behaviour
CREATE TABLE dist_null(time timestamptz not null, device text, value float);
SELECT table_name FROM create_hypertable('dist_null','time',chunk_time_interval:='1 year'::interval);

ALTER TABLE dist_null SET (tsdb.compress, tsdb.compress_segmentby='device', tsdb.compress_orderby='time');

-- test behaviour without compression
BEGIN;
INSERT INTO dist_null SELECT '2025-01-01', NULL, 0.1;
INSERT INTO dist_null SELECT '2025-01-01', NULL, 0.1;
CREATE UNIQUE INDEX dist_null_idx ON dist_null(time,device) NULLS DISTINCT;
DROP INDEX dist_null_idx;
\set ON_ERROR_STOP 0
CREATE UNIQUE INDEX dist_null_idx ON dist_null(time,device) NULLS NOT DISTINCT;
\set ON_ERROR_STOP 1
ROLLBACK;

-- test behaviour with conflict in compressed
BEGIN;
INSERT INTO dist_null SELECT '2025-01-01', NULL, 0.1;
INSERT INTO dist_null SELECT '2025-01-01', NULL, 0.1;
SELECT count(compress_chunk(ch)) FROM show_chunks('dist_null') ch;
CREATE UNIQUE INDEX dist_null_idx ON dist_null(time,device) NULLS DISTINCT;
DROP INDEX dist_null_idx;
\set ON_ERROR_STOP 0
CREATE UNIQUE INDEX dist_null_idx ON dist_null(time,device) NULLS NOT DISTINCT;
\set ON_ERROR_STOP 1
ROLLBACK;

-- test behaviour with conflict between compressed/uncompressed
BEGIN;
INSERT INTO dist_null SELECT '2025-01-01', NULL, 0.1;
SELECT count(compress_chunk(ch)) FROM show_chunks('dist_null') ch;
INSERT INTO dist_null SELECT '2025-01-01', NULL, 0.1;
CREATE UNIQUE INDEX dist_null_idx ON dist_null(time,device) NULLS DISTINCT;
DROP INDEX dist_null_idx;
\set ON_ERROR_STOP 0
CREATE UNIQUE INDEX dist_null_idx ON dist_null(time,device) NULLS NOT DISTINCT;
\set ON_ERROR_STOP 1
ROLLBACK;

-- test NULLs present but conflict in non-NULL tuples
BEGIN;
INSERT INTO dist_null SELECT '2025-01-01', NULL, 0.1;
INSERT INTO dist_null SELECT '2025-01-02', NULL, 0.1;
INSERT INTO dist_null SELECT '2025-01-02', 'd', 0.1;
INSERT INTO dist_null SELECT '2025-01-02', 'd', 0.1;
\set ON_ERROR_STOP 0
CREATE UNIQUE INDEX dist_null_idx ON dist_null(time,device) NULLS DISTINCT;
\set ON_ERROR_STOP 1
ROLLBACK;

-- test NULLs present but conflict in non-NULL tuples
BEGIN;
INSERT INTO dist_null SELECT '2025-01-01', NULL, 0.1;
INSERT INTO dist_null SELECT '2025-01-02', NULL, 0.1;
INSERT INTO dist_null SELECT '2025-01-02', 'd', 0.1;
INSERT INTO dist_null SELECT '2025-01-02', 'd', 0.1;
\set ON_ERROR_STOP 0
CREATE UNIQUE INDEX dist_null_idx ON dist_null(time,device) NULLS NOT DISTINCT;
\set ON_ERROR_STOP 1
ROLLBACK;

-- test NULLs present but conflict in non-NULL tuples (full compressed)
BEGIN;
INSERT INTO dist_null SELECT '2025-01-01', NULL, 0.1;
INSERT INTO dist_null SELECT '2025-01-02', NULL, 0.1;
INSERT INTO dist_null SELECT '2025-01-02', 'd', 0.1;
INSERT INTO dist_null SELECT '2025-01-02', 'd', 0.1;
SELECT count(compress_chunk(ch)) FROM show_chunks('dist_null') ch;
\set ON_ERROR_STOP 0
CREATE UNIQUE INDEX dist_null_idx ON dist_null(time,device) NULLS DISTINCT;
\set ON_ERROR_STOP 1
ROLLBACK;

-- test NULLs present but conflict in non-NULL tuples (full compressed)
BEGIN;
INSERT INTO dist_null SELECT '2025-01-01', NULL, 0.1;
INSERT INTO dist_null SELECT '2025-01-02', NULL, 0.1;
INSERT INTO dist_null SELECT '2025-01-02', 'd', 0.1;
INSERT INTO dist_null SELECT '2025-01-02', 'd', 0.1;
SELECT count(compress_chunk(ch)) FROM show_chunks('dist_null') ch;
\set ON_ERROR_STOP 0
CREATE UNIQUE INDEX dist_null_idx ON dist_null(time,device) NULLS NOT DISTINCT;
\set ON_ERROR_STOP 1
ROLLBACK;

-- test NULLs present but conflict in non-NULL tuples (partially compressed)
BEGIN;
INSERT INTO dist_null SELECT '2025-01-01', NULL, 0.1;
INSERT INTO dist_null SELECT '2025-01-02', NULL, 0.1;
INSERT INTO dist_null SELECT '2025-01-02', 'd', 0.1;
SELECT count(compress_chunk(ch)) FROM show_chunks('dist_null') ch;
INSERT INTO dist_null SELECT '2025-01-02', 'd', 0.1;
\set ON_ERROR_STOP 0
CREATE UNIQUE INDEX dist_null_idx ON dist_null(time,device) NULLS DISTINCT;
\set ON_ERROR_STOP 1
ROLLBACK;

-- test NULLs present but conflict in non-NULL tuples (partially compressed)
BEGIN;
INSERT INTO dist_null SELECT '2025-01-01', NULL, 0.1;
INSERT INTO dist_null SELECT '2025-01-02', NULL, 0.1;
INSERT INTO dist_null SELECT '2025-01-02', 'd', 0.1;
SELECT count(compress_chunk(ch)) FROM show_chunks('dist_null') ch;
INSERT INTO dist_null SELECT '2025-01-02', 'd', 0.1;
\set ON_ERROR_STOP 0
CREATE UNIQUE INDEX dist_null_idx ON dist_null(time,device) NULLS NOT DISTINCT;
\set ON_ERROR_STOP 1
ROLLBACK;

-- test foreign keys
-- hypertable referencing plain table
CREATE TABLE metrics(time timestamptz NOT NULL, device text, value float, PRIMARY KEY(device,time));
SELECT create_hypertable('metrics','time');
INSERT INTO metrics SELECT '2025-01-01','d1',0.1;
INSERT INTO metrics SELECT '2025-01-01','d2',0.1;

CREATE TABLE device(device TEXT PRIMARY KEY);
INSERT INTO device SELECT 'd1';

CREATE TABLE events(time timestamptz, device text, data text);
INSERT INTO events SELECT '2025-02-01', 'd1', '';

\set ON_ERROR_STOP 0
ALTER TABLE metrics ADD CONSTRAINT device_fk FOREIGN KEY(device) REFERENCES device(device);
ALTER TABLE events ADD CONSTRAINT events_fk FOREIGN KEY(device,time) REFERENCES metrics(device,time);
\set ON_ERROR_STOP 1

BEGIN;
INSERT INTO device SELECT 'd2';
ALTER TABLE metrics ADD CONSTRAINT device_fk FOREIGN KEY(device) REFERENCES device(device);
INSERT INTO metrics SELECT '2025-03-01','d2',0.3;
\set ON_ERROR_STOP 0
INSERT INTO metrics SELECT '2025-03-01','d3',0.3;
\set ON_ERROR_STOP 1
ROLLBACK;

BEGIN;
INSERT INTO metrics SELECT '2025-02-01','d1',0.1;
ALTER TABLE events ADD CONSTRAINT events_fk FOREIGN KEY(device,time) REFERENCES metrics(device,time);
INSERT INTO events SELECT '2025-01-01','d1','';
\set ON_ERROR_STOP 0
INSERT INTO events SELECT '2025-03-01','d1','';
\set ON_ERROR_STOP 1
ROLLBACK;

ALTER TABLE metrics SET (tsdb.compress, tsdb.compress_orderby='device,time DESC', tsdb.compress_segmentby='');
SELECT count(compress_chunk(ch)) FROM show_chunks('metrics') ch;

\set ON_ERROR_STOP 0
ALTER TABLE metrics ADD CONSTRAINT device_fk FOREIGN KEY(device) REFERENCES device(device);
ALTER TABLE events ADD CONSTRAINT events_fk FOREIGN KEY(device,time) REFERENCES metrics(device,time);
\set ON_ERROR_STOP 1

BEGIN;
INSERT INTO device SELECT 'd2';
ALTER TABLE metrics ADD CONSTRAINT device_fk FOREIGN KEY(device) REFERENCES device(device);
INSERT INTO metrics SELECT '2025-03-01','d2',0.3;
\set ON_ERROR_STOP 0
INSERT INTO metrics SELECT '2025-03-01','d3',0.3;
\set ON_ERROR_STOP 1
ROLLBACK;

BEGIN;
INSERT INTO metrics SELECT '2025-02-01','d1',0.1;
ALTER TABLE events ADD CONSTRAINT events_fk FOREIGN KEY(device,time) REFERENCES metrics(device,time);
INSERT INTO events SELECT '2025-01-01','d1','';
\set ON_ERROR_STOP 0
INSERT INTO events SELECT '2025-03-01','d1','';
\set ON_ERROR_STOP 1
ROLLBACK;

DROP TABLE metrics CASCADE;
DROP TABLE device CASCADE;
DROP TABLE events CASCADE;

-- test CHECK constraints

CREATE TABLE metrics(time timestamptz not null, device text, value float);
SELECT create_hypertable('metrics','time');

ALTER TABLE metrics SET (tsdb.compress, tsdb.compress_segmentby='device', tsdb.compress_orderby='time');

INSERT INTO metrics SELECT '2025-01-01','d1',1;
INSERT INTO metrics SELECT '2025-01-01','d1',NULL;

\set ON_ERROR_STOP 0
ALTER TABLE metrics ADD CONSTRAINT metrics_check CHECK (value > 9000);
ALTER TABLE metrics ADD CONSTRAINT metrics_check CHECK (time > '2026-01-01' AND value > 0);
\set ON_ERROR_STOP 1
BEGIN;
ALTER TABLE metrics ADD CONSTRAINT metrics_check CHECK (value > 0.9);
ALTER TABLE metrics ADD CONSTRAINT metrics_check2 CHECK (time >= '2025-01-01' AND value > 0);
INSERT INTO metrics SELECT '2025-01-01','d1',2;
\set ON_ERROR_STOP 0
INSERT INTO metrics SELECT '2025-01-01','d1',0;
\set ON_ERROR_STOP 1
ROLLBACK;

SELECT count(compress_chunk(ch)) FROM show_chunks('metrics') ch;

\set ON_ERROR_STOP 0
ALTER TABLE metrics ADD CONSTRAINT metrics_check CHECK (value > 9000);
ALTER TABLE metrics ADD CONSTRAINT metrics_check CHECK (time > '2026-01-01' AND value > 0);
\set ON_ERROR_STOP 1
BEGIN;
ALTER TABLE metrics ADD CONSTRAINT metrics_check CHECK (value > 0.9);
ALTER TABLE metrics ADD CONSTRAINT metrics_check2 CHECK (time >= '2025-01-01' AND value > 0);
INSERT INTO metrics SELECT '2025-01-01','d1',2;
\set ON_ERROR_STOP 0
INSERT INTO metrics SELECT '2025-01-01','d1',0;
\set ON_ERROR_STOP 1
ROLLBACK;

DROP TABLE metrics CASCADE;

-- test adding columns and constraints together
CREATE TABLE metrics(time timestamptz not null, device text, value float);
SELECT create_hypertable('metrics','time');

ALTER TABLE metrics SET (tsdb.compress, tsdb.compress_segmentby='device', tsdb.compress_orderby='time');

INSERT INTO metrics SELECT '2025-01-01','d1',1;
-- should fail in validation since the new column will be NULL for existing tuples
\set ON_ERROR_STOP 0
ALTER TABLE metrics ADD COLUMN c1 int CHECK ( c1 IS NOT NULL );
\set ON_ERROR_STOP 1

BEGIN;
-- should succeed since the CHECK constraint will succeed for NULL values
ALTER TABLE metrics ADD COLUMN c1 int CHECK (c1 <> 42);
INSERT INTO metrics SELECT '2025-01-01','d1',1,23;
\set ON_ERROR_STOP 0
INSERT INTO metrics SELECT '2025-01-01','d1',1,42;
\set ON_ERROR_STOP 1
ROLLBACK;

SELECT count(compress_chunk(ch)) FROM show_chunks('metrics') ch;

-- should fail in validation since the new column will be NULL for existing tuples
\set ON_ERROR_STOP 0
ALTER TABLE metrics ADD COLUMN c1 int CHECK ( c1 IS NOT NULL );
\set ON_ERROR_STOP 1

BEGIN;
-- should succeed since the CHECK constraint will succeed for NULL values
ALTER TABLE metrics ADD COLUMN c1 int CHECK (c1 <> 42);
INSERT INTO metrics SELECT '2025-01-01','d1',1,23;
\set ON_ERROR_STOP 0
INSERT INTO metrics SELECT '2025-01-01','d1',1,42;
\set ON_ERROR_STOP 1
ROLLBACK;

-- test unique expression indexes
BEGIN;
-- should succeed since no conflict
CREATE UNIQUE INDEX metrics_unique ON metrics(time, device, md5(value::text));
ROLLBACK;

BEGIN;
INSERT INTO metrics SELECT '2025-01-01','d1',1;
-- partially compressed chunk
-- should fail because there is conflict
\set ON_ERROR_STOP 0
CREATE UNIQUE INDEX metrics_unique ON metrics(time, device, md5(value::text));
\set ON_ERROR_STOP 1
ROLLBACK;

BEGIN;
INSERT INTO metrics SELECT '2025-01-01','d1',1;
SELECT count(compress_chunk(ch)) FROM show_chunks('metrics') ch;
-- fully compressed chunk
-- should fail because there is conflict
\set ON_ERROR_STOP 0
CREATE UNIQUE INDEX metrics_unique ON metrics(time, device, md5(value::text));
\set ON_ERROR_STOP 1
ROLLBACK;

DROP TABLE metrics CASCADE;

-- test CHECK constraint on multiple compressed chunks
-- reproduces use-after-free only detectable with sanitizers (#10045)
CREATE TABLE sensor_readings(ts timestamptz NOT NULL, val int);
SELECT create_hypertable('sensor_readings', 'ts', chunk_time_interval => INTERVAL '1 day');

INSERT INTO sensor_readings VALUES ('2024-01-01', 1), ('2024-01-02', NULL);
SELECT count(*) AS num_chunks FROM show_chunks('sensor_readings');

ALTER TABLE sensor_readings SET (tsdb.compress);
SELECT compress_chunk(c) FROM show_chunks('sensor_readings') c;

\set ON_ERROR_STOP 0
ALTER TABLE sensor_readings ADD CONSTRAINT val_notnull CHECK (val IS NOT NULL);
\set ON_ERROR_STOP 1

-- check successful ALTER
DELETE FROM sensor_readings WHERE val IS NULL;
ALTER TABLE sensor_readings ADD CONSTRAINT val_notnull CHECK (val IS NOT NULL);
\set ON_ERROR_STOP 0
INSERT INTO sensor_readings VALUES ('2024-01-01', 1), ('2024-01-02', NULL);
\set ON_ERROR_STOP 1
DROP TABLE sensor_readings CASCADE;

-- partial unique indexes only have to be unique for the rows matching the
-- predicate, see #10955
CREATE TABLE partial_unique(time timestamptz NOT NULL, device int, value int) WITH (tsdb.hypertable, tsdb.compress, tsdb.segmentby='');
INSERT INTO partial_unique VALUES
  ('2025-01-02', 1, 0), ('2025-01-02', 1, -1), ('2025-01-02', NULL, 0), ('2025-01-02', NULL, 0),
  ('2025-01-03', 2, 10), ('2025-01-03', NULL, 10), ('2025-01-03', NULL, 10);
SELECT count(compress_chunk(ch)) FROM show_chunks('partial_unique') ch;

-- fail, duplicates match the predicate
\set ON_ERROR_STOP 0
CREATE UNIQUE INDEX partial_unique_idx ON partial_unique(time, device) WHERE value <= 0;
CREATE UNIQUE INDEX partial_unique_idx ON partial_unique(time, device) NULLS NOT DISTINCT WHERE value > 0;
\set ON_ERROR_STOP 1

-- succeed, duplicates don't match the predicate
CREATE UNIQUE INDEX partial_unique_idx ON partial_unique(time, device) WHERE value > 0;
\set ON_ERROR_STOP 0
INSERT INTO partial_unique VALUES ('2025-01-03', 2, 5);
\set ON_ERROR_STOP 1
DROP INDEX partial_unique_idx;
CREATE UNIQUE INDEX partial_unique_idx ON partial_unique(time, device) NULLS NOT DISTINCT WHERE device IS NOT NULL AND value <> 0;
DROP INDEX partial_unique_idx;

-- OR in the predicate
CREATE UNIQUE INDEX partial_unique_idx ON partial_unique(time, device) WHERE value > 5 OR value < 0;
DROP INDEX partial_unique_idx;

-- partially compressed chunk with duplicates in the uncompressed part
INSERT INTO partial_unique VALUES ('2025-01-02', 1, -2), ('2025-01-03', 2, -2);
CREATE UNIQUE INDEX partial_unique_idx ON partial_unique(time, device) WHERE value > 0;
DROP INDEX partial_unique_idx;
INSERT INTO partial_unique VALUES ('2025-01-03', 2, 20);
\set ON_ERROR_STOP 0
CREATE UNIQUE INDEX partial_unique_idx ON partial_unique(time, device) WHERE value > 0;
\set ON_ERROR_STOP 1

-- index created directly on the chunk
SELECT show_chunks('partial_unique') AS "CHUNK" \gset
\c :TEST_DBNAME :ROLE_SUPERUSER
\set ON_ERROR_STOP 0
CREATE UNIQUE INDEX partial_unique_chunk_idx ON :CHUNK (time, device) WHERE value > 0;
\set ON_ERROR_STOP 1
CREATE UNIQUE INDEX partial_unique_chunk_idx ON :CHUNK (time, device) WHERE value > 10;
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
DROP TABLE partial_unique;

-- expressions and predicates when the attribute numbers of the chunk differ
-- from the hypertable
CREATE TABLE attno_unique(dropped int, time timestamptz NOT NULL, a int, b int, c int) WITH (tsdb.hypertable, tsdb.compress, tsdb.segmentby='');
ALTER TABLE attno_unique DROP COLUMN dropped;
INSERT INTO attno_unique VALUES ('2025-01-01', 1, 10, 0), ('2025-01-01', 2, 10, 1);
SELECT count(compress_chunk(ch)) FROM show_chunks('attno_unique') ch;
CREATE UNIQUE INDEX attno_unique_a_idx ON attno_unique(time, abs(a));
CREATE UNIQUE INDEX attno_unique_partial_idx ON attno_unique(time, b) WHERE c > 0;
\set ON_ERROR_STOP 0
CREATE UNIQUE INDEX attno_unique_b_idx ON attno_unique(time, abs(b));
CREATE UNIQUE INDEX attno_unique_c_idx ON attno_unique(time, b) WHERE c >= 0;
\set ON_ERROR_STOP 1
DROP TABLE attno_unique;

-- functions and operators in the predicate and expressions that are only found
-- through the search_path of the user
CREATE FUNCTION unique_fn(int) RETURNS int LANGUAGE sql IMMUTABLE AS $$ SELECT pg_catalog.abs($1) $$;
CREATE OPERATOR @@@ (PROCEDURE = unique_fn, RIGHTARG = int);
CREATE TABLE path_unique(time timestamptz NOT NULL, a int, b int) WITH (tsdb.hypertable, tsdb.compress, tsdb.segmentby='');
INSERT INTO path_unique VALUES ('2025-01-02', 1, 0), ('2025-01-02', -1, 1), ('2025-01-02', 2, 2);
SELECT count(compress_chunk(ch)) FROM show_chunks('path_unique') ch;
CREATE UNIQUE INDEX path_unique_partial_idx ON path_unique(time, abs(a)) WHERE unique_fn(b) > 0;
CREATE UNIQUE INDEX path_unique_expr_idx ON path_unique(time, unique_fn(b));
CREATE UNIQUE INDEX path_unique_op_idx ON path_unique(time, (@@@ b)) WHERE (@@@ b) > 0;
\set ON_ERROR_STOP 0
CREATE UNIQUE INDEX path_unique_fail_idx ON path_unique(time, unique_fn(a));
CREATE UNIQUE INDEX path_unique_fail_idx ON path_unique(time, abs(a)) WHERE unique_fn(b) >= 0;
\set ON_ERROR_STOP 1
DROP TABLE path_unique;
DROP OPERATOR @@@ (NONE, int);
DROP FUNCTION unique_fn(int);

-- the predicate has to be evaluated before the index expressions, which can
-- fail for rows that don't match it, even if the predicate is more expensive
CREATE FUNCTION is_number(text) RETURNS bool LANGUAGE plpgsql IMMUTABLE AS $$ BEGIN RETURN $1 ~ '^[0-9]+$'; END $$;
CREATE TABLE guarded_unique(time timestamptz NOT NULL, a text) WITH (tsdb.hypertable, tsdb.compress, tsdb.segmentby='');
INSERT INTO guarded_unique VALUES ('2025-01-02', 'a'), ('2025-01-02', 'a'), ('2025-01-02', '1'), ('2025-01-02', '2');
SELECT count(compress_chunk(ch)) FROM show_chunks('guarded_unique') ch;
CREATE UNIQUE INDEX guarded_unique_idx ON guarded_unique(time, (a::int)) WHERE is_number(a);
DROP INDEX guarded_unique_idx;
CREATE UNIQUE INDEX guarded_unique_idx ON guarded_unique(time, (a::int)) NULLS NOT DISTINCT WHERE is_number(a);
DROP INDEX guarded_unique_idx;
-- fail, 01 and 1 are the same number
INSERT INTO guarded_unique VALUES ('2025-01-02', '01');
\set ON_ERROR_STOP 0
CREATE UNIQUE INDEX guarded_unique_idx ON guarded_unique(time, (a::int)) WHERE is_number(a);
\set ON_ERROR_STOP 1
DROP TABLE guarded_unique;
DROP FUNCTION is_number(text);
