-- This file and its contents are licensed under the Apache License 2.0.
-- Please see the included NOTICE for copyright information and
-- LICENSE-APACHE for a copy of the license.

\c :TEST_DBNAME :ROLE_SUPERUSER
CREATE SCHEMA IF NOT EXISTS "customSchema" AUTHORIZATION :ROLE_DEFAULT_PERM_USER;
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER

\ir include/ddl_ops_1.sql

SELECT * FROM PUBLIC."Hypertable_1";
SELECT * FROM ONLY PUBLIC."Hypertable_1";
EXPLAIN (buffers off, costs off) SELECT * FROM ONLY PUBLIC."Hypertable_1";

SELECT * FROM test.show_columns('PUBLIC."Hypertable_1"');
SELECT * FROM test.show_columns('_timescaledb_internal._hyper_1_1_chunk');

\ir include/ddl_ops_2.sql

SELECT * FROM test.show_columns('PUBLIC."Hypertable_1"');
SELECT * FROM test.show_columns('_timescaledb_internal._hyper_1_1_chunk');

SELECT * FROM PUBLIC."Hypertable_1";

-- alter column tests
CREATE TABLE alter_test(time timestamptz, temp float, color varchar(10));

-- create hypertable with two chunks
SELECT create_hypertable('alter_test', 'time', 'color', 2, chunk_time_interval => 2628000000000);

INSERT INTO alter_test VALUES ('2017-01-20T09:00:01', 17.5, 'blue'),
                              ('2017-01-21T09:00:01', 19.1, 'yellow'),
                              ('2017-04-20T09:00:01', 89.5, 'green'),
                              ('2017-04-21T09:00:01', 17.1, 'black');
SELECT * FROM test.show_columns('alter_test');
SELECT * FROM test.show_columnsp('_timescaledb_internal._hyper_9_%chunk');

-- show the column name and type of the partitioning dimension in the
-- metadata table
SELECT * FROM _timescaledb_catalog.dimension WHERE hypertable_id = 9;

EXPLAIN (buffers off, costs off)
SELECT * FROM alter_test WHERE time > '2017-05-20T10:00:01';

-- rename column and change its type
ALTER TABLE alter_test RENAME COLUMN time TO time_us;
--converting timestamptz->timestamp should happen under UTC
SET timezone = 'UTC';
ALTER TABLE alter_test ALTER COLUMN time_us TYPE timestamp;
RESET timezone;
ALTER TABLE alter_test RENAME COLUMN color TO colorname;
\set ON_ERROR_STOP 0
-- Changing types on hash-partitioned columns is not safe for some
-- types and is therefore blocked.
ALTER TABLE alter_test ALTER COLUMN colorname TYPE text;
\set ON_ERROR_STOP 1

SELECT * FROM test.show_columns('alter_test');
SELECT * FROM test.show_columnsp('_timescaledb_internal._hyper_9_%chunk');

-- show that the metadata has been updated
SELECT * FROM _timescaledb_catalog.dimension WHERE hypertable_id = 9;

-- constraint exclusion should still work with updated column
EXPLAIN (buffers off, costs off)
SELECT * FROM alter_test WHERE time_us > '2017-05-20T10:00:01';

\set ON_ERROR_STOP 0
-- verify that we cannot change the column type to something incompatible
ALTER TABLE alter_test ALTER COLUMN colorname TYPE varchar(3);
-- conversion that messes up partitioning fails
ALTER TABLE alter_test ALTER COLUMN time_us TYPE timestamptz USING time_us::timestamptz+INTERVAL '1 year';
-- dropping column that messes up partiitoning fails
ALTER TABLE alter_test DROP COLUMN colorname;
--ONLY blocked
ALTER TABLE ONLY alter_test RENAME COLUMN colorname TO colorname2;
ALTER TABLE ONLY alter_test ALTER COLUMN colorname TYPE varchar(10);
\set ON_ERROR_STOP 1

CREATE TABLE alter_test_bigint(time bigint, temp float);
SELECT create_hypertable('alter_test_bigint', 'time', chunk_time_interval => 2628000000000);

\set ON_ERROR_STOP 0
-- Changing type of time dimension to a non-supported type
-- shall not be allowed
ALTER TABLE alter_test_bigint
ALTER COLUMN time TYPE TEXT;
-- dropping open time dimension shall not be allowed.
ALTER TABLE alter_test_bigint
DROP COLUMN time;
\set ON_ERROR_STOP 1


-- test expression index creation where physical layout of chunks differs from hypertable
CREATE TABLE i2504(time timestamp NOT NULL, a int, b int, c int, d int);

select create_hypertable('i2504', 'time');

INSERT INTO i2504 VALUES (now(), 1, 2, 3, 4);
ALTER TABLE i2504 DROP COLUMN b;

INSERT INTO i2504(time, a, c, d) VALUES
(now() - interval '1 year', 1, 2, 3),
(now() - interval '2 years', 1, 2, 3);

CREATE INDEX idx2 ON i2504(a,d) WHERE c IS NOT NULL;
DROP INDEX idx2;
CREATE INDEX idx2 ON i2504(a,d) WITH (timescaledb.transaction_per_chunk) WHERE c IS NOT NULL;

-- Make sure custom composite types are supported as dimensions
CREATE TYPE TUPLE as (val1 int4, val2 int4);
CREATE TABLE part_custom_dim (time TIMESTAMPTZ, combo TUPLE, device TEXT);
\set ON_ERROR_STOP 0
-- should fail on PG < 14 because no partitioning function supplied and the given custom type
-- has no default hash function
-- on PG14 custom types are hashable
SELECT create_hypertable('part_custom_dim', 'time', 'combo', 4);
\set ON_ERROR_STOP 1

-- immutable functions with sub-transaction (issue #4489)
CREATE FUNCTION i4489(value TEXT DEFAULT '') RETURNS INTEGER
AS
$$
BEGIN
  RETURN value::INTEGER;
EXCEPTION WHEN invalid_text_representation THEN
  RETURN 0;
END;
$$
LANGUAGE PLPGSQL IMMUTABLE;

-- should return 1 (one) in both cases
SELECT i4489('1'), i4489('1');
-- should return 0 (zero) in all cases handled by the exception
SELECT i4489(), i4489();
SELECT i4489('a'), i4489('a');

-- test ALTER TABLE ONLY for hypertables
CREATE TABLE at_test(time timestamptz) WITH (tsdb.hypertable);

-- adding column only on the parent table should be blocked
\set ON_ERROR_STOP 0
ALTER TABLE ONLY at_test ADD COLUMN value INT;
\set ON_ERROR_STOP 1

ALTER TABLE ONLY at_test SET (autovacuum_enabled = false);
ALTER TABLE ONLY at_test RESET (autovacuum_enabled);

-- test again after creating some chunks
INSERT INTO at_test VALUES ('2025-01-01');
INSERT INTO at_test VALUES ('2025-02-01');

ALTER TABLE ONLY at_test SET (autovacuum_enabled = false);
ALTER TABLE ONLY at_test RESET (autovacuum_enabled);

-- test DDL inside function
CREATE OR REPLACE FUNCTION ddl_function() RETURNS VOID LANGUAGE PLPGSQL AS $$
BEGIN
  DROP TABLE IF EXISTS func_table;
  CREATE TABLE func_table(time timestamptz) WITH (tsdb.hypertable);
END
$$;

SELECT ddl_function();
SELECT hypertable_name from timescaledb_information.hypertables WHERE hypertable_name='func_table';

SELECT ddl_function();
SELECT hypertable_name from timescaledb_information.hypertables WHERE hypertable_name='func_table';


-- dropping a type must not drop a partitioning column through CASCADE
CREATE TYPE ddl_color AS ENUM ('red', 'green');
CREATE DOMAIN ddl_dom AS int;
CREATE TABLE cascade_test(time timestamptz NOT NULL, color ddl_color, dev ddl_dom, value int);
SELECT table_name FROM create_hypertable('cascade_test', 'time');
SELECT column_name FROM add_dimension('cascade_test', 'color', number_partitions => 2);
SELECT column_name FROM add_dimension('cascade_test', 'dev', number_partitions => 2);
INSERT INTO cascade_test VALUES ('2025-01-01', 'red', 1, 1);
\set ON_ERROR_STOP 0
DROP TYPE ddl_color CASCADE;
DROP DOMAIN ddl_dom CASCADE;
\set ON_ERROR_STOP 1
SELECT column_name FROM _timescaledb_catalog.dimension d
JOIN _timescaledb_catalog.hypertable h ON h.id = d.hypertable_id
WHERE h.table_name = 'cascade_test' ORDER BY d.id;
-- whole-row comparison against the hypertable
DELETE FROM cascade_test t WHERE t = ROW('2025-01-01'::timestamptz, 'red'::ddl_color, 1::ddl_dom, 1)::cascade_test;
SELECT count(*) FROM cascade_test;
-- dropping a type used by a regular column still works
CREATE TYPE ddl_other AS ENUM ('a');
ALTER TABLE cascade_test ADD COLUMN other ddl_other;
DROP TYPE ddl_other CASCADE;
SELECT attname FROM pg_attribute WHERE attrelid = 'cascade_test'::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum;
DROP TABLE cascade_test;
DROP TYPE ddl_color;
DROP DOMAIN ddl_dom;
-- dimension type follows the column type for a schema-qualified type
CREATE DOMAIN public.uuid AS bigint;
CREATE TABLE alter_dim_type(time bigint NOT NULL, value int);
SELECT table_name FROM create_hypertable('alter_dim_type', 'time', chunk_time_interval => 10);
\set ON_ERROR_STOP 0
ALTER TABLE alter_dim_type ALTER COLUMN time TYPE public.uuid;
\set ON_ERROR_STOP 1
SELECT d.column_type::regtype, a.atttypid::regtype
FROM _timescaledb_catalog.dimension d
JOIN _timescaledb_catalog.hypertable h ON h.id = d.hypertable_id
JOIN pg_attribute a ON a.attrelid = 'alter_dim_type'::regclass AND a.attname = d.column_name
WHERE h.table_name = 'alter_dim_type';
INSERT INTO alter_dim_type VALUES (1, 1), (25, 2);
SELECT * FROM alter_dim_type ORDER BY time;
DROP TABLE alter_dim_type;
DROP DOMAIN public.uuid;
-- dimension type is updated when search_path changes during the type change
CREATE TABLE "customSchema".sp_dim(time int NOT NULL, value int);
SELECT table_name FROM create_hypertable('"customSchema".sp_dim', 'time', chunk_time_interval => 10);
INSERT INTO "customSchema".sp_dim VALUES (1, 1);
CREATE FUNCTION "customSchema".reset_path(int) RETURNS bigint LANGUAGE plpgsql IMMUTABLE AS
$$ BEGIN PERFORM pg_catalog.set_config('search_path', 'pg_catalog', false); RETURN $1; END $$;
SET search_path = "customSchema", public;
ALTER TABLE sp_dim ALTER COLUMN time TYPE bigint USING "customSchema".reset_path(time);
RESET search_path;
SELECT d.column_type::regtype, a.atttypid::regtype
FROM _timescaledb_catalog.dimension d
JOIN _timescaledb_catalog.hypertable h ON h.id = d.hypertable_id
JOIN pg_attribute a ON a.attrelid = '"customSchema".sp_dim'::regclass AND a.attname = d.column_name
WHERE h.table_name = 'sp_dim';
INSERT INTO "customSchema".sp_dim VALUES (25, 2);
SELECT * FROM "customSchema".sp_dim ORDER BY time;
DROP TABLE "customSchema".sp_dim;
DROP FUNCTION "customSchema".reset_path(int);
-- ALTER TYPE cannot change columns of a typed hypertable or its chunks
CREATE TYPE typed_ht_type AS (time int, device numeric, value int);
CREATE TABLE typed_ht OF typed_ht_type (time NOT NULL);
SELECT table_name FROM create_hypertable('typed_ht', 'time', chunk_time_interval => 10);
SELECT column_name FROM add_dimension('typed_ht', 'device', number_partitions => 2);
INSERT INTO typed_ht VALUES (1, 1.5, 1);
\set ON_ERROR_STOP 0
ALTER TYPE typed_ht_type ALTER ATTRIBUTE device TYPE bigint CASCADE;
ALTER TYPE typed_ht_type ADD ATTRIBUTE extra int CASCADE;
ALTER TYPE typed_ht_type DROP ATTRIBUTE value CASCADE;
ALTER TYPE typed_ht_type RENAME ATTRIBUTE device TO dev CASCADE;
ALTER TYPE typed_ht_type ALTER ATTRIBUTE device TYPE bigint;
\set ON_ERROR_STOP 1
INSERT INTO typed_ht VALUES (2, 2.5, 2);
SELECT * FROM typed_ht ORDER BY time;
DROP TABLE typed_ht;
DROP TYPE typed_ht_type;
-- DDL run on another hypertable while ALTER TABLE runs keeps the dimension type in sync
CREATE TABLE nested_ht(time int NOT NULL, value int);
SELECT table_name FROM create_hypertable('nested_ht', 'time', chunk_time_interval => 10);
CREATE TABLE nested_other(time int NOT NULL, value int);
SELECT table_name FROM create_hypertable('nested_other', 'time', chunk_time_interval => 10);
ALTER TABLE nested_other ALTER COLUMN value SET STATISTICS 100;
CREATE FUNCTION nested_set_option() RETURNS int LANGUAGE plpgsql VOLATILE AS
$$ BEGIN ALTER TABLE nested_other SET (timescaledb.chunk_interval = 20); RETURN 1; END $$;
CREATE FUNCTION nested_insert() RETURNS int LANGUAGE plpgsql VOLATILE AS
$$ BEGIN INSERT INTO nested_other VALUES (1, 1); RETURN 1; END $$;
CREATE FUNCTION nested_default(text) RETURNS int LANGUAGE plpgsql STABLE AS
$$ BEGIN IF $1 = 'insert' THEN RETURN nested_insert(); END IF; RETURN nested_set_option(); END $$;
ALTER TABLE nested_ht ALTER COLUMN time TYPE bigint, ADD COLUMN c1 int DEFAULT nested_default('option');
SELECT h.table_name, d.column_type::regtype, a.atttypid::regtype
FROM _timescaledb_catalog.dimension d
JOIN _timescaledb_catalog.hypertable h ON h.id = d.hypertable_id
JOIN pg_attribute a ON a.attrelid = pg_catalog.format('%I.%I', h.schema_name, h.table_name)::regclass AND a.attname = d.column_name
WHERE h.table_name IN ('nested_ht', 'nested_other') ORDER BY 1;
ALTER TABLE nested_ht ALTER COLUMN time TYPE int, ADD COLUMN c2 int DEFAULT nested_default('insert');
SELECT h.table_name, d.column_type::regtype, a.atttypid::regtype
FROM _timescaledb_catalog.dimension d
JOIN _timescaledb_catalog.hypertable h ON h.id = d.hypertable_id
JOIN pg_attribute a ON a.attrelid = pg_catalog.format('%I.%I', h.schema_name, h.table_name)::regclass AND a.attname = d.column_name
WHERE h.table_name IN ('nested_ht', 'nested_other') ORDER BY 1;
SELECT count(*) FROM show_chunks('nested_other');
DROP TABLE nested_ht, nested_other;
DROP FUNCTION nested_default(text), nested_insert(), nested_set_option();
