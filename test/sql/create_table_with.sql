-- This file and its contents are licensed under the Apache License 2.0.
-- Please see the included NOTICE for copyright information and
-- LICENSE-APACHE for a copy of the license.

-- our user needs permission to create schema for the schema tests
\c :TEST_DBNAME :ROLE_SUPERUSER
GRANT CREATE ON DATABASE :TEST_DBNAME TO :ROLE_DEFAULT_PERM_USER;
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER

-- create table with non-tsdb option should not be affected
CREATE TABLE t1(time timestamptz, device text, value float) WITH (autovacuum_enabled);
DROP TABLE t1;

-- test error cases
\set ON_ERROR_STOP 0
\set VERBOSITY default
CREATE TABLE t2(time float, device text, value float) WITH (tsdb.hypertable);
CREATE TABLE t2(time float, device text, value float) WITH (timescaledb.hypertable);
CREATE TABLE t2(time timestamptz, device text, value float) WITH (tsdb.hypertable,tsdb.partition_column=NULL);
CREATE TABLE t2(time timestamptz, device text, value float) WITH (tsdb.hypertable,tsdb.partition_column='');
CREATE TABLE t2(time timestamptz, device text, value float) WITH (tsdb.hypertable,tsdb.partition_column='foo');
CREATE TABLE t2(time timestamptz, device text, value float) WITH (tsdb.partition_column='time');
CREATE TABLE t2(time timestamptz, device text, value float) WITH (timescaledb.partition_column='time');
CREATE TABLE t2(time timestamptz , device text, value float) WITH (tsdb.hypertable,tsdb.partition_column='time',tsdb.chunk_interval='foo');
CREATE TABLE t2(time int2 NOT NULL, device text, value float) WITH (tsdb.hypertable,tsdb.partition_column='time',tsdb.chunk_interval='3 months');
CREATE TABLE t2(time timestamptz, device text, value float) WITH (tsdb.create_default_indexes='time');
CREATE TABLE t2(time timestamptz, device text, value float) WITH (tsdb.create_default_indexes=2);
CREATE TABLE t2(time timestamptz, device text, value float) WITH (tsdb.create_default_indexes=-1);
CREATE TABLE t2(time timestamptz NOT NULL, device text, value float) WITH (tsdb.hypertable,tsdb.partition_column='time',tsdb.columnstore=true);
CREATE TABLE t2(time timestamptz NOT NULL, device text, value float) WITH (tsdb.columnstore,tsdb.hypertable,tsdb.partition_column='time');
-- Test error hint for invalid timescaledb options during CREATE TABLE
CREATE TABLE t2(time timestamptz, device text, value float) WITH (tsdb.invalid_option = true);
CREATE TABLE t2(time timestamptz, device text, value float) WITH (timescaledb.nonexistent_param = false);
\set ON_ERROR_STOP 1
\set VERBOSITY terse


BEGIN;
CREATE TABLE t3(time timestamptz NOT NULL, device text, value float) WITH (tsdb.columnstore=false,tsdb.hypertable,tsdb.partition_column='time');
CREATE TABLE t4(time timestamp, device text, value float) WITH (tsdb.columnstore=false,tsdb.hypertable,timescaledb.partition_column='time');
CREATE TABLE t5(time date, device text, value float) WITH (tsdb.columnstore=false,tsdb.hypertable,tsdb.partition_column='time',autovacuum_enabled);
CREATE TABLE t6(time timestamptz NOT NULL, device text, value float) WITH (tsdb.columnstore=false,timescaledb.hypertable,tsdb.partition_column='time');
CREATE TABLE t7(time timestamptz, device text, value float) WITH (timescaledb.hypertable,tsdb.partition_column='time');

SELECT hypertable_name FROM timescaledb_information.hypertables ORDER BY 1;
ROLLBACK;

-- IF NOT EXISTS
BEGIN;
CREATE TABLE IF NOT EXISTS t7(time timestamptz NOT NULL, device text, value float) WITH (tsdb.columnstore=false,tsdb.hypertable,tsdb.partition_column='time');
CREATE TABLE IF NOT EXISTS t7(time timestamptz NOT NULL, device text, value float) WITH (tsdb.columnstore=false,tsdb.hypertable,tsdb.partition_column='time');
CREATE TABLE IF NOT EXISTS t7(time timestamptz NOT NULL, device text, value float);

SELECT hypertable_name FROM timescaledb_information.hypertables ORDER BY 1;
ROLLBACK;

-- table won't be converted to hypertable unless it is in the initial CREATE TABLE
BEGIN;
CREATE TABLE IF NOT EXISTS t8(time timestamptz NOT NULL, device text, value float);
CREATE TABLE IF NOT EXISTS t8(time timestamptz NOT NULL, device text, value float) WITH (tsdb.columnstore=false,tsdb.hypertable,tsdb.partition_column='time');
CREATE TABLE IF NOT EXISTS t8(time timestamptz NOT NULL, device text, value float);

SELECT hypertable_name FROM timescaledb_information.hypertables ORDER BY 1;
ROLLBACK;

-- chunk_interval
BEGIN;
CREATE TABLE IF NOT EXISTS t9(time timestamptz NOT NULL, device text, value float) WITH (tsdb.columnstore=false,tsdb.hypertable,tsdb.partition_column='time',tsdb.chunk_interval='8weeks');
SELECT hypertable_name, column_name, column_type, time_interval FROM timescaledb_information.dimensions;
ROLLBACK;

BEGIN;
CREATE TABLE IF NOT EXISTS t9(time timestamp NOT NULL, device text, value float) WITH (tsdb.columnstore=false,tsdb.hypertable,tsdb.partition_column='time',tsdb.chunk_interval='23 days');
SELECT hypertable_name, column_name, column_type, time_interval FROM timescaledb_information.dimensions;
ROLLBACK;

BEGIN;
CREATE TABLE IF NOT EXISTS t9(time date NOT NULL, device text, value float) WITH (tsdb.columnstore=false,tsdb.hypertable,tsdb.partition_column='time',tsdb.chunk_interval='3 months');
SELECT hypertable_name, column_name, column_type, time_interval FROM timescaledb_information.dimensions;
ROLLBACK;

BEGIN;
CREATE TABLE IF NOT EXISTS t9(time int2 NOT NULL, device text, value float) WITH (tsdb.columnstore=false,tsdb.hypertable,tsdb.partition_column='time',tsdb.chunk_interval=12);
SELECT hypertable_name, column_name, column_type, integer_interval FROM timescaledb_information.dimensions;
ROLLBACK;

BEGIN;
CREATE TABLE IF NOT EXISTS t9(time int4 NOT NULL, device text, value float) WITH (tsdb.columnstore=false,tsdb.hypertable,tsdb.partition_column='time',tsdb.chunk_interval=3453);
SELECT hypertable_name, column_name, column_type, integer_interval FROM timescaledb_information.dimensions;
ROLLBACK;

BEGIN;
CREATE TABLE IF NOT EXISTS t9(time int8 NOT NULL, device text, value float) WITH (tsdb.columnstore=false,tsdb.hypertable,tsdb.partition_column='time',tsdb.chunk_interval=32768);
SELECT hypertable_name, column_name, column_type, integer_interval FROM timescaledb_information.dimensions;
ROLLBACK;

-- create_default_indexes
BEGIN;
CREATE TABLE t10(time timestamptz NOT NULL, device text, value float) WITH (tsdb.columnstore=false,tsdb.hypertable,tsdb.partition_column='time');
SELECT indexrelid::regclass from pg_index where indrelid='t10'::regclass ORDER BY indexrelid::regclass::text;
ROLLBACK;

BEGIN;
CREATE TABLE t10(time timestamptz NOT NULL PRIMARY KEY, device text, value float) WITH (tsdb.columnstore=false,tsdb.hypertable,tsdb.partition_column='time');
SELECT indexrelid::regclass from pg_index where indrelid='t10'::regclass ORDER BY indexrelid::regclass::text;
ROLLBACK;

BEGIN;
CREATE TABLE t10(time timestamptz NOT NULL UNIQUE, device text, value float) WITH (tsdb.columnstore=false,tsdb.hypertable,tsdb.partition_column='time');
SELECT indexrelid::regclass from pg_index where indrelid='t10'::regclass ORDER BY indexrelid::regclass::text;
ROLLBACK;

BEGIN;
CREATE TABLE t10(time timestamptz NOT NULL, device text, value float) WITH (tsdb.columnstore=false,tsdb.hypertable,tsdb.partition_column='time',tsdb.create_default_indexes=true);
SELECT indexrelid::regclass from pg_index where indrelid='t10'::regclass ORDER BY indexrelid::regclass::text;
ROLLBACK;

BEGIN;
CREATE TABLE t10(time timestamptz NOT NULL, device text, value float) WITH (tsdb.columnstore=false,tsdb.hypertable,tsdb.partition_column='time',tsdb.create_default_indexes=false);
SELECT indexrelid::regclass from pg_index where indrelid='t10'::regclass ORDER BY indexrelid::regclass::text;
ROLLBACK;

-- associated_schema
BEGIN;
CREATE TABLE t11(time timestamptz NOT NULL, device text, value float) WITH (tsdb.columnstore=false,tsdb.hypertable,tsdb.partition_column='time');
SELECT associated_schema_name FROM _timescaledb_catalog.hypertable WHERE table_name = 't11';
ROLLBACK;

BEGIN;
CREATE TABLE t11(time timestamptz NOT NULL, device text, value float) WITH (tsdb.columnstore=false,tsdb.hypertable,tsdb.partition_column='time', tsdb.associated_schema='abc');
SELECT associated_schema_name FROM _timescaledb_catalog.hypertable WHERE table_name = 't11';
INSERT INTO t11 SELECT '2025-01-01', 'd1', 0.1;
SELECT relname from pg_class where relnamespace = 'abc'::regnamespace ORDER BY 1;
ROLLBACK;

BEGIN;
CREATE SCHEMA abc2;
CREATE TABLE t11(time timestamptz NOT NULL, device text, value float) WITH (tsdb.columnstore=false,tsdb.hypertable,tsdb.partition_column='time', tsdb.associated_schema='abc2');
SELECT associated_schema_name FROM _timescaledb_catalog.hypertable WHERE table_name = 't11';
INSERT INTO t11 SELECT '2025-01-01', 'd1', 0.1;
SELECT relname from pg_class where relnamespace = 'abc2'::regnamespace ORDER BY 1;
ROLLBACK;

-- associated_table_prefix
BEGIN;
CREATE TABLE t12(time timestamptz NOT NULL, device text, value float) WITH (tsdb.columnstore=false,tsdb.hypertable,tsdb.partition_column='time');
SELECT associated_table_prefix FROM _timescaledb_catalog.hypertable WHERE table_name = 't12';
ROLLBACK;

BEGIN;
CREATE TABLE t12(time timestamptz NOT NULL, device text, value float) WITH (tsdb.columnstore=false,tsdb.hypertable,tsdb.partition_column='time', tsdb.associated_schema='abc', tsdb.associated_table_prefix='tbl_prefix');
SELECT associated_table_prefix FROM _timescaledb_catalog.hypertable WHERE table_name = 't12';
INSERT INTO t12 SELECT '2025-01-01', 'd1', 0.1;
SELECT relname from pg_class where relnamespace = 'abc'::regnamespace ORDER BY 1;
ROLLBACK;

-- default partition column
BEGIN;
CREATE TABLE t13(time timestamptz, device text, value float) WITH (tsdb.hypertable);
CREATE TABLE t14("TiMe" timestamptz, device text, value float) WITH (tsdb.hypertable);
SELECT hypertable_name, column_name FROM timescaledb_information.dimensions WHERE hypertable_name IN ('t13','t14') ORDER BY 1;
ROLLBACK;

-- Test default_chunk_time_interval GUC interaction with CREATE TABLE WITH
-- Tests that the GUC correctly sets the default chunk interval when using
-- CREATE TABLE WITH syntax instead of create_hypertable().

-- GUC set to '1 week' should be used by CREATE TABLE WITH
BEGIN;
SET timescaledb.default_chunk_time_interval = '1 week';
CREATE TABLE t_guc_week(time timestamptz NOT NULL, device text, value float)
  WITH (tsdb.hypertable, tsdb.partition_column='time');
SELECT hypertable_name, time_interval
  FROM timescaledb_information.dimensions
  WHERE hypertable_name = 't_guc_week';
ROLLBACK;

-- GUC set to '1 day' with different time types
BEGIN;
SET timescaledb.default_chunk_time_interval = '1 day';
CREATE TABLE t_guc_timestamptz(time timestamptz NOT NULL, device text, value float)
  WITH (tsdb.hypertable, tsdb.partition_column='time');
CREATE TABLE t_guc_timestamp(time timestamp NOT NULL, device text, value float)
  WITH (tsdb.hypertable, tsdb.partition_column='time');
CREATE TABLE t_guc_date(time date NOT NULL, device text, value float)
  WITH (tsdb.hypertable, tsdb.partition_column='time');
SELECT hypertable_name, time_interval
  FROM timescaledb_information.dimensions
  WHERE hypertable_name LIKE 't_guc_%'
  ORDER BY hypertable_name;
ROLLBACK;

-- Explicit tsdb.chunk_interval should override the GUC
BEGIN;
SET timescaledb.default_chunk_time_interval = '1 week';
CREATE TABLE t_guc_override(time timestamptz NOT NULL, device text, value float)
  WITH (tsdb.hypertable, tsdb.partition_column='time', tsdb.chunk_interval='2 days');
SELECT hypertable_name, time_interval
  FROM timescaledb_information.dimensions
  WHERE hypertable_name = 't_guc_override';
ROLLBACK;

-- Integer partition types have their own default and do not use the GUC
BEGIN;
SET timescaledb.default_chunk_time_interval = '1 week';
CREATE TABLE t_guc_int(time int8 NOT NULL, device text, value float)
  WITH (tsdb.hypertable, tsdb.partition_column='time');
SELECT hypertable_name, integer_interval
  FROM timescaledb_information.dimensions
  WHERE hypertable_name = 't_guc_int';
ROLLBACK;

-- No GUC set (NULL) should use legacy defaults
BEGIN;
RESET timescaledb.default_chunk_time_interval;
CREATE TABLE t_no_guc(time timestamptz NOT NULL, device text, value float)
  WITH (tsdb.hypertable, tsdb.partition_column='time');
SELECT hypertable_name, time_interval
  FROM timescaledb_information.dimensions
  WHERE hypertable_name = 't_no_guc';
ROLLBACK;

-- GUC with UUID partition type
BEGIN;
SET timescaledb.default_chunk_time_interval = '12 hours';
CREATE TABLE t_guc_uuid(time uuid NOT NULL, device text, value float)
  WITH (tsdb.hypertable, tsdb.partition_column='time');
SELECT hypertable_name, time_interval
  FROM timescaledb_information.dimensions
  WHERE hypertable_name = 't_guc_uuid';
ROLLBACK;

-- explicitly disabling the hypertable option creates a plain postgres table
-- other timescaledb options are ignored when the hypertable option is disabled
BEGIN;

CREATE TABLE t_plain(time timestamptz NOT NULL, device text, value float)
    WITH (tsdb.hypertable = false, tsdb.partition_column = 'time',
        tsdb.chunk_interval = '2 days', tsdb.columnstore);

SELECT count(*) FROM timescaledb_information.hypertables
WHERE hypertable_name = 't_plain';

ROLLBACK;

-- unsupported partition column type gives the same error with chunk_interval, see #10986
CREATE DOMAIN tstz_domain AS timestamptz;
\set ON_ERROR_STOP 0
CREATE TABLE t_domain(time tstz_domain NOT NULL, device text, value float) WITH (tsdb.hypertable,tsdb.partition_column='time');
CREATE TABLE t_domain(time tstz_domain NOT NULL, device text, value float) WITH (tsdb.hypertable,tsdb.partition_column='time',tsdb.chunk_interval='1 day');
CREATE TABLE t_text(time text NOT NULL, device text, value float) WITH (tsdb.hypertable,tsdb.partition_column='time',tsdb.chunk_interval='1 day');
\set ON_ERROR_STOP 1
DROP DOMAIN tstz_domain;

-- Cleanup
RESET timescaledb.default_chunk_time_interval;


-- a CREATE TABLE run from inside another CREATE TABLE keeps its options to itself
CREATE TABLE t_nested_parent(time timestamptz NOT NULL, value int) PARTITION BY RANGE (value);
CREATE TABLE t_nested_existing(time timestamptz NOT NULL) WITH (tsdb.hypertable);
CREATE FUNCTION t_nested_bound(int) RETURNS int LANGUAGE plpgsql AS
$$
BEGIN
  CREATE TABLE IF NOT EXISTS t_nested_existing(time timestamptz NOT NULL) WITH (tsdb.hypertable);
  CREATE TABLE t_nested_inner(time timestamptz NOT NULL) WITH (tsdb.hypertable, tsdb.chunk_interval = '3 days');
  RETURN $1;
END
$$;
CREATE TABLE t_nested_outer PARTITION OF t_nested_parent FOR VALUES FROM (t_nested_bound(0)) TO (10);
CREATE TABLE t_nested_plain(time timestamptz NOT NULL);

SELECT hypertable_name FROM timescaledb_information.hypertables
WHERE hypertable_name LIKE 't_nested%' ORDER BY 1;

DROP TABLE t_nested_parent, t_nested_existing, t_nested_inner, t_nested_plain;
DROP FUNCTION t_nested_bound(int);

-- an outer CREATE TABLE keeps its options when another CREATE TABLE runs during it
\c :TEST_DBNAME :ROLE_SUPERUSER
CREATE FUNCTION t_nested_start() RETURNS event_trigger LANGUAGE plpgsql AS
$$
BEGIN
  IF current_setting('test.nested_start', true) IS DISTINCT FROM 'on' THEN
    PERFORM set_config('test.nested_start', 'on', true);
    CREATE TABLE t_nested_start_inner(ts timestamptz NOT NULL) WITH (tsdb.hypertable, tsdb.chunk_interval = '5 days');
  END IF;
END
$$;
CREATE EVENT TRIGGER t_nested_start ON ddl_command_start WHEN TAG IN ('CREATE TABLE') EXECUTE FUNCTION t_nested_start();

BEGIN;
CREATE TABLE t_nested_start_outer(time timestamptz NOT NULL, value int) WITH (tsdb.hypertable, tsdb.chunk_interval = '2 days');
SELECT hypertable_name, column_name, time_interval FROM timescaledb_information.dimensions
WHERE hypertable_name LIKE 't_nested_start%' ORDER BY 1;
ROLLBACK;

DROP EVENT TRIGGER t_nested_start;
DROP FUNCTION t_nested_start();
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER

-- expression partition keys are rejected
\set ON_ERROR_STOP 0
CREATE TABLE t_part_expr(time timestamptz NOT NULL, value int) PARTITION BY RANGE ((value + 1)) WITH (tsdb.hypertable);
CREATE TEMP TABLE t_part_func(time timestamptz NOT NULL, value int) PARTITION BY RANGE (abs(value)) WITH (tsdb.hypertable);
CREATE TABLE t_part_list_expr(time timestamptz NOT NULL, value int) PARTITION BY LIST ((value + 1)) WITH (tsdb.hypertable);
\set ON_ERROR_STOP 1
