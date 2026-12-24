-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

\set ON_ERROR_STOP 0
\set VERBOSITY default

SET timezone TO 'America/Los_Angeles';

--negative tests for query validation
create table mat_t1( a integer, b integer,c TEXT);

CREATE TABLE conditions (
      timec        TIMESTAMPTZ       NOT NULL,
      location    TEXT              NOT NULL,
      temperature integer  NULL,
      humidity    DOUBLE PRECISION  NULL,
      timemeasure TIMESTAMPTZ,
      timeinterval INTERVAL
    );
select table_name from create_hypertable( 'conditions', 'timec');

CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false, timescaledb.myfill = 1)
as
select location , min(temperature)
from conditions
group by time_bucket('1d', timec), location WITH NO DATA;

--valid PG option
CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false, check_option = LOCAL )
as
select * from conditions , mat_t1 WITH NO DATA;


--non-hypertable
CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false)
as
select a, count(*) from mat_t1
group by a WITH NO DATA;


-- no group by
CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false)
as
select count(*) from conditions  WITH NO DATA;

-- no time_bucket in group by
CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false)
as
select count(*) from conditions group by location WITH NO DATA;

-- with valid query in a CTE
CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
with m1 as (
Select location, count(*) from conditions
 group by time_bucket('1week', timec) , location)
select * from m1 WITH NO DATA;

--with DISTINCT ON
CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false)
as
 select distinct on ( location ) count(*)  from conditions group by location, time_bucket('1week', timec)  WITH NO DATA;

-- time_bucket on non partitioning column of hypertable
CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
Select max(temperature)
from conditions
 group by time_bucket('1week', timemeasure) , location WITH NO DATA;

--time_bucket on expression
CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
Select max(temperature)
from conditions
 group by time_bucket('1week', timec+ '10 minutes'::interval) , location WITH NO DATA;

--multiple time_bucket functions
CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
Select max(temperature)
from conditions
 group by time_bucket('1week', timec) , time_bucket('1month', timec), location WITH NO DATA;

--time_bucket using non-const for first argument
CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
Select max(temperature)
from conditions
 group by time_bucket( timeinterval, timec) , location WITH NO DATA;

--window function
CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
Select avg(temperature) over( order by humidity)
from conditions
 WITH NO DATA;

-- using subqueries
CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
Select sum(humidity), avg(temperature::int4)
from
( select humidity, temperature, location, timec
from conditions ) q
 group by time_bucket('1week', timec) , location  WITH NO DATA;

CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
select * from
( Select sum(humidity), avg(temperature::int4)
from conditions
 group by time_bucket('1week', timec) , location )  q WITH NO DATA;

--using limit /limit offset
CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
Select sum(humidity), avg(temperature::int4)
from conditions
 group by time_bucket('1week', timec) , location
limit 10  WITH NO DATA;

CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
Select sum(humidity), avg(temperature::int4)
from conditions
 group by time_bucket('1week', timec) , location
offset 10 WITH NO DATA;

--using FETCH
CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
Select sum(humidity), avg(temperature::int4)
from conditions
 group by time_bucket('1week', timec) , location
fetch first 10 rows only WITH NO DATA;

--using locking clauses FOR clause
--all should be disabled. we cannot guarantee locks on the hypertable
CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
Select sum(humidity), avg(temperature::int4)
from conditions
 group by time_bucket('1week', timec) , location
FOR KEY SHARE WITH NO DATA;

CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
Select sum(humidity), avg(temperature::int4)
from conditions
 group by time_bucket('1week', timec) , location
FOR SHARE WITH NO DATA;


CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
Select sum(humidity), avg(temperature::int4)
from conditions
 group by time_bucket('1week', timec) , location
FOR UPDATE WITH NO DATA;

CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
Select sum(humidity), avg(temperature::int4)
from conditions
 group by time_bucket('1week', timec) , location
FOR NO KEY UPDATE WITH NO DATA;

--tablesample clause
CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
Select sum(humidity), avg(temperature::int4)
from conditions tablesample bernoulli(0.2)
 group by time_bucket('1week', timec) , location
 WITH NO DATA;

-- ONLY in from clause
CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
Select sum(humidity), avg(temperature::int4)
from ONLY conditions
 group by time_bucket('1week', timec) , location  WITH NO DATA;

--grouping sets and variants
CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
Select sum(humidity), avg(temperature::int4)
from conditions
 group by grouping sets(time_bucket('1week', timec) , location )  WITH NO DATA;

CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
Select sum(humidity), avg(temperature::int4)
from conditions
group by rollup(time_bucket('1week', timec) , location )  WITH NO DATA;

-- Should use CREATE MATERIALIZED VIEW to create continuous aggregates
CREATE VIEW continuous_aggs_errors_tbl1 WITH (timescaledb.continuous, timescaledb.materialized_only=false) AS
SELECT time_bucket('1 week', timec)
  FROM conditions
GROUP BY time_bucket('1 week', timec);

-- invalid `bucket_width` for `time_bucket` function
CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
SELECT time_bucket(NULL, timec), sum(temperature), min(location)
FROM conditions
GROUP BY 1
WITH NO DATA;

-- negative or zero bucket width must be rejected at creation time;
-- otherwise refresh later trips Assert(bucket_width > 0).
CREATE MATERIALIZED VIEW mat_neg WITH (timescaledb.continuous)
AS
SELECT time_bucket('-1 hour'::interval, timec), avg(temperature)
FROM conditions
GROUP BY 1
WITH NO DATA;

CREATE MATERIALIZED VIEW mat_zero WITH (timescaledb.continuous)
AS
SELECT time_bucket('0'::interval, timec), avg(temperature)
FROM conditions
GROUP BY 1
WITH NO DATA;

CREATE MATERIALIZED VIEW mat_neg_month WITH (timescaledb.continuous)
AS
SELECT time_bucket('-1 month'::interval, timec), avg(temperature)
FROM conditions
GROUP BY 1
WITH NO DATA;

-- row security on table
create table rowsec_tab( a bigint, b integer, c integer);
select table_name from create_hypertable( 'rowsec_tab', 'a', chunk_time_interval=>10);
CREATE OR REPLACE FUNCTION integer_now_test() returns bigint LANGUAGE SQL STABLE as $$ SELECT coalesce(max(a), 0)::bigint FROM rowsec_tab $$;
SELECT set_integer_now_func('rowsec_tab', 'integer_now_test');
alter table rowsec_tab ENABLE ROW LEVEL SECURITY;
create policy rowsec_tab_allview ON rowsec_tab FOR SELECT USING(true);

CREATE MATERIALIZED VIEW mat_m1 WITH (timescaledb.continuous, timescaledb.materialized_only=false)
AS
Select sum( b), min(c)
from rowsec_tab
group by time_bucket('1', a) WITH NO DATA;

drop table conditions cascade;

--negative tests for WITH options
CREATE TABLE conditions (
      timec       TIMESTAMPTZ       NOT NULL,
      location    TEXT              NOT NULL,
      temperature DOUBLE PRECISION  NULL,
      humidity    DOUBLE PRECISION  NULL,
      lowp        double precision NULL,
      highp       double precision null,
      allnull     double precision null
    );

select table_name from create_hypertable( 'conditions', 'timec');

create materialized view mat_with_test( timec, minl, sumt , sumh)
WITH (timescaledb.continuous, timescaledb.materialized_only=false)
as
select time_bucket('1day', timec), min(location), sum(temperature),sum(humidity)
from conditions
group by time_bucket('1day', timec) WITH NO DATA;

SELECT  h.schema_name AS "MAT_SCHEMA_NAME",
       h.table_name AS "MAT_TABLE_NAME",
       partial_view_name as "PART_VIEW_NAME",
       partial_view_schema as "PART_VIEW_SCHEMA"
FROM _timescaledb_catalog.continuous_agg ca
INNER JOIN _timescaledb_catalog.hypertable h ON(h.id = ca.mat_hypertable_id)
WHERE user_view_name = 'mat_with_test'
\gset

\set ON_ERROR_STOP 0
-- triggers not allowed on  continuous aggregate
CREATE OR REPLACE FUNCTION not_allowed() RETURNS trigger AS $$
BEGIN
  RETURN NEW;
END; $$ LANGUAGE plpgsql;

CREATE TRIGGER not_allowed_trigger INSTEAD OF INSERT ON mat_with_test
FOR EACH ROW EXECUTE FUNCTION not_allowed();

ALTER MATERIALIZED VIEW mat_with_test SET(timescaledb.create_group_indexes = 'false');
ALTER MATERIALIZED VIEW mat_with_test SET(timescaledb.create_group_indexes = 'true');
ALTER MATERIALIZED VIEW mat_with_test ALTER timec DROP default;
\set ON_ERROR_STOP 1
\set VERBOSITY terse

DROP TABLE conditions CASCADE;

--test WITH using a hypertable with an integer time dimension
CREATE TABLE conditions (
      timec       SMALLINT       NOT NULL,
      location    TEXT              NOT NULL,
      temperature DOUBLE PRECISION  NULL,
      humidity    DOUBLE PRECISION  NULL,
      lowp        double precision NULL,
      highp       double precision null,
      allnull     double precision null
    );

select table_name from create_hypertable( 'conditions', 'timec', chunk_time_interval=> 100);
CREATE OR REPLACE FUNCTION integer_now_test_s() returns smallint LANGUAGE SQL STABLE as $$ SELECT coalesce(max(timec), 0)::smallint FROM conditions $$;
SELECT set_integer_now_func('conditions', 'integer_now_test_s');

\set ON_ERROR_STOP 0
create materialized view mat_with_test( timec, minl, sumt , sumh)
WITH (timescaledb.continuous, timescaledb.materialized_only=false)
as
select time_bucket(100, timec), min(location), sum(temperature),sum(humidity)
from conditions
group by time_bucket(100, timec) WITH NO DATA;

create materialized view mat_with_test( timec, minl, sumt , sumh)
WITH (timescaledb.continuous, timescaledb.materialized_only=false)
as
select time_bucket(100, timec), min(location), sum(temperature),sum(humidity)
from conditions
group by time_bucket(100, timec) WITH NO DATA;

ALTER TABLE conditions ALTER timec type int;

create materialized view mat_with_test( timec, minl, sumt , sumh)
WITH (timescaledb.continuous, timescaledb.materialized_only=false)
as
select time_bucket(100, timec), min(location), sum(temperature),sum(humidity)
from conditions
group by time_bucket(100, timec) WITH NO DATA;

\set ON_ERROR_STOP 1
DROP TABLE conditions cascade;

CREATE TABLE conditions (
      timec       BIGINT       NOT NULL,
      location    TEXT              NOT NULL,
      temperature DOUBLE PRECISION  NULL,
      humidity    DOUBLE PRECISION  NULL,
      lowp        double precision NULL,
      highp       double precision null,
      allnull     double precision null
    );

select table_name from create_hypertable( 'conditions', 'timec', chunk_time_interval=> 100);
CREATE OR REPLACE FUNCTION integer_now_test_b() returns bigint LANGUAGE SQL STABLE as $$ SELECT coalesce(max(timec), 0)::bigint FROM conditions $$;
SELECT set_integer_now_func('conditions', 'integer_now_test_b');

create materialized view mat_with_test( timec, minl, sumt , sumh)
WITH (timescaledb.continuous, timescaledb.materialized_only=false)
as
select time_bucket(BIGINT '100', timec), min(location), sum(temperature),sum(humidity)
from conditions
group by 1 WITH NO DATA;

-- custom time partition functions are not supported with invalidations
CREATE FUNCTION text_part_func(TEXT) RETURNS BIGINT
    AS $$ SELECT length($1)::BIGINT $$
    LANGUAGE SQL IMMUTABLE;

CREATE TABLE text_time(time TEXT);
    SELECT create_hypertable('text_time', 'time', chunk_time_interval => 10, time_partitioning_func => 'text_part_func');

\set VERBOSITY default
\set ON_ERROR_STOP 0
CREATE MATERIALIZED VIEW text_view
    WITH (timescaledb.continuous, timescaledb.materialized_only=false)
    AS SELECT time_bucket('5', text_part_func(time)), COUNT(time)
        FROM text_time
        GROUP BY 1 WITH NO DATA;
\set ON_ERROR_STOP 1

-- Check that we get an error when mixing normal materialized views
-- and continuous aggregates.
CREATE MATERIALIZED VIEW normal_mat_view AS
SELECT time_bucket('5', text_part_func(time)), COUNT(time)
  FROM text_time
GROUP BY 1 WITH NO DATA;
\set VERBOSITY terse

\set ON_ERROR_STOP 0
DROP MATERIALIZED VIEW normal_mat_view, mat_with_test;
\set ON_ERROR_STOP 1

DROP TABLE text_time CASCADE;

CREATE TABLE measurements (time TIMESTAMPTZ NOT NULL, device INT, value FLOAT);
SELECT create_hypertable('measurements', 'time');

INSERT INTO measurements VALUES ('2019-03-04 13:30', 1, 1.3);

-- Add a continuous aggregate on the measurements table and a policy
-- to be able to test error cases for the add_job function.
CREATE MATERIALIZED VIEW measurements_summary WITH (timescaledb.continuous, timescaledb.materialized_only=false) AS
SELECT time_bucket('1 day', time), COUNT(time)
  FROM measurements
GROUP BY 1 WITH NO DATA;

-- First test that add_job checks the config. It is currently possible
-- to add non-custom jobs using the add_job function so we need to
-- test that the function actually checks the config parameters. These
-- should all generate errors, for different reasons...
\set ON_ERROR_STOP 0
-- ... this one because it is missing a field.
SELECT add_job(
       '_timescaledb_functions.policy_refresh_continuous_aggregate'::regproc,
       '1 hour'::interval,
       check_config => '_timescaledb_functions.policy_refresh_continuous_aggregate_check'::regproc,
       config => '{"end_offset": null, "start_offset": null}');
-- ... this one because it has a bad value for start_offset
SELECT add_job(
       '_timescaledb_functions.policy_refresh_continuous_aggregate'::regproc,
       '1 hour'::interval,
       check_config => '_timescaledb_functions.policy_refresh_continuous_aggregate_check'::regproc,
       config => '{"end_offset": null, "start_offset": "1 fortnight", "mat_hypertable_id": 11}');
-- ... this one because it has a bad value for end_offset
SELECT add_job(
       '_timescaledb_functions.policy_refresh_continuous_aggregate'::regproc,
       '1 hour'::interval,
       check_config => '_timescaledb_functions.policy_refresh_continuous_aggregate_check'::regproc,
       config => '{"end_offset": "chicken", "start_offset": null, "mat_hypertable_id": 11}');
\set ON_ERROR_STOP 1

SELECT add_continuous_aggregate_policy('measurements_summary', NULL, NULL, '1 h'::interval) AS job_id
\gset

\x on
SELECT * FROM _timescaledb_catalog.bgw_job WHERE id = :job_id;
\x off

-- These are all weird values for the parameters for the continuous
-- aggregate jobs and should generate an error. Since the config will
-- be replaced, we will also generate error for missing arguments.
\set ON_ERROR_STOP 0
SELECT alter_job(:job_id, config => '{"end_offset": "1 week", "start_offset": "2 fortnights"}');
SELECT alter_job(:job_id,
       config => '{"mat_hypertable_id": 11, "end_offset": "chicken", "start_offset": "1 fortnights"}');
SELECT alter_job(:job_id,
       config => '{"mat_hypertable_id": 11, "end_offset": "chicken", "start_offset": "1 week"}');
\set ON_ERROR_STOP 1

DROP TABLE measurements CASCADE;
DROP TABLE conditions CASCADE;

-- test handling of invalid mat_hypertable_id
create table i2980(time timestamptz not null);
select create_hypertable('i2980','time');
create materialized view i2980_cagg with (timescaledb.continuous, timescaledb.materialized_only=false) AS SELECT time_bucket('1h',time), avg(7) FROM i2980 GROUP BY 1;
select add_continuous_aggregate_policy('i2980_cagg',NULL,NULL,'4h') AS job_id \gset
\set ON_ERROR_STOP 0
select alter_job(:job_id,config:='{"end_offset": null, "start_offset": null, "mat_hypertable_id": 1000}');

--test creating continuous aggregate with compression enabled --
CREATE MATERIALIZED VIEW  i2980_cagg2 with (timescaledb.continuous, timescaledb.materialized_only=false, timescaledb.compress)
AS SELECT time_bucket('1h',time), avg(7) FROM i2980 GROUP BY 1;

--this one succeeds
CREATE MATERIALIZED VIEW  i2980_cagg2 with (timescaledb.continuous, timescaledb.materialized_only=false)
AS SELECT time_bucket('1h',time) as bucket, avg(7) FROM i2980 GROUP BY 1;

--now enable compression with invalid parameters
ALTER MATERIALIZED VIEW i2980_cagg2 SET ( timescaledb.compress,
timescaledb.compress_segmentby = 'bucket');

ALTER MATERIALIZED VIEW i2980_cagg2 SET ( timescaledb.compress,
timescaledb.compress_orderby = 'bucket');

--enable compression and test re-enabling compression
ALTER MATERIALIZED VIEW i2980_cagg2 SET ( timescaledb.compress);
insert into i2980 select now();
call refresh_continuous_aggregate('i2980_cagg2', NULL, NULL);
SELECT compress_chunk(ch) FROM show_chunks('i2980_cagg2') ch;
ALTER MATERIALIZED VIEW i2980_cagg2 SET ( timescaledb.compress = 'false');
ALTER MATERIALIZED VIEW i2980_cagg2 SET ( timescaledb.compress = 'true');
ALTER MATERIALIZED VIEW i2980_cagg2 SET ( timescaledb.compress, timescaledb.compress_segmentby = 'bucket');

--Errors with compression policy on caggs--
select add_continuous_aggregate_policy('i2980_cagg2', interval '10 day', interval '2 day' ,'4h') AS job_id ;
SELECT add_compression_policy('i2980_cagg', '8 day'::interval);
ALTER MATERIALIZED VIEW i2980_cagg SET ( timescaledb.compress );

SELECT add_continuous_aggregate_policy('i2980_cagg2', '10 day'::interval, '6 day'::interval);
SELECT add_compression_policy('i2980_cagg2', '3'::integer);
SELECT add_compression_policy('i2980_cagg2', 13::integer);

SELECT materialization_hypertable_schema || '.' || materialization_hypertable_name AS "MAT_TABLE_NAME"
FROM timescaledb_information.continuous_aggregates
WHERE view_name = 'i2980_cagg2'
\gset
SELECT add_compression_policy( :'MAT_TABLE_NAME', 13::integer);

--TEST compressing cagg chunks without enabling compression
SELECT count(*) FROM (select decompress_chunk(ch) FROM show_chunks('i2980_cagg2') ch ) q;
ALTER MATERIALIZED VIEW i2980_cagg2 SET (timescaledb.compress = 'false');
SELECT compress_chunk(ch) FROM show_chunks('i2980_cagg2') ch;

-- test error handling when trying to create cagg on internal hypertable
CREATE TABLE comp_ht_test(time timestamptz NOT NULL);
SELECT table_name FROM create_hypertable('comp_ht_test','time');
ALTER TABLE comp_ht_test SET (timescaledb.compress);

--TEST ht + cagg, do not enable compression on ht and try to compress chunk on ht.
--Check error handling for this case
SELECT compress_chunk(ch) FROM show_chunks('i2980') ch;

-- cagg on normal view should error out
CREATE VIEW v1 AS SELECT now() AS time;
CREATE MATERIALIZED VIEW cagg1 WITH (timescaledb.continuous, timescaledb.materialized_only=false) AS SELECT time_bucket('1h',time) FROM v1 GROUP BY 1;

-- cagg on normal view should error out
CREATE MATERIALIZED VIEW matv1 AS SELECT now() AS time;
CREATE MATERIALIZED VIEW cagg1 WITH (timescaledb.continuous, timescaledb.materialized_only=false) AS SELECT time_bucket('1h',time) FROM matv1 GROUP BY 1;

-- No FROM clause in CAGG definition
CREATE MATERIALIZED VIEW cagg1 with (timescaledb.continuous, timescaledb.materialized_only=false) AS SELECT 1 GROUP BY 1 WITH NO DATA;

-- non-positive bucket width on integer-typed hypertable
CREATE TABLE int_ht(timec bigint NOT NULL, val float);
SELECT create_hypertable('int_ht', 'timec', chunk_time_interval => 1000000);
CREATE OR REPLACE FUNCTION int_ht_now() RETURNS bigint LANGUAGE SQL STABLE AS $$ SELECT 0::bigint $$;
SELECT set_integer_now_func('int_ht', 'int_ht_now');

CREATE MATERIALIZED VIEW mat_neg_int WITH (timescaledb.continuous)
AS
SELECT time_bucket(-100::bigint, timec), avg(val)
FROM int_ht
GROUP BY 1
WITH NO DATA;

CREATE MATERIALIZED VIEW mat_zero_int WITH (timescaledb.continuous)
AS
SELECT time_bucket(0::bigint, timec), avg(val)
FROM int_ht
GROUP BY 1
WITH NO DATA;

-- time bucket arguments that are no longer immutable are rejected
CREATE FUNCTION bucket_width_fn() RETURNS interval LANGUAGE plpgsql IMMUTABLE AS $$ BEGIN RETURN '1 day'::interval; END $$;
CREATE FUNCTION bucket_origin_fn() RETURNS timestamptz LANGUAGE plpgsql IMMUTABLE AS $$ BEGIN RETURN '2000-01-03 00:00:00+00'::timestamptz; END $$;
CREATE TABLE volatile_bucket(time timestamptz NOT NULL, value int);
SELECT create_hypertable('volatile_bucket', 'time');
INSERT INTO volatile_bucket VALUES ('2020-01-01 00:00:00+00', 1);
CREATE MATERIALIZED VIEW volatile_width_cagg WITH (timescaledb.continuous) AS
    SELECT time_bucket(bucket_width_fn(), time) AS bucket, sum(value) FROM volatile_bucket GROUP BY 1 WITH NO DATA;
CREATE MATERIALIZED VIEW volatile_origin_cagg WITH (timescaledb.continuous) AS
    SELECT time_bucket('1 day', time, bucket_origin_fn()) AS bucket, sum(value) FROM volatile_bucket GROUP BY 1 WITH NO DATA;
CREATE MATERIALIZED VIEW immutable_bucket_cagg WITH (timescaledb.continuous) AS
    SELECT time_bucket('1 day', time) AS bucket, sum(value) FROM volatile_bucket GROUP BY 1 WITH NO DATA;
ALTER FUNCTION bucket_width_fn() STABLE;
ALTER FUNCTION bucket_origin_fn() STABLE;
\set ON_ERROR_STOP 0
CALL refresh_continuous_aggregate('volatile_width_cagg', NULL, NULL);
CALL refresh_continuous_aggregate('volatile_origin_cagg', NULL, NULL);
-- refresh of a cagg with immutable arguments fails too while the other caggs exist
CALL refresh_continuous_aggregate('immutable_bucket_cagg', NULL, NULL);
\set ON_ERROR_STOP 1
DROP MATERIALIZED VIEW volatile_width_cagg;
DROP MATERIALIZED VIEW volatile_origin_cagg;
CALL refresh_continuous_aggregate('immutable_bucket_cagg', NULL, NULL);
SELECT * FROM immutable_bucket_cagg;
DROP MATERIALIZED VIEW immutable_bucket_cagg;

-- continuous aggregates cannot be created in a temporary schema
CREATE TABLE temp_schema_ht(time timestamptz NOT NULL, value int);
SELECT table_name FROM create_hypertable('temp_schema_ht', 'time');
\set ON_ERROR_STOP 0
CREATE MATERIALIZED VIEW pg_temp.temp_schema_cagg WITH (timescaledb.continuous) AS
    SELECT time_bucket('1 day', time) AS bucket, sum(value) FROM temp_schema_ht GROUP BY 1 WITH NO DATA;
SET search_path = pg_temp, public;
CREATE MATERIALIZED VIEW temp_schema_cagg WITH (timescaledb.continuous) AS
    SELECT time_bucket('1 day', time) AS bucket, sum(value) FROM temp_schema_ht GROUP BY 1 WITH NO DATA;
RESET search_path;
\set ON_ERROR_STOP 1
SELECT count(*) FROM _timescaledb_catalog.continuous_agg WHERE user_view_name = 'temp_schema_cagg';
DROP TABLE temp_schema_ht;

-- catalog rows cannot point at a temporary view
\c :TEST_DBNAME :ROLE_SUPERUSER
CREATE TABLE temp_row_ht(time timestamptz NOT NULL, value int);
SELECT table_name FROM create_hypertable('temp_row_ht', 'time');
CREATE MATERIALIZED VIEW temp_row_cagg WITH (timescaledb.continuous) AS
    SELECT time_bucket('1 day', time) AS bucket, sum(value) AS v FROM temp_row_ht GROUP BY 1 WITH NO DATA;
CREATE TEMP VIEW temp_row_view AS SELECT * FROM temp_row_cagg;
\set ON_ERROR_STOP 0
UPDATE _timescaledb_catalog.continuous_agg
   SET user_view_schema = (SELECT nspname FROM pg_namespace WHERE oid = pg_my_temp_schema()),
       user_view_name = 'temp_row_view'
 WHERE user_view_name = 'temp_row_cagg';
\set ON_ERROR_STOP 1
DROP MATERIALIZED VIEW temp_row_cagg CASCADE;

-- switching to materialized-only fails on a view that is not a real-time cagg view
\c :TEST_DBNAME :ROLE_SUPERUSER
ALTER TABLE _timescaledb_catalog.continuous_agg DROP CONSTRAINT continuous_agg_check;
CREATE TABLE stale_ht(time timestamptz NOT NULL, value int);
SELECT table_name FROM create_hypertable('stale_ht', 'time');
CREATE MATERIALIZED VIEW stale_cagg WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
    SELECT time_bucket('1 day', time) AS bucket, sum(value) AS v FROM stale_ht GROUP BY 1 WITH NO DATA;
CREATE VIEW stale_view AS SELECT now() AS bucket, 1 AS v;
UPDATE _timescaledb_catalog.continuous_agg SET user_view_name = 'stale_view' WHERE user_view_name = 'stale_cagg';
\set ON_ERROR_STOP 0
ALTER MATERIALIZED VIEW stale_view SET (timescaledb.materialized_only = true);
\set ON_ERROR_STOP 1

-- a table under the user view name of a cagg is not handled as that cagg
CREATE TABLE stale_tbl(bucket timestamptz, v int);
UPDATE _timescaledb_catalog.continuous_agg SET user_view_name = 'stale_tbl' WHERE user_view_name = 'stale_view';
\set ON_ERROR_STOP 0
ALTER MATERIALIZED VIEW stale_tbl SET (timescaledb.materialized_only = true);
CALL refresh_continuous_aggregate('stale_tbl', NULL, NULL);
\set ON_ERROR_STOP 1

-- sort pushdown skips a real-time cagg whose view definition was replaced
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
CREATE TABLE pushdown_ht(time timestamptz NOT NULL, value int);
SELECT table_name FROM create_hypertable('pushdown_ht', 'time');
INSERT INTO pushdown_ht VALUES ('2025-01-01 00:00+00', 1), ('2025-01-02 00:00+00', 2);
CREATE MATERIALIZED VIEW pushdown_cagg WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
    SELECT time_bucket('1 day', time) AS bucket, sum(value) AS v FROM pushdown_ht GROUP BY 1 WITH NO DATA;
CREATE TABLE pushdown_t1(bucket timestamptz, v bigint);
CREATE TABLE pushdown_t2(bucket timestamptz, v bigint);
INSERT INTO pushdown_t1 VALUES ('2025-01-02 00:00+00', 2), ('2025-01-01 00:00+00', 1);
INSERT INTO pushdown_t2 VALUES ('2025-01-01 00:00+00', 1);

-- two plain relations in the view
CREATE OR REPLACE VIEW pushdown_cagg AS SELECT a.bucket, a.v FROM pushdown_t1 a, pushdown_t2 b;
SELECT * FROM pushdown_cagg ORDER BY bucket;

-- UNION ALL without GROUP BY in the second branch
CREATE OR REPLACE VIEW pushdown_cagg AS
    SELECT bucket, v FROM pushdown_t1 UNION ALL SELECT bucket, v FROM pushdown_t2;
SELECT * FROM pushdown_cagg ORDER BY bucket;

-- UNION ALL with a time column type that differs from the view column
CREATE OR REPLACE VIEW pushdown_cagg AS
    SELECT bucket::timestamp, v FROM pushdown_t1
    UNION ALL SELECT bucket, sum(v)::bigint FROM pushdown_t2 GROUP BY 1;
SELECT * FROM pushdown_cagg ORDER BY bucket;

-- UNION instead of UNION ALL
CREATE OR REPLACE VIEW pushdown_cagg AS
    SELECT bucket, v FROM pushdown_t1
    UNION SELECT bucket, sum(v)::bigint FROM pushdown_t2 GROUP BY 1;
SELECT * FROM pushdown_cagg ORDER BY bucket;

-- ORDER BY in the first branch giving another column the same sort ref
CREATE TABLE pushdown_dev_ht(time timestamptz NOT NULL, dev int, value int);
SELECT table_name FROM create_hypertable('pushdown_dev_ht', 'time');
CREATE MATERIALIZED VIEW pushdown_dev_cagg WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
    SELECT dev, time_bucket('1 day', time) AS bucket, sum(value) AS v FROM pushdown_dev_ht GROUP BY dev, bucket WITH NO DATA;
CREATE TABLE pushdown_dev_t(dev int, bucket timestamptz, v bigint);
INSERT INTO pushdown_dev_t VALUES (2, '2025-01-01 00:00+00', 1), (1, '2025-01-02 00:00+00', 2);
CREATE OR REPLACE VIEW pushdown_dev_cagg AS
    (SELECT dev, bucket, v FROM pushdown_dev_t ORDER BY dev)
    UNION ALL SELECT dev, bucket, sum(v)::bigint FROM pushdown_dev_t GROUP BY bucket, dev;
SELECT * FROM pushdown_dev_cagg ORDER BY bucket;
