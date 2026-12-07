-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

-- Regression test: granular refresh on hierarchical continuous
-- aggregates.

\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER

SET timezone TO 'UTC';

----------------------------------------------------------------------
-- Base hypertable + granular refresh + base cagg
----------------------------------------------------------------------

CREATE TABLE sensors (time timestamptz NOT NULL, sensor_id integer, temp float8);
SELECT create_hypertable('sensors', 'time', chunk_time_interval => '1 day'::interval);

ALTER TABLE sensors SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'sensor_id',
    timescaledb.cagg_granular_refresh_start_offset = '1 day',
    timescaledb.cagg_granular_refresh_end_offset = '1 hour'
);

CREATE MATERIALIZED VIEW sensors_hourly
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 hour', time) AS bucket, sensor_id, avg(temp) AS avg_temp
FROM sensors
GROUP BY bucket, sensor_id
WITH NO DATA;

ALTER MATERIALIZED VIEW sensors_hourly SET (timescaledb.enable_granular_refresh = true);

SELECT user_view_name, raw_hypertable_id, granular_refresh_enabled
FROM _timescaledb_catalog.continuous_agg
WHERE user_view_name = 'sensors_hourly';

----------------------------------------------------------------------
-- Locate the internal materialization hypertable backing sensors_hourly.
----------------------------------------------------------------------

SELECT format('%I.%I', h.schema_name, h.table_name) AS mat_ht_qualified, h.id AS mat_ht_id
FROM _timescaledb_catalog.continuous_agg ca
JOIN _timescaledb_catalog.hypertable h ON h.id = ca.mat_hypertable_id
WHERE ca.user_view_name = 'sensors_hourly' \gset

----------------------------------------------------------------------
-- Attempt to enable granular refresh directly on the materialization
-- hypertable. BLOCKED: ALTER TABLE is blocked if run on a
-- continuous aggregate's materialization hypertable.
----------------------------------------------------------------------

\set ON_ERROR_STOP 0
ALTER TABLE :mat_ht_qualified SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'sensor_id',
    timescaledb.cagg_granular_refresh_start_offset = '1 day',
    timescaledb.cagg_granular_refresh_end_offset = '1 hour'
);
\set ON_ERROR_STOP 1

----------------------------------------------------------------------
-- Attempt to enable granular refresh on a hierarchical CAgg
-- BLOCKED: Errors since it is not configured on the hypertable
----------------------------------------------------------------------

CREATE MATERIALIZED VIEW sensors_daily
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 day', bucket) AS bucket, sensor_id, count(avg_temp) AS avg_temp
FROM sensors_hourly
GROUP BY 1, 2
WITH NO DATA;

\set ON_ERROR_STOP 0
ALTER MATERIALIZED VIEW sensors_daily SET (timescaledb.enable_granular_refresh = true);
\set ON_ERROR_STOP 1

DROP MATERIALIZED VIEW sensors_daily;

----------------------------------------------------------------------
-- Granular refresh column checks on hierarchical CAggs. A hierarchical
-- CAgg reads from the parent's user view, so the granular refresh
-- column must be that view's column itself.
--
-- Granular refresh cannot be configured on a materialization hypertable
-- yet, so every case below currently fails with "granular refresh is not
-- configured on the hypertable", including the ones expected to succeed.
----------------------------------------------------------------------

\set GRE 'SELECT view_name, granular_refresh_enabled FROM timescaledb_information.continuous_aggregates WHERE view_name = '

-- Error: grouping by an expression over the granular refresh column,
-- aliased to the column's name, is not grouping by the column itself.
CREATE MATERIALIZED VIEW sensors_daily_expr
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 day', bucket) AS bucket, abs(sensor_id) AS sensor_id, count(avg_temp) AS cnt
FROM sensors_hourly
GROUP BY 1, abs(sensor_id)
WITH NO DATA;

\set ON_ERROR_STOP 0
ALTER MATERIALIZED VIEW sensors_daily_expr SET (timescaledb.enable_granular_refresh = true);
\set ON_ERROR_STOP 1
:GRE 'sensors_daily_expr';

DROP MATERIALIZED VIEW sensors_daily_expr;

-- Error: another parent view column aliased to the granular refresh
-- column's name.
CREATE MATERIALIZED VIEW sensors_daily_alias
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 day', bucket) AS bucket, avg_temp AS sensor_id, count(*) AS cnt
FROM sensors_hourly
GROUP BY 1, avg_temp
WITH NO DATA;

\set ON_ERROR_STOP 0
ALTER MATERIALIZED VIEW sensors_daily_alias SET (timescaledb.enable_granular_refresh = true);
\set ON_ERROR_STOP 1
:GRE 'sensors_daily_alias';

DROP MATERIALIZED VIEW sensors_daily_alias;

-- Error: the CAgg does not group by the granular refresh column.
CREATE MATERIALIZED VIEW sensors_daily_no_col
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 day', bucket) AS bucket, count(avg_temp) AS cnt
FROM sensors_hourly
GROUP BY 1
WITH NO DATA;

\set ON_ERROR_STOP 0
ALTER MATERIALIZED VIEW sensors_daily_no_col SET (timescaledb.enable_granular_refresh = true);
\set ON_ERROR_STOP 1
:GRE 'sensors_daily_no_col';

DROP MATERIALIZED VIEW sensors_daily_no_col;

-- Joins: the grouping column must come from the parent view, not the
-- joined table.
CREATE TABLE sensor_info (sensor_id integer PRIMARY KEY, location text);

-- Error: column of the joined table with the granular refresh column's name.
CREATE MATERIALIZED VIEW sensors_daily_join_info
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 day', h.bucket) AS bucket, s.sensor_id, count(h.avg_temp) AS cnt
FROM sensors_hourly h JOIN sensor_info s ON h.sensor_id = s.sensor_id
GROUP BY 1, s.sensor_id
WITH NO DATA;

\set ON_ERROR_STOP 0
ALTER MATERIALIZED VIEW sensors_daily_join_info SET (timescaledb.enable_granular_refresh = true);
\set ON_ERROR_STOP 1
:GRE 'sensors_daily_join_info';

DROP MATERIALIZED VIEW sensors_daily_join_info;

-- The parent view column of the join is accepted.
CREATE MATERIALIZED VIEW sensors_daily_join_parent
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 day', h.bucket) AS bucket, h.sensor_id, count(h.avg_temp) AS cnt
FROM sensors_hourly h JOIN sensor_info s ON h.sensor_id = s.sensor_id
GROUP BY 1, h.sensor_id
WITH NO DATA;

\set ON_ERROR_STOP 0
ALTER MATERIALIZED VIEW sensors_daily_join_parent SET (timescaledb.enable_granular_refresh = true);
\set ON_ERROR_STOP 1
:GRE 'sensors_daily_join_parent';

DROP MATERIALIZED VIEW sensors_daily_join_parent;
DROP TABLE sensor_info;

-- The parent view column itself is accepted.
CREATE MATERIALIZED VIEW sensors_daily
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 day', bucket) AS bucket, sensor_id, count(avg_temp) AS cnt
FROM sensors_hourly
GROUP BY 1, 2
WITH NO DATA;

\set ON_ERROR_STOP 0
ALTER MATERIALIZED VIEW sensors_daily SET (timescaledb.enable_granular_refresh = true);
\set ON_ERROR_STOP 1
:GRE 'sensors_daily';

DROP MATERIALIZED VIEW sensors_daily;
DROP MATERIALIZED VIEW sensors_hourly;
DROP TABLE sensors;
