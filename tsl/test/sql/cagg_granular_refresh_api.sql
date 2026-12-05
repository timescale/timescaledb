-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

SET timezone TO 'UTC';
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER

-- Helper to inspect the granular refresh configuration of a hypertable.
\set GRC 'SELECT * FROM timescaledb_information.hypertable_granular_refresh_settings WHERE hypertable_name = '

----------------------------------------------------------------------
-- ALTER TABLE <hypertable> SET (timescaledb.cagg_granular_refresh_*)
----------------------------------------------------------------------

CREATE TABLE metrics (time timestamptz NOT NULL, device_id integer, value float8);
SELECT create_hypertable('metrics', 'time', chunk_time_interval => '1 day'::interval);

-- Not configured by default
:GRC 'metrics';

\set ON_ERROR_STOP 0
\set VERBOSITY default
-- Error: the granular_refresh_* options change a configuration that is already
-- stored, so on their own they do not enable granular refresh.
ALTER TABLE metrics SET (timescaledb.cagg_granular_refresh_column = 'device_id');
ALTER TABLE metrics SET (timescaledb.cagg_granular_refresh_start_offset = '2 months 30 days');
ALTER TABLE metrics SET (
    timescaledb.cagg_granular_refresh_column = 'device_id',
    timescaledb.cagg_granular_refresh_start_offset = '2 months 30 days'
);
-- Error: enabling takes all four options together.
ALTER TABLE metrics SET (timescaledb.cagg_enable_granular_refresh = true);
ALTER TABLE metrics SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'device_id'
);
ALTER TABLE metrics SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'device_id',
    timescaledb.cagg_granular_refresh_start_offset = '2 months 30 days'
);
-- Error: disabling takes no other option.
ALTER TABLE metrics SET (
    timescaledb.cagg_enable_granular_refresh = false,
    timescaledb.cagg_granular_refresh_start_offset = '2 months 30 days'
);
\set VERBOSITY terse
-- Error: column does not exist.
ALTER TABLE metrics SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'does_not_exist',
    timescaledb.cagg_granular_refresh_start_offset = '2 months 30 days',
    timescaledb.cagg_granular_refresh_end_offset = '5 days'
);
-- Error: system columns are not user columns, so they are reported as not existing.
ALTER TABLE metrics SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'tableoid',
    timescaledb.cagg_granular_refresh_start_offset = '2 months 30 days',
    timescaledb.cagg_granular_refresh_end_offset = '5 days'
);
-- Error: column type is not supported (must be timestamp, date, integer, UUID
-- or a string type).
ALTER TABLE metrics SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'value',
    timescaledb.cagg_granular_refresh_start_offset = '2 months 30 days',
    timescaledb.cagg_granular_refresh_end_offset = '5 days'
);
-- Error: the column cannot be empty (disabling is not supported).
ALTER TABLE metrics SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = '',
    timescaledb.cagg_granular_refresh_start_offset = '2 months 30 days',
    timescaledb.cagg_granular_refresh_end_offset = '5 days'
);
-- Error: start_offset must be greater than end_offset.
ALTER TABLE metrics SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'device_id',
    timescaledb.cagg_granular_refresh_start_offset = '5 days',
    timescaledb.cagg_granular_refresh_end_offset = '2 months 30 days'
);
-- Error: offsets must not be negative.
ALTER TABLE metrics SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'device_id',
    timescaledb.cagg_granular_refresh_start_offset = '-2 months 30 days',
    timescaledb.cagg_granular_refresh_end_offset = '5 days'
);
ALTER TABLE metrics SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'device_id',
    timescaledb.cagg_granular_refresh_start_offset = '2 months 30 days',
    timescaledb.cagg_granular_refresh_end_offset = '-5 days'
);
-- Error: NULL is not a valid offset value.
ALTER TABLE metrics SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'device_id',
    timescaledb.cagg_granular_refresh_start_offset = NULL,
    timescaledb.cagg_granular_refresh_end_offset = '5 days'
);
ALTER TABLE metrics SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'device_id',
    timescaledb.cagg_granular_refresh_start_offset = '2 months 30 days',
    timescaledb.cagg_granular_refresh_end_offset = NULL
);
-- Error: timescaledb options only apply to hypertables.
CREATE TABLE plain_table (time timestamptz NOT NULL, device_id integer);
ALTER TABLE plain_table SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'device_id',
    timescaledb.cagg_granular_refresh_start_offset = '2 months 30 days',
    timescaledb.cagg_granular_refresh_end_offset = '5 days'
);
\set ON_ERROR_STOP 1
DROP TABLE plain_table;

-- Nothing was configured by the failed attempts.
:GRC 'metrics';

-- Enable granular refresh: the column and the late-arrival window.
ALTER TABLE metrics SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'device_id',
    timescaledb.cagg_granular_refresh_start_offset = '2 months 30 days',
    timescaledb.cagg_granular_refresh_end_offset = '5 days'
);
:GRC 'metrics';

-- Once configured, the offsets can be changed, either both at once
-- or separately.

--Both at once
ALTER TABLE metrics SET (
    timescaledb.cagg_granular_refresh_start_offset = '30 days',
    timescaledb.cagg_granular_refresh_end_offset = '1 day'
);
:GRC 'metrics';

-- The start offset alone; the end offset keeps its stored value.
ALTER TABLE metrics SET (timescaledb.cagg_granular_refresh_start_offset = '20 days');
:GRC 'metrics';

-- The end offset alone; the start offset keeps its stored value.
ALTER TABLE metrics SET (timescaledb.cagg_granular_refresh_end_offset = '2 days');
:GRC 'metrics';

-- Repeating the column it already has is accepted, so the whole configuration
-- can be restated with one offset changed.
ALTER TABLE metrics SET (
    timescaledb.cagg_granular_refresh_column = 'device_id',
    timescaledb.cagg_granular_refresh_start_offset = '25 days',
    timescaledb.cagg_granular_refresh_end_offset = '2 days'
);
:GRC 'metrics';

-- Setting the column to the same value as the current one is accepted as
-- a no-op.
ALTER TABLE metrics SET (timescaledb.cagg_granular_refresh_column = 'device_id');
:GRC 'metrics';

\set ON_ERROR_STOP 0
\set VERBOSITY default
-- Error: a new offset is checked against the stored one, so setting the start
-- offset alone below the stored end offset is rejected.
ALTER TABLE metrics SET (timescaledb.cagg_granular_refresh_start_offset = '1 day');

-- Error: and the same from the other side -- an end offset equal to the stored
-- start offset leaves an empty window.
ALTER TABLE metrics SET (timescaledb.cagg_granular_refresh_end_offset = '25 days');

-- Error: the column cannot be changed.
ALTER TABLE metrics SET (timescaledb.cagg_granular_refresh_column = 'value');

-- Error: Cannot change the column to an empty string.
ALTER TABLE metrics SET (timescaledb.cagg_granular_refresh_column = '');

-- Error: a rejected update leaves the stored offsets untouched, so this one
-- still fails against the same stored end offset.
ALTER TABLE metrics SET (timescaledb.cagg_granular_refresh_start_offset = '1 day');

-- Error: a different column is rejected in a whole statement too, and the
-- offsets alongside it are not applied either.
ALTER TABLE metrics SET (
    timescaledb.cagg_granular_refresh_column = 'value',
    timescaledb.cagg_granular_refresh_start_offset = '20 days',
    timescaledb.cagg_granular_refresh_end_offset = '2 days'
);

\set VERBOSITY terse
\set ON_ERROR_STOP 1
-- None of the failed attempts changed anything.
:GRC 'metrics';

-- Error: once configured, ALTER subcommands on the tracking column
-- are restricted: ALTER...TYPE, RENAME, and DROP are blocked.
-- Unlike a column referenced by an existing continuous aggregate's view,
-- there is no pg_depend entry blocking this on its own when no continuous
-- aggregate has been created yet.
\set ON_ERROR_STOP 0
ALTER TABLE metrics ALTER COLUMN device_id TYPE bigint;
ALTER TABLE metrics RENAME COLUMN device_id TO device_id_renamed;
ALTER TABLE metrics DROP COLUMN device_id;
\set ON_ERROR_STOP 1
:GRC 'metrics';

-- Other ALTER COLUMN subcommands are not restricted
ALTER TABLE metrics ALTER COLUMN device_id SET NOT NULL;
ALTER TABLE metrics ALTER COLUMN device_id DROP NOT NULL;

-- Unrelated columns on the same hypertable remain fully alterable.
ALTER TABLE metrics ALTER COLUMN value TYPE numeric;
ALTER TABLE metrics RENAME COLUMN value TO reading;
ALTER TABLE metrics DROP COLUMN reading;

-- Integer-time hypertable: offsets are interpreted as integers.
CREATE TABLE metrics_int (time bigint NOT NULL, sensor integer, value float8);
SELECT create_hypertable('metrics_int', 'time', chunk_time_interval => 100000);
\set ON_ERROR_STOP 0
-- Error: offsets must not be negative.
ALTER TABLE metrics_int SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'sensor',
    timescaledb.cagg_granular_refresh_start_offset = 50000,
    timescaledb.cagg_granular_refresh_end_offset = -1000
);
-- Error: NULL is not a valid offset value.
ALTER TABLE metrics_int SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'sensor',
    timescaledb.cagg_granular_refresh_start_offset = NULL,
    timescaledb.cagg_granular_refresh_end_offset = 1000
);
ALTER TABLE metrics_int SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'sensor',
    timescaledb.cagg_granular_refresh_start_offset = 50000,
    timescaledb.cagg_granular_refresh_end_offset = NULL
);
ALTER TABLE metrics_int SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'sensor',
    timescaledb.cagg_granular_refresh_start_offset = 50000,
    timescaledb.cagg_granular_refresh_end_offset = 1000
);
:GRC 'metrics_int';

-- Test for integer offsets updates
ALTER TABLE metrics_int SET (timescaledb.cagg_granular_refresh_end_offset = 2000);
:GRC 'metrics_int';
ALTER TABLE metrics_int SET (timescaledb.cagg_granular_refresh_start_offset = 40000);
:GRC 'metrics_int';
-- Error: checked against the stored end offset, which is now 2000.
ALTER TABLE metrics_int SET (timescaledb.cagg_granular_refresh_start_offset = 1000);
:GRC 'metrics_int';

DROP TABLE metrics_int;
DROP TABLE metrics;

----------------------------------------------------------------------
-- ALTER MATERIALIZED VIEW <cagg> SET (timescaledb.enable_granular_refresh)
----------------------------------------------------------------------

CREATE TABLE sensors (time timestamptz NOT NULL, sensor_id integer, temp float8);
SELECT create_hypertable('sensors', 'time', chunk_time_interval => '1 day'::interval);

CREATE MATERIALIZED VIEW sensors_hourly
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 hour', time) AS bucket, sensor_id, avg(temp) AS avg_temp
FROM sensors
GROUP BY bucket, sensor_id
WITH NO DATA;

\set GRE 'SELECT view_name, granular_refresh_enabled FROM timescaledb_information.continuous_aggregates WHERE view_name = '

-- Disabled by default.
:GRE 'sensors_hourly';

\set ON_ERROR_STOP 0
-- Error: the option is not supported in CREATE MATERIALIZED VIEW, regardless
-- of the value.
CREATE MATERIALIZED VIEW sensors_hourly_oncreate
WITH (timescaledb.continuous, timescaledb.enable_granular_refresh = true) AS
SELECT time_bucket('1 hour', time) AS bucket, sensor_id, avg(temp) AS avg_temp
FROM sensors
GROUP BY bucket, sensor_id
WITH NO DATA;
CREATE MATERIALIZED VIEW sensors_hourly_oncreate
WITH (timescaledb.continuous, timescaledb.enable_granular_refresh = false) AS
SELECT time_bucket('1 hour', time) AS bucket, sensor_id, avg(temp) AS avg_temp
FROM sensors
GROUP BY bucket, sensor_id
WITH NO DATA;
-- Error: the raw hypertable has no granular refresh configuration yet.
ALTER MATERIALIZED VIEW sensors_hourly SET (timescaledb.enable_granular_refresh = true);
\set ON_ERROR_STOP 1

-- Configure granular refresh on the raw hypertable, then enable it on the cagg.
ALTER TABLE sensors SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'sensor_id',
    timescaledb.cagg_granular_refresh_start_offset = '2 months 30 days',
    timescaledb.cagg_granular_refresh_end_offset = '5 days'
);
ALTER MATERIALIZED VIEW sensors_hourly SET (timescaledb.enable_granular_refresh = true);
:GRE 'sensors_hourly';

-- Enabling again is a no-op, not an error.
ALTER MATERIALIZED VIEW sensors_hourly SET (timescaledb.enable_granular_refresh = true);
:GRE 'sensors_hourly';

-- Disabling flips the flag back; the hypertable configuration is left alone.
ALTER MATERIALIZED VIEW sensors_hourly SET (timescaledb.enable_granular_refresh = false);
:GRE 'sensors_hourly';
SELECT granular_refresh_column FROM _timescaledb_catalog.hypertable_cagg_settings
WHERE hypertable_id = (SELECT id FROM _timescaledb_catalog.hypertable WHERE table_name = 'sensors');

-- Disabling again is a no-op, not an error.
ALTER MATERIALIZED VIEW sensors_hourly SET (timescaledb.enable_granular_refresh = false);
:GRE 'sensors_hourly';

-- Re-enabling works.
ALTER MATERIALIZED VIEW sensors_hourly SET (timescaledb.enable_granular_refresh = true);
:GRE 'sensors_hourly';

-- Block renaming the column on the CAgg if it is a granular refresh column
\set ON_ERROR_STOP 0
ALTER MATERIALIZED VIEW sensors_hourly RENAME COLUMN sensor_id TO sensor_id_renamed;
\set ON_ERROR_STOP 1
SELECT attname FROM pg_attribute WHERE attrelid = 'sensors_hourly'::regclass
    AND attnum > 0 ORDER BY attnum;

-- Unrelated cagg columns remain renamable.
ALTER MATERIALIZED VIEW sensors_hourly RENAME COLUMN avg_temp TO mean_temp;
SELECT attname FROM pg_attribute WHERE attrelid = 'sensors_hourly'::regclass
    AND attnum > 0 ORDER BY attnum;

DROP MATERIALIZED VIEW sensors_hourly;
DROP TABLE sensors;

-- Error: the granular refresh column must be one of the cagg's grouping columns.
CREATE TABLE readings (time timestamptz NOT NULL, sensor_id integer, location text, temp float8);
SELECT create_hypertable('readings', 'time', chunk_time_interval => '1 day'::interval);
ALTER TABLE readings SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'sensor_id',
    timescaledb.cagg_granular_refresh_start_offset = '2 months 30 days',
    timescaledb.cagg_granular_refresh_end_offset = '5 days'
);

CREATE MATERIALIZED VIEW readings_by_location
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 hour', time) AS bucket, location, avg(temp) AS avg_temp
FROM readings
GROUP BY bucket, location
WITH NO DATA;

\set ON_ERROR_STOP 0
ALTER MATERIALIZED VIEW readings_by_location SET (timescaledb.enable_granular_refresh = true);
\set ON_ERROR_STOP 1
:GRE 'readings_by_location';

DROP MATERIALIZED VIEW readings_by_location;

-- Error: grouping by an expression over the granular refresh column, aliased to
-- the column's name, is not grouping by the column itself.
CREATE MATERIALIZED VIEW readings_by_sensor_expr
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 hour', time) AS bucket, abs(sensor_id) AS sensor_id, avg(temp) AS avg_temp
FROM readings
GROUP BY bucket, abs(sensor_id)
WITH NO DATA;

\set ON_ERROR_STOP 0
ALTER MATERIALIZED VIEW readings_by_sensor_expr SET (timescaledb.enable_granular_refresh = true);
\set ON_ERROR_STOP 1
:GRE 'readings_by_sensor_expr';

DROP MATERIALIZED VIEW readings_by_sensor_expr;

-- Error: another hypertable column aliased to the granular refresh column's name.
CREATE MATERIALIZED VIEW readings_by_location_alias
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 hour', time) AS bucket, location AS sensor_id, avg(temp) AS avg_temp
FROM readings
GROUP BY bucket, location
WITH NO DATA;

\set ON_ERROR_STOP 0
ALTER MATERIALIZED VIEW readings_by_location_alias SET (timescaledb.enable_granular_refresh = true);
\set ON_ERROR_STOP 1
:GRE 'readings_by_location_alias';

DROP MATERIALIZED VIEW readings_by_location_alias;

-- Error: whole-row reference aliased to the granular refresh column's name.
CREATE MATERIALIZED VIEW readings_by_row
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 hour', time) AS bucket, readings AS sensor_id, avg(temp) AS avg_temp
FROM readings
GROUP BY bucket, readings
WITH NO DATA;

\set ON_ERROR_STOP 0
ALTER MATERIALIZED VIEW readings_by_row SET (timescaledb.enable_granular_refresh = true);
\set ON_ERROR_STOP 1
:GRE 'readings_by_row';

DROP MATERIALIZED VIEW readings_by_row;

-- Error: system column aliased to the granular refresh column's name.
CREATE MATERIALIZED VIEW readings_by_sys_col
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 hour', time) AS bucket, tableoid AS sensor_id, avg(temp) AS avg_temp
FROM readings
GROUP BY bucket, tableoid
WITH NO DATA;

\set ON_ERROR_STOP 0
ALTER MATERIALIZED VIEW readings_by_sys_col SET (timescaledb.enable_granular_refresh = true);
\set ON_ERROR_STOP 1
:GRE 'readings_by_sys_col';

DROP MATERIALIZED VIEW readings_by_sys_col;

-- Joins: the grouping column must come from the hypertable, not the joined table.
CREATE TABLE sensor_info (sensor_id bigint PRIMARY KEY, location text);

-- Error: column of the joined table with the granular refresh column's name.
CREATE MATERIALIZED VIEW readings_join_info
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 hour', r.time) AS bucket, s.sensor_id, avg(r.temp) AS avg_temp
FROM readings r JOIN sensor_info s ON r.location = s.location
GROUP BY bucket, s.sensor_id
WITH NO DATA;

\set ON_ERROR_STOP 0
ALTER MATERIALIZED VIEW readings_join_info SET (timescaledb.enable_granular_refresh = true);
\set ON_ERROR_STOP 1
:GRE 'readings_join_info';

DROP MATERIALIZED VIEW readings_join_info;

-- Error: the merged USING column needs a cast of the hypertable column
-- (integer to bigint), so it is a join output column, not the hypertable column.
CREATE MATERIALIZED VIEW readings_join_using
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 hour', time) AS bucket, sensor_id, avg(temp) AS avg_temp
FROM readings LEFT JOIN sensor_info USING (sensor_id)
GROUP BY bucket, sensor_id
WITH NO DATA;

\set ON_ERROR_STOP 0
ALTER MATERIALIZED VIEW readings_join_using SET (timescaledb.enable_granular_refresh = true);
\set ON_ERROR_STOP 1
:GRE 'readings_join_using';

DROP MATERIALIZED VIEW readings_join_using;

-- The hypertable column of the join is accepted.
CREATE MATERIALIZED VIEW readings_join_raw
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 hour', r.time) AS bucket, r.sensor_id, avg(r.temp) AS avg_temp
FROM readings r JOIN sensor_info s ON r.location = s.location
GROUP BY bucket, r.sensor_id
WITH NO DATA;

ALTER MATERIALIZED VIEW readings_join_raw SET (timescaledb.enable_granular_refresh = true);
:GRE 'readings_join_raw';

DROP MATERIALIZED VIEW readings_join_raw;
DROP TABLE sensor_info;
DROP TABLE readings;

-- Error: only one cagg per hypertable can enable granular refresh
CREATE TABLE devices (time timestamptz NOT NULL, device_id integer, value float8);
SELECT create_hypertable('devices', 'time', chunk_time_interval => '1 day'::interval);
ALTER TABLE devices SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'device_id',
    timescaledb.cagg_granular_refresh_start_offset = '2 months 30 days',
    timescaledb.cagg_granular_refresh_end_offset = '5 days'
);

CREATE MATERIALIZED VIEW devices_hourly
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 hour', time) AS bucket, device_id, avg(value) AS avg_value
FROM devices
GROUP BY bucket, device_id
WITH NO DATA;

CREATE MATERIALIZED VIEW devices_daily
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 day', time) AS bucket, device_id, avg(value) AS avg_value
FROM devices
GROUP BY bucket, device_id
WITH NO DATA;

ALTER MATERIALIZED VIEW devices_hourly SET (timescaledb.enable_granular_refresh = true);

\set ON_ERROR_STOP 0
ALTER MATERIALIZED VIEW devices_daily SET (timescaledb.enable_granular_refresh = true);
\set ON_ERROR_STOP 1
:GRE 'devices_hourly';
:GRE 'devices_daily';

-- Dropping the first one frees the hypertable, so the second can enable it.
DROP MATERIALIZED VIEW devices_hourly;
ALTER MATERIALIZED VIEW devices_daily SET (timescaledb.enable_granular_refresh = true);
:GRE 'devices_daily';

DROP MATERIALIZED VIEW devices_daily;
DROP TABLE devices;

-- Error: timestamp and timestamptz not supported as granular refresh column types
CREATE TABLE events (time timestamptz NOT NULL, event_time timestamp, value float8);
SELECT create_hypertable('events', 'time', chunk_time_interval => '1 day'::interval);

\set ON_ERROR_STOP 0
ALTER TABLE events SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'event_time',
    timescaledb.cagg_granular_refresh_start_offset = '2 months 30 days',
    timescaledb.cagg_granular_refresh_end_offset = '5 days'
);
\set ON_ERROR_STOP 1
:GRC 'events';

DROP TABLE events;

-- Error: character(n) wider than the tenant key limit.  char(n) blank-pads every
-- value to exactly n bytes regardless of the value's own length, so for n over
-- the 64 byte key limit no tenant is ever storable and tracking could never
-- engage.  Rejected up front rather than silently never working.
CREATE TABLE char_widths (time timestamptz NOT NULL, wide char(100), over char(65),
                          at_limit char(64), unpadded varchar(100), value float8);
SELECT create_hypertable('char_widths', 'time', chunk_time_interval => '1 day'::interval);

\set ON_ERROR_STOP 0
ALTER TABLE char_widths SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'wide',
    timescaledb.cagg_granular_refresh_start_offset = '30 days',
    timescaledb.cagg_granular_refresh_end_offset = '1 day'
);
-- One byte over is still rejected.
ALTER TABLE char_widths SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'over',
    timescaledb.cagg_granular_refresh_start_offset = '30 days',
    timescaledb.cagg_granular_refresh_end_offset = '1 day'
);
\set ON_ERROR_STOP 1
:GRC 'char_widths';

-- varchar(n) of any declared width is accepted: it does not pad, so a key is
-- only oversized when a value actually is, which the tracker handles by falling
-- back at insert time.
CREATE TABLE vc_width (time timestamptz NOT NULL, sensor varchar(100), value float8);
SELECT create_hypertable('vc_width', 'time', chunk_time_interval => '1 day'::interval);
ALTER TABLE vc_width SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'sensor',
    timescaledb.cagg_granular_refresh_start_offset = '30 days',
    timescaledb.cagg_granular_refresh_end_offset = '1 day'
);
:GRC 'vc_width';

-- Exactly at the limit is accepted.
ALTER TABLE char_widths SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'at_limit',
    timescaledb.cagg_granular_refresh_start_offset = '30 days',
    timescaledb.cagg_granular_refresh_end_offset = '1 day'
);
:GRC 'char_widths';

DROP TABLE char_widths;
DROP TABLE vc_width;

----------------------------------------------------------------------
-- ALTER TABLE <hypertable> SET (timescaledb.cagg_enable_granular_refresh)
----------------------------------------------------------------------

CREATE TABLE meters (time timestamptz NOT NULL, meter_id integer, value float8);
SELECT create_hypertable('meters', 'time', chunk_time_interval => '1 day'::interval);

-- Disabling when nothing is configured is a no-op, not an error.
ALTER TABLE meters SET (timescaledb.cagg_enable_granular_refresh = false);
:GRC 'meters';

\set ON_ERROR_STOP 0
-- Error: enabling takes the whole configuration, so the flag on its own is
-- rejected.
ALTER TABLE meters SET (timescaledb.cagg_enable_granular_refresh = true);
-- Error: disabling takes no other option.
ALTER TABLE meters SET (
    timescaledb.cagg_enable_granular_refresh = false,
    timescaledb.cagg_granular_refresh_column = 'meter_id'
);
-- Error: timescaledb options only apply to hypertables.
CREATE TABLE plain_meters (time timestamptz NOT NULL, meter_id integer);
ALTER TABLE plain_meters SET (timescaledb.cagg_enable_granular_refresh = false);
\set ON_ERROR_STOP 1
DROP TABLE plain_meters;

-- None of the rejected statements stored anything.
:GRC 'meters';

ALTER TABLE meters SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'meter_id',
    timescaledb.cagg_granular_refresh_start_offset = '2 months 30 days',
    timescaledb.cagg_granular_refresh_end_offset = '5 days'
);
:GRC 'meters';

-- Enabling a hypertable that is already enabled is rejected regardless of
-- whether the other options are the same or different.
\set VERBOSITY default
\set ON_ERROR_STOP 0
-- The incompleteness check is done first so this gets the incompleteness error
-- instead of the already-enabled error.
ALTER TABLE meters SET (timescaledb.cagg_enable_granular_refresh = true);

-- The whole configuration restated unchanged.
ALTER TABLE meters SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'meter_id',
    timescaledb.cagg_granular_refresh_start_offset = '2 months 30 days',
    timescaledb.cagg_granular_refresh_end_offset = '5 days'
);
\set VERBOSITY terse
-- The whole configuration with different offsets
ALTER TABLE meters SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'meter_id',
    timescaledb.cagg_granular_refresh_start_offset = '60 days',
    timescaledb.cagg_granular_refresh_end_offset = '2 days'
);
-- Already enabled is reported ahead of a different column, which on its own
-- would be rejected as an attempt to change the column.
ALTER TABLE meters SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'value',
    timescaledb.cagg_granular_refresh_start_offset = '2 months 30 days',
    timescaledb.cagg_granular_refresh_end_offset = '5 days'
);
\set ON_ERROR_STOP 1
-- None of the rejected statements changed the stored configuration.
:GRC 'meters';

-- Disabling removes the configuration row.
ALTER TABLE meters SET (timescaledb.cagg_enable_granular_refresh = false);
:GRC 'meters';

-- Disabling again is a no-op.
ALTER TABLE meters SET (timescaledb.cagg_enable_granular_refresh = false);
:GRC 'meters';

-- The row really went: the settings can be configured again, and with
-- different values than before.
ALTER TABLE meters SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'meter_id',
    timescaledb.cagg_granular_refresh_start_offset = '30 days',
    timescaledb.cagg_granular_refresh_end_offset = '1 day'
);
:GRC 'meters';

-- A cagg still using the configuration blocks the disable.
CREATE MATERIALIZED VIEW meters_hourly
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 hour', time) AS bucket, meter_id, avg(value) AS avg_value
FROM meters
GROUP BY bucket, meter_id
WITH NO DATA;

ALTER MATERIALIZED VIEW meters_hourly SET (timescaledb.enable_granular_refresh = true);

\set ON_ERROR_STOP 0
ALTER TABLE meters SET (timescaledb.cagg_enable_granular_refresh = false);
\set ON_ERROR_STOP 1
:GRC 'meters';

-- Disabling the cagg first lets the hypertable be disabled.
ALTER MATERIALIZED VIEW meters_hourly SET (timescaledb.enable_granular_refresh = false);
ALTER TABLE meters SET (timescaledb.cagg_enable_granular_refresh = false);
:GRC 'meters';

-- With no hypertable configuration the cagg can no longer be enabled.
\set ON_ERROR_STOP 0
ALTER MATERIALIZED VIEW meters_hourly SET (timescaledb.enable_granular_refresh = true);
\set ON_ERROR_STOP 1
:GRE 'meters_hourly';

DROP MATERIALIZED VIEW meters_hourly;
DROP TABLE meters;

----------------------------------------------------------------------
-- TEST: Disabling and the tenant tracker's shared memory
--
-- Everything below must stay in ONE session: the backend caches its
-- resolved tracker pointer for its lifetime, and a reconnect would hide
-- exactly what these cases exercise.
----------------------------------------------------------------------

CREATE TABLE readings (time timestamptz NOT NULL, sensor_id integer, value float8);
SELECT create_hypertable('readings', 'time', chunk_time_interval => '1 day'::interval);
ALTER TABLE readings SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'sensor_id',
    timescaledb.cagg_granular_refresh_start_offset = '30 days',
    timescaledb.cagg_granular_refresh_end_offset = '0 days'
);

CREATE MATERIALIZED VIEW readings_hourly
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 hour', time) AS bucket, sensor_id, avg(value) AS avg_value
FROM readings
GROUP BY bucket, sensor_id
WITH NO DATA;

ALTER MATERIALIZED VIEW readings_hourly SET (timescaledb.enable_granular_refresh = true);

-- Resolve and cache this backend's handle to the tracker.
INSERT INTO readings VALUES (now(), 1, 1.0);

-- A rolled back disable must leave the configuration in place. The free of
-- the tracker's shared memory is also not freed
BEGIN;
ALTER MATERIALIZED VIEW readings_hourly SET (timescaledb.enable_granular_refresh = false);
ALTER TABLE readings SET (timescaledb.cagg_enable_granular_refresh = false);
ROLLBACK;
:GRC 'readings';
:GRE 'readings_hourly';

-- Tracking still works in this backend after the rollback.
INSERT INTO readings VALUES (now(), 2, 2.0);

-- Now commit a disable and configure again in the same backend. The commit
-- frees the tracker, so the cached handle must be dropped. The backend needs
-- to realloc the tracker now
ALTER MATERIALIZED VIEW readings_hourly SET (timescaledb.enable_granular_refresh = false);
ALTER TABLE readings SET (timescaledb.cagg_enable_granular_refresh = false);
:GRC 'readings';

ALTER TABLE readings SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'sensor_id',
    timescaledb.cagg_granular_refresh_start_offset = '30 days',
    timescaledb.cagg_granular_refresh_end_offset = '0 days'
);
ALTER MATERIALIZED VIEW readings_hourly SET (timescaledb.enable_granular_refresh = true);

INSERT INTO readings VALUES (now(), 3, 3.0);

CALL refresh_continuous_aggregate('readings_hourly', NULL, NULL);
SELECT count(*) FROM readings_hourly;

-- Dropping the hypertable releases its tracker as well, and that free is
-- deferred the same way, so a rolled back DROP TABLE leaves it alone.
BEGIN;
DROP TABLE readings CASCADE;
ROLLBACK;
:GRC 'readings';

-- Tracking still works in this backend after the rolled back drop.
INSERT INTO readings VALUES (now(), 4, 4.0);
CALL refresh_continuous_aggregate('readings_hourly', NULL, NULL);
SELECT count(*) FROM readings_hourly;

DROP MATERIALIZED VIEW readings_hourly;
DROP TABLE readings;
