-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

-- Report refresh statistics throughout.
SET timescaledb.cagg_refresh_stats_level TO summary;


-- Correctness when per-tenant tracking degrades to a full refresh.
--
-- The tracker is an optimization layered over the invalidation log: an
-- overflowed generation, an unstorable tenant key, or tracking turned off must
-- all fall back to a full refresh that still produces the exact same result.
-- Tenants are tracked only for late-arriving data (older than now - 1 day), so
-- all data here uses fixed 2020 timestamps.

SET timezone TO 'UTC';

-- Anchor the start offset to a fixed date safely before all the fixed 2020
-- fixture dates below, computed relative to today so the window keeps
-- covering them regardless of when this test actually runs.
SELECT (CURRENT_DATE - DATE '2019-01-01')::text || ' days' AS granular_refresh_lookback \gset

CREATE TABLE conditions(time timestamptz NOT NULL, sensor_id text, value float);
SELECT create_hypertable('conditions', 'time');
ALTER TABLE conditions SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'sensor_id',
    timescaledb.cagg_granular_refresh_start_offset = :'granular_refresh_lookback',
    timescaledb.cagg_granular_refresh_end_offset = '1 day'
);

CREATE MATERIALIZED VIEW cond_daily
  WITH (timescaledb.continuous) AS
  SELECT time_bucket('1 day', time) AS bucket, sensor_id, avg(value)
  FROM conditions
  GROUP BY bucket, sensor_id
  WITH NO DATA;
ALTER MATERIALIZED VIEW cond_daily SET (timescaledb.enable_granular_refresh = true);

-- ============================================================================
-- Overflow: more than TT_CAPACITY * 3/4 (>= 3073) distinct late tenants in one
-- generation trips it INVALID.  The flush writes a marker instead of per-tenant
-- rows, so the refresh falls back to a full refresh -- which must still
-- materialize every one of the 4000 sensors correctly.
-- ============================================================================
INSERT INTO conditions
  SELECT '2020-01-01 00:00+00', 'sensor_' || g, g
  FROM generate_series(1, 4000) g;

-- insert so that refresh has something to do.  refresh will also flush shared mem emtries
INSERT INTO conditions VALUES ( '2025-03-01 10:00+00', 'sensor_b', 20);
CALL refresh_continuous_aggregate('cond_daily', '2025-03-01 00:00+00', NULL);

-- Note that before the above refresh, invalidation threshold was set as min int64,
-- So the inserts doesn't write invalidations. Therefore, although the invalid marker
-- is written, it does not have an associated invalidation in the invalidation log.
--invalid marker is cleaned up after refresh because there are no more invalidations
--with the same seqnum, so we don't see it here.
SELECT *
FROM _timescaledb_catalog.continuous_aggs_tenant_tracking
WHERE hypertable_id = (
    SELECT raw_hypertable_id FROM _timescaledb_catalog.continuous_agg
    WHERE user_view_name = 'cond_daily');

--now refresh the actual range, should fallback to regular refresh
CALL refresh_continuous_aggregate('cond_daily', '2020-01-01 00:00+00', NULL);
-- Every distinct sensor is materialized; each bucket has a single row so its
-- average equals the inserted value (the numeric suffix of the sensor name).
SELECT count(*) AS materialized_sensors,
       count(*) FILTER (WHERE avg <> expected) AS wrong_averages
FROM (
  SELECT avg, split_part(sensor_id, '_', 2)::float AS expected
  FROM cond_daily
  WHERE bucket = '2020-01-01 00:00+00'
) s;

-- ============================================================================
-- Unstorable key: a tenant key longer than TT_KEY_MAXLEN (64 bytes) also trips
-- the generation INVALID, taking the whole interval down the same full-refresh
-- fall back -- so the long-keyed sensor and a normal one in the same interval
-- are both materialized correctly.
-- NULL tenant key also triggers INVALID.
-- ============================================================================
INSERT INTO conditions VALUES
  ('2020-02-01 00:00+00', repeat('x', 100), 10),
  ('2020-02-01 00:00+00', 'short', 20);

-- will force write out of invalid seqnum entry
INSERT INTO conditions VALUES ( '2025-01-01 10:00+00', 'sensor_b', 20);
CALL refresh_continuous_aggregate('cond_daily', '2025-01-01 00:00+00', NULL);

SELECT *
FROM _timescaledb_catalog.continuous_aggs_tenant_tracking
WHERE hypertable_id = (
    SELECT raw_hypertable_id FROM _timescaledb_catalog.continuous_agg
    WHERE user_view_name = 'cond_daily');

--refresh still works by using invalidation logs
CALL refresh_continuous_aggregate('cond_daily', '2020-02-01 00:00+00', NULL);
SELECT length(sensor_id) AS key_len, avg
FROM cond_daily
WHERE bucket = '2020-02-01 00:00+00'
ORDER BY key_len;

-- A NULL tenant is unstorable and trips the generation INVALID (status 1).  The
-- whole transaction is skipped, so nentries stays 0 even though 'named' is storable.
INSERT INTO conditions VALUES
  ('2020-05-01 00:00+00', 'named', 40),
  ('2020-05-01 00:00+00', NULL, 50);
SELECT nentries, status
FROM _timescaledb_functions.hypertable_get_tenant_tracking_info('conditions'::regclass);

-- Both groups materialize via the fall back.
CALL refresh_continuous_aggregate('cond_daily', '2020-05-01 00:00+00', '2020-05-02 00:00+00');
SELECT sensor_id, avg
FROM cond_daily
WHERE bucket = '2020-05-01 00:00+00'
ORDER BY sensor_id NULLS LAST;

-- ============================================================================
-- NULL tenant on the direct-compress ingest path: the tenant is read from the
-- slot before the row is folded into a compressed batch, so a NULL there must
-- trip the generation INVALID exactly like the DML path above, and the fall
-- back must still materialize the NULL group.  Same hypertable as above, with
-- the columnstore enabled so direct compress can engage.
-- ============================================================================
ALTER TABLE conditions SET (timescaledb.compress, timescaledb.compress_orderby = 'time');

SET timescaledb.enable_direct_compress_insert = true;
SET timescaledb.enable_direct_compress_insert_client_sorted = false;

-- 2000 rows (large enough to engage direct compress): 1000 for 'named' and 1000
-- with a NULL tenant, all landing in the same bucket.
INSERT INTO conditions
SELECT v.ts, v.sensor, v.val
FROM (VALUES ('2020-06-01 00:00+00'::timestamptz, 'named'::text, 40::float),
             ('2020-06-01 00:00+00'::timestamptz, NULL::text, 50::float)) v(ts, sensor, val),
     generate_series(1, 1000) g;

-- Confirm the direct-compress ingest path ran: the 2020-06-01 chunk is COMPRESSED.
SELECT DISTINCT _timescaledb_functions.chunk_status_text(chunk)
FROM show_chunks('conditions', older_than => '2020-06-15 00:00+00'::timestamptz,
                               newer_than => '2020-05-15 00:00+00'::timestamptz) chunk;

RESET timescaledb.enable_direct_compress_insert;
RESET timescaledb.enable_direct_compress_insert_client_sorted;

-- Same as the DML path: generation INVALID (status 1), nothing buffered.
SELECT nentries, status
FROM _timescaledb_functions.hypertable_get_tenant_tracking_info('conditions'::regclass);

-- Both groups materialize via the fall back.
CALL refresh_continuous_aggregate('cond_daily', '2020-06-01 00:00+00', '2020-06-02 00:00+00');
SELECT sensor_id, avg
FROM cond_daily
WHERE bucket = '2020-06-01 00:00+00'
ORDER BY sensor_id NULLS LAST;

-- ============================================================================
-- Tracking not configured: a hypertable with no granular refresh
-- configuration skips the collection hook and granular filter entirely, so
-- the refresh is always full and still correct.
-- ============================================================================
CREATE TABLE conditions_untracked(time timestamptz NOT NULL, sensor_id text, value float);
SELECT create_hypertable('conditions_untracked', 'time');

CREATE MATERIALIZED VIEW cond_untracked_daily
  WITH (timescaledb.continuous) AS
  SELECT time_bucket('1 day', time) AS bucket, sensor_id, avg(value)
  FROM conditions_untracked
  GROUP BY bucket, sensor_id
  WITH NO DATA;

INSERT INTO conditions_untracked VALUES
  ('2020-03-01 00:00+00', 'sensor_a', 1),
  ('2020-03-01 00:00+00', 'sensor_a', 3),
  ('2020-03-01 00:00+00', 'sensor_b', 5);

CALL refresh_continuous_aggregate('cond_untracked_daily', NULL, NULL);

SELECT sensor_id, avg
FROM cond_untracked_daily
WHERE bucket = '2020-03-01 00:00+00'
ORDER BY sensor_id;

-- No per-tenant rows are left behind: a granular refresh consumes them, and the
-- fall-back paths above never wrote any (they recorded invalid markers instead).
SELECT count(*) AS leftover_tenant_rows
FROM _timescaledb_catalog.continuous_aggs_tenant_tracking
WHERE hypertable_id = (
    SELECT raw_hypertable_id FROM _timescaledb_catalog.continuous_agg
    WHERE user_view_name = 'cond_daily')
  AND tenant_id IS NOT NULL;

-- The two INVALID flushes (overflow, unstorable key) each persisted an invalid
-- marker (tenant_id NULL).  The seqnum-aware cleanup during refresh removes a
-- marker once its seqnum's cagg invalidation has been consumed, so none remain.
SELECT count(*) AS leftover_marker_rows
FROM _timescaledb_catalog.continuous_aggs_tenant_tracking
WHERE hypertable_id = (
    SELECT raw_hypertable_id FROM _timescaledb_catalog.continuous_agg
    WHERE user_view_name = 'cond_daily')
  AND tenant_id IS NULL;

DROP MATERIALIZED VIEW cond_untracked_daily;
DROP MATERIALIZED VIEW cond_daily;
DROP TABLE conditions_untracked;
DROP TABLE conditions;

-- ============================================================================
-- Outside the late-arrival window: an invalidation entry disjoint from the
-- window has no tracking entries behind it, so its seqnum is NULL and the
-- refresh falls back to the full log.  Uses its own hypertable with the window
-- placed in the past, so both the older and the newer side of it can be hit
-- with fixed timestamps that still land below the invalidation threshold.
-- ============================================================================
CREATE TABLE readings(time timestamptz NOT NULL, sensor_id text, value float);
SELECT create_hypertable('readings', 'time');

-- Offsets computed from today so the window stays [2021-01-01, 2023-01-01)
-- regardless of when this test runs.
SELECT (CURRENT_DATE - DATE '2021-01-01')::text || ' days' AS window_start_offset,
       (CURRENT_DATE - DATE '2023-01-01')::text || ' days' AS window_end_offset \gset
ALTER TABLE readings SET (
    timescaledb.cagg_enable_granular_refresh = true,
    timescaledb.cagg_granular_refresh_column = 'sensor_id',
    timescaledb.cagg_granular_refresh_start_offset = :'window_start_offset',
    timescaledb.cagg_granular_refresh_end_offset = :'window_end_offset'
);

CREATE MATERIALIZED VIEW readings_daily
  WITH (timescaledb.continuous) AS
  SELECT time_bucket('1 day', time) AS bucket, sensor_id, avg(value)
  FROM readings
  GROUP BY bucket, sensor_id
  WITH NO DATA;
ALTER MATERIALIZED VIEW readings_daily SET (timescaledb.enable_granular_refresh = true);

-- Refresh first so the invalidation threshold is above all three timestamps
-- below and every insert actually lands in the invalidation log.
CALL refresh_continuous_aggregate('readings_daily', NULL, '2026-01-01 00:00+00');

-- One transaction each: before the window, inside it, after it.
INSERT INTO readings VALUES ('2020-06-01 00:00+00', 'before_window', 1);
INSERT INTO readings VALUES ('2022-06-01 00:00+00', 'inside_window', 2);
INSERT INTO readings VALUES ('2024-06-01 00:00+00', 'after_window', 3);

-- Only the inside-window entry carries a seqnum.  The other two have a NULL
-- seqnum, expected because they are outside the late arrival window
-- [2021-01-01, 2023-01-01) so nothing was tracked for them.
SELECT hypertable_id,
       _timescaledb_functions.to_timestamp(lowest_modified_value) AS "start",
       _timescaledb_functions.to_timestamp(greatest_modified_value) AS "end",
       seqnum
FROM _timescaledb_catalog.continuous_aggs_hypertable_invalidation_log
WHERE hypertable_id = (
    SELECT raw_hypertable_id FROM _timescaledb_catalog.continuous_agg
    WHERE user_view_name = 'readings_daily')
ORDER BY greatest_modified_value;

-- All three are materialized correctly: the inside-window one via the granular
-- path, the other two via the full-log fall back.
CALL refresh_continuous_aggregate('readings_daily', NULL, '2026-01-01 00:00+00');
SELECT sensor_id, avg
FROM readings_daily
ORDER BY sensor_id;

-- ============================================================================
-- Disabling granular refresh on the cagg: the refresh stops flushing the
-- tracker, so the range falls back to a full refresh.  DML keeps collecting,
-- since that follows the hypertable's granular_refresh_column.  Re-enabling
-- resumes the granular path.
-- ============================================================================
ALTER MATERIALIZED VIEW readings_daily SET (timescaledb.enable_granular_refresh = false);

-- Inside the late-arrival window, so this would be tracked if it were enabled.
INSERT INTO readings VALUES ('2022-07-01 00:00+00', 'while_disabled', 4);

-- Still collected in shared memory.
SELECT nentries > 0 AS still_collecting
FROM _timescaledb_functions.hypertable_get_tenant_tracking_info('readings'::regclass);

SELECT seq_num FROM
  _timescaledb_functions.hypertable_get_tenant_tracking_info('readings'::regclass) ;

CALL refresh_continuous_aggregate('readings_daily', NULL, '2023-01-01 00:00+00');

-- No flush, so the seqnum did not advance.
SELECT seq_num AS seqnum_unchanged
FROM _timescaledb_functions.hypertable_get_tenant_tracking_info('readings'::regclass);

SELECT seq_num AS seq_before FROM
  _timescaledb_functions.hypertable_get_tenant_tracking_info('readings'::regclass)
\gset

-- Re-enable: the next refresh flushes again, advancing the seqnum.
ALTER MATERIALIZED VIEW readings_daily SET (timescaledb.enable_granular_refresh = true);
INSERT INTO readings VALUES ('2022-08-01 00:00+00', 'after_reenable', 5);
CALL refresh_continuous_aggregate('readings_daily', NULL, '2023-01-01 00:00+00');

SELECT seq_num > :seq_before AS seqnum_advanced
FROM _timescaledb_functions.hypertable_get_tenant_tracking_info('readings'::regclass);

-- Every group is materialized correctly across the disable and re-enable.
SELECT sensor_id, avg FROM readings_daily ORDER BY sensor_id;

-- ============================================================================
-- A partial refresh after granular refresh is disabled can merge invalidations
-- having different seqnums. Reset it to 0 in this case to ensure entries
-- remain valid.
-- ============================================================================

CREATE VIEW readings_daily_invlog AS
SELECT _timescaledb_functions.to_timestamp(lowest_modified_value) AS "start",
       _timescaledb_functions.to_timestamp(greatest_modified_value) AS "end",
       seqnum
FROM _timescaledb_catalog.continuous_aggs_materialization_invalidation_log
WHERE materialization_id = (
    SELECT mat_hypertable_id FROM _timescaledb_catalog.continuous_agg
    WHERE user_view_name = 'readings_daily')
  AND lowest_modified_value > _timescaledb_functions.get_internal_time_min('timestamptz'::regtype)
  AND greatest_modified_value < _timescaledb_functions.get_internal_time_max('timestamptz'::regtype)
ORDER BY 1, 3;

INSERT INTO readings
SELECT day, sensor_id, 1
FROM generate_series('2022-09-01 00:00+00'::timestamptz, '2022-09-08 00:00+00', interval '1 day') day,
     (VALUES ('sensor_x'), ('sensor_y'), ('sensor_z')) AS s(sensor_id);
CALL refresh_continuous_aggregate('readings_daily', NULL, '2023-01-01 00:00+00');

-- Refreshing an unrelated window after each insert moves it to the cagg inv log
-- and starts a new generation, so the three entries get different seqnums.
INSERT INTO readings VALUES
  ('2022-09-01 00:00+00', 'sensor_z', 3),
  ('2022-09-02 00:00+00', 'sensor_z', 3);
CALL refresh_continuous_aggregate('readings_daily', '2022-09-20 00:00+00', '2022-09-21 00:00+00');
INSERT INTO readings VALUES
  ('2022-09-05 00:00+00', 'sensor_x', 3),
  ('2022-09-07 00:00+00', 'sensor_x', 3);
CALL refresh_continuous_aggregate('readings_daily', '2022-09-20 00:00+00', '2022-09-21 00:00+00');
INSERT INTO readings VALUES
  ('2022-09-06 00:00+00', 'sensor_y', 3),
  ('2022-09-07 00:00+00', 'sensor_y', 3);
CALL refresh_continuous_aggregate('readings_daily', '2022-09-20 00:00+00', '2022-09-21 00:00+00');
INSERT INTO readings VALUES
  ('2022-09-09 00:00+00', 'sensor_v', 3),
  ('2022-09-10 00:00+00', 'sensor_v', 3);
CALL refresh_continuous_aggregate('readings_daily', '2022-09-20 00:00+00', '2022-09-21 00:00+00');

SELECT * FROM readings_daily_invlog;

ALTER MATERIALIZED VIEW readings_daily SET (timescaledb.enable_granular_refresh = false);

-- The partial refresh should merge invalidations with different trackings,
-- even if not in the refresh range, and set the merged entry's seqnum to 0.
-- entries that are not merged with anything keep the existing seqnum
CALL refresh_continuous_aggregate('readings_daily', '2022-09-02 00:00+00', '2022-09-07 00:00+00');

SELECT * FROM readings_daily_invlog;

-- untracked seqnums can also be merged with tracked seqnums, those should also get seqnum 0
INSERT INTO readings VALUES
  ('2022-09-11 00:00+00', 'sensor_w', 3),
  ('2022-09-12 00:00+00', 'sensor_w', 3);
CALL refresh_continuous_aggregate('readings_daily', '2022-09-10 00:00+00', '2022-09-12 00:00+00');
SELECT * FROM readings_daily_invlog;

DROP VIEW readings_daily_invlog;

DROP MATERIALIZED VIEW readings_daily;
DROP TABLE readings;

RESET timescaledb.cagg_refresh_stats_level;
