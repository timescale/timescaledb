# This file and its contents are licensed under the Timescale License.
# Please see the included NOTICE for copyright information and
# LICENSE-TIMESCALE for a copy of the license.

setup
{
    SELECT _timescaledb_functions.stop_background_workers();

    CREATE TABLE conditions(time timestamptz NOT NULL, sensor_id text, value float);
    SELECT create_hypertable('conditions', 'time');
    ALTER TABLE conditions SET (
        timescaledb.cagg_enable_granular_refresh = true,
        timescaledb.cagg_granular_refresh_column = 'sensor_id',
        timescaledb.cagg_granular_refresh_start_offset = '2 years',
        timescaledb.cagg_granular_refresh_end_offset = '1 day'
    );

    CREATE MATERIALIZED VIEW cagg_a
      WITH (timescaledb.continuous) AS
      SELECT time_bucket('1 day', time) AS bucket, sensor_id, avg(value)
      FROM conditions
      GROUP BY bucket, sensor_id
      WITH NO DATA;
    ALTER MATERIALIZED VIEW cagg_a SET (timescaledb.enable_granular_refresh = true);

    CREATE MATERIALIZED VIEW cagg_b
      WITH (timescaledb.continuous) AS
      SELECT time_bucket('1 day', time) AS bucket, sensor_id, avg(value)
      FROM conditions
      GROUP BY bucket, sensor_id
      WITH NO DATA;
    ALTER MATERIALIZED VIEW cagg_b SET (timescaledb.enable_granular_refresh = true);

    INSERT INTO conditions VALUES ('2020-01-02 00:00+00', 'sensor_a', 1);
}

teardown
{
    DROP MATERIALIZED VIEW cagg_a;
    DROP MATERIALIZED VIEW cagg_b;
    DROP TABLE conditions;
}

session "A"
setup {
    SET timezone TO 'UTC'; SET client_min_messages TO warning;
    SET timescaledb.current_timestamp_mock = '2021-01-10 00:00:00+00';
}
step "a_refresh" {
    CALL refresh_continuous_aggregate('cagg_a', '2020-01-01', '2020-01-11', options => jsonb_build_object('buckets_per_batch', 0));
}

session "B"
setup {
    SET timezone TO 'UTC'; SET client_min_messages TO warning;
    SET timescaledb.current_timestamp_mock = '2021-01-10 00:00:00+00';
}
step "b_refresh" {
    CALL refresh_continuous_aggregate('cagg_b', '2020-01-01', '2020-01-11', options => jsonb_build_object('buckets_per_batch', 0));
}

session "V"
step "v_seqnum" {
    SELECT seq_num FROM _timescaledb_functions.hypertable_get_tenant_tracking_info('conditions');
}

# Parks a refresh at the end of its second transaction, after the tenant flush.
session "WP"
step "wp_enable" {
    SELECT debug_waitpoint_enable('before_process_cagg_invalidations_for_refresh_lock');
}
step "wp_release" {
    SELECT debug_waitpoint_release('before_process_cagg_invalidations_for_refresh_lock');
}

# Test 1: refreshes of two caggs on the same hypertable must flush the shared
# tenant tracker one at a time. While cagg_a's refresh is parked after its
# flush, cagg_b's refresh must wait without flushing, so the tracker seqnum
# advances by one, not two.
permutation "v_seqnum" "wp_enable" "a_refresh" "b_refresh"("a_refresh") "v_seqnum" "wp_release"
