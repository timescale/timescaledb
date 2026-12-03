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
}

teardown
{
    DROP MATERIALIZED VIEW cagg_a;
    DROP MATERIALIZED VIEW cagg_b;
    DROP TABLE conditions;
}

session "I"
setup {
    SET timezone TO 'UTC'; SET client_min_messages TO warning;
    SET timescaledb.current_timestamp_mock = '2021-01-10 00:00:00+00';
}
step "i_prime" {
    INSERT INTO conditions VALUES ('2020-06-01 00:00+00', 'sensor_prime', 9);
}
step "i_jan" {
    INSERT INTO conditions VALUES ('2020-01-02 00:00+00', 'sensor_a', 1);
}
step "i_mar" {
    INSERT INTO conditions VALUES ('2020-03-01 00:00+00', 'sensor_b', 2);
}

session "A"
setup {
    SET timezone TO 'UTC'; SET client_min_messages TO warning;
    SET timescaledb.current_timestamp_mock = '2021-01-10 00:00:00+00';
}
step "a_prime" {
    CALL refresh_continuous_aggregate('cagg_a', '2019-01-01', '2021-01-01', options => jsonb_build_object('buckets_per_batch', 0));
}
step "a_refresh1" {
    CALL refresh_continuous_aggregate('cagg_a', '2020-01-01', '2020-01-11', options => jsonb_build_object('buckets_per_batch', 0));
}
step "a_refresh2" {
    CALL refresh_continuous_aggregate('cagg_a', '2020-01-01', '2020-01-11', options => jsonb_build_object('buckets_per_batch', 0));
}
step "a_refresh3" {
    CALL refresh_continuous_aggregate('cagg_a', '2020-01-01', '2020-01-11', options => jsonb_build_object('buckets_per_batch', 0));
}

session "B"
setup {
    SET timezone TO 'UTC'; SET client_min_messages TO warning;
    SET timescaledb.current_timestamp_mock = '2021-01-10 00:00:00+00';
}
step "b_prime" {
    CALL refresh_continuous_aggregate('cagg_b', '2019-01-01', '2021-01-01', options => jsonb_build_object('buckets_per_batch', 0));
}
step "b_refresh" {
    CALL refresh_continuous_aggregate('cagg_b', '2020-01-01', '2020-01-11', options => jsonb_build_object('buckets_per_batch', 0));
}
step "b_check" {
    SELECT sensor_id, bucket, avg FROM cagg_b WHERE bucket < '2020-02-01' ORDER BY sensor_id, bucket;
}

session "WP"
step "wp_enable" {
    SELECT debug_waitpoint_enable('cagg_granular_refresh_before_materialization');
}
step "wp_release" {
    SELECT debug_waitpoint_release('cagg_granular_refresh_before_materialization');
}

# Test 1: a refresh of cagg_a must not reclaim tracking rows that a refresh of
# cagg_b on the same hypertable is still using. cagg_b parks after choosing a
# granular refresh for sensor_a's invalidation; cagg_a then refreshes with no
# invalidation of its own left for that generation. cagg_b must still
# materialize sensor_a's January bucket.
permutation "i_prime" "a_prime" "b_prime" "i_jan" "a_refresh1" "i_mar" "a_refresh2" "wp_enable" "b_refresh" "a_refresh3" "wp_release" "b_check"
