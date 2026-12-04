# This file and its contents are licensed under the Timescale License.
# Please see the included NOTICE for copyright information and
# LICENSE-TIMESCALE for a copy of the license.

# ===========================================================================
# Re-enabling granular refresh while a granular refresh is materializing
# (timescale/timescaledb-private#1362).
#
# Txn3 of a granular refresh runs a tenant-scoped DELETE and then an INSERT
# on the materialization hypertable. Each statement reads the tenant list from
# _timescaledb_catalog.continuous_aggs_tenant_tracking with its own READ
# COMMITTED snapshot. Turning granular refresh off and on again on the
# hypertable deletes every tracking row, and nothing it locks conflicts with
# Txn3. If that commits between the two statements, the DELETE removes the
# tenant's rows and the INSERT finds no tenants, so it writes nothing back.
# The invalidation is consumed in the same refresh, so a later refresh does
# not repair the bucket.
#
# Session s2 locks the tenant's materialized row, so the refresh's DELETE
# waits after it took its snapshot. In the same transaction s2 toggles granular
# refresh, so the commit releases the row lock and deletes the tracking rows at
# once. Expected: tenant 'a' at 2020-01-01 00:00 shows n = 2, total = 101.
# ===========================================================================

setup
{
    SELECT _timescaledb_functions.stop_background_workers();

    CREATE TABLE a_metrics(time timestamptz NOT NULL, tenant_id text NOT NULL, value float8);
    SELECT create_hypertable('a_metrics', 'time');
    ALTER TABLE a_metrics SET (
        timescaledb.cagg_enable_granular_refresh = true,
        timescaledb.cagg_granular_refresh_column = 'tenant_id',
        timescaledb.cagg_granular_refresh_start_offset = '2 years',
        timescaledb.cagg_granular_refresh_end_offset = '1 day');

    CREATE MATERIALIZED VIEW a_metrics_hourly
      WITH (timescaledb.continuous) AS
      SELECT time_bucket('1 hour', time) AS bucket, tenant_id, count(*) AS n, sum(value) AS total
      FROM a_metrics
      GROUP BY bucket, tenant_id
      WITH NO DATA;
    ALTER MATERIALIZED VIEW a_metrics_hourly SET (timescaledb.enable_granular_refresh = true);
}

teardown
{
    DROP MATERIALIZED VIEW a_metrics_hourly;
    DROP TABLE a_metrics;
}

# Materializes one row each for tenants 'a' and 'b', writes a late row for
# tenant 'a' in the same bucket, and refreshes again. Steps in one session run in order, so s1_check runs only
# after the refresh has finished. Each refresh reports the rows it deleted and
# materialized, and whether it was granular.
session "s1"
setup {
    SET timezone TO 'UTC'; SET client_min_messages TO notice;
    SET timescaledb.current_timestamp_mock = '2020-01-20 00:00:00+00';
    SET timescaledb.cagg_refresh_stats_level = 'summary';
}
step "s1_insert" {
    INSERT INTO a_metrics VALUES ('2020-01-01 00:05+00', 'a', 1),
                                 ('2020-01-01 00:05+00', 'b', 1);
}
step "s1_refresh" {
    CALL refresh_continuous_aggregate('a_metrics_hourly', '2020-01-01 00:00+00', '2020-01-01 01:00+00');
}
step "s1_insert_late" {
    INSERT INTO a_metrics VALUES ('2020-01-01 00:10+00', 'a', 100);
}
# What the cagg holds, before and after the racing refresh. Afterwards tenant
# 'a' should have n = 2, total = 101, and tenant 'b', which has no late write,
# should still have n = 1, total = 1.
step "s1_check" {
    SELECT bucket, tenant_id, n, total FROM a_metrics_hourly ORDER BY tenant_id;
}

# Locks tenant 'a''s materialized row, then turns granular
# refresh off and on again on the cagg and on the hypertable, all in one
# transaction. None of the statements blocks on the waiting refresh.
session "s2"
setup { SET timezone TO 'UTC'; SET client_min_messages TO warning; }
step "s2_lock" {
    BEGIN;
    SELECT 1 FROM a_metrics_hourly
    WHERE tenant_id = 'a' AND bucket = '2020-01-01 00:00+00' FOR UPDATE;
}
step "s2_toggle" {
    ALTER MATERIALIZED VIEW a_metrics_hourly SET (timescaledb.enable_granular_refresh = false);
    ALTER TABLE a_metrics SET (timescaledb.cagg_enable_granular_refresh = false);
    ALTER TABLE a_metrics SET (
        timescaledb.cagg_enable_granular_refresh = true,
        timescaledb.cagg_granular_refresh_column = 'tenant_id',
        timescaledb.cagg_granular_refresh_start_offset = '2 years',
        timescaledb.cagg_granular_refresh_end_offset = '1 day');
    ALTER MATERIALIZED VIEW a_metrics_hourly SET (timescaledb.enable_granular_refresh = true);
}
step "s2_tracking" {
    SELECT count(*) AS tracking_rows
    FROM _timescaledb_catalog.continuous_aggs_tenant_tracking tt
    JOIN _timescaledb_catalog.hypertable h ON h.id = tt.hypertable_id
    WHERE h.table_name = 'a_metrics';
}
step "s2_commit" { COMMIT; }

# The toggle commits while the DELETE waits. The racing refresh must stay
# granular: it deletes and re-materializes only tenant 'a''s row, which ends up
# with n = 2, total = 101.
permutation "s1_insert" "s1_refresh" "s1_insert_late" "s1_check" "s2_lock" "s1_refresh" "s2_toggle" "s2_tracking" "s2_commit" "s1_check"
