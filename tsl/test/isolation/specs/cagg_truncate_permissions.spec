# This file and its contents are licensed under the Timescale License.
# Please see the included NOTICE for copyright information and
# LICENSE-TIMESCALE for a copy of the license.

# TRUNCATE on a continuous aggregate by a role without the TRUNCATE
# privilege must fail without waiting for locks. TRUNCATE by a role
# with the TRUNCATE privilege must work.

setup
{
  SELECT _timescaledb_functions.stop_background_workers();
  CREATE ROLE cagg_truncate_perm_user;
  CREATE ROLE cagg_truncate_grant_user;
  CREATE TABLE cagg_truncate_ht (time timestamptz NOT NULL, value int);
  SELECT table_name FROM create_hypertable('cagg_truncate_ht', 'time');
  INSERT INTO cagg_truncate_ht VALUES ('2020-01-01 00:00+00', 1), ('2020-01-02 00:00+00', 2);
  CREATE MATERIALIZED VIEW cagg_truncate_cagg
  WITH (timescaledb.continuous, timescaledb.materialized_only = true) AS
  SELECT time_bucket('1 day', time), count(value) FROM cagg_truncate_ht GROUP BY 1
  WITH NO DATA;
  GRANT SELECT, TRUNCATE ON cagg_truncate_cagg TO cagg_truncate_grant_user;
}

setup
{
  CALL refresh_continuous_aggregate('cagg_truncate_cagg', NULL, NULL);
}

teardown
{
  DROP MATERIALIZED VIEW cagg_truncate_cagg;
  DROP TABLE cagg_truncate_ht;
  DROP ROLE cagg_truncate_perm_user;
  DROP ROLE cagg_truncate_grant_user;
}

session "s1"
step "s1_begin"            { BEGIN; }
step "s1_lock_cagg"        { LOCK TABLE cagg_truncate_cagg IN ACCESS SHARE MODE; }
step "s1_commit"           { COMMIT; }
step "s1_count"            { SELECT count(*) FROM cagg_truncate_cagg; }

session "s2"
setup                      { SET ROLE cagg_truncate_perm_user; }
step "s2_truncate_cagg"    { TRUNCATE cagg_truncate_cagg; }

session "s3"
setup                      { SET ROLE cagg_truncate_grant_user; }
step "s3_truncate_cagg"    { TRUNCATE cagg_truncate_cagg; }

permutation "s1_begin" "s1_lock_cagg" "s2_truncate_cagg" "s1_commit" "s1_count"
permutation "s3_truncate_cagg" "s1_count"
