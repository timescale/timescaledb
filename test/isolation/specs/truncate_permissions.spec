# This file and its contents are licensed under the Apache License 2.0.
# Please see the included NOTICE for copyright information and
# LICENSE-APACHE for a copy of the license.

# TRUNCATE that is not allowed must fail without waiting for locks on
# the table. TRUNCATE by a role with the TRUNCATE privilege must work.

setup {
  CREATE ROLE truncate_perm_user;
  CREATE ROLE truncate_grant_user;
  CREATE TABLE truncate_perm_plain (time timestamptz NOT NULL, temp float);
  CREATE VIEW truncate_perm_view AS SELECT * FROM truncate_perm_plain;
  CREATE TABLE truncate_perm_ht (time timestamptz NOT NULL, temp float);
  SELECT table_name FROM create_hypertable('truncate_perm_ht', 'time');
  INSERT INTO truncate_perm_ht VALUES ('2020-01-03 10:30', 32.2);
  DO $$
  BEGIN
    EXECUTE pg_catalog.format('ALTER TABLE %s RENAME TO truncate_perm_chunk', (SELECT show_chunks('truncate_perm_ht') LIMIT 1));
  END $$;
  GRANT TRUNCATE ON truncate_perm_ht TO truncate_grant_user;
}

teardown {
  DROP TABLE truncate_perm_ht;
  DROP VIEW truncate_perm_view;
  DROP TABLE truncate_perm_plain;
  DROP ROLE truncate_perm_user;
  DROP ROLE truncate_grant_user;
}

session "s1"
step "s1_begin"            { BEGIN; }
step "s1_lock_plain"       { LOCK TABLE truncate_perm_plain IN ACCESS SHARE MODE; }
step "s1_lock_chunk"       { LOCK TABLE _timescaledb_internal.truncate_perm_chunk IN ACCESS SHARE MODE; }
step "s1_lock_hypertable"  { LOCK TABLE truncate_perm_ht IN ACCESS SHARE MODE; }
step "s1_lock_view"        { LOCK TABLE truncate_perm_view IN ACCESS SHARE MODE; }
step "s1_lock_ts_catalog"  { LOCK TABLE _timescaledb_catalog.hypertable IN ACCESS SHARE MODE; }
step "s1_lock_pg_catalog"  { LOCK TABLE pg_catalog.pg_class IN ACCESS SHARE MODE; }
step "s1_commit"           { COMMIT; }
step "s1_count"            { SELECT count(*) FROM truncate_perm_ht; }

session "s2"
setup                      { SET ROLE truncate_perm_user; }
step "s2_truncate_plain"   { TRUNCATE truncate_perm_plain; }
step "s2_truncate_chunk"   { TRUNCATE _timescaledb_internal.truncate_perm_chunk; }
step "s2_truncate_hypertable" { TRUNCATE truncate_perm_ht; }
step "s2_truncate_view"    { TRUNCATE truncate_perm_view; }
step "s2_truncate_ts_catalog" { TRUNCATE _timescaledb_catalog.hypertable; }
step "s2_truncate_pg_catalog" { TRUNCATE pg_catalog.pg_class; }

session "s3"
setup                      { SET ROLE truncate_grant_user; }
step "s3_truncate_chunk"   { TRUNCATE _timescaledb_internal.truncate_perm_chunk; }
step "s3_truncate_hypertable" { TRUNCATE truncate_perm_ht; }

session "s4"
step "s4_truncate_pg_catalog" { TRUNCATE pg_catalog.pg_class; }

permutation "s1_begin" "s1_lock_plain" "s2_truncate_plain" "s1_commit"
permutation "s1_begin" "s1_lock_chunk" "s2_truncate_chunk" "s1_commit" "s1_count"
permutation "s1_begin" "s1_lock_hypertable" "s2_truncate_hypertable" "s1_commit" "s1_count"
permutation "s1_begin" "s1_lock_view" "s2_truncate_view" "s1_commit"
permutation "s1_begin" "s1_lock_ts_catalog" "s2_truncate_ts_catalog" "s1_commit"
permutation "s1_begin" "s1_lock_pg_catalog" "s2_truncate_pg_catalog" "s1_commit"
permutation "s1_begin" "s1_lock_pg_catalog" "s4_truncate_pg_catalog" "s1_commit"
permutation "s3_truncate_chunk" "s1_count"
permutation "s3_truncate_hypertable" "s1_count"
