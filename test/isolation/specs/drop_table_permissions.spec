# This file and its contents are licensed under the Apache License 2.0.
# Please see the included NOTICE for copyright information and
# LICENSE-APACHE for a copy of the license.

# DROP TABLE by a role that does not own the table must fail without
# waiting for locks on the hypertable or its chunks.

setup {
  CREATE ROLE drop_perm_user;
  CREATE TABLE drop_perm_ht (time timestamptz NOT NULL, temp float);
  SELECT table_name FROM create_hypertable('drop_perm_ht', 'time');
  INSERT INTO drop_perm_ht VALUES ('2020-01-03 10:30', 32.2);
  DO $$
  BEGIN
    EXECUTE pg_catalog.format('ALTER TABLE %s RENAME TO drop_perm_chunk', (SELECT show_chunks('drop_perm_ht') LIMIT 1));
  END $$;
}

teardown {
  DROP TABLE drop_perm_ht;
  DROP ROLE drop_perm_user;
}

session "s1"
step "s1_begin"            { BEGIN; }
step "s1_lock_chunk"       { LOCK TABLE _timescaledb_internal.drop_perm_chunk IN ACCESS SHARE MODE; }
step "s1_lock_hypertable"  { LOCK TABLE drop_perm_ht IN ACCESS SHARE MODE; }
step "s1_commit"           { COMMIT; }
step "s1_show_chunks"      { SELECT count(*) FROM show_chunks('drop_perm_ht'); }

session "s2"
setup                      { SET ROLE drop_perm_user; }
step "s2_drop_chunk"       { DROP TABLE _timescaledb_internal.drop_perm_chunk; }
step "s2_drop_chunk_cascade" { DROP TABLE IF EXISTS _timescaledb_internal.drop_perm_chunk CASCADE; }
step "s2_drop_hypertable"  { DROP TABLE drop_perm_ht; }
step "s2_drop_hypertable_cascade" { DROP TABLE IF EXISTS drop_perm_ht CASCADE; }

permutation "s1_begin" "s1_lock_chunk" "s2_drop_chunk" "s1_commit" "s1_show_chunks"
permutation "s1_begin" "s1_lock_chunk" "s2_drop_chunk_cascade" "s1_commit" "s1_show_chunks"
permutation "s1_begin" "s1_lock_chunk" "s2_drop_hypertable" "s1_commit" "s1_show_chunks"
permutation "s1_begin" "s1_lock_chunk" "s2_drop_hypertable_cascade" "s1_commit" "s1_show_chunks"
permutation "s1_begin" "s1_lock_hypertable" "s2_drop_hypertable" "s1_commit" "s1_show_chunks"
