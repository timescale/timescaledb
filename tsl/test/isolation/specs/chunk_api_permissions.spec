# This file and its contents are licensed under the Timescale License.
# Please see the included NOTICE for copyright information and
# LICENSE-TIMESCALE for a copy of the license.

# attach_chunk, detach_chunk and merge_chunks by a role that does not
# own the relations must fail without waiting for locks on them.

setup {
  CREATE ROLE chunk_perm_user;
  CREATE TABLE chunk_perm_plain (time timestamptz NOT NULL, temp float);
  CREATE TABLE chunk_perm_own (time timestamptz NOT NULL, temp float);
  ALTER TABLE chunk_perm_own OWNER TO chunk_perm_user;
  GRANT INSERT ON chunk_perm_plain TO chunk_perm_user;
  CREATE TABLE chunk_perm_ht (time timestamptz NOT NULL, temp float);
  SELECT table_name FROM create_hypertable('chunk_perm_ht', 'time', chunk_time_interval => interval '1 day');
  INSERT INTO chunk_perm_ht VALUES ('2020-01-03 10:30', 32.2), ('2020-01-04 10:30', 32.2);
  DO $$
  BEGIN
    EXECUTE pg_catalog.format('ALTER TABLE %s RENAME TO chunk_perm_chunk1', (SELECT show_chunks('chunk_perm_ht') LIMIT 1));
    EXECUTE pg_catalog.format('ALTER TABLE %s RENAME TO chunk_perm_chunk2', (SELECT show_chunks('chunk_perm_ht') OFFSET 1 LIMIT 1));
  END $$;
}

teardown {
  DROP TABLE chunk_perm_ht;
  DROP TABLE chunk_perm_plain;
  DROP TABLE chunk_perm_own;
  DROP ROLE chunk_perm_user;
}

session "s1"
step "s1_begin"           { BEGIN; }
step "s1_lock_plain"      { LOCK TABLE chunk_perm_plain IN ACCESS SHARE MODE; }
step "s1_lock_chunk"      { LOCK TABLE _timescaledb_internal.chunk_perm_chunk1 IN ACCESS SHARE MODE; }
step "s1_lock_hypertable" { LOCK TABLE chunk_perm_ht IN SHARE MODE; }
step "s1_lock_pg_catalog" { LOCK TABLE pg_catalog.pg_class IN ACCESS SHARE MODE; }
step "s1_commit"          { COMMIT; }
step "s1_count"           { SELECT count(*) FROM show_chunks('chunk_perm_ht'); }
step "s1_lock_plain_share" { LOCK TABLE chunk_perm_plain IN SHARE MODE; }

session "s2"
setup                     { SET ROLE chunk_perm_user; }
step "s2_attach_plain"    { CALL attach_chunk('chunk_perm_ht', 'chunk_perm_plain', jsonb_build_object('time', ARRAY[1577836800000000, 1577923200000000])); }
step "s2_attach_own"      { CALL attach_chunk('chunk_perm_ht', 'chunk_perm_own', jsonb_build_object('time', ARRAY[1577836800000000, 1577923200000000])); }
step "s2_attach_pg_catalog" { CALL attach_chunk('chunk_perm_ht', 'pg_catalog.pg_class', jsonb_build_object('time', ARRAY[1577836800000000, 1577923200000000])); }
step "s2_detach_chunk"    { CALL detach_chunk('_timescaledb_internal.chunk_perm_chunk1'); }
step "s2_merge_chunks"    { CALL merge_chunks('_timescaledb_internal.chunk_perm_chunk1', '_timescaledb_internal.chunk_perm_chunk2'); }
step "s2_merge_chunks_concurrently" { CALL merge_chunks_concurrently(ARRAY['_timescaledb_internal.chunk_perm_chunk1', '_timescaledb_internal.chunk_perm_chunk2']::regclass[]); }
step "s2_merge_pg_catalog" { CALL merge_chunks('pg_catalog.pg_class', 'pg_catalog.pg_attribute'); }
step "s2_attach_to_plain" { CALL attach_chunk('chunk_perm_plain', 'chunk_perm_own', jsonb_build_object('time', ARRAY[1577836800000000, 1577923200000000])); }

permutation "s1_begin" "s1_lock_plain" "s2_attach_plain" "s1_commit"
permutation "s1_begin" "s1_lock_hypertable" "s2_attach_own" "s1_commit"
permutation "s1_begin" "s1_lock_pg_catalog" "s2_attach_pg_catalog" "s1_commit"
permutation "s1_begin" "s1_lock_chunk" "s2_detach_chunk" "s1_commit" "s1_count"
permutation "s1_begin" "s1_lock_chunk" "s2_merge_chunks" "s1_commit" "s1_count"
permutation "s1_begin" "s1_lock_chunk" "s2_merge_chunks_concurrently" "s1_commit" "s1_count"
permutation "s1_begin" "s1_lock_pg_catalog" "s2_merge_pg_catalog" "s1_commit"
permutation "s1_begin" "s1_lock_plain_share" "s2_attach_to_plain" "s1_commit"
