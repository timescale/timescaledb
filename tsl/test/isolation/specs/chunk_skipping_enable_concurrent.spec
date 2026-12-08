# This file and its contents are licensed under the Timescale License.
# Please see the included NOTICE for copyright information and
# LICENSE-TIMESCALE for a copy of the license.

# Test concurrent enable_chunk_skipping calls on the same column add one entry
# and that enable and disable do not deadlock with split and merge

setup {
  CREATE TABLE skip_ht(time int NOT NULL, val int);
  SELECT create_hypertable('skip_ht', 'time', chunk_time_interval => 10);
  INSERT INTO skip_ht VALUES (1, 1), (2, 2), (7, 7), (11, 11);
}

teardown {
  DROP TABLE skip_ht;
}

session "s1"
setup { SET timescaledb.enable_chunk_skipping = on; }
step "s1_begin" { BEGIN; }
step "s1_enable" { SELECT enabled FROM enable_chunk_skipping('skip_ht', 'val'); }
step "s1_commit" { COMMIT; }

session "s2"
setup { SET timescaledb.enable_chunk_skipping = on; }
step "s2_enable" { SELECT enabled FROM enable_chunk_skipping('skip_ht', 'val', if_not_exists => true); }
step "s2_disable" { SELECT disabled FROM disable_chunk_skipping('skip_ht', 'val'); }
step "s2_count" {
  SELECT count(*) FROM _timescaledb_catalog.chunk_column_stats
  WHERE chunk_id IS NULL AND column_name = 'val';
}

session "s3"
step "s3_split" {
  DO $$ BEGIN EXECUTE pg_catalog.format('CALL split_chunk(%L, split_at => 5)', (SELECT show_chunks('skip_ht') LIMIT 1)); END $$;
}
step "s3_merge" {
  DO $$ BEGIN EXECUTE pg_catalog.format('CALL merge_chunks(%L)', (SELECT array_agg(c) FROM show_chunks('skip_ht') c)); END $$;
}
step "s3_count_chunks" { SELECT count(*) FROM show_chunks('skip_ht'); }

session "s4"
step "s4_lock_catalog" { BEGIN; LOCK TABLE _timescaledb_catalog.chunk_column_stats IN SHARE MODE; }
step "s4_commit" { COMMIT; }

permutation "s1_begin" "s1_enable" "s2_enable" "s1_commit" "s2_count"
permutation "s4_lock_catalog" "s2_enable" "s3_split" "s4_commit" "s2_count" "s3_count_chunks"
permutation "s4_lock_catalog" "s2_enable" "s3_merge"("s2_enable") "s4_commit" "s2_count" "s3_count_chunks"
permutation "s1_enable" "s4_lock_catalog" "s2_disable" "s3_split"("s2_disable") "s4_commit" "s2_count" "s3_count_chunks"
