# This file and its contents are licensed under the Timescale License.
# Please see the included NOTICE for copyright information and
# LICENSE-TIMESCALE for a copy of the license.

# An insert finds chunks through a per-session cache. These tests change the
# cached chunk from another session, both while the insert waits for the chunk
# lock and before the insert starts, and check that the row still goes to the
# right chunk.

setup {
  CREATE TABLE cache_test (time timestamptz NOT NULL, device int, temp float);
  SELECT create_hypertable('cache_test', 'time', chunk_time_interval => interval '1 week');
  CREATE TABLE cache_chunk (time timestamptz NOT NULL, device int, temp float);
  CALL attach_chunk('cache_test', 'cache_chunk', jsonb_build_object('time', jsonb_build_array('2024-01-04', '2024-01-11')));
}

teardown {
  DROP TABLE cache_test;
  DROP TABLE IF EXISTS cache_chunk;
}

# Caches the chunk with the first insert
session "s1"
step "s1_insert_early" { INSERT INTO cache_test VALUES ('2024-01-05 01:00', 1, 1.0); }
step "s1_insert_late" { INSERT INTO cache_test VALUES ('2024-01-09 01:00', 2, 2.0); }

session "s2"
step "s2_begin" { BEGIN; }
step "s2_drop" { SELECT count(*) FROM drop_chunks('cache_test', TIMESTAMPTZ '2024-02-01'); }
step "s2_split" { CALL split_chunk('cache_chunk', '2024-01-07'::timestamptz); }
step "s2_detach" { CALL detach_chunk('cache_chunk'); }
step "s2_commit" { COMMIT; }

session "s3"
step "s3_show" {
  SELECT CASE WHEN tableoid::regclass::text = 'cache_chunk' THEN 'cache_chunk' ELSE 'other chunk' END AS tbl,
         time, device
  FROM cache_test ORDER BY time;
  SELECT count(*) AS late_rows FROM cache_test WHERE time = '2024-01-09 01:00';
}

# Cached chunk is dropped while the insert waits, and before it starts
permutation "s1_insert_early" "s2_begin" "s2_drop" "s1_insert_late" "s2_commit" "s3_show"
permutation "s1_insert_early" "s2_begin" "s2_drop" "s2_commit" "s1_insert_late" "s3_show"

# Cached chunk is split, so the late row belongs to the new chunk
permutation "s1_insert_early" "s2_begin" "s2_split" "s1_insert_late" "s2_commit" "s3_show"
permutation "s1_insert_early" "s2_begin" "s2_split" "s2_commit" "s1_insert_late" "s3_show"

# Cached chunk is detached, so the late row needs a new chunk
permutation "s1_insert_early" "s2_begin" "s2_detach" "s1_insert_late" "s2_commit" "s3_show"
permutation "s1_insert_early" "s2_begin" "s2_detach" "s2_commit" "s1_insert_late" "s3_show"
