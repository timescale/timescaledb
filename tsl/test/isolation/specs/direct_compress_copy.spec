# This file and its contents are licensed under the Timescale License.
# Please see the included NOTICE for copyright information and
# LICENSE-TIMESCALE for a copy of the license.

setup {
  CREATE TABLE metrics (time timestamptz not null, device text, value float) WITH (tsdb.hypertable, tsdb.partition_column = 'time');
    INSERT INTO metrics (time, device, value) VALUES ('2025-01-01 00:00:00', 'd1', 0.1);
}

teardown {
  DROP TABLE metrics;
}


session "s1"
setup {
  SET timescaledb.enable_direct_compress_copy = true;
  SET timescaledb.enable_direct_compress_copy_client_sorted = true;
}

step "s1_begin" {
  BEGIN;
}

step "s1_copy" {
COPY metrics FROM PROGRAM 'seq 10 | xargs -II echo 2025-01-01 0:00:00,d1,0.5' WITH (FORMAT CSV);
}

step "s1_copy_february" {
COPY metrics FROM PROGRAM 'seq 10 | xargs -II echo 2025-02-01 0:00:00,d1,0.5' WITH (FORMAT CSV);
}

step "s1_copy_april" {
COPY metrics FROM PROGRAM 'seq 10 | xargs -II echo 2025-04-01 0:00:00,d1,0.5' WITH (FORMAT CSV);
}

step "s1_commit" {
  COMMIT;
}

session "s2"
setup {
  SET timescaledb.enable_direct_compress_copy = true;
  SET timescaledb.enable_direct_compress_copy_client_sorted = true;
}

step "s2_begin" {
  BEGIN;
}

step "s2_copy" {
COPY metrics FROM PROGRAM 'seq 10 | xargs -II echo 2025-01-01 0:00:00,d1,0.5' WITH (FORMAT CSV);
}

step "s2_copy_march" {
COPY metrics FROM PROGRAM 'seq 10 | xargs -II echo 2025-03-01 0:00:00,d1,0.5' WITH (FORMAT CSV);
}

# Empty step used to stabilize test (see isolationcheck README)
step "s2_empty" {}
step "s2_commit" {
  COMMIT;
}

session "s3"
step "s3_compress_and_insert" {
    SELECT count(compress_chunk(chunk)) FROM show_chunks('metrics') chunk;
    INSERT INTO metrics (time, device, value) VALUES ('2025-02-01 00:00:00', 'd1', 0.1);
    INSERT INTO metrics (time, device, value) VALUES ('2025-03-01 00:00:00', 'd1', 0.1);
}

step "s3_begin" {
  BEGIN;
}
step "s3_insert_april" {
    INSERT INTO metrics (time, device, value) VALUES ('2025-04-01 00:00:00', 'd1', 0.1);
}
step "s3_commit" {
  COMMIT;
}

step "s3_wp_on" { SELECT debug_waitpoint_enable('insert_create_compressed'); }
step "s3_wp_off" { SELECT debug_waitpoint_release('insert_create_compressed'); }
step "s3_show_compressed" {
    SELECT is_compressed FROM timescaledb_information.chunks WHERE hypertable_name='metrics';
}
step "s3_count" {
    SELECT count(*) FROM metrics;
}
step "s3_show_status" {
    SELECT _timescaledb_functions.chunk_status_text(chunk) AS status FROM show_chunks('metrics') chunk;
}

# test parallel insertions with direct compress copy in the same chunk
# chunk has to be precreated in this scenario otherwise there will be locking
permutation "s3_compress_and_insert" "s1_begin" "s2_begin" "s1_copy" "s2_copy" "s2_commit" "s1_commit"
# test parallel insertions into distinct chunks with direct compress copy
permutation "s3_compress_and_insert" "s1_begin" "s2_begin" "s1_copy_february" "s2_copy_march" "s2_commit" "s1_commit"
# test that two concurrent compressed copy processes synchronize on creating a compressed chunk
permutation "s3_wp_on" "s3_count" "s3_show_compressed" "s1_copy" "s2_copy" ("s1_copy") "s3_wp_off" "s2_empty" "s3_show_compressed" "s3_count"
# test direct compress copy into a new chunk that a regular insert created while the copy was waiting
permutation "s3_begin" "s3_insert_april" "s1_copy_april" "s3_commit" "s3_count" "s3_show_status"
