# This file and its contents are licensed under the Timescale License.
# Please see the included NOTICE for copyright information and
# LICENSE-TIMESCALE for a copy of the license.

# DDL that waits behind create_compressed_chunk must be checked
# against the committed columnstore registration.

setup
{
    CREATE TABLE metrics(time timestamptz NOT NULL, device_id text, val float8);
    SELECT create_hypertable('metrics', 'time');
    ALTER TABLE metrics SET (timescaledb.compress, timescaledb.compress_orderby = 'time', timescaledb.compress_segmentby = 'device_id');
    INSERT INTO metrics VALUES ('2023-05-01 00:00:00+00', 'd1', 1.0);
    DO $$
    DECLARE
      ch regclass;
      cmp regclass;
    BEGIN
      SELECT show_chunks('metrics') INTO ch;
      PERFORM compress_chunk(ch);
      SELECT compress_relid INTO cmp FROM _timescaledb_catalog.compression_settings WHERE relid = ch;
      EXECUTE pg_catalog.format('CREATE TABLE custom_compressed(LIKE %s)', cmp);
      EXECUTE pg_catalog.format('INSERT INTO custom_compressed SELECT * FROM %s', cmp);
      PERFORM decompress_chunk(ch);
    END;
    $$;
}

teardown
{
    DROP TABLE metrics;
    DROP TABLE IF EXISTS custom_compressed;
}

session "c"
step "c_begin" { BEGIN; }
step "c_create" {
    SELECT _timescaledb_functions.create_compressed_chunk(ch, 'custom_compressed', 8192, 8192, 16384, 8192, 8192, 16384, 1, 1) IS NOT NULL AS created
    FROM show_chunks('metrics') ch;
}
step "c_commit" { COMMIT; }

session "a"
step "a_alter_type" { ALTER TABLE custom_compressed ALTER COLUMN device_id TYPE varchar; }
step "a_rename" { ALTER TABLE custom_compressed RENAME COLUMN device_id TO device; }

session "s"
step "s_columns" {
    SELECT attname, atttypid::regtype FROM pg_attribute
    WHERE attrelid = 'custom_compressed'::regclass AND attname IN ('device_id', 'device');
}
step "s_query" { SELECT device_id, val FROM metrics ORDER BY time; }

permutation "c_begin" "c_create" "a_alter_type" "c_commit" "s_columns" "s_query"
permutation "c_begin" "c_create" "a_rename" "c_commit" "s_columns" "s_query"
