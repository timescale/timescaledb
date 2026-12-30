-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

-- Validate utility functions and policies for INTEGER columns
-- using chunk creation time metadata. This allows to specify
-- INTERVAL boundary for INTEGER type columns.
DROP TABLE IF EXISTS test;
CREATE TABLE test(time INTEGER, device INTEGER, temp FLOAT);
SELECT create_hypertable('test', 'time', chunk_time_interval => 10);
INSERT INTO test SELECT i, i %10, 0.10 FROM generate_series(1, 100, 1) i;
select count(*) from timescaledb_information.chunks where hypertable_name='test';

-- Validate that show_chunks/drop chunks doesn't work with existing arguments
\set ON_ERROR_STOP 0
SELECT count(*) from show_chunks('test', newer_than => INTERVAL '1 hour');
SELECT count(*) from show_chunks('test', older_than => now());
SELECT count(*) from drop_chunks('test', older_than => now());
\set ON_ERROR_STOP 1

SELECT count(*) from show_chunks('test', created_after => INTERVAL '1 hour');
SELECT count(*) from show_chunks('test', created_before => now());
SELECT count(*) from drop_chunks('test', created_before => now());
select count(*) from timescaledb_information.chunks where hypertable_name='test';

INSERT INTO test SELECT i, i %10, 0.10 FROM generate_series(1, 100, 1) i;
select count(*) from timescaledb_information.chunks where hypertable_name='test';
SELECT count(*) from drop_chunks('test', created_after => INTERVAL '1 hour');
select count(*) from timescaledb_information.chunks where hypertable_name='test';

-- retention policy
INSERT INTO test SELECT i, i %10, 0.10 FROM generate_series(1, 100, 1) i;
\set ON_ERROR_STOP 0
-- interval input for "drop_after" for INTEGER partitioning errors out
SELECT add_retention_policy('test', INTERVAL '5 seconds', true);
-- integer input for "drop_after" for INTEGER partitioning without valid
-- integer_now function errors out
SELECT add_retention_policy('test', 2000, true);
-- both drop_created_before and drop_after should error out
SELECT add_retention_policy('test', drop_after => INTERVAL '5 seconds',
    drop_created_before => INTERVAL '2 seconds');
\set ON_ERROR_STOP 1
SELECT add_retention_policy('test', drop_created_before => INTERVAL '2 seconds',
    if_not_exists => true) as drop_chunks_job_id \gset
CALL run_job(:drop_chunks_job_id);
select count(*) from timescaledb_information.chunks where hypertable_name='test';
SELECT pg_sleep(3);
CALL run_job(:drop_chunks_job_id);
select count(*) from timescaledb_information.chunks where hypertable_name='test';
-- check for WARNING/NOTICE if policy already exists
SELECT add_retention_policy('test', drop_created_before => INTERVAL '2 seconds',
    if_not_exists => true);
SELECT add_retention_policy('test', drop_created_before => INTERVAL '20 seconds',
    if_not_exists => true);
SELECT remove_retention_policy('test');

-- compression policy
ALTER TABLE test SET (timescaledb.compress);
INSERT INTO test SELECT i, i %10, 0.10 FROM generate_series(1, 100, 1) i;

-- Chunk compression status
SELECT DISTINCT compression_status FROM _timescaledb_internal.compressed_chunk_stats;

-- Compression policy
SELECT add_compression_policy('test', compress_created_before => INTERVAL '1 hour') AS compress_chunks_job_id \gset
SELECT pg_sleep(3);
CALL run_job(:compress_chunks_job_id);
-- Chunk compression status
SELECT DISTINCT compression_status FROM _timescaledb_internal.compressed_chunk_stats;
SELECT remove_compression_policy('test');
SELECT add_compression_policy('test', compress_created_before => INTERVAL '2 seconds') AS compress_chunks_job_id \gset
CALL run_job(:compress_chunks_job_id);
-- Chunk compression status
SELECT DISTINCT compression_status FROM _timescaledb_internal.compressed_chunk_stats;

-- check for WARNING/NOTICE if policy already exists
SELECT add_compression_policy('test', compress_created_before => INTERVAL '2 seconds',
    if_not_exists => true);
SELECT add_compression_policy('test', compress_created_before => INTERVAL '20 seconds',
    if_not_exists => true);
SELECT remove_compression_policy('test');

DROP TABLE test;

-- Test that alter_job works with drop_created_before on a TIMESTAMPTZ hypertable
-- Regression test for https://github.com/timescale/timescaledb/issues/9446
CREATE TABLE test_retention_ts(time TIMESTAMPTZ NOT NULL, value DOUBLE PRECISION);
SELECT create_hypertable('test_retention_ts', 'time');
SELECT add_retention_policy('test_retention_ts', drop_created_before => INTERVAL '30 days') AS ret_job_id \gset
-- This should succeed without "could not find drop_after in config for job" error
SELECT alter_job(:ret_job_id, max_retries => 5);
SELECT remove_retention_policy('test_retention_ts');
DROP TABLE test_retention_ts;

-- add_policies/alter_policies on a cagg whose hypertable has a drop_created_before retention policy
CREATE TABLE test_cagg_ret(time TIMESTAMPTZ NOT NULL, value DOUBLE PRECISION);
SELECT create_hypertable('test_cagg_ret', 'time');
SELECT add_retention_policy('test_cagg_ret', drop_created_before => INTERVAL '30 days');
CREATE MATERIALIZED VIEW test_cagg_ret_daily WITH (timescaledb.continuous) AS
SELECT time_bucket('1 day', time) AS bucket, avg(value) FROM test_cagg_ret GROUP BY 1 WITH NO DATA;
ALTER MATERIALIZED VIEW test_cagg_ret_daily SET (timescaledb.compress);
SELECT timescaledb_experimental.add_policies('test_cagg_ret_daily',
    refresh_start_offset => INTERVAL '10 days', refresh_end_offset => INTERVAL '1 day',
    compress_after => INTERVAL '20 days');
SELECT timescaledb_experimental.alter_policies('test_cagg_ret_daily',
    refresh_start_offset => INTERVAL '12 days');
SELECT timescaledb_experimental.remove_all_policies('test_cagg_ret_daily');
DROP MATERIALIZED VIEW test_cagg_ret_daily;
DROP TABLE test_cagg_ret;

-- alter_policies on a cagg that has a drop_created_before retention policy itself
CREATE TABLE test_cagg_ret2(time TIMESTAMPTZ NOT NULL, value DOUBLE PRECISION);
SELECT create_hypertable('test_cagg_ret2', 'time');
CREATE MATERIALIZED VIEW test_cagg_ret2_daily WITH (timescaledb.continuous) AS
SELECT time_bucket('1 day', time) AS bucket, avg(value) FROM test_cagg_ret2 GROUP BY 1 WITH NO DATA;
SELECT add_continuous_aggregate_policy('test_cagg_ret2_daily',
    start_offset => INTERVAL '10 days', end_offset => INTERVAL '1 day',
    schedule_interval => INTERVAL '1 hour');
SELECT add_retention_policy('test_cagg_ret2_daily', drop_created_before => INTERVAL '30 days');
SELECT timescaledb_experimental.alter_policies('test_cagg_ret2_daily',
    refresh_start_offset => INTERVAL '12 days');
-- replacing it with a drop_after policy
SELECT timescaledb_experimental.alter_policies('test_cagg_ret2_daily',
    drop_after => INTERVAL '40 days');
SELECT config FROM timescaledb_information.jobs
WHERE hypertable_name = 'test_cagg_ret2_daily' AND proc_name = 'policy_retention';
SELECT timescaledb_experimental.remove_all_policies('test_cagg_ret2_daily');
DROP MATERIALIZED VIEW test_cagg_ret2_daily;
DROP TABLE test_cagg_ret2;

-- alter_job rejects a retention policy config without drop_after
CREATE TABLE test_retention_null(time timestamptz NOT NULL, value float);
SELECT create_hypertable('test_retention_null', 'time');
SELECT add_retention_policy('test_retention_null', INTERVAL '1 year') AS ret_null_job_id \gset
\set ON_ERROR_STOP 0
SELECT alter_job(:ret_null_job_id, config_merge => '{"drop_after": null}');
\set ON_ERROR_STOP 1
DROP TABLE test_retention_null;

-- alter_policies rejects policy jobs without config
CREATE TABLE test_cagg_noconf(time TIMESTAMPTZ NOT NULL, value DOUBLE PRECISION);
SELECT create_hypertable('test_cagg_noconf', 'time');
CREATE MATERIALIZED VIEW test_cagg_noconf_daily WITH (timescaledb.continuous) AS
SELECT time_bucket('1 day', time) AS bucket, avg(value) FROM test_cagg_noconf GROUP BY 1 WITH NO DATA;
SELECT add_job('_timescaledb_functions.policy_compression', '1h') AS noconf_job \gset
SELECT _timescaledb_functions.alter_job_set_hypertable_id(:noconf_job, 'test_cagg_noconf_daily');
\set ON_ERROR_STOP 0
SELECT timescaledb_experimental.alter_policies('test_cagg_noconf_daily', refresh_start_offset => INTERVAL '12 days');
\set ON_ERROR_STOP 1
SELECT delete_job(:noconf_job);
SELECT add_job('_timescaledb_functions.policy_retention', '1h') AS noconf_job \gset
SELECT _timescaledb_functions.alter_job_set_hypertable_id(:noconf_job, 'test_cagg_noconf_daily');
\set ON_ERROR_STOP 0
SELECT timescaledb_experimental.alter_policies('test_cagg_noconf_daily', refresh_start_offset => INTERVAL '12 days');
\set ON_ERROR_STOP 1
SELECT delete_job(:noconf_job);
DROP MATERIALIZED VIEW test_cagg_noconf_daily;
DROP TABLE test_cagg_noconf;

-- add_policies/alter_policies with a hypertable retention job without drop_after
CREATE TABLE test_ht_noconf(time TIMESTAMPTZ NOT NULL, value DOUBLE PRECISION);
SELECT create_hypertable('test_ht_noconf', 'time');
CREATE MATERIALIZED VIEW test_ht_noconf_daily WITH (timescaledb.continuous) AS
SELECT time_bucket('1 day', time) AS bucket, avg(value) FROM test_ht_noconf GROUP BY 1 WITH NO DATA;
SELECT add_job('_timescaledb_functions.policy_retention', '1h') AS ht_noconf_job \gset
SELECT _timescaledb_functions.alter_job_set_hypertable_id(:ht_noconf_job, 'test_ht_noconf');
SELECT timescaledb_experimental.add_policies('test_ht_noconf_daily', refresh_start_offset => INTERVAL '10 days', refresh_end_offset => INTERVAL '1 day');
SELECT timescaledb_experimental.alter_policies('test_ht_noconf_daily', refresh_start_offset => INTERVAL '12 days');
SELECT timescaledb_experimental.remove_all_policies('test_ht_noconf_daily');
SELECT delete_job(:ht_noconf_job);
SELECT add_job('_timescaledb_functions.policy_retention', '1h', config => '{}') AS ht_noconf_job \gset
SELECT _timescaledb_functions.alter_job_set_hypertable_id(:ht_noconf_job, 'test_ht_noconf');
SELECT timescaledb_experimental.add_policies('test_ht_noconf_daily', refresh_start_offset => INTERVAL '12 days', refresh_end_offset => INTERVAL '1 day');
SELECT timescaledb_experimental.remove_all_policies('test_ht_noconf_daily');
SELECT delete_job(:ht_noconf_job);
SELECT add_job('_timescaledb_functions.policy_retention', '1h',
    config => pg_catalog.format('{"hypertable_id": %s}', id)::jsonb) AS ht_noconf_job
FROM _timescaledb_catalog.hypertable WHERE table_name = 'test_ht_noconf' \gset
SELECT _timescaledb_functions.alter_job_set_hypertable_id(:ht_noconf_job, 'test_ht_noconf');
SELECT timescaledb_experimental.add_policies('test_ht_noconf_daily');
SELECT timescaledb_experimental.remove_all_policies('test_ht_noconf_daily');
SELECT delete_job(:ht_noconf_job);
DROP MATERIALIZED VIEW test_ht_noconf_daily;
DROP TABLE test_ht_noconf;
