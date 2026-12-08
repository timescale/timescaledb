-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

--
-- Setup for testing bgw jobs ---
--
\c :TEST_DBNAME :ROLE_SUPERUSER

CREATE OR REPLACE FUNCTION ts_test_next_scheduled_execution_slot(schedule_interval INTERVAL, finish_time TIMESTAMPTZ, initial_start TIMESTAMPTZ, timezone TEXT = NULL)
RETURNS TIMESTAMPTZ AS :MODULE_PATHNAME LANGUAGE C VOLATILE;

-- follow exactly cagg_bgw_drop_chunks

-- Remove any default jobs, e.g., telemetry
DELETE FROM _timescaledb_catalog.bgw_job;
TRUNCATE _timescaledb_internal.bgw_job_stat;

create or replace procedure job_long(jobid int, config jsonb) language plpgsql as $$
begin
perform pg_sleep(2);
end
$$;

create or replace procedure job_short(jobid int, config jsonb) language plpgsql as $$
begin
perform pg_sleep(0.1);
end
$$;

select * from _timescaledb_internal.bgw_job_stat;

-- add job that has a runtime well under the schedule interval
select now() as initial_start \gset

select add_job('job_short', schedule_interval => INTERVAL '15 seconds', initial_start => :'initial_start'::timestamptz) as short_job_fixed \gset
select add_job('job_short', schedule_interval => INTERVAL '15 seconds', initial_start => :'initial_start'::timestamptz, fixed_schedule => false) as short_job_drifting \gset
-- add job that runs for longer than the schedule interval
select add_job('job_long', schedule_interval => INTERVAL '1 second', initial_start => now()) as long_job_fixed \gset

-- Add the jobs before starting the scheduler, so it starts them right away
SELECT _timescaledb_functions.start_background_workers();

select initial_start as initial_start_given from timescaledb_information.jobs where job_id = :short_job_fixed \gset

-- wait for the job to run
SELECT test.wait_for_job_to_run(:short_job_fixed, 1);
SELECT test.wait_for_job_to_run(:short_job_drifting, 1);
-- select ts_bgw_db_scheduler_test_run_and_wait_for_scheduler_finish(15000);

select next_start as next_start_short from timescaledb_information.job_stats where job_id = :short_job_fixed \gset
-- verify the next_start is 15 seconds after the initial_start for the fixed schedule job
select :'next_start_short'::timestamptz - :'initial_start_given'::timestamptz as schedule_diff;
-- test job that runs for longer than the schedule interval
select test.wait_for_job_to_run(:long_job_fixed, 1);

select initial_start as initial_start_long from timescaledb_information.jobs where job_id = :long_job_fixed \gset
-- The next run can start right after a run finishes, and starting a run
-- resets last_finish and next_start. Read them only from a finished run.
select last_finish as last_finish_long, next_start as next_start_long
from test.wait_for_finished_run(:long_job_fixed) \gset
-- The run took longer than the schedule interval, so the next start skips the
-- slots it ran over and is the first slot after the run finished
select :'next_start_long'::timestamptz - :'initial_start_long'::timestamptz > INTERVAL '1 second' as skipped_slot,
       :'next_start_long'::timestamptz = ts_test_next_scheduled_execution_slot(INTERVAL '1 second',
         :'last_finish_long'::timestamptz, :'initial_start_long'::timestamptz) as first_slot_after_finish;
-- stop the job so it does not keep running for the rest of the test
select scheduled from alter_job(:long_job_fixed, scheduled => false);

-- test some possible schedule_interval, finish_time, initial_start combinations
SET timezone = 'UTC';
-- want to execute on the 15th of the month
select ts_test_next_scheduled_execution_slot('1 month', '2022-09-16 13:21:34+00'::timestamptz, '2022-09-15 19:00:00+00'::timestamptz);
-- ..or the first of the month
select ts_test_next_scheduled_execution_slot('1 month', '2022-09-01 19:21:34+00'::timestamptz, '2022-09-01 19:00:00+00'::timestamptz);
-- want to execute on Sundays (2022-09-04 is a Sunday)
select extract(dow from date '2022-09-04') = 0;
select ts_test_next_scheduled_execution_slot('1 week', '2022-09-22 13:21:34+00'::timestamptz, '2022-09-04 19:00:00+00'::timestamptz);
-- want to execute at 6am every day
select ts_test_next_scheduled_execution_slot('1d', '2022-09-21 13:21:34+00'::timestamptz, '2022-09-21 06:00:00+00'::timestamptz);
-- test what happens across DST
-- go from +1 to +2
set timezone to 'Europe/Berlin';
-- DST switch on March 27th 2022
select ts_test_next_scheduled_execution_slot('1 week', '2022-03-23 09:21:34 CET'::timestamptz, '2022-03-23 09:00:00 CET'::timestamptz) as t1 \gset
select ts_test_next_scheduled_execution_slot('1 week', '2022-03-23 09:21:34 CET'::timestamptz, '2022-03-23 09:00:00 CET'::timestamptz, timezone => 'Europe/Berlin')
as t1_tz \gset
select :'t1' as without_timezone, :'t1_tz' as with_timezone;
select ts_test_next_scheduled_execution_slot('1 week', :'t1'::timestamptz, '2022-03-23 09:00:00+01'::timestamptz) as t2 \gset
select ts_test_next_scheduled_execution_slot('1 week', :'t1_tz'::timestamptz, '2022-03-23 09:00:00+01'::timestamptz, timezone => 'Europe/Berlin') as t2_tz \gset
select :'t2' as without_timezone, :'t2_tz' as with_timezone;
select ts_test_next_scheduled_execution_slot('1 week', :'t2'::timestamptz, '2022-03-23 09:00:00+01'::timestamptz) as t3 \gset
select ts_test_next_scheduled_execution_slot('1 week', :'t2_tz'::timestamptz, '2022-03-23 09:00:00+01'::timestamptz, timezone => 'Europe/Berlin') as t3_tz \gset
select :'t3' as without_timezone, :'t3_tz' as with_timezone;

-- go from +2 to +1
-- DST switch on October 30th 2022
select ts_test_next_scheduled_execution_slot('1 week', '2022-10-29 09:21:34+02'::timestamptz, '2022-10-29 09:00:00+02'::timestamptz) as t1 \gset
select ts_test_next_scheduled_execution_slot('1 week', '2022-10-29 09:21:34+02'::timestamptz, '2022-10-29 09:00:00+02'::timestamptz, 'Europe/Berlin')
as t1_tz \gset
select :'t1' as without_timezone, :'t1_tz' as with_timezone;
select ts_test_next_scheduled_execution_slot('1 week', :'t1'::timestamptz, '2022-10-29 09:00:00+02'::timestamptz) as t2 \gset
select ts_test_next_scheduled_execution_slot('1 week', :'t1_tz'::timestamptz, '2022-10-29 09:00:00+02'::timestamptz, 'Europe/Berlin') as t2_tz \gset
select :'t2' as without_timezone, :'t2_tz' as with_timezone;
select ts_test_next_scheduled_execution_slot('1 week', :'t2'::timestamptz, '2022-10-29 09:00:00+02'::timestamptz) as t3 \gset
select ts_test_next_scheduled_execution_slot('1 week', :'t2_tz'::timestamptz, '2022-10-29 09:00:00+02'::timestamptz, 'Europe/Berlin') as t3_tz \gset
select :'t3' as without_timezone, :'t3_tz' as with_timezone;

\set ON_ERROR_STOP 0
-- test some unacceptable values for schedule interval
select add_job('job_short', schedule_interval => interval '1 month 1week', initial_start => :'initial_start'::timestamptz);

\set client_min_messages = DEBUG;

select '2023-01-02 11:53:19.059771+02'::timestamptz as finish_time \gset

-- years
select ts_test_next_scheduled_execution_slot('1 year', :'finish_time'::timestamptz, :'finish_time'::timestamptz - interval '3 sec');
select ts_test_next_scheduled_execution_slot('2 year', :'finish_time'::timestamptz, :'finish_time'::timestamptz - interval '3 sec');
select ts_test_next_scheduled_execution_slot('10 year', :'finish_time'::timestamptz, :'finish_time'::timestamptz - interval '3 sec');
-- weeks
select ts_test_next_scheduled_execution_slot('1 week', :'finish_time'::timestamptz, :'finish_time'::timestamptz - interval '3 sec');
select ts_test_next_scheduled_execution_slot('2 week', :'finish_time'::timestamptz, :'finish_time'::timestamptz - interval '3 sec');
select ts_test_next_scheduled_execution_slot('2 week', :'finish_time'::timestamptz, :'finish_time'::timestamptz - interval '3 sec');
-- months
select ts_test_next_scheduled_execution_slot('10 month', :'finish_time'::timestamptz, :'finish_time'::timestamptz - interval '3 sec');
select ts_test_next_scheduled_execution_slot('10 month', :'finish_time'::timestamptz, :'finish_time'::timestamptz - interval '3 sec', 'Europe/Athens');
select ts_test_next_scheduled_execution_slot('2 month', :'finish_time'::timestamptz, :'finish_time'::timestamptz - interval '3 sec');
select ts_test_next_scheduled_execution_slot('2 month', :'finish_time'::timestamptz, :'finish_time'::timestamptz - interval '3 sec', 'Europe/Athens');

-- schedule interval with opposite signs steps by a fixed length across a DST change
SET timezone TO 'Europe/Berlin';
SELECT ts_test_next_scheduled_execution_slot('1 day -23 hours', '2022-03-26 03:30+01', '2022-03-01 00:00+01');
SELECT ts_test_next_scheduled_execution_slot('1 day -23 hours', '2022-03-26 03:30+01', '2022-03-01 00:00+01', 'Europe/Berlin');
SELECT ts_test_next_scheduled_execution_slot('1 day -23 hours', '2022-03-27 01:30+01', '2022-03-01 00:00+01', 'Europe/Berlin');
RESET timezone;

-- reject negative schedule intervals for fixed schedules
\set ON_ERROR_STOP 0
SELECT add_job('job_short', schedule_interval => interval '-1 day 23 hours', initial_start => :'initial_start'::timestamptz);
SELECT add_job('job_short', schedule_interval => interval '-1 month', initial_start => :'initial_start'::timestamptz);
SELECT add_job('job_short', schedule_interval => interval '0', initial_start => :'initial_start'::timestamptz);
SELECT add_job('job_short', schedule_interval => interval '1 day -24 hours', initial_start => :'initial_start'::timestamptz);
\set ON_ERROR_STOP 1
SELECT add_job('job_short', schedule_interval => interval '1 day -23 hours', initial_start => :'initial_start'::timestamptz) AS neg_job \gset
SELECT add_job('job_short', schedule_interval => interval '-1 day 23 hours', fixed_schedule => false) AS neg_job_drifting \gset
\set ON_ERROR_STOP 0
SELECT schedule_interval FROM alter_job(:neg_job, schedule_interval => interval '-1 day 23 hours');
SELECT fixed_schedule FROM alter_job(:neg_job_drifting, fixed_schedule => true, initial_start => :'initial_start'::timestamptz);
\set ON_ERROR_STOP 1
SELECT schedule_interval FROM alter_job(:neg_job, schedule_interval => interval '2 days');
SELECT delete_job(:neg_job);
SELECT delete_job(:neg_job_drifting);

-- compression policy on a hypertable with a 1 microsecond chunk interval
CREATE TABLE tiny_chunks(time timestamptz NOT NULL, value int);
SELECT FROM create_hypertable('tiny_chunks', 'time', chunk_time_interval => 1);
ALTER TABLE tiny_chunks SET (timescaledb.compress);
SELECT add_compression_policy('tiny_chunks', interval '1 day', initial_start => :'initial_start'::timestamptz) AS tiny_job \gset
SELECT schedule_interval FROM _timescaledb_config.bgw_job WHERE id = :tiny_job;
DROP TABLE tiny_chunks;
