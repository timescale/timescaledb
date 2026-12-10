-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

\c :TEST_DBNAME :ROLE_SUPERUSER

ALTER DATABASE :TEST_DBNAME SET timezone TO 'UTC';
\c

CREATE OR REPLACE FUNCTION ts_bgw_db_scheduler_test_run_and_wait_for_scheduler_finish(timeout INT = -1, mock_start_time INT = 0) RETURNS VOID
AS :MODULE_PATHNAME LANGUAGE C VOLATILE;

CREATE OR REPLACE FUNCTION ts_bgw_db_scheduler_test_run(timeout INT = -1, mock_start_time INT = 0) RETURNS VOID
AS :MODULE_PATHNAME LANGUAGE C VOLATILE;

CREATE OR REPLACE FUNCTION ts_bgw_db_scheduler_test_wait_for_scheduler_finish() RETURNS VOID
AS :MODULE_PATHNAME LANGUAGE C VOLATILE;

CREATE OR REPLACE FUNCTION ts_bgw_params_create() RETURNS VOID AS :MODULE_PATHNAME LANGUAGE C VOLATILE;
CREATE OR REPLACE FUNCTION ts_bgw_params_destroy() RETURNS VOID AS :MODULE_PATHNAME LANGUAGE C VOLATILE;
CREATE OR REPLACE FUNCTION ts_bgw_test_job_sleep(job_id INT, config JSONB) RETURNS VOID AS :MODULE_PATHNAME LANGUAGE C VOLATILE;

CREATE OR REPLACE FUNCTION ts_bgw_params_reset_time(set_time BIGINT = 0, wait BOOLEAN = false) RETURNS VOID
AS :MODULE_PATHNAME LANGUAGE C VOLATILE;

CREATE OR REPLACE FUNCTION ts_bgw_params_mock_wait_returns_immediately(new_val INTEGER) RETURNS VOID
AS :MODULE_PATHNAME LANGUAGE C VOLATILE;

CREATE OR REPLACE FUNCTION insert_job(
       application_name NAME,
       job_type NAME,
       schedule_interval INTERVAL,
       max_runtime INTERVAL,
       retry_period INTERVAL,
       owner regrole DEFAULT pg_catalog.quote_ident(current_role)::regrole,
       scheduled BOOL DEFAULT true,
       fixed_schedule BOOL DEFAULT true
)
RETURNS INT LANGUAGE SQL SECURITY DEFINER AS
$$
  INSERT INTO _timescaledb_catalog.bgw_job(application_name,schedule_interval,max_runtime,max_retries,
  retry_period,proc_name,proc_schema,owner,scheduled,fixed_schedule,initial_start)
  VALUES($1,$3,$4,5,$5,$2,'public',$6,$7,$8,'2000-01-01 00:00:00.1+00'::timestamptz) RETURNING id;
$$;

\set WAIT_ON_JOB 0
\set IMMEDIATELY_SET_UNTIL 1
\set WAIT_FOR_OTHER_TO_ADVANCE 2

CREATE FUNCTION get_application_pid(app_name TEXT) RETURNS INTEGER LANGUAGE SQL AS
$BODY$
    SELECT pid FROM pg_stat_activity WHERE application_name = app_name;
$BODY$;

CREATE FUNCTION wait_application_pid(app_name TEXT, wait_for_start BOOLEAN = true) RETURNS INTEGER LANGUAGE PLPGSQL AS
$BODY$
DECLARE
    r INTEGER;
BEGIN
    FOR i in 1..10
    LOOP
        SELECT get_application_pid(app_name) INTO r;
        IF (wait_for_start AND r IS NULL) OR (NOT wait_for_start AND r IS NOT NULL) THEN
            PERFORM pg_sleep(0.1);
            PERFORM pg_stat_clear_snapshot();
        ELSE
            RETURN r;
        END IF;
    END LOOP;
    RETURN NULL;
END
$BODY$;

CREATE FUNCTION wait_for_logentry(job_id INTEGER) RETURNS TEXT LANGUAGE PLPGSQL AS
$BODY$
DECLARE
  app_name TEXT;
  message TEXT;
BEGIN
    SELECT application_name INTO app_name FROM _timescaledb_catalog.bgw_job WHERE id = job_id;

    FOR i in 1..10
    LOOP
        SELECT msg INTO message FROM bgw_log WHERE application_name = app_name ORDER BY msg_no DESC LIMIT 1;
        IF FOUND THEN
          RETURN message;
        END IF;
        PERFORM pg_sleep(0.1);
    END LOOP;
    RETURN NULL;
END
$BODY$;

CREATE FUNCTION wait_for_timer_to_run(started_at INTEGER, spins INTEGER=:TEST_SPINWAIT_ITERS) RETURNS BOOLEAN LANGUAGE PLPGSQL AS
$BODY$
DECLARE
	num_runs INTEGER;
	message TEXT;
BEGIN
	select format('[TESTING] Wait until %%, started at %s', started_at) into message;
	FOR i in 1..spins
	LOOP
	SELECT COUNT(*) from bgw_log where msg LIKE message INTO num_runs;
	if (num_runs > 0) THEN
		RETURN true;
	ELSE
		PERFORM pg_sleep(0.1);
	END IF;
	END LOOP;
	RETURN false;
END
$BODY$;

CREATE TABLE public.bgw_log(
    msg_no INT,
    mock_time BIGINT,
    application_name TEXT,
    msg TEXT
);

CREATE TABLE public.bgw_dsm_handle_store(
    handle BIGINT
);

INSERT INTO public.bgw_dsm_handle_store VALUES (0);
GRANT ALL ON public.bgw_log, public.bgw_dsm_handle_store TO :ROLE_DEFAULT_PERM_USER;
SELECT ts_bgw_params_create();

DELETE FROM _timescaledb_catalog.bgw_job;
TRUNCATE _timescaledb_internal.bgw_job_stat;
TRUNCATE _timescaledb_internal.bgw_job_stat_history;

-- A terminated worker keeps its execution start, history id, and pid when the
-- job list is reloaded while it is running. With execution logging off, the
-- scheduler writes the failure row itself.
\c :TEST_DBNAME :ROLE_SUPERUSER
ALTER SYSTEM SET timescaledb.enable_job_execution_logging TO off;
SELECT pg_reload_conf();
\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER

SELECT ts_bgw_params_mock_wait_returns_immediately(:WAIT_FOR_OTHER_TO_ADVANCE);
SELECT ts_bgw_params_reset_time(100000);
SELECT add_job('ts_bgw_test_job_sleep', '1h', initial_start => '2000-01-01 00:00:00.1+00'::timestamptz) AS reload_job_id \gset
SELECT ts_bgw_db_scheduler_test_run(600);
SELECT wait_for_logentry(:reload_job_id);
SELECT wait_application_pid('User-Defined Action [' || :reload_job_id || ']') AS reload_worker_pid \gset

-- Adding another job invalidates the scheduler's job list while the first job
-- is running. Wake the scheduler and wait until it has processed the reload.
SELECT add_job('ts_bgw_test_job_sleep', '1h', scheduled => false) AS reload_trigger_job_id \gset
SELECT ts_bgw_params_reset_time(150000, true);
SELECT wait_for_timer_to_run(150000);

SELECT pg_terminate_backend(:reload_worker_pid);
SELECT ts_bgw_params_reset_time(700000, true);
SELECT ts_bgw_db_scheduler_test_wait_for_scheduler_finish();

\c :TEST_DBNAME :ROLE_SUPERUSER
SELECT pid = :reload_worker_pid AS preserved_pid,
       execution_start = '2000-01-01 00:00:00.1+00'::timestamptz AS preserved_start,
       execution_finish IS NOT NULL AS finished,
       succeeded IS FALSE AS marked_failed
FROM _timescaledb_internal.bgw_job_stat_history
WHERE job_id = :reload_job_id;

-- With execution logging on, the worker inserts the history row when it
-- starts. The scheduler must finish that row instead of losing its id in the
-- reload.
\c :TEST_DBNAME :ROLE_SUPERUSER
ALTER SYSTEM SET timescaledb.enable_job_execution_logging TO on;
SELECT pg_reload_conf();

DELETE FROM _timescaledb_catalog.bgw_job;
TRUNCATE _timescaledb_internal.bgw_job_stat;
TRUNCATE _timescaledb_internal.bgw_job_stat_history;
TRUNCATE bgw_log;

\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER

SELECT ts_bgw_params_reset_time(100000);
SELECT add_job('ts_bgw_test_job_sleep', '1h', initial_start => '2000-01-01 00:00:00.1+00'::timestamptz) AS reload_logged_job_id \gset
SELECT ts_bgw_db_scheduler_test_run(600);
SELECT wait_for_logentry(:reload_logged_job_id);
SELECT wait_application_pid('User-Defined Action [' || :reload_logged_job_id || ']') AS reload_logged_worker_pid \gset

SELECT add_job('ts_bgw_test_job_sleep', '1h', scheduled => false) AS reload_logged_trigger_job_id \gset
SELECT ts_bgw_params_reset_time(150000, true);
SELECT wait_for_timer_to_run(150000);

SELECT pg_terminate_backend(:reload_logged_worker_pid);
SELECT ts_bgw_params_reset_time(700000, true);
SELECT ts_bgw_db_scheduler_test_wait_for_scheduler_finish();

\c :TEST_DBNAME :ROLE_SUPERUSER
SELECT pid = :reload_logged_worker_pid AS preserved_pid,
       execution_start = '2000-01-01 00:00:00.1+00'::timestamptz AS preserved_start,
       execution_finish IS NOT NULL AS finished,
       succeeded IS FALSE AS marked_failed
FROM _timescaledb_internal.bgw_job_stat_history
WHERE job_id = :reload_logged_job_id;

-- A scheduler restarted after a crash reports the crash using the persisted
-- last_start from bgw_job_stat rather than a zeroed execution start.
\c :TEST_DBNAME :ROLE_SUPERUSER
ALTER SYSTEM SET timescaledb.enable_job_execution_logging TO off;
SELECT pg_reload_conf();

DELETE FROM _timescaledb_catalog.bgw_job;
TRUNCATE _timescaledb_internal.bgw_job_stat;
TRUNCATE _timescaledb_internal.bgw_job_stat_history;
TRUNCATE bgw_log;

\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER

SELECT ts_bgw_params_mock_wait_returns_immediately(:IMMEDIATELY_SET_UNTIL);
SELECT ts_bgw_params_reset_time(100000);
SELECT insert_job('crash_job', 'bgw_test_job_1', INTERVAL '1h', INTERVAL '1h', INTERVAL '1h') AS crash_job_id \gset

\c :TEST_DBNAME :ROLE_SUPERUSER
INSERT INTO _timescaledb_internal.bgw_job_stat
(job_id, last_start, last_finish, next_start, last_successful_finish,
 last_run_success, total_runs, total_duration, total_duration_failures,
 total_successes, total_failures, total_crashes, consecutive_failures,
 consecutive_crashes, flags)
VALUES (:crash_job_id, '2000-01-01 00:00:00.1+00', '-infinity', '-infinity',
        '-infinity', false, 1, '0'::interval, '0'::interval, 0, 0, 1, 0, 1, 0);

\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
SELECT ts_bgw_db_scheduler_test_run_and_wait_for_scheduler_finish(25);

\c :TEST_DBNAME :ROLE_SUPERUSER
SELECT execution_start = '2000-01-01 00:00:00.1+00'::timestamptz AS persisted_start,
       execution_finish IS NOT NULL AS finished,
       succeeded IS FALSE AS marked_failed
FROM _timescaledb_internal.bgw_job_stat_history
WHERE job_id = :crash_job_id;

-- With execution logging on, the restarted scheduler finds the open history
-- row for the crashed run and finishes it.
\c :TEST_DBNAME :ROLE_SUPERUSER
ALTER SYSTEM SET timescaledb.enable_job_execution_logging TO on;
SELECT pg_reload_conf();

DELETE FROM _timescaledb_catalog.bgw_job;
TRUNCATE _timescaledb_internal.bgw_job_stat;
TRUNCATE _timescaledb_internal.bgw_job_stat_history;
TRUNCATE bgw_log;

\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER

SELECT ts_bgw_params_mock_wait_returns_immediately(:IMMEDIATELY_SET_UNTIL);
SELECT ts_bgw_params_reset_time(100000);
SELECT insert_job('crash_logged_job', 'bgw_test_job_1', INTERVAL '1h', INTERVAL '1h', INTERVAL '1h') AS crash_logged_job_id \gset

\c :TEST_DBNAME :ROLE_SUPERUSER
INSERT INTO _timescaledb_internal.bgw_job_stat
(job_id, last_start, last_finish, next_start, last_successful_finish,
 last_run_success, total_runs, total_duration, total_duration_failures,
 total_successes, total_failures, total_crashes, consecutive_failures,
 consecutive_crashes, flags)
VALUES (:crash_logged_job_id, '2000-01-01 00:00:00.1+00', '-infinity', '-infinity',
        '-infinity', false, 1, '0'::interval, '0'::interval, 0, 0, 1, 0, 1, 0);

INSERT INTO _timescaledb_internal.bgw_job_stat_history
(job_id, pid, execution_start)
VALUES (:crash_logged_job_id, 123456, '2000-01-01 00:00:00.1+00');

\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
SELECT ts_bgw_db_scheduler_test_run_and_wait_for_scheduler_finish(25);

\c :TEST_DBNAME :ROLE_SUPERUSER
SELECT count(*) = 1 AS one_history_row,
       bool_and(pid = 123456) AS preserved_pid,
       bool_and(execution_start = '2000-01-01 00:00:00.1+00'::timestamptz) AS persisted_start,
       bool_and(execution_finish IS NOT NULL) AS finished,
       bool_and(succeeded IS FALSE) AS marked_failed
FROM _timescaledb_internal.bgw_job_stat_history
WHERE job_id = :crash_logged_job_id;

\c :TEST_DBNAME :ROLE_SUPERUSER
ALTER SYSTEM RESET timescaledb.enable_job_execution_logging;
SELECT pg_reload_conf();

SELECT ts_bgw_params_destroy();
