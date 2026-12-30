-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

\set ROLE_ADMIN :TEST_DBNAME _admin
\c :TEST_DBNAME :ROLE_SUPERUSER

CREATE ROLE :ROLE_ADMIN LOGIN;
GRANT :ROLE_ADMIN TO :ROLE_DEFAULT_PERM_USER;

\c :TEST_DBNAME :ROLE_SUPERUSER

CREATE TABLE custom_log (ts integer, msg text);
GRANT ALL ON custom_log TO PUBLIC;

CREATE PROCEDURE custom_job(integer, jsonb) AS $$
  INSERT INTO custom_log values($1, 'custom_job');
$$ LANGUAGE SQL;

SET ROLE :ROLE_ADMIN;
SELECT add_job('custom_job', '1h') AS job_id \gset

RESET ROLE;

SELECT id, proc_name, owner FROM _timescaledb_catalog.bgw_job WHERE id = :job_id;

\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER_2

-- We should fail to execute and delete the job since we do not own it
-- or belong to the group that owns it.
\set ON_ERROR_STOP 0
CALL run_job(:job_id);
SELECT delete_job(:job_id);
\set ON_ERROR_STOP 1

\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER

-- This should succeed since the role belongs to the job owner group.
CALL run_job(:job_id);

-- This should succeed since we belong to the owners role.
SELECT delete_job(:job_id);

\c :TEST_DBNAME :ROLE_SUPERUSER

-- A superuser cannot own a job when the database owner is not a superuser
SELECT datdba::regrole AS dbowner FROM pg_database WHERE datname = current_database() \gset
ALTER DATABASE :TEST_DBNAME OWNER TO :ROLE_DEFAULT_PERM_USER;

\set ON_ERROR_STOP 0
SELECT add_job('custom_job', '1h');
\set ON_ERROR_STOP 1

SET ROLE :ROLE_DEFAULT_PERM_USER;
SELECT add_job('custom_job', '1h') AS job_id \gset
SELECT delete_job(:job_id);
RESET ROLE;

ALTER DATABASE :TEST_DBNAME OWNER TO :dbowner;

DROP ROLE :ROLE_ADMIN;

-- The config check of a superuser job is not run when the database owner is not a superuser
\c :TEST_DBNAME :ROLE_SUPERUSER
CREATE TABLE check_log (caller name);
GRANT ALL ON check_log TO PUBLIC;
CREATE FUNCTION log_check(config jsonb) RETURNS void LANGUAGE SQL AS $$
  INSERT INTO public.check_log VALUES (current_user);
$$;
SELECT add_job('custom_job', '1h', config => '{}', check_config => 'log_check') AS super_job \gset
TRUNCATE check_log;

ALTER DATABASE :TEST_DBNAME OWNER TO :ROLE_DEFAULT_PERM_USER;

\c :TEST_DBNAME :ROLE_DEFAULT_PERM_USER
\set ON_ERROR_STOP 0
SELECT job_id FROM alter_job(:super_job, config => '{"a":1}');
SELECT job_id FROM alter_job(:super_job, config_merge => '{"a":1}');
\set ON_ERROR_STOP 1
-- Changes that keep the config do not run the check
SELECT schedule_interval FROM alter_job(:super_job, schedule_interval => '2h');

\c :TEST_DBNAME :ROLE_SUPERUSER
\set ON_ERROR_STOP 0
SELECT job_id FROM alter_job(:super_job, config => '{"a":1}');
\set ON_ERROR_STOP 1
SELECT scheduled FROM alter_job(:super_job, scheduled => false);
SELECT caller FROM check_log;

ALTER DATABASE :TEST_DBNAME OWNER TO :dbowner;
SELECT delete_job(:super_job);
DROP FUNCTION log_check(jsonb);
DROP TABLE check_log;
