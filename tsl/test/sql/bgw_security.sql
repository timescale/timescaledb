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

