# This file and its contents are licensed under the Timescale License.
# Please see the included NOTICE for copyright information and
# LICENSE-TIMESCALE for a copy of the license.

# A job added while the scheduler reads its job list must still be run.
# Holding a lock on bgw_job_stat stops a starting scheduler after it has
# read bgw_job and before it has finished building its job list.

setup {
  CREATE TABLE lost_job(id int);
  CREATE PROCEDURE lost_job_proc(job_id int, config jsonb) LANGUAGE plpgsql AS $$ BEGIN END $$;

  CREATE FUNCTION wait_for_scheduler_blocked() RETURNS boolean LANGUAGE plpgsql AS $$
  BEGIN
    FOR i IN 1..200 LOOP
      IF EXISTS (
        SELECT FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
        WHERE a.application_name = 'TimescaleDB Background Worker Scheduler'
          AND a.datname = current_database()
          AND l.relation = '_timescaledb_internal.bgw_job_stat'::regclass
          AND NOT l.granted) THEN
        RETURN true;
      END IF;
      PERFORM pg_sleep(0.05);
      PERFORM pg_stat_clear_snapshot();
    END LOOP;
    RETURN false;
  END $$;

  CREATE FUNCTION wait_for_job_run(id int) RETURNS boolean LANGUAGE plpgsql AS $$
  BEGIN
    FOR i IN 1..100 LOOP
      IF EXISTS (SELECT FROM timescaledb_information.job_stats s
                 WHERE s.job_id = id AND s.total_runs > 0) THEN
        RETURN true;
      END IF;
      PERFORM pg_sleep(0.1);
    END LOOP;
    RETURN false;
  END $$;
}

teardown {
  SELECT delete_job(id) FROM lost_job;
  DROP TABLE lost_job;
  DROP PROCEDURE lost_job_proc;
  DROP FUNCTION wait_for_scheduler_blocked();
  DROP FUNCTION wait_for_job_run(int);
}

session "s1"
step "s1_lock" { BEGIN; LOCK TABLE _timescaledb_internal.bgw_job_stat IN ACCESS EXCLUSIVE MODE; }
step "s1_commit" { COMMIT; }

session "s2"
step "s2_restart" { SELECT _timescaledb_functions.restart_background_workers(); }
step "s2_wait_blocked" { SELECT wait_for_scheduler_blocked(); }

session "s3"
# Not a fixed schedule, so add_job does not write bgw_job_stat
step "s3_add_job" { INSERT INTO lost_job SELECT add_job('lost_job_proc', '1 hour', fixed_schedule => false); }

session "s4"
step "s4_check" {
  SELECT pg_reload_conf();
  SELECT wait_for_job_run((SELECT id FROM lost_job)) AS job_ran;
}

# Job added while the restarted scheduler is building its job list
permutation "s1_lock" "s2_restart" "s2_wait_blocked" "s3_add_job" "s1_commit" "s4_check"

# Job added after the scheduler has started
permutation "s2_restart" "s3_add_job" "s4_check"
