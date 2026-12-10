DROP FUNCTION IF EXISTS _timescaledb_functions.get_segmentby_defaults(regclass);
DROP FUNCTION IF EXISTS _timescaledb_functions.get_orderby_defaults(regclass, text[]);

DROP VIEW IF EXISTS timescaledb_information.job_history;

CREATE TABLE _timescaledb_catalog.continuous_aggs_bucket_function (
  mat_hypertable_id integer NOT NULL,
  bucket_func text NOT NULL,
  bucket_width text NOT NULL,
  bucket_origin text,
  bucket_offset text,
  bucket_timezone text,
  bucket_fixed_width bool NOT NULL,
  CONSTRAINT continuous_aggs_bucket_function_pkey PRIMARY KEY (mat_hypertable_id),
  CONSTRAINT continuous_aggs_bucket_function_mat_hypertable_id_fkey FOREIGN KEY (mat_hypertable_id) REFERENCES _timescaledb_catalog.hypertable (id) ON DELETE CASCADE,
  CONSTRAINT continuous_aggs_bucket_function_func_check CHECK (pg_catalog.to_regprocedure(bucket_func) IS DISTINCT FROM 0)
);

-- Use the function of the version we downgrade to for filling the table
CREATE OR REPLACE FUNCTION _timescaledb_functions.cagg_get_bucket_function_info(
    mat_hypertable_id INTEGER,
    OUT bucket_func REGPROCEDURE,
    OUT bucket_width TEXT,
    OUT bucket_origin TEXT,
    OUT bucket_offset TEXT,
    OUT bucket_timezone TEXT,
    OUT bucket_fixed_width BOOLEAN
) RETURNS RECORD AS '@MODULE_PATHNAME@', 'ts_continuous_agg_get_bucket_function_info' LANGUAGE C STRICT VOLATILE;

-- Use fixed output formats and time zone so that the stored values do
-- not depend on the settings of the session running the downgrade.
SET LOCAL datestyle TO 'ISO, YMD';
SET LOCAL intervalstyle TO 'postgres';
SET LOCAL timezone TO 'UTC';

-- Reading the bucket function evaluates the view expressions, so run it as
-- the view owner. SET ROLE is not allowed inside a security definer function.
CREATE FUNCTION _timescaledb_functions.cagg_get_bucket_function_info_as_owner(
    mat_hypertable_id INTEGER,
    OUT bucket_func REGPROCEDURE,
    OUT bucket_width TEXT,
    OUT bucket_origin TEXT,
    OUT bucket_offset TEXT,
    OUT bucket_timezone TEXT,
    OUT bucket_fixed_width BOOLEAN
) RETURNS RECORD LANGUAGE SQL STRICT VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$ SELECT * FROM _timescaledb_functions.cagg_get_bucket_function_info($1) $$;

DO $$
DECLARE
  ca record;
  bf record;
  dview pg_catalog.regclass;
  owner pg_catalog.regrole;
  done boolean;
BEGIN
  FOR ca IN SELECT * FROM _timescaledb_catalog.continuous_agg
  LOOP
    -- Lock the view first so that the owner cannot change before the call
    dview := pg_catalog.format('%I.%I', ca.direct_view_schema, ca.direct_view_name)::pg_catalog.regclass;
    EXECUTE pg_catalog.format('LOCK TABLE %s IN ACCESS SHARE MODE', dview);
    SELECT relowner INTO STRICT owner FROM pg_catalog.pg_class WHERE oid = dview;
    EXECUTE pg_catalog.format('ALTER FUNCTION _timescaledb_functions.cagg_get_bucket_function_info_as_owner(integer) OWNER TO %s', owner);

    -- Roll back everything the owner changed in the session, keeping only the result
    done := false;
    BEGIN
      SELECT * INTO STRICT bf FROM _timescaledb_functions.cagg_get_bucket_function_info_as_owner(ca.mat_hypertable_id);
      done := true;
      RAISE EXCEPTION USING ERRCODE = 'TSRBK';
    EXCEPTION WHEN SQLSTATE 'TSRBK' THEN
      NULL;
    END;

    IF NOT done THEN
      RAISE EXCEPTION 'could not read the bucket function of continuous aggregate with mat_hypertable_id %', ca.mat_hypertable_id;
    END IF;

    INSERT INTO _timescaledb_catalog.continuous_aggs_bucket_function VALUES (
      ca.mat_hypertable_id,
      (pg_catalog.pg_identify_object('pg_catalog.pg_proc'::pg_catalog.regclass, bf.bucket_func::pg_catalog.oid, 0)).identity,
      bf.bucket_width,
      bf.bucket_origin::pg_catalog.timestamptz::pg_catalog.text,
      bf.bucket_offset,
      bf.bucket_timezone,
      bf.bucket_fixed_width);
  END LOOP;
END
$$;

DROP FUNCTION _timescaledb_functions.cagg_get_bucket_function_info_as_owner(integer);

SELECT pg_catalog.pg_extension_config_dump('_timescaledb_catalog.continuous_aggs_bucket_function', '');

GRANT SELECT ON TABLE _timescaledb_catalog.continuous_aggs_bucket_function TO PUBLIC;

ALTER TABLE _timescaledb_catalog.chunk DROP CONSTRAINT chunk_check;
DROP FUNCTION _timescaledb_functions.chunk_validate(regclass, integer);

ALTER TABLE _timescaledb_catalog.compression_settings DROP CONSTRAINT compression_settings_check_relid;
DROP FUNCTION _timescaledb_functions.compression_settings_validate(regclass, regclass);

ALTER TABLE _timescaledb_catalog.chunk_rewrite DROP CONSTRAINT chunk_rewrite_check;
DROP FUNCTION _timescaledb_functions.chunk_rewrite_validate(regclass, regclass);

ALTER TABLE _timescaledb_catalog.hypertable DROP CONSTRAINT hypertable_check;
DROP FUNCTION _timescaledb_functions.hypertable_validate(integer, name, name, name);

DROP FUNCTION _timescaledb_functions.relation_validate(oid, "char"[], text);
DROP FUNCTION _timescaledb_functions.owner_validate(oid, text);

ALTER TABLE _timescaledb_catalog.bgw_job DROP CONSTRAINT bgw_job_check;
DROP FUNCTION _timescaledb_functions.bgw_job_validate(regrole, name, name);

ALTER TABLE _timescaledb_catalog.continuous_agg DROP CONSTRAINT continuous_agg_check;
DROP FUNCTION _timescaledb_functions.continuous_agg_validate(integer, integer, name, name, name, name, name, name);

ALTER TABLE _timescaledb_catalog.dimension DROP CONSTRAINT dimension_validate_check;
DROP FUNCTION _timescaledb_functions.dimension_validate(integer, name, regtype, smallint, name, name, name, name);

-- Restore config check functions of jobs
DROP FUNCTION IF EXISTS @extschema@.add_job(proc REGPROC, schedule_interval INTERVAL, config JSONB, initial_start TIMESTAMPTZ, scheduled BOOL, fixed_schedule BOOL, timezone TEXT, job_name TEXT);
DROP FUNCTION IF EXISTS @extschema@.alter_job(job_id INTEGER, schedule_interval INTERVAL, max_runtime INTERVAL, max_retries INTEGER, retry_period INTERVAL, scheduled BOOL, config JSONB, next_start TIMESTAMPTZ, if_exists BOOL, fixed_schedule BOOL, initial_start TIMESTAMPTZ, timezone TEXT, job_name TEXT, config_merge JSONB);

-- Rebuild _timescaledb_catalog.bgw_job with check_schema and check_name
DROP VIEW IF EXISTS _timescaledb_config.bgw_job;
DROP VIEW IF EXISTS timescaledb_experimental.policies;

ALTER TABLE _timescaledb_internal.bgw_job_stat DROP CONSTRAINT bgw_job_stat_job_id_fkey;
ALTER TABLE _timescaledb_internal.bgw_policy_chunk_stats DROP CONSTRAINT bgw_policy_chunk_stats_job_id_fkey;

CREATE TABLE _timescaledb_catalog._tmp_bgw_job AS SELECT * FROM _timescaledb_catalog.bgw_job;

ALTER EXTENSION timescaledb DROP TABLE _timescaledb_catalog.bgw_job;
ALTER SEQUENCE _timescaledb_catalog.bgw_job_id_seq OWNED BY NONE;
DROP TABLE _timescaledb_catalog.bgw_job;

CREATE TABLE _timescaledb_catalog.bgw_job (
  id integer NOT NULL DEFAULT nextval('_timescaledb_catalog.bgw_job_id_seq'),
  application_name name NOT NULL,
  schedule_interval interval NOT NULL,
  max_runtime interval NOT NULL,
  max_retries integer NOT NULL,
  retry_period interval NOT NULL,
  proc_schema name NOT NULL,
  proc_name name NOT NULL,
  owner regrole NOT NULL DEFAULT pg_catalog.quote_ident(current_role)::regrole,
  scheduled bool NOT NULL DEFAULT TRUE,
  fixed_schedule bool not null default true,
  initial_start timestamptz,
  hypertable_id integer,
  config jsonb,
  check_schema name,
  check_name name,
  timezone text,
  -- table constraints
  CONSTRAINT bgw_job_pkey PRIMARY KEY (id),
  CONSTRAINT bgw_job_hypertable_id_fkey FOREIGN KEY (hypertable_id) REFERENCES _timescaledb_catalog.hypertable (id) ON DELETE CASCADE
);

-- Built-in policies get their check function back
INSERT INTO _timescaledb_catalog.bgw_job (id, application_name, schedule_interval, max_runtime, max_retries, retry_period, proc_schema, proc_name, owner, scheduled, fixed_schedule, initial_start, hypertable_id, config, check_schema, check_name, timezone)
SELECT j.id, j.application_name, j.schedule_interval, j.max_runtime, j.max_retries, j.retry_period, j.proc_schema, j.proc_name, j.owner, j.scheduled, j.fixed_schedule, j.initial_start, j.hypertable_id, j.config,
  CASE WHEN c.check_name IS NOT NULL THEN '_timescaledb_functions' END,
  c.check_name,
  j.timezone
FROM _timescaledb_catalog._tmp_bgw_job j
LEFT JOIN (VALUES
  ('policy_compaction', 'policy_compaction_check'),
  ('policy_compression', 'policy_compression_check'),
  ('policy_job_stat_history_retention', 'policy_job_stat_history_retention_check'),
  ('policy_refresh_continuous_aggregate', 'policy_refresh_continuous_aggregate_check'),
  ('policy_reorder', 'policy_reorder_check'),
  ('policy_retention', 'policy_retention_check')
) AS c(proc_name, check_name) ON j.proc_schema = '_timescaledb_functions' AND j.proc_name = c.proc_name;

DROP TABLE _timescaledb_catalog._tmp_bgw_job;

ALTER SEQUENCE _timescaledb_catalog.bgw_job_id_seq OWNED BY _timescaledb_catalog.bgw_job.id;

CREATE INDEX bgw_job_proc_hypertable_id_idx ON _timescaledb_catalog.bgw_job (proc_schema, proc_name, hypertable_id);

SELECT pg_catalog.pg_extension_config_dump('_timescaledb_catalog.bgw_job', 'WHERE id >= 1000');
GRANT SELECT ON _timescaledb_catalog.bgw_job TO PUBLIC;

ALTER TABLE _timescaledb_internal.bgw_job_stat ADD CONSTRAINT bgw_job_stat_job_id_fkey FOREIGN KEY (job_id) REFERENCES _timescaledb_catalog.bgw_job (id) ON DELETE CASCADE;
ALTER TABLE _timescaledb_internal.bgw_policy_chunk_stats ADD CONSTRAINT bgw_policy_chunk_stats_job_id_fkey FOREIGN KEY (job_id) REFERENCES _timescaledb_catalog.bgw_job (id) ON DELETE CASCADE;
