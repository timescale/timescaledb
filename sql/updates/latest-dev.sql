-- Warn about jobs that no longer run because they are owned by a superuser
DO $$
DECLARE
  job_ids text;
BEGIN
  SELECT pg_catalog.string_agg(j.id::text, ', ' ORDER BY j.id) INTO job_ids
  FROM _timescaledb_catalog.bgw_job j
  JOIN pg_catalog.pg_roles r ON r.oid = j.owner
  WHERE r.rolsuper
    AND EXISTS (
      SELECT FROM pg_catalog.pg_database d
      JOIN pg_catalog.pg_roles o ON o.oid = d.datdba
      WHERE d.datname = pg_catalog.current_database() AND NOT o.rolsuper);

  IF job_ids IS NOT NULL THEN
    RAISE WARNING 'background jobs owned by a superuser will no longer run'
    USING DETAIL = pg_catalog.format('The owner of the database is not a superuser. Affected jobs: %s.', job_ids);
  END IF;
END
$$;
