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

-- Add the missing NOT NULL constraint, which also propagates it to the chunks.
DO $$
DECLARE
  mat_ht regclass;
  colname name;
BEGIN
  FOR mat_ht, colname IN
    SELECT a.attrelid::regclass, a.attname
    FROM _timescaledb_catalog.continuous_agg ca
    JOIN _timescaledb_catalog.hypertable h ON h.id = ca.mat_hypertable_id
    JOIN pg_catalog.pg_attribute a
      ON a.attrelid = pg_catalog.format('%I.%I', h.schema_name, h.table_name)::regclass
    WHERE pg_catalog.current_setting('server_version_num')::int >= 180000
      AND a.attnum > 0
      AND a.attnotnull
      AND NOT EXISTS (
        SELECT FROM pg_catalog.pg_constraint c
        WHERE c.conrelid = a.attrelid AND c.contype = 'n' AND c.conkey = ARRAY[a.attnum])
  LOOP
    -- The column cannot contain NULLs, so add the constraint as NOT VALID
    -- to avoid scanning the chunks and mark it as valid in the catalog.
    EXECUTE pg_catalog.format('ALTER TABLE %s ADD NOT NULL %I NOT VALID', mat_ht, colname);

    UPDATE pg_catalog.pg_constraint SET convalidated = true
    WHERE contype = 'n'
      AND NOT convalidated
      AND (conrelid = mat_ht OR conrelid IN (
        SELECT inhrelid FROM pg_catalog.pg_inherits WHERE inhparent = mat_ht));
  END LOOP;
END
$$;
