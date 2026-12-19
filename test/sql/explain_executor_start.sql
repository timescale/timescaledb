-- This file and its contents are licensed under the Apache License 2.0.
-- Please see the included NOTICE for copyright information and
-- LICENSE-APACHE for a copy of the license.

-- Test printing the plan of DML on a hypertable between ExecutorStart and
-- ExecutorRun, like extensions that monitor running queries do.

\c :TEST_DBNAME :ROLE_SUPERUSER
CREATE FUNCTION explain_after_executor_start(query text, verbose bool = false) RETURNS text
AS :MODULE_PATHNAME, 'ts_test_explain_after_executor_start' LANGUAGE C STRICT VOLATILE;
SET ROLE :ROLE_DEFAULT_PERM_USER;

CREATE TABLE explain_start(time timestamptz NOT NULL UNIQUE, value int) WITH (tsdb.columnstore=false,tsdb.hypertable);
INSERT INTO explain_start VALUES ('2025-01-01', 1);

-- only check that the plan can be printed, since its child plan is a placeholder
-- until the first execution
SELECT explain_after_executor_start($$INSERT INTO explain_start VALUES ('2025-01-02', 2)$$) LIKE '%ModifyHypertable%' AS printed;
SELECT explain_after_executor_start($$INSERT INTO explain_start VALUES ('2025-01-03', 3)$$, verbose => true) LIKE '%ModifyHypertable%' AS printed;
SELECT explain_after_executor_start($$INSERT INTO explain_start VALUES ('2025-01-01', 4) ON CONFLICT (time) DO UPDATE SET value = EXCLUDED.value$$) LIKE '%ModifyHypertable%' AS printed;
SELECT explain_after_executor_start($$WITH i AS (INSERT INTO explain_start VALUES ('2025-01-04', 5) RETURNING value) SELECT * FROM i$$) LIKE '%ModifyHypertable%' AS printed;
SELECT explain_after_executor_start($$MERGE INTO explain_start t USING (VALUES ('2025-01-02'::timestamptz, 6), ('2025-01-05', 7)) s(time, value) ON t.time = s.time WHEN MATCHED THEN UPDATE SET value = s.value WHEN NOT MATCHED THEN INSERT VALUES (s.time, s.value)$$) LIKE '%ModifyHypertable%' AS printed;
SELECT explain_after_executor_start($$UPDATE explain_start SET value = 8 WHERE time = '2025-01-03'$$) LIKE '%ModifyHypertable%' AS printed;
SELECT explain_after_executor_start($$DELETE FROM explain_start WHERE time = '2025-01-04'$$) LIKE '%ModifyHypertable%' AS printed;

-- the statements were executed correctly
SELECT value, time FROM explain_start ORDER BY time;
