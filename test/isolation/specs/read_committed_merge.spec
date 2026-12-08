# This file and its contents are licensed under the Apache License 2.0.
# Please see the included NOTICE for copyright information and
# LICENSE-APACHE for a copy of the license.

# A waiting MERGE under READ COMMITTED whose target row stops matching
# must run the NOT MATCHED BY SOURCE actions on the new row version and
# the NOT MATCHED actions for the source row, like on a plain table.

setup
{
 CREATE TABLE hyper(id text, ts timestamp NOT NULL, val int);
 SELECT table_name FROM create_hypertable('hyper', 'ts', chunk_time_interval => interval '1 day');
 INSERT INTO hyper VALUES ('a', '2026-10-27 08:53:48', 1);

 CREATE TABLE plain(id text, ts timestamp NOT NULL, val int);
 INSERT INTO plain VALUES ('a', '2026-10-27 08:53:48', 1);
}

teardown
{
 DROP TABLE hyper;
 DROP TABLE plain;
}

session "s1"
step "s1_begin"		{ BEGIN; }
step "s1_update_id"	{ UPDATE hyper SET id = 'z' WHERE id = 'a'; UPDATE plain SET id = 'z' WHERE id = 'a'; }
step "s1_commit"	{ COMMIT; }

session "s2"
step "s2_merge"	{
  MERGE INTO hyper h USING (VALUES ('a', '2026-10-29 10:00'::timestamp, 5)) s(id, ts, val) ON h.id = s.id
  WHEN MATCHED THEN UPDATE SET val = s.val
  WHEN NOT MATCHED BY SOURCE THEN UPDATE SET val = h.val + 100
  WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.ts, s.val);
}
step "s2_merge_returning"	{
  MERGE INTO hyper h USING (VALUES ('a', '2026-10-29 10:00'::timestamp, 5)) s(id, ts, val) ON h.id = s.id
  WHEN MATCHED THEN UPDATE SET val = s.val
  WHEN NOT MATCHED BY SOURCE THEN DELETE
  WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.ts, s.val)
  RETURNING merge_action(), h.*;
}

session "s4"
step "s4_merge_plain"	{
  MERGE INTO plain h USING (VALUES ('a', '2026-10-29 10:00'::timestamp, 5)) s(id, ts, val) ON h.id = s.id
  WHEN MATCHED THEN UPDATE SET val = s.val
  WHEN NOT MATCHED BY SOURCE THEN UPDATE SET val = h.val + 100
  WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.ts, s.val);
}
step "s4_merge_returning_plain"	{
  MERGE INTO plain h USING (VALUES ('a', '2026-10-29 10:00'::timestamp, 5)) s(id, ts, val) ON h.id = s.id
  WHEN MATCHED THEN UPDATE SET val = s.val
  WHEN NOT MATCHED BY SOURCE THEN DELETE
  WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.ts, s.val)
  RETURNING merge_action(), h.*;
}

session "s3"
step "s3_select"	{ SELECT * FROM hyper ORDER BY id; SELECT * FROM plain ORDER BY id; }

permutation "s1_begin" "s1_update_id" "s2_merge" "s4_merge_plain"("s2_merge") "s1_commit" "s3_select"
permutation "s1_begin" "s1_update_id" "s2_merge_returning" "s4_merge_returning_plain"("s2_merge_returning") "s1_commit" "s3_select"
