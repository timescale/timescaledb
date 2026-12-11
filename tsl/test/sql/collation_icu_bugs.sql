-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

-- Test for #10754: Gapfill query should correctly group by a text column with nondeterministic collation
create collation nocase (provider = icu, locale = 'und-u-ks-level2', deterministic = false);

-- Group on column declared with nocase collation
CREATE TABLE t_10754 (ts int8 NOT NULL, g text COLLATE nocase, v int);
INSERT INTO t_10754 VALUES (0, 'a', 1), (2, 'A', 2), (4, 'a', 3);

-- Should be 5 rows for one group, with 'a' and 'A' belonging to the same group
SELECT g, time_bucket_gapfill(1, ts, 0, 5) AS b, count(*), locf(min(v))
FROM t_10754 GROUP BY g, b ORDER BY b, g;

drop table t_10754 cascade;

-- Group on column with nocase collation applied in the query
CREATE TABLE t_10754 (ts int8 NOT NULL, g text, v int);
INSERT INTO t_10754 VALUES (0, 'a', 1), (2, 'A', 2), (4, 'a', 3);

-- Should be 5 rows for one group, with 'a' and 'A' belonging to the same group
SELECT g COLLATE nocase, time_bucket_gapfill(1, ts, 0, 5) AS b, count(*), locf(min(v))
FROM t_10754 GROUP BY g COLLATE nocase, b ORDER BY b, g;

drop table t_10754 cascade;

drop collation nocase;

