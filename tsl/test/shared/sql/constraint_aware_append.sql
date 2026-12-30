-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

-- test handling of ConstraintAwareAppend -> Sort -> Result -> Scan
-- issue 5739
CREATE TABLE ca_append_result(time timestamptz NULL, device text, value float);
SELECT table_name FROM create_hypertable('ca_append_result', 'time');
ALTER TABLE ca_append_result SET (timescaledb.compress);

INSERT INTO ca_append_result SELECT '2000-01-03','d1',0.3;
SELECT count(compress_chunk(ch)) AS compressed FROM show_chunks('ca_append_result') ch;
INSERT INTO ca_append_result SELECT '2000-01-13','d1',0.6;

SET enable_seqscan TO FALSE;
SELECT time_bucket('20d',time) AS day from ca_append_result WHERE time > '1900-01-01'::text::timestamp GROUP BY day;
RESET enable_seqscan;

DROP TABLE ca_append_result;


-- repeated execution of a prepared statement with a PlaceHolderVar in the chunk quals
CREATE TABLE ca_append_phv(time timestamptz NOT NULL, value int);
SELECT table_name FROM create_hypertable('ca_append_phv', 'time', chunk_time_interval => interval '1 day');
INSERT INTO ca_append_phv SELECT t, 1 FROM generate_series('2024-01-01'::timestamptz, '2024-01-05', '6 hours') t;
CREATE TABLE ca_append_phv_ref(id int);
INSERT INTO ca_append_phv_ref VALUES (1);

SET timescaledb.enable_chunk_append = off;
PREPARE ca_append_phv_stmt AS
SELECT count(*) FROM (
  SELECT * FROM ca_append_phv_ref r
  LEFT JOIN (SELECT time, coalesce(value, 0) AS v FROM ca_append_phv) s ON true
  WHERE s.v = 1 AND s.time < now()
  OFFSET 0
) sub;
EXPLAIN (buffers off, costs off) EXECUTE ca_append_phv_stmt;
EXECUTE ca_append_phv_stmt;
EXECUTE ca_append_phv_stmt;
DEALLOCATE ca_append_phv_stmt;
RESET timescaledb.enable_chunk_append;

DROP TABLE ca_append_phv, ca_append_phv_ref;
