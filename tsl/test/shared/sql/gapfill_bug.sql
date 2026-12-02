-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

-- Fix for issue #6078: crash in "time_bucket_gapfil"
-- with "locf" using NULL value and NULLs treated as missing.

create table tw(id varchar, time timestamp, value float);
insert into tw values ('uuid', '2023-09-15 12:00'::timestamp, 147673::float), ('uuid', '2023-09-15 12:52', 149400);

SET timezone TO 'Europe/Berlin';

-- Losf lookup query being a SubPlan as it has a predicate over correlated variable
-- We call Locf calculation for a "gapfill_start" tuple retrived from the input to override its NULL value,
-- rather than for a tuple generated to fill the gaps.
-- We used to crash in this scenario due to pointing to a wrong tuple slot. Should work OK now.
SELECT id,
  time_bucket_gapfill('10min'::interval, time, '2023-09-15 12:50', '2023-09-15 12:53') AS bucket,
  locf(null::float, (SELECT p.value FROM tw AS p WHERE p.id = tw.id  ORDER BY 1 LIMIT 1), true) AS value
FROM tw GROUP BY 1,2;

-- Should return same result for simpler Losf lookup query
SELECT id,
  time_bucket_gapfill('10min'::interval, time, '2023-09-15 12:50', '2023-09-15 12:53') AS bucket,
  locf(null::float, (SELECT p.value FROM tw AS p  ORDER BY 1 LIMIT 1), true) AS value
FROM tw GROUP BY 1,2;

-- Should return same result when using CTE instead of input table
WITH data (id, time, value) AS (
  VALUES ('uuid', '2023-09-15 12:00'::timestamp, 147673::float), ('uuid', '2023-09-15 12:52', 149400)
)
SELECT id,
  time_bucket_gapfill('10min'::interval, time, '2023-09-15 12:50', '2023-09-15 12:53') AS bucket,
  locf(null::float, (SELECT p.value FROM data AS p WHERE p.id = data.id ORDER BY 1 LIMIT 1), true) AS value
FROM data GROUP BY 1,2;

-- Pick an average value instead of min
WITH data (id, time, value) AS (
  VALUES ('uuid', '2023-09-15 12:00'::timestamp, 147673::float), ('uuid', '2023-09-15 12:52', 149400)
)
SELECT id,
  time_bucket_gapfill('10min'::interval, time, '2023-09-15 12:50', '2023-09-15 12:53') AS bucket,
  locf(null::float, (SELECT avg(p.value) FROM data AS p WHERE p.id = data.id), true) AS value
FROM data GROUP BY 1,2;

-- Call Locf both for filling gaps and setting the non-NULL value for "gapfill_start" tuple
WITH data (id, time, value) AS (
  VALUES ('uuid', '2023-09-15 12:00'::timestamp, 147673::float), ('uuid', '2023-09-15 12:52', 149400)
)
SELECT id,
  time_bucket_gapfill('1min'::interval, time, '2023-09-15 12:50', '2023-09-15 12:53') AS bucket,
  locf(null::float, (SELECT avg(p.value) FROM data AS p WHERE p.id = data.id), true) AS value
FROM data GROUP BY 1,2;

-- Use Locf lookup for multiple groupby values, use 2nd groupby column as a correlation var in the lookup
-- Make sure correlation var is obtained from correct tuple passed to Locf lookup expression
WITH data (id, gr, time, value) AS (
  VALUES ('uuid', 12, '2023-09-15 12:00'::timestamp, 147673::float), ('uuid', 14, '2023-09-15 12:52', 149400)
)
SELECT id, gr,
  time_bucket_gapfill('10min'::interval, time, '2023-09-15 12:50', '2023-09-15 12:53') AS bucket,
  locf(null::float, (SELECT p.value FROM data AS p where p.gr = data.gr ORDER BY 1 desc LIMIT 1), true) AS value
FROM data GROUP BY 1,2,3 ORDER BY 1,2,3;

-- Same but use two correlation vars in Locf lookup
WITH data (id, gr, time, value) AS (
  VALUES ('uuid', 12, '2023-09-15 12:00'::timestamp, 147673::float), ('uuid', 14, '2023-09-15 12:52', 149400)
)
SELECT id, gr,
  time_bucket_gapfill('10min'::interval, time, '2023-09-15 12:50', '2023-09-15 12:53') AS bucket,
  locf(null::float, (SELECT p.value FROM data AS p where p.gr = data.gr and p.id = data.id ORDER BY 1 desc LIMIT 1), true) AS value
FROM data GROUP BY 1,2,3 ORDER BY 1,2,3;

drop table tw cascade;
RESET timezone;

-- Fix for 2nd issue reported in #4894: "time_bucket_gapfil" with "locf/interpolate"
-- using out-of-order and repeated columns, resulting in below error:
-- ERROR: attribute 5 of type record has wrong type

-- Should return correct data with no error
WITH el_data(time,position_id,measurement_value,measurement_type,src_mac_id,stream_index,delta) AS(
VALUES
('2025-07-05 23:57:19.000000 +00:00'::timestamptz,'2da82d12-5ceb-4470-b60b-9660b755d052'::uuid,26.5::numeric,'temperature_ambient','FFFF000D6F4DA7B2',3,-900),
('2025-07-06 00:12:19.000000 +00:00'::timestamptz,'2da82d12-5ceb-4470-b60b-9660b755d052'::uuid,26.5::numeric,'temperature_ambient','FFFF000D6F4DA7B2',3,-901),
('2025-07-06 00:27:20.000000 +00:00'::timestamptz,'2da82d12-5ceb-4470-b60b-9660b755d052'::uuid,26.5::numeric,'temperature_ambient','FFFF000D6F4DA7B2',3,-3110560),
('2025-07-06 00:06:12.000000 +00:00'::timestamptz,'9f2e566b-8c26-4ead-ad24-12841c79a932'::uuid,25.5::numeric,'temperature_ambient','FFFF000D6F4DA7B2',3,-900),
('2025-07-06 00:21:12.000000 +00:00'::timestamptz,'9f2e566b-8c26-4ead-ad24-12841c79a932'::uuid,25.5::numeric,'temperature_ambient','FFFF000D6F4DA7B2',3,-3110928),
('2025-07-06 00:02:57.000000 +00:00'::timestamptz,'09ca0d92-1eb5-4d07-adbc-2bb500817cc7'::uuid,26.5::numeric,'temperature_ambient','FFFF000D6F4DA7B2',3,-901),
('2025-07-06 00:17:58.000000 +00:00'::timestamptz,'09ca0d92-1eb5-4d07-adbc-2bb500817cc7'::uuid,26.5::numeric,'temperature_ambient','FFFF000D6F4DA7B2',3,-3111122),
('2025-07-06 00:06:02.000000 +00:00'::timestamptz,'e0145b95-6faa-4eb3-815d-5d0a91ba909c'::uuid,24::numeric,'temperature_ambient','FFFF000D6F4DA7B2',3,-900),
('2025-07-06 00:21:02.000000 +00:00'::timestamptz,'e0145b95-6faa-4eb3-815d-5d0a91ba909c'::uuid,24::numeric,'temperature_ambient','FFFF000D6F4DA7B2',3,-3110938),
('2025-07-06 00:04:48.000000 +00:00'::timestamptz,'d439a8fc-7285-4d32-82bc-2105c9ed2d52'::uuid,24::numeric,'temperature_ambient','FFFF000D6F4DA7B2',3,-900),
('2025-07-06 00:19:48.000000 +00:00'::timestamptz,'d439a8fc-7285-4d32-82bc-2105c9ed2d52'::uuid,24.5::numeric,'temperature_ambient','FFFF000D6F4DA7B2',3,-3111012),
('2025-07-06 00:07:00.000000 +00:00'::timestamptz,'4aa9b368-b9c4-4b15-bfcc-c67b1931dd11'::uuid,25::numeric,'temperature_ambient','FFFF000D6F4DA7B2',3,-900),
('2025-07-06 00:22:00.000000 +00:00'::timestamptz,'4aa9b368-b9c4-4b15-bfcc-c67b1931dd11'::uuid,24.5::numeric,'temperature_ambient','FFFF000D6F4DA7B2',3,-3110880),
('2025-07-06 00:08:03.000000 +00:00'::timestamptz,'64dc15d6-3988-4320-8f18-16ef8512990e'::uuid,30.5::numeric,'temperature_ambient','FFFF000D6F4DA7B2',3,-900),
('2025-07-06 00:23:03.000000 +00:00'::timestamptz,'64dc15d6-3988-4320-8f18-16ef8512990e'::uuid,30.5::numeric,'temperature_ambient','FFFF000D6F4DA7B2',3,-3110817),
('2025-07-05 23:57:13.000000 +00:00'::timestamptz,'bb044d29-c136-412d-a193-354f090dafcb'::uuid,23::numeric,'temperature_ambient','FFFF000D6F4DA7B2',3,-300),
('2025-07-06 00:02:13.000000 +00:00'::timestamptz,'bb044d29-c136-412d-a193-354f090dafcb'::uuid,23::numeric,'temperature_ambient','FFFF000D6F4DA7B2',3,-300),
('2025-07-06 00:07:13.000000 +00:00'::timestamptz,'bb044d29-c136-412d-a193-354f090dafcb'::uuid,23::numeric,'temperature_ambient','FFFF000D6F4DA7B2',3,-300)
)
     ,
    el_nodes_data(time,src_mac_id,stream_index,position_id,measurement_type,measurement_value) as(
VALUES
('2025-07-05 23:42:20.000000 +00:00'::timestamptz,'FFFF000D6F4DA7B2',3,'2da82d12-5ceb-4470-b60b-9660b755d052','temperature_ambient',26::numeric),
('2025-07-06 00:51:09.000000 +00:00'::timestamptz,'FFFF000D6F4DA7B2',3,'2da82d12-5ceb-4470-b60b-9660b755d052','temperature_ambient',26::numeric)
)
SELECT
    time_bucket_gapfill('5 minutes', m.time,
                        start := '2025-07-05 23:55:00+00:00'::timestamptz, finish := '2025-07-06 00:30:00+00:00'::timestamptz) AS intervals,
    m.position_id,
    m.src_mac_id,
    m.stream_index,
    m.measurement_type,
    m.stream_index,
    locf(last(m.measurement_value, m.time)
        ,
         (SELECT d2.measurement_value FROM el_nodes_data d2
          WHERE d2.measurement_type = m.measurement_type
            AND d2.src_mac_id = m.src_mac_id
            AND d2.stream_index = m.stream_index
            AND d2.time < '2025-07-05 23:55:00+00:00'
             AND d2.time > '2025-07-05 23:55:00+00:00'::timestamptz - INTERVAL '30 minutes'
         ORDER BY d2.time DESC LIMIT 1)
    ) AS locf_measurement_value
FROM el_data m
GROUP BY
    time_bucket_gapfill('5 minutes', m.time, start := '2025-07-05 23:55:00+00:00'::timestamptz,
                        finish := '2025-07-06 00:30:00+00:00'::timestamptz),  -- avoid alias here
    m.position_id,m.src_mac_id, m.stream_index, m.measurement_type
ORDER BY
    time_bucket_gapfill('5 minutes', m.time, start := '2025-07-05 23:55:00+00:00'::timestamptz,
                        finish := '2025-07-06 00:30:00+00:00'::timestamptz),  -- avoid alias here
    m.position_id,m.src_mac_id, m.stream_index, m.measurement_type;

-- Fix for #4894: gapfill error over aggregates in expressions with groupby columns and columns out of order
CREATE TABLE hourly (
    time timestamptz NOT NULL,
    signal smallint NOT NULL,
    value real,
    level_a integer,
    level_b smallint,
    level_c smallint,
    agg smallint
);

INSERT into hourly(time, signal,value, level_a, level_b, level_c, agg) values
('2022-10-01T00:00:00Z', 2, 685, 1, -1, -1, 2 ),
('2022-10-01T00:00:00Z', 2, 686, 1, -1, -1, 3 ),
('2022-10-01T02:00:00Z', 2, 686, 1, -1, -3, 2 ),
('2022-10-01T02:00:00Z', 2, 687, 1, -1, -1, 3 ),
('2022-10-01T03:00:00Z', 2, 687, 1, -1, -3, 2 ),
('2022-10-01T03:00:00Z', 2, 688, 1, -1, -1, 3 );

-- Expression over 1 aggregate and 1 groupby column
SELECT
 time_bucket_gapfill('1 hour', time) as time,
 CASE WHEN agg in (0,3) THEN max(value) ELSE null END as max,
 CASE WHEN agg in (0,2) THEN min(value) ELSE null END as min
 FROM hourly WHERE agg in (0,2,3) and signal in (2) AND level_a = 1 AND level_b >= -1 AND time >= '2022-10-01T00:00:00Z' AND time < '2022-10-01T05:59:59Z'
 GROUP BY 1,  agg order by 1,2,3;

-- Expression over 2 aggregates and 1 groupby column
SELECT
 time_bucket_gapfill('1 hour', time) as time,
 CASE WHEN agg in (0,3) THEN max(value) ELSE min(level_c) END as maxmin
 FROM hourly WHERE agg in (0,2,3) and signal in (2) AND level_a = 1 AND level_b = -1 AND time >= '2022-10-01T00:00:00Z' AND time < '2022-10-01T05:59:59Z'
 GROUP BY 1,  agg order by 1,2;

-- Expression over 2 aggregates and 2 groupby columns
SELECT
 time_bucket_gapfill('1 hour', time) as time,
 CASE WHEN agg in (0,3) THEN max(value) ELSE min(level_c)+signal END as maxmin
 FROM hourly WHERE agg in (0,2,3) and signal in (2) AND level_a = 1 AND level_b = -1 AND time >= '2022-10-01T00:00:00Z' AND time < '2022-10-01T05:59:59Z'
 GROUP BY 1,  agg, signal order by 1,2;

-- Expressions over aggregates and complex groupby expressions
SELECT
 time_bucket_gapfill('1 hour', time) as time,
 max(value)+(agg+1)
 FROM hourly WHERE agg in (0,2,3) and signal in (2) AND level_a = 1 AND level_b = -1 AND time >= '2022-10-01T00:00:00Z' AND time < '2022-10-01T05:59:59Z'
 GROUP BY 1,  agg+1 order by 1,2;

SELECT
 time_bucket_gapfill('1 hour', time) as time,
 max(value)+(agg+1)+(agg+1+1)
 FROM hourly WHERE agg in (0,2,3) and signal in (2) AND level_a = 1 AND level_b = -1 AND time >= '2022-10-01T00:00:00Z' AND time < '2022-10-01T05:59:59Z'
 GROUP BY 1,  agg+1, agg+1+1 order by 1,2;

SELECT
 time_bucket_gapfill('1 hour', time) as time,
 max(value) + (agg+signal) maxv,
 min(value) - (agg+signal) minv,
 agg+signal
 FROM hourly WHERE agg in (0,2,3) and signal in (2) AND level_a = 1 AND level_b = -1 AND time >= '2022-10-01T00:00:00Z' AND time < '2022-10-01T05:59:59Z'
 GROUP BY 1,  agg+signal order by 1,2,3;

drop table hourly cascade;

-- github issue #4693: test time_bucket_gapfill inside LATERAL subquery
CREATE TYPE i4693_type AS (time timestamptz, num bigint);
CREATE TABLE i4693(id integer, reports i4693_type[]);

INSERT INTO i4693(id, reports) VALUES
    (1, ARRAY[ROW('2020-09-01 13:22:02+00', 360), ROW('2020-09-01 13:24:02+00', 3600)]::i4693_type[]),
    (2, ARRAY[ROW('2020-09-01 13:22:02+00', 90), ROW('2020-09-01 13:25:02+00', 900)]::i4693_type[]);

-- Gapfill inside LATERAL should produce gap-filled rows for each outer row
SELECT id, rep.* FROM i4693, LATERAL (
    SELECT time_bucket_gapfill('1 minute', time,
        start := '2020-09-01 13:22:00+00'::timestamptz,
        finish := '2020-09-01 13:28:00+00'::timestamptz) AS mins,
        sum(num)
    FROM unnest(reports)
    GROUP BY mins
) AS rep
ORDER BY id, mins;

-- test with locf and interpolate
SELECT id, rep.* FROM i4693, LATERAL (
    SELECT time_bucket_gapfill('1 minute', time,
        start := '2020-09-01 13:22:00+00'::timestamptz,
        finish := '2020-09-01 13:28:00+00'::timestamptz) AS mins,
        locf(sum(num)),
        interpolate(sum(num)),
        sum(num)
    FROM unnest(reports)
    GROUP BY mins
) AS rep
ORDER BY id, mins;

DROP TABLE i4693;
DROP TYPE i4693_type;

-- check gapfill bucket boundaries match time_bucket with timezone across DST
-- fall-back transitions for fixed-size intervals #8844
SET timezone TO 'Europe/London';

-- 3-hour gapfill across fall-back DST (Europe/London, Oct 2025)
-- Clocks go back at 02:00 BST -> 01:00 GMT on Oct 26.
SELECT time_bucket_gapfill('3 hours', time, 'Europe/London', '2025-10-25 23:00+00', '2025-10-26 08:00+00')
FROM (SELECT NULL::timestamptz AS time LIMIT 0) s GROUP BY 1;

-- 2-hour gapfill across fall-back DST
SELECT time_bucket_gapfill('2 hours', time, 'Europe/London', '2025-10-25 23:00+00', '2025-10-26 08:00+00')
FROM (SELECT NULL::timestamptz AS time LIMIT 0) s GROUP BY 1;

-- 1-hour gapfill across fall-back DST (regression check)
SELECT time_bucket_gapfill('1 hour', time, 'Europe/London', '2025-10-25 23:00+00', '2025-10-26 04:00+00')
FROM (SELECT NULL::timestamptz AS time LIMIT 0) s GROUP BY 1;

-- Join of two gapfilled CTEs across DST should not produce
-- "mergejoin input data is out of order" error #8844
CREATE TABLE gf8844_table1 (device_id int, ts timestamptz, flow int);
INSERT INTO gf8844_table1 VALUES (1234, '2025-10-26 03:20:00+00', 10);

CREATE TABLE gf8844_table2 (device_id int, ts timestamptz, volume_delta bigint);
INSERT INTO gf8844_table2 VALUES (1234, '2025-10-26 03:20:00+00', 5);

WITH
	STATS AS (
		SELECT time_bucket_gapfill('3 hours', ts, 'Europe/London') AS bucket,
			avg(flow) AS "flowAvg"
		FROM gf8844_table1
		WHERE ts > '2025-10-25 23:00:00' AND ts < '2025-10-26 08:00:00+00'
		GROUP BY bucket ORDER BY bucket ASC
	),
	VOLUME AS (
		SELECT time_bucket_gapfill('3 hours', ts, 'Europe/London') AS bucket,
			sum(volume_delta) AS "volumeSum"
		FROM gf8844_table2
		WHERE ts > '2025-10-25 23:00:00' AND ts < '2025-10-26 08:00:00+00'
		GROUP BY bucket ORDER BY bucket ASC
	)
SELECT * FROM STATS LEFT JOIN VOLUME USING (bucket);

DROP TABLE gf8844_table1;
DROP TABLE gf8844_table2;

RESET timezone;

-- Test that there is no overflow when number of gapfill groups exceeds INT_MAX
CREATE TABLE gf_t1(t int, d int);
INSERT INTO gf_t1 SELECT i % 10, i FROM generate_series(1, 50000) i;
ANALYZE gf_t1;

-- Cross join: 50000 * 50000 = 2.5e9 estimated rows, exceeding INT_MAX (2,147,483,647).
-- GROUP BY with high-cardinality columns makes the aggregate estimate ~2.5e9 groups.
EXPLAIN (costs off) SELECT time_bucket_gapfill(1, t1.t, 0, 10), t1.d, t2.d
FROM gf_t1 t1, gf_t1 t2
GROUP BY 1, 2, 3;

drop table gf_t1 cascade;

-- Issue #9971: a user-defined function named time_bucket_gapfill is not treated as ours
CREATE TABLE gf9971(sensor_id int);
INSERT INTO gf9971 VALUES (1), (2), (3);

CREATE FUNCTION public.time_bucket_gapfill(bucket_width int, reading_time int, label text)
RETURNS int AS $$
BEGIN
    RETURN reading_time / bucket_width * bucket_width;
END;
$$ LANGUAGE plpgsql IMMUTABLE;

EXPLAIN (costs off) SELECT time_bucket_gapfill(10, sensor_id, 'label'::text)
FROM gf9971
WHERE sensor_id >= 0 AND sensor_id < 100
GROUP BY 1;

DROP FUNCTION public.time_bucket_gapfill(int, int, text);
DROP TABLE gf9971;

-- Issue #9971: user functions sharing a gapfill function name are not ours
CREATE SCHEMA gf_userfn;
CREATE FUNCTION gf_userfn.time_bucket_gapfill(v int, p text) RETURNS text
  AS $$ BEGIN RETURN p || v::text; END; $$ LANGUAGE plpgsql IMMUTABLE;
CREATE FUNCTION gf_userfn.locf(v int) RETURNS text
  AS $$ BEGIN RETURN 'l' || v::text; END; $$ LANGUAGE plpgsql IMMUTABLE;
CREATE FUNCTION gf_userfn.interpolate(v int) RETURNS text
  AS $$ BEGIN RETURN 'i' || v::text; END; $$ LANGUAGE plpgsql IMMUTABLE;
CREATE TABLE gf_userfn_t(ts timestamptz, val int);
INSERT INTO gf_userfn_t VALUES ('2024-01-01 00:30', 1), ('2024-01-01 02:30', 2);

-- same-named time_bucket_gapfill grouped on
SELECT time_bucket_gapfill('1 hour', ts, '2024-01-01'::timestamptz, '2024-01-01 04:00'::timestamptz),
       gf_userfn.time_bucket_gapfill(val, 'sensor_')
FROM gf_userfn_t
GROUP BY 1, 2;

-- same-named locf and interpolate
SELECT time_bucket_gapfill('1 hour', ts, '2024-01-01'::timestamptz, '2024-01-01 04:00'::timestamptz),
       gf_userfn.locf(max(val))
FROM gf_userfn_t GROUP BY 1;
SELECT time_bucket_gapfill('1 hour', ts, '2024-01-01'::timestamptz, '2024-01-01 04:00'::timestamptz),
       gf_userfn.interpolate(max(val))
FROM gf_userfn_t GROUP BY 1;

DROP TABLE gf_userfn_t;
DROP FUNCTION gf_userfn.time_bucket_gapfill(int, text);
DROP FUNCTION gf_userfn.locf(int);
DROP FUNCTION gf_userfn.interpolate(int);
DROP SCHEMA gf_userfn;

-- Fix use-after-free in locf()
CREATE TABLE f1_g(t timestamptz NOT NULL, v text);
INSERT INTO f1_g VALUES ('2020-01-01 10:00', 'realvalue');  -- 00:00..09:00 are gaps

-- Should output valid previous value instead of garbage
SELECT time_bucket_gapfill('1 hour'::interval, t,
                           '2020-01-01 00:00'::timestamptz,
                           '2020-01-01 11:00'::timestamptz) AS b,
       locf( max(v), 'PREV-' || (SELECT string_agg(v, ',') FROM f1_g) ) AS filled
FROM f1_g GROUP BY b ORDER BY b;

DROP TABLE f1_g cascade;

CREATE TABLE locf_nulls(t timestamptz NOT NULL, v text);
INSERT INTO locf_nulls VALUES ('2020-01-01 02:00', 'hello');

-- Should be no crash and no garbage
SELECT time_bucket_gapfill('1 hour'::interval, t,
                           '2020-01-01 00:00'::timestamptz,
                           '2020-01-01 03:00'::timestamptz) AS b,
       locf(max(v), NULL::text) AS filled
FROM locf_nulls GROUP BY b ORDER BY b;

DROP TABLE locf_nulls cascade;

-- Fix unbounded gapfill on integer time near INT64 max.
-- Advancing the bucket past PG_INT64_MAX used to overflow and wrap to a
-- negative value, which kept the loop condition (next_timestamp < gapfill_end)
-- true and emitted buckets across nearly the whole int64 range. The advance
-- must now saturate so the scan terminates after the last in-range bucket.
CREATE TABLE gf_int_overflow(t bigint, v float);
INSERT INTO gf_int_overflow VALUES (9223372036854775800, 1), (9223372036854775806, 2);

-- Should emit only the four buckets below finish and stop, not run away.
SELECT time_bucket_gapfill(2::bigint, t,
                           9223372036854775800::bigint,
                           9223372036854775807::bigint) AS b,
       locf(max(v)) AS filled
FROM gf_int_overflow GROUP BY b ORDER BY b;

DROP TABLE gf_int_overflow;
-- locf and interpolate lookups must reference columns of the gapfilled output
CREATE TABLE gf_lookup(t timestamptz NOT NULL, d int PRIMARY KEY, s text, v text);
CREATE TABLE gf_lookup2(d int PRIMARY KEY, w text);
INSERT INTO gf_lookup VALUES ('2020-01-01 02:00', 1, 'one', 'x');
INSERT INTO gf_lookup2 VALUES (1, 'other');

-- lookup on an output group column
SELECT time_bucket_gapfill('1 hour', t, '2020-01-01 00:00'::timestamptz, '2020-01-01 03:00'::timestamptz) AS b,
       s, locf(max(v), s || '-prev') AS filled
FROM gf_lookup GROUP BY b, s ORDER BY b;

-- lookup on group expressions computed by the query
SELECT time_bucket_gapfill('1 hour', t, '2020-01-01 00:00'::timestamptz, '2020-01-01 03:00'::timestamptz) AS b,
       s || '-prev' AS g, locf(max(v), s || '-prev') AS filled
FROM gf_lookup GROUP BY b, s || '-prev' ORDER BY b;
SELECT time_bucket_gapfill('1 hour', t, '2020-01-01 00:00'::timestamptz, '2020-01-01 03:00'::timestamptz) AS b,
       d + 1 AS g, interpolate(max(d), (t - interval '3 hour', d + 1)::record) AS filled
FROM gf_lookup GROUP BY b, d + 1, t ORDER BY b;
SELECT time_bucket_gapfill('1 hour', t, '2020-01-01 00:00'::timestamptz, '2020-01-01 03:00'::timestamptz) AS b,
       gf_lookup.d, gf_lookup2.w || '-prev' AS g, locf(max(v), gf_lookup2.w || '-prev') AS filled
FROM gf_lookup JOIN gf_lookup2 ON true GROUP BY b, gf_lookup.d, gf_lookup2.w || '-prev' ORDER BY b;

-- lookup on a joined relation column that is in the output
SELECT time_bucket_gapfill('1 hour', t, '2020-01-01 00:00'::timestamptz, '2020-01-01 03:00'::timestamptz) AS b,
       gf_lookup.d, gf_lookup2.w, locf(max(v), gf_lookup2.w || '-prev') AS filled
FROM gf_lookup JOIN gf_lookup2 ON true GROUP BY b, gf_lookup.d, gf_lookup2.w ORDER BY b;

-- prepared lookup statement gives the same result on every execution
SET plan_cache_mode TO force_generic_plan;
PREPARE gf_lookup_prep AS
SELECT time_bucket_gapfill('1 hour', t, '2020-01-01 00:00'::timestamptz, '2020-01-01 03:00'::timestamptz) AS b,
       d, s, locf(max(v), (SELECT s || '-prev' FROM gf_lookup g2 WHERE g2.s = gf_lookup.s)) AS filled
FROM gf_lookup GROUP BY b, d, s ORDER BY b;
EXECUTE gf_lookup_prep;
EXECUTE gf_lookup_prep;
EXECUTE gf_lookup_prep;
DEALLOCATE gf_lookup_prep;
RESET plan_cache_mode;

DROP TABLE gf_lookup;
DROP TABLE gf_lookup2;

-- lookup on a group column computed in a flattened subquery or view
CREATE TABLE gf_lookup_sub(time timestamptz NOT NULL, device int, s text, PRIMARY KEY (device, time));
INSERT INTO gf_lookup_sub VALUES ('2020-01-01 02:00', 1, 'a'), ('2020-01-01 02:00', 2, 'b');
SELECT time_bucket_gapfill('1 hour', time, '2020-01-01 00:00'::timestamptz, '2020-01-01 03:00'::timestamptz) AS b, sd,
       locf(max(s), sd::text) AS v
FROM (SELECT time, device + 0 AS sd, s FROM gf_lookup_sub) sub GROUP BY b, sd ORDER BY sd, b;
CREATE VIEW gf_lookup_view AS SELECT time, device + 0 AS sd, s FROM gf_lookup_sub;
SELECT time_bucket_gapfill('1 hour', time, '2020-01-01 00:00'::timestamptz, '2020-01-01 03:00'::timestamptz) AS b, sd,
       locf(max(s), 'prev-' || sd::text) AS v
FROM gf_lookup_view GROUP BY b, sd ORDER BY sd, b;
DROP VIEW gf_lookup_view;
DROP TABLE gf_lookup_sub;

-- lookup on a selected column that is functionally dependent on a group column
CREATE TABLE gf_lookup_fd(t timestamptz NOT NULL, d int PRIMARY KEY, s text, v text);
INSERT INTO gf_lookup_fd VALUES ('2020-01-01 02:00', 1, 'one', 'x');
SELECT time_bucket_gapfill('1 hour', t, '2020-01-01 00:00'::timestamptz, '2020-01-01 03:00'::timestamptz) AS b,
       d, s, locf(max(v), s || '-prev') AS filled
FROM gf_lookup_fd GROUP BY b, d ORDER BY b;
DROP TABLE gf_lookup_fd;

-- lookup on a prepared statement parameter that is also an output column
CREATE TABLE gf_lookup_param(t timestamptz NOT NULL, v float);
INSERT INTO gf_lookup_param VALUES ('2020-01-01 02:00', 5);
SET plan_cache_mode TO force_generic_plan;
PREPARE gf_lookup_param_prep(float) AS
SELECT time_bucket_gapfill('1 hour', t, '2020-01-01 00:00'::timestamptz, '2020-01-01 03:00'::timestamptz) AS b,
       $1 AS dflt, locf(max(v), $1) AS filled
FROM gf_lookup_param GROUP BY b ORDER BY b;
EXECUTE gf_lookup_param_prep(42);
DEALLOCATE gf_lookup_param_prep;
RESET plan_cache_mode;
DROP TABLE gf_lookup_param;

-- lookup with an aggregate is rejected
CREATE TABLE gf_lookup_agg(t timestamptz NOT NULL, d int, v int);
INSERT INTO gf_lookup_agg VALUES ('2020-01-01 01:00', 1, 10);
\set ON_ERROR_STOP 0
SELECT time_bucket_gapfill('1 hour', t, '2020-01-01 00:00'::timestamptz, '2020-01-01 03:00'::timestamptz) AS b,
       d, max(v) + d AS m, locf(max(v), max(v) + d) AS filled
FROM gf_lookup_agg GROUP BY b, d ORDER BY b;
SELECT time_bucket_gapfill('1 hour', t, '2020-01-01 00:00'::timestamptz, '2020-01-01 03:00'::timestamptz) AS b,
       d, interpolate(max(v), (t, max(v))::record) AS filled
FROM gf_lookup_agg GROUP BY b, d, t ORDER BY b;
\set ON_ERROR_STOP 1
DROP TABLE gf_lookup_agg;

-- lookup on a column that is not in the output
CREATE TABLE gf_lookup_hidden(t timestamptz NOT NULL, d int PRIMARY KEY, s text, v text);
INSERT INTO gf_lookup_hidden VALUES ('2020-01-01 02:00', 1, 'one', 'x'), ('2020-01-01 01:00', 2, 'two', 'y');
SELECT time_bucket_gapfill('1 hour', t, '2020-01-01 00:00'::timestamptz, '2020-01-01 03:00'::timestamptz) AS b,
       d, locf(max(v), s || '-prev') AS filled
FROM gf_lookup_hidden GROUP BY b, d ORDER BY d, b;
SELECT time_bucket_gapfill('1 hour', t, '2020-01-01 00:00'::timestamptz, '2020-01-01 03:00'::timestamptz) AS b,
       d, s || 'x' AS sx, locf(max(v), s) AS filled
FROM gf_lookup_hidden GROUP BY b, d ORDER BY d, b;
SELECT time_bucket_gapfill('1 hour', t, '2020-01-01 00:00'::timestamptz, '2020-01-01 03:00'::timestamptz) AS b,
       d, locf(max(v), (SELECT h2.s FROM gf_lookup_hidden h2 WHERE h2.s = gf_lookup_hidden.s)) AS filled
FROM gf_lookup_hidden GROUP BY b, d ORDER BY d, b;
SELECT time_bucket_gapfill('1 hour', t, '2020-01-01 00:00'::timestamptz, '2020-01-01 03:00'::timestamptz) AS b,
       d, interpolate(max(d), (t - interval '3 hour', length(s))::record) AS filled
FROM gf_lookup_hidden GROUP BY b, d ORDER BY d, b;
DROP TABLE gf_lookup_hidden;
