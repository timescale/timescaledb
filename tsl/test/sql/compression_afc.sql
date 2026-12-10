-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

-- The purpose of this test is to exercise the AFC (Adaptive Floating point Compressor) across
-- the supported datatypes and compression modalities. Ultimately this test
-- should provide a very good coverage of the AFC code.
--
-- Each section fills one 1000-row chunk with data that steers the
-- compressor into one block type. Most sections come in pairs, first
-- without and then with NULLs.
-- The rows are staged in the plain table `source` and copied into the
-- hypertable, so after compression we can compare the decompressed rows
-- against `source` to verify the roundtrip.

SET timescaledb.enable_afc_compression = ON;
CREATE TABLE t (tsx int, f4 FLOAT4, f8 FLOAT8);
SELECT create_hypertable('t', 'tsx', chunk_time_interval => 1000);
ALTER TABLE t SET (timescaledb.compress, timescaledb.compress_orderby = 'tsx');

-- uncompressed reference copy of every generated row
CREATE TABLE source (LIKE t);

-- deterministic scrambler returning values in [0, r)
CREATE FUNCTION prand(i int, r int) RETURNS int
LANGUAGE SQL IMMUTABLE AS
$$ SELECT (hashint4(i) & 2147483647) % r $$;

-- a double in [1, 2) with all 52 fraction bits scrambled. such a value has
-- no short decimal form and does not fit a float32.
CREATE FUNCTION prand_fraction(i int) RETURNS float8
LANGUAGE SQL IMMUTABLE AS
$$ SELECT 1 + (prand(i, 67108864)::float8 * 67108864 + prand(i + 7, 67108864)) / 4503599627370496.0 $$;

-- RLE:
-- four constant runs of 250 values per column. a run has to reach
-- AFC_RLE_CHECKPOINT (16) buffered values to switch into the RLE mode.
-- 0.5 and -2.25 fit a float32, so the double runs store them as float32
-- bits. 0.1 and 1e300 keep their double bits.
INSERT INTO source
SELECT i,
       (ARRAY[0.5, 0.1, -2.25, 3e38])[i / 250 + 1]::float4,
       (ARRAY[0.5, 0.1, -2.25, 1e300])[i / 250 + 1]::float8
FROM generate_series(0, 999) i;
INSERT INTO t SELECT * FROM source WHERE tsx BETWEEN 0 AND 999;
SELECT count(compress_chunk(ch)) FROM show_chunks('t') ch;

-- RLE with NULLs: every 10th row is NULL. the value stream drops the
-- NULLs, the runs stay constant, and the validity bitmap carries the NULLs.
INSERT INTO source
SELECT 1000 + i,
       (ARRAY[0.5, 0.1, -2.25, 3e38])[i / 250 + 1]::float4,
       (ARRAY[0.5, 0.1, -2.25, 1e300])[i / 250 + 1]::float8
FROM generate_series(0, 999) i;
UPDATE source SET f4 = NULL, f8 = NULL
WHERE tsx BETWEEN 1000 AND 1999 AND (tsx - 1000) % 10 = 7;
INSERT INTO t SELECT * FROM source WHERE tsx BETWEEN 1000 AND 1999;
SELECT count(compress_chunk(ch)) FROM show_chunks('t') ch;

-- RAW:
-- scrambled fraction bits, random signs and exponents spread over a wide
-- range. the values have no decimal form. their high bits vary as much as
-- their low bits, so ALP_RD can't save any bits. the float32 values lie
-- either at or above 2^31 or below 2^-35, where a float32 has no decimal
-- form at 10 places or fewer.
INSERT INTO source
SELECT 2000 + i,
       ((1 - 2 * prand(i + 105, 2)) * prand_fraction(i + 101)
        * power(2::float8, CASE WHEN prand(i + 103, 2) = 0 THEN 31 ELSE -125 END + prand(i + 107, 90)))::float4,
       (1 - 2 * prand(i + 5, 2)) * prand_fraction(i) * power(2::float8, prand(i + 3, 2000) - 1000)
FROM generate_series(0, 999) i;
INSERT INTO t SELECT * FROM source WHERE tsx BETWEEN 2000 AND 2999;
SELECT count(compress_chunk(ch)) FROM show_chunks('t') ch;

-- RAW with NULLs: every 3rd row is NULL, so every 64-bit validity group
-- is mixed, and the RAW validity format is kept.
INSERT INTO source
SELECT 3000 + i,
       ((1 - 2 * prand(i + 105, 2)) * prand_fraction(i + 101)
        * power(2::float8, CASE WHEN prand(i + 103, 2) = 0 THEN 31 ELSE -125 END + prand(i + 107, 90)))::float4,
       (1 - 2 * prand(i + 5, 2)) * prand_fraction(i) * power(2::float8, prand(i + 3, 2000) - 1000)
FROM generate_series(0, 999) i;
UPDATE source SET f4 = NULL, f8 = NULL
WHERE tsx BETWEEN 3000 AND 3999 AND (tsx - 3000) % 3 = 0;
INSERT INTO t SELECT * FROM source WHERE tsx BETWEEN 3000 AND 3999;
SELECT count(compress_chunk(ch)) FROM show_chunks('t') ch;

-- RAW with narrowing:
-- the double column holds float32 values with random signs and exponents,
-- so the RAW block stores 4 bytes per value. the float32 column holds the
-- same kind of values as in the RAW section.
INSERT INTO source
SELECT 4000 + i,
       ((1 - 2 * prand(i + 205, 2)) * prand_fraction(i + 201)
        * power(2::float8, CASE WHEN prand(i + 203, 2) = 0 THEN 31 ELSE -125 END + prand(i + 207, 90)))::float4,
       ((1 - 2 * prand(i + 5, 2)) * prand_fraction(i) * power(2::float8, prand(i + 3, 200) - 100))::float4::float8
FROM generate_series(0, 999) i;
INSERT INTO t SELECT * FROM source WHERE tsx BETWEEN 4000 AND 4999;
SELECT count(compress_chunk(ch)) FROM show_chunks('t') ch;

-- RAW with narrowing and NULLs: the NULLs are clumped at the start of
-- every 256-value block, which makes the validity bitmap use the summary
-- format.
INSERT INTO source
SELECT 5000 + i,
       ((1 - 2 * prand(i + 205, 2)) * prand_fraction(i + 201)
        * power(2::float8, CASE WHEN prand(i + 203, 2) = 0 THEN 31 ELSE -125 END + prand(i + 207, 90)))::float4,
       ((1 - 2 * prand(i + 5, 2)) * prand_fraction(i) * power(2::float8, prand(i + 3, 200) - 100))::float4::float8
FROM generate_series(0, 999) i;
UPDATE source SET f4 = NULL, f8 = NULL
WHERE tsx BETWEEN 5000 AND 5999 AND (tsx - 5000) % 256 < 64;
INSERT INTO t SELECT * FROM source WHERE tsx BETWEEN 5000 AND 5999;
SELECT count(compress_chunk(ch)) FROM show_chunks('t') ch;

-- DICT_RAW:
-- 60 distinct keys, picked in scrambled order. K stays under
-- AFC_DICT_K_CEIL (128) and under half of the block. the keys are square
-- roots, so they have no decimal form and DICT_DEC can't win.
INSERT INTO source
SELECT 6000 + i,
       (sqrt(2 + prand(i + 101, 60)) * 1e12)::float4,
       sqrt(2 + prand(i, 60)) * 1e-3
FROM generate_series(0, 999) i;
INSERT INTO t SELECT * FROM source WHERE tsx BETWEEN 6000 AND 6999;
SELECT count(compress_chunk(ch)) FROM show_chunks('t') ch;

-- DICT_RAW with NULLs: every 10th row is NULL. the key set and the
-- scrambled order are unchanged in the value stream.
INSERT INTO source
SELECT 7000 + i,
       (sqrt(2 + prand(i + 101, 60)) * 1e12)::float4,
       sqrt(2 + prand(i, 60)) * 1e-3
FROM generate_series(0, 999) i;
UPDATE source SET f4 = NULL, f8 = NULL
WHERE tsx BETWEEN 7000 AND 7999 AND (tsx - 7000) % 10 = 7;
INSERT INTO t SELECT * FROM source WHERE tsx BETWEEN 7000 AND 7999;
SELECT count(compress_chunk(ch)) FROM show_chunks('t') ch;

-- DICT_RAW with narrowing:
-- the double keys are float32 values, so the dictionary stores 4 bytes
-- per key.
INSERT INTO source
SELECT 8000 + i,
       (sqrt(2 + prand(i + 101, 60)) * 1e-12)::float4,
       (sqrt(2 + prand(i, 60)) * 1e-3)::float4::float8
FROM generate_series(0, 999) i;
INSERT INTO t SELECT * FROM source WHERE tsx BETWEEN 8000 AND 8999;
SELECT count(compress_chunk(ch)) FROM show_chunks('t') ch;

-- DICT_RAW with narrowing and NULLs: every 10th row is NULL.
INSERT INTO source
SELECT 9000 + i,
       (sqrt(2 + prand(i + 101, 60)) * 1e-12)::float4,
       (sqrt(2 + prand(i, 60)) * 1e-3)::float4::float8
FROM generate_series(0, 999) i;
UPDATE source SET f4 = NULL, f8 = NULL
WHERE tsx BETWEEN 9000 AND 9999 AND (tsx - 9000) % 10 = 7;
INSERT INTO t SELECT * FROM source WHERE tsx BETWEEN 9000 AND 9999;
SELECT count(compress_chunk(ch)) FROM show_chunks('t') ch;

-- dictionary with zigzag indices:
-- 64 keys per block in rising order, each repeated 4 times. the keys enter
-- the dictionary in the order they appear, so neighboring values have
-- close indices. the zigzag encoded index deltas need 2 bits per value.
-- the float32 keys have two decimal places, which gives DICT_DEC. the
-- double keys are square roots, which gives DICT_RAW.
INSERT INTO source
SELECT 10000 + i,
       ((i / 4) * 10 + 0.25)::float4,
       sqrt(2 + i / 4) * 1e-3
FROM generate_series(0, 999) i;
INSERT INTO t SELECT * FROM source WHERE tsx BETWEEN 10000 AND 10999;
SELECT count(compress_chunk(ch)) FROM show_chunks('t') ch;

-- dictionary with zigzag indices and NULLs: every 10th row is NULL. the
-- remaining neighbors still have close indices.
INSERT INTO source
SELECT 11000 + i,
       ((i / 4) * 10 + 0.25)::float4,
       sqrt(2 + i / 4) * 1e-3
FROM generate_series(0, 999) i;
UPDATE source SET f4 = NULL, f8 = NULL
WHERE tsx BETWEEN 11000 AND 11999 AND (tsx - 11000) % 10 = 7;
INSERT INTO t SELECT * FROM source WHERE tsx BETWEEN 11000 AND 11999;
SELECT count(compress_chunk(ch)) FROM show_chunks('t') ch;

-- DECIMAL:
-- scrambled values with two decimal places. about 900 distinct values per
-- block rule out the dictionary. some of the double values decode one
-- unit in the last place off, and the block stores them as corrections.
INSERT INTO source
SELECT 12000 + i,
       (prand(i + 101, 2000000) / 100.0)::float4,
       prand(i, 2000000000) / 100.0 - 10000000
FROM generate_series(0, 999) i;
INSERT INTO t SELECT * FROM source WHERE tsx BETWEEN 12000 AND 12999;
SELECT count(compress_chunk(ch)) FROM show_chunks('t') ch;

-- DECIMAL with NULLs: every 10th row is NULL.
INSERT INTO source
SELECT 13000 + i,
       (prand(i + 101, 2000000) / 100.0)::float4,
       prand(i, 2000000000) / 100.0 - 10000000
FROM generate_series(0, 999) i;
UPDATE source SET f4 = NULL, f8 = NULL
WHERE tsx BETWEEN 13000 AND 13999 AND (tsx - 13000) % 10 = 7;
INSERT INTO t SELECT * FROM source WHERE tsx BETWEEN 13000 AND 13999;
SELECT count(compress_chunk(ch)) FROM show_chunks('t') ch;

-- DECIMAL with wide corrections:
-- two decimal places, except at the positions 12 mod 16, which get six.
-- the analyzer picks the number of decimal places from a sample, and the
-- sample never includes a position 12 mod 16, neither in a block of 256
-- values nor in the last block of 232 values. so the blocks use two
-- places, and the six-place values become corrections.
INSERT INTO source
SELECT 14000 + i,
       CASE WHEN i % 16 = 12 THEN prand(i + 101, 2000000) / 1000000.0
            ELSE prand(i + 101, 2000000) / 100.0 END::float4,
       CASE WHEN i % 16 = 12 THEN prand(i, 2000000000) / 1000000.0
            ELSE prand(i, 2000000000) / 100.0 END
FROM generate_series(0, 999) i;
INSERT INTO t SELECT * FROM source WHERE tsx BETWEEN 14000 AND 14999;
SELECT count(compress_chunk(ch)) FROM show_chunks('t') ch;

-- DECIMAL with fillers:
-- two decimal places, with NaN, Infinity, -Infinity and a value without a
-- decimal form at the positions 12 mod 16. these values have no integer.
-- the block stores the base in their place, and a correction turns the
-- decoded base into the value.
INSERT INTO source
SELECT 15000 + i,
       CASE WHEN i % 16 = 12 THEN (ARRAY['NaN', 'Infinity', '-Infinity', '3e38'])[i / 16 % 4 + 1]::float4
            ELSE (prand(i + 101, 2000000) / 100.0)::float4 END,
       CASE WHEN i % 16 = 12 THEN (ARRAY['NaN', 'Infinity', '-Infinity', '1e300'])[i / 16 % 4 + 1]::float8
            ELSE prand(i, 2000000000) / 100.0 END
FROM generate_series(0, 999) i;
INSERT INTO t SELECT * FROM source WHERE tsx BETWEEN 15000 AND 15999;
SELECT count(compress_chunk(ch)) FROM show_chunks('t') ch;

-- DECIMAL with fillers and NULLs: the first 16 rows of every 256 are
-- NULL. the value stream loses 16 values at a time, so the fillers stay
-- at the positions 12 mod 16.
INSERT INTO source
SELECT 16000 + i,
       CASE WHEN i % 16 = 12 THEN (ARRAY['NaN', 'Infinity', '-Infinity', '3e38'])[i / 16 % 4 + 1]::float4
            ELSE (prand(i + 101, 2000000) / 100.0)::float4 END,
       CASE WHEN i % 16 = 12 THEN (ARRAY['NaN', 'Infinity', '-Infinity', '1e300'])[i / 16 % 4 + 1]::float8
            ELSE prand(i, 2000000000) / 100.0 END
FROM generate_series(0, 999) i;
UPDATE source SET f4 = NULL, f8 = NULL
WHERE tsx BETWEEN 16000 AND 16999 AND (tsx - 16000) % 256 < 16;
INSERT INTO t SELECT * FROM source WHERE tsx BETWEEN 16000 AND 16999;
SELECT count(compress_chunk(ch)) FROM show_chunks('t') ch;

-- DICT_DEC:
-- 60 distinct keys with two decimal places, spread far apart and picked
-- in scrambled order. the keys pack into fewer bits as decimals than as
-- raw values.
INSERT INTO source
SELECT 17000 + i,
       (prand(i + 101, 60) * 1000.25 - 30000)::float4,
       prand(i, 60) * 1000000.25 - 30000000
FROM generate_series(0, 999) i;
INSERT INTO t SELECT * FROM source WHERE tsx BETWEEN 17000 AND 17999;
SELECT count(compress_chunk(ch)) FROM show_chunks('t') ch;

-- DICT_DEC with NULLs: every 10th row is NULL.
INSERT INTO source
SELECT 18000 + i,
       (prand(i + 101, 60) * 1000.25 - 30000)::float4,
       prand(i, 60) * 1000000.25 - 30000000
FROM generate_series(0, 999) i;
UPDATE source SET f4 = NULL, f8 = NULL
WHERE tsx BETWEEN 18000 AND 18999 AND (tsx - 18000) % 10 = 7;
INSERT INTO t SELECT * FROM source WHERE tsx BETWEEN 18000 AND 18999;
SELECT count(compress_chunk(ch)) FROM show_chunks('t') ch;

-- ALP_RD:
-- scrambled fraction bits under a common exponent. the values have no
-- decimal form, but their high bits take a single pattern, so ALP_RD
-- stores the high bits once and packs the low bits.
INSERT INTO source
SELECT 19000 + i,
       (prand_fraction(i + 101) * power(2::float8, 40))::float4,
       prand_fraction(i) * power(2::float8, -20)
FROM generate_series(0, 999) i;
INSERT INTO t SELECT * FROM source WHERE tsx BETWEEN 19000 AND 19999;
SELECT count(compress_chunk(ch)) FROM show_chunks('t') ch;

-- ALP_RD with NULLs: every 10th row is NULL.
INSERT INTO source
SELECT 20000 + i,
       (prand_fraction(i + 101) * power(2::float8, 40))::float4,
       prand_fraction(i) * power(2::float8, -20)
FROM generate_series(0, 999) i;
UPDATE source SET f4 = NULL, f8 = NULL
WHERE tsx BETWEEN 20000 AND 20999 AND (tsx - 20000) % 10 = 7;
INSERT INTO t SELECT * FROM source WHERE tsx BETWEEN 20000 AND 20999;
SELECT count(compress_chunk(ch)) FROM show_chunks('t') ch;

-- ALP_RD with narrowing:
-- the double column holds float32 values under a common exponent, so
-- ALP_RD splits their 32-bit patterns.
INSERT INTO source
SELECT 21000 + i,
       (prand_fraction(i + 101) * power(2::float8, 40))::float4,
       (prand_fraction(i) * power(2::float8, -20))::float4::float8
FROM generate_series(0, 999) i;
INSERT INTO t SELECT * FROM source WHERE tsx BETWEEN 21000 AND 21999;
SELECT count(compress_chunk(ch)) FROM show_chunks('t') ch;

-- ALP_RD with narrowing and NULLs: every 10th row is NULL.
INSERT INTO source
SELECT 22000 + i,
       (prand_fraction(i + 101) * power(2::float8, 40))::float4,
       (prand_fraction(i) * power(2::float8, -20))::float4::float8
FROM generate_series(0, 999) i;
UPDATE source SET f4 = NULL, f8 = NULL
WHERE tsx BETWEEN 22000 AND 22999 AND (tsx - 22000) % 10 = 7;
INSERT INTO t SELECT * FROM source WHERE tsx BETWEEN 22000 AND 22999;
SELECT count(compress_chunk(ch)) FROM show_chunks('t') ch;

-- float32 decimal places:
-- the float32 path stores the number of decimal places d and no second
-- scale. each block of the float32 column takes a different d. the first
-- block holds integers at or above 2^23, which take d = 0. the second
-- block holds values below 0.0002, which take d = 10. the third block
-- holds values with 4 places. the last block mixes 1 and 3 places, which
-- gives d = 3. the double column holds values with 12 places.
INSERT INTO source
SELECT 23000 + i,
       CASE WHEN i < 256 THEN (8388608 + prand(i + 101, 100000000))::float4
            WHEN i < 512 THEN (prand(i + 101, 2000000) / 10000000000.0)::float4
            WHEN i < 768 THEN (prand(i + 101, 2000000) / 10000.0)::float4
            ELSE (prand(i + 101, 20000) / CASE WHEN i % 2 = 0 THEN 10.0 ELSE 1000.0 END)::float4 END,
       prand(i, 2000000000) / 1000000000000.0
FROM generate_series(0, 999) i;
INSERT INTO t SELECT * FROM source WHERE tsx BETWEEN 23000 AND 23999;
SELECT count(compress_chunk(ch)) FROM show_chunks('t') ch;

-- short batches:
-- a chunk of 10 equal values ends before AFC_RLE_CHECKPOINT, and the
-- analyzer turns the 10 values into one RLE block. a chunk of 3 values is
-- below AFC_DICT_MIN_COUNT (4), so the dictionary is not tried. a chunk of
-- one value holds a single RLE block.
INSERT INTO source SELECT 24000 + i, 1.5::float4, 0.1::float8 FROM generate_series(0, 9) i;
INSERT INTO source SELECT 25000 + i, (i * 1.25)::float4, i * 0.25 FROM generate_series(0, 2) i;
INSERT INTO source VALUES (26000, 3.25, 0.3);
INSERT INTO t SELECT * FROM source WHERE tsx >= 24000;
SELECT count(compress_chunk(ch)) FROM show_chunks('t') ch;

-- decompress every column of every chunk. the per-column counts also
-- verify the NULL bookkeeping
SELECT count(*) AS total, count(f4) AS f4, count(f8) AS f8 FROM t;

-- compare the decompressed rows against the uncompressed reference copy,
-- first with bulk decompression and then row by row
SELECT count(*) AS roundtrip_mismatches FROM (
  (SELECT * FROM t EXCEPT SELECT * FROM source)
  UNION ALL
  (SELECT * FROM source EXCEPT SELECT * FROM t)
) diff;

SET timescaledb.enable_bulk_decompression = OFF;
SELECT count(*) AS roundtrip_mismatches FROM (
  (SELECT * FROM t EXCEPT SELECT * FROM source)
  UNION ALL
  (SELECT * FROM source EXCEPT SELECT * FROM t)
) diff;
RESET timescaledb.enable_bulk_decompression;

-- verify the existence of the compressed chunks using the AFC compressor
CREATE TABLE compressed_chunks AS
SELECT
  cs.compress_relid as compressed_chunk,
  ccs.numrows_pre_compression,
  ccs.numrows_post_compression
FROM
  show_chunks('t') c
  INNER JOIN _timescaledb_catalog.chunk cat
    ON (c = cat.relid)
  INNER JOIN _timescaledb_catalog.compression_settings cs
    ON (cs.relid = cat.relid)
  INNER JOIN _timescaledb_catalog.compression_chunk_size ccs
    ON (ccs.chunk_id = cat.id);

CREATE TABLE compression_info (compressed_chunk regclass, col text, result text, num_rows int);

DO $$
DECLARE
  table_ref regclass;
  col name;
BEGIN
  FOR table_ref IN
    SELECT compressed_chunk as table_ref FROM compressed_chunks
  LOOP
    FOR col IN
      SELECT att.attname
      FROM pg_attribute att
      WHERE att.attrelid = table_ref
        AND att.atttypid = '_timescaledb_internal.compressed_data'::regtype
        AND att.attnum > 0
        AND NOT att.attisdropped
      ORDER BY att.attnum
    LOOP
      EXECUTE format(
        'INSERT INTO compression_info (
          SELECT
            %L::regclass as compressed_chunk,
            %L,
            (_timescaledb_functions.compressed_data_info(%I))::text as result,
            count(*) as num_rows
          FROM %s
          GROUP BY 1,2,3)',
        table_ref, col, col, table_ref
      );
    END LOOP;
  END LOOP;
END;
$$;

SELECT
  ci.*,
  ccs.numrows_pre_compression,
  ccs.numrows_post_compression
FROM
  compression_info ci
  INNER JOIN compressed_chunks ccs
    ON (ci.compressed_chunk = ccs.compressed_chunk)
ORDER BY
  1,2,3;

-- cleanup:
DROP TABLE compression_info;
DROP TABLE compressed_chunks;
DROP TABLE source;
DROP FUNCTION prand_fraction(int);
DROP FUNCTION prand(int, int);
RESET timescaledb.enable_afc_compression;
