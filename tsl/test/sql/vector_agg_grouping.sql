-- This file and its contents are licensed under the Timescale License.
-- Please see the included NOTICE for copyright information and
-- LICENSE-TIMESCALE for a copy of the license.

\c :TEST_DBNAME :ROLE_SUPERUSER
-- helper function: float -> pseudorandom float [-0.5..0.5]
CREATE OR REPLACE FUNCTION mix(x anyelement) RETURNS float8 AS $$
    SELECT hashfloat8(x::float8) / pow(2, 32)
$$ LANGUAGE SQL;

-- To not confuse null with empty strings in the test reference
\pset null $

-- First, check the test GUC we're using. It must complain even in case when
-- there's no partial aggregation at all. Test this on a table with one chunk.
create table onechunk(t int) with (tsdb.hypertable, tsdb.partition_column = 't',
    tsdb.compress, tsdb.chunk_interval = 1000);

insert into onechunk select 1;

select count(compress_chunk(x)) from show_chunks('onechunk') x;

set timescaledb.debug_require_vector_agg = 'require';
set max_parallel_workers_per_gather = 0;

\set ON_ERROR_STOP 0
select t, count(*) from onechunk group by t order by t limit 1;
\set ON_ERROR_STOP 1

reset timescaledb.debug_require_vector_agg;
reset max_parallel_workers_per_gather;

drop table onechunk;

-- Prepare the table for main tests.
\set CHUNKS 2::int
\set CHUNK_ROWS 100000::int
\set GROUPING_CARDINALITY 10::int

create table agggroup(t int NOT NULL, s int,
    cint2 int2, cint4 int4, cint8 int8);
select create_hypertable('agggroup', 's', chunk_time_interval => :GROUPING_CARDINALITY / :CHUNKS);

create view source as
select s * 10000 + t as t,
    s,
    case when t % 1051 = 0 then null
        else (mix(s + t * 1019) * 32767)::int2 end as cint2,
    (mix(s + t * 1021) * 32767)::int4 as cint4,
    (mix(s + t * 1031) * 32767)::int8 as cint8
from
    generate_series(1::int, :CHUNK_ROWS * :CHUNKS / :GROUPING_CARDINALITY) t,
    generate_series(0::int, :GROUPING_CARDINALITY - 1::int) s(s)
;

insert into agggroup select * from source where s = 1;

alter table agggroup set (timescaledb.compress, timescaledb.compress_orderby = 't',
    timescaledb.compress_segmentby = 's');

select count(compress_chunk(x)) from show_chunks('agggroup') x;

alter table agggroup add column ss int default 11;
alter table agggroup add column x text default '11';

insert into agggroup
select *, ss::text as x from (
    select *,
        case
            -- null in entire batch
            when s = 2 then null
            -- null for some rows
            when s = 3 and t % 1051 = 0 then null
            -- for some rows same as default
            when s = 4 and t % 1057 = 0 then 11
            -- not null for entire batch
            else s
        end as ss
    from source where s != 1
) t
;
select count(compress_chunk(x)) from show_chunks('agggroup') x;
vacuum freeze analyze agggroup;


set timescaledb.debug_require_vector_agg = 'require';
-- Uncomment to generate reference. Note that there are minor discrepancies
-- on float4 due to different numeric stability in our and PG implementations.
--set timescaledb.enable_vectorized_aggregation to off; set timescaledb.debug_require_vector_agg = 'allow';

select
    format('%sselect %s%s(%s) from agggroup%s%s%s;',
            explain,
            grouping || ', ',
            function, variable,
            ' where ' || condition,
            ' group by ' || grouping,
            format(' order by %s(%s), ', function, variable) || grouping || ' limit 10',
            function, variable)
from
    unnest(array[
        'explain (buffers off, costs off) ',
        null]) explain,
    unnest(array[
        'cint2',
        '*']) variable,
    unnest(array[
        'min',
        'count']) function,
    unnest(array[
        null,
        'cint2 > 0',
        'cint2 is null',
        'cint2 is null and x is null']) with ordinality as condition(condition, n),
    unnest(array[
        'cint4, cint2',
        'cint4, cint8',
        'cint2, cint4, cint8',
        's, cint2',
        's, ss',
        's, x',
        'ss, cint2, x',
        'ss, s',
        'ss, x, cint2',
        't, s, ss, x, cint4, cint8, cint2',
        'x']) with ordinality as grouping(grouping, n)
where
    true
    and (explain is null /* or condition is null and grouping = 's' */)
    and (variable != '*' or function = 'count')
order by explain, condition.n, variable, function, grouping.n
\gexec

reset timescaledb.debug_require_vector_agg;


-- Test long text columns. Also make one of them a segmentby, so that we can
-- test the long scalar values.
create table long(t int, a text, b text, c text, d text);
select create_hypertable('long', 't');
insert into long select n, a, x, x, x from (
    select n, 'short' || m a, repeat('1', 100 * 4 + n) x
    from generate_series(1, 4) n,
        generate_series(1, 4) m) t
;
insert into long values (-1, 'a', 'b', 'c', 'd');
insert into long values (-2, repeat('long', 1000), 'b', 'c', 'd');
alter table long set (timescaledb.compress, timescaledb.compress_segmentby = 'a',
    timescaledb.compress_orderby = 't desc');
select count(compress_chunk(x)) from show_chunks('long') x;

set timescaledb.debug_require_vector_agg = 'require';
-- Uncomment to generate reference.
--set timescaledb.enable_vectorized_aggregation to off; set timescaledb.debug_require_vector_agg = 'allow';

-- Various placements of long scalar column
select sum(t) from long group by a, b, c, d order by 1 limit 10;
select sum(t) from long group by d, b, c, a order by 1 limit 10;
select sum(t) from long group by d, b, a, c order by 1 limit 10;

-- Just the scalar column
select sum(t) from long group by a order by 1;

-- No scalar columns
select sum(t) from long group by b, c, d order by 1 limit 10;

-- Expressions with scalar column
select substr(a || b, 1, 10), sum(t) from long group by a || b order by 1, 2 limit 10;

-- No functions
select a, b, c, d from long group by a, b, c, d order by a, b, c, d limit 10;

select a, b, c, d from long group by a, b, c, d order by d, c, b, a limit 10;

reset timescaledb.debug_require_vector_agg;
reset timescaledb.enable_vectorized_aggregation;


-- Test various serialized key lengths. We want to touch the transition from short
-- to long varlena header for the serialized key.
create table keylength(t int, a text, b text);
select create_hypertable('keylength', 't');
insert into keylength select t, 'a', repeat('b', t) from generate_series(1, 1000) t;
insert into keylength values (-1, '', ''); -- second chunk
alter table keylength set (timescaledb.compress, timescaledb.compress_segmentby = '',
    timescaledb.compress_orderby = 't desc');
select count(compress_chunk(x)) from show_chunks('keylength') x;

set timescaledb.debug_require_vector_agg = 'require';
-- Uncomment to generate reference.
--set timescaledb.enable_vectorized_aggregation to off; set timescaledb.debug_require_vector_agg = 'allow';

select sum(t) from keylength group by a, b order by 1 desc limit 10;
select sum(t) from keylength group by b, a order by 1 desc limit 10;

reset timescaledb.debug_require_vector_agg;
reset timescaledb.enable_vectorized_aggregation;


-- Add a very simple test for NULLs. We also have some null values in the general
-- grouping test above.
create table groupnull(t int, a text, b text);
select create_hypertable('groupnull', 't');
insert into groupnull values (1, '1', null), (2, null, '2'), (3000000, '3', '3');
alter table groupnull set (timescaledb.compress, timescaledb.compress_segmentby = '',
    timescaledb.compress_orderby = 't desc');
select count(compress_chunk(x)) from show_chunks('groupnull') x;

set timescaledb.debug_require_vector_agg = 'require';
-- Uncomment to generate reference.
--set timescaledb.enable_vectorized_aggregation to off; set timescaledb.debug_require_vector_agg = 'allow';

select sum(t), a, b from groupnull group by a, b order by 1;
select sum(t), a, b from groupnull group by b, a order by 1;

reset timescaledb.debug_require_vector_agg;
reset timescaledb.enable_vectorized_aggregation;


-- Grouping columns not in the output targetlist must map to the right output
-- positions, even when one column's input position equals another's output.
create table groupnotinto(t int, a int, b int);
select create_hypertable('groupnotinto', 't', chunk_time_interval => 1000000);
insert into groupnotinto select g, g % 100, g % 5 from generate_series(1, 1000) g;
alter table groupnotinto set (timescaledb.compress, timescaledb.compress_segmentby = 'b');
select count(compress_chunk(x)) from show_chunks('groupnotinto') x;

set timescaledb.debug_require_vector_agg = 'require';
-- Uncomment to generate reference.
--set timescaledb.enable_vectorized_aggregation to off; set timescaledb.debug_require_vector_agg = 'allow';

-- Expecting 100 distinct (a, b) groups.
select count(*) from (select count(*) from groupnotinto group by a, b) g;
select count(*) from (select count(*) from groupnotinto group by b, a) g;
-- A grouping column also used in the output is handled the same way.
select count(*) from (select b, count(*) from groupnotinto group by a, b) g;

reset timescaledb.debug_require_vector_agg;
reset timescaledb.enable_vectorized_aggregation;


-- Grouping by a computed expression on a single chunk.
create table onechunkbucket(ts timestamptz not null, host text, v float8)
    with (tsdb.hypertable, tsdb.segmentby = 'host', tsdb.orderby = 'ts desc',
        tsdb.chunk_interval = '1 day');
insert into onechunkbucket
select '2026-01-01 00:00:00+00'::timestamptz + g * interval '1 min', 'h' || (g % 4), g
from generate_series(0, 1439) g;
select count(compress_chunk(x)) from show_chunks('onechunkbucket') x;
vacuum analyze onechunkbucket;

set timescaledb.debug_require_vector_agg = 'require';
-- Uncomment to generate reference.
--set timescaledb.enable_vectorized_aggregation to off; set timescaledb.debug_require_vector_agg = 'allow';

explain (costs off)
select time_bucket('1 hour', ts) b, sum(v) from onechunkbucket group by b;
select time_bucket('4 hours', ts) b, sum(v) from onechunkbucket group by b order by b;
select time_bucket('1 hour', ts) b, host, max(v) from onechunkbucket
group by b, host order by b, host limit 3;
select date_bin('6 hours', ts, '2000-01-01 00:00:00+00') b, count(*), min(v)
from onechunkbucket group by b order by b;

select sum(case when ts < now() then 1 end) from onechunkbucket;
select count(*) from onechunkbucket group by case when ts < now() then 1 end order by 1;

reset timescaledb.debug_require_vector_agg;
reset timescaledb.enable_vectorized_aggregation;

-- Sorted grouping by a computed expression on a single chunk.
set enable_hashagg to off;
set timescaledb.debug_require_vector_agg = 'require';
explain (costs off)
select time_bucket('1 hour', ts) b, host, sum(v) from onechunkbucket
group by host, b order by host, b desc;
select time_bucket('1 hour', ts) b, host, sum(v) from onechunkbucket
where host = 'h0' group by host, b order by host, b desc;

-- Reverse order and sorted merge are not vectorized, but need no Result node.
set timescaledb.debug_require_vector_agg = 'allow';
explain (costs off)
select time_bucket('1 hour', ts) b, sum(v) from onechunkbucket group by b order by b;
explain (costs off)
select time_bucket('1 hour', ts) b, sum(v) from onechunkbucket group by b order by b desc;
select time_bucket('1 hour', ts) b, sum(v) from onechunkbucket group by b order by b desc limit 3;

reset enable_hashagg;
reset timescaledb.debug_require_vector_agg;

-- Single chunk under ChunkAppend with a one-time filter.
explain (costs off)
select time_bucket('4 hours', ts) b, sum(v) from onechunkbucket
where current_setting('datestyle') <> '' group by b;
select time_bucket('4 hours', ts) b, sum(v) from onechunkbucket
where current_setting('datestyle') <> '' group by b order by b;
select time_bucket('4 hours', ts) b, sum(v) from onechunkbucket
where current_setting('datestyle') = '' group by b order by b;

prepare onechunk_param(int) as
select time_bucket('4 hours', ts) b, sum(v) from onechunkbucket where $1 > 0 group by b order by b;
set plan_cache_mode to force_generic_plan;
explain (costs off) execute onechunk_param(1);
execute onechunk_param(1);
execute onechunk_param(0);
reset plan_cache_mode;
deallocate onechunk_param;

-- Sorted single chunk under ChunkAppend grouped by an expression.
create table bucketsort(ts timestamptz not null, dev int, v float8);
select create_hypertable('bucketsort', by_range('ts'));
alter table bucketsort set (timescaledb.compress, timescaledb.compress_orderby = 'dev, ts');
insert into bucketsort select '2026-01-01 00:00:00+00'::timestamptz + i * interval '10 sec', i % 10, i
from generate_series(1, 1000) i;
select count(compress_chunk(x)) from show_chunks('bucketsort') x;
vacuum analyze bucketsort;

set enable_hashagg to off;
explain (costs off)
select time_bucket('1 minute', ts) b, count(*) from bucketsort
where ts > now() - interval '10 years' group by b order by b limit 5;
select time_bucket('1 minute', ts) b, count(*) from bucketsort
where ts > now() - interval '10 years' group by b order by b limit 5;
reset enable_hashagg;
