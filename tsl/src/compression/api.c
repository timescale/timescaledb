/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

/* This file contains the implementation for SQL utility functions that
 *  compress and decompress chunks
 */
#include <postgres.h>
#include <access/tableam.h>
#include <access/xact.h>
#include <catalog/dependency.h>
#include <catalog/index.h>
#include <catalog/indexing.h>
#include <catalog/pg_am.h>
#include <catalog/pg_class.h>
#include <commands/event_trigger.h>
#include <commands/tablecmds.h>
#include <commands/trigger.h>
#include <miscadmin.h>
#include <nodes/makefuncs.h>
#include <nodes/parsenodes.h>
#include <nodes/pg_list.h>
#include <parser/parse_func.h>
#include <postgres_ext.h>
#include <storage/lmgr.h>
#include <storage/lockdefs.h>
#include <tcop/utility.h>
#include <trigger.h>
#include <utils/acl.h>
#include <utils/builtins.h>
#include <utils/elog.h>
#include <utils/fmgrprotos.h>
#include <utils/inval.h>
#include <utils/snapmgr.h>

#include "compat/compat.h"
#include "annotations.h"
#include "api.h"
#include "cache.h"
#include "chunk.h"
#include "compression.h"
#include "compression_storage.h"
#include "create.h"
#include "debug_point.h"
#include "dimension_slice.h"
#include "error_utils.h"
#include "errors.h"
#include "guc.h"
#include "hypercube.h"
#include "hypertable.h"
#include "hypertable_cache.h"
#include "indexing.h"
#include "nodes/columnar_scan/columnar_scan.h"
#include "recompress.h"
#include "scan_iterator.h"
#include "scanner.h"
#include "ts_catalog/array_utils.h"
#include "ts_catalog/catalog.h"
#include "ts_catalog/chunk_column_stats.h"
#include "ts_catalog/compression_chunk_size.h"
#include "ts_catalog/continuous_agg.h"
#include "utils.h"
#include "wal_utils.h"

typedef struct CompressChunkCxt
{
	Hypertable *srcht;
	Chunk *srcht_chunk; /* chunk from srcht */
} CompressChunkCxt;

static Oid get_compressed_chunk_index_for_recompression(Chunk *uncompressed_chunk);

static Node *
create_dummy_query()
{
	RawStmt *query = NULL;
	query = makeNode(RawStmt);
	query->stmt = (Node *) makeNode(SelectStmt);
	return (Node *) query;
}

void
compression_chunk_size_catalog_insert(int32 src_chunk_id, const RelationSize *src_size,
									  const RelationSize *compress_size,
									  int64 rowcnt_pre_compression, int64 rowcnt_post_compression,
									  int64 rowcnt_frozen)
{
	Catalog *catalog = ts_catalog_get();
	Relation rel;
	TupleDesc desc;

	Datum values[Natts_compression_chunk_size];
	bool nulls[Natts_compression_chunk_size] = { false };

	rel = table_open(catalog_get_table_id(catalog, COMPRESSION_CHUNK_SIZE), RowExclusiveLock);
	desc = RelationGetDescr(rel);

	memset(values, 0, sizeof(values));

	values[AttrNumberGetAttrOffset(Anum_compression_chunk_size_chunk_id)] =
		Int32GetDatum(src_chunk_id);
	values[AttrNumberGetAttrOffset(Anum_compression_chunk_size_uncompressed_heap_size)] =
		Int64GetDatum(src_size->heap_size);
	values[AttrNumberGetAttrOffset(Anum_compression_chunk_size_uncompressed_toast_size)] =
		Int64GetDatum(src_size->toast_size);
	values[AttrNumberGetAttrOffset(Anum_compression_chunk_size_uncompressed_index_size)] =
		Int64GetDatum(src_size->index_size);
	values[AttrNumberGetAttrOffset(Anum_compression_chunk_size_compressed_heap_size)] =
		Int64GetDatum(compress_size->heap_size);
	values[AttrNumberGetAttrOffset(Anum_compression_chunk_size_compressed_toast_size)] =
		Int64GetDatum(compress_size->toast_size);
	values[AttrNumberGetAttrOffset(Anum_compression_chunk_size_compressed_index_size)] =
		Int64GetDatum(compress_size->index_size);
	values[AttrNumberGetAttrOffset(Anum_compression_chunk_size_numrows_pre_compression)] =
		Int64GetDatum(rowcnt_pre_compression);
	values[AttrNumberGetAttrOffset(Anum_compression_chunk_size_numrows_post_compression)] =
		Int64GetDatum(rowcnt_post_compression);
	values[AttrNumberGetAttrOffset(Anum_compression_chunk_size_numrows_frozen_immediately)] =
		Int64GetDatum(rowcnt_frozen);

	ts_catalog_insert_values(rel, desc, values, nulls);
	table_close(rel, RowExclusiveLock);
}

static int
compression_chunk_size_catalog_update_merged(int32 chunk_id, const RelationSize *size,
											 const RelationSize *merge_size,
											 int64 merge_rowcnt_pre_compression,
											 int64 merge_rowcnt_post_compression)
{
	ScanIterator iterator =
		ts_scan_iterator_create(COMPRESSION_CHUNK_SIZE, RowExclusiveLock, CurrentMemoryContext);
	bool updated = false;

	iterator.ctx.index =
		catalog_get_index(ts_catalog_get(), COMPRESSION_CHUNK_SIZE, COMPRESSION_CHUNK_SIZE_PKEY);
	ts_scan_iterator_scan_key_init(&iterator,
								   Anum_compression_chunk_size_pkey_chunk_id,
								   BTEqualStrategyNumber,
								   F_INT4EQ,
								   Int32GetDatum(chunk_id));
	ts_scanner_foreach(&iterator)
	{
		Datum values[Natts_compression_chunk_size];
		bool replIsnull[Natts_compression_chunk_size] = { false };
		bool repl[Natts_compression_chunk_size] = { false };
		bool should_free;
		TupleInfo *ti = ts_scan_iterator_tuple_info(&iterator);
		HeapTuple tuple = ts_scanner_fetch_heap_tuple(ti, false, &should_free);
		HeapTuple new_tuple;
		heap_deform_tuple(tuple, ts_scanner_get_tupledesc(ti), values, replIsnull);

		/* Increment existing sizes with sizes from uncompressed chunk. */
		values[AttrNumberGetAttrOffset(Anum_compression_chunk_size_uncompressed_heap_size)] =
			Int64GetDatum(size->heap_size +
						  DatumGetInt64(values[AttrNumberGetAttrOffset(
							  Anum_compression_chunk_size_uncompressed_heap_size)]));
		repl[AttrNumberGetAttrOffset(Anum_compression_chunk_size_uncompressed_heap_size)] = true;
		values[AttrNumberGetAttrOffset(Anum_compression_chunk_size_uncompressed_toast_size)] =
			Int64GetDatum(size->toast_size +
						  DatumGetInt64(values[AttrNumberGetAttrOffset(
							  Anum_compression_chunk_size_uncompressed_toast_size)]));
		repl[AttrNumberGetAttrOffset(Anum_compression_chunk_size_uncompressed_toast_size)] = true;
		values[AttrNumberGetAttrOffset(Anum_compression_chunk_size_uncompressed_index_size)] =
			Int64GetDatum(size->index_size +
						  DatumGetInt64(values[AttrNumberGetAttrOffset(
							  Anum_compression_chunk_size_uncompressed_index_size)]));
		repl[AttrNumberGetAttrOffset(Anum_compression_chunk_size_uncompressed_index_size)] = true;
		values[AttrNumberGetAttrOffset(Anum_compression_chunk_size_compressed_heap_size)] =
			Int64GetDatum(merge_size->heap_size);
		repl[AttrNumberGetAttrOffset(Anum_compression_chunk_size_compressed_heap_size)] = true;
		values[AttrNumberGetAttrOffset(Anum_compression_chunk_size_compressed_toast_size)] =
			Int64GetDatum(merge_size->toast_size);
		repl[AttrNumberGetAttrOffset(Anum_compression_chunk_size_compressed_toast_size)] = true;
		values[AttrNumberGetAttrOffset(Anum_compression_chunk_size_compressed_index_size)] =
			Int64GetDatum(merge_size->index_size);
		repl[AttrNumberGetAttrOffset(Anum_compression_chunk_size_compressed_index_size)] = true;
		values[AttrNumberGetAttrOffset(Anum_compression_chunk_size_numrows_pre_compression)] =
			Int64GetDatum(merge_rowcnt_pre_compression +
						  DatumGetInt64(values[AttrNumberGetAttrOffset(
							  Anum_compression_chunk_size_numrows_pre_compression)]));
		repl[AttrNumberGetAttrOffset(Anum_compression_chunk_size_numrows_pre_compression)] = true;
		values[AttrNumberGetAttrOffset(Anum_compression_chunk_size_numrows_post_compression)] =
			Int64GetDatum(merge_rowcnt_post_compression +
						  DatumGetInt64(values[AttrNumberGetAttrOffset(
							  Anum_compression_chunk_size_numrows_post_compression)]));
		repl[AttrNumberGetAttrOffset(Anum_compression_chunk_size_numrows_post_compression)] = true;

		new_tuple =
			heap_modify_tuple(tuple, ts_scanner_get_tupledesc(ti), values, replIsnull, repl);
		ts_catalog_update(ti->scanrel, new_tuple);
		heap_freetuple(new_tuple);

		if (should_free)
		{
			heap_freetuple(tuple);
		}

		updated = true;
		break;
	}

	ts_scan_iterator_end(&iterator);
	ts_scan_iterator_close(&iterator);
	return updated;
}

static void
get_hypertable_or_cagg_name(Hypertable *ht, Name objname)
{
	ContinuousAggHypertableStatus status = ts_continuous_agg_hypertable_status(ht->fd.id);
	if (status == HypertableIsNotContinuousAgg || status == HypertableIsRawTable)
	{
		namestrcpy(objname, NameStr(ht->fd.table_name));
	}
	else if (status == HypertableIsMaterialization)
	{
		ContinuousAgg *cagg = ts_continuous_agg_find_by_mat_hypertable_id(ht->fd.id, false);
		namestrcpy(objname, NameStr(cagg->data.user_view_name));
	}
	else
	{
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("unexpected hypertable status for %s %d",
						NameStr(ht->fd.table_name),
						status)));
	}
}

static void
check_compression_enabled(Hypertable *ht)
{
	if (!TS_HYPERTABLE_HAS_COMPRESSION_ENABLED(ht))
	{
		NameData cagg_ht_name;
		get_hypertable_or_cagg_name(ht, &cagg_ht_name);
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("columnstore not enabled on \"%s\"", NameStr(cagg_ht_name)),
				 errdetail("It is not possible to convert chunks to columnstore on a hypertable or"
						   " continuous aggregate that does not have columnstore enabled."),
				 errhint("Enable columnstore using ALTER TABLE/MATERIALIZED VIEW with"
						 " the timescaledb.enable_columnstore option.")));
	}
}

static void
compresschunkcxt_init(CompressChunkCxt *cxt, Cache *hcache, Oid hypertable_relid, Oid chunk_relid)
{
	Hypertable *srcht = ts_hypertable_cache_get_entry(hcache, hypertable_relid, CACHE_FLAG_NONE);
	Chunk *srcchunk;

	check_compression_enabled(srcht);

	if (!srcht->space) /* something is wrong */
	{
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR), errmsg("missing hyperspace for hypertable")));
	}
	/* refetch the srcchunk with all attributes filled in */
	srcchunk = ts_chunk_get_by_relid(chunk_relid, true);
	ts_chunk_validate_chunk_status_for_operation(srcchunk, CHUNK_COMPRESS, true);
	cxt->srcht = srcht;
	cxt->srcht_chunk = srcchunk;
}

/*
 * Check that the chunk and its compressed relation are owned by the given role.
 */
static bool
chunk_relations_owned_by(const Chunk *chunk, Oid owner)
{
	Oid compressed_relid = ts_relation_get_compressed_relid(chunk->fd.relid);

	return ts_rel_get_owner(chunk->fd.relid) == owner &&
		   (!OidIsValid(compressed_relid) || ts_rel_get_owner(compressed_relid) == owner);
}

static Chunk *
find_chunk_to_merge_into(Hypertable *ht, Chunk *current_chunk)
{
	int64 max_chunk_interval, current_chunk_interval = 0, compressed_chunk_interval = 0;
	Chunk *previous_chunk;
	Point *p;

	const Dimension *time_dim = hyperspace_get_open_dimension(ht->space, 0);

	if (!time_dim || time_dim->fd.compress_interval_length == 0)
	{
		return NULL;
	}

	Assert(current_chunk->cube->num_slices > 0);
	Assert(current_chunk->cube->slices[0]->fd.dimension_id == time_dim->fd.id);

	max_chunk_interval = time_dim->fd.compress_interval_length;

	p = ts_point_create(current_chunk->cube->num_slices);

	/* First coordinate is the time coordinates and we want it to fall into previous chunk
	 * hence we reduce it by 1
	 */
	p->coordinates[p->num_coords++] = current_chunk->cube->slices[0]->fd.range_start - 1;
	current_chunk_interval = current_chunk->cube->slices[0]->fd.range_end -
							 current_chunk->cube->slices[0]->fd.range_start;

	for (int i = p->num_coords; i < current_chunk->cube->num_slices; i++)
	{
		p->coordinates[p->num_coords++] = current_chunk->cube->slices[i]->fd.range_start;
	}

	previous_chunk = ts_hypertable_find_chunk_for_point(ht, p, ExclusiveLock);

	/* The chunk status was read before the lock was taken, re-read it */
	if (previous_chunk)
	{
		previous_chunk = ts_chunk_get_by_id(previous_chunk->fd.id, false);
	}

	/* If there is no previous adjacent chunk along the time dimension or
	 * if it hasn't been compressed yet, we can't merge.
	 */
	if (!previous_chunk || !ts_chunk_is_compressed(previous_chunk))
	{
		return NULL;
	}

	/* Merging rewrites the previous chunk, so it must have the hypertable owner */
	if (!chunk_relations_owned_by(previous_chunk, ts_rel_get_owner(ht->main_table_relid)))
	{
		return NULL;
	}

	Assert(previous_chunk->cube->num_slices > 0);
	Assert(previous_chunk->cube->slices[0]->fd.dimension_id == time_dim->fd.id);

	compressed_chunk_interval = previous_chunk->cube->slices[0]->fd.range_end -
								previous_chunk->cube->slices[0]->fd.range_start;

	/* If the slices do not match (except on time dimension), we cannot merge the chunks. */
	if (previous_chunk->cube->num_slices != current_chunk->cube->num_slices)
	{
		return NULL;
	}

	for (int i = 1; i < previous_chunk->cube->num_slices; i++)
	{
		if (!ts_dimension_slices_equal(previous_chunk->cube->slices[i],
									   current_chunk->cube->slices[i]))
		{
			return NULL;
		}
	}

	/* If the compressed chunk is full, we can't merge any more. */
	if (compressed_chunk_interval == 0 ||
		compressed_chunk_interval + current_chunk_interval > max_chunk_interval)
	{
		return NULL;
	}

	/* Get reloid of the previous compressed chunk via settings */
	CompressionSettings *prev_comp_settings = ts_compression_settings_get(previous_chunk->fd.relid);
	CompressionSettings *ht_comp_settings = ts_compression_settings_get(ht->main_table_relid);
	if (!ts_compression_settings_equal_with_defaults(ht_comp_settings, prev_comp_settings))
	{
		return NULL;
	}

	/* We don't support merging chunks with sequence numbers */
	if (get_attnum(prev_comp_settings->fd.compress_relid,
				   COMPRESSION_COLUMN_METADATA_SEQUENCE_NUM_NAME) != InvalidAttrNumber)
	{
		return NULL;
	}

	return previous_chunk;
}

/* Check if compression order is violated by merging in a new chunk
 * Because data merged in uses higher sequence numbers than any data already in the chunk,
 * the only way the order is guaranteed can be if we know the data we are merging in would come
 * after the existing data according to the compression order. This is true if the data being merged
 * in has timestamps greater than the existing data and the first column in the order by is time
 * ASC.
 *
 * The CompressChunkCxt references the chunk we are merging and mergable_chunk is the chunk we
 * are merging into.
 */
static bool
check_is_chunk_order_violated_by_merge(CompressChunkCxt *cxt, const Dimension *time_dim,
									   Chunk *mergable_chunk)
{
	const DimensionSlice *mergable_slice =
		ts_hypercube_get_slice_by_dimension_id(mergable_chunk->cube, time_dim->fd.id);
	if (!mergable_slice)
	{
		elog(ERROR, "mergeable chunk has no time dimension slice");
	}
	const DimensionSlice *compressed_slice =
		ts_hypercube_get_slice_by_dimension_id(cxt->srcht_chunk->cube, time_dim->fd.id);
	if (!compressed_slice)
	{
		elog(ERROR, "columnstore chunk has no time dimension slice");
	}
	/*
	 * Ensure the compressed chunk is AFTER the chunk that
	 * it is being merged into. This is already guaranteed by previous checks.
	 */
	Ensure(mergable_slice->fd.range_end == compressed_slice->fd.range_start,
		   "chunk being merged is not after the chunk that is being merged into");
	CompressionSettings *ht_settings =
		ts_compression_settings_get(mergable_chunk->hypertable_relid);

	char *attname = get_attname(cxt->srcht->main_table_relid, time_dim->column_attno, false);
	int index = ts_array_position(ht_settings->fd.orderby, attname);

	/* Primary dimension column should be first compress_orderby column. */
	if (index != 1)
	{
		return true;
	}

	return false;
}

/*
 * Compress a chunk. When settings are given, they are used for a new
 * compressed chunk instead of the hypertable settings.
 */
static Oid
compress_chunk_impl(Oid hypertable_relid, Oid chunk_relid, CompressionSettings *settings,
					int caller_refcnt)
{
	Oid result_chunk_id = chunk_relid;
	CompressChunkCxt cxt = { 0 };
	Chunk *mergable_chunk;
	/* Only set when we create a fresh compressed chunk; the merge path works
	 * purely off the compressed relation Oid since the compressed chunk has no
	 * entry in the chunk catalog. */
	Oid compress_chunk_relid;
	Cache *hcache;
	RelationSize before_size, after_size;
	CompressionStats cstat;
	bool new_compressed_chunk = false;

	hcache = ts_hypertable_cache_pin();
	compresschunkcxt_init(&cxt, hcache, hypertable_relid, chunk_relid);

	/* acquire locks on src and compress hypertable and src chunk */
	ereport(DEBUG1,
			(errmsg("acquiring locks for converting to columnstore \"%s.%s\"",
					get_namespace_name(get_rel_namespace(chunk_relid)),
					get_rel_name(chunk_relid))));
	LockRelationOid(cxt.srcht->main_table_relid, AccessShareLock);
	LockRelationOid(cxt.srcht_chunk->fd.relid, ExclusiveLock);

	/* acquire locks on catalog tables to keep till end of txn */
	LockRelationOid(catalog_get_table_id(ts_catalog_get(), CHUNK), RowExclusiveLock);
	ereport(DEBUG1,
			(errmsg("locks acquired for converting to columnstore \"%s.%s\"",
					get_namespace_name(get_rel_namespace(chunk_relid)),
					get_rel_name(chunk_relid))));

	DEBUG_WAITPOINT("compress_chunk_impl_start");

	/*
	 * Re-read the state of the chunk after all locks have been acquired and ensure
	 * it is still uncompressed. Another process running in parallel might have
	 * already performed the compression while we were waiting for the locks to be
	 * acquired.
	 */
	Chunk *chunk_state_after_lock = ts_chunk_get_by_relid(chunk_relid, false);

	/*
	 * The chunk may have been dropped by a concurrent drop_chunks or DROP TABLE
	 * while we were waiting for the locks. Report it as a clean concurrency
	 * error instead of a bare "chunk not found".
	 */
	if (chunk_state_after_lock == NULL)
	{
		ereport(ERROR,
				(errcode(ERRCODE_LOCK_NOT_AVAILABLE),
				 errmsg("chunk deleted by other transaction"),
				 errhint("Retry the operation again.")));
	}

	/* Throw error if chunk has invalid status for operation */
	ts_chunk_validate_chunk_status_for_operation(chunk_state_after_lock, CHUNK_COMPRESS, true);

	/* Re-read the hypertable as well, compression could have been disabled */
	cxt.srcht = ts_hypertable_get_by_id(cxt.srcht->fd.id);
	Ensure(cxt.srcht, "hypertable deleted by other transaction");
	check_compression_enabled(cxt.srcht);

	/* get compression properties for hypertable */
	mergable_chunk = settings ? NULL : find_chunk_to_merge_into(cxt.srcht, cxt.srcht_chunk);
	if (!mergable_chunk)
	{
		/*
		 * Set up a dummy parsetree since we're calling AlterTableInternal
		 * inside create_compress_chunk(). We can use anything here because we
		 * are not calling EventTriggerDDLCommandEnd but we use a parse tree
		 * type that CreateCommandTag can handle to avoid spurious printouts
		 * in the event that EventTriggerDDLCommandEnd is called.
		 */
		EventTriggerAlterTableStart(create_dummy_query());
		/* create compressed chunk and a new table */
		if (settings)
		{
			settings = ts_compression_settings_materialize(settings, chunk_relid, InvalidOid);
		}
		compress_chunk_relid = create_compress_chunk(cxt.srcht_chunk, InvalidOid, false, settings);
		new_compressed_chunk = true;
		ereport(DEBUG1,
				(errmsg("new columnstore chunk \"%s.%s\" created",
						get_namespace_name(get_rel_namespace(compress_chunk_relid)),
						get_rel_name(compress_chunk_relid))));

		EventTriggerAlterTableEnd();
	}
	else
	{
		/* use an existing compressed chunk to compress into */
		compress_chunk_relid = ts_relation_get_compressed_relid(mergable_chunk->fd.relid);
		result_chunk_id = mergable_chunk->fd.relid;
		ereport(DEBUG1,
				(errmsg("merge into existing columnstore chunk \"%s.%s\"",
						get_namespace_name(get_rel_namespace(compress_chunk_relid)),
						get_rel_name(compress_chunk_relid))));
	}

	/* Since the compressed relation is created in the same transaction as the tuples that will be
	 * written by the compressor, we can insert the tuple directly in frozen state. This is the same
	 * logic as performed in COPY INSERT FROZEN.
	 *
	 * Note: Tuples inserted with HEAP_INSERT_FROZEN become immediately visible to all transactions
	 * (they violate the MVCC pattern). So, this flag can only be used when creating the compressed
	 * chunk in the same transaction as the compressed tuples are inserted.
	 *
	 * If this isn't the case, then tuples can be seen multiple times by parallel readers - once in
	 * the uncompressed part of the hypertable (since they are not deleted in the transaction) and
	 * once in the compressed part of the hypertable since the MVCC semantic is violated due to the
	 * flag.
	 *
	 * In contrast, when the compressed chunk part is created in the same transaction as the tuples
	 * are written, the compressed chunk (i.e., the catalog entry) becomes visible to other
	 * transactions only after the transaction that performs the compression is committed and
	 * the uncompressed chunk is truncated. This only holds for truncate_only behaviour; the
	 * other behaviours may DELETE instead, which leaves the uncompressed rows visible to
	 * concurrent readers and would expose duplicates when combined with HEAP_INSERT_FROZEN.
	 */
	int insert_options =
		(new_compressed_chunk && ts_guc_compress_truncate_behaviour == COMPRESS_TRUNCATE_ONLY) ?
			HEAP_INSERT_FROZEN :
			0;

	before_size = ts_relation_size_impl(cxt.srcht_chunk->fd.relid);

	/* Run index expressions as the table owner */
	TSSecurityContext secctx;
	ts_security_context_enter(ts_rel_get_owner(chunk_relid), 0, &secctx);
	cstat = compress_chunk(cxt.srcht_chunk->fd.relid,
						   compress_chunk_relid,
						   insert_options,
						   caller_refcnt);
	after_size = ts_relation_size_impl(compress_chunk_relid);

	if (cxt.srcht->range_space)
	{
		ts_chunk_column_stats_calculate(cxt.srcht, cxt.srcht_chunk);
	}
	ts_security_context_exit(&secctx);

	if (new_compressed_chunk)
	{
		compression_chunk_size_catalog_insert(cxt.srcht_chunk->fd.id,
											  &before_size,
											  &after_size,
											  cstat.rowcnt_pre_compression,
											  cstat.rowcnt_post_compression,
											  cstat.rowcnt_frozen);

		/* Detect and emit warning if poor compression ratio is found */
		float compression_ratio = ((float) before_size.total_size / after_size.total_size);
		float POOR_COMPRESSION_THRESHOLD = 1.0;
		if (ts_guc_enable_compression_ratio_warnings &&
			compression_ratio < POOR_COMPRESSION_THRESHOLD)
		{
			ereport(WARNING,
					errcode(ERRCODE_WARNING),
					errmsg("poor compression ratio detected for chunk \"%s\"'",
						   get_rel_name(chunk_relid)),
					errdetail("Chunk \"%s\" has a poor compression ratio: %.2f. Size before "
							  "compression: " INT64_FORMAT
							  " bytes. Size after compression: " INT64_FORMAT " bytes",
							  get_rel_name(chunk_relid),
							  compression_ratio,
							  before_size.total_size,
							  after_size.total_size),
					errhint("Changing compression settings for \"%s\" can improve compression rate",
							get_rel_name(hypertable_relid)));
		}
	}
	else
	{
		compression_chunk_size_catalog_update_merged(mergable_chunk->fd.id,
													 &before_size,
													 &after_size,
													 cstat.rowcnt_pre_compression,
													 cstat.rowcnt_post_compression);

		const Dimension *time_dim = hyperspace_get_open_dimension(cxt.srcht->space, 0);
		Assert(time_dim != NULL);

		bool chunk_unordered =
			check_is_chunk_order_violated_by_merge(&cxt, time_dim, mergable_chunk);

		ts_chunk_merge_on_dimension(cxt.srcht, mergable_chunk, cxt.srcht_chunk, time_dim->fd.id);

		if (chunk_unordered)
		{
			ts_chunk_set_unordered(mergable_chunk);
			tsl_compress_chunk_wrapper(mergable_chunk, true, false);
		}
	}

	ts_cache_release(&hcache);
	return result_chunk_id;
}

static void
decompress_chunk_impl(Chunk *uncompressed_chunk, bool if_compressed)
{
	Cache *hcache;
	Hypertable *uncompressed_hypertable =
		ts_hypertable_cache_get_cache_and_entry(uncompressed_chunk->hypertable_relid,
												CACHE_FLAG_NONE,
												&hcache);

	ts_chunk_permissions_check(uncompressed_chunk, GetUserId());

	if (uncompressed_chunk->fd.hypertable_id != uncompressed_hypertable->fd.id)
	{
		elog(ERROR, "hypertable and chunk do not match");
	}

	if (!ts_chunk_is_compressed(uncompressed_chunk))
	{
		ts_cache_release(&hcache);
		ereport((if_compressed ? NOTICE : ERROR),
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("chunk \"%s\" is not converted to columnstore",
						get_rel_name(uncompressed_chunk->fd.relid))));
		return;
	}

	write_logical_replication_msg_decompression_start();

	ts_chunk_validate_chunk_status_for_operation(uncompressed_chunk, CHUNK_DECOMPRESS, true);
	Oid compressed_relid = ts_relation_get_compressed_relid(uncompressed_chunk->fd.relid);

	/*
	 * The chunk is marked as compressed but its compressed relation is
	 * missing. This can happen with a corrupted chunk status.
	 */
	if (!OidIsValid(compressed_relid))
	{
		ts_cache_release(&hcache);
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("chunk \"%s\" is missing its compressed relation",
						get_rel_name(uncompressed_chunk->fd.relid))));
	}

	const char *uncompressed_schema_name = ts_chunk_get_schema_name(uncompressed_chunk);
	const char *uncompressed_table_name = ts_chunk_get_table_name(uncompressed_chunk);

	ereport(DEBUG1,
			(errmsg("acquiring locks for converting to rowstore \"%s.%s\"",
					uncompressed_schema_name,
					uncompressed_table_name)));
	/* acquire locks on src and compress hypertable and src chunk */
	LockRelationOid(uncompressed_hypertable->main_table_relid, AccessShareLock);

	/*
	 * Acquire an ExclusiveLock on the uncompressed and the compressed
	 * chunk (the chunks can still be accessed by reads).
	 *
	 * The lock on the compressed chunk is needed because it gets deleted
	 * after decompression. The lock on the uncompressed chunk is needed
	 * to avoid deadlocks (e.g., caused by later lock upgrades or parallel
	 * started chunk compressions).
	 *
	 * Note: Also the function decompress_chunk() will request an
	 *       ExclusiveLock on the compressed and on the uncompressed
	 *       chunk. See the comments in function about the concurrency of
	 *       operations.
	 */
	LockRelationOid(uncompressed_chunk->fd.relid, ExclusiveLock);
	LockRelationOid(compressed_relid, ExclusiveLock);

	/* acquire locks on catalog tables to keep till end of txn */
	LockRelationOid(catalog_get_table_id(ts_catalog_get(), CHUNK), RowExclusiveLock);
	ereport(DEBUG1,
			(errmsg("locks acquired for converting to rowstore \"%s.%s\"",
					uncompressed_schema_name,
					uncompressed_table_name)));

	DEBUG_WAITPOINT("decompress_chunk_impl_start");

	/*
	 * Re-read the state of the chunk after all locks have been acquired and ensure
	 * it is still compressed. Another process running in parallel might have
	 * already performed the decompression while we were waiting for the locks to be
	 * acquired.
	 */
	Chunk *chunk_state_after_lock = ts_chunk_get_by_id(uncompressed_chunk->fd.id, true);

	/* Throw error if chunk has invalid status for operation */
	ts_chunk_validate_chunk_status_for_operation(chunk_state_after_lock, CHUNK_DECOMPRESS, true);

	/* Run index expressions as the table owner */
	TSSecurityContext secctx;
	ts_security_context_enter(ts_rel_get_owner(uncompressed_chunk->fd.relid), 0, &secctx);
	decompress_chunk(compressed_relid, uncompressed_chunk->fd.relid);
	ts_security_context_exit(&secctx);

	/* Delete the compressed chunk */
	ts_compression_chunk_size_delete(uncompressed_chunk->fd.id);
	ts_chunk_clear_compressed(uncompressed_chunk);
	ts_compression_settings_delete(uncompressed_chunk->fd.relid);

	/*
	 * Lock the compressed chunk that is going to be deleted. At this point,
	 * the reference to the compressed chunk is already removed from the
	 * catalog but we need to block readers from accessing this chunk
	 * until the catalog changes are visible to them.
	 *
	 * Note: Calling performMultipleDeletions in chunk_index_tuple_delete
	 * also requests an AccessExclusiveLock on the compressed_chunk. However,
	 * this call makes the lock on the chunk explicit.
	 */
	LockRelationOid(uncompressed_chunk->fd.relid, AccessExclusiveLock);
	LockRelationOid(compressed_relid, AccessExclusiveLock);
	ts_chunk_drop_by_relid(compressed_relid, DROP_RESTRICT, -1);
	ts_cache_release(&hcache);
	write_logical_replication_msg_decompression_end();
}

bool
is_chunk_orderby_nullhandling(CompressionSettings *settings)
{
	int num_orderby = ts_array_length(settings->fd.orderby);
	const char *attname;
	int attnum;
	for (int i = 1; i <= num_orderby; i++)
	{
		if (orderby_sparse_kind(settings, i) != ORDERBY_SPARSE_FIRSTLAST)
		{
			attname = ts_array_get_element_text(settings->fd.orderby, i);
			attnum = get_attnum(settings->fd.relid, attname);
			if (!AttributeNumberIsValid(attnum) || !ts_get_attnotnull(settings->fd.relid, attnum))
			{
				return false;
			}
		}
	}
	return true;
}

static bool
recompress_chunk_impl(Chunk *chunk, bool recompress)
{
	CompressionSettings *chunk_settings = ts_compression_settings_get(chunk->fd.relid);
	bool recompressed = false;

	if (!chunk_settings || !chunk_settings->fd.orderby)
	{
		elog(NOTICE,
			 "in-memory recompression is disabled due to no order by, "
			 "performing decompress/compress on chunk \"%s.%s\"",
			 ts_chunk_get_schema_name(chunk),
			 ts_chunk_get_table_name(chunk));
		return false;
	}
	else if (!get_compressed_chunk_index_for_recompression(chunk))
	{
		elog(NOTICE,
			 "in-memory recompression is disabled due to no compressed chunk index, "
			 "performing decompress/compress on chunk \"%s.%s\"",
			 ts_chunk_get_schema_name(chunk),
			 ts_chunk_get_table_name(chunk));
		return false;
	}

	/*
	 * Choose recompression strategy based on chunk state and settings:
	 * 1. Segmentwise recompression: For partial chunks
	 * 2. In-memory recompression: For other compressed chunks with matching settings
	 * 3. Fallback to decompress/compress: When neither strategy is applicable
	 */

	if (ts_chunk_is_partial(chunk))
	{
		if (!ts_guc_enable_segmentwise_recompression)
		{
			ereport(NOTICE,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("segmentwise in-memory recompression functionality disabled, "
							"set timescaledb.enable_segmentwise_recompression to on")));
			return false;
		}

		if (!ts_guc_enable_optimizations)
		{
			ereport(NOTICE,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("segmentwise in-memory recompression functionality disabled, "
							"set timescaledb.enable_optimizations to on")));
			return false;
		}

		/* #9444: do not recompress when order by columns are nullable, do segmentwise
		 * decompress/compress instead. It is due to compression min/max metadata not handling
		 * NULLs. This restriction is lifted with first/last metadata index.
		 */
		bool orderby_not_handling_nulls = !is_chunk_orderby_nullhandling(chunk_settings);
		if (orderby_not_handling_nulls)
		{
			elog(ts_guc_debug_compression_path_info ? INFO : DEBUG1,
				 "in-memory recompression is disabled due to nullable order by with no firstlast, "
				 "performing segmentwise decompress/compress on chunk \"%s.%s\"",
				 ts_chunk_get_schema_name(chunk),
				 ts_chunk_get_table_name(chunk));
		}
		recompress_chunk_segmentwise_impl(chunk, orderby_not_handling_nulls);
		recompressed = true;
	}
	else
	{
		if (!ts_guc_enable_in_memory_recompression)
		{
			ereport(DEBUG1,
					(errcode(ERRCODE_WARNING),
					 errmsg("in-memory recompression functionality disabled, "
							"set timescaledb.enable_in_memory_recompression to on")));
			return false;
		}

		if (!ts_guc_enable_optimizations)
		{
			ereport(DEBUG1,
					(errcode(ERRCODE_WARNING),
					 errmsg("in-memory recompression functionality disabled, "
							"set timescaledb.enable_optimizations to on")));
			return false;
		}

		recompressed = recompress_chunk_in_memory_impl(chunk, false);
	}

	return recompressed;
}
/*
 * Create a new compressed chunk using existing table with compressed data.
 *
 * chunk_relid - non-compressed chunk relid
 * chunk_table - table containing compressed data
 */
Datum
tsl_create_compressed_chunk(PG_FUNCTION_ARGS)
{
	Oid chunk_relid = PG_GETARG_OID(0);
	Oid chunk_table = PG_GETARG_OID(1);
	RelationSize uncompressed_size = { .heap_size = PG_GETARG_INT64(2),
									   .toast_size = PG_GETARG_INT64(3),
									   .index_size = PG_GETARG_INT64(4) };
	RelationSize compressed_size = { .heap_size = PG_GETARG_INT64(5),
									 .toast_size = PG_GETARG_INT64(6),
									 .index_size = PG_GETARG_INT64(7) };
	int64 numrows_pre_compression = PG_GETARG_INT64(8);
	int64 numrows_post_compression = PG_GETARG_INT64(9);
	Chunk *chunk;
	Cache *hcache;
	CompressChunkCxt cxt;
	bool chunk_was_compressed;

	Assert(!PG_ARGISNULL(0));
	Assert(!PG_ARGISNULL(1));

	ts_feature_flag_check(FEATURE_HYPERTABLE_COMPRESSION);
	TS_PREVENT_FUNC_IF_READ_ONLY();

	chunk = ts_chunk_get_by_relid(chunk_relid, true);
	ts_chunk_permissions_check(chunk, GetUserId());

	/* The table becomes internal chunk storage that is dropped with the chunk */
	if (!object_ownercheck(RelationRelationId, chunk_table, GetUserId()))
	{
		aclcheck_error(ACLCHECK_NOT_OWNER,
					   get_relkind_objtype(get_rel_relkind(chunk_table)),
					   get_rel_name(chunk_table));
	}

	Oid owner = compression_get_chunk_owner(chunk);
	if (ts_rel_get_owner(chunk_table) != owner)
	{
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("table \"%s\" is not owned by the owner of hypertable \"%s\"",
						get_rel_name(chunk_table),
						get_rel_name(chunk->hypertable_relid))));
	}

	TSSecurityContext secctx;
	ts_security_context_enter(owner, 0, &secctx);

	hcache = ts_hypertable_cache_pin();
	compresschunkcxt_init(&cxt, hcache, chunk->hypertable_relid, chunk_relid);

	/* Acquire locks on src and compress hypertable and src chunk */
	LockRelationOid(cxt.srcht->main_table_relid, AccessShareLock);
	LockRelationOid(cxt.srcht_chunk->fd.relid, ShareLock);

	/* Acquire locks on catalog tables to keep till end of txn */
	LockRelationOid(catalog_get_table_id(ts_catalog_get(), CHUNK), RowExclusiveLock);

	/*
	 * Set up a dummy parsetree since we're calling AlterTableInternal inside
	 * create_compress_chunk(). We can use anything here because we are not
	 * calling EventTriggerDDLCommandEnd but we use a parse tree type that
	 * CreateCommandTag can handle to avoid spurious printouts.
	 */
	EventTriggerAlterTableStart(create_dummy_query());
	chunk_was_compressed = ts_chunk_is_compressed(cxt.srcht_chunk);
	/* Create compressed chunk using existing table */
	create_compress_chunk(cxt.srcht_chunk, chunk_table, false, NULL);
	EventTriggerAlterTableEnd();

	/* Insert empty stats to compression_chunk_size */
	compression_chunk_size_catalog_insert(cxt.srcht_chunk->fd.id,
										  &uncompressed_size,
										  &compressed_size,
										  numrows_pre_compression,
										  numrows_post_compression,
										  0);

	if (!chunk_was_compressed && ts_table_has_tuples(cxt.srcht_chunk->fd.relid, AccessShareLock))
	{
		/* The chunk was not compressed before it had the compressed chunk
		 * attached to it, and it contains rows, so we set it to be partial.
		 */
		ts_chunk_set_partial(cxt.srcht_chunk);
	}
	ts_cache_release(&hcache);
	ts_security_context_exit(&secctx);

	PG_RETURN_OID(chunk_relid);
}

/*
 * Return the hypertable owner, erroring out if the chunk or its compressed
 * relation has a different owner.
 */
Oid
compression_get_chunk_owner(const Chunk *chunk)
{
	Oid owner = ts_rel_get_owner(chunk->hypertable_relid);

	if (!chunk_relations_owned_by(chunk, owner))
	{
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("chunk \"%s\" is not owned by the owner of hypertable \"%s\"",
						get_rel_name(chunk->fd.relid),
						get_rel_name(chunk->hypertable_relid)),
				 errhint("Use ALTER TABLE ... OWNER TO on the hypertable to align the owners.")));
	}

	return owner;
}

Datum
tsl_compress_chunk(PG_FUNCTION_ARGS)
{
	if (PG_ARGISNULL(0) || !OidIsValid(PG_GETARG_OID(0)))
	{
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("invalid chunk argument given")));
	}

	Oid uncompressed_relid = PG_GETARG_OID(0);
	bool if_not_compressed = PG_ARGISNULL(1) ? true : PG_GETARG_BOOL(1);
	bool recompress = PG_ARGISNULL(2) ? false : PG_GETARG_BOOL(2);

	ts_feature_flag_check(FEATURE_HYPERTABLE_COMPRESSION);

	TS_PREVENT_FUNC_IF_READ_ONLY();
	Chunk *chunk = ts_chunk_get_by_relid(uncompressed_relid, true);

	uncompressed_relid = tsl_compress_chunk_wrapper(chunk, if_not_compressed, recompress);

	PG_RETURN_OID(uncompressed_relid);
}

Oid
tsl_compress_chunk_wrapper(Chunk *chunk, bool if_not_compressed, bool recompress)
{
	Oid uncompressed_relid = chunk->fd.relid;

	ts_chunk_permissions_check(chunk, GetUserId());

	if (ts_chunk_is_frozen(chunk))
	{
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("chunk \"%s.%s\" is frozen, skipping compression",
						ts_chunk_get_schema_name(chunk),
						ts_chunk_get_table_name(chunk)),
				 errhint("Use _timescaledb_functions.unfreeze_chunk to unfreeze.")));
		return uncompressed_relid;
	}

	TSSecurityContext secctx;
	ts_security_context_enter(compression_get_chunk_owner(chunk), 0, &secctx);

	write_logical_replication_msg_compression_start();

	if (ts_chunk_needs_compression(chunk))
	{
		uncompressed_relid = compress_chunk_impl(chunk->hypertable_relid, chunk->fd.relid, NULL, 0);
	}
	else if (recompress || ts_chunk_needs_recompression(chunk))
	{
		/* Try in-memory recompression first and then fall back to decompress/recompress */
		bool recompressed = recompress_chunk_impl(chunk, recompress);
		if (!recompressed)
		{
			/* TODO: move away from manual decompression/compression */
			elog(DEBUG1,
				 "falling back to compress/decompress, performing full "
				 "recompression on chunk \"%s.%s\"",
				 ts_chunk_get_schema_name(chunk),
				 ts_chunk_get_table_name(chunk));
			decompress_chunk_impl(chunk, false);
			compress_chunk_impl(chunk->hypertable_relid, chunk->fd.relid, NULL, 0);
		}
	}
	else
	{
		ereport((if_not_compressed ? NOTICE : ERROR),
				(errcode(ERRCODE_DUPLICATE_OBJECT),
				 errmsg("chunk \"%s\" is already converted to columnstore",
						get_rel_name(chunk->fd.relid))));
	}

	write_logical_replication_msg_compression_end();
	ts_security_context_exit(&secctx);
	return uncompressed_relid;
}

Datum
tsl_decompress_chunk(PG_FUNCTION_ARGS)
{
	if (PG_ARGISNULL(0) || !OidIsValid(PG_GETARG_OID(0)))
	{
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("invalid chunk argument given")));
	}

	Oid uncompressed_relid = PG_GETARG_OID(0);
	bool if_compressed = PG_ARGISNULL(1) ? true : PG_GETARG_BOOL(1);
	int32 chunk_id;

	ts_feature_flag_check(FEATURE_HYPERTABLE_COMPRESSION);

	TS_PREVENT_FUNC_IF_READ_ONLY();

	Chunk *uncompressed_chunk = ts_chunk_get_by_relid(uncompressed_relid, true);
	chunk_id = uncompressed_chunk->fd.id;

	ts_hypertable_permissions_check(uncompressed_chunk->hypertable_relid, GetUserId());

	if (!ts_chunk_is_compressed(uncompressed_chunk))
	{
		ereport((if_compressed ? NOTICE : ERROR),
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("chunk \"%s\" is not converted to columnstore",
						get_rel_name(uncompressed_relid))));

		PG_RETURN_NULL();
	}
	else
	{
		TSSecurityContext secctx;
		ts_security_context_enter(compression_get_chunk_owner(uncompressed_chunk), 0, &secctx);
		decompress_chunk_impl(uncompressed_chunk, if_compressed);
		ts_security_context_exit(&secctx);
	}

	/*
	 * Post decompression regular DML can happen into this chunk. So, we update
	 * chunk_column_stats entries for this chunk to min/max entries now.
	 */
	ts_chunk_column_stats_reset_by_chunk_id(chunk_id);

	PG_RETURN_OID(uncompressed_relid);
}

static bool
can_use_in_memory_rebuild(Chunk *chunk)
{
	CompressionSettings *chunk_settings = ts_compression_settings_get(chunk->fd.relid);

	/* check if we can allow in-memory recompression to rebuild columnstore */
	if (!chunk_settings || !chunk_settings->fd.orderby)
	{
		elog(DEBUG1, "in-memory rebuild columnstore is disabled due to no order by");
		return false;
	}
	if (!get_compressed_chunk_index_for_recompression(chunk))
	{
		elog(DEBUG1, "in-memory rebuild columnstore is disabled due to no compressed chunk index.");
		return false;
	}
	if (!ts_guc_enable_in_memory_recompression)
	{
		elog(DEBUG1, "timescaledb.enable_in_memory_recompression is disabled");
		return false;
	}
	if (!ts_guc_enable_optimizations)
	{
		elog(DEBUG1, "timescaledb.enable_optimizations is disabled");
		return false;
	}

	return true;
}

Datum
tsl_rebuild_columnstore(PG_FUNCTION_ARGS)
{
	Oid chunk_relid = PG_ARGISNULL(0) ? InvalidOid : PG_GETARG_OID(0);

	ts_feature_flag_check(FEATURE_HYPERTABLE_COMPRESSION);

	TS_PREVENT_FUNC_IF_READ_ONLY();

	if (!OidIsValid(chunk_relid))
	{
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("invalid chunk OID")));
	}

	Chunk *chunk = ts_chunk_get_by_relid(chunk_relid, true);
	ts_chunk_permissions_check(chunk, GetUserId());

	if (!ts_chunk_is_compressed(chunk) || ts_chunk_is_frozen(chunk))
	{
		ereport(NOTICE,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("chunk \"%s.%s\" is uncompressed or frozen, skipping",
						ts_chunk_get_schema_name(chunk),
						ts_chunk_get_table_name(chunk))));
		PG_RETURN_VOID();
	}

	TSSecurityContext secctx;
	ts_security_context_enter(compression_get_chunk_owner(chunk), 0, &secctx);

	/* Try rebuild with in-memory recompression, fall back to decompress/compress if needed */
	if (!can_use_in_memory_rebuild(chunk) || !recompress_chunk_in_memory_impl(chunk, false))
	{
		elog(DEBUG1,
			 "falling back to decompress/compress, performing full "
			 "rebuild on chunk \"%s.%s\"",
			 ts_chunk_get_schema_name(chunk),
			 ts_chunk_get_table_name(chunk));
		decompress_chunk_impl(chunk, false);
		compress_chunk_impl(chunk->hypertable_relid, chunk->fd.relid, NULL, 0);
	}

	ts_security_context_exit(&secctx);
	PG_RETURN_VOID();
}

/*
 * Check if the compressed data of a chunk relies on stored column defaults,
 * i.e., has batches without data for a column with a stored default.
 */
bool
compressed_chunk_uses_missing_values(Relation rel)
{
	TupleDesc tupdesc = RelationGetDescr(rel);
	Oid compressed_relid = ts_relation_get_compressed_relid(RelationGetRelid(rel));
	AttrNumber *attnos = palloc(sizeof(AttrNumber) * tupdesc->natts);
	int nattnos = 0;
	bool uses_missing = false;

	for (int i = 0; i < tupdesc->natts; i++)
	{
		Form_pg_attribute attr = TupleDescAttr(tupdesc, i);

		if (attr->atthasmissing && !attr->attisdropped)
		{
			attnos[nattnos++] = get_attnum(compressed_relid, NameStr(attr->attname));
		}
	}

	if (nattnos > 0)
	{
		Relation compressed_rel = table_open(compressed_relid, AccessShareLock);
		Snapshot snapshot = RegisterSnapshot(GetLatestSnapshot());
		TableScanDesc scan = table_beginscan_compat(compressed_rel, snapshot, 0, NULL, 0);
		TupleTableSlot *slot = table_slot_create(compressed_rel, NULL);

		while (!uses_missing && table_scan_getnextslot(scan, ForwardScanDirection, slot))
		{
			for (int i = 0; i < nattnos && !uses_missing; i++)
			{
				uses_missing = slot_attisnull(slot, attnos[i]);
			}
		}

		ExecDropSingleTupleTableSlot(slot);
		table_endscan(scan);
		UnregisterSnapshot(snapshot);
		table_close(compressed_rel, AccessShareLock);
	}

	pfree(attnos);
	return uses_missing;
}

/*
 * Rebuild the compressed data of a chunk with its current compression settings.
 */
void
rebuild_compressed_chunk(Chunk *chunk)
{
	TSSecurityContext secctx;
	ts_security_context_enter(compression_get_chunk_owner(chunk), 0, &secctx);

	if (!can_use_in_memory_rebuild(chunk) || !recompress_chunk_in_memory_impl(chunk, true))
	{
		CompressionSettings *settings = ts_compression_settings_get(chunk->fd.relid);
		decompress_chunk_impl(chunk, false);
		/* Callers keep the chunk open */
		compress_chunk_impl(chunk->hypertable_relid, chunk->fd.relid, settings, 1);
	}

	ts_security_context_exit(&secctx);
}

static bool
can_use_move_to_columnstore(Chunk *chunk)
{
	if (!ts_guc_enable_optimizations)
	{
		elog(DEBUG1, "timescaledb.enable_optimizations is disabled");
		return false;
	}

	/*
	 * TODO: add support for these
	 */
	Relation chunk_rel = table_open(chunk->fd.relid, AccessShareLock);
	bool can_move = true;

	if (ts_indexing_relation_has_primary_or_unique_index(chunk_rel))
	{
		ereport(WARNING,
				(errmsg("disabling move to columnstore because the chunk has unique constraints")));
		can_move = false;
	}
	else if (ts_indexing_relation_has_exclusion_constraint(chunk_rel))
	{
		ereport(WARNING,
				(errmsg(
					"disabling move to columnstore because the chunk has exclusion constraints")));
		can_move = false;
	}
	else if (chunk_rel->trigdesc != NULL)
	{
		ereport(WARNING, (errmsg("disabling move to columnstore because the chunk has triggers")));
		can_move = false;
	}

	table_close(chunk_rel, AccessShareLock);

	return can_move;
}

Datum
tsl_move_to_columnstore(PG_FUNCTION_ARGS)
{
	Oid chunk_relid = PG_ARGISNULL(0) ? InvalidOid : PG_GETARG_OID(0);
	bool fallback = PG_ARGISNULL(1) ? false : PG_GETARG_BOOL(1);

	ts_feature_flag_check(FEATURE_HYPERTABLE_COMPRESSION);

	TS_PREVENT_FUNC_IF_READ_ONLY();

	if (!OidIsValid(chunk_relid))
	{
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("invalid chunk OID")));
	}

	Chunk *chunk = ts_chunk_get_by_relid(chunk_relid, true);
	ts_chunk_permissions_check(chunk, GetUserId());

	Hypertable *ht = ts_hypertable_get_by_id(chunk->fd.hypertable_id);
	if (!ht || !TS_HYPERTABLE_HAS_COMPRESSION_ENABLED(ht))
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("columnstore not enabled on \"%s\"", get_rel_name(chunk->hypertable_relid)),
				 errhint("Enable columnstore using ALTER TABLE with the "
						 "timescaledb.enable_columnstore option.")));
	}

	if (ts_chunk_is_frozen(chunk))
	{
		ereport(NOTICE,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("chunk \"%s.%s\" is frozen, skipping",
						ts_chunk_get_schema_name(chunk),
						ts_chunk_get_table_name(chunk))));
		PG_RETURN_VOID();
	}

	TSSecurityContext secctx;
	ts_security_context_enter(compression_get_chunk_owner(chunk), 0, &secctx);

	/* Try the DML path first, fall back to regular compression if not usable */
	if (!can_use_move_to_columnstore(chunk) || !move_to_columnstore_impl(chunk))
	{
		if (fallback)
		{
			ereport((DEBUG1),
					(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					 errmsg("chunk \"%s\" could not be moved to the columnstore, fallback to "
							"compress",
							get_rel_name(chunk->fd.relid))));
			tsl_compress_chunk_wrapper(chunk, true, false);
		}
		else
		{
			ereport((NOTICE),
					(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					 errmsg("chunk \"%s\" could not be moved to the columnstore, skipping",
							get_rel_name(chunk->fd.relid))));
		}
	}

	ts_security_context_exit(&secctx);
	PG_RETURN_VOID();
}

Datum
tsl_rebuild_sparse_index(PG_FUNCTION_ARGS)
{
	Oid chunk_relid = PG_ARGISNULL(0) ? InvalidOid : PG_GETARG_OID(0);
	bool force = PG_ARGISNULL(1) ? false : PG_GETARG_BOOL(1);

	ts_feature_flag_check(FEATURE_HYPERTABLE_COMPRESSION);

	TS_PREVENT_FUNC_IF_READ_ONLY();

	if (!OidIsValid(chunk_relid))
	{
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("invalid chunk OID")));
	}

	Chunk *chunk = ts_chunk_get_by_relid(chunk_relid, true);
	ts_chunk_permissions_check(chunk, GetUserId());

	if (!ts_chunk_is_compressed(chunk) || ts_chunk_is_frozen(chunk))
	{
		ereport(NOTICE,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("chunk \"%s.%s\" is uncompressed or frozen, skipping",
						ts_chunk_get_schema_name(chunk),
						ts_chunk_get_table_name(chunk))));
		PG_RETURN_VOID();
	}

	CompressionSettings *chunk_settings = ts_compression_settings_get(chunk->fd.relid);
	CompressionSettings *ht_settings = ts_compression_settings_get(chunk->hypertable_relid);

	if (ht_settings->fd.index == NULL)
	{
		ereport(NOTICE,
				(errmsg("no sparse index configured on hypertable \"%s\" for chunk \"%s.%s\", "
						"skipping",
						get_rel_name(chunk->hypertable_relid),
						ts_chunk_get_schema_name(chunk),
						ts_chunk_get_table_name(chunk))));
		PG_RETURN_VOID();
	}

	/* Orderby changes require recompression since batch data is physically sorted by orderby */
	if (!ts_array_equal(chunk_settings->fd.orderby, ht_settings->fd.orderby))
	{
		ereport(NOTICE,
				(errmsg("orderby settings for chunk \"%s.%s\" differ from hypertable \"%s\"",
						ts_chunk_get_schema_name(chunk),
						ts_chunk_get_table_name(chunk),
						get_rel_name(chunk->hypertable_relid)),
				 errhint("Use compress_chunk(chunk, recompress => true) to recompress.")));
		PG_RETURN_VOID();
	}

	if (!force && ts_sparse_index_equal(chunk_settings->fd.index, ht_settings->fd.index))
	{
		ereport(NOTICE,
				(errmsg("sparse index settings for chunk \"%s.%s\" already match hypertable, "
						"skipping (use force => true to override)",
						ts_chunk_get_schema_name(chunk),
						ts_chunk_get_table_name(chunk))));
		PG_RETURN_VOID();
	}

	TSSecurityContext secctx;
	ts_security_context_enter(compression_get_chunk_owner(chunk), 0, &secctx);
	rebuild_sparse_index_impl(chunk, force);
	ts_security_context_exit(&secctx);
	PG_RETURN_VOID();
}

/*
 * This is hacky but it doesn't matter. We just want to check for the existence of such an index
 * on the compressed chunk.
 */
extern Datum
tsl_get_compressed_chunk_index_for_recompression(PG_FUNCTION_ARGS)
{
	ts_feature_flag_check(FEATURE_HYPERTABLE_COMPRESSION);
	Oid uncompressed_relid = PG_ARGISNULL(0) ? InvalidOid : PG_GETARG_OID(0);

	Chunk *uncompressed_chunk = ts_chunk_get_by_relid(uncompressed_relid, true);

	Oid index_oid = get_compressed_chunk_index_for_recompression(uncompressed_chunk);

	if (OidIsValid(index_oid))
	{
		PG_RETURN_OID(index_oid);
	}
	else
	{
		PG_RETURN_NULL();
	}
}

static Oid
get_compressed_chunk_index_for_recompression(Chunk *uncompressed_chunk)
{
	Oid compressed_relid = ts_relation_get_compressed_relid(uncompressed_chunk->fd.relid);
	if (!OidIsValid(compressed_relid))
	{
		return InvalidOid;
	}

	TSSecurityContext secctx;
	ts_security_context_enter(compression_get_chunk_owner(uncompressed_chunk), 0, &secctx);

	Relation uncompressed_chunk_rel = table_open(uncompressed_chunk->fd.relid, AccessShareLock);
	Relation compressed_chunk_rel = table_open(compressed_relid, AccessShareLock);

	CompressionSettings *settings = ts_compression_settings_get(uncompressed_chunk->fd.relid);

	CatalogIndexState indstate = CatalogOpenIndexes(compressed_chunk_rel);
	Oid index_oid = get_compressed_chunk_index(indstate, settings);
	CatalogCloseIndexes(indstate);
	table_close(compressed_chunk_rel, NoLock);
	table_close(uncompressed_chunk_rel, NoLock);

	ts_security_context_exit(&secctx);

	return index_oid;
}

void
tsl_compression_chunk_create(Chunk *src_chunk)
{
	/* Create a new compressed chunk */
	create_compress_chunk(src_chunk,
						  InvalidOid,
						  ts_guc_enable_direct_compress_auto_segmentby, /* skip_segmentby_default */
						  NULL);
}

Datum
tsl_estimate_compressed_batch_size(PG_FUNCTION_ARGS)
{
	Oid relid = PG_GETARG_OID(0);

	ts_feature_flag_check(FEATURE_HYPERTABLE_COMPRESSION);

	/* Only compressed chunks have a trusted _ts_meta_count column */
	if (!ts_relation_is_compressed_chunk_relation(relid))
	{
		PG_RETURN_FLOAT8((float8) TARGET_COMPRESSED_BATCH_SIZE);
	}

	float8 approx_batch_size = (float8) ts_columnar_estimate_compressed_batch_size(relid);

	PG_RETURN_FLOAT8(approx_batch_size);
}
