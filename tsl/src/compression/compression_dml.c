/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#include <postgres.h>
#include <access/genam.h>
#include <access/sdir.h>
#include <access/tableam.h>
#include <access/valid.h>
#include <catalog/pg_am.h>
#include <executor/executor.h>
#include <nodes/makefuncs.h>
#include <nodes/nodeFuncs.h>
#include <optimizer/optimizer.h>
#include <parser/parse_coerce.h>
#include <parser/parse_relation.h>
#include <parser/parsetree.h>
#include <utils/datum.h>
#include <utils/lsyscache.h>
#include <utils/relcache.h>
#include <utils/snapmgr.h>
#include <utils/typcache.h>

#include <compat/compat.h>
#include "debug_point.h"
#include "foreach_ptr.h"
#include "ts_stats/ts_stats_record.h"
#include <chunk_insert_state.h>
#include <compression/arrow_c_data_interface.h>
#include <compression/compression.h>
#include <compression/compression_dml.h>
#include <compression/create.h>
#include <compression/sparse_index_bloom1.h>
#include <compression/wal_utils.h>
#include <continuous_aggs/insert.h>
#include <expression_utils.h>
#include <indexing.h>
#include <nodes/columnar_scan/compressed_batch.h>
#include <nodes/columnar_scan/vector_dict.h>
#include <nodes/columnar_scan/vector_predicates.h>
#include <nodes/modify_hypertable.h>
#include <ts_catalog/array_utils.h>

/*
 * Context for tracking continuous aggregate invalidation during direct batch delete.
 * When batches are deleted without decompression, we need to track the
 * time range covered by deleted batches to properly invalidate any
 * continuous aggregates.
 */
typedef struct InvalidationContext
{
	int32 hypertable_id;
	Oid chunk_relid;
	Oid time_type_oid;
	AttrNumber min_time_attno; /* compressed chunk column for time min */
	AttrNumber max_time_attno; /* compressed chunk column for time max */
} InvalidationContext;

typedef BatchQualSummary(BatchMatcher)(RowDecompressor *decompressor, ScanKeyData *scankeys,
									   int num_scankeys, tuple_filtering_constraints *constraints,
									   bool check_full_match, bool *skip_current_tuple);

static struct decompress_batches_stats
decompress_batches_scan(Relation in_rel, Relation out_rel, Relation index_rel,
						bool *skip_current_tuple, bool delete_only, List *is_nulls,
						InvalidationContext *invalidation_ctx, CachedDecompressionState *cdst,
						TupleTableSlot *insert_slot, CmdType cmd_type);

static BatchQualSummary batch_matches(RowDecompressor *decompressor, ScanKeyData *scankeys,
									  int num_scankeys, tuple_filtering_constraints *constraints,
									  bool check_full_match, bool *skip_current_tuple);
static BatchQualSummary batch_matches_vectorized(RowDecompressor *decompressor,
												 ScanKeyData *scankeys, int num_scankeys,
												 tuple_filtering_constraints *constraints,
												 bool check_full_match, bool *skip_current_tuple);
static void process_predicates(Chunk *ch, CompressionSettings *settings, List *predicates,
							   ScanKeyData **mem_scankeys, int *num_mem_scankeys,
							   List **heap_filters, List **index_filters, List **is_null,
							   List **bloom_filters, bool *all_predicates_enforced);
static Relation find_matching_index(Relation comp_chunk_rel, List **index_filters,
									List **heap_filters);
static tuple_filtering_constraints *get_batch_keys_for_unique_constraints(Relation relation);
static bool decompress_batches_for_update_delete(ModifyHypertableState *ht_state, Chunk *chunk,
												 List *predicates, EState *estate,
												 bool plan_requires_decompression);
static bool decompress_unique_update_conflict_batches(ModifyHypertableState *ht_state, Chunk *chunk,
													  EState *estate,
													  bool plan_requires_decompression);
static BatchFilter *make_batchfilter(char *column_name, StrategyNumber strategy, Oid collation,
									 RegProcedure opcode, Const *value, bool is_null_check,
									 bool is_null, bool is_array_op);
static void report_error(TM_Result result);

static bool key_column_is_null(tuple_filtering_constraints *constraints, Relation chunk_rel,
							   Oid ht_relid, TupleTableSlot *slot);
static bool is_null_or_contains_nulls(Const *const_value);
static bool direct_delete_prerequisites(ModifyHypertableState *ht_state);
static bool can_vectorize_scankeys(const ScanKeyWithAttnos *mem_scankeys,
								   CompressionSettings *settings, Relation chunk_rel);
static void update_scankeys(ScanKeyWithAttnos *scankeys, TupleTableSlot *slot, int null_flags);
static void init_upsert_bloom_state(ChunkInsertState *cis);
static Bitmapset *get_arbiter_index_attnums(ChunkInsertState *cis);
static inline void copy_stats_to_observ_counters(RowDecompressor *d,
												 const struct decompress_batches_stats *s);

static AttrNumber
TupleDescGetAttrNumber(TupleDesc desc, const char *name)
{
	for (int i = 0; i < desc->natts; i++)
	{
		if (strcmp(name, NameStr(TupleDescAttr(desc, i)->attname)) == 0)
		{
			return TupleDescAttr(desc, i)->attnum;
		}
	}

	return InvalidAttrNumber;
}

typedef struct MatchedBloom
{
	char *column_name;
	Bitmapset *attnums;
	AttrNumber compressed_attnum;
	int num_cols;
} MatchedBloom;

/*
 * Pre-computed bloom filter check for UPDATE/DELETE batch pruning.
 * The hash is computed once in process_predicates() and checked
 * per batch in decompress_batches_scan() via bloom1_contains_any_hash_values().
 */
typedef struct BloomFilterCheck
{
	AttrNumber bloom_attno; /* attnum of bloom metadata column in compressed chunk */
	uint64 hash;			/* pre-computed hash of the search value(s) */
	int num_columns;		/* number of columns in the bloom filter (for sort order) */
} BloomFilterCheck;

/*
 * Comparator for list_sort(): order BloomFilterCheck by column count
 * in descending order, assuming this reflects the selectivity order.
 */
static int
bloom_filter_check_cmp(const ListCell *a, const ListCell *b)
{
	BloomFilterCheck *ca = lfirst(a);
	BloomFilterCheck *cb = lfirst(b);
	/* Descending order: more columns first */
	return cb->num_columns - ca->num_columns;
}

/*
 * Collects equality predicates during process_predicates() for the
 * post-loop bloom matching pass. Type OIDs are resolved via
 * get_atttype() at hash computation time.
 */
typedef struct EqualityPredicate
{
	AttrNumber attno; /* column attno in uncompressed chunk */
	Datum constvalue; /* the constant value from WHERE col = <value> */
} EqualityPredicate;

/*
 * Get arbiter index column attnums from the arbiter index list.
 */
static Bitmapset *
get_arbiter_index_attnums(ChunkInsertState *cis)
{
	Assert(cis != NULL);
	Assert(cis->result_relation_info != NULL);
	List *arbiterIndexes = cis->result_relation_info->ri_onConflictArbiterIndexes;
	if (arbiterIndexes == NIL)
	{
		return NULL;
	}

	Oid arbiter_oid = linitial_oid(arbiterIndexes);
	Relation index_rel = index_open(arbiter_oid, AccessShareLock);

	Bitmapset *attnums = NULL;
	for (int i = 0; i < index_rel->rd_index->indnkeyatts; i++)
	{
		AttrNumber attno = index_rel->rd_index->indkey.values[i];
		if (!AttributeNumberIsValid(attno))
		{
			/* Expression index - can't use bloom optimization */
			index_close(index_rel, AccessShareLock);
			return NULL;
		}
		attnums = bms_add_member(attnums, attno);
	}

	index_close(index_rel, AccessShareLock);
	return attnums;
}

/*
 * Per-chunk initialization of UPSERT bloom state. Called once per chunk in
 * init_decompress_state_for_insert(), inside the has_primary_or_unique_index block. The result is
 * cached in CachedDecompressionState via ChunkInsertState in subspace_store.
 *
 * It assumes cdst->compression_settings is already looked up for the chunk.
 *
 * Discovers which bloom columns match arbiter index columns, that is, being a subset of the
 * conflict columns shared by every unique constraint. Builds the mapping from bloom columns to
 * INSERT tuple attnums, and resolves bloom column names to compressed chunk attnums. The chosen
 * bloom filter is stored in the CachedDecompressionState struct.
 */
static void
init_upsert_bloom_state(ChunkInsertState *cis)
{
	Bitmapset *conflict_attnums = get_arbiter_index_attnums(cis);
	CachedDecompressionState *cdst = cis->cached_decompression_state;
	Assert(cdst != NULL);
	if (cdst == NULL || conflict_attnums == NULL)
	{
		return;
	}

	/*
	 * Make sure bloom sparse index is part of the shared key columns.
	 * For any columns not part all of the arbiter indexes, we fall
	 * back to decompressing the column and checking the actual
	 * values.
	 */
	Assert(cdst->constraints != NULL);
	conflict_attnums = bms_intersect(conflict_attnums, cdst->constraints->key_columns);

	/* the bloom filter hashes bytes and cannot match a case or accent variant */
	int attno = -1;
	while ((attno = bms_next_member(conflict_attnums, attno)) > 0)
	{
		if (!collation_is_deterministic(cdst->constraints->key_collations[attno]))
		{
			conflict_attnums = bms_del_member(conflict_attnums, attno);
		}
	}
	if (bms_is_empty(conflict_attnums))
	{
		return;
	}

	CompressionSettings *settings = cdst->compression_settings;
	Assert(settings != NULL);
	if (settings == NULL || settings->fd.index == NULL)
	{
		return;
	}

	Oid compressed_relid = settings->fd.compress_relid;

	SparseIndexSettings *parsed = ts_convert_to_sparse_index_settings(settings->fd.index);
	Assert(parsed != NULL);
	if (parsed == NULL)
	{
		return;
	}

	/* Map the bloom column names to hypertable attnums, because the bloom columns
	 * will be built based on the insert tuple attnums which are the hypertable attnums. */
	TsBmsList per_column_attnos =
		ts_resolve_columns_to_attnos_from_parsed_settings(parsed, cis->hypertable_relid);

	Assert(list_length(per_column_attnos) == list_length(parsed->objects));
	Assert(list_length(per_column_attnos) > 0);
	MatchedBloom best_match = { .num_cols = 0 };

	/** Parallel iteration over objects and their resolved attnums. */
	ListCell *obj_cell;
	ListCell *attno_cell;
	forboth (obj_cell, parsed->objects, attno_cell, per_column_attnos)
	{
		SparseIndexSettingsObject *obj = lfirst(obj_cell);
		Bitmapset *bloom_attnos = lfirst(attno_cell);

		/* Check if bloom type */
		List *type_values = ts_get_values_by_key_from_parsed_object(obj, "type");
		if (type_values == NIL || strcmp((char *) linitial(type_values), "bloom") != 0)
		{
			continue;
		}

		/* Check if bloom columns are a subset of the conflict columns */
		if (!bms_is_subset(bloom_attnos, conflict_attnums))
		{
			continue;
		}

		int num_cols = bms_num_members(bloom_attnos);

		/* Only keep the best match (most columns) */
		if (num_cols <= best_match.num_cols)
		{
			continue;
		}

		/* Get column name for this bloom */
		List *column_names = ts_get_column_names_from_parsed_object(obj);
		char *col_name =
			compressed_column_metadata_name_list_v2(bloom1_column_prefix, column_names);

		/* Verify bloom column exists in the compressed chunk */
		AttrNumber compressed_attnum = get_attnum(compressed_relid, col_name);
		if (!AttributeNumberIsValid(compressed_attnum))
		{
			continue;
		}

		/* New best match */
		best_match.column_name = col_name;
		best_match.attnums = bms_copy(bloom_attnos);
		best_match.compressed_attnum = compressed_attnum;
		best_match.num_cols = num_cols;
	}

	/* Create builder for the best match, having the largest number of columns */
	if (best_match.num_cols > 0)
	{
		Oid type_oids[MAX_BLOOM_FILTER_COLUMNS];
		cdst->bloom_column_name = best_match.column_name;
		cdst->bloom_insert_attnums = best_match.attnums;
		cdst->upsert_bloom_attnum = best_match.compressed_attnum;

		int col_idx = 0;
		int attnum = -1;
		while ((attnum = bms_next_member(best_match.attnums, attnum)) >= 0)
		{
			type_oids[col_idx++] = get_atttype(cis->hypertable_relid, attnum);
		}

		if (ts_guc_enable_sparse_index_bloom)
		{
			cdst->bloom_hasher = bloom1_hasher_create(type_oids, best_match.num_cols);
		}
	}

	ts_bmslist_free(per_column_attnos);
	ts_free_sparse_index_settings(parsed);
}

void
init_decompress_state_for_insert(ChunkInsertState *cis, TupleTableSlot *slot)
{
	if (!cis->chunk_compressed || cis->cached_decompression_state != NULL)
	{
		/*
		 * If the chunk is not compressed or the decompression state has
		 * already been initialized, there is nothing to do here.
		 */
		return;
	}

	CachedDecompressionState *cdst = NULL;

	MemoryContext old_context = MemoryContextSwitchTo(cis->mctx);
	cdst = palloc0(sizeof(CachedDecompressionState));
	cis->cached_decompression_state = cdst;
	cdst->has_primary_or_unique_index = ts_indexing_relation_has_primary_or_unique_index(cis->rel);

	if (cdst->has_primary_or_unique_index)
	{
		tuple_filtering_constraints *constraints = get_batch_keys_for_unique_constraints(cis->rel);
		if (constraints->covered)
		{
			constraints->on_conflict = cis->onConflictAction;
		}

		cdst->constraints = constraints;

		CompressionSettings *compression_settings =
			ts_compression_settings_get(RelationGetRelid(cis->rel));
		if (!compression_settings || !OidIsValid(compression_settings->fd.compress_relid))
		{
			ereport(ERROR,
					(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					 errmsg("chunk \"%s\" has no columnstore settings",
							RelationGetRelationName(cis->rel))));
		}
		cdst->compression_settings = compression_settings;

		Relation in_rel = relation_open(compression_settings->fd.compress_relid, RowExclusiveLock);
		validate_compressed_chunk_columns(compression_settings, cis->rel, in_rel);

		Bitmapset *columns_with_null_check = NULL;
		Bitmapset *key_columns = constraints->key_columns;
		Bitmapset *index_columns = NULL;
		Relation index_rel = NULL;

		if (ts_guc_enable_optimizations && ts_guc_enable_dml_decompression_tuple_filtering)
		{
			cdst->mem_scankeys.scankeys =
				build_mem_scankeys_from_slot(cis->hypertable_relid,
											 compression_settings,
											 cis->rel,
											 constraints,
											 slot,
											 &cdst->mem_scankeys.num_scankeys,
											 &cdst->mem_scankeys.attnos);

			cdst->mem_scankeys.vectorized =
				can_vectorize_scankeys(&cdst->mem_scankeys, compression_settings, cis->rel);

			cdst->index_scankeys.scankeys =
				build_index_scankeys_using_slot(cis->hypertable_relid,
												in_rel,
												cis->rel,
												constraints->key_columns,
												constraints->key_collations,
												slot,
												&index_rel,
												&index_columns,
												&cdst->index_scankeys.num_scankeys,
												&cdst->index_scankeys.attnos);

			if (cis->onConflictAction != ONCONFLICT_NONE)
			{
				init_upsert_bloom_state(cis);
			}
		}

		if (index_rel)
		{
			/*
			 * Prepare the heap scan keys for all
			 * key columns not found in the index
			 */
			key_columns = bms_difference(constraints->key_columns, index_columns);
		}

		cdst->heap_scankeys.scankeys = build_heap_scankeys(cis->hypertable_relid,
														   in_rel,
														   cis->rel,
														   compression_settings,
														   key_columns,
														   constraints->key_collations,
														   &columns_with_null_check,
														   slot,
														   &cdst->heap_scankeys.num_scankeys,
														   &cdst->heap_scankeys.attnos);

		if (index_rel)
		{
			cdst->index_relid = RelationGetRelid(index_rel);
			columns_with_null_check = NULL;
			index_close(index_rel, AccessShareLock);
		}

		cdst->columns_with_null_check = columns_with_null_check;
		table_close(in_rel, NoLock);
	}

	MemoryContextSwitchTo(old_context);
}

static void
update_scankeys(ScanKeyWithAttnos *scankeys, TupleTableSlot *slot, int null_flags)
{
	if (scankeys->num_scankeys == 0)
	{
		return;
	}

	for (int i = 0; i < scankeys->num_scankeys; i++)
	{
		bool isnull = false;
		Datum value = slot_getattr(slot, scankeys->attnos[i], &isnull);
		if (isnull)
		{
			scankeys->scankeys[i].sk_flags = null_flags;
			scankeys->scankeys[i].sk_argument = UnassignedDatum;
		}
		else
		{
			scankeys->scankeys[i].sk_flags = 0;
			scankeys->scankeys[i].sk_argument = value;
		}
	}
}

void
decompress_batches_for_insert(ChunkInsertState *cis, TupleTableSlot *slot)
{
	/*
	 * This is supposed to be called with the actual tuple that is being
	 * inserted, so it cannot be empty.
	 */
	Assert(!TTS_EMPTY(slot));

	Relation out_rel = cis->rel;
	CachedDecompressionState *cdst = cis->cached_decompression_state;
	Assert(cdst != NULL);

	if (!cdst->has_primary_or_unique_index)
	{
		/*
		 * If there are no unique constraints there is nothing to do here.
		 */
		return;
	}

	if (!ts_guc_enable_dml_decompression)
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("inserting into compressed chunk with unique constraints disabled"),
				 errhint("Set timescaledb.enable_dml_decompression to TRUE.")));
	}

	if (key_column_is_null(cdst->constraints, cis->rel, cis->hypertable_relid, slot))
	{
		/* When any key column is NULL and NULLs are distinct there is no
		 * decompression to be done as the tuple will not conflict with any
		 * existing tuples.
		 */
		return;
	}

	Assert(cdst->compression_settings->fd.relid == RelationGetRelid(out_rel));
	Relation in_rel =
		relation_open(cdst->compression_settings->fd.compress_relid, RowExclusiveLock);

	/* the scan keys used for in memory tests of the decompressed tuples */
	bool skip_current_tuple = false;
	struct decompress_batches_stats stats = { 0 };

	Relation index_rel = NULL;
	if (OidIsValid(cdst->index_relid))
	{
		index_rel = index_open(cdst->index_relid, AccessShareLock);
	}

	update_scankeys(&cdst->index_scankeys, slot, SK_ISNULL | SK_SEARCHNULL);
	update_scankeys(&cdst->heap_scankeys, slot, SK_ISNULL | SK_SEARCHNULL);
	update_scankeys(&cdst->mem_scankeys, slot, SK_ISNULL);

	if (ts_guc_debug_compression_path_info)
	{
		elog(INFO,
			 "Using %s scan with scan keys: index %d, heap %d, memory %d. ",
			 OidIsValid(cdst->index_relid) ? "index" : "table",
			 cdst->index_scankeys.num_scankeys,
			 cdst->heap_scankeys.num_scankeys,
			 cdst->mem_scankeys.num_scankeys);
	}

	stats = decompress_batches_scan(in_rel,
									out_rel,
									index_rel,
									&skip_current_tuple,
									false,
									NIL,
									NULL /* no CAgg invalidation for inserts */,
									cdst,
									slot,
									CMD_INSERT);

	if (index_rel)
	{
		index_close(index_rel, AccessShareLock);
	}

	if (skip_current_tuple)
	{
		cis->skip_current_tuple = true;
	}

	cis->counters->batches_deleted += stats.batches_deleted;
	cis->counters->batches_filtered_decompressed += stats.batches_filtered_decompressed;
	cis->counters->batches_decompressed += stats.batches_decompressed;
	cis->counters->tuples_decompressed += stats.tuples_decompressed;
	cis->counters->batches_scanned += stats.batches_scanned;
	cis->counters->batches_checked_by_bloom += stats.batches_checked_by_bloom;
	cis->counters->batches_pruned_by_bloom += stats.batches_pruned_by_bloom;
	cis->counters->batches_without_bloom += stats.batches_without_bloom;
	cis->counters->batches_bloom_false_positives += stats.batches_bloom_false_positives;
	cis->counters->batches_filtered_compressed += stats.batches_filtered_compressed;

	CommandCounterIncrement();
	table_close(in_rel, NoLock);
}

/*
 * Find the SET expression that produces the new value for a result-relation
 * column in an UPDATE. The new values live in the ModifyTable subplan's
 * targetlist; its non-junk entries correspond one-to-one (and in order) to the
 * result relation's update column numbers. Returns NULL if the column is not
 * updated.
 */
static Expr *
find_update_set_expr(ModifyTable *mt, List *update_colnos, AttrNumber target_attno)
{
	List *subplan_tlist = outerPlan(mt)->targetlist;
	ListCell *col_cell = list_head(update_colnos);
	ListCell *tl_cell;

	foreach (tl_cell, subplan_tlist)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, tl_cell);

		if (tle->resjunk)
		{
			continue;
		}

		if (col_cell == NULL)
		{
			break;
		}

		if (lfirst_int(col_cell) == target_attno)
		{
			return tle->expr;
		}

		col_cell = lnext(update_colnos, col_cell);
	}

	return NULL;
}

/*
 * Build an equality predicate "chunk_col = <new value>" for a changed unique key
 * column, or NULL when its new value cannot be used to prune batches.
 *
 * The column must be a segmentby column or have minmax sparse index.
 */
static OpExpr *
build_changed_key_filter(CompressionSettings *settings, Oid chunk_relid, AttrNumber chunk_attno,
						 ModifyTable *mt, List *update_colnos, Oid index_collation,
						 PlannerInfo *root)
{
	char *colname = get_attname(chunk_relid, chunk_attno, false);
	bool is_segmentby = ts_array_is_member(settings->fd.segmentby, colname);

	if (!is_segmentby && (compressed_column_metadata_attno(settings,
														   chunk_relid,
														   chunk_attno,
														   settings->fd.compress_relid,
														   "min") == InvalidAttrNumber ||
						  compressed_column_metadata_attno(settings,
														   chunk_relid,
														   chunk_attno,
														   settings->fd.compress_relid,
														   "max") == InvalidAttrNumber))
	{
		return NULL;
	}

	Oid typid;
	int32 typmod;
	Oid chunk_att_collation;
	get_atttypetypmodcoll(chunk_relid, chunk_attno, &typid, &typmod, &chunk_att_collation);

	/* Bail out if key column has non-deterministic collation different from the index collation */
	if (!collation_is_deterministic(chunk_att_collation) && chunk_att_collation != index_collation)
	{
		return NULL;
	}

	/*
	 * Index collation is non-deterministic and min/max collation is not the same:
	 * it may not bound/differentiate the batches that a non-deterministic unique collation
	 * treats as equal.
	 */
	if (!is_segmentby && !collation_is_deterministic(index_collation))
	{
		if (chunk_att_collation != index_collation)
		{
			return NULL;
		}
	}

	/* The new value has to be derivable before the scan. */
	Expr *setexpr = find_update_set_expr(mt, update_colnos, chunk_attno);
	if (setexpr == NULL)
	{
		return NULL;
	}

	Node *folded = estimate_expression_value(root, copyObject((Node *) setexpr));
	if (!IsA(folded, Const))
	{
		return NULL;
	}

	Const *value = castNode(Const, folded);

	/* Currently we dont support filtering on NULL values. */
	if (value->constisnull)
	{
		return NULL;
	}

	Oid eq_opr = lookup_type_cache(value->consttype, TYPECACHE_EQ_OPR)->eq_opr;
	if (!OidIsValid(eq_opr))
	{
		return NULL;
	}

	/* Index collation should be used to correctly check for uniqueness */
	Var *var = makeVar(1, chunk_attno, value->consttype, value->consttypmod, index_collation, 0);
	OpExpr *op = (OpExpr *) make_opclause(eq_opr,
										  BOOLOID,
										  false,
										  (Expr *) var,
										  (Expr *) value,
										  InvalidOid,
										  index_collation);
	op->opfuncid = get_opcode(eq_opr);
	return op;
}

/*
 * Support UPDATEs that change columns covered by a unique constraint on a
 * compressed chunk.
 *
 * The regular UPDATE decompression only decompresses the batches matching the
 * statement's WHERE clause. A row that the UPDATE moves to a new unique key
 * could collide with a row that is still compressed and therefore invisible to
 * the unique indexes. To let those indexes detect the conflict we decompress,
 * up front, the batches that could hold a row with the new key value.
 *
 * This only works when the new key value can be derived before the scan (a
 * constant) and the changed unique columns can prune which batches to
 * decompress. Anything we cannot derive that way is rejected, because staying
 * correct would otherwise require decompressing the whole chunk.
 */
static bool
decompress_unique_update_conflict_batches(ModifyHypertableState *ht_state, Chunk *chunk,
										  EState *estate, bool plan_requires_decompression)
{
	ModifyTable *mt = ht_state->mt;

	if (mt->operation != CMD_UPDATE)
	{
		return false;
	}

	ModifyTableState *mtstate =
		linitial_node(ModifyTableState, castNode(CustomScanState, ht_state)->custom_ps);
	Oid chunk_relid = chunk->fd.relid;

	/* Indexes and column numbers can differ between chunks, so use this chunk's result relation. */
	ResultRelInfo *relinfo = ExecLookupResultRelByOid(mtstate, chunk_relid, true, false);
	Ensure(relinfo != NULL,
		   "chunk \"%s\" is not a result relation of the UPDATE",
		   get_rel_name(chunk_relid));
	List *update_colnos = list_nth(mt->updateColnosLists, relinfo - mtstate->resultRelInfo);
	Relation rel = relinfo->ri_RelationDesc;
	Bitmapset *updated_columns = ExecGetAllUpdatedCols(relinfo, estate);

	if (bms_is_empty(updated_columns))
	{
		return false;
	}

	CompressionSettings *settings = ts_compression_settings_get(chunk_relid);
	bool batches_decompressed = false;

	/*
	 * Root used for constant folding of the SET expressions. Forwarding the
	 * bound parameters lets us derive a value for "SET col = $1" style updates.
	 */
	PlannerGlobal glob = { .boundParams = estate->es_param_list_info };
	PlannerInfo root = { .glob = &glob };

	ListCell *lc;
	foreach (lc, RelationGetIndexList(rel))
	{
		Relation index_rel = index_open(lfirst_oid(lc), AccessShareLock);

		/* PRIMARY KEY indexes also have indisunique set */
		if (!index_rel->rd_index->indisunique || !index_rel->rd_index->indislive ||
			!index_rel->rd_index->indisvalid)
		{
			index_close(index_rel, AccessShareLock);
			continue;
		}

		/*
		 * Build equality predicates from the new values of the changed key
		 * columns. We only use a column when its new value is a constant and it
		 * can prune batches (a segmentby or orderby column); one such column is
		 * enough, since decompressing the batches matching it yields a superset
		 * of the conflicting rows for this constraint.
		 */
		bool key_updated = false;
		char *changed_col = NULL;
		List *predicates = NIL;
		for (int i = 0; i < index_rel->rd_index->indnkeyatts; i++)
		{
			AttrNumber attno = index_rel->rd_index->indkey.values[i];

			if (attno == 0 ||
				!bms_is_member(attno - FirstLowInvalidHeapAttributeNumber, updated_columns))
			{
				continue;
			}

			key_updated = true;
			if (changed_col == NULL)
			{
				changed_col = get_attname(chunk_relid, attno, false);
			}

			OpExpr *filter = build_changed_key_filter(settings,
													  chunk_relid,
													  attno,
													  mt,
													  update_colnos,
													  index_rel->rd_indcollation[i],
													  &root);
			if (filter != NULL)
			{
				predicates = lappend(predicates, filter);
			}
		}

		/*
		 * A key expression or partial-index predicate that depends on a changed
		 * column also changes which rows the constraint covers, but cannot be
		 * turned into a batch filter.
		 */
		Bitmapset *referenced = NULL;
		pull_varattnos((Node *) RelationGetIndexExpressions(index_rel), 1, &referenced);
		pull_varattnos((Node *) RelationGetIndexPredicate(index_rel), 1, &referenced);
		/* A whole-row reference depends on every column. */
		if (bms_is_member(0 - FirstLowInvalidHeapAttributeNumber, referenced))
		{
			referenced = bms_add_members(referenced, updated_columns);
		}
		bool expr_or_pred_updated = bms_overlap(referenced, updated_columns);

		index_close(index_rel, AccessShareLock);

		if (!key_updated && !expr_or_pred_updated)
		{
			/* this constraint's key does not change */
			continue;
		}

		if (expr_or_pred_updated || predicates == NIL)
		{
			if (changed_col == NULL)
			{
				AttrNumber off = bms_next_member(bms_intersect(referenced, updated_columns), -1) +
								 FirstLowInvalidHeapAttributeNumber;
				changed_col = get_attname(chunk_relid, off, false);
			}
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("cannot update column \"%s\" of a compressed chunk", changed_col),
					 errdetail("The conflicting rows cannot be determined without decompressing "
							   "the whole chunk."),
					 errhint("Decompress the chunk before running this update.")));
		}

		/* Decompress the batches that could hold a row with the new key value. */
		batches_decompressed |= decompress_batches_for_update_delete(ht_state,
																	 chunk,
																	 predicates,
																	 estate,
																	 plan_requires_decompression);
	}

	return batches_decompressed;
}

/*
 * This method will:
 *  1. Evaluate WHERE clauses and check if SEGMENT BY columns
 *     are specified or not.
 *  2. Build scan keys for SEGMENT BY columns.
 *  3. Move scanned rows to staging area.
 *  4. Update catalog table to change status of moved chunk.
 *
 *  Returns true if it decompresses any data.
 */
static bool
decompress_batches_for_update_delete(ModifyHypertableState *ht_state, Chunk *chunk,
									 List *predicates, EState *estate,
									 bool plan_requires_decompression)
{
	/*
	 * Constify the stable functions and query parameters in the predicates.
	 * This doesn't evaluate the join parameters (PARAM_EXEC) which are supplied
	 * differently and would have to be evaluated on every rescan.
	 */
	PlannerGlobal glob = { .boundParams = estate->es_param_list_info };
	PlannerInfo root = { .glob = &glob };
	predicates = (List *) estimate_expression_value(&root, (Node *) predicates);

	/* process each chunk with its corresponding predicates */

	List *heap_filters = NIL;
	List *index_filters = NIL;
	List *is_null = NIL;
	ListCell *lc = NULL;
	Relation chunk_rel;
	Relation comp_chunk_rel;
	Relation matching_index_rel = NULL;
	BatchFilter *filter;

	ScanKeyData *scankeys = NULL;
	Bitmapset *null_columns = NULL;
	int num_scankeys = 0;
	ScanKeyData *index_scankeys = NULL;
	int num_index_scankeys = 0;
	struct decompress_batches_stats stats = { 0 };
	int num_mem_scankeys = 0;
	ScanKeyData *mem_scankeys = NULL;
	List *bloom_filters = NIL;

	CompressionSettings *settings = ts_compression_settings_get(chunk->fd.relid);
	bool delete_only = ht_state->mt->operation == CMD_DELETE && !plan_requires_decompression &&
					   direct_delete_prerequisites(ht_state);
	InvalidationContext invalidation_ctx = { 0 };

	bool all_predicates_enforced = true;
	process_predicates(chunk,
					   settings,
					   predicates,
					   &mem_scankeys,
					   &num_mem_scankeys,
					   &heap_filters,
					   &index_filters,
					   &is_null,
					   &bloom_filters,
					   &all_predicates_enforced);

	/* direct delete is only supported if all predicates have a matching scan key */
	delete_only &= all_predicates_enforced;

	/*
	 * Set up CAgg invalidation context if we're doing direct batch delete
	 * on a hypertable with continuous aggregates.
	 */
	if (delete_only && ht_state->has_continuous_aggregate)
	{
		const Dimension *time_dim = hyperspace_get_open_dimension(ht_state->ht->space, 0);
		const char *time_col_name = NameStr(time_dim->fd.column_name);
		AttrNumber chunk_time_attno = get_attnum(chunk->fd.relid, time_col_name);

		invalidation_ctx.hypertable_id = ht_state->ht->fd.id;
		invalidation_ctx.chunk_relid = chunk->fd.relid;
		invalidation_ctx.time_type_oid = time_dim->fd.column_type;

		if (ts_array_is_member(settings->fd.segmentby, time_col_name))
		{
			/*
			 * Time column is segmentby: every row in the batch shares the same
			 * value, so use the segmentby column's compressed-tuple attno for
			 * both bounds. Segmentby columns don't have _ts_meta_min/max
			 * sparse-index columns to look up.
			 */
			AttrNumber compressed_attno = get_attnum(settings->fd.compress_relid, time_col_name);
			invalidation_ctx.min_time_attno = compressed_attno;
			invalidation_ctx.max_time_attno = compressed_attno;
		}
		else
		{
			invalidation_ctx.min_time_attno =
				compressed_column_metadata_attno(settings,
												 chunk->fd.relid,
												 chunk_time_attno,
												 settings->fd.compress_relid,
												 "min");
			invalidation_ctx.max_time_attno =
				compressed_column_metadata_attno(settings,
												 chunk->fd.relid,
												 chunk_time_attno,
												 settings->fd.compress_relid,
												 "max");
		}
		if (!AttributeNumberIsValid(invalidation_ctx.min_time_attno) ||
			!AttributeNumberIsValid(invalidation_ctx.max_time_attno))
		{
			ereport(ERROR,
					errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					errmsg("cannot perform direct batch delete on hypertable with continuous "
						   "aggregates when time column is not segmentby or orderby"));
		}
	}

	chunk_rel = table_open(chunk->fd.relid, RowExclusiveLock);
	comp_chunk_rel = table_open(settings->fd.compress_relid, RowExclusiveLock);
	validate_compressed_chunk_columns(settings, chunk_rel, comp_chunk_rel);

	if (index_filters)
	{
		matching_index_rel = find_matching_index(comp_chunk_rel, &index_filters, &heap_filters);
	}

	if (heap_filters)
	{
		scankeys = build_update_delete_scankeys(comp_chunk_rel,
												heap_filters,
												&num_scankeys,
												&null_columns,
												&delete_only);
	}

	if (matching_index_rel)
	{
		index_scankeys =
			build_index_scankeys(matching_index_rel, index_filters, &num_index_scankeys);
	}

	CachedDecompressionState temp_cdst = { 0 };
	temp_cdst.index_scankeys.scankeys = index_scankeys;
	temp_cdst.index_scankeys.num_scankeys = num_index_scankeys;
	temp_cdst.heap_scankeys.scankeys = scankeys;
	temp_cdst.heap_scankeys.num_scankeys = num_scankeys;
	temp_cdst.mem_scankeys.scankeys = mem_scankeys;
	temp_cdst.mem_scankeys.num_scankeys = num_mem_scankeys;
	/*
	 * like for INSERTs, evaluate bulk-decompressed key columns for in-memory
	 * scan keys with vector predicates when every key and predicate
	 * allows it.
	 */
	temp_cdst.mem_scankeys.vectorized =
		ts_guc_enable_optimizations &&
		can_vectorize_scankeys(&temp_cdst.mem_scankeys, settings, chunk_rel);
	temp_cdst.constraints = NULL;
	temp_cdst.columns_with_null_check = null_columns;
	temp_cdst.bloom_filters = bloom_filters;

	stats = decompress_batches_scan(comp_chunk_rel,
									chunk_rel,
									matching_index_rel,
									NULL,
									delete_only,
									is_null,
									ht_state->has_continuous_aggregate ? &invalidation_ctx : NULL,
									&temp_cdst,
									NULL,
									ht_state->mt->operation);

	/* close the selected index */
	if (matching_index_rel)
	{
		index_close(matching_index_rel, AccessShareLock);
	}

	/*
	 * tuples from compressed chunk has been decompressed and moved
	 * to staging area, thus mark this chunk as partially compressed
	 */
	if (stats.batches_decompressed > 0)
	{
		ts_chunk_set_partial(chunk);
	}

	table_close(chunk_rel, NoLock);
	table_close(comp_chunk_rel, NoLock);

	foreach (lc, heap_filters)
	{
		filter = lfirst(lc);
		pfree(filter);
	}
	foreach (lc, index_filters)
	{
		filter = lfirst(lc);
		pfree(filter);
	}

	list_free_deep(bloom_filters);

	ht_state->batches_deleted += stats.batches_deleted;
	ht_state->batches_filtered_decompressed += stats.batches_filtered_decompressed;
	ht_state->batches_decompressed += stats.batches_decompressed;
	ht_state->tuples_decompressed += stats.tuples_decompressed;
	ht_state->tuples_deleted += stats.tuples_deleted;
	ht_state->batches_scanned += stats.batches_scanned;
	ht_state->batches_checked_by_bloom += stats.batches_checked_by_bloom;
	ht_state->batches_pruned_by_bloom += stats.batches_pruned_by_bloom;
	ht_state->batches_without_bloom += stats.batches_without_bloom;
	ht_state->batches_bloom_false_positives += stats.batches_bloom_false_positives;
	ht_state->batches_filtered_compressed += stats.batches_filtered_compressed;

	return stats.batches_decompressed > 0;
}

typedef struct DecompressBatchScanData
{
	TableScanDesc scan;
	IndexScanDesc index_scan;
} DecompressBatchScanData;

typedef struct DecompressBatchScanData *DecompressBatchScanDesc;

static DecompressBatchScanDesc
decompress_batch_beginscan(Relation in_rel, Relation index_rel, Snapshot snapshot, int num_scankeys,
						   ScanKeyData *scankeys)
{
	DecompressBatchScanDesc scan;
	scan = (DecompressBatchScanDesc) palloc(sizeof(DecompressBatchScanData));

	if (index_rel)
	{
		scan->index_scan =
			index_beginscan_compat(in_rel, index_rel, snapshot, NULL, num_scankeys, 0);
		index_rescan(scan->index_scan, scankeys, num_scankeys, NULL, 0);
		scan->scan = NULL;
	}
	else
	{
		scan->scan = table_beginscan_compat(in_rel, snapshot, num_scankeys, scankeys, 0);
		scan->index_scan = NULL;
	}

	return scan;
}

static bool
decompress_batch_scan_getnext_slot(DecompressBatchScanDesc scan, ScanDirection direction,
								   struct TupleTableSlot *slot)
{
	if (scan == NULL)
	{
		return false;
	}
	else if (scan->index_scan)
	{
		return index_getnext_slot(scan->index_scan, direction, slot);
	}
	else if (scan->scan)
	{
		return table_scan_getnextslot(scan->scan, direction, slot);
	}
	else
	{
		return false;
	}
}

static void
decompress_batch_endscan(DecompressBatchScanDesc scan)
{
	if (scan == NULL)
	{
		return;
	}
	else if (scan->index_scan)
	{
		index_endscan(scan->index_scan);
	}
	else if (scan->scan)
	{
		table_endscan(scan->scan);
	}

	pfree(scan);
}

/*
 * This method will:
 *  1.Scan the index created with SEGMENT BY columns or the entire compressed chunk
 *  2.Fetch matching rows and decompress the row
 *  3.Delete this row from compressed chunk
 *  4.Insert decompressed rows to uncompressed chunk
 *
 *  Returns whether we decompressed anything.
 *
 */
static struct decompress_batches_stats
decompress_batches_scan(Relation in_rel, Relation out_rel, Relation index_rel,
						bool *skip_current_tuple, bool delete_only, List *is_nulls,
						InvalidationContext *invalidation_ctx, CachedDecompressionState *cdst,
						TupleTableSlot *insert_slot, CmdType cmd_type)
{
	HeapTuple compressed_tuple;
	BulkWriter writer;
	RowDecompressor decompressor;
	bool decompressor_initialized = false;
	bool valid = false;
	TM_Result result;
	DecompressBatchScanDesc scan = NULL;
	ScanKeyData *index_scankeys = cdst->index_scankeys.scankeys;
	int num_index_scankeys = cdst->index_scankeys.num_scankeys;
	ScanKeyData *heap_scankeys = cdst->heap_scankeys.scankeys;
	int num_heap_scankeys = cdst->heap_scankeys.num_scankeys;
	ScanKeyData *mem_scankeys = cdst->mem_scankeys.scankeys;
	int num_mem_scankeys = cdst->mem_scankeys.num_scankeys;
	tuple_filtering_constraints *constraints = cdst->constraints;
	Bitmapset *null_columns = cdst->columns_with_null_check;

	BatchMatcher *batch_matcher =
		cdst->mem_scankeys.vectorized ? batch_matches_vectorized : batch_matches;
	AttrNumber meta_count_attno = InvalidAttrNumber;

	struct decompress_batches_stats stats = { 0 };

	/*
	 * initialize stats related fields of the compressor, so it can be
	 * used even if the decompression is skipped by the bloom filter or
	 * other filters
	 */
	row_decompressor_init_stats(&decompressor,
								RelationGetRelid(in_rel),
								RelationGetRelid(out_rel),
								cmd_type);

	/* CMD_INSERT uses GetLatestSnapshot to see all rows including from the
	 * current transaction, needed for speculative insertion and index building.
	 * All other commands use GetTransactionSnapshot for standard MVCC. */
	Snapshot snapshot = (cmd_type == CMD_INSERT) ? RegisterSnapshot(GetLatestSnapshot()) :
												   RegisterSnapshot(GetTransactionSnapshot());

	/* TODO: Optimization by reusing the index scan while working on a single chunk */

	if (index_rel)
	{
		scan = decompress_batch_beginscan(in_rel,
										  index_rel,
										  snapshot,
										  num_index_scankeys,
										  index_scankeys);
	}
	else
	{
		scan = decompress_batch_beginscan(in_rel, NULL, snapshot, num_heap_scankeys, heap_scankeys);
	}
	TupleTableSlot *slot = table_slot_create(in_rel, NULL);

	while (decompress_batch_scan_getnext_slot(scan, ForwardScanDirection, slot))
	{
		stats.batches_scanned++;

		/* Deconstruct the tuple */
		Assert(slot->tts_ops->get_heap_tuple);
		compressed_tuple = slot->tts_ops->get_heap_tuple(slot);

		if (index_rel && num_heap_scankeys)
		{
			/* filter tuple based on compress_orderby columns */
			valid = false;
			valid = HeapKeyTest(compressed_tuple,
								RelationGetDescr(in_rel),
								num_heap_scankeys,
								heap_scankeys);
			if (!valid)
			{
				stats.batches_filtered_compressed++;
				continue;
			}
		}

		int attrno = bms_next_member(null_columns, -1);
		int pos = 0;
		bool is_null_condition = 0;
		bool seg_col_is_null = false;
		bool complete_batch_delete;
		valid = true;
		/*
		 * Since the heap scan API does not support SK_SEARCHNULL we have to check
		 * for NULL values manually when those are part of the constraints.
		 */
		for (; attrno >= 0; attrno = bms_next_member(null_columns, attrno))
		{
			is_null_condition = is_nulls && list_nth_int(is_nulls, pos);
			seg_col_is_null = slot_attisnull(slot, attrno);
			if ((seg_col_is_null && !is_null_condition) || (!seg_col_is_null && is_null_condition))
			{
				/*
				 * if segment by column in the scanned tuple has non null value
				 * and IS NULL is specified, OR segment by column has null value
				 * and IS NOT NULL is specified then skip this tuple
				 */
				valid = false;
				break;
			}
			pos++;
		}

		if (!valid)
		{
			stats.batches_filtered_compressed++;
			continue;
		}

		/* To track false positives */
		bool bloom_passed = false;

		/*
		 * Bloom filter pruning for UPDATE/DELETE. Pre-computed hashes
		 * are checked against bloom metadata via slot_getattr().
		 */
		if (cdst->bloom_filters != NIL)
		{
			bool bloom_pruned = false;
			foreach_ptr(BloomFilterCheck, check, cdst->bloom_filters)
			{
				bool isnull;
				Datum bloom_datum = slot_getattr(slot, check->bloom_attno, &isnull);
				stats.batches_checked_by_bloom++;
				if (!isnull && !bloom1_contains_any_hash_values(bloom_datum, &check->hash, 1))
				{
					bloom_pruned = true;
					break;
				}
				if (isnull)
				{
					stats.batches_without_bloom++;
				}
			}
			if (bloom_pruned)
			{
				stats.batches_pruned_by_bloom++;
				stats.batches_filtered_compressed++;
				continue;
			}
			bloom_passed = true;
		}

		if (!decompressor_initialized)
		{
			decompressor = build_decompressor(RelationGetDescr(in_rel),
											  RelationGetDescr(out_rel),
											  RelationGetRelid(in_rel),
											  RelationGetRelid(out_rel));

			/* set the cmd type in the metrics record */
			decompressor.cmd_type = cmd_type;

			decompressor_initialized = true;
			writer = bulk_writer_build(out_rel, 0);
			meta_count_attno = TupleDescGetAttrNumber(decompressor.in_desc,
													  COMPRESSION_COLUMN_METADATA_COUNT_NAME);
			Assert(meta_count_attno != InvalidAttrNumber);
		}

		row_decompressor_set_compressed_tuple(&decompressor, compressed_tuple);

		/* Bloom pre-filtering for UPSERT conflict detection */
		if (insert_slot != NULL && cdst->bloom_hasher != NULL)
		{
			Datum bloom_datum =
				decompressor.compressed_datums[AttrNumberGetAttrOffset(cdst->upsert_bloom_attnum)];
			bool bloom_isnull =
				decompressor
					.compressed_is_nulls[AttrNumberGetAttrOffset(cdst->upsert_bloom_attnum)];

			if (!bloom_isnull)
			{
				NullableDatum values[MAX_BLOOM_FILTER_COLUMNS];
				int col_idx = 0;
				int attnum = -1;
				while ((attnum = bms_next_member(cdst->bloom_insert_attnums, attnum)) >= 0)
				{
					values[col_idx].value =
						slot_getattr(insert_slot, attnum, &values[col_idx].isnull);
					col_idx++;
				}
				Assert(col_idx == cdst->bloom_hasher->num_columns);

				/*
				 * Single column bloom indexes can't check for NULL values
				 * so fall back to full decompression.
				 * Composite bloom indexes can handle NULL checks properly.
				 */
				if (cdst->bloom_hasher->num_columns == 1 && values[0].isnull)
				{
					stats.batches_without_bloom++;
				}
				else
				{
					uint64 hash = cdst->bloom_hasher->hash_values(cdst->bloom_hasher, values);

					stats.batches_checked_by_bloom++;
					if (!bloom1_contains_any_hash_values(bloom_datum, &hash, 1))
					{
						stats.batches_pruned_by_bloom++;
						continue;
					}
					bloom_passed = true;
				}
			}
			else
			{
				stats.batches_without_bloom++;
			}
		}

		/* If there are no in-memory quals, all rows pass */
		BatchQualSummary summary = AllRowsPass;
		if (num_mem_scankeys)
		{
			summary = batch_matcher(&decompressor,
									mem_scankeys,
									num_mem_scankeys,
									constraints,
									delete_only, /* need to check full batch for direct DELETEs */
									skip_current_tuple);

			/* If no rows pass, complete batch gets filtered */
			if (summary == NoRowsPass)
			{
				if (bloom_passed)
				{
					stats.batches_bloom_false_positives++;
				}
				stats.batches_filtered_decompressed++;
				continue;
			}
		}
		complete_batch_delete = (delete_only && summary == AllRowsPass);

		if (skip_current_tuple && *skip_current_tuple)
		{
			copy_stats_to_observ_counters(&decompressor, &stats);
			row_decompressor_close(&decompressor);
			bulk_writer_close(&writer);
			decompress_batch_endscan(scan);
			ExecDropSingleTupleTableSlot(slot);
			UnregisterSnapshot(snapshot);
			return stats;
		}

		if (!complete_batch_delete)
		{
			write_logical_replication_msg_decompression_start();
		}

		TM_FailureData tmfd;
		result = table_tuple_delete_compat(in_rel,
										   &compressed_tuple->t_self,
										   GetCurrentCommandId(true),
										   0, /* options (not changing partition) */
										   snapshot,
										   InvalidSnapshot,
										   true,
										   &tmfd);

		/* skip reporting error if isolation level is < Repeatable Read
		 * since somebody decompressed the data concurrently, we need to take
		 * that data into account as well when in Read Committed level
		 */
		if (result == TM_Deleted && !IsolationUsesXactSnapshot())
		{
			write_logical_replication_msg_decompression_end();
			stats.batches_decompressed++;
			continue;
		}
		/*
		 * Handle TM_Updated from concurrent compaction or recompress.
		 * Restart the scan with a fresh snapshot and CID so the DML finds the rows
		 * in the new recompressed batches.
		 */
		if (result == TM_Updated && !IsolationUsesXactSnapshot())
		{
			write_logical_replication_msg_decompression_end();

			/* Avoid TM_SelfModified */
			CommandCounterIncrement();

			decompress_batch_endscan(scan);
			UnregisterSnapshot(snapshot);
			snapshot = RegisterSnapshot(GetTransactionSnapshot());
			if (index_rel)
			{
				scan = decompress_batch_beginscan(in_rel,
												  index_rel,
												  snapshot,
												  num_index_scankeys,
												  index_scankeys);
			}
			else
			{
				scan = decompress_batch_beginscan(in_rel,
												  NULL,
												  snapshot,
												  num_heap_scankeys,
												  heap_scankeys);
			}
			continue;
		}
		if (result != TM_Ok)
		{
			write_logical_replication_msg_decompression_end();
			copy_stats_to_observ_counters(&decompressor, &stats);
			row_decompressor_close(&decompressor);
			bulk_writer_close(&writer);
			decompress_batch_endscan(scan);
			UnregisterSnapshot(snapshot);
			report_error(result);
			return stats;
		}
		/* If all rows pass, complete batch can be deleted */
		if (complete_batch_delete)
		{
			stats.batches_deleted++;
			stats.tuples_deleted += DatumGetInt32(
				decompressor.compressed_datums[AttrNumberGetAttrOffset(meta_count_attno)]);

			/* Track time range for continuous aggregate invalidation if needed */
			if (invalidation_ctx)
			{
				Datum min_time_datum = decompressor.compressed_datums[AttrNumberGetAttrOffset(
					invalidation_ctx->min_time_attno)];
				Datum max_time_datum = decompressor.compressed_datums[AttrNumberGetAttrOffset(
					invalidation_ctx->max_time_attno)];
				int64 batch_min =
					ts_time_value_to_internal(min_time_datum, invalidation_ctx->time_type_oid);
				int64 batch_max =
					ts_time_value_to_internal(max_time_datum, invalidation_ctx->time_type_oid);

				/*
				 * The batch is dropped without being decompressed, so the
				 * per-row tenant values never materialize and this range goes
				 * in without tenant coverage -- the refresh has to fall back to
				 * a full one for it.
				 *
				 * TODO: when the tenant tracking column is a segmentby column
				 * every row in the batch shares one tenant value, which is
				 * available here in decompressor.compressed_datums.  Record
				 * (tenant, batch_min, batch_max) in that case and keep the
				 * granular refresh.
				 */
				continuous_agg_invalidate_range(invalidation_ctx->hypertable_id,
												invalidation_ctx->chunk_relid,
												batch_min,
												batch_max,
												true /* tenants_unknown */);
			}
		}
		else
		{
			stats.tuples_decompressed +=
				row_decompressor_decompress_row_to_table(&decompressor, &writer);
			stats.batches_decompressed++;
			write_logical_replication_msg_decompression_end();

			DEBUG_WAITPOINT("decompress_batches_after_batch");
		}
	}
	ExecDropSingleTupleTableSlot(slot);
	decompress_batch_endscan(scan);
	copy_stats_to_observ_counters(&decompressor, &stats);

	if (decompressor_initialized)
	{
		row_decompressor_close(&decompressor);
		bulk_writer_close(&writer);
	}
	else
	{
		/*
		 * we accumulate stats in the decompressor even if
		 * skip decompression because of other filters like
		 * the bloom, null or index filter.
		 */
		row_decompressor_flush_stats(&decompressor);
	}

	UnregisterSnapshot(snapshot);

	if (ts_guc_debug_compression_path_info)
	{
		elog(INFO,
			 "Number of compressed rows fetched from %s: " INT64_FORMAT ". "
			 "Number of compressed rows filtered%s: " INT64_FORMAT ".",
			 index_rel ? "index" : "table scan",
			 stats.batches_scanned,
			 index_rel ? " by heap filters" : "",
			 stats.batches_filtered_compressed);
	}

	return stats;
}

/*
 * The `batch_matches` function does a non-vectorized clause check. It is a separate
 * decision whether to use bulk decompression or not. We can still do bulk decompression
 * even if we do not use vectorized clause checking (but the opposite is not true).
 */
static BatchQualSummary
batch_matches(RowDecompressor *decompressor, ScanKeyData *scankeys, int num_scankeys,
			  tuple_filtering_constraints *constraints, bool check_full_match,
			  bool *skip_current_tuple)
{
	AttrNumber *attnos = palloc0(sizeof(AttrNumber) * num_scankeys);
	for (int i = 0; i < num_scankeys; i++)
	{
		attnos[i] = scankeys[i].sk_attno;
	}

	MemoryContext old_ctx = MemoryContextSwitchTo(decompressor->per_compressed_row_ctx);
	row_decompressor_init_batch(decompressor, attnos, num_scankeys);
	decompressor->batches_decompressed++;
	const int n_rows = decompressor->current_batch_row_count;

	CompressedColumnValues **key_columns =
		palloc(sizeof(CompressedColumnValues *) * decompressor->in_desc->natts);
	int num_key_columns = 0;
	for (int i = 0; i < decompressor->in_desc->natts; i++)
	{
		if (decompressor->column_values[i].decompression_type != DT_Invalid)
		{
			key_columns[num_key_columns++] = &decompressor->column_values[i];
		}
	}

	ScanKey key;
	bool match;

	/* Default values are set like this because of binary operations
	 * used to calculate these flags.
	 */
	bool match_any = false;
	bool match_all = true;

	for (int row = 0; row < n_rows; row++)
	{
		for (int i = 0; i < num_key_columns; i++)
		{
			compressed_columns_to_postgres_data(key_columns[i], 1, row);
		}

		match = true;
		for (int i = 0; i < num_scankeys; i++)
		{
			key = &scankeys[i];

			if (key->sk_flags & SK_ISNULL)
			{
				if (!decompressor->decompressed_is_nulls[AttrNumberGetAttrOffset(key->sk_attno)])
				{
					match = false;
					break;
				}
				continue;
			}
			else if (decompressor->decompressed_is_nulls[AttrNumberGetAttrOffset(key->sk_attno)])
			{
				match = false;
				break;
			}

			if (!DatumGetBool(
					FunctionCall2Coll(&key->sk_func,
									  key->sk_collation,
									  decompressor->decompressed_datums[AttrNumberGetAttrOffset(
										  key->sk_attno)],
									  key->sk_argument)))
			{
				match = false;
				break;
			}
		}

		match_any |= match;
		match_all &= match;

		if (match)
		{
			match_any = true;
			if (constraints)
			{
				if (constraints->on_conflict == ONCONFLICT_NONE)
				{
					ereport(ERROR,
							(errcode(ERRCODE_UNIQUE_VIOLATION),
							 errmsg("duplicate key value violates unique constraint \"%s\"",
									get_rel_name(constraints->index_relid))

								 ));
				}
				if (constraints->on_conflict == ONCONFLICT_NOTHING && skip_current_tuple)
				{
					*skip_current_tuple = true;
				}
			}
			if (!check_full_match)
			{
				pfree(key_columns);
				MemoryContextSwitchTo(old_ctx);
				return SomeRowsPass;
			}
		}
	}
	pfree(key_columns);
	MemoryContextSwitchTo(old_ctx);

	if (match_all)
	{
		return AllRowsPass;
	}

	if (match_any)
	{
		return SomeRowsPass;
	}

	return NoRowsPass;
}

static void
apply_validity_bitmap(const ArrowArray *arrow, uint64 *restrict result)
{
	const uint64 *validity = (const uint64 *) arrow->buffers[0];
	if (validity)
	{
		const size_t n_vector_result_words = (arrow->length + 63) / 64;
		for (size_t i = 0; i < n_vector_result_words; i++)
		{
			result[i] &= validity[i];
		}
	}
	else
	{
		Assert(arrow->null_count == 0);
	}
}

static BatchQualSummary
batch_matches_vectorized(RowDecompressor *decompressor, ScanKeyData *scankeys, int num_scankeys,
						 tuple_filtering_constraints *constraints, bool check_full_match,
						 bool *skip_current_tuple)
{
	const int n_rows = decompressor->current_batch_row_count;
	const int bitmap_bytes = sizeof(uint64) * ((n_rows + 63) / 64);
	uint64 *restrict result =
		MemoryContextAlloc(decompressor->per_compressed_row_ctx, bitmap_bytes);
	uint64 dict_result[(GLOBAL_MAX_ROWS_PER_COMPRESSION + 63) / 64];
	memset(result, 0xFF, bitmap_bytes);
	bool single_value = false;
	bool batch_failed = false;

	decompressor->batches_decompressed++;

	for (int sk = 0; sk < num_scankeys; sk++)
	{
		ArrowArray *arrow =
			decompress_single_column(decompressor, scankeys[sk].sk_attno, &single_value);

		Ensure(arrow != NULL,
			   "decompress_single_column returned NULL for attno %d",
			   scankeys[sk].sk_attno);

		/* Handle null check */
		if (scankeys[sk].sk_flags & SK_ISNULL)
		{
			if (single_value)
			{
				uint64 single_value_result = 1;
				vector_nulltest(arrow, IS_NULL, &single_value_result);
				if (!(single_value_result & 1))
				{
					batch_failed = true;
					break;
				}
			}
			else
			{
				vector_nulltest(arrow, IS_NULL, result);
			}
			continue;
		}

		VectorPredicate *predicate = get_vector_const_predicate(scankeys[sk].sk_func.fn_oid);

		if (single_value)
		{
			/*
			 * For single-value columns (default values), use a separate bitmap
			 * to avoid corrupting the main result. The predicate and validity
			 * bitmap operate on a 1-element arrow, which would clear bits 1-63
			 * of result[0] if applied directly.
			 */
			uint64 single_value_result = 1;
			predicate(arrow, scankeys[sk].sk_argument, &single_value_result);
			apply_validity_bitmap(arrow, &single_value_result);
			if (!(single_value_result & 1))
			{
				batch_failed = true;
				break;
			}
			continue;
		}

		/* Handle non-dictionary compressed data */
		if (!arrow->dictionary)
		{
			predicate(arrow, scankeys[sk].sk_argument, result);
		}
		else
		{
			/* Handle dictionary compressed data by decompressing the dictionary
			 * first and then translating the results to actual results */
			const size_t dict_rows = arrow->dictionary->length;
			const size_t dict_result_words = (dict_rows + 63) / 64;
			memset(dict_result, 0xFF, dict_result_words * 8);
			predicate(arrow->dictionary, scankeys[sk].sk_argument, dict_result);
			translate_bitmap_from_dictionary(arrow, dict_result, result);
		}

		apply_validity_bitmap(arrow, result);
	}

	if (batch_failed)
	{
		return NoRowsPass;
	}

	BatchQualSummary summary = get_vector_qual_summary(result, n_rows);

	if (summary != NoRowsPass)
	{
		if (constraints)
		{
			if (constraints->on_conflict == ONCONFLICT_NONE)
			{
				ereport(ERROR,
						(errcode(ERRCODE_UNIQUE_VIOLATION),
						 errmsg("duplicate key value violates unique constraint \"%s\"",
								get_rel_name(constraints->index_relid))

							 ));
			}
			if (constraints->on_conflict == ONCONFLICT_NOTHING && skip_current_tuple)
			{
				*skip_current_tuple = true;
			}
		}
		return summary;
	}

	return summary;
}

/*
 * Traverse the plan tree to look for Scan nodes on uncompressed chunks.
 * Once Scan node is found check if chunk is compressed, if so then
 * decompress those segments which match the filter conditions if present.
 */

struct decompress_chunk_context
{
	List *relids;
	ModifyHypertableState *ht_state;
	/* indicates decompression actually occurred */
	bool batches_decompressed;
	bool has_joins;
	bool has_onetime_filter;
};

static void decompress_chunk_plan_walker(Plan *plan, EState *estate,
										 struct decompress_chunk_context *ctx);

/*
 * Find every chunk Scan in the DML's subplan that targets a compressed
 * target relation, and decompress the matching batches into the
 * uncompressed chunk. This is invoked from modify_hypertable_exec before
 * the subplan of ModifyTable is initialized, so it walks the saved Plan tree.
 */
bool
decompress_target_segments(ModifyHypertableState *ht_state)
{
	CustomScanState *css = castNode(CustomScanState, ht_state);
	struct decompress_chunk_context ctx = {
		.ht_state = ht_state,
		.relids = ht_state->mt->resultRelations,
	};
	Assert(ctx.relids);

	Assert(ht_state->deferred_modify_table_subplan != NULL);
	decompress_chunk_plan_walker(ht_state->deferred_modify_table_subplan, css->ss.ps.state, &ctx);
	return ctx.batches_decompressed;
}

static void
decompress_chunk_plan_walker(Plan *plan, EState *estate, struct decompress_chunk_context *ctx)
{
	if (plan == NULL)
	{
		return;
	}

	bool needs_decompression = false;
	List *predicates = NIL;
	ListCell *lc;

	switch (nodeTag(plan))
	{
		/* Note: IndexOnlyScans will never be selected for target
		 * tables because system columns are necessary in order to modify the
		 * data and those columns cannot be a part of the index
		 */
		case T_IndexScan:
			/* Get the index quals on the original table and also include
			 * any filters that are used for filtering heap tuples
			 */
			predicates = list_union(((IndexScan *) plan)->indexqualorig, plan->qual);
			needs_decompression = true;
			break;
		case T_BitmapHeapScan:
			predicates = list_union(((BitmapHeapScan *) plan)->bitmapqualorig, plan->qual);
			needs_decompression = true;
			break;
		case T_TidScan:
		{
			/* tidquals is an implicitly OR'ed list */
			List *tidquals = ((TidScan *) plan)->tidquals;

			if (list_length(tidquals) > 1)
			{
				tidquals = list_make1(make_orclause(list_copy(tidquals)));
			}
			predicates = list_union(tidquals, plan->qual);
			needs_decompression = true;
			break;
		}
		case T_TidRangeScan:
			predicates = list_union(((TidRangeScan *) plan)->tidrangequals, plan->qual);
			needs_decompression = true;
			break;
		case T_SeqScan:
		case T_SampleScan:
			predicates = list_copy(plan->qual);
			needs_decompression = true;
			break;
		case T_NestLoop:
		case T_MergeJoin:
		case T_HashJoin:
			ctx->has_joins = true;
			break;
		case T_Append:
			foreach (lc, ((Append *) plan)->appendplans)
			{
				decompress_chunk_plan_walker(lfirst(lc), estate, ctx);
			}
			break;
		case T_MergeAppend:
			foreach (lc, ((MergeAppend *) plan)->mergeplans)
			{
				decompress_chunk_plan_walker(lfirst(lc), estate, ctx);
			}
			break;
		case T_SubqueryScan:
			decompress_chunk_plan_walker(((SubqueryScan *) plan)->subplan, estate, ctx);
			break;
		case T_CustomScan:
			foreach (lc, ((CustomScan *) plan)->custom_plans)
			{
				decompress_chunk_plan_walker(lfirst(lc), estate, ctx);
			}
			break;
		case T_Result:
		{
			if (((Result *) plan)->resconstantqual)
			{
				ctx->has_onetime_filter = true;
			}
			break;
		}
		default:
			break;
	}

	if (needs_decompression)
	{
		/*
		 * We are only interested in chunk scans of chunks that are the
		 * target of the DML statement not chunk scan on joined hypertables
		 * even when it is a self join
		 */
		int scanrelid = ((Scan *) plan)->scanrelid;

		if (list_member_int(ctx->relids, scanrelid))
		{
			RangeTblEntry *rte = rt_fetch(scanrelid, estate->es_range_table);
			Chunk *current_chunk = ts_chunk_get_by_relid(rte->relid, false);

			if (current_chunk && ts_chunk_is_compressed(current_chunk))
			{
				if (!ts_guc_enable_dml_decompression)
				{
					ereport(ERROR,
							(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							 errmsg("UPDATE/DELETE is disabled on compressed chunks"),
							 errhint("Set timescaledb.enable_dml_decompression to TRUE.")));
				}

				if (ts_chunk_is_frozen(current_chunk))
				{
					ereport(ERROR,
							(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
							 errmsg("cannot update/delete rows from chunk \"%s\" as it is frozen",
									get_rel_name(rte->relid))));
				}

				ctx->batches_decompressed |=
					decompress_batches_for_update_delete(ctx->ht_state,
														 current_chunk,
														 predicates,
														 estate,
														 (ctx->has_joins ||
														  ctx->has_onetime_filter));

				/*
				 * For UPDATEs that change a unique key column, also decompress
				 * the batches that could hold a row with the new key value so
				 * the unique indexes can detect a conflict (or reject the
				 * statement when that cannot be derived).
				 */
				ctx->batches_decompressed |=
					decompress_unique_update_conflict_batches(ctx->ht_state,
															  current_chunk,
															  estate,
															  (ctx->has_joins ||
															   ctx->has_onetime_filter));
			}
		}

		if (predicates)
		{
			pfree(predicates);
		}
	}

	decompress_chunk_plan_walker(plan->lefttree, estate, ctx);
	decompress_chunk_plan_walker(plan->righttree, estate, ctx);
}

/*
 * For insert into compressed chunks with unique index determine the
 * columns which can be used for INSERT batch filtering.
 * The passed in relation is the uncompressed chunk.
 *
 * In case of multiple unique indexes we have to return the shared columns.
 * For expression indexes we ignore the columns with expressions, for partial
 * indexes we ignore predicate.
 *
 */
static tuple_filtering_constraints *
get_batch_keys_for_unique_constraints(Relation relation)
{
	tuple_filtering_constraints *constraints = palloc0(sizeof(tuple_filtering_constraints));
	constraints->on_conflict = ONCONFLICT_UPDATE;
	constraints->nullsnotdistinct = false;
	Bitmapset *mixed_collations = NULL;
	ListCell *lc;

	/* Fast path if definitely no indexes */
	if (!RelationGetForm(relation)->relhasindex)
	{
		return constraints;
	}

	List *indexoidlist = RelationGetIndexList(relation);

	/* Fall out if no indexes (but relhasindex was set) */
	if (indexoidlist == NIL)
	{
		return constraints;
	}

	constraints->key_collations =
		palloc0(sizeof(Oid) * (RelationGetNumberOfAttributes(relation) + 1));

	foreach (lc, indexoidlist)
	{
		Oid indexOid = lfirst_oid(lc);
		Relation indexDesc = index_open(indexOid, AccessShareLock);

		/*
		 * We are only interested in unique indexes. PRIMARY KEY indexes also have
		 * indisunique set to true so we do not need to check for them separately.
		 */
		if (!indexDesc->rd_index->indislive || !indexDesc->rd_index->indisvalid ||
			!indexDesc->rd_index->indisunique)
		{
			index_close(indexDesc, AccessShareLock);
			continue;
		}

		Bitmapset *idx_attrs = NULL;
		/*
		 * Collect attributes of current index.
		 * For covering indexes we need to ignore the included columns.
		 */
		for (int i = 0; i < indexDesc->rd_index->indnkeyatts; i++)
		{
			AttrNumber attno = indexDesc->rd_index->indkey.values[i];
			/* We are not interested in expression columns which will have attno = 0 */
			if (!attno)
			{
				continue;
			}

			Assert(AttrNumberIsForUserDefinedAttr(attno));
			idx_attrs = bms_add_member(idx_attrs, attno);

			/*
			 * Batches are matched with one collation per column, and it has
			 * to find every row that any of the unique indexes considers
			 * equal. A non-deterministic collation also matches everything a
			 * deterministic one does, so it wins over a deterministic one.
			 * Two different non-deterministic collations each match rows the
			 * other does not, so such a column cannot filter batches and is
			 * removed from the key columns below.
			 */
			Oid collation = indexDesc->rd_indcollation[i];
			Oid key_collation = constraints->key_collations[attno];
			if (!OidIsValid(key_collation))
			{
				/* first unique index with this column */
				constraints->key_collations[attno] = collation;
			}
			else if (!collation_is_deterministic(collation))
			{
				if (key_collation != collation && !collation_is_deterministic(key_collation))
				{
					mixed_collations = bms_add_member(mixed_collations, attno);
				}
				constraints->key_collations[attno] = collation;
			}
		}
		index_close(indexDesc, AccessShareLock);

		if (!constraints->key_columns)
		{
			/* First iteration */
			constraints->key_columns = bms_copy(idx_attrs);
			/*
			 * We only optimize unique constraint checks for non-partial and
			 * non-expression indexes. For partial and expression indexes we
			 * can still do batch filtering, just not make decisions about
			 * constraint violations.
			 */
			constraints->covered = indexDesc->rd_indexprs == NIL && indexDesc->rd_indpred == NIL;
			constraints->index_relid = indexDesc->rd_id;
		}
		else
		{
			/* more than one unique constraint */
			constraints->key_columns = bms_intersect(idx_attrs, constraints->key_columns);
			constraints->covered = false;
		}

		/* If any of the unique indexes have NULLS NOT DISTINCT set, we proceed
		 * with checking the constraints with decompression */
		constraints->nullsnotdistinct |= indexDesc->rd_index->indnullsnotdistinct;

		/* When multiple unique indexes are present, in theory there could be no shared
		 * columns even though that is very unlikely as they will probably at least share
		 * the partitioning columns. But since we are looking at chunk indexes here that
		 * is not guaranteed.
		 */
		if (!constraints->key_columns)
		{
			return constraints;
		}
	}

	constraints->key_columns = bms_del_members(constraints->key_columns, mixed_collations);
	return constraints;
}

static bool
is_int_type(Oid typid)
{
	return typid == INT2OID || typid == INT4OID || typid == INT8OID;
}

/* Convert an integer datum to another integer type, truncating out of range values */
static Datum
int_datum_as_type(Datum value, Oid from_type, Oid to_type)
{
	int64 v;

	switch (from_type)
	{
		case INT2OID:
			v = DatumGetInt16(value);
			break;
		case INT4OID:
			v = DatumGetInt32(value);
			break;
		default:
			Assert(from_type == INT8OID);
			v = DatumGetInt64(value);
			break;
	}

	switch (to_type)
	{
		case INT2OID:
			return Int16GetDatum((int16) v);
		case INT4OID:
			return Int32GetDatum((int32) v);
		default:
			Assert(to_type == INT8OID);
			return Int64GetDatum(v);
	}
}

/*
 * Check that a constant of const_type can be hashed with the bloom hash of
 * col_type. Mixed integer types work once converted to the column type.
 */
static bool
bloom_hash_accepts_type(Oid const_type, Oid col_type)
{
	return IsBinaryCoercible(const_type, col_type) ||
		   (is_int_type(const_type) && is_int_type(col_type));
}

/*
 * This method will evaluate the predicates, extract
 * left and right operands, check if any of the operands
 * can be used for batch filtering and if so, it will
 * create a BatchFilter object and add it to the corresponding
 * list.
 * Any segmentby filter is put into index_filters list other
 * filters are put into heap_filters list.
 */
static void
process_predicates(Chunk *ch, CompressionSettings *settings, List *predicates,
				   ScanKeyData **mem_scankeys, int *num_mem_scankeys, List **heap_filters,
				   List **index_filters, List **is_null, List **bloom_filters,
				   bool *all_predicates_enforced)
{
	ListCell *lc;
	/* initialize the 'all_predicates_enforced' to true and handle the cases
	 * when we can't enforce, and set it to 'false' below. this is telling the
	 * caller when the scan keys are not enough to fully enforce the predicates.
	 */
	*all_predicates_enforced = true;

	if (ts_guc_enable_dml_decompression_tuple_filtering)
	{
		*mem_scankeys = palloc0(sizeof(ScanKeyData) * list_length(predicates));
	}
	*num_mem_scankeys = 0;
	List *eq_preds = NIL;

	foreach (lc, predicates)
	{
		Node *node = copyObject(lfirst(lc));
		Var *var;
		Expr *expr;
		Oid collation, opno;
		RegProcedure opcode;
		char *column_name;

		switch (nodeTag(node))
		{
			case T_OpExpr:
			{
				OpExpr *opexpr = castNode(OpExpr, node);
				collation = opexpr->inputcollid;
				Const *arg_value;

				if (!ts_extract_expr_args(&opexpr->xpr, &var, &expr, &opno, &opcode))
				{
					*all_predicates_enforced = false;
					continue;
				}

				if (!IsA(expr, Const))
				{
					*all_predicates_enforced = false;
					continue;
				}

				arg_value = castNode(Const, expr);

				if (arg_value->constisnull)
				{
					*all_predicates_enforced = false;
					continue;
				}

				column_name = get_attname(ch->fd.relid, var->varattno, false);
				TypeCacheEntry *tce = lookup_type_cache(var->vartype, TYPECACHE_BTREE_OPFAMILY);
				int op_strategy = get_op_opfamily_strategy(opno, tce->btree_opf);

				if (ts_array_is_member(settings->fd.segmentby, column_name))
				{
					switch (op_strategy)
					{
						case BTEqualStrategyNumber:
						case BTLessStrategyNumber:
						case BTLessEqualStrategyNumber:
						case BTGreaterStrategyNumber:
						case BTGreaterEqualStrategyNumber:
						{
							/* save segment by column name and its corresponding value specified in
							 * WHERE */
							*index_filters = lappend(*index_filters,
													 make_batchfilter(column_name,
																	  op_strategy,
																	  collation,
																	  opcode,
																	  arg_value,
																	  false, /* is_null_check */
																	  false, /* is_null */
																	  false	 /* is_array_op */
																	  ));
							break;
						}
						default:
							*heap_filters = lappend(*heap_filters,
													make_batchfilter(column_name,
																	 op_strategy,
																	 collation,
																	 opcode,
																	 arg_value,
																	 false, /* is_null_check */
																	 false, /* is_null */
																	 false	/* is_array_op */
																	 ));
							break;
					}
					continue;
				}

				/*
				 * Segmentby columns are checked as part of batch scan so no need to redo the check.
				 */
				if (ts_guc_enable_optimizations && ts_guc_enable_dml_decompression_tuple_filtering)
				{
					ScanKeyEntryInitialize(&(*mem_scankeys)[(*num_mem_scankeys)++],
										   arg_value->constisnull ? SK_ISNULL : 0,
										   var->varattno,
										   op_strategy,
										   arg_value->consttype,
										   collation, /* need to use OpExpr input collation */
										   opcode,
										   arg_value->constisnull ? 0 : arg_value->constvalue);
				}
				else
				{
					*all_predicates_enforced = false;
				}

				/*
				 * Collect equality predicates for the post-loop
				 * bloom filter matching pass. The constant is hashed with the
				 * column type's hash, so only accept types it handles correctly.
				 */
				if (op_strategy == BTEqualStrategyNumber && !arg_value->constisnull &&
					ts_guc_enable_dml_bloom_filter &&
					bloom_hash_accepts_type(arg_value->consttype, var->vartype))
				{
					EqualityPredicate *ep = palloc(sizeof(EqualityPredicate));
					ep->attno = var->varattno;
					if (arg_value->consttype != var->vartype && is_int_type(arg_value->consttype) &&
						is_int_type(var->vartype))
					{
						/* Convert integer constant to the column's integer type */
						ep->constvalue = int_datum_as_type(arg_value->constvalue,
														   arg_value->consttype,
														   var->vartype);
					}
					else
					{
#ifdef USE_FLOAT8_BYVAL
						ep->constvalue = arg_value->constvalue;
#else
						if (arg_value->constbyval)
						{
							ep->constvalue = Int64GetDatum(arg_value->constvalue);
						}
						else
						{
							ep->constvalue = datumCopy(arg_value->constvalue,
													   arg_value->constbyval,
													   arg_value->constlen);
						}
#endif
					}

					eq_preds = lappend(eq_preds, ep);
				}

				int min_attno = compressed_column_metadata_attno(settings,
																 settings->fd.relid,
																 var->varattno,
																 settings->fd.compress_relid,
																 "min");
				if (min_attno == InvalidAttrNumber)
				{
					continue;
				}

				int max_attno = compressed_column_metadata_attno(settings,
																 ch->fd.relid,
																 var->varattno,
																 settings->fd.compress_relid,
																 "max");
				if (max_attno == InvalidAttrNumber)
				{
					continue;
				}

				/* Need both min and max metadata attributes to build heap filters */

				switch (op_strategy)
				{
					case BTEqualStrategyNumber:
					{
						/* orderby col = value implies min <= value and max >= value */
						*heap_filters =
							lappend(*heap_filters,
									make_batchfilter(get_attname(settings->fd.compress_relid,
																 min_attno,
																 false),
													 BTLessEqualStrategyNumber,
													 collation,
													 opcode,
													 arg_value,
													 false, /* is_null_check */
													 false, /* is_null */
													 false	/* is_array_op */
													 ));
						*heap_filters =
							lappend(*heap_filters,
									make_batchfilter(get_attname(settings->fd.compress_relid,
																 max_attno,
																 false),
													 BTGreaterEqualStrategyNumber,
													 collation,
													 opcode,
													 arg_value,
													 false, /* is_null_check */
													 false, /* is_null */
													 false	/* is_array_op */
													 ));
					}
					break;
					case BTLessStrategyNumber:
					case BTLessEqualStrategyNumber:
					{
						/* orderby col <[=] value implies min <[=] value */
						*heap_filters =
							lappend(*heap_filters,
									make_batchfilter(get_attname(settings->fd.compress_relid,
																 min_attno,
																 false),
													 op_strategy,
													 collation,
													 opcode,
													 arg_value,
													 false, /* is_null_check */
													 false, /* is_null */
													 false	/* is_array_op */
													 ));
					}
					break;
					case BTGreaterStrategyNumber:
					case BTGreaterEqualStrategyNumber:
					{
						/* orderby col >[=] value implies max >[=] value */
						*heap_filters =
							lappend(*heap_filters,
									make_batchfilter(get_attname(settings->fd.compress_relid,
																 max_attno,
																 false),
													 op_strategy,
													 collation,
													 opcode,
													 arg_value,
													 false, /* is_null_check */
													 false, /* is_null */
													 false	/* is_array_op */
													 ));
					}
					break;
					default:
						/* Do nothing for unknown operator strategies. */
						break;
				}
			}
			break;
			case T_ScalarArrayOpExpr:
			{
				ScalarArrayOpExpr *sa_expr = castNode(ScalarArrayOpExpr, node);
				if (!ts_extract_expr_args(&sa_expr->xpr, &var, &expr, &opno, &opcode))
				{
					*all_predicates_enforced = false;
					continue;
				}

				if (!IsA(expr, Const))
				{
					*all_predicates_enforced = false;
					continue;
				}

				Const *arg_value = castNode(Const, expr);
				if (is_null_or_contains_nulls(arg_value))
				{
					*all_predicates_enforced = false;
					continue;
				}

				/* the index search for array conditions are only fit for ANY (OR) conditions */
				if (!sa_expr->useOr)
				{
					*all_predicates_enforced = false;
					continue;
				}

				collation = sa_expr->inputcollid;

				column_name = get_attname(ch->fd.relid, var->varattno, false);
				TypeCacheEntry *tce = lookup_type_cache(var->vartype, TYPECACHE_BTREE_OPFAMILY);
				int op_strategy = get_op_opfamily_strategy(opno, tce->btree_opf);
				if (ts_array_is_member(settings->fd.segmentby, column_name))
				{
					switch (op_strategy)
					{
						case BTEqualStrategyNumber:
						case BTLessStrategyNumber:
						case BTLessEqualStrategyNumber:
						case BTGreaterStrategyNumber:
						case BTGreaterEqualStrategyNumber:
						{
							/* save segment by column name and its corresponding value specified in
							 * WHERE */
							*index_filters = lappend(*index_filters,
													 make_batchfilter(column_name,
																	  op_strategy,
																	  collation,
																	  opcode,
																	  arg_value,
																	  false, /* is_null_check */
																	  false, /* is_null */
																	  true	 /* is_array_op */
																	  ));
							break;
						}
						default:
							/* if we don't have a btree strategy, we can't scan the heap */
							*all_predicates_enforced = false;
							break;
					}
					continue;
				}

				/* there is no scan key produced */
				*all_predicates_enforced = false;
				break;
			}
			case T_NullTest:
			{
				NullTest *ntest = (NullTest *) node;
				if (IsA(ntest->arg, Var))
				{
					var = (Var *) ntest->arg;
					/* ignore system-defined attributes */
					if (var->varattno <= 0)
					{
						*all_predicates_enforced = false;
						continue;
					}
					column_name = get_attname(ch->fd.relid, var->varattno, false);
					if (ts_array_is_member(settings->fd.segmentby, column_name))
					{
						*index_filters =
							lappend(*index_filters,
									make_batchfilter(column_name,
													 InvalidStrategy,
													 InvalidOid,
													 InvalidOid,
													 NULL,
													 true, /* is_null_check */
													 ntest->nulltesttype == IS_NULL, /* is_null */
													 false /* is_array_op */
													 ));
						if (ntest->nulltesttype == IS_NULL)
						{
							*is_null = lappend_int(*is_null, 1);
						}
						else
						{
							*is_null = lappend_int(*is_null, 0);
						}
					}
					else
					{
						*all_predicates_enforced = false;
					}
					/* We cannot optimize filtering decompression using ORDERBY
					 * metadata and null check qualifiers. We could possibly do that by checking the
					 * compressed data in combination with the ORDERBY nulls first setting and
					 * verifying that the first or last tuple of a segment contains a NULL value.
					 * This is left for future optimization */
				}
				else
				{
					*all_predicates_enforced = false;
				}
			}
			break;
			default:
				/* if we can't recognize the expression, we can't create a scankey either */
				*all_predicates_enforced = false;
				break;
		}
	}

	/*
	 * Bloom filter matching pass: iterate all bloom configs from
	 * SparseIndexSettings, check which ones are fully covered by
	 * equality predicates, compute hashes, and collect matches.
	 * Results are sorted by selectivity (most columns first).
	 */
	if (eq_preds != NIL && settings->fd.index != NULL && ts_guc_enable_dml_bloom_filter &&
		ts_guc_enable_optimizations)
	{
		SparseIndexSettings *parsed = ts_convert_to_sparse_index_settings(settings->fd.index);
		TsBmsList per_column_attnos =
			ts_resolve_columns_to_attnos_from_parsed_settings(parsed, ch->fd.relid);

		/* Build a Bitmapset of equality predicate attnums for bms_is_subset() */
		Bitmapset *eq_pred_attnos = NULL;
		foreach_ptr(EqualityPredicate, ep, eq_preds) eq_pred_attnos =
			bms_add_member(eq_pred_attnos, ep->attno);

		ListCell *obj_cell;
		ListCell *attno_cell;
		forboth (obj_cell, parsed->objects, attno_cell, per_column_attnos)
		{
			SparseIndexSettingsObject *obj = lfirst(obj_cell);
			Bitmapset *bloom_attnos = lfirst(attno_cell);

			/* Check if bloom type */
			List *type_values = ts_get_values_by_key_from_parsed_object(obj, "type");
			if (type_values == NIL || strcmp((char *) linitial(type_values), "bloom") != 0)
			{
				continue;
			}

			int num_columns = bms_num_members(bloom_attnos);

			/* Skip composite blooms if the GUC is off */
			if (num_columns > 1 && !ts_guc_enable_composite_bloom_indexes)
			{
				continue;
			}

			/* Check if ALL bloom columns have equality predicates */
			if (!bms_is_subset(bloom_attnos, eq_pred_attnos))
			{
				continue;
			}

			/*
			 * All columns covered. Collect type OIDs and values in
			 * ascending attnum order (via bms_next_member) to match
			 * the order used during compression.
			 */
			Oid type_oids[MAX_BLOOM_FILTER_COLUMNS];
			NullableDatum values[MAX_BLOOM_FILTER_COLUMNS];
			int col_idx = 0;
			int attnum = -1;
			while ((attnum = bms_next_member(bloom_attnos, attnum)) >= 0)
			{
				type_oids[col_idx] = get_atttype(ch->fd.relid, attnum);

				/* Find the matching equality predicate for this attnum */
				foreach_ptr(EqualityPredicate, ep, eq_preds)
				{
					if (ep->attno == attnum)
					{
						values[col_idx].value = ep->constvalue;
						values[col_idx].isnull = false;
						break;
					}
				}
				col_idx++;
			}

			Bloom1Hasher *hasher = bloom1_hasher_create(type_oids, num_columns);
			uint64 hash = hasher->hash_values(hasher, values);

			/* Resolve bloom metadata column attno in compressed chunk */
			List *column_names = ts_get_column_names_from_parsed_object(obj);
			char *bloom_col_name =
				compressed_column_metadata_name_list_v2(bloom1_column_prefix, column_names);
			AttrNumber bloom_attno = get_attnum(settings->fd.compress_relid, bloom_col_name);

			if (AttributeNumberIsValid(bloom_attno))
			{
				BloomFilterCheck *check = palloc(sizeof(BloomFilterCheck));
				check->bloom_attno = bloom_attno;
				check->hash = hash;
				check->num_columns = num_columns;
				*bloom_filters = lappend(*bloom_filters, check);
			}

			pfree(hasher);
		}

		bms_free(eq_pred_attnos);
		ts_bmslist_free(per_column_attnos);
		ts_free_sparse_index_settings(parsed);
		list_free_deep(eq_preds);
	}

	/*
	 * Sort bloom filters by number of columns (descending) assuming they
	 * are more selective.
	 */
	if (list_length(*bloom_filters) > 1)
	{
		list_sort(*bloom_filters, bloom_filter_check_cmp);
	}
}

static BatchFilter *
make_batchfilter(char *column_name, StrategyNumber strategy, Oid collation, RegProcedure opcode,
				 Const *value, bool is_null_check, bool is_null, bool is_array_op)
{
	BatchFilter *segment_filter = palloc0(sizeof(*segment_filter));

	*segment_filter = (BatchFilter){
		.strategy = strategy,
		.collation = collation,
		.opcode = opcode,
		.value = value,
		.is_null_check = is_null_check,
		.is_null = is_null,
		.is_array_op = is_array_op,
	};
	namestrcpy(&segment_filter->column_name, column_name);

	return segment_filter;
}

/*
 * A compressed chunk can have multiple indexes. For a given list
 * of columns in index_filters, find the matching index which has
 * the most columns based on index_filters and adjust the filters
 * if necessary.
 * Return matching index if found else return NULL.
 *
 * Note: This method will find the best matching index based on
 * number of filters it matches. If an index matches all the filters,
 * it will be chosen. Otherwise, it will try to select the index
 * which has most matches. If there are multiple indexes have
 * the same number of matches, it will pick the first one it finds.
 * For example
 * for a given condition like "WHERE X = 10 AND Y = 8"
 * if there are multiple indexes like
 * 1. index (a,b,c,x)
 * 2. index (a,x,y)
 * 3. index (x)
 * In this case 2nd index is returned. If that one didn't exist,
 * it would return the 1st index.
 */
static Relation
find_matching_index(Relation comp_chunk_rel, List **index_filters, List **heap_filters)
{
	List *index_oids;
	ListCell *lc;
	int total_filters = list_length(*index_filters);
	int max_match_count = 0;
	Relation result_rel = NULL;

	/* get list of indexes defined on compressed chunk */
	index_oids = RelationGetIndexList(comp_chunk_rel);
	foreach (lc, index_oids)
	{
		int match_count = 0;
		Relation index_rel = index_open(lfirst_oid(lc), AccessShareLock);
		IndexInfo *index_info = BuildIndexInfo(index_rel);

		/* Can't use partial or expression indexes */
		if (index_info->ii_Predicate != NIL || index_info->ii_Expressions != NIL)
		{
			index_close(index_rel, AccessShareLock);
			continue;
		}

		/* Can only use Btree indexes */
		if (index_info->ii_Am != BTREE_AM_OID)
		{
			index_close(index_rel, AccessShareLock);
			continue;
		}

		ListCell *li;
		foreach (li, *index_filters)
		{
			for (int i = 0; i < index_rel->rd_index->indnatts; i++)
			{
				AttrNumber attnum = index_rel->rd_index->indkey.values[i];
				char *attname = get_attname(RelationGetRelid(comp_chunk_rel), attnum, false);
				BatchFilter *sf = lfirst(li);
				/* ensure column exists in index relation */
				if (!strcmp(attname, NameStr(sf->column_name)))
				{
					match_count++;
					break;
				}
			}
		}
		if (match_count == total_filters)
		{
			/* found index which has all columns specified in WHERE */
			if (result_rel)
			{
				index_close(result_rel, AccessShareLock);
			}
			if (ts_guc_debug_compression_path_info)
			{
				elog(INFO, "Index \"%s\" is used for scan. ", RelationGetRelationName(index_rel));
			}
			return index_rel;
		}

		if (match_count > max_match_count)
		{
			max_match_count = match_count;
			result_rel = index_rel;
			continue;
		}
		index_close(index_rel, AccessShareLock);
	}

	/* No matching index whatsoever */
	if (!result_rel)
	{
		*heap_filters = list_concat(*heap_filters, *index_filters);
		*index_filters = list_truncate(*index_filters, 0);
		return NULL;
	}

	/* We found an index which matches partially.
	 * It can be used but we need to transfer the unmatched
	 * filters from index_filters to heap filters.
	 */
	for (int i = 0; i < list_length(*index_filters); i++)
	{
		BatchFilter *sf = list_nth(*index_filters, i);
		bool match = false;
		for (int j = 0; j < result_rel->rd_index->indnatts; j++)
		{
			AttrNumber attnum = result_rel->rd_index->indkey.values[j];
			char *attname = get_attname(RelationGetRelid(comp_chunk_rel), attnum, false);
			/* ensure column exists in index relation */
			if (!strcmp(attname, NameStr(sf->column_name)))
			{
				match = true;
				break;
			}
		}

		if (!match)
		{
			*heap_filters = lappend(*heap_filters, sf);
			*index_filters = list_delete_nth_cell(*index_filters, i);
		}
	}
	if (ts_guc_debug_compression_path_info)
	{
		elog(INFO, "Index \"%s\" is used for scan. ", RelationGetRelationName(result_rel));
	}
	return result_rel;
}

static void
report_error(TM_Result result)
{
	switch (result)
	{
		case TM_Deleted:
		{
			if (IsolationUsesXactSnapshot())
			{
				/* For Repeatable Read isolation level report error */
				ereport(ERROR,
						(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
						 errmsg("could not serialize access due to concurrent update")));
			}
		}
		break;
		/*
		 * If another transaction is updating the compressed data,
		 * we have to abort the transaction to keep consistency.
		 */
		case TM_Updated:
		{
			if (IsolationUsesXactSnapshot())
			{
				ereport(ERROR,
						(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
						 errmsg("could not serialize access due to concurrent update")));
			}
			/*
			 * TODO: Gracefully handle these scenarios.
			 * Can happen with compaction or recompress segmentwise.
			 */
			ereport(ERROR,
					(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
					 errmsg("could not update/delete compressed data due to "
							"concurrent modification")));
		}
		break;
		case TM_Invisible:
		{
			elog(ERROR, "attempted to lock invisible tuple");
		}
		break;
		case TM_Ok:
			break;
		default:
		{
			elog(ERROR, "unexpected tuple operation result: %d", result);
		}
		break;
	}
}

/*
 * If key_columns are including all unique constraint columns and NULLS
 * are not DISTINCT any NULL value in the key columns allows us to skip
 * finding matching batches as it will not create a constraint violation.
 */
static bool
key_column_is_null(tuple_filtering_constraints *constraints, Relation chunk_rel, Oid ht_relid,
				   TupleTableSlot *slot)
{
	if (!constraints->covered || constraints->nullsnotdistinct)
	{
		return false;
	}

	AttrNumber chunk_attno = -1;
	while ((chunk_attno = bms_next_member(constraints->key_columns, chunk_attno)) > 0)
	{
		/*
		 * slot has the physical layout of the hypertable, so we need to
		 * get the attribute number of the hypertable for the column.
		 */
		const NameData *attname = attnumAttName(chunk_rel, chunk_attno);

		AttrNumber ht_attno = get_attnum(ht_relid, NameStr(*attname));
		if (slot_attisnull(slot, ht_attno))
		{
			return true;
		}
	}

	return false;
}

static bool
is_null_or_contains_nulls(Const *const_value)
{
	Assert(const_value != NULL);
	Assert(IsA(const_value, Const));

	if (const_value->constisnull)
	{
		return true;
	}

	if (type_is_array(const_value->consttype))
	{
		ArrayType *arr = DatumGetArrayTypeP(const_value->constvalue);
		if (ARR_NDIM(arr) == 0)
		{
			return false;
		}

		if (ARR_HASNULL(arr))
		{
			return true;
		}
	}

	return false;
}

static bool
direct_delete_prerequisites(ModifyHypertableState *ht_state)
{
	if (!ts_guc_enable_compressed_direct_batch_delete || !ts_guc_enable_optimizations)
	{
		return false;
	}

	/*
	 * If there is a RETURNING clause we skip the optimization to delete compressed batches directly
	 */
	if (ht_state->mt->returningLists)
	{
		return false;
	}

	/*
	 * If there are any DELETE row triggers on the hypertable we skip the optimization
	 * to delete compressed batches directly.
	 */
	Relation rel = table_open(ht_state->ht->main_table_relid, AccessShareLock);
	TriggerDesc *trigdesc = rel->trigdesc;
	bool has_row_trigger =
		trigdesc != NULL && (trigdesc->trig_delete_before_row || trigdesc->trig_delete_after_row ||
							 trigdesc->trig_delete_instead_row);
	table_close(rel, AccessShareLock);
	if (has_row_trigger)
	{
		return false;
	}

	return true;
}

/*
 * decide once per statement whether the in-memory scan keys can be
 * evaluated with vector predicates on the bulk-decompressed key columns
 */
static bool
can_vectorize_scankeys(const ScanKeyWithAttnos *mem_scankeys, CompressionSettings *settings,
					   Relation chunk_rel)
{
	if (mem_scankeys == NULL || mem_scankeys->num_scankeys == 0)
	{
		return false;
	}

	if (!ts_guc_enable_bulk_decompression)
	{
		return false;
	}

	for (int sk = 0; sk < mem_scankeys->num_scankeys; sk++)
	{
		/*
		 * Here we cannot check for NULL flags even if that is handled
		 * separately, because for INSERT this is called from
		 * init_decompress_state_for_insert(), which sets the flag based on
		 * the first record to be inserted and the value may change for the
		 * subsequent records. The fn_oid doesn't get updated so it is valid
		 * to check it here.
		 */
		const ScanKeyData *scankey = &mem_scankeys->scankeys[sk];
		if (get_vector_const_predicate(scankey->sk_func.fn_oid) == NULL)
		{
			return false;
		}

		/* vector predicates compare bytes */
		if (!collation_is_deterministic(scankey->sk_collation))
		{
			return false;
		}

		/* sk_attno is the attribute number in the uncompressed chunk */
		char *attname = get_attname(chunk_rel->rd_id, scankey->sk_attno, false);

		/* Segmentby columns are stored uncompressed and never need decompression. */
		if (ts_array_is_member(settings->fd.segmentby, attname))
		{
			continue;
		}

		Oid typoid = get_atttype(chunk_rel->rd_id, scankey->sk_attno);

		/* No bulk decompression function, no vectorized filtering */
		if (tsl_get_decompress_all_function(compression_get_default_algorithm(typoid), typoid) ==
			NULL)
		{
			return false;
		}
	}

	return true;
}

static inline void
copy_stats_to_observ_counters(RowDecompressor *d, const struct decompress_batches_stats *s)
{
	d->observ_counters.batches_deleted = s->batches_deleted;
	d->observ_counters.batches_decompressed = s->batches_decompressed;
	d->observ_counters.tuples_decompressed = s->tuples_decompressed;
	d->observ_counters.batches_scanned = s->batches_scanned;
	d->observ_counters.batches_checked_by_bloom = s->batches_checked_by_bloom;
	d->observ_counters.batches_pruned_by_bloom = s->batches_pruned_by_bloom;
	d->observ_counters.batches_without_bloom = s->batches_without_bloom;
	d->observ_counters.batches_bloom_false_positives = s->batches_bloom_false_positives;
	d->observ_counters.batches_filtered_compressed = s->batches_filtered_compressed;
	d->observ_counters.batches_filtered_decompressed = s->batches_filtered_decompressed;
}
