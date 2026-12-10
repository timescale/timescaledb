/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#include <postgres.h>
#include "compression/compression.h"
#include <access/attmap.h>
#include <access/attnum.h>
#include <access/detoast.h>
#include <access/heapam.h>
#include <access/htup_details.h>
#include <access/skey.h>
#include <access/tupdesc.h>
#include <access/xlog.h>
#include <catalog/heap.h>
#include <catalog/indexing.h>
#include <catalog/pg_am.h>
#include <catalog/pg_index.h>
#include <catalog/pg_opclass.h>
#include <commands/trigger.h>
#include <common/base64.h>
#include <funcapi.h>
#include <libpq/pqformat.h>
#include <miscadmin.h>
#include <storage/latch.h>
#include <storage/lock.h>
#include <storage/predicate.h>
#include <utils/datum.h>
#include <utils/elog.h>
#include <utils/lsyscache.h>
#include <utils/palloc.h>
#include <utils/rel.h>
#include <utils/snapmgr.h>
#include <utils/syscache.h>
#include <utils/tuplesort.h>
#include <utils/typcache.h>
#include <utils/wait_event.h>

#include "compat/compat.h"

#include "algorithms/afc.h"
#include "algorithms/aic.h"
#include "algorithms/array.h"
#include "algorithms/bool_compress.h"
#include "algorithms/deltadelta.h"
#include "algorithms/dictionary.h"
#include "algorithms/gorilla.h"
#include "algorithms/null.h"
#include "algorithms/uuid_compress.h"
#include "batch_metadata_builder.h"
#include "chunk.h"
#include "chunk_insert_state.h"
#include "compression.h"
#include "compression/sparse_index_bloom1.h"
#include "continuous_aggs/insert.h"
#include "create.h"
#include "custom_type_cache.h"
#include "debug_assert.h"
#include "debug_point.h"
#include "guc.h"
#include "import/compression_toast.h"
#include "nodes/columnar_scan/compressed_batch.h"
#include "nodes/modify_hypertable.h"
#include "recompress.h"
#include "ts_catalog/array_utils.h"
#include "ts_catalog/catalog.h"
#include "ts_catalog/compression_settings.h"
#include "ts_stats/ts_stats_record.h"
#include "wal_utils.h"
#include <nodes/columnar_scan/vector_quals.h>

/*
 * Timing parameters for truncate locking heuristics.
 * These are the same as used by Postgres for truncate locking during lazy vacuum.
 * https://github.com/postgres/postgres/blob/4a0650d359c5981270039eeb634c3b7427aa0af5/src/backend/access/heap/vacuumlazy.c#L82
 */
#define COMPRESS_TRUNCATE_LOCK_WAIT_INTERVAL 50 /* ms */
#define COMPRESS_TRUNCATE_LOCK_TIMEOUT 5000		/* ms */

StaticAssertDecl(GLOBAL_MAX_ROWS_PER_COMPRESSION >= TARGET_COMPRESSED_BATCH_SIZE,
				 "max row numbers must be harmonized");
StaticAssertDecl(GLOBAL_MAX_ROWS_PER_COMPRESSION <= INT16_MAX,
				 "dictionary compression uses signed int16 indexes");

static const CompressionAlgorithmDefinition definitions[_END_COMPRESSION_ALGORITHMS] = {
	[COMPRESSION_ALGORITHM_ARRAY] = ARRAY_ALGORITHM_DEFINITION,
	[COMPRESSION_ALGORITHM_DICTIONARY] = DICTIONARY_ALGORITHM_DEFINITION,
	[COMPRESSION_ALGORITHM_GORILLA] = GORILLA_ALGORITHM_DEFINITION,
	[COMPRESSION_ALGORITHM_DELTADELTA] = DELTA_DELTA_ALGORITHM_DEFINITION,
	[COMPRESSION_ALGORITHM_BOOL] = BOOL_COMPRESS_ALGORITHM_DEFINITION,
	[COMPRESSION_ALGORITHM_NULL] = NULL_COMPRESS_ALGORITHM_DEFINITION,
	[COMPRESSION_ALGORITHM_UUID] = UUID_COMPRESS_ALGORITHM_DEFINITION,
	[COMPRESSION_ALGORITHM_AIC] = AIC_ALGORITHM_DEFINITION,
	[COMPRESSION_ALGORITHM_AFC] = AFC_ALGORITHM_DEFINITION,
};

static NameData compression_algorithm_name[] = {
	[_INVALID_COMPRESSION_ALGORITHM] = { "INVALID" },
	[COMPRESSION_ALGORITHM_ARRAY] = { "ARRAY" },
	[COMPRESSION_ALGORITHM_DICTIONARY] = { "DICTIONARY" },
	[COMPRESSION_ALGORITHM_GORILLA] = { "GORILLA" },
	[COMPRESSION_ALGORITHM_DELTADELTA] = { "DELTADELTA" },
	[COMPRESSION_ALGORITHM_BOOL] = { "BOOL" },
	[COMPRESSION_ALGORITHM_NULL] = { "NULL" },
	[COMPRESSION_ALGORITHM_UUID] = { "UUID" },
	[COMPRESSION_ALGORITHM_AIC] = { "AIC" },
	[COMPRESSION_ALGORITHM_AFC] = { "AFC" },
};

Name
compression_get_algorithm_name(CompressionAlgorithm alg)
{
	return &compression_algorithm_name[alg];
}

static Compressor *
compressor_for_type(Oid type)
{
	CompressionAlgorithm algorithm = compression_get_default_algorithm(type);
	if (algorithm >= _END_COMPRESSION_ALGORITHMS)
	{
		elog(ERROR, "invalid compression algorithm %d", algorithm);
	}

	return definitions[algorithm].compressor_for_type(type);
}

DecompressionInitializer
tsl_get_decompression_iterator_init(CompressionAlgorithm algorithm, bool reverse)
{
	if (algorithm == _INVALID_COMPRESSION_ALGORITHM || algorithm >= _END_COMPRESSION_ALGORITHMS)
	{
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("invalid compression algorithm %d", algorithm)));
	}

	if (reverse)
	{
		return definitions[algorithm].iterator_init_reverse;
	}
	else
	{
		return definitions[algorithm].iterator_init_forward;
	}
}

DecompressAllFunction
tsl_get_decompress_all_function(CompressionAlgorithm algorithm, Oid type)
{
	if (algorithm == _INVALID_COMPRESSION_ALGORITHM || algorithm >= _END_COMPRESSION_ALGORITHMS)
	{
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("invalid compression algorithm %d", algorithm)));
	}

	if (type != TEXTOID && type != BOOLOID && type != UUIDOID &&
		(algorithm == COMPRESSION_ALGORITHM_DICTIONARY || algorithm == COMPRESSION_ALGORITHM_ARRAY))
	{
		/* Bulk decompression of array and dictionary is only supported for
		 * text, bool and uuid */
		return NULL;
	}

	return definitions[algorithm].decompress_all;
}

static Tuplesortstate *compress_chunk_sort_relation(CompressionSettings *settings, Relation in_rel);
static void row_compressor_process_ordered_slot(RowCompressor *row_compressor, TupleTableSlot *slot,
												BulkWriter *writer);
static void row_compressor_update_group(RowCompressor *row_compressor, TupleTableSlot *row);
static bool row_compressor_new_row_is_in_new_group(RowCompressor *row_compressor,
												   TupleTableSlot *row);
static void create_per_compressed_column(RowDecompressor *decompressor);
static int batch_row_count(RowDecompressor *decompressor);
static void row_compressor_append_row(RowCompressor *row_compressor, TupleTableSlot *row);
static void row_compressor_flush(RowCompressor *row_compressor, BulkWriter *writer,
								 bool changed_groups);

static int find_segmentby_candidates(CompressionSettings *settings, TupleDesc in_desc,
									 ColumnAnalysis *candidates);
static void process_segmentby_candidate_value(ColumnAnalysis *ca, Datum val, bool is_null);
static ArrayType *analyze_segmentby_candidates(ColumnAnalysis *candidates, int n_candidates);
static ArrayType *analyze_and_get_segmentby(CompressionSettings *settings,
											RowCompressor *compressor);

static void compressor_apply_segmentby_and_rebuild(RowCompressor *old_compressor,
												   BulkWriter *old_bulk_writer);

/********************
 ** compress_chunk **
 ********************/

static CompressedDataHeader *
get_compressed_data_header(Datum data)
{
	CompressedDataHeader *header = (CompressedDataHeader *) PG_DETOAST_DATUM(data);

	CheckCompressedData(VARSIZE(header) >= sizeof(CompressedDataHeader));

	if (header->compression_algorithm == _INVALID_COMPRESSION_ALGORITHM ||
		header->compression_algorithm >= _END_COMPRESSION_ALGORITHMS)
	{
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("invalid compression algorithm %d", header->compression_algorithm)));
	}

	return header;
}

/* Check for open scans and pending trigger events in this session */
static bool
relation_in_use(Relation rel, int expected_refcnt)
{
	return rel->rd_refcnt != expected_refcnt || AfterTriggerPendingOnRel(RelationGetRelid(rel));
}

/* Truncate the relation WITHOUT applying triggers. This is the
 * main difference with ExecuteTruncate. Triggers aren't applied
 * because the data remains, just in compressed form. Also don't
 * restart sequences. Use the transactional branch through ExecuteTruncate.
 */
static void
truncate_relation(Oid table_oid, int other_refcnt)
{
	/* Take an access exclusive lock now. Note that this may very well
	 *  be a lock upgrade. */
	Relation rel = table_open(table_oid, AccessExclusiveLock);
	Oid toast_relid;

	/* Reject uses that would keep pointing into the replaced storage */
	if (relation_in_use(rel, 1 + other_refcnt))
	{
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_IN_USE),
				 errmsg("cannot compress chunk \"%s\" because it is being used by active queries "
						"in this session",
						RelationGetRelationName(rel))));
	}

	CheckTableForSerializableConflictIn(rel);

	RelationSetNewRelfilenumber(rel, rel->rd_rel->relpersistence);

	toast_relid = rel->rd_rel->reltoastrelid;

	table_close(rel, NoLock);

	if (OidIsValid(toast_relid))
	{
		rel = table_open(toast_relid, AccessExclusiveLock);
		RelationSetNewRelfilenumber(rel, rel->rd_rel->relpersistence);
		table_close(rel, NoLock);
	}

	ReindexParams params = { 0 };
	ReindexParams *options = &params;
	reindex_relation_compat(NULL, table_oid, REINDEX_REL_PROCESS_TOAST, options);
	rel = table_open(table_oid, AccessExclusiveLock);
	CommandCounterIncrement();
	table_close(rel, NoLock);
}

/* Handle the all rows deletion of a given relation */
static void
RelationDeleteAllRows(Relation rel, Snapshot snap)
{
	TupleTableSlot *slot = table_slot_create(rel, NULL);
	TableScanDesc scan = table_beginscan_compat(rel, snap, 0, NULL, 0);

	while (table_scan_getnextslot(scan, ForwardScanDirection, slot))
	{
		simple_table_tuple_delete(rel, &(slot->tts_tid), snap);
	}
	table_endscan(scan);
	ExecDropSingleTupleTableSlot(slot);
}

/*
 * Delete the relation WITHOUT applying triggers. This will be used when
 * `enable_delete_after_compression = true` instead of truncating the relation.
 * Also don't restart sequences.
 */
static void
delete_relation_rows(Oid table_oid)
{
	Relation rel = table_open(table_oid, RowExclusiveLock);
	Snapshot snap = RegisterSnapshot(GetLatestSnapshot());

	/*
	 * Delete the rows in the table. heap_delete also deletes any out-of-line
	 * TOAST values via heap_toast_delete, so the TOAST relation does not need
	 * a separate pass; doing one would re-visit those TOAST tuples in the
	 * same command and fail with "tuple already updated by self".
	 */
	RelationDeleteAllRows(rel, snap);

	table_close(rel, NoLock);
	UnregisterSnapshot(snap);
}

/*
 * Use reltuples as an estimate for the number of rows that will get compressed. This value
 * might be way off the mark in case analyze hasn't happened in quite a while on this input
 * chunk. But that's the best guesstimate to start off with.
 *
 * We will report progress for every 10% of reltuples compressed. If rel or reltuples is not valid
 * or it's just too low then we just assume reporting every 100K tuples for now.
 */
#define RELTUPLES_REPORT_DEFAULT 100000
static int64
calculate_reltuples_to_report(float4 reltuples)
{
	int64 report_reltuples = RELTUPLES_REPORT_DEFAULT;

	if (reltuples > 0)
	{
		report_reltuples = (int64) (0.1 * reltuples);
		/* either analyze has not been done or table doesn't have a lot of rows */
		if (report_reltuples < RELTUPLES_REPORT_DEFAULT)
		{
			report_reltuples = RELTUPLES_REPORT_DEFAULT;
		}
	}

	return report_reltuples;
}

CompressionStats
compress_chunk(Oid in_table, Oid out_table, int insert_options, int caller_refcnt)
{
	int n_keys;
	ListCell *lc;
	ScanDirection indexscan_direction = NoMovementScanDirection;
	Relation matched_index_rel = NULL;
	TupleTableSlot *slot;
	IndexScanDesc index_scan;
	HeapTuple in_table_tp = NULL, index_tp = NULL;
	Form_pg_attribute in_table_attr_tp, index_attr_tp;
	CompressionStats cstat;
	CompressionSettings *settings = ts_compression_settings_get_by_compress_relid(out_table);

	int64 report_reltuples;

	/* We want to prevent other compressors from compressing this table,
	 * and we want to prevent INSERTs or UPDATEs which could mess up our compression.
	 * We may as well allow readers to keep reading the uncompressed data while
	 * we are compressing, so we only take an ExclusiveLock instead of AccessExclusive.
	 */
	Relation in_rel = table_open(in_table, ExclusiveLock);
	/* We are _just_ INSERTing into the out_table so in principle we could take
	 * a RowExclusive lock, and let other operations read and write this table
	 * as we work. However, we currently compress each table as a oneshot, so
	 * we're taking the stricter lock to prevent accidents.
	 *
	 * Putting RowExclusiveMode behind a GUC so we can try this out with
	 * rollups during compression.
	 */
	int out_rel_lockmode = ExclusiveLock;
	if (ts_guc_enable_rowlevel_compression_locking)
	{
		out_rel_lockmode = RowExclusiveLock;
	}
	Relation out_rel = relation_open(out_table, out_rel_lockmode);
	BulkWriter writer = bulk_writer_build(out_rel, insert_options);

	/* Sanity check we are dealing with relations */
	Ensure(in_rel->rd_rel->relkind == RELKIND_RELATION, "compress_chunk called on non-relation");
	Ensure(out_rel->rd_rel->relkind == RELKIND_RELATION, "compress_chunk called on non-relation");

	PushActiveSnapshot(GetTransactionSnapshot());

	/* Before calling row compressor relation should be segmented and sorted as configured
	 * by compress_segmentby and compress_orderby.
	 * Cost of sorting can be mitigated if we find an existing BTREE index defined for
	 * uncompressed chunk otherwise expensive tuplesort will come into play.
	 *
	 * The following code is trying to find an existing index that
	 * matches the configuration so that we can skip sequential scan and
	 * tuplesort.
	 *
	 */
	if (ts_guc_enable_compression_indexscan)
	{
		List *in_rel_index_oids = RelationGetIndexList(in_rel);
		foreach (lc, in_rel_index_oids)
		{
			Oid index_oid = lfirst_oid(lc);
			Relation index_rel = index_open(index_oid, AccessShareLock);
			IndexInfo *index_info = BuildIndexInfo(index_rel);

			if (index_info->ii_Predicate != 0)
			{
				/*
				 * Can't use partial indexes for compression because they refer
				 * only to a subset of all rows.
				 */
				index_close(index_rel, AccessShareLock);
				continue;
			}

			int previous_direction = NoMovementScanDirection;
			int current_direction = NoMovementScanDirection;

			n_keys =
				ts_array_length(settings->fd.segmentby) + ts_array_length(settings->fd.orderby);

			if (n_keys <= index_info->ii_NumIndexKeyAttrs && index_info->ii_Am == BTREE_AM_OID)
			{
				int i;
				for (i = 0; i < n_keys; i++)
				{
					const char *attname;
					int16 position;
					bool is_orderby_asc = true;
					bool is_null_first = false;

					if (i < ts_array_length(settings->fd.segmentby))
					{
						position = i + 1;
						attname = ts_array_get_element_text(settings->fd.segmentby, position);
					}
					else
					{
						position = i - ts_array_length(settings->fd.segmentby) + 1;
						attname = ts_array_get_element_text(settings->fd.orderby, position);
						is_orderby_asc =
							!ts_array_get_element_bool(settings->fd.orderby_desc, position);
						is_null_first =
							ts_array_get_element_bool(settings->fd.orderby_nullsfirst, position);
					}
					int16 att_num = get_attnum(in_table, attname);

					int16 option = index_rel->rd_indoption[i];
					bool index_orderby_asc = ((option & INDOPTION_DESC) == 0);
					bool index_null_first = ((option & INDOPTION_NULLS_FIRST) != 0);

					if (att_num == 0 || index_info->ii_IndexAttrNumbers[i] != att_num)
					{
						break;
					}

					in_table_tp = SearchSysCacheAttNum(in_table, att_num);
					if (!HeapTupleIsValid(in_table_tp))
					{
						elog(ERROR,
							 "table \"%s\" does not have column \"%s\"",
							 get_rel_name(in_table),
							 attname);
					}

					index_tp = SearchSysCacheAttNum(index_oid, i + 1);
					if (!HeapTupleIsValid(index_tp))
					{
						elog(ERROR,
							 "index \"%s\" does not have column \"%s\"",
							 get_rel_name(index_oid),
							 attname);
					}

					in_table_attr_tp = (Form_pg_attribute) GETSTRUCT(in_table_tp);
					index_attr_tp = (Form_pg_attribute) GETSTRUCT(index_tp);

					if (index_orderby_asc == is_orderby_asc && index_null_first == is_null_first &&
						in_table_attr_tp->attcollation == index_attr_tp->attcollation)
					{
						current_direction = ForwardScanDirection;
					}
					else if (index_orderby_asc != is_orderby_asc &&
							 index_null_first != is_null_first &&
							 in_table_attr_tp->attcollation == index_attr_tp->attcollation)
					{
						current_direction = BackwardScanDirection;
					}
					else
					{
						current_direction = NoMovementScanDirection;
						break;
					}

					ReleaseSysCache(in_table_tp);
					in_table_tp = NULL;
					ReleaseSysCache(index_tp);
					index_tp = NULL;
					if (previous_direction == NoMovementScanDirection)
					{
						previous_direction = current_direction;
					}
					else if (previous_direction != current_direction)
					{
						break;
					}
				}

				if (n_keys == i && (previous_direction == current_direction &&
									current_direction != NoMovementScanDirection))
				{
					matched_index_rel = index_rel;
					indexscan_direction = current_direction;
					break;
				}
				else
				{
					if (HeapTupleIsValid(in_table_tp))
					{
						ReleaseSysCache(in_table_tp);
						in_table_tp = NULL;
					}
					if (HeapTupleIsValid(index_tp))
					{
						ReleaseSysCache(index_tp);
						index_tp = NULL;
					}
					index_close(index_rel, AccessShareLock);
				}
			}
			else
			{
				index_close(index_rel, AccessShareLock);
			}
		}
	}

	RowCompressor row_compressor;

	Assert(settings->fd.compress_relid == RelationGetRelid(out_rel));
	row_compressor_init(&row_compressor,
						settings,
						RelationGetDescr(in_rel),
						RelationGetDescr(out_rel));

	if (matched_index_rel != NULL)
	{
		int64 nrows_processed = 0;

		elog(ts_guc_debug_compression_path_info ? INFO : DEBUG1,
			 "using index \"%s\" to scan rows for converting to columnstore",
			 get_rel_name(matched_index_rel->rd_id));

		index_scan =
			index_beginscan_compat(in_rel, matched_index_rel, GetActiveSnapshot(), NULL, 0, 0);
		slot = table_slot_create(in_rel, NULL);
		index_rescan(index_scan, NULL, 0, NULL, 0);
		report_reltuples = calculate_reltuples_to_report(in_rel->rd_rel->reltuples);
		while (index_getnext_slot(index_scan, indexscan_direction, slot))
		{
			row_compressor_process_ordered_slot(&row_compressor, slot, &writer);
			if ((++nrows_processed % report_reltuples) == 0)
			{
				elog(DEBUG2,
					 "converted " INT64_FORMAT " rows to columnstore from \"%s\"",
					 nrows_processed,
					 RelationGetRelationName(in_rel));
			}
		}

		if (row_compressor.rows_compressed_into_current_value > 0)
		{
			row_compressor_flush(&row_compressor, &writer, true);
		}

		elog(DEBUG1,
			 "finished converting " INT64_FORMAT " rows to columnstore from \"%s\"",
			 nrows_processed,
			 RelationGetRelationName(in_rel));

		ExecDropSingleTupleTableSlot(slot);
		index_endscan(index_scan);
		index_close(matched_index_rel, AccessShareLock);
	}
	else
	{
		elog(ts_guc_debug_compression_path_info ? INFO : DEBUG1,
			 "using tuplesort to scan rows from \"%s\" for converting to columnstore",
			 RelationGetRelationName(in_rel));

		Tuplesortstate *sorted_rel = compress_chunk_sort_relation(settings, in_rel);
		row_compressor_append_sorted_rows(&row_compressor, sorted_rel, in_rel, &writer);
		tuplesort_end(sorted_rel);
	}

	row_compressor_close(&row_compressor);
	bulk_writer_close(&writer);

	if (ts_guc_enable_delete_after_compression)
	{
		ereport(NOTICE,
				(errcode(ERRCODE_WARNING_DEPRECATED_FEATURE),
				 errmsg("timescaledb.enable_delete_after_compression is deprecated and will be "
						"removed in a future version. Please use "
						"timescaledb.compress_truncate_behaviour instead.")));
		delete_relation_rows(in_table);
		DEBUG_WAITPOINT("compression_done_after_delete_uncompressed");
	}
	else
	{
		int lock_retry = 0;
		switch (ts_guc_compress_truncate_behaviour)
		{
			case COMPRESS_TRUNCATE_ONLY:
				DEBUG_WAITPOINT("compression_done_before_truncate_uncompressed");
				truncate_relation(in_table, 1 + caller_refcnt);
				DEBUG_WAITPOINT("compression_done_after_truncate_uncompressed");
				break;
			case COMPRESS_TRUNCATE_OR_DELETE:
				DEBUG_WAITPOINT("compression_done_before_truncate_or_delete_uncompressed");
				/* Delete instead of truncate if this session still uses the chunk */
				if (relation_in_use(in_rel, 1 + caller_refcnt))
				{
					delete_relation_rows(in_table);
					DEBUG_WAITPOINT("compression_done_after_truncate_or_delete_uncompressed");
					break;
				}
				while (true)
				{
					if (ConditionalLockRelation(in_rel, AccessExclusiveLock))
					{
						truncate_relation(in_table, 1 + caller_refcnt);
						break;
					}

					/*
					 * Check for interrupts while trying to (re-)acquire the exclusive
					 * lock.
					 */
					CHECK_FOR_INTERRUPTS();

					if (++lock_retry >
						(COMPRESS_TRUNCATE_LOCK_TIMEOUT / COMPRESS_TRUNCATE_LOCK_WAIT_INTERVAL))
					{
						/*
						 * We failed to establish the lock in the specified number of
						 * retries. This means we give up truncating and fallback to delete
						 */
						delete_relation_rows(in_table);
						break;
					}

					(void) WaitLatch(MyLatch,
									 WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
									 COMPRESS_TRUNCATE_LOCK_WAIT_INTERVAL,
									 WAIT_EVENT_VACUUM_TRUNCATE);
					ResetLatch(MyLatch);
				}
				DEBUG_WAITPOINT("compression_done_after_truncate_or_delete_uncompressed");
				break;
			case COMPRESS_TRUNCATE_DISABLED:
				delete_relation_rows(in_table);
				DEBUG_WAITPOINT("compression_done_after_delete_uncompressed");
				break;
		}
	}

	table_close(out_rel, NoLock);
	table_close(in_rel, NoLock);

	PopActiveSnapshot();

	cstat.rowcnt_pre_compression = row_compressor.rowcnt_pre_compression;
	cstat.rowcnt_post_compression = row_compressor.num_compressed_rows;

	if ((insert_options & HEAP_INSERT_FROZEN) == HEAP_INSERT_FROZEN)
	{
		cstat.rowcnt_frozen = row_compressor.num_compressed_rows;
	}
	else
	{
		cstat.rowcnt_frozen = 0;
	}

	return cstat;
}

Tuplesortstate *
compression_create_tuplesort_state(CompressionSettings *settings, Relation rel, bool random_access)
{
	TupleDesc tupdesc = RelationGetDescr(rel);
	int num_segmentby = ts_array_length(settings->fd.segmentby);
	int num_orderby = ts_array_length(settings->fd.orderby);
	int n_keys = num_segmentby + num_orderby;
	AttrNumber *sort_keys = palloc(sizeof(*sort_keys) * n_keys);
	Oid *sort_operators = palloc(sizeof(*sort_operators) * n_keys);
	Oid *sort_collations = palloc(sizeof(*sort_collations) * n_keys);
	bool *nulls_first = palloc(sizeof(*nulls_first) * n_keys);
	int n;

	for (n = 0; n < n_keys; n++)
	{
		const char *attname;
		int position;
		if (n < num_segmentby)
		{
			position = n + 1;
			attname = ts_array_get_element_text(settings->fd.segmentby, position);
		}
		else
		{
			position = n - num_segmentby + 1;
			attname = ts_array_get_element_text(settings->fd.orderby, position);
		}
		compress_chunk_populate_sort_info_for_column(settings,
													 RelationGetRelid(rel),
													 attname,
													 &sort_keys[n],
													 &sort_operators[n],
													 &sort_collations[n],
													 &nulls_first[n]);
	}

	/* Make a copy of the tuple descriptor so that it is allocated on the same
	 * memory context as the tuple sort instead of pointing into the relcache
	 * entry that could be blown away. */
	return tuplesort_begin_heap(CreateTupleDescCopyConstr(tupdesc),
								n_keys,
								sort_keys,
								sort_operators,
								sort_collations,
								nulls_first,
								maintenance_work_mem,
								NULL,
								random_access);
}

static Tuplesortstate *
compress_chunk_sort_relation(CompressionSettings *settings, Relation in_rel)
{
	PushActiveSnapshot(GetLatestSnapshot());
	Tuplesortstate *tuplesortstate;
	TableScanDesc scan;
	TupleTableSlot *slot;
	tuplesortstate = compression_create_tuplesort_state(settings, in_rel, false);
	scan = table_beginscan_compat(in_rel, GetActiveSnapshot(), 0, NULL, 0);
	slot = table_slot_create(in_rel, NULL);

	while (table_scan_getnextslot(scan, ForwardScanDirection, slot))
	{
		if (!TTS_EMPTY(slot))
		{
			/*    This may not be the most efficient way to do things.
			 *     Since we use begin_heap() the tuplestore expects tupleslots,
			 *      so ISTM that the options are this or maybe putdatum().
			 */
			tuplesort_puttupleslot(tuplesortstate, slot);
		}
	}

	table_endscan(scan);

	ExecDropSingleTupleTableSlot(slot);

	tuplesort_performsort(tuplesortstate);
	PopActiveSnapshot();
	return tuplesortstate;
}

void
compress_chunk_populate_sort_info_for_column(const CompressionSettings *settings, Oid table,
											 const char *attname, AttrNumber *att_nums,
											 Oid *sort_operator, Oid *collation, bool *nulls_first)
{
	HeapTuple tp;
	Form_pg_attribute att_tup;
	TypeCacheEntry *tentry;

	tp = SearchSysCacheAttName(table, attname);
	if (!HeapTupleIsValid(tp))
	{
		elog(ERROR, "table \"%s\" does not have column \"%s\"", get_rel_name(table), attname);
	}

	att_tup = (Form_pg_attribute) GETSTRUCT(tp);
	/* Other validation checks beyond just existence of a valid comparison operator could be useful
	 */

	*att_nums = att_tup->attnum;
	*collation = att_tup->attcollation;

	tentry = lookup_type_cache(att_tup->atttypid, TYPECACHE_LT_OPR | TYPECACHE_GT_OPR);

	if (ts_array_is_member(settings->fd.segmentby, attname))
	{
		*nulls_first = false;
		*sort_operator = tentry->lt_opr;
	}
	else
	{
		Assert(ts_array_is_member(settings->fd.orderby, attname));
		int position = ts_array_position(settings->fd.orderby, attname);
		*nulls_first = ts_array_get_element_bool(settings->fd.orderby_nullsfirst, position);

		if (ts_array_get_element_bool(settings->fd.orderby_desc, position))
		{
			*sort_operator = tentry->gt_opr;
		}
		else
		{
			*sort_operator = tentry->lt_opr;
		}
	}

	if (!OidIsValid(*sort_operator))
	{
		elog(ERROR,
			 "no valid sort operator for column \"%s\" of type \"%s\"",
			 attname,
			 format_type_be(att_tup->atttypid));
	}

	ReleaseSysCache(tp);
}

/* Return the type an index stores for a key column: the opclass key type, or the column type. */
static Oid
index_key_column_storage_type(Relation index_relation, int keyno, Oid column_typid)
{
	Oid opclass = get_index_column_opclass(RelationGetRelid(index_relation), keyno + 1);
	HeapTuple tp = SearchSysCache1(CLAOID, ObjectIdGetDatum(opclass));
	Oid keytype;

	if (!HeapTupleIsValid(tp))
	{
		elog(ERROR, "cache lookup failed for opclass %u", opclass);
	}
	keytype = ((Form_pg_opclass) GETSTRUCT(tp))->opckeytype;
	ReleaseSysCache(tp);

	return OidIsValid(keytype) ? keytype : column_typid;
}

/* Check that an index key column is a plain column of the expected type and btree ordering. */
static bool
index_key_column_matches(Relation index_relation, int keyno, AttrNumber expected_attno,
						 Oid expected_typid, Oid expected_collid, int16 expected_indoption)
{
	Oid indrelid = index_relation->rd_index->indrelid;

	if (expected_attno == InvalidAttrNumber ||
		index_relation->rd_index->indkey.values[keyno] != expected_attno)
	{
		return false;
	}

	if (get_atttype(indrelid, expected_attno) != expected_typid ||
		index_relation->rd_indcollation[keyno] != expected_collid ||
		index_relation->rd_indoption[keyno] != expected_indoption)
	{
		return false;
	}

	TypeCacheEntry *tce = lookup_type_cache(expected_typid, TYPECACHE_BTREE_OPFAMILY);
	if (!OidIsValid(tce->btree_opf) || index_relation->rd_opfamily[keyno] != tce->btree_opf)
	{
		return false;
	}

	return TupleDescAttr(RelationGetDescr(index_relation), keyno)->atttypid ==
		   index_key_column_storage_type(index_relation, keyno, expected_typid);
}

/* Check that index key columns keyno and keyno + 1 are the given column pair in either order. */
static bool
index_key_pair_matches(Relation index_relation, int keyno, AttrNumber attno1, AttrNumber attno2,
					   Oid expected_typid, Oid expected_collid, int16 expected_indoption)
{
	return (index_key_column_matches(index_relation,
									 keyno,
									 attno1,
									 expected_typid,
									 expected_collid,
									 expected_indoption) &&
			index_key_column_matches(index_relation,
									 keyno + 1,
									 attno2,
									 expected_typid,
									 expected_collid,
									 expected_indoption)) ||
		   (index_key_column_matches(index_relation,
									 keyno,
									 attno2,
									 expected_typid,
									 expected_collid,
									 expected_indoption) &&
			index_key_column_matches(index_relation,
									 keyno + 1,
									 attno1,
									 expected_typid,
									 expected_collid,
									 expected_indoption));
}

/*
 * Check that the index has the layout of the default compressed chunk index:
 * a valid, plain btree index on the segmentby columns followed by a metadata
 * pair for each orderby column.
 */
static bool
compressed_chunk_index_matches(Relation index_relation, IndexInfo *index_info,
							   const CompressionSettings *settings)
{
	Form_pg_index index = index_relation->rd_index;
	Oid compressed_relid = index->indrelid;
	int num_segmentby_columns = ts_array_length(settings->fd.segmentby);
	int num_orderby_columns = ts_array_length(settings->fd.orderby);

	if (index_relation->rd_rel->relam != BTREE_AM_OID || !index->indisvalid || !index->indisready ||
		!index->indislive || index_info->ii_Expressions != NIL || index_info->ii_Predicate != NIL ||
		index_info->ii_NumIndexKeyAttrs != num_segmentby_columns + (num_orderby_columns * 2))
	{
		return false;
	}

	for (int i = 0; i < num_segmentby_columns; i++)
	{
		const char *attname = ts_array_get_element_text(settings->fd.segmentby, i + 1);
		AttrNumber attno = get_attnum(compressed_relid, attname);
		Oid typid;
		int32 typmod;
		Oid collid;

		get_atttypetypmodcoll(settings->fd.relid,
							  get_attnum(settings->fd.relid, attname),
							  &typid,
							  &typmod,
							  &collid);
		if (!index_key_column_matches(index_relation, i, attno, typid, collid, 0))
		{
			return false;
		}
	}

	for (int i = 0; i < num_orderby_columns; i++)
	{
		int keyno = num_segmentby_columns + i * 2;
		const char *attname = ts_array_get_element_text(settings->fd.orderby, i + 1);
		const char *attnames[1] = { attname };
		Oid typid;
		int32 typmod;
		Oid collid;
		int16 indoption = 0;

		get_atttypetypmodcoll(settings->fd.relid,
							  get_attnum(settings->fd.relid, attname),
							  &typid,
							  &typmod,
							  &collid);
		if (ts_array_get_element_bool(settings->fd.orderby_desc, i + 1))
		{
			indoption |= INDOPTION_DESC;
		}
		if (ts_array_get_element_bool(settings->fd.orderby_nullsfirst, i + 1))
		{
			indoption |= INDOPTION_NULLS_FIRST;
		}

		AttrNumber min_attno = get_attnum(compressed_relid, column_segment_min_name(i + 1));
		AttrNumber max_attno = get_attnum(compressed_relid, column_segment_max_name(i + 1));
		AttrNumber first_attno =
			get_attnum(compressed_relid, compressed_column_metadata_name_v2("first", attnames, 1));
		AttrNumber last_attno =
			get_attnum(compressed_relid, compressed_column_metadata_name_v2("last", attnames, 1));

		/* Either the min/max or the first/last metadata pair, in either order. */
		if (!index_key_pair_matches(index_relation,
									keyno,
									min_attno,
									max_attno,
									typid,
									collid,
									indoption) &&
			!index_key_pair_matches(index_relation,
									keyno,
									first_attno,
									last_attno,
									typid,
									collid,
									indoption))
		{
			return false;
		}
	}

	return true;
}

/*
 * Find the segmentby index on the compressed chunk needed when doing index
 * scans over compressed data. Only an index with the exact layout of the
 * default compressed chunk index qualifies.
 */
Oid
get_compressed_chunk_index(ResultRelInfo *resultRelInfo, const CompressionSettings *settings)
{
	for (int i = 0; i < resultRelInfo->ri_NumIndices; i++)
	{
		Relation index_relation = resultRelInfo->ri_IndexRelationDescs[i];
		IndexInfo *index_info = resultRelInfo->ri_IndexRelationInfo[i];

		if (compressed_chunk_index_matches(index_relation, index_info, settings))
		{
			return RelationGetRelid(index_relation);
		}
	}

	return InvalidOid;
}

/* Check that the columnstore table has a column with the type the compressor writes. */
static void
check_compressed_column(const TupleDesc out_desc, AttrNumber attno, const char *name,
						Oid expected_type)
{
	if (!AttributeNumberIsValid(attno) || attno > out_desc->natts ||
		TupleDescAttr(out_desc, AttrNumberGetAttrOffset(attno))->attisdropped)
	{
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_COLUMN),
				 errmsg("missing column \"%s\" in columnstore table", name)));
	}

	Form_pg_attribute attr = TupleDescAttr(out_desc, AttrNumberGetAttrOffset(attno));
	if (attr->atttypid != expected_type)
	{
		ereport(ERROR,
				(errcode(ERRCODE_DATATYPE_MISMATCH),
				 errmsg("column \"%s\" of columnstore table has type %s but %s was expected",
						NameStr(attr->attname),
						format_type_be(attr->atttypid),
						format_type_be(expected_type))));
	}
}

/* Check the type of a columnstore table column if it exists. */
static void
check_compressed_column_if_present(const TupleDesc desc, Oid relid, const char *name,
								   Oid expected_type)
{
	AttrNumber attno = get_attnum(relid, name);

	if (AttributeNumberIsValid(attno))
	{
		check_compressed_column(desc, attno, name, expected_type);
	}
}

/* Check the types of the columnstore table columns that DML reads before decompression. */
void
validate_compressed_chunk_columns(const CompressionSettings *settings, Relation chunk_rel,
								  Relation compressed_rel)
{
	TupleDesc chunk_desc = RelationGetDescr(chunk_rel);
	TupleDesc compressed_desc = RelationGetDescr(compressed_rel);
	Oid chunk_relid = RelationGetRelid(chunk_rel);
	Oid compressed_relid = RelationGetRelid(compressed_rel);
	Oid compressed_data_type = ts_custom_type_cache_get(CUSTOM_TYPE_COMPRESSED_DATA)->type_oid;
	Oid bloom_type = ts_custom_type_cache_get(CUSTOM_TYPE_BLOOM1)->type_oid;
	char bloom_name_prefix[NAMEDATALEN];

	check_compressed_column(compressed_desc,
							get_attnum(compressed_relid, COMPRESSION_COLUMN_METADATA_COUNT_NAME),
							COMPRESSION_COLUMN_METADATA_COUNT_NAME,
							INT4OID);

	for (int i = 0; i < chunk_desc->natts; i++)
	{
		Form_pg_attribute attr = TupleDescAttr(chunk_desc, i);

		if (attr->attisdropped)
		{
			continue;
		}

		if (ts_array_is_member(settings->fd.segmentby, NameStr(attr->attname)))
		{
			check_compressed_column_if_present(compressed_desc,
											   compressed_relid,
											   NameStr(attr->attname),
											   attr->atttypid);
			continue;
		}

		check_compressed_column_if_present(compressed_desc,
										   compressed_relid,
										   NameStr(attr->attname),
										   compressed_data_type);

		const char *meta_types[] = { "min", "max" };
		for (size_t j = 0; j < lengthof(meta_types); j++)
		{
			AttrNumber meta_attno = compressed_column_metadata_attno(settings,
																	 chunk_relid,
																	 attr->attnum,
																	 compressed_relid,
																	 meta_types[j]);
			if (AttributeNumberIsValid(meta_attno))
			{
				check_compressed_column(compressed_desc, meta_attno, meta_types[j], attr->atttypid);
			}
		}
	}

	/* single and composite bloom filter columns */
	snprintf(bloom_name_prefix,
			 sizeof(bloom_name_prefix),
			 "%sv2_%s_",
			 COMPRESSION_COLUMN_METADATA_PREFIX,
			 bloom1_column_prefix);
	for (int i = 0; i < compressed_desc->natts; i++)
	{
		Form_pg_attribute attr = TupleDescAttr(compressed_desc, i);

		if (!attr->attisdropped &&
			strncmp(NameStr(attr->attname), bloom_name_prefix, strlen(bloom_name_prefix)) == 0)
		{
			check_compressed_column(compressed_desc,
									attr->attnum,
									bloom1_column_prefix,
									bloom_type);
		}
	}
}

static void
build_column_map(const CompressionSettings *settings, const TupleDesc in_desc,
				 const TupleDesc out_desc, PerColumn **pcolumns, int16 **pmap,
				 List **pmetadata_builders)
{
	Oid compressed_data_type_oid = ts_custom_type_cache_get(CUSTOM_TYPE_COMPRESSED_DATA)->type_oid;

	PerColumn *columns = palloc0(sizeof(PerColumn) * in_desc->natts);
	int16 *map = palloc0(sizeof(int16) * in_desc->natts);
	List *metadata_builders = NIL;

	SparseIndexSettings *parsed_settings = NULL;
	if (settings && settings->fd.index)
	{
		parsed_settings = ts_convert_to_sparse_index_settings(settings->fd.index);
	}

	if (parsed_settings != NULL && ts_guc_enable_composite_bloom_indexes)
	{
		ListCell *lc;
		foreach (lc, parsed_settings->objects)
		{
			SparseIndexSettingsObject *obj = lfirst(lc);
			List *column_names = ts_get_column_names_from_parsed_object(obj);
			int num_columns = list_length(column_names);
			if (num_columns < 2)
			{
				continue;
			}

			Oid type_oids[MAX_BLOOM_FILTER_COLUMNS];
			AttrNumber attnums[MAX_BLOOM_FILTER_COLUMNS];
			int col_idx = 0;
			ListCell *name_cell;
			foreach (name_cell, column_names)
			{
				const char *col_name = (const char *) lfirst(name_cell);
				/* Look up in the input chunk, which can differ from settings->fd.relid */
				Form_pg_attribute in_attr = NULL;
				for (int i = 0; i < in_desc->natts && in_attr == NULL; i++)
				{
					if (strcmp(NameStr(TupleDescAttr(in_desc, i)->attname), col_name) == 0)
					{
						in_attr = TupleDescAttr(in_desc, i);
					}
				}
				Ensure(in_attr != NULL, "could not find column '%s'", col_name);
				attnums[col_idx] = in_attr->attnum;
				type_oids[col_idx] = in_attr->atttypid;
				col_idx++;
			}

			const char *bloom_col_name =
				compressed_column_metadata_name_list_v2(bloom1_column_prefix, column_names);
			AttrNumber bloom_attr_number = get_attnum(settings->fd.compress_relid, bloom_col_name);
			if (!AttributeNumberIsValid(bloom_attr_number))
			{
				continue;
			}
			check_compressed_column(out_desc,
									bloom_attr_number,
									bloom_col_name,
									ts_custom_type_cache_get(CUSTOM_TYPE_BLOOM1)->type_oid);

			int bloom_attr_offset = AttrNumberGetAttrOffset(bloom_attr_number);
			metadata_builders = lappend(metadata_builders,
										batch_metadata_builder_bloom1_create(num_columns,
																			 type_oids,
																			 attnums,
																			 bloom_attr_offset));
		}
	}
	ts_free_sparse_index_settings(parsed_settings);

	if (settings != NULL && OidIsValid(settings->fd.compress_relid))
	{
		for (int i = 0; i < in_desc->natts; i++)
		{
			Form_pg_attribute attr = TupleDescAttr(in_desc, i);

			if (attr->attisdropped)
			{
				continue;
			}

			PerColumn *column = &columns[AttrNumberGetAttrOffset(attr->attnum)];
			AttrNumber compressed_colnum =
				get_attnum(settings->fd.compress_relid, NameStr(attr->attname));
			bool is_segmentby = ts_array_is_member(settings->fd.segmentby, NameStr(attr->attname));
			bool is_orderby = ts_array_is_member(settings->fd.orderby, NameStr(attr->attname));

			check_compressed_column(out_desc,
									compressed_colnum,
									NameStr(attr->attname),
									is_segmentby ? attr->atttypid : compressed_data_type_oid);
			map[AttrNumberGetAttrOffset(attr->attnum)] = AttrNumberGetAttrOffset(compressed_colnum);

			if (!is_segmentby)
			{
				AttrNumber segment_min_attr_number =
					compressed_column_metadata_attno_by_name(settings,
															 NameStr(attr->attname),
															 settings->fd.compress_relid,
															 "min");
				AttrNumber segment_max_attr_number =
					compressed_column_metadata_attno_by_name(settings,
															 NameStr(attr->attname),
															 settings->fd.compress_relid,
															 "max");
				int16 segment_min_attr_offset = segment_min_attr_number - 1;
				int16 segment_max_attr_offset = segment_max_attr_number - 1;

				bool has_minmax_metadata = false;
				if (segment_min_attr_number != InvalidAttrNumber ||
					segment_max_attr_number != InvalidAttrNumber)
				{
					has_minmax_metadata = true;
					Ensure(segment_min_attr_number != InvalidAttrNumber,
						   "could not find the min metadata column");
					Ensure(segment_max_attr_number != InvalidAttrNumber,
						   "could not find the min metadata column");
					check_compressed_column(out_desc,
											segment_min_attr_number,
											"min",
											attr->atttypid);
					check_compressed_column(out_desc,
											segment_max_attr_number,
											"max",
											attr->atttypid);
					metadata_builders =
						lappend(metadata_builders,
								batch_metadata_builder_minmax_create(attr->atttypid,
																	 attr->attcollation,
																	 attr->attnum,
																	 segment_min_attr_offset,
																	 segment_max_attr_offset));
				}

				const AttrNumber bloom_attr_number =
					compressed_column_metadata_attno_by_name(settings,
															 NameStr(attr->attname),
															 settings->fd.compress_relid,
															 bloom1_column_prefix);
				if (AttributeNumberIsValid(bloom_attr_number))
				{
					check_compressed_column(out_desc,
											bloom_attr_number,
											bloom1_column_prefix,
											ts_custom_type_cache_get(CUSTOM_TYPE_BLOOM1)->type_oid);
					Oid type_oid = attr->atttypid;
					AttrNumber attnum = attr->attnum;
					const int bloom_attr_offset = AttrNumberGetAttrOffset(bloom_attr_number);
					metadata_builders =
						lappend(metadata_builders,
								batch_metadata_builder_bloom1_create(1,
																	 &type_oid,
																	 &attnum,
																	 bloom_attr_offset));
				}

				const AttrNumber first_attr_number =
					compressed_column_metadata_attno_by_name(settings,
															 NameStr(attr->attname),
															 settings->fd.compress_relid,
															 "first");
				const AttrNumber last_attr_number =
					compressed_column_metadata_attno_by_name(settings,
															 NameStr(attr->attname),
															 settings->fd.compress_relid,
															 "last");
				bool has_firstlast_metadata = false;
				if (AttributeNumberIsValid(first_attr_number) &&
					AttributeNumberIsValid(last_attr_number))
				{
					has_firstlast_metadata = true;
					check_compressed_column(out_desc, first_attr_number, "first", attr->atttypid);
					check_compressed_column(out_desc, last_attr_number, "last", attr->atttypid);
					const int16 first_attr_offset = AttrNumberGetAttrOffset(first_attr_number);
					const int16 last_attr_offset = AttrNumberGetAttrOffset(last_attr_number);
					metadata_builders =
						lappend(metadata_builders,
								batch_metadata_builder_firstlast_create(attr->atttypid,
																		attr->attnum,
																		first_attr_offset,
																		last_attr_offset));
				}

				Ensure(!is_orderby || has_minmax_metadata || has_firstlast_metadata,
					   "orderby columns must have sparse index metadata");

				*column = (PerColumn){
					.compressor = compressor_for_type(attr->atttypid),
					.segmentby_column_index = -1,
				};
			}
			else
			{
				int16 index = ts_array_position(settings->fd.segmentby, NameStr(attr->attname));
				*column = (PerColumn){
					.segment_info = segment_info_new(attr),
					.segmentby_column_index = index,
				};
			}
		}
	}

	*pcolumns = columns;
	*pmap = map;
	*pmetadata_builders = metadata_builders;
}

/* Check if we contain any compressors which need allocation limit checking */
static bool
check_for_limited_size_compressors(PerColumn *pcolumns, int16 natts)
{
	for (int i = 0; i < natts; i++)
	{
		if (pcolumns[i].compressor && pcolumns[i].compressor->is_full)
		{
			return true;
		}
	}

	return false;
}

void
tsl_compressor_set_invalidation(RowCompressor *compressor, Hypertable *ht, Oid chunk_relid)
{
	const Dimension *time_dim = hyperspace_get_open_dimension(ht->space, 0);
	Ensure(time_dim, "Hypertable must have an open dimension");
	AttrNumber attnum = get_attnum(chunk_relid, NameStr(time_dim->fd.column_name));

	compressor->invalidation.hypertable_id = ht->fd.id;
	compressor->invalidation.chunk_relid = chunk_relid;
	compressor->invalidation.invalidation_column_offset = AttrNumberGetAttrOffset(attnum);
	compressor->invalidation.tenant_tracking_enabled =
		continuous_agg_tenant_tracking_enabled(ht->fd.id);
}

void
tsl_compressor_add_slot(RowCompressor *compressor, BulkWriter *bulk_writer, TupleTableSlot *slot)
{
	/*
	 * Record tenant-level invalidation from the uncompressed row before it is
	 * folded into a compressed batch. The batch only retains the time min/max
	 * (used by continuous_agg_invalidate_range at flush), so per-tenant tracking
	 * must happen here while the individual row is still available.
	 */
	if (compressor->invalidation.tenant_tracking_enabled)
	{
		slot_getallattrs(slot);
		continuous_agg_record_tenant_from_slot(compressor->invalidation.hypertable_id,
											   compressor->invalidation.chunk_relid,
											   slot);
	}

	if (compressor->sort_state)
	{
		tuplesort_puttupleslot(compressor->sort_state, slot);
		compressor->tuples_to_sort++;

		if (compressor->tuple_sort_limit &&
			compressor->tuples_to_sort >= compressor->tuple_sort_limit)
		{
			tsl_compressor_flush(compressor, bulk_writer);
		}
	}
	else
	{
		row_compressor_process_ordered_slot(compressor, slot, bulk_writer);
	}
}

void
tsl_compressor_flush(RowCompressor *compressor, BulkWriter *bulk_writer)
{
	if (compressor->sort_state)
	{
		if (compressor->tuples_to_sort)
		{
			tuplesort_performsort(compressor->sort_state);

			if (compressor->needs_analyze_segmentby)
			{
				compressor_apply_segmentby_and_rebuild(compressor, bulk_writer);
			}

			TupleTableSlot *slot =
				MakeTupleTableSlotCompat(compressor->in_desc, &TTSOpsMinimalTuple, 0);
			while (tuplesort_gettupleslot(compressor->sort_state,
										  true /*=forward*/,
										  false /*=copy*/,
										  slot,
										  NULL /*=abbrev*/))
			{
				row_compressor_process_ordered_slot(compressor, slot, bulk_writer);
			}

			if (compressor->rows_compressed_into_current_value > 0)
			{
				row_compressor_flush(compressor, bulk_writer, /* changed_groups = */ false);
			}

			ExecDropSingleTupleTableSlot(slot);
			tuplesort_reset(compressor->sort_state);
			compressor->tuples_to_sort = 0;
		}
	}
	else
	{
		if (compressor->rows_compressed_into_current_value > 0)
		{
			Ensure(!compressor->needs_analyze_segmentby,
				   "trying to analyze segmentby with no sort state");
			row_compressor_flush(compressor, bulk_writer, false);
		}
	}

	Assert(!compressor->needs_analyze_segmentby);
}

void
tsl_compressor_close(RowCompressor *compressor, BulkWriter *bulk_writer)
{
	if (compressor->sort_state)
	{
		tuplesort_end(compressor->sort_state);
	}

	bulk_writer_close(bulk_writer);

	table_close(bulk_writer->out_rel, NoLock);

	row_compressor_close(compressor);
}

/*
 * Determine the segmentby column from tuples in Tuplesortstate in the RowCompressor,
 * then rebuild the compressed chunk and compressor to use it.
 */
static void
compressor_apply_segmentby_and_rebuild(RowCompressor *old_compressor, BulkWriter *old_bulk_writer)
{
	old_compressor->needs_analyze_segmentby = false;
	if (old_compressor->sort_state == NULL || old_compressor->tuples_to_sort == 0)
	{
		return;
	}

	/* The rebuild drops the compressed chunk, so only do it while it is still empty */
	if (RelationGetNumberOfBlocks(old_bulk_writer->out_rel) > 0)
	{
		return;
	}

	Oid old_compressed_relid = RelationGetRelid(old_bulk_writer->out_rel);
	CompressionSettings *settings =
		ts_compression_settings_get_by_compress_relid(old_compressed_relid);
	Chunk *src_chunk = ts_chunk_get_by_relid(settings->fd.relid, true);

	if (settings->fd.segmentby)
	{
		/* Something went wrong, but just throw a warning to not stop workflow */
		elog(WARNING, "trying to apply segmentby when segmentby is not NULL");
		return;
	}

	/* Can happen for partial chunks, but problematic if happening otherwise */
	if (!CheckRelationOidLockedByMe(src_chunk->fd.relid, AccessExclusiveLock, false))
	{
		/* Since the segmentby rebuild is triggered by a DML, expect at least RowExclusiveLock */
		Ensure(CheckRelationOidLockedByMe(src_chunk->fd.relid, RowExclusiveLock, true),
			   "hypertable chunk \"%s\".\"%s\" must have at least a RowExclusiveLock "
			   "to apply segmentby",
			   ts_chunk_get_schema_name(src_chunk),
			   ts_chunk_get_table_name(src_chunk));

		elog(DEBUG1,
			 "chunk \"%s\".\"%s\" does not have AccessExclusiveLock "
			 "but trying to apply segmentby",
			 ts_chunk_get_schema_name(src_chunk),
			 ts_chunk_get_table_name(src_chunk));
	}

	Ensure(CheckRelationOidLockedByMe(old_compressed_relid, AccessExclusiveLock, false),
		   "compressed chunk \"%s\".\"%s\" must have AccessExclusiveLock "
		   "to apply segmentby",
		   get_namespace_name(get_rel_namespace(old_compressed_relid)),
		   get_rel_name(old_compressed_relid));

	settings->fd.segmentby = analyze_and_get_segmentby(settings, old_compressor);

	/* nothing qualified as segmentby */
	if (!settings->fd.segmentby)
	{
		return;
	}

	if (ts_array_length(settings->fd.segmentby) != 1)
	{
		elog(WARNING,
			 "expected exactly one segmentby column, got %d",
			 ts_array_length(settings->fd.segmentby));
		settings->fd.segmentby = NULL;
		return;
	}

	if (ts_array_is_member(settings->fd.orderby,
						   ts_array_get_element_text(settings->fd.segmentby, 1)))
	{
		elog(DEBUG1, "selected segmentby column is also an orderby column, skipping");
		settings->fd.segmentby = NULL;
		return;
	}

	Relation in_rel = table_open(src_chunk->fd.relid, NoLock);

	/* Create before drop. We must update settings first to point to the new chunk. */
	rename_compressed_chunk_for_replacement(old_compressed_relid);
	Oid new_compressed_relid = create_compress_chunk(src_chunk, InvalidOid, false, settings);

	/* Initialize the new bulk writer and compressor against the new compressed relation */
	Relation out_rel = table_open(new_compressed_relid, RowExclusiveLock);

	BulkWriter new_bulk_writer = bulk_writer_build(out_rel, /* insert_options = */ 0);

	RowCompressor new_compressor;
	row_compressor_init(&new_compressor,
						settings,
						RelationGetDescr(in_rel),
						RelationGetDescr(out_rel));

	MemoryContext old_context = MemoryContextSwitchTo(new_compressor.row_compressor_context);
	new_compressor.sort_state = compression_create_tuplesort_state(settings, in_rel, false);
	MemoryContextSwitchTo(old_context);

	new_compressor.tuple_sort_limit = old_compressor->tuple_sort_limit;
	new_compressor.needs_analyze_segmentby = false;
	new_compressor.invalidation = old_compressor->invalidation;

	/* Transfer from old sort state into the new one with segmentby settings */
	TupleTableSlot *slot =
		MakeTupleTableSlotCompat(old_compressor->in_desc, &TTSOpsMinimalTuple, 0);
	while (tuplesort_gettupleslot(old_compressor->sort_state,
								  true /*=forward*/,
								  false /*=copy*/,
								  slot,
								  NULL /*=abbrev*/))
	{
		tuplesort_puttupleslot(new_compressor.sort_state, slot);
		new_compressor.tuples_to_sort++;
	}

	ExecDropSingleTupleTableSlot(slot);

	tsl_compressor_close(old_compressor, old_bulk_writer);

	ts_chunk_drop_by_relid(old_compressed_relid, DROP_RESTRICT, -1);

	tuplesort_performsort(new_compressor.sort_state);

	table_close(in_rel, NoLock);

	*old_bulk_writer = new_bulk_writer;
	*old_compressor = new_compressor;
}

/*
 * Initialize a RowCompressor for compressing tuples
 *
 * When `sort` is true, the compressor will buffer all the tuples in a
 * Tuplesortstate and sort them before flushing to the output relation.
 */
RowCompressor *
tsl_compressor_init(Relation in_rel, BulkWriter **bulk_writer, bool sort, int sort_limit,
					bool created_compressed_chunk)
{
	CompressionSettings *settings = ts_compression_settings_get(in_rel->rd_id);
	if (settings == NULL || !OidIsValid(settings->fd.compress_relid))
	{
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("columnstore settings not found for chunk \"%s\"",
						RelationGetRelationName(in_rel))));
	}
	Relation out_rel = table_open(settings->fd.compress_relid, RowExclusiveLock);
	RowCompressor *compressor = palloc0(sizeof(RowCompressor));
	row_compressor_init(compressor, settings, RelationGetDescr(in_rel), RelationGetDescr(out_rel));

	*bulk_writer = bulk_writer_alloc(out_rel, 0);

	MemoryContext old_context = MemoryContextSwitchTo(compressor->row_compressor_context);

	if (sort)
	{
		/*
		 * Analyze segmentby on first flush if none is configured
		 * and if client is not responsible for sorting (sort = true)
		 */
		compressor->needs_analyze_segmentby = ts_guc_enable_direct_compress_auto_segmentby &&
											  (settings->fd.segmentby == NULL) &&
											  created_compressed_chunk;
		compressor->sort_state =
			compression_create_tuplesort_state(settings,
											   in_rel,
											   /* random_access = */
											   compressor->needs_analyze_segmentby);
		compressor->tuple_sort_limit = sort_limit;
	}

	MemoryContextSwitchTo(old_context);

	ts_compression_settings_free(settings);

	return compressor;
}

/********************
 ** row_compressor **
 ********************/
void
row_compressor_init(RowCompressor *row_compressor, const CompressionSettings *settings,
					const TupleDesc noncompressed_tupdesc, const TupleDesc compressed_tupdesc)
{
	AttrNumber count_metadata_column_num =
		get_attnum(settings->fd.compress_relid, COMPRESSION_COLUMN_METADATA_COUNT_NAME);

	check_compressed_column(compressed_tupdesc,
							count_metadata_column_num,
							COMPRESSION_COLUMN_METADATA_COUNT_NAME,
							INT4OID);

	MemoryContext row_compressor_context = AllocSetContextCreate(CurrentMemoryContext,
																 "row compressor context",
																 ALLOCSET_DEFAULT_SIZES);
	MemoryContext old_context = MemoryContextSwitchTo(row_compressor_context);

	*row_compressor = (RowCompressor){
		.row_compressor_context = row_compressor_context,
		.per_row_ctx = AllocSetContextCreate(row_compressor_context,
											 "compress chunk per-row",
											 ALLOCSET_DEFAULT_SIZES),
		.in_desc = CreateTupleDescCopyConstr(noncompressed_tupdesc),
		.out_desc = CreateTupleDescCopyConstr(compressed_tupdesc),
		.n_input_columns = noncompressed_tupdesc->natts,
		.count_metadata_column_offset = AttrNumberGetAttrOffset(count_metadata_column_num),
		.compressed_values =
			MemoryContextAlloc(row_compressor_context, sizeof(Datum) * compressed_tupdesc->natts),
		.compressed_is_null =
			MemoryContextAlloc(row_compressor_context, sizeof(bool) * compressed_tupdesc->natts),
		.rows_compressed_into_current_value = 0,
		.rowcnt_pre_compression = 0,
		.num_compressed_rows = 0,
		.first_iteration = true,
		.sort_state = NULL,
	};

	memset(row_compressor->compressed_is_null, 1, sizeof(bool) * compressed_tupdesc->natts);

	build_column_map(settings,
					 noncompressed_tupdesc,
					 compressed_tupdesc,
					 &row_compressor->per_column,
					 &row_compressor->uncompressed_col_to_compressed_col,
					 &row_compressor->metadata_builders);

	/* If we have dictionary or array compressors, we have to check compressor size so we don't end
	 * up going over allocation limit */
	row_compressor->needs_fullness_check =
		check_for_limited_size_compressors(row_compressor->per_column,
										   row_compressor->n_input_columns);

	row_compressor->cached_relids.compressed_relid = settings->fd.compress_relid;
	row_compressor->cached_relids.uncompressed_relid = settings->fd.relid;
	ts_stats_compression_acc_init(&row_compressor->observ_acc);
	MemoryContextSwitchTo(old_context);
}

void
row_compressor_append_sorted_rows(RowCompressor *row_compressor, Tuplesortstate *sorted_rel,
								  Relation in_rel, BulkWriter *writer)
{
	TupleTableSlot *slot =
		MakeTupleTableSlotCompat(row_compressor->in_desc, &TTSOpsMinimalTuple, 0);
	int64 nrows_processed = 0;
	int64 report_reltuples;

	report_reltuples = calculate_reltuples_to_report(in_rel->rd_rel->reltuples);

	while (tuplesort_gettupleslot(sorted_rel,
								  true /*=forward*/,
								  false /*=copy*/,
								  slot,
								  NULL /*=abbrev*/))
	{
		row_compressor_process_ordered_slot(row_compressor, slot, writer);
		if ((++nrows_processed % report_reltuples) == 0)
		{
			elog(DEBUG2,
				 "compressed " INT64_FORMAT " rows from \"%s\"",
				 nrows_processed,
				 RelationGetRelationName(in_rel));
		}
	}

	if (row_compressor->rows_compressed_into_current_value > 0)
	{
		row_compressor_flush(row_compressor, writer, true);
	}
	elog(DEBUG1,
		 "finished compressing " INT64_FORMAT " rows from \"%s\"",
		 nrows_processed,
		 RelationGetRelationName(in_rel));

	ExecDropSingleTupleTableSlot(slot);
}

static bool
row_compressor_is_full(RowCompressor *row_compressor, TupleTableSlot *row)
{
	if (row_compressor->rows_compressed_into_current_value >=
		(uint32) ts_guc_compression_batch_size_limit)
	{
		return true;
	}

	if (!ts_guc_compression_enable_compressor_batch_limit)
	{
		return false;
	}

	if (!row_compressor->needs_fullness_check)
	{
		return false;
	}

	/* Check with every column compressor if they can add the next value to current batch */
	int col;
	for (col = 0; col < row_compressor->n_input_columns; col++)
	{
		Compressor *compressor = row_compressor->per_column[col].compressor;
		bool is_null;
		Datum val;

		/* No compressor or the compressor has no check, just skip */
		if (compressor == NULL || compressor->is_full == NULL)
		{
			continue;
		}

		val = slot_getattr(row, AttrOffsetGetAttrNumber(col), &is_null);
		if (!is_null)
		{
			if (compressor->is_full(compressor, val))
			{
				return true;
			}
		}
	}

	return false;
}

void
row_compressor_append_ordered_slot(RowCompressor *row_compressor, TupleTableSlot *slot)
{
	MemoryContext old_ctx;
	slot_getallattrs(slot);
	old_ctx = MemoryContextSwitchTo(row_compressor->per_row_ctx);
	if (row_compressor->first_iteration)
	{
		row_compressor_update_group(row_compressor, slot);
		row_compressor->first_iteration = false;
	}
	bool changed_groups = row_compressor_new_row_is_in_new_group(row_compressor, slot);
	bool compressed_row_is_full = row_compressor_is_full(row_compressor, slot);

	Ensure(!changed_groups, "row is in different group");
	Ensure(!compressed_row_is_full, "batch is full");
	row_compressor_append_row(row_compressor, slot);
	MemoryContextSwitchTo(old_ctx);
}

static void
row_compressor_process_ordered_slot(RowCompressor *row_compressor, TupleTableSlot *slot,
									BulkWriter *writer)
{
	MemoryContext old_ctx;
	slot_getallattrs(slot);
	old_ctx = MemoryContextSwitchTo(row_compressor->per_row_ctx);
	if (row_compressor->first_iteration)
	{
		row_compressor_update_group(row_compressor, slot);
		row_compressor->first_iteration = false;
	}
	bool changed_groups = row_compressor_new_row_is_in_new_group(row_compressor, slot);
	bool compressed_row_is_full = row_compressor_is_full(row_compressor, slot);
	if (compressed_row_is_full || changed_groups)
	{
		if (row_compressor->rows_compressed_into_current_value > 0)
		{
			row_compressor_flush(row_compressor, writer, changed_groups);
		}
		if (changed_groups)
		{
			row_compressor_update_group(row_compressor, slot);
		}
	}

	row_compressor_append_row(row_compressor, slot);
	MemoryContextSwitchTo(old_ctx);
}

static void
row_compressor_update_group(RowCompressor *row_compressor, TupleTableSlot *row)
{
	int col;
	/* save original memory context */
	const MemoryContext oldcontext = CurrentMemoryContext;

	Assert(row_compressor->rows_compressed_into_current_value == 0);
	Assert(row_compressor->n_input_columns <= row->tts_nvalid);

	MemoryContextSwitchTo(row_compressor->per_row_ctx->parent);
	for (col = 0; col < row_compressor->n_input_columns; col++)
	{
		PerColumn *column = &row_compressor->per_column[col];
		Datum val;
		bool is_null;

		if (column->segment_info == NULL)
		{
			continue;
		}

		Assert(column->compressor == NULL);

		/* Performance Improvement: We should just use array access here; everything is guaranteed
		   to be fetched */
		val = slot_getattr(row, AttrOffsetGetAttrNumber(col), &is_null);
		segment_info_update(column->segment_info, val, is_null);
	}
	/* switch to original memory context */
	MemoryContextSwitchTo(oldcontext);
}

static bool
row_compressor_new_row_is_in_new_group(RowCompressor *row_compressor, TupleTableSlot *row)
{
	int col;
	for (col = 0; col < row_compressor->n_input_columns; col++)
	{
		PerColumn *column = &row_compressor->per_column[col];
		Datum datum = CharGetDatum(0);
		bool is_null;

		if (column->segment_info == NULL)
		{
			continue;
		}

		Assert(column->compressor == NULL);

		datum = slot_getattr(row, AttrOffsetGetAttrNumber(col), &is_null);

		if (!segment_info_datum_is_in_group(column->segment_info, datum, is_null))
		{
			return true;
		}
	}

	return false;
}

void
row_compressor_append_row(RowCompressor *row_compressor, TupleTableSlot *row)
{
	int col;
	for (col = 0; col < row_compressor->n_input_columns; col++)
	{
		Compressor *compressor = row_compressor->per_column[col].compressor;
		bool is_null;
		Datum val;

		/* if there is no compressor, this must be a segmenter, so just skip */
		if (compressor == NULL)
		{
			continue;
		}

		/* Performance Improvement: Since we call getallatts at the beginning, slot_getattr is
		 * useless overhead here, and we should just access the array directly.
		 */
		val = slot_getattr(row, AttrOffsetGetAttrNumber(col), &is_null);
		if (is_null)
		{
			compressor->append_null(compressor);
		}
		else
		{
			compressor->append_val(compressor, val);
		}
	}

	ListCell *lc;
	foreach (lc, row_compressor->metadata_builders)
	{
		BatchMetadataBuilder *builder = lfirst(lc);
		builder->update_row(builder, row);
	}

	row_compressor->rows_compressed_into_current_value += 1;
}

HeapTuple
row_compressor_build_tuple(RowCompressor *row_compressor)
{
	MemoryContext old_cxt = MemoryContextSwitchTo(row_compressor->per_row_ctx);

	for (int col = 0; col < row_compressor->n_input_columns; col++)
	{
		PerColumn *column = &row_compressor->per_column[col];
		Compressor *compressor;
		int16 compressed_col;
		if (column->compressor == NULL && column->segment_info == NULL)
		{
			continue;
		}

		compressor = column->compressor;
		compressed_col = row_compressor->uncompressed_col_to_compressed_col[col];

		Assert(compressed_col >= 0);

		if (compressor != NULL)
		{
			void *compressed_data;
			Assert(column->segment_info == NULL);

			compressed_data = compressor->finish(compressor);
			if (compressed_data == NULL)
			{
				if (ts_guc_enable_null_compression &&
					row_compressor->rows_compressed_into_current_value > 0)
				{
					compressed_data = null_compressor_get_dummy_block();
				}
			}
			row_compressor->compressed_is_null[compressed_col] = compressed_data == NULL;

			if (compressed_data != NULL)
			{
				row_compressor->compressed_values[compressed_col] =
					PointerGetDatum(compressed_data);

				ts_stats_compression_acc_column(&row_compressor->observ_acc,
												VARSIZE_ANY_EXHDR(compressed_data));
			}
		}
		else if (column->segment_info != NULL)
		{
			row_compressor->compressed_values[compressed_col] = column->segment_info->val;
			row_compressor->compressed_is_null[compressed_col] = column->segment_info->is_null;
		}
	}

	ListCell *lc;
	foreach (lc, row_compressor->metadata_builders)
	{
		BatchMetadataBuilder *builder = (BatchMetadataBuilder *) lfirst(lc);
		builder->insert_to_compressed_row(builder,
										  row_compressor->compressed_values,
										  row_compressor->compressed_is_null);
	}

	row_compressor->compressed_values[row_compressor->count_metadata_column_offset] =
		Int32GetDatum(row_compressor->rows_compressed_into_current_value);
	row_compressor->compressed_is_null[row_compressor->count_metadata_column_offset] = false;

	MemoryContextSwitchTo(old_cxt);

	/* Build the tuple on the callers memory context */
	return heap_form_tuple(row_compressor->out_desc,
						   row_compressor->compressed_values,
						   row_compressor->compressed_is_null);
}

void
row_compressor_clear_batch(RowCompressor *row_compressor, bool changed_groups)
{
	MemoryContext old_cxt = MemoryContextSwitchTo(row_compressor->per_row_ctx);

	/* free the compressed values now that we're done with them (the old compressor is freed in
	 * finish()) */
	for (int col = 0; col < row_compressor->n_input_columns; col++)
	{
		PerColumn *column = &row_compressor->per_column[col];
		int16 compressed_col;
		if (column->compressor == NULL && column->segment_info == NULL)
		{
			continue;
		}

		compressed_col = row_compressor->uncompressed_col_to_compressed_col[col];
		Assert(compressed_col >= 0);
		if (row_compressor->compressed_is_null[compressed_col])
		{
			continue;
		}

		/* don't free the segment-bys if we've overflowed the row, we still need them */
		if (column->segment_info != NULL && !changed_groups)
		{
			continue;
		}

		if (column->compressor != NULL || !column->segment_info->typ_by_val)
		{
			pfree(DatumGetPointer(row_compressor->compressed_values[compressed_col]));
		}

		row_compressor->compressed_values[compressed_col] = 0;
		row_compressor->compressed_is_null[compressed_col] = true;
	}

	ListCell *lc;
	foreach (lc, row_compressor->metadata_builders)
	{
		BatchMetadataBuilder *builder = (BatchMetadataBuilder *) lfirst(lc);
		builder->reset(builder,
					   row_compressor->compressed_values,
					   row_compressor->compressed_is_null);
	}

	row_compressor->rowcnt_pre_compression += row_compressor->rows_compressed_into_current_value;
	row_compressor->num_compressed_rows++;
	row_compressor->rows_compressed_into_current_value = 0;

	MemoryContextSwitchTo(old_cxt);
	MemoryContextReset(row_compressor->per_row_ctx);
}

static void
row_compressor_flush(RowCompressor *row_compressor, BulkWriter *writer, bool changed_groups)
{
	HeapTuple compressed_tuple = row_compressor_build_tuple(row_compressor);
	MemoryContext old_cxt = MemoryContextSwitchTo(row_compressor->per_row_ctx);

	/* invalidate continuous aggregate range */
	if (row_compressor->invalidation.hypertable_id != 0)
	{
		InvalidationSettings *settings = &row_compressor->invalidation;
		int16 dim_offset = settings->invalidation_column_offset;
		AttrNumber dim_attnum = AttrOffsetGetAttrNumber(dim_offset);

		BatchMetadataBuilderMinMax *minmax_builder = NULL;
		ListCell *lc;
		foreach (lc, row_compressor->metadata_builders)
		{
			BatchMetadataBuilder *builder = (BatchMetadataBuilder *) lfirst(lc);
			if (builder->builder_type == METADATA_BUILDER_MINMAX)
			{
				BatchMetadataBuilderMinMax *mm = (BatchMetadataBuilderMinMax *) builder;
				if (mm->attnum == dim_attnum)
				{
					minmax_builder = mm;
					break;
				}
			}
		}

		Datum min;
		Datum max;
		Oid type_oid;
		if (minmax_builder != NULL)
		{
			min = row_compressor->compressed_values[minmax_builder->min_metadata_attr_offset];
			max = row_compressor->compressed_values[minmax_builder->max_metadata_attr_offset];
			type_oid = minmax_builder->type_oid;
		}
		else
		{
			/*
			 * No minmax sparse index for the cagg invalidation column means it
			 * is configured as segmentby. Every row in the batch shares the
			 * same segmentby value, so use it as both bounds.
			 */
			PerColumn *dim_column = &row_compressor->per_column[dim_offset];
			Ensure(dim_column->compressor == NULL && dim_column->segment_info != NULL,
				   "cagg invalidation column has no minmax builder and is not segmentby");
			Ensure(!dim_column->segment_info->is_null, "cagg invalidation column is NULL");
			int16 compressed_col = row_compressor->uncompressed_col_to_compressed_col[dim_offset];
			min = max = row_compressor->compressed_values[compressed_col];
			type_oid = TupleDescAttr(row_compressor->in_desc, dim_offset)->atttypid;
		}
		int64 start = ts_time_value_to_internal(min, type_oid);
		int64 end = ts_time_value_to_internal(max, type_oid);
		/* tsl_compressor_add_slot recorded each input row's tenant on the way in,
		 * so this range has full tenant coverage. */
		continuous_agg_invalidate_range(settings->hypertable_id,
										settings->chunk_relid,
										start,
										end,
										false /* tenants_unknown */);
	}

	Assert(writer->bistate != NULL);
	if (writer->use_custom_toaster)
	{
		compression_heap_insert(writer, compressed_tuple);
	}
	else
	{
		heap_insert(writer->out_rel,
					compressed_tuple,
					writer->mycid,
					writer->insert_options,
					writer->bistate);
	}
	if (writer->indexstate->ri_NumIndices > 0)
	{
		ts_catalog_index_insert(writer->indexstate, compressed_tuple);
	}

	heap_freetuple(compressed_tuple);

	if (row_compressor->on_flush)
	{
		row_compressor->on_flush(row_compressor,
								 row_compressor->rows_compressed_into_current_value);
	}

	ts_stats_compression_acc_batch(&row_compressor->observ_acc,
								   row_compressor->rows_compressed_into_current_value);

	MemoryContextSwitchTo(old_cxt);
	row_compressor_clear_batch(row_compressor, changed_groups);
}

void
row_compressor_reset(RowCompressor *row_compressor)
{
	row_compressor->first_iteration = true;
}

void
row_compressor_close(RowCompressor *row_compressor)
{
	/* Flush the observability data */
	ts_stats_chunk_record_compression(row_compressor->cached_relids, &row_compressor->observ_acc);

	pfree(row_compressor->compressed_is_null);
	pfree(row_compressor->compressed_values);
	pfree(row_compressor->per_column);
	pfree(row_compressor->uncompressed_col_to_compressed_col);
	FreeTupleDesc(row_compressor->out_desc);

	MemoryContextDelete(row_compressor->row_compressor_context);
}

/******************
 ** segment_info **
 ******************/

SegmentInfo *
segment_info_new(Form_pg_attribute column_attr)
{
	TypeCacheEntry *tce = lookup_type_cache(column_attr->atttypid, TYPECACHE_EQ_OPR_FINFO);

	if (!OidIsValid(tce->eq_opr_finfo.fn_oid))
	{
		elog(ERROR, "no equality function for column \"%s\"", NameStr(column_attr->attname));
	}

	SegmentInfo *segment_info = palloc(sizeof(*segment_info));

	*segment_info = (SegmentInfo){
		.attnum = column_attr->attnum,
		.attname = pstrdup(NameStr(column_attr->attname)),
		.typlen = column_attr->attlen,
		.typ_by_val = column_attr->attbyval,
	};

	fmgr_info_cxt(tce->eq_opr_finfo.fn_oid, &segment_info->eq_fn, CurrentMemoryContext);

	segment_info->eq_fcinfo = HEAP_FCINFO(2);
	segment_info->collation = column_attr->attcollation;
	InitFunctionCallInfoData(*segment_info->eq_fcinfo,
							 &segment_info->eq_fn /*=Flinfo*/,
							 2 /*=Nargs*/,
							 column_attr->attcollation /*=Collation*/,
							 NULL, /*=Context*/
							 NULL  /*=ResultInfo*/
	);

	return segment_info;
}

void
segment_info_update(SegmentInfo *segment_info, Datum val, bool is_null)
{
	segment_info->is_null = is_null;
	if (is_null)
	{
		segment_info->val = 0;
	}
	else
	{
		segment_info->val = datumCopy(val, segment_info->typ_by_val, segment_info->typlen);
	}
}

bool
segment_info_datum_is_in_group(SegmentInfo *segment_info, Datum datum, bool is_null)
{
	Datum data_is_eq;
	FunctionCallInfo eq_fcinfo;
	/* if one of the datums is null and the other isn't, we must be in a new group */
	if (segment_info->is_null != is_null)
	{
		return false;
	}

	/* they're both null */
	if (segment_info->is_null)
	{
		return true;
	}

	/* neither is null, call the eq function */
	eq_fcinfo = segment_info->eq_fcinfo;

	FC_SET_ARG(eq_fcinfo, 0, segment_info->val);
	FC_SET_ARG(eq_fcinfo, 1, datum);

	data_is_eq = FunctionCallInvoke(eq_fcinfo);

	if (eq_fcinfo->isnull)
	{
		return false;
	}

	return DatumGetBool(data_is_eq);
}

/*
 * Build a map from compressed attribute numbers to non-compressed attribute
 * numbers.
 */
static AttrMap *
build_decompress_attrmap(const TupleDesc noncompressed_desc, const TupleDesc compressed_desc,
						 AttrNumber *count_meta_attnum)
{
	AttrMap *attrMap;
	int outnatts;
	int innatts;
	int i;
	int nextindesc = -1;

	outnatts = compressed_desc->natts;
	innatts = noncompressed_desc->natts;

	attrMap = make_attrmap(outnatts);
	for (i = 0; i < outnatts; i++)
	{
		Form_pg_attribute outatt = TupleDescAttr(compressed_desc, i);
		char *attname;
		int j;

		if (outatt->attisdropped)
		{
			continue;
		}

		attname = NameStr(outatt->attname);

		if (strcmp(attname, COMPRESSION_COLUMN_METADATA_COUNT_NAME) == 0)
		{
			*count_meta_attnum = outatt->attnum;
			/* No point in mapping this attribute since meta columns are not
			 * present in the non-compressed relation and will not be found
			 * below anyway. */
			continue;
		}
		else if (strncmp(attname,
						 COMPRESSION_COLUMN_METADATA_PREFIX,
						 strlen(COMPRESSION_COLUMN_METADATA_PREFIX)) == 0)
		{
			/* We can skip other meta attributes as well */
			continue;
		}

		for (j = 0; j < innatts; j++)
		{
			Form_pg_attribute inatt;

			nextindesc++;
			if (nextindesc >= innatts)
			{
				nextindesc = 0;
			}

			inatt = TupleDescAttr(noncompressed_desc, nextindesc);
			if (inatt->attisdropped)
			{
				continue;
			}
			if (strcmp(attname, NameStr(inatt->attname)) == 0)
			{
				attrMap->attnums[i] = inatt->attnum;
				break;
			}
		}
	}
	return attrMap;
}

BulkWriter
bulk_writer_build(Relation out_rel, int insert_options)
{
	BulkWriter writer = {
		.out_rel = out_rel,
		.mycid = GetCurrentCommandId(true),
		.estate = CreateExecutorState(),
		.insert_options = insert_options,
		/*
		 * The forked toast writer only works on the versions listed for
		 * COMPRESSION_TOASTER_SUPPORTED, and without logical replication,
		 * due to compatibility issues.
		 */
		.use_custom_toaster =
			COMPRESSION_TOASTER_SUPPORTED && ts_guc_use_custom_toaster && !XLogLogicalInfoActive(),
	};

	MemoryContext oldcxt = MemoryContextSwitchTo(writer.estate->es_query_cxt);
	writer.indexstate = CatalogOpenIndexes(out_rel);
	writer.bistate = GetBulkInsertState();
	MemoryContextSwitchTo(oldcxt);

	return writer;
}

BulkWriter *
bulk_writer_alloc(Relation out_rel, int insert_options)
{
	BulkWriter *writer = palloc(sizeof(BulkWriter));
	*writer = bulk_writer_build(out_rel, insert_options);
	return writer;
}

void
bulk_writer_close(BulkWriter *writer)
{
	FreeBulkInsertState(writer->bistate);
	if (writer->indexstate)
	{
		CatalogCloseIndexes(writer->indexstate);
	}
	compression_toast_writer_close(writer);
	FreeExecutorState(writer->estate);
}

/**********************
 ** decompress_chunk **
 **********************/

RowDecompressor
build_decompressor(const TupleDesc in_desc, const TupleDesc out_desc, Oid in_oid, Oid out_oid)
{
	MemoryContext row_decompressor_context = AllocSetContextCreate(CurrentMemoryContext,
																   "row decompressor context",
																   ALLOCSET_DEFAULT_SIZES);
	MemoryContext old_context = MemoryContextSwitchTo(row_decompressor_context);

	AttrNumber count_meta_attnum = InvalidAttrNumber;
	AttrMap *attrmap = build_decompress_attrmap(out_desc, in_desc, &count_meta_attnum);

	check_compressed_column(in_desc,
							count_meta_attnum,
							COMPRESSION_COLUMN_METADATA_COUNT_NAME,
							INT4OID);

	/*
	 * Use a value that is lower than the typical target batch size, so that we
	 * properly test the reallocation logic.
	 */
	const int default_allocated_slots = 300;

	RowDecompressor decompressor = {
		.row_decompressor_context = row_decompressor_context,
		.count_compressed_attindex = AttrNumberGetAttrOffset(count_meta_attnum),
		.in_desc = CreateTupleDescCopyConstr(in_desc),
		.out_desc = CreateTupleDescCopyConstr(out_desc),
		.compressed_datums = palloc(sizeof(Datum) * in_desc->natts),
		.compressed_is_nulls = palloc(sizeof(bool) * in_desc->natts),

		/* cache memory used to store the decompressed datums/is_null for form_tuple */
		.decompressed_datums = palloc(sizeof(Datum) * out_desc->natts),
		.decompressed_is_nulls = palloc(sizeof(bool) * out_desc->natts),
		.per_compressed_row_ctx = AllocSetContextCreate(row_decompressor_context,
														"decompress chunk per-compressed row",
														ALLOCSET_DEFAULT_SIZES),
		.decompressed_slots = (TupleTableSlot **) palloc0(sizeof(void *) * default_allocated_slots),
		.decompressed_slots_capacity = default_allocated_slots,
		.attrmap = attrmap,
	};

	create_per_compressed_column(&decompressor);

	/*
	 * We need to make sure decompressed_is_nulls is in a defined state. While this
	 * will get written for normal columns it will not get written for dropped columns
	 * since dropped columns don't exist in the compressed chunk so we initialize
	 * with true here.
	 */
	memset(decompressor.decompressed_is_nulls, true, out_desc->natts);

	detoaster_init(&decompressor.detoaster, row_decompressor_context);

	/*
	 * Use CMD_UTILITY to avoid squashing chunk stats while recompressing
	 * or compacting a chunk.
	 */
	row_decompressor_init_stats(&decompressor, in_oid, out_oid, CMD_UTILITY);

	MemoryContextSwitchTo(old_context);
	return decompressor;
}

void
row_decompressor_init_stats(RowDecompressor *decompressor, Oid compressed_relid,
							Oid uncompressed_relid, CmdType cmd_type)
{
	memset(&decompressor->observ_counters, 0, sizeof(decompressor->observ_counters));
	decompressor->cached_relids.compressed_relid = compressed_relid;
	decompressor->cached_relids.uncompressed_relid = uncompressed_relid;
	decompressor->cmd_type = cmd_type;
}

static void
row_decompressor_reset(RowDecompressor *decompressor)
{
	MemoryContextReset(decompressor->per_compressed_row_ctx);

	for (int i = 0; i < decompressor->in_desc->natts; i++)
	{
		CompressedColumnValues *column_values = &decompressor->column_values[i];
		column_values->decompression_type = DT_Invalid;
		column_values->arrow = NULL;
		column_values->by_ref_output_storage = NULL;
		for (int j = 0; j < 4; j++)
		{
			column_values->storage.buffers[j] = NULL;
		}
	}
	decompressor->batches_decompressed = 0;
	decompressor->tuples_decompressed = 0;
}

void
row_decompressor_set_compressed_tuple(RowDecompressor *decompressor, HeapTuple compressed_tuple)
{
	row_decompressor_reset(decompressor);
	heap_deform_tuple(compressed_tuple,
					  decompressor->in_desc,
					  decompressor->compressed_datums,
					  decompressor->compressed_is_nulls);
	decompressor->current_batch_row_count = batch_row_count(decompressor);
}

void
row_decompressor_flush_stats(RowDecompressor *decompressor)
{
	/* Flush the observability data */
	ts_stats_chunk_record_cmd(decompressor->cached_relids,
							  decompressor->cmd_type,
							  &decompressor->observ_counters);
	/* Reset the cached relids */
	decompressor->cached_relids.compressed_relid = InvalidOid;
	decompressor->cached_relids.uncompressed_relid = InvalidOid;
}

void
row_decompressor_close(RowDecompressor *decompressor)
{
	row_decompressor_flush_stats(decompressor);
	detoaster_close(&decompressor->detoaster);
	MemoryContextDelete(decompressor->row_decompressor_context);
}

void
decompress_chunk(Oid in_table, Oid out_table)
{
	/*
	 * Locks are taken in the order uncompressed table then compressed table
	 * for consistency with compress_chunk.
	 * We are _just_ INSERTing into the out_table so in principle we could take
	 * a RowExclusive lock, and let other operations read and write this table
	 * as we work. However, we currently compress each table as a oneshot, so
	 * we're taking the stricter lock to prevent accidents.
	 * We want to prevent other decompressors from decompressing this table,
	 * and we want to prevent INSERTs or UPDATEs which could mess up our decompression.
	 * We may as well allow readers to keep reading the compressed data while
	 * we are decompressing, so we only take an ExclusiveLock instead of AccessExclusive.
	 */
	Relation out_rel = table_open(out_table, ExclusiveLock);
	Relation in_rel = table_open(in_table, ExclusiveLock);
	int64 nrows_processed = 0;

	PushActiveSnapshot(GetLatestSnapshot());
	BulkWriter writer = bulk_writer_build(out_rel, 0);
	RowDecompressor decompressor = build_decompressor(RelationGetDescr(in_rel),
													  RelationGetDescr(out_rel),
													  RelationGetRelid(in_rel),
													  RelationGetRelid(out_rel));
	TupleTableSlot *slot = table_slot_create(in_rel, NULL);
	TableScanDesc scan = table_beginscan_compat(in_rel, GetActiveSnapshot(), 0, (ScanKey) NULL, 0);
	int64 report_reltuples = calculate_reltuples_to_report(in_rel->rd_rel->reltuples);

	while (table_scan_getnextslot(scan, ForwardScanDirection, slot))
	{
		bool should_free;
		HeapTuple tuple = ExecFetchSlotHeapTuple(slot, false, &should_free);

		row_decompressor_set_compressed_tuple(&decompressor, tuple);

		if (should_free)
		{
			heap_freetuple(tuple);
		}

		row_decompressor_decompress_row_to_table(&decompressor, &writer);

		if ((++nrows_processed % report_reltuples) == 0)
		{
			elog(DEBUG2,
				 "decompressed " INT64_FORMAT " rows from \"%s\"",
				 nrows_processed,
				 RelationGetRelationName(in_rel));
		}
	}

	elog(DEBUG1,
		 "finished decompressing " INT64_FORMAT " rows from \"%s\"",
		 nrows_processed,
		 RelationGetRelationName(in_rel));
	table_endscan(scan);
	ExecDropSingleTupleTableSlot(slot);
	row_decompressor_close(&decompressor);
	bulk_writer_close(&writer);

	table_close(out_rel, NoLock);
	table_close(in_rel, NoLock);

	PopActiveSnapshot();
}

static void
create_per_compressed_column(RowDecompressor *decompressor)
{
	Oid compressed_data_type_oid = ts_custom_type_cache_get(CUSTOM_TYPE_COMPRESSED_DATA)->type_oid;
	Assert(OidIsValid(compressed_data_type_oid));

	decompressor->per_compressed_cols =
		palloc(sizeof(*decompressor->per_compressed_cols) * decompressor->in_desc->natts);
	decompressor->column_values =
		palloc0(sizeof(*decompressor->column_values) * decompressor->in_desc->natts);

	Assert(OidIsValid(compressed_data_type_oid));

	Bitmapset *mapped = NULL;
	for (int col = 0; col < decompressor->in_desc->natts; col++)
	{
		Oid decompressed_type;
		bool is_compressed;
		int16 decompressed_column_offset;
		PerCompressedColumn *per_compressed_col = &decompressor->per_compressed_cols[col];
		Form_pg_attribute compressed_attr = TupleDescAttr(decompressor->in_desc, col);
		char *col_name = NameStr(compressed_attr->attname);

		/* find the mapping from compressed column to uncompressed column, setting
		 * the index of columns that don't have an uncompressed version
		 * (such as metadata) to -1
		 * Assumption: column names are the same on compressed and
		 *       uncompressed chunk.
		 */
		AttrNumber decompressed_colnum = decompressor->attrmap->attnums[col];

		if (!AttributeNumberIsValid(decompressed_colnum))
		{
			*per_compressed_col = (PerCompressedColumn){
				.decompressed_column_offset = -1,
			};
			continue;
		}

		decompressed_column_offset = AttrNumberGetAttrOffset(decompressed_colnum);
		if (bms_is_member(decompressed_column_offset, mapped))
		{
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("more than one compressed column maps to decompressed column \"%s\"",
							col_name)));
		}
		else
		{
			mapped = bms_add_member(mapped, decompressed_column_offset);
		}

		decompressed_type =
			TupleDescAttr(decompressor->out_desc, decompressed_column_offset)->atttypid;

		/* determine if the data is compressed or not */
		is_compressed = compressed_attr->atttypid == compressed_data_type_oid;
		if (!is_compressed && compressed_attr->atttypid != decompressed_type)
		{
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("compressed table type '%s' does not match decompressed "
							"table type '%s' for segment-by column \"%s\"",
							format_type_be(compressed_attr->atttypid),
							format_type_be(decompressed_type),
							col_name)));
		}

		*per_compressed_col = (PerCompressedColumn){
			.decompressed_column_offset = decompressed_column_offset,
			.is_compressed = is_compressed,
			.decompressed_type = decompressed_type,
		};

		decompressor->column_values[col].output_value =
			&decompressor->decompressed_datums[decompressed_column_offset];
		decompressor->column_values[col].output_isnull =
			&decompressor->decompressed_is_nulls[decompressed_column_offset];
	}
}

/*
 * Read the row count of the current batch from the count metadata column.
 */
static int
batch_row_count(RowDecompressor *decompressor)
{
	const int count_attindex = decompressor->count_compressed_attindex;
	CheckCompressedData(!decompressor->compressed_is_nulls[count_attindex]);
	const int n_batch_rows = DatumGetInt32(decompressor->compressed_datums[count_attindex]);
	CheckCompressedData(n_batch_rows > 0);
	CheckCompressedData(n_batch_rows <= GLOBAL_MAX_ROWS_PER_COMPRESSION);
	return n_batch_rows;
}

/*
 * Set up the decompression of one compressed column of the current batch,
 * unless that already happened for this batch.
 *
 * The 'use_bulk' argument is true if the caller wants to use bulk decompression
 * but the actual use of bulk decompression depends on the column's compression
 * algorithm and type.
 *
 * The resulting CompressedColumnValues will be set up such that we use the right
 * decompression method for the column, either bulk or iterator.
 */
static void
init_column(RowDecompressor *decompressor, int input_column, bool use_bulk)
{
	PerCompressedColumn *column_info = &decompressor->per_compressed_cols[input_column];
	CompressedColumnValues *column_values = &decompressor->column_values[input_column];
	const int output_index = column_info->decompressed_column_offset;

	Assert(column_info->is_compressed);
	Assert(!decompressor->compressed_is_nulls[input_column]);

	if (column_values->decompression_type != DT_Invalid)
	{
		return;
	}

	/*
	 * Detoast the compressed column if needed.
	 *
	 * If we have iterator columns, the iterator might need to be initialized
	 * twice: first time when we're checking if the batch passes the filters for
	 * decompression, and second time when we're actually decompressing it. We
	 * want to avoid detoasting the compressed value twice in this case, so save
	 * it in the decompressor as well.
	 */
	Datum compressed_datum = decompressor->compressed_datums[input_column];
	if (VARATT_IS_EXTENDED(DatumGetPointer(compressed_datum)))
	{
		compressed_datum = PointerGetDatum(
			detoaster_detoast_attr_copy((struct varlena *) DatumGetPointer(compressed_datum),
										&decompressor->detoaster,
										decompressor->per_compressed_row_ctx));
		decompressor->compressed_datums[input_column] = compressed_datum;
		Assert(!VARATT_IS_EXTENDED(DatumGetPointer(compressed_datum)));
	}

	const CompressedDataHeader *header = (const CompressedDataHeader *) compressed_datum;

	/* Special compression block with the NULL compression algorithm, tells
	 * that all values in the compressed block are NULLs. */
	if (header->compression_algorithm == COMPRESSION_ALGORITHM_NULL)
	{
		decompressor->decompressed_is_nulls[output_index] = true;
		column_values->decompression_type = DT_Scalar;
		return;
	}

	DecompressAllFunction decompress_all = NULL;
	if (use_bulk)
	{
		decompress_all = tsl_get_decompress_all_function(header->compression_algorithm,
														 column_info->decompressed_type);
	}

	if (decompress_all == NULL)
	{
		column_values->decompression_type = DT_Iterator;
		column_values->storage.iterator =
			definitions[header->compression_algorithm]
				.iterator_init_forward(PointerGetDatum(header), column_info->decompressed_type);
		return;
	}

	if (decompressor->bulk_decompression_context == NULL)
	{
		decompressor->bulk_decompression_context =
			create_bulk_decompression_mctx(decompressor->row_decompressor_context);
	}

	MemoryContext old_ctx = MemoryContextSwitchTo(decompressor->bulk_decompression_context);
	ArrowArray *arrow = decompress_all(PointerGetDatum(header),
									   column_info->decompressed_type,
									   decompressor->per_compressed_row_ctx);
	MemoryContextSwitchTo(old_ctx);
	MemoryContextReset(decompressor->bulk_decompression_context);

	/* the length of the column must agree with the count metadata column */
	CheckCompressedData(arrow->length == decompressor->current_batch_row_count);

	compressed_column_values_from_arrow(column_values,
										arrow,
										column_info->decompressed_type,
										TupleDescAttr(decompressor->out_desc, output_index)->attlen,
										decompressor->per_compressed_row_ctx);
}

/* initialize the decompression of the current batch, and selectively
 * decompress the columns specified in attnos. segmentby columns are
 * always initialized, the compressed columns not in attnos read as NULL.
 *
 * bulk decompressed columns initialized earlier are kept and iterators
 * are invalidated.
 */
void
row_decompressor_init_batch(RowDecompressor *decompressor, AttrNumber *attnos, int num_attnos)
{
	for (int input_column = 0; input_column < decompressor->in_desc->natts; input_column++)
	{
		PerCompressedColumn *column_info = &decompressor->per_compressed_cols[input_column];
		CompressedColumnValues *column_values = &decompressor->column_values[input_column];
		const int output_index = column_info->decompressed_column_offset;

		/* Metadata column. */
		if (output_index < 0)
		{
			continue;
		}

		/* Segmentby column. */
		if (!column_info->is_compressed)
		{
			decompressor->decompressed_datums[output_index] =
				decompressor->compressed_datums[input_column];
			decompressor->decompressed_is_nulls[output_index] =
				decompressor->compressed_is_nulls[input_column];
			continue;
		}

		/* Compressed column with default value. */
		if (decompressor->compressed_is_nulls[input_column])
		{
			decompressor->decompressed_datums[output_index] =
				getmissingattr(decompressor->out_desc,
							   output_index + 1,
							   &decompressor->decompressed_is_nulls[output_index]);

			continue;
		}

		if (column_values->decompression_type == DT_Iterator)
		{
			column_values->decompression_type = DT_Invalid;
			column_values->storage.iterator = NULL;
		}

		/* Only initialize required columns if specified. */
		bool found = num_attnos == 0;
		for (int i = 0; i < num_attnos; i++)
		{
			if (output_index == AttrNumberGetAttrOffset(attnos[i]))
			{
				found = true;
				break;
			}
		}

		if (!found)
		{
			decompressor->decompressed_is_nulls[output_index] = true;
			continue;
		}

		/* for variable length types we cannot use bulk decompression because it is
		 * much slower than the iterator decompression. the reason is that the resulting
		 * arrow array needs to have proper varlena headers for the Datum entries and
		 * this requires an extra copy which makes the bulk decompression much slower.
		 */
		bool is_variable_length = TupleDescAttr(decompressor->out_desc, output_index)->attlen == -1;
		init_column(decompressor,
					input_column,
					ts_guc_enable_bulk_decompression && !is_variable_length);
	}
}

/*
 * convert one row of the current batch into decompressed_datums and
 * decompressed_is_nulls. Columns that are not set up for this batch are
 * skipped.
 */
static void
decompress_row(RowDecompressor *decompressor, int row)
{
	for (int i = 0; i < decompressor->in_desc->natts; i++)
	{
		CompressedColumnValues *column_values = &decompressor->column_values[i];

		if (column_values->decompression_type == DT_Invalid)
		{
			continue;
		}
		compressed_columns_to_postgres_data(column_values, 1, row);
	}
}

/*
 * Decompresses the current compressed batch into decompressed_slots, and returns
 * the number of rows in batch. With a list of attnos only those columns are
 * decompressed, and the other columns of the rows are NULL.
 */
int
decompress_batch(RowDecompressor *decompressor, AttrNumber *attnos, int num_attnos)
{
	MemoryContext old_ctx = MemoryContextSwitchTo(decompressor->per_compressed_row_ctx);

	/* initialize all columns that have not been initialized for this batch yet */
	row_decompressor_init_batch(decompressor, attnos, num_attnos);

	const int n_batch_rows = decompressor->current_batch_row_count;

	/*
	 * Ensure decompressed_slots array is large enough for this batch.
	 */
	if (n_batch_rows > decompressor->decompressed_slots_capacity)
	{
		int new_capacity = decompressor->decompressed_slots_capacity * 2;

		if (new_capacity > GLOBAL_MAX_ROWS_PER_COMPRESSION)
		{
			new_capacity = GLOBAL_MAX_ROWS_PER_COMPRESSION;
		}

		if (new_capacity < n_batch_rows)
		{
			new_capacity = n_batch_rows;
		}

		Assert(new_capacity <= GLOBAL_MAX_ROWS_PER_COMPRESSION);

		MemoryContextSwitchTo(old_ctx);
		decompressor->decompressed_slots =
			(TupleTableSlot **) repalloc(decompressor->decompressed_slots,
										 sizeof(void *) * new_capacity);
		memset(decompressor->decompressed_slots + decompressor->decompressed_slots_capacity,
			   0,
			   sizeof(void *) * (new_capacity - decompressor->decompressed_slots_capacity));
		decompressor->decompressed_slots_capacity = new_capacity;
		MemoryContextSwitchTo(decompressor->per_compressed_row_ctx);
	}

	/*
	 * Decompress all compressed columns for each row of the batch.
	 */
	for (int current_row = 0; current_row < n_batch_rows; current_row++)
	{
		decompress_row(decompressor, current_row);

		/*
		 * Form the heap tuple for this decompressed rows and save it for later
		 * processing.
		 */
		if (decompressor->decompressed_slots[current_row] == NULL)
		{
			MemoryContextSwitchTo(decompressor->row_decompressor_context);
			decompressor->decompressed_slots[current_row] =
				MakeSingleTupleTableSlot(decompressor->out_desc, &TTSOpsHeapTuple);
			MemoryContextSwitchTo(decompressor->per_compressed_row_ctx);
		}
		else
		{
			ExecClearTuple(decompressor->decompressed_slots[current_row]);
		}

		TupleTableSlot *decompressed_slot = decompressor->decompressed_slots[current_row];

		HeapTuple decompressed_tuple = heap_form_tuple(decompressor->out_desc,
													   decompressor->decompressed_datums,
													   decompressor->decompressed_is_nulls);

		ExecStoreHeapTuple(decompressed_tuple, decompressed_slot, /* should_free = */ false);
	}

	/*
	 * Verify that all iterator columns have ended, i.e. their length is
	 * consistent with the count metadata column.
	 */
	for (int col = 0; col < decompressor->in_desc->natts; col++)
	{
		CompressedColumnValues *column_values = &decompressor->column_values[col];
		if (column_values->decompression_type != DT_Iterator)
		{
			continue;
		}
		DecompressionIterator *iterator = (DecompressionIterator *) column_values->storage.iterator;
		const DecompressResult value = iterator->try_next(iterator);
		CheckCompressedData(value.is_done);
	}
	MemoryContextSwitchTo(old_ctx);

	decompressor->batches_decompressed++;
	decompressor->tuples_decompressed += n_batch_rows;

	return n_batch_rows;
}

/* Decompress single column using vectorized decompression */
ArrowArray *
decompress_single_column(RowDecompressor *decompressor, AttrNumber attno, bool *single_value)
{
	int16 target_col = -1;
	PerCompressedColumn *column_info = NULL;

	for (int col = 0; col < decompressor->in_desc->natts; col++)
	{
		column_info = &decompressor->per_compressed_cols[col];
		if (!column_info->is_compressed)
		{
			continue;
		}

		if (column_info->decompressed_column_offset == AttrNumberGetAttrOffset(attno))
		{
			target_col = col;
			break;
		}
	}
	if (target_col < 0)
	{
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("compressed data has no compressed column for \"%s\"",
						NameStr(
							TupleDescAttr(decompressor->out_desc, AttrNumberGetAttrOffset(attno))
								->attname))));
	}

	if (decompressor->compressed_is_nulls[target_col])
	{
		/* Compressed column has a default value, handle it by generating
		 * a single-value ArrowArray based on the default value. This will have to
		 * be handled specially because of the assumption that the whole row has
		 * this default value.
		 */
		*single_value = true;
		bool isnull;
		Datum default_datum = getmissingattr(decompressor->out_desc, attno, &isnull);

		return make_single_value_arrow(column_info->decompressed_type, default_datum, isnull);
	}

	MemoryContext old_ctx = MemoryContextSwitchTo(decompressor->per_compressed_row_ctx);
	init_column(decompressor, target_col, /* use_bulk = */ true);
	MemoryContextSwitchTo(old_ctx);

	CompressedColumnValues *column_values = &decompressor->column_values[target_col];
	switch ((int) column_values->decompression_type)
	{
		case DT_Scalar:
			/* All values in the compressed block are NULLs. */
			*single_value = true;
			return make_single_value_arrow(column_info->decompressed_type, (Datum) NULL, true);
		case DT_Iterator:
			return NULL;
		default:
			*single_value = false;
			Assert(column_values->arrow != NULL);
			return column_values->arrow;
	}
}

/*
 * Raise an error if a decompressed row has NULL in a column with a valid
 * NOT NULL constraint. Virtual generated columns are always NULL in the heap.
 */
static void
check_decompressed_not_null(RowDecompressor *decompressor, Relation rel, int n_batch_rows)
{
	for (int attno = 1; attno <= decompressor->out_desc->natts; attno++)
	{
		Form_pg_attribute att = TupleDescAttr(decompressor->out_desc, attno - 1);
#if PG18_GE
		bool notnull = TupleDescCompactAttr(decompressor->out_desc, attno - 1)->attnullability ==
						   ATTNULLABLE_VALID &&
					   att->attgenerated != ATTRIBUTE_GENERATED_VIRTUAL;
#else
		bool notnull = att->attnotnull;
#endif

		for (int row = 0; notnull && row < n_batch_rows; row++)
		{
			if (slot_attisnull(decompressor->decompressed_slots[row], attno))
			{
				ereport(ERROR,
						(errcode(ERRCODE_NOT_NULL_VIOLATION),
						 errmsg("null value in column \"%s\" of relation \"%s\" violates "
								"not-null constraint",
								NameStr(att->attname),
								RelationGetRelationName(rel)),
						 errtablecol(rel, attno)));
			}
		}
	}
}

int
row_decompressor_decompress_row_to_table(RowDecompressor *decompressor, BulkWriter *writer)
{
	const int n_batch_rows = decompress_batch(decompressor, NULL, 0);

	check_decompressed_not_null(decompressor, writer->out_rel, n_batch_rows);

	MemoryContext old_ctx = MemoryContextSwitchTo(decompressor->per_compressed_row_ctx);

	/* Insert all decompressed rows into table using the bulk insert API. */
	table_multi_insert(writer->out_rel,
					   decompressor->decompressed_slots,
					   n_batch_rows,
					   writer->mycid,
					   /* options = */ 0,
					   writer->bistate);

	/*
	 * Now, update the indexes. If we have several indexes, we want to first
	 * insert the entire batch into one index, then into another, and so on.
	 * Working with one index at a time gives better data access locality,
	 * which reduces the load on shared buffers cache.
	 * The normal Postgres code inserts each row into all indexes, so to do it
	 * the other way around, we create a temporary ResultRelInfo that only
	 * references one index. Then we loop over indexes, and for each index we
	 * set it to this temporary ResultRelInfo, and insert all rows into this
	 * single index.
	 */
	if (writer->indexstate->ri_NumIndices > 0)
	{
		ResultRelInfo indexstate_copy = *writer->indexstate;
		Relation single_index_relation;
		IndexInfo *single_index_info;
		indexstate_copy.ri_NumIndices = 1;
		indexstate_copy.ri_IndexRelationDescs = &single_index_relation;
		indexstate_copy.ri_IndexRelationInfo = &single_index_info;
		for (int i = 0; i < writer->indexstate->ri_NumIndices; i++)
		{
			single_index_relation = writer->indexstate->ri_IndexRelationDescs[i];
			single_index_info = writer->indexstate->ri_IndexRelationInfo[i];
			for (int row = 0; row < n_batch_rows; row++)
			{
				TupleTableSlot *decompressed_slot = decompressor->decompressed_slots[row];
				EState *estate = writer->estate;
				ExprContext *econtext = GetPerTupleExprContext(estate);

				/* Arrange for econtext's scan tuple to be the tuple under test */
				econtext->ecxt_scantuple = decompressed_slot;
				ExecInsertIndexTuplesCompat(&indexstate_copy,
											decompressed_slot,
											estate,
											false,
											false,
											NULL,
											NIL,
											false);
			}
		}
	}

	MemoryContextSwitchTo(old_ctx);
	return n_batch_rows;
}

void
row_decompressor_decompress_row_to_tuplesort(RowDecompressor *decompressor,
											 Tuplesortstate *tuplesortstate)
{
	const int n_batch_rows = decompress_batch(decompressor, NULL, 0);

	MemoryContext old_ctx = MemoryContextSwitchTo(decompressor->per_compressed_row_ctx);

	for (int i = 0; i < n_batch_rows; i++)
	{
		tuplesort_puttupleslot(tuplesortstate, decompressor->decompressed_slots[i]);
	}

	MemoryContextSwitchTo(old_ctx);
}

/********************/
/*** SQL Bindings ***/
/********************/

Datum
tsl_compressed_data_decompress_forward(PG_FUNCTION_ARGS)
{
	CompressedDataHeader *header;
	FuncCallContext *funcctx;
	MemoryContext oldcontext;
	DecompressionIterator *iter;
	DecompressResult res;

	if (PG_ARGISNULL(0))
	{
		PG_RETURN_NULL();
	}

	if (SRF_IS_FIRSTCALL())
	{
		funcctx = SRF_FIRSTCALL_INIT();
		oldcontext = MemoryContextSwitchTo(funcctx->multi_call_memory_ctx);

		header = get_compressed_data_header(PG_GETARG_DATUM(0));

		iter = definitions[header->compression_algorithm]
				   .iterator_init_forward(PointerGetDatum(header),
										  get_fn_expr_argtype(fcinfo->flinfo, 1));

		funcctx->user_fctx = iter;
		MemoryContextSwitchTo(oldcontext);
	}

	funcctx = SRF_PERCALL_SETUP();

	iter = funcctx->user_fctx;
	res = iter->try_next(iter);

	if (res.is_done)
	{
		SRF_RETURN_DONE(funcctx);
	}

	if (res.is_null)
	{
		SRF_RETURN_NEXT_NULL(funcctx);
	}

	SRF_RETURN_NEXT(funcctx, res.val);
}

Datum
tsl_compressed_data_decompress_reverse(PG_FUNCTION_ARGS)
{
	CompressedDataHeader *header;
	FuncCallContext *funcctx;
	MemoryContext oldcontext;
	DecompressionIterator *iter;
	DecompressResult res;

	if (PG_ARGISNULL(0))
	{
		PG_RETURN_NULL();
	}

	if (SRF_IS_FIRSTCALL())
	{
		funcctx = SRF_FIRSTCALL_INIT();
		oldcontext = MemoryContextSwitchTo(funcctx->multi_call_memory_ctx);

		header = get_compressed_data_header(PG_GETARG_DATUM(0));

		iter = definitions[header->compression_algorithm]
				   .iterator_init_reverse(PointerGetDatum(header),
										  get_fn_expr_argtype(fcinfo->flinfo, 1));

		funcctx->user_fctx = iter;
		MemoryContextSwitchTo(oldcontext);
	}

	funcctx = SRF_PERCALL_SETUP();

	iter = funcctx->user_fctx;
	res = iter->try_next(iter);

	if (res.is_done)
	{
		SRF_RETURN_DONE(funcctx);
	}

	if (res.is_null)
	{
		SRF_RETURN_NEXT_NULL(funcctx);
	}

	SRF_RETURN_NEXT(funcctx, res.val);
	;
}

/*
 * decompress_batch(compressed_tuple record) RETURNS SETOF record
 *
 * Decompresses a single compressed batch (one row of a compressed chunk) into
 * the individual rows it represents. The shape of the input compressed tuple
 * is taken from the record's own type info (typeId/typmod in the header).
 * The shape of the output rows is taken from the call site's column
 * definition list (the AS t(...) clause).
 */
typedef struct DecompressBatchSRFContext
{
	RowDecompressor decompressor;
	int next_row;
	int total_rows;
} DecompressBatchSRFContext;

Datum
tsl_decompress_batch(PG_FUNCTION_ARGS)
{
	FuncCallContext *funcctx;
	DecompressBatchSRFContext *decompress_ctx;

	if (SRF_IS_FIRSTCALL())
	{
		funcctx = SRF_FIRSTCALL_INIT();
		MemoryContext oldcontext = MemoryContextSwitchTo(funcctx->multi_call_memory_ctx);

		TupleDesc out_desc;
		if (get_call_result_type(fcinfo, NULL, &out_desc) != TYPEFUNC_COMPOSITE)
		{
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("function returning record called in context "
							"that cannot accept type record")));
		}
		BlessTupleDesc(out_desc);

		HeapTupleHeader td = PG_GETARG_HEAPTUPLEHEADER(0);
		TupleDesc in_desc =
			lookup_rowtype_tupdesc(HeapTupleHeaderGetTypeId(td), HeapTupleHeaderGetTypMod(td));

		/*
		 * Verify that the input record actually looks like a compressed-chunk
		 * row before handing it to the decompressor. We are looking for the
		 * "_ts_meta_count" metadata column which the decompressor uses to
		 * identify the number of rows in the batch.
		 */
		bool has_count_column = false;
		for (int i = 0; i < in_desc->natts; i++)
		{
			Form_pg_attribute attr = TupleDescAttr(in_desc, i);

			if (attr->attisdropped)
			{
				continue;
			}

			if (strcmp(NameStr(attr->attname), COMPRESSION_COLUMN_METADATA_COUNT_NAME) == 0)
			{
				if (attr->atttypid != INT4OID)
				{
					ereport(ERROR,
							(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							 errmsg("input record is not a compressed batch"),
							 errdetail("Column \"%s\" must have type integer.",
									   COMPRESSION_COLUMN_METADATA_COUNT_NAME)));
				}

				has_count_column = true;
				break;
			}
		}

		if (!has_count_column)
		{
			ReleaseTupleDesc(in_desc);
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("input record is not a compressed batch"),
					 errdetail("A compressed batch must have a \"%s\" metadata column.",
							   COMPRESSION_COLUMN_METADATA_COUNT_NAME)));
		}

		decompress_ctx = palloc0(sizeof(DecompressBatchSRFContext));
		decompress_ctx->decompressor =
			build_decompressor(in_desc, out_desc, InvalidOid, InvalidOid);

		HeapTupleData compressed_tuple;
		compressed_tuple.t_len = HeapTupleHeaderGetDatumLength(td);
		ItemPointerSetInvalid(&compressed_tuple.t_self);
		compressed_tuple.t_tableOid = InvalidOid;
		compressed_tuple.t_data = td;

		row_decompressor_set_compressed_tuple(&decompress_ctx->decompressor, &compressed_tuple);

		ReleaseTupleDesc(in_desc);

		decompress_ctx->total_rows = decompress_batch(&decompress_ctx->decompressor, NULL, 0);
		decompress_ctx->next_row = 0;

		funcctx->user_fctx = decompress_ctx;
		funcctx->tuple_desc = decompress_ctx->decompressor.out_desc;
		MemoryContextSwitchTo(oldcontext);
	}

	funcctx = SRF_PERCALL_SETUP();
	decompress_ctx = (DecompressBatchSRFContext *) funcctx->user_fctx;

	if (decompress_ctx->next_row >= decompress_ctx->total_rows)
	{
		row_decompressor_close(&decompress_ctx->decompressor);
		SRF_RETURN_DONE(funcctx);
	}

	TupleTableSlot *slot =
		decompress_ctx->decompressor.decompressed_slots[decompress_ctx->next_row++];
	bool should_free;
	HeapTuple tuple = ExecFetchSlotHeapTuple(slot, false, &should_free);
	SRF_RETURN_NEXT(funcctx, HeapTupleGetDatum(tuple));
}

/*
 * compressed_data_to_array(compressed_data, element_type) -> anyarray
 */
Datum
tsl_compressed_data_to_array(PG_FUNCTION_ARGS)
{
	Datum compressed_data;
	Oid element_type;
	ArrayType *result;

	if (PG_ARGISNULL(0))
	{
		PG_RETURN_NULL();
	}

	compressed_data = PG_GETARG_DATUM(0);

	/* Get element type from the second argument's type */
	element_type = get_fn_expr_argtype(fcinfo->flinfo, 1);

	if (!OidIsValid(element_type))
	{
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("could not determine element type")));
	}

	/* Initial allocation - will grow as needed */
	int capacity = TARGET_COMPRESSED_BATCH_SIZE;
	int count = 0;
	Datum *values = palloc(sizeof(Datum) * capacity);
	bool *nulls = palloc(sizeof(bool) * capacity);

	/* Get type info for array construction */
	int16 typlen;
	bool typbyval;
	char typalign;
	get_typlenbyvalalign(element_type, &typlen, &typbyval, &typalign);

	CompressedDataHeader *header;
	DecompressionIterator *iter;
	DecompressResult res;
	/* Get compressed data header and validate */
	header = get_compressed_data_header(compressed_data);

	/* Initialize the decompression iterator */
	iter = definitions[header->compression_algorithm].iterator_init_forward(PointerGetDatum(header),
																			element_type);

	/* Iterate through all compressed values */
	for (;;)
	{
		res = iter->try_next(iter);

		if (res.is_done)
		{
			break;
		}

		/* Grow arrays if needed */
		if (count >= capacity)
		{
			capacity *= 2;
			values = repalloc(values, sizeof(Datum) * capacity);
			nulls = repalloc(nulls, sizeof(bool) * capacity);
		}

		values[count] = res.val;
		nulls[count] = res.is_null;
		count++;
	}

	/* Construct and return the PostgreSQL array */
	int dims[1];
	int lbs[1];

	dims[0] = count;
	lbs[0] = 1; /* 1-based indexing */

	result = construct_md_array(values,
								nulls,
								1, /* ndims */
								dims,
								lbs,
								element_type,
								typlen,
								typbyval,
								typalign);
	PG_RETURN_ARRAYTYPE_P(result);
}

/*
 * compressed_data_column_size(compressed_data, element_type) -> anyarray
 */
Datum
tsl_compressed_data_column_size(PG_FUNCTION_ARGS)
{
	if (PG_ARGISNULL(0))
	{
		PG_RETURN_NULL();
	}

	Datum compressed_data = PG_GETARG_DATUM(0);

	/* Get element type from the second argument's type */
	Oid element_type = get_fn_expr_argtype(fcinfo->flinfo, 1);

	if (!OidIsValid(element_type))
	{
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("could not determine element type")));
	}

	int16 typlen;
	bool typbyval pg_attribute_unused();
	char typalign;
	get_typlenbyvalalign(element_type, &typlen, &typbyval, &typalign);

	CompressedDataHeader *header;
	DecompressionIterator *iter;
	DecompressResult res;
	/* Get compressed data header and validate */
	header = get_compressed_data_header(compressed_data);

	if (header->compression_algorithm == COMPRESSION_ALGORITHM_NULL)
	{
		/* All values are NULL, so size is 0 */
		PG_RETURN_INT64(0);
	}

	/* Initialize the decompression iterator */
	iter = definitions[header->compression_algorithm].iterator_init_forward(PointerGetDatum(header),
																			element_type);

	int64 column_size = 0;
	/* Iterate through all compressed values */
	for (;;)
	{
		res = iter->try_next(iter);

		if (res.is_done)
		{
			break;
		}

		/* similar to pg_column_size implementation */
		if (!res.is_null)
		{
			if (typlen == -1)
			{
				column_size += toast_datum_size(res.val);
			}
			else if (typlen == -2)
			{
				column_size += strlen(DatumGetCString(res.val)) + 1;
			}
			else
			{
				column_size += typlen;
			}

			column_size = att_align_nominal(column_size, typalign);
		}
	}

	PG_RETURN_INT64(column_size);
}

Datum
tsl_compressed_data_send(PG_FUNCTION_ARGS)
{
	CompressedDataHeader *header = get_compressed_data_header(PG_GETARG_DATUM(0));
	StringInfoData buf;

	pq_begintypsend(&buf);
	pq_sendbyte(&buf, header->compression_algorithm);

	if (header->compression_algorithm != COMPRESSION_ALGORITHM_NULL)
	{
		definitions[header->compression_algorithm].compressed_data_send(header, &buf);
	}

	PG_RETURN_BYTEA_P(pq_endtypsend(&buf));
}

Datum
tsl_compressed_data_recv(PG_FUNCTION_ARGS)
{
	StringInfo buf = (StringInfo) PG_GETARG_POINTER(0);
	CompressedDataHeader header = { .vl_len_ = { 0 } };

	check_stack_depth();

	header.compression_algorithm = pq_getmsgbyte(buf);

	CheckCompressedData(header.compression_algorithm > 0 &&
						header.compression_algorithm < _END_COMPRESSION_ALGORITHMS);

	/*
	 * Build the data in a temporary context, so that the memory used for
	 * nested compressed data does not add up.
	 */
	MemoryContext recv_context =
		AllocSetContextCreate(CurrentMemoryContext, "compressed data recv", ALLOCSET_SMALL_SIZES);
	MemoryContext old_context = MemoryContextSwitchTo(recv_context);
	Datum compressed = definitions[header.compression_algorithm].compressed_data_recv(buf);
	MemoryContextSwitchTo(old_context);

	Datum result = datumCopy(compressed, /* typByVal = */ false, /* typLen = */ -1);
	MemoryContextDelete(recv_context);

	return result;
}

extern Datum
tsl_compressed_data_in(PG_FUNCTION_ARGS)
{
	const char *input = PG_GETARG_CSTRING(0);
	size_t input_len = strlen(input);
	int decoded_len;
#if PG18_GE
	/* With version 18 pointer type changed to uint8
	 * for better readability.
	 *
	 * https://github.com/postgres/postgres/commit/b28c59a6
	 */
	uint8 *decoded;
#else
	char *decoded;
#endif
	StringInfoData data;
	Datum result;

	/* pg_b64_dec_len() computes input_len * 3 as an int, so larger inputs overflow it. */
	if (input_len > PG_INT32_MAX / 3)
	{
		elog(ERROR, "input too long");
	}

	decoded_len = pg_b64_dec_len(input_len);
	decoded = palloc(decoded_len + 1);
	decoded_len = pg_b64_decode(input, input_len, decoded, decoded_len);

	if (decoded_len < 0)
	{
		elog(ERROR, "could not decode base64-encoded compressed data");
	}

	decoded[decoded_len] = '\0';
	data = (StringInfoData){
		.data = (char *) decoded,
		.len = decoded_len,
		.maxlen = decoded_len,
	};

	result = DirectFunctionCall1(tsl_compressed_data_recv, PointerGetDatum(&data));

	PG_RETURN_DATUM(result);
}

extern Datum
tsl_compressed_data_out(PG_FUNCTION_ARGS)
{
	Datum bytes_data = DirectFunctionCall1(tsl_compressed_data_send, PG_GETARG_DATUM(0));
	bytea *bytes = DatumGetByteaP(bytes_data);
	int raw_len = VARSIZE_ANY_EXHDR(bytes);
#if PG18_GE
	/* With version 18 pointer type changed to uint8
	 * for better readability.
	 *
	 * https://github.com/postgres/postgres/commit/b28c59a6
	 */
	const uint8 *raw_data = (uint8 *) VARDATA(bytes);
#else
	const char *raw_data = VARDATA(bytes);
#endif
	int encoded_len = pg_b64_enc_len(raw_len);
	char *encoded = palloc(encoded_len + 1);
	encoded_len = pg_b64_encode(raw_data, raw_len, encoded, encoded_len);

	if (encoded_len < 0)
	{
		elog(ERROR, "could not base64-encode compressed data");
	}

	encoded[encoded_len] = '\0';

	PG_RETURN_CSTRING(encoded);
}

/* create_hypertable record attribute numbers */
enum Anum_compressed_info
{
	Anum_compressed_info_algorithm = 1,
	Anum_compressed_info_has_nulls,
	_Anum_compressed_info_max,
};

#define Natts_compressed_info (_Anum_compressed_info_max - 1)

extern Datum
tsl_compressed_data_info(PG_FUNCTION_ARGS)
{
	const CompressedDataHeader *header = get_compressed_data_header(PG_GETARG_DATUM(0));
	TupleDesc tupdesc;
	HeapTuple tuple;
	bool has_nulls = false;

	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("function returning record called in "
						"context that cannot accept type record")));
	}

	switch (header->compression_algorithm)
	{
		case COMPRESSION_ALGORITHM_GORILLA:
			has_nulls = gorilla_compressed_has_nulls(header);
			break;
		case COMPRESSION_ALGORITHM_DICTIONARY:
			has_nulls = dictionary_compressed_has_nulls(header);
			break;
		case COMPRESSION_ALGORITHM_DELTADELTA:
			has_nulls = deltadelta_compressed_has_nulls(header);
			break;
		case COMPRESSION_ALGORITHM_ARRAY:
			has_nulls = array_compressed_has_nulls(header);
			break;
		case COMPRESSION_ALGORITHM_BOOL:
			has_nulls = bool_compressed_has_nulls(header);
			break;
		case COMPRESSION_ALGORITHM_NULL:
			has_nulls = true;
			break;
		case COMPRESSION_ALGORITHM_UUID:
			has_nulls = uuid_compressed_has_nulls(header);
			break;
		case COMPRESSION_ALGORITHM_AIC:
			has_nulls = aic_compressed_has_nulls(header);
			break;
		case COMPRESSION_ALGORITHM_AFC:
			has_nulls = afc_compressed_has_nulls(header);
			break;
		default:
			elog(ERROR, "unknown compression algorithm %d", header->compression_algorithm);
			break;
	}

	tupdesc = BlessTupleDesc(tupdesc);

	Datum values[Natts_compressed_info];
	bool nulls[Natts_compressed_info] = { false };

	values[AttrNumberGetAttrOffset(Anum_compressed_info_algorithm)] =
		NameGetDatum(compression_get_algorithm_name(header->compression_algorithm));
	values[AttrNumberGetAttrOffset(Anum_compressed_info_has_nulls)] = BoolGetDatum(has_nulls);
	tuple = heap_form_tuple(tupdesc, values, nulls);

	return HeapTupleGetDatum(tuple);
}

bool
compressed_data_has_nulls(Datum compressed_data)
{
	const CompressedDataHeader *header = get_compressed_data_header(compressed_data);
	bool has_nulls = false;

	switch (header->compression_algorithm)
	{
		case COMPRESSION_ALGORITHM_GORILLA:
			has_nulls = gorilla_compressed_has_nulls(header);
			break;
		case COMPRESSION_ALGORITHM_DICTIONARY:
			has_nulls = dictionary_compressed_has_nulls(header);
			break;
		case COMPRESSION_ALGORITHM_DELTADELTA:
			has_nulls = deltadelta_compressed_has_nulls(header);
			break;
		case COMPRESSION_ALGORITHM_ARRAY:
			has_nulls = array_compressed_has_nulls(header);
			break;
		case COMPRESSION_ALGORITHM_BOOL:
			has_nulls = bool_compressed_has_nulls(header);
			break;
		case COMPRESSION_ALGORITHM_NULL:
			has_nulls = true;
			break;
		case COMPRESSION_ALGORITHM_UUID:
			has_nulls = uuid_compressed_has_nulls(header);
			break;
		case COMPRESSION_ALGORITHM_AIC:
			has_nulls = aic_compressed_has_nulls(header);
			break;
		case COMPRESSION_ALGORITHM_AFC:
			has_nulls = afc_compressed_has_nulls(header);
			break;
		default:
			elog(ERROR, "unknown compression algorithm %d", header->compression_algorithm);
			break;
	}

	return has_nulls;
}

extern Datum
tsl_compressed_data_has_nulls(PG_FUNCTION_ARGS)
{
	return BoolGetDatum(compressed_data_has_nulls(PG_GETARG_DATUM(0)));
}

extern CompressionStorage
compression_get_toast_storage(CompressionAlgorithm algorithm)
{
	if (algorithm == _INVALID_COMPRESSION_ALGORITHM || algorithm >= _END_COMPRESSION_ALGORITHMS)
	{
		elog(ERROR, "invalid compression algorithm %d", algorithm);
	}
	return definitions[algorithm].compressed_data_storage;
}

/*
 * Return a default compression algorithm suitable
 * for the type. The actual algorithm used for a
 * type might be different though since the compressor
 * can deviate from the default. The actual algorithm
 * used for a specific batch can only be determined
 * by reading the batch header.
 */
extern CompressionAlgorithm
compression_get_default_algorithm(Oid typeoid)
{
	switch (typeoid)
	{
		case INT4OID:
		case INT2OID:
		case INT8OID:
		case DATEOID:
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
			if (ts_guc_enable_aic_compression)
			{
				return COMPRESSION_ALGORITHM_AIC;
			}
			else
			{
				return COMPRESSION_ALGORITHM_DELTADELTA;
			}

		case FLOAT4OID:
		case FLOAT8OID:
			if (ts_guc_enable_afc_compression)
			{
				return COMPRESSION_ALGORITHM_AFC;
			}
			else
			{
				return COMPRESSION_ALGORITHM_GORILLA;
			}

		case NUMERICOID:
			return COMPRESSION_ALGORITHM_ARRAY;

		case BOOLOID:
			if (ts_guc_enable_bool_compression)
			{
				return COMPRESSION_ALGORITHM_BOOL;
			}
			else
			{
				return COMPRESSION_ALGORITHM_ARRAY;
			}

		case UUIDOID:
			if (ts_guc_enable_uuid_compression)
			{
				return COMPRESSION_ALGORITHM_UUID;
			}
			else
			{
				return COMPRESSION_ALGORITHM_DICTIONARY;
			}

		default:
		{
			/* use dictionary if possible, otherwise use array */
			TypeCacheEntry *tentry =
				lookup_type_cache(typeoid, TYPECACHE_EQ_OPR_FINFO | TYPECACHE_HASH_PROC_FINFO);
			if (tentry->hash_proc_finfo.fn_addr == NULL || tentry->eq_opr_finfo.fn_addr == NULL)
			{
				return COMPRESSION_ALGORITHM_ARRAY;
			}
			return COMPRESSION_ALGORITHM_DICTIONARY;
		}
	}
}

const CompressionAlgorithmDefinition *
algorithm_definition(CompressionAlgorithm algo)
{
	Assert(algo > 0 && algo < _END_COMPRESSION_ALGORITHMS);
	return &definitions[algo];
}

/***********************
 ** analyze_segmentby **
 ***********************/

/*
 * Build the list of candidate columns for segmentby analysis.
 * Returns the number of candidates found.
 */
static int
find_segmentby_candidates(CompressionSettings *settings, TupleDesc in_desc,
						  ColumnAnalysis *candidates)
{
	int n_candidates = 0;

	for (int i = 0; i < in_desc->natts; i++)
	{
		Form_pg_attribute attr = TupleDescAttr(in_desc, i);

		if (!ts_accept_for_segmentby(settings, attr))
		{
			continue;
		}

		ColumnAnalysis *ca = &candidates[n_candidates++];
		ca->seg_info = segment_info_new(attr);
		ca->n_distinct = 0;
		ca->rejected = false;

		/* Limit scan to first 10 eligible columns */
		if (n_candidates >= MAX_SEGMENTBY_CANDIDATES)
		{
			break;
		}
	}

	return n_candidates;
}

/*
 * Track a single value for one candidate column.
 * If the value matches an existing distinct entry, increment its count.
 * Otherwise add a new entry, or mark the column as rejected.
 */
static void
process_segmentby_candidate_value(ColumnAnalysis *ca, Datum val, bool is_null)
{
	for (int j = 0; j < ca->n_distinct; j++)
	{
		DistinctEntry *entry = &ca->entries[j];
		ca->seg_info->val = entry->value;
		ca->seg_info->is_null = entry->is_null;

		if (segment_info_datum_is_in_group(ca->seg_info, val, is_null))
		{
			entry->count++;
			return;
		}
	}

	if (ca->n_distinct < MAX_SEGMENTBY_DISTINCT)
	{
		DistinctEntry *entry = &ca->entries[ca->n_distinct];
		entry->value =
			is_null ? (Datum) 0 : datumCopy(val, ca->seg_info->typ_by_val, ca->seg_info->typlen);
		entry->is_null = is_null;
		entry->count = 1;
		ca->n_distinct++;
	}
	else
	{
		ca->rejected = true;
	}
}

/*
 * Pick the first non-rejected candidate where every distinct value has at
 * least batch_size_limit rows. Returns the column name as a single-element
 * text ArrayType, or NULL if no candidate qualifies.
 */
static ArrayType *
analyze_segmentby_candidates(ColumnAnalysis *candidates, int n_candidates)
{
	for (int c = 0; c < n_candidates; c++)
	{
		ColumnAnalysis *ca = &candidates[c];
		if (ca->rejected || ca->n_distinct == 0)
		{
			continue;
		}

		bool qualifies = true;
		for (int j = 0; j < ca->n_distinct; j++)
		{
			if (ca->entries[j].count < ts_guc_direct_compress_segmentby_batch_size_limit)
			{
				qualifies = false;
				break;
			}
		}

		if (qualifies)
		{
			elog(DEBUG1,
				 "select_segmentby: selected column \"%s\" with %d distinct values",
				 ca->seg_info->attname,
				 ca->n_distinct);
			return ts_array_add_element_text(NULL, ca->seg_info->attname);
		}
	}

	return NULL;
}

static ArrayType *
analyze_and_get_segmentby(CompressionSettings *settings, RowCompressor *compressor)
{
	if (!compressor->sort_state)
	{
		return NULL;
	}

	/*
	 * Skip analysis if we don't have enough rows for a meaningful sample.
	 */
	if (compressor->tuples_to_sort < ts_guc_direct_compress_segmentby_min_rows)
	{
		return NULL;
	}

	/* Step 1: Prepare ColumnAnalysis */
	TupleDesc in_desc = compressor->in_desc;
	ColumnAnalysis *candidates = palloc0(sizeof(ColumnAnalysis) * MAX_SEGMENTBY_CANDIDATES);
	int n_candidates = find_segmentby_candidates(settings, in_desc, candidates);

	if (n_candidates == 0)
	{
		pfree(candidates);
		return NULL;
	}

	/*
	 * Step 2: Load data and process necessary information for future analysis.
	 * Current Criteria: Reject candidates with too many distinct values or too few rows per value
	 */
	TupleTableSlot *slot = MakeTupleTableSlotCompat(in_desc, &TTSOpsMinimalTuple, 0);
	int candidates_rejected = 0;
	while (tuplesort_gettupleslot(compressor->sort_state,
								  true /*=forward*/,
								  false /*=copy*/,
								  slot,
								  NULL /*=abbrev*/))
	{
		for (int c = 0; c < n_candidates; c++)
		{
			ColumnAnalysis *ca = &candidates[c];
			if (ca->rejected)
			{
				continue;
			}

			bool is_null;
			Datum val = slot_getattr(slot, ca->seg_info->attnum, &is_null);
			process_segmentby_candidate_value(ca, val, is_null);

			if (ca->rejected)
			{
				candidates_rejected++;
			}
		}

		if (candidates_rejected == n_candidates)
		{
			break;
		}
	}

	ExecDropSingleTupleTableSlot(slot);
	tuplesort_rescan(compressor->sort_state);

	/* Step 3: Evaluate segmentby candidate */
	ArrayType *result = NULL;

	if (candidates_rejected != n_candidates)
	{
		result = analyze_segmentby_candidates(candidates, n_candidates);
	}

	pfree(candidates);
	return result;
}

static bool
delete_tuple_for_compression(Relation rel, ItemPointer tid, Snapshot snapshot)
{
	TM_Result result;
	TM_FailureData tmfd;
	/*
	 * If there is an unexpected result, we should just abort the operation completely.
	 */
	result = table_tuple_delete_compat(rel,
									   tid,
									   GetCurrentCommandId(true),
									   TABLE_DELETE_CHANGING_PARTITION, /* options */
									   snapshot,
									   InvalidSnapshot,
									   true,
									   &tmfd);

	return result == TM_Ok;
}

static bool
someone_waiting_on_us(void)
{
	TransactionId xid = GetTopTransactionIdIfAny();
	LOCKTAG tag;

	if (!TransactionIdIsValid(xid))
	{
		return false;
	}

	/* Our own xid is locked ExclusiveLock by XactLockTableInsert() */
	SET_LOCKTAG_TRANSACTION(tag, xid);

	return LockHasWaiters(&tag, ExclusiveLock, false);
}

bool
move_to_columnstore_impl(Chunk *chunk)
{
	/* No-op if chunk status is compressed or not partial */
	if (ts_chunk_is_compressed(chunk) && !ts_chunk_is_partial(chunk))
	{
		elog(DEBUG1,
			 "chunk \"%s.%s\" has no uncompressed rows to move",
			 ts_chunk_get_schema_name(chunk),
			 ts_chunk_get_table_name(chunk));
		return false;
	}

	/*
	 * Bracket the deletes so the logical decoding that feeds continuous
	 * aggregate invalidation treats them as a columnstore conversion rather
	 * than as user DML. Without this the rows would look deleted and
	 * reinserted, invalidating ranges whose data never changed.
	 */
	write_logical_replication_msg_compression_start();

	Relation in_rel = table_open(chunk->fd.relid, ShareUpdateExclusiveLock);

	DEBUG_WAITPOINT("move_to_columnstore_start");

	/*
	 * The compressed chunk does not exist yet, so create it before
	 * compressing into it.
	 *
	 * To avoid simultaneous compressed chunk creation, we need to synchronize.
	 * (can happen if another session has direct compress GUC enabled)
	 */
	if (!ts_chunk_is_compressed(chunk))
	{
		TM_Result lockres;
		lockres = ts_chunk_lock_for_creating_compressed_chunk(chunk);

		Ensure(lockres == TM_Ok,
			   "could not lock chunk row for creating "
			   "compressed chunk. Lock result %d",
			   lockres);

		/* Recheck whether the chunk got compressed after acquiring the lock */
		if (!ts_chunk_is_compressed(chunk))
		{
			create_compress_chunk(chunk, InvalidOid, false, NULL);

			/*
			 * Mark the chunk partial straight away as parallel INSERTS
			 * could be taking place on the uncompressed chunk, but since
			 * they can not see the compressed chunk, they won't mark the
			 * chunk partial themselves.
			 */
			ts_chunk_set_partial(chunk);
			CommandCounterIncrement();

			DEBUG_WAITPOINT("move_to_columnstore_after_create");
		}
	}

	BulkWriter *bulk_writer = NULL;
	RowCompressor *compressor = tsl_compressor_init(in_rel,
													&bulk_writer,
													true /* sort */,
													ts_guc_move_to_columnstore_tuple_sort_limit,
													false);

	Ensure(compressor->sort_state != NULL, "no sortstate in compressor");

	Snapshot snapshot = RegisterSnapshot(GetTransactionSnapshot());
	TableScanDesc scan = table_beginscan_compat(in_rel, snapshot, 0, 0, 0);
	TupleTableSlot *slot = table_slot_create(in_rel, NULL);
	bool stopped_early = false;

	while (table_scan_getnextslot(scan, ForwardScanDirection, slot))
	{
		CHECK_FOR_INTERRUPTS();

		slot_getallattrs(slot);
		tsl_compressor_add_slot(compressor, bulk_writer, slot);

		if (!delete_tuple_for_compression(in_rel, &slot->tts_tid, snapshot))
		{
			ereport(ERROR,
					(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
					 errmsg("aborting move to columnstore due to concurrent updates on "
							"uncompressed data.")));
		}

		DEBUG_WAITPOINT("move_to_columnstore_after_delete");

		/*
		 * This means compressor just flushed, good time to stop if another
		 * DML is waiting for us to complete
		 */
		if (compressor->tuples_to_sort == 0 && someone_waiting_on_us())
		{
			stopped_early = true;
			break;
		}
	}

	ExecDropSingleTupleTableSlot(slot);
	table_endscan(scan);
	UnregisterSnapshot(snapshot);

	tsl_compressor_flush(compressor, bulk_writer);
	tsl_compressor_close(compressor, bulk_writer);

	CommandCounterIncrement();

	/* Finished move to columnstore. Update chunk status */
	if (compressor->rowcnt_pre_compression > 0)
	{
		if (!ts_chunk_is_unordered(chunk))
		{
			ts_chunk_set_unordered(chunk);
		}

		if (stopped_early)
		{
			/*
			 * Rows are still in the uncompressed chunk, so the chunk is
			 * partial even if it was fully uncompressed when we started.
			 */
			if (!ts_chunk_is_partial(chunk))
			{
				ts_chunk_set_partial(chunk);
			}
		}
		/* Moved all rows to compressed chunk. Try removing partial status */
		else if (ts_chunk_is_partial(chunk) && ConditionalLockRelation(in_rel, ExclusiveLock))
		{
			try_updating_chunk_status(chunk, in_rel);
		}
	}

	DEBUG_WAITPOINT("move_to_columnstore_before_commit");

	table_close(in_rel, NoLock);

	pfree(compressor);
	pfree(bulk_writer);

	write_logical_replication_msg_compression_end();

	return true;
}
