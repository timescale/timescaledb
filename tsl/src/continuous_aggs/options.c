/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#include <postgres.h>

#include <access/xact.h>
#include <catalog/namespace.h>
#include <commands/view.h>
#include <miscadmin.h>
#include <nodes/makefuncs.h>
#include <optimizer/optimizer.h>
#include <parser/parsetree.h>
#include <rewrite/rewriteManip.h>
#include <storage/lmgr.h>
#include <utils/builtins.h>

#include "cache.h"
#include "compression/create.h"
#include "continuous_aggs/common.h"
#include "continuous_aggs/create.h"
#include "errors.h"
#include "hypertable.h"
#include "hypertable_cache.h"
#include "options.h"
#include "scan_iterator.h"
#include "ts_catalog/array_utils.h"
#include "ts_catalog/continuous_agg.h"
#include "ts_catalog/hypertable_cagg_settings.h"
#include "utils.h"
#include "with_clause/alter_table_with_clause.h"
#include "with_clause/create_materialized_view_with_clause.h"

static void cagg_update_materialized_only(ContinuousAgg *agg, bool materialized_only);
static List *cagg_get_compression_params(ContinuousAgg *agg, Hypertable *mat_ht,
										 WithClauseResult *with_clause_options);
static void cagg_alter_compression(ContinuousAgg *agg, Hypertable *mat_ht, List *compress_defelems);

static void
cagg_update_materialized_only(ContinuousAgg *agg, bool materialized_only)
{
	ScanIterator iterator =
		ts_scan_iterator_create(CONTINUOUS_AGG, RowExclusiveLock, CurrentMemoryContext);
	iterator.ctx.index = catalog_get_index(ts_catalog_get(), CONTINUOUS_AGG, CONTINUOUS_AGG_PKEY);

	ts_scan_iterator_scan_key_init(&iterator,
								   Anum_continuous_agg_pkey_mat_hypertable_id,
								   BTEqualStrategyNumber,
								   F_INT4EQ,
								   Int32GetDatum(agg->data.mat_hypertable_id));

	ts_scanner_foreach(&iterator)
	{
		TupleInfo *ti = ts_scan_iterator_tuple_info(&iterator);
		bool nulls[Natts_continuous_agg];
		Datum values[Natts_continuous_agg];
		bool doReplace[Natts_continuous_agg] = { false };
		bool should_free;
		HeapTuple tuple = ts_scan_iterator_fetch_heap_tuple(&iterator, false, &should_free);
		HeapTuple new_tuple;
		TupleDesc tupdesc = ts_scan_iterator_tupledesc(&iterator);

		heap_deform_tuple(tuple, tupdesc, values, nulls);

		doReplace[AttrNumberGetAttrOffset(Anum_continuous_agg_materialize_only)] = true;
		values[AttrNumberGetAttrOffset(Anum_continuous_agg_materialize_only)] =
			BoolGetDatum(materialized_only);

		new_tuple = heap_modify_tuple(tuple, tupdesc, values, nulls, doReplace);

		ts_catalog_update(ti->scanrel, new_tuple);
		heap_freetuple(new_tuple);

		if (should_free)
		{
			heap_freetuple(tuple);
		}

		break;
	}
	ts_scan_iterator_close(&iterator);
}

static void
cagg_update_granular_refresh_enabled(ContinuousAgg *agg, bool granular_refresh_enabled)
{
	ScanIterator iterator =
		ts_scan_iterator_create(CONTINUOUS_AGG, RowExclusiveLock, CurrentMemoryContext);
	iterator.ctx.index = catalog_get_index(ts_catalog_get(), CONTINUOUS_AGG, CONTINUOUS_AGG_PKEY);

	ts_scan_iterator_scan_key_init(&iterator,
								   Anum_continuous_agg_pkey_mat_hypertable_id,
								   BTEqualStrategyNumber,
								   F_INT4EQ,
								   Int32GetDatum(agg->data.mat_hypertable_id));

	ts_scanner_foreach(&iterator)
	{
		TupleInfo *ti = ts_scan_iterator_tuple_info(&iterator);
		bool nulls[Natts_continuous_agg];
		Datum values[Natts_continuous_agg];
		bool doReplace[Natts_continuous_agg] = { false };
		bool should_free;
		HeapTuple tuple = ts_scan_iterator_fetch_heap_tuple(&iterator, false, &should_free);
		HeapTuple new_tuple;
		TupleDesc tupdesc = ts_scan_iterator_tupledesc(&iterator);

		heap_deform_tuple(tuple, tupdesc, values, nulls);

		doReplace[AttrNumberGetAttrOffset(Anum_continuous_agg_granular_refresh_enabled)] = true;
		values[AttrNumberGetAttrOffset(Anum_continuous_agg_granular_refresh_enabled)] =
			BoolGetDatum(granular_refresh_enabled);

		new_tuple = heap_modify_tuple(tuple, tupdesc, values, nulls, doReplace);

		ts_catalog_update(ti->scanrel, new_tuple);
		heap_freetuple(new_tuple);

		if (should_free)
		{
			heap_freetuple(tuple);
		}

		break;
	}
	ts_scan_iterator_close(&iterator);
}

/*
 * Check that the continuous aggregate groups by the source column "colname"
 * itself: a grouping column named "colname" must exist, and must be that
 * source column, not an expression over it such as
 * "upper(colname) AS colname" or another column aliased to "colname".
 *
 * The source is the relation the query returned by
 * ts_continuous_agg_get_query() reads from, so its grouping target entries
 * hold the expressions the continuous aggregate groups by. For a regular
 * continuous aggregate this is the raw hypertable. For a hierarchical
 * continuous aggregate the raw hypertable is the parent's materialization
 * hypertable, but the query reads from the parent's user view instead, so the
 * source is that view.
 */
static bool
cagg_groups_by_source_column(ContinuousAgg *agg, Hypertable *mat_ht, const char *colname)
{
	Query *query = ts_continuous_agg_get_query(agg);
	Oid source_relid = ts_hypertable_id_to_relid(agg->data.raw_hypertable_id, false);
	ContinuousAgg *parent =
		ts_continuous_agg_find_by_mat_hypertable_id(agg->data.raw_hypertable_id, true);

	/* A hierarchical continuous aggregate reads from the parent's user view */
	if (parent != NULL)
	{
		source_relid = parent->relid;
	}

	AttrNumber source_attno = get_attnum(source_relid, colname);

	Ensure(source_attno > 0, "granular refresh column \"%s\" not found", colname);

	ListCell *lc;
	foreach (lc, query->groupClause)
	{
		SortGroupClause *gc = lfirst_node(SortGroupClause, lc);
		TargetEntry *tle = get_sortgroupclause_tle(gc, query->targetList);

		/*
		 * Skip junk entries, and grouping columns whose name is not an exact
		 * match for colname.
		 */
		if (tle->resjunk ||
			strcmp(get_attname(mat_ht->main_table_relid, tle->resno, false), colname) != 0)
		{
			continue;
		}

		/* Column names are unique, so this is the only candidate */
		Node *expr = (Node *) tle->expr;
#if PG18_GE
		/* Replace references to the grouping RTE with the grouping expressions */
		if (query->hasGroupRTE)
		{
			expr = flatten_group_exprs(NULL, query, expr);
		}
#endif

		/* Only plain column references are allowed, not expressions */
		if (!IsA(expr, Var))
		{
			return false;
		}

		Var *var = castNode(Var, expr);
		RangeTblEntry *rte;

		/* The view query is a top-level query, so it has no outer references */
		Assert(var->varlevelsup == 0);

		rte = rt_fetch(var->varno, query->rtable);

		/* The column must match the one in the source relation */
		return rte->relid == source_relid && var->varattno == source_attno;
	}

	return false;
}

/*
 * Validate that granular refresh can be enabled for this continuous aggregate.
 * Granular refresh reuses the configuration on the raw hypertable, so that
 * hypertable must have a granular_refresh_column configured, and that column
 * must be one of the continuous aggregate's grouping columns.
 */
static void
validate_granular_refresh_enable(ContinuousAgg *agg, Hypertable *mat_ht)
{
	FormData_hypertable_cagg_settings settings;

	if (!ts_hypertable_cagg_settings_get(agg->data.raw_hypertable_id, &settings, NULL))
	{
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("granular refresh is not configured on the hypertable"),
				 errhint("Configure granular refresh on the hypertable first using "
						 "ALTER TABLE ... SET (timescaledb.cagg_granular_refresh_column = ...).")));
	}

	const char *refresh_column = NameStr(settings.granular_refresh_column);
	ListCell *lc;

	/* TODO: Column aliases are rejected even if they are one of the grouping columns */
	if (!cagg_groups_by_source_column(agg, mat_ht, refresh_column))
	{
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("granular refresh column \"%s\" is not a grouping column of the "
						"continuous aggregate",
						refresh_column),
				 errhint("The continuous aggregate must group by the granular refresh column "
						 "itself, not an expression or another column with the same name.")));
	}

	/*
	 * If we turns on granular refresh for this continuous aggregate, ensure that no other
	 * continuous aggregate on the same raw hypertable has granular refresh enabled.
	 * For now we only support one continuous aggregate with granular refresh enabled
	 * per raw hypertable.
	 */
	List *caggs = ts_continuous_aggs_find_by_raw_table_id(agg->data.raw_hypertable_id);

	foreach (lc, caggs)
	{
		const ContinuousAgg *other = lfirst(lc);

		if (other->data.mat_hypertable_id == agg->data.mat_hypertable_id)
		{
			continue;
		}

		if (other->data.granular_refresh_enabled)
		{
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("granular refresh is already enabled for continuous aggregate \"%s\"",
							NameStr(other->data.user_view_name)),
					 errdetail("A hypertable can have at most one continuous aggregate with "
							   "granular refresh enabled.")));
		}
	}

	list_free(caggs);
}

/*
 * ALTER MATERIALIZED VIEW <cagg> SET (timescaledb.enable_granular_refresh = <bool>)
 *
 * when granular refresh is disabled, only settings are modified.
 * Shared memory cleanup can happen only when it is disabled on the hypertable
 */
void
continuous_agg_set_granular_refresh_enabled(ContinuousAgg *agg, bool enabled)
{
	if (agg->data.granular_refresh_enabled == enabled)
	{
		return;
	}

	/*
	 * Serialize against ALTER TABLE ... SET (timescaledb.cagg_enable_granular_refresh
	 * = false) on the raw hypertable, which takes AccessExclusiveLock on it and
	 * refuses to clear the configuration while any cagg still has granular
	 * refresh enabled. Without this lock that check and this update could
	 * interleave, leaving an enabled cagg with no hypertable configuration.
	 * ShareUpdateExclusiveLock is enough: it conflicts with that DDL but not
	 * with DML.
	 */
	Oid raw_relid = ts_hypertable_id_to_relid(agg->data.raw_hypertable_id, false);
	ts_check_lock_privilege(raw_relid, ShareUpdateExclusiveLock);
	LockRelationOid(raw_relid, ShareUpdateExclusiveLock);

	/* Same lock a refresh takes, so the flag cannot flip mid-refresh. */
	if (!ts_lock_continuous_agg_tuple(agg->data.mat_hypertable_id))
	{
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("continuous aggregate with mat_hypertable_id %d not found",
						agg->data.mat_hypertable_id)));
	}

	if (enabled)
	{
		Cache *hcache = ts_hypertable_cache_pin();
		Hypertable *mat_ht =
			ts_hypertable_cache_get_entry_by_id(hcache, agg->data.mat_hypertable_id);
		Assert(mat_ht != NULL);

		validate_granular_refresh_enable(agg, mat_ht);
		ts_cache_release(&hcache);
	}

	cagg_update_granular_refresh_enabled(agg, enabled);
}

/* get the compression parameters for cagg. The parameters are
 * derived from the cagg view definition.
 * Computes:
 * compress_orderby = time_bucket column from cagg query followed by remaining grouping columns
 */
static List *
cagg_get_compression_params(ContinuousAgg *agg, Hypertable *mat_ht,
							WithClauseResult *with_clause_options)
{
	const Dimension *mat_ht_dim = hyperspace_get_open_dimension(mat_ht->space, 0);
	StringInfoData info;
	initStringInfo(&info);
	ArrayType *segmentby_columns = NULL;

	/* add time column as first entry */
	appendStringInfoString(&info, quote_identifier(NameStr(mat_ht_dim->fd.column_name)));

	if (with_clause_options[AlterTableFlagSegmentBy].parsed)
	{
		segmentby_columns =
			ts_compress_hypertable_parse_segment_by(with_clause_options[AlterTableFlagSegmentBy],
													mat_ht);
	}

	List *grp_colnames = cagg_find_groupingcols(agg, mat_ht);
	if (grp_colnames)
	{
		ListCell *lc;
		foreach (lc, grp_colnames)
		{
			char *grpcol = (char *) lfirst(lc);
			/* skip time dimension since we put it as first entry */
			if (namestrcmp((Name) & (mat_ht_dim->fd.column_name), grpcol) == 0)
			{
				continue;
			}

			if (segmentby_columns && ts_array_is_member(segmentby_columns, grpcol))
			{
				continue;
			}

			if (info.len > 0)
			{
				appendStringInfoString(&info, ",");
			}
			appendStringInfoString(&info, quote_identifier(grpcol));
		}
	}

	DefElem *ordby = makeDefElemExtended(EXTENSION_NAMESPACE,
										 "compress_orderby",
										 (Node *) makeString(info.data),
										 DEFELEM_UNSPEC,
										 -1);

	return list_make1(ordby);
}

/* forwards compression related changes via an alter statement to the underlying HT */
static void
cagg_alter_compression(ContinuousAgg *agg, Hypertable *mat_ht, List *compress_defelems)
{
	Assert(mat_ht != NULL);
	WithClauseResult *with_clause_options = ts_alter_table_with_clause_parse(compress_defelems);

	if (with_clause_options[AlterTableFlagColumnstore].parsed)
	{
		List *default_compress_defelems =
			cagg_get_compression_params(agg, mat_ht, with_clause_options);
		WithClauseResult *default_with_clause_options =
			ts_alter_table_with_clause_parse(default_compress_defelems);
		/* Merge defaults if there's any. */
		for (int i = 0; i < AlterTableFlagsMax; i++)
		{
			if (with_clause_options[i].is_default && !default_with_clause_options[i].is_default)
			{
				with_clause_options[i] = default_with_clause_options[i];
				elog(NOTICE,
					 "defaulting %s to %s",
					 with_clause_options[i].definition->arg_names[0],
					 ts_with_clause_result_deparse_value(&with_clause_options[i]));
			}
		}
	}

	tsl_process_compress_table(mat_ht, with_clause_options);
}

void
continuous_agg_update_options(ContinuousAgg *agg, WithClauseResult *with_clause_options)
{
	if (!with_clause_options[CreateMaterializedViewFlagContinuous].is_default)
	{
		elog(ERROR, "cannot disable continuous aggregates");
	}

	if (!with_clause_options[CreateMaterializedViewFlagMaterializedOnly].is_default)
	{
		bool materialized_only =
			DatumGetBool(with_clause_options[CreateMaterializedViewFlagMaterializedOnly].parsed);

		Cache *hcache = ts_hypertable_cache_pin();
		Hypertable *mat_ht =
			ts_hypertable_cache_get_entry_by_id(hcache, agg->data.mat_hypertable_id);

		if (materialized_only == agg->data.materialized_only)
		{
			/* nothing changed, so just return */
			ts_cache_release(&hcache);
			return;
		}

		Assert(mat_ht != NULL);

		cagg_flip_realtime_view_definition(agg, mat_ht);
		cagg_update_materialized_only(agg, materialized_only);
		ts_cache_release(&hcache);
	}

	if (!with_clause_options[CreateMaterializedViewFlagChunkTimeInterval].is_default)
	{
		Cache *hcache = ts_hypertable_cache_pin();
		Hypertable *mat_ht =
			ts_hypertable_cache_get_entry_by_id(hcache, agg->data.mat_hypertable_id);

		int64 interval = interval_to_usec(DatumGetIntervalP(
			with_clause_options[CreateMaterializedViewFlagChunkTimeInterval].parsed));
		Dimension *dim = ts_hyperspace_get_mutable_dimension(mat_ht->space, DIMENSION_TYPE_OPEN, 0);

		ts_dimension_set_chunk_interval(dim, interval);
		ts_cache_release(&hcache);
	}

	List *compression_options = ts_continuous_agg_get_compression_defelems(with_clause_options);

	if (list_length(compression_options) > 0)
	{
		Cache *hcache = ts_hypertable_cache_pin();
		Hypertable *mat_ht =
			ts_hypertable_cache_get_entry_by_id(hcache, agg->data.mat_hypertable_id);
		Assert(mat_ht != NULL);

		cagg_alter_compression(agg, mat_ht, compression_options);
		ts_cache_release(&hcache);
	}

	if (!with_clause_options[CreateMaterializedViewFlagEnableGranularRefresh].is_default)
	{
		bool enabled = DatumGetBool(
			with_clause_options[CreateMaterializedViewFlagEnableGranularRefresh].parsed);

		continuous_agg_set_granular_refresh_enabled(agg, enabled);
	}

	if (!with_clause_options[CreateMaterializedViewFlagCreateGroupIndexes].is_default)
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot alter create_group_indexes option for continuous aggregates")));
	}
}
