/*
 * This file and its contents are licensed under the Apache License 2.0.
 * Please see the included NOTICE for copyright information and
 * LICENSE-APACHE for a copy of the license.
 */
#include <postgres.h>
#include <access/table.h>
#include <access/tsmapi.h>
#include <access/xact.h>
#include <catalog/namespace.h>
#include <catalog/pg_inherits.h>
#include <commands/extension.h>
#include <executor/nodeAgg.h>
#include <miscadmin.h>
#include <nodes/makefuncs.h>
#include <nodes/nodeFuncs.h>
#include <nodes/parsenodes.h>
#include <nodes/plannodes.h>
#include <optimizer/appendinfo.h>
#include <optimizer/clauses.h>
#include <optimizer/optimizer.h>
#include <optimizer/pathnode.h>
#include <optimizer/paths.h>
#include <optimizer/plancat.h>
#include <optimizer/planner.h>
#include <optimizer/restrictinfo.h>
#include <optimizer/tlist.h>
#include <parser/parse_param.h>
#include <parser/parse_relation.h>
#include <parser/parsetree.h>
#include <utils/elog.h>
#include <utils/fmgroids.h>
#include <utils/guc.h>
#include <utils/lsyscache.h>
#include <utils/memutils.h>
#include <utils/selfuncs.h>
#include <utils/timestamp.h>

#include <math.h>

#include "annotations.h"
#include "chunk.h"
#include "cross_module_fn.h"
#include "debug_assert.h"
#include "dimension.h"
#include "dimension_slice.h"
#include "dimension_vector.h"
#include "extension.h"
#include "func_cache.h"
#include "guc.h"
#include "hypertable.h"
#include "hypertable_cache.h"
#include "import/allpaths.h"
#include "import/createplan.h"
#include "import/optimizer/plancat.h"
#include "license_guc.h"
#include "nodes/chunk_append/chunk_append.h"
#include "nodes/constraint_aware_append/constraint_aware_append.h"
#include "nodes/deferred_chunk_append/deferred_chunk_append.h"
#include "nodes/modify_hypertable.h"
#include "partitioning.h"
#include "planner/planner.h"
#include "sort_transform.h"
#include "ts_catalog/compression_settings.h"
#include "utils.h"

#include "compat/compat.h"
#include <common/hashfn.h>

#ifdef USE_TELEMETRY
#include "telemetry/functions.h"
#endif

/* define parameters necessary to generate the baserel info hash table interface */
typedef struct BaserelInfoEntry
{
	Oid reloid;
	Hypertable *ht;

	uint32 status; /* hash status */
} BaserelInfoEntry;

#define SH_PREFIX BaserelInfo
#define SH_ELEMENT_TYPE BaserelInfoEntry
#define SH_KEY_TYPE Oid
#define SH_KEY reloid
#define SH_EQUAL(tb, a, b) ((a) == (b))
#define SH_HASH_KEY(tb, key) murmurhash32(key)
#define SH_SCOPE static
#define SH_DECLARE
#define SH_DEFINE

// We don't need most of the generated functions and there is no way to not
// generate them.
#ifdef __GNUC__
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wunused-function"
#endif

// Generate the baserel info hash table functions.
#include "lib/simplehash.h"
#ifdef __GNUC__

#pragma GCC diagnostic pop
#endif

void _planner_init(void);
void _planner_fini(void);

/*
 * PG19 replaced get_relation_info_hook with build_simple_rel_hook. Adopt the
 * new name on older versions so the hook variable and its install/restore code
 * are version independent; only the callback signature differs.
 */
#if PG19_LT
typedef get_relation_info_hook_type build_simple_rel_hook_type;
#define build_simple_rel_hook get_relation_info_hook
#endif

static planner_hook_type prev_planner_hook;
static set_rel_pathlist_hook_type prev_set_rel_pathlist_hook;
static build_simple_rel_hook_type prev_get_relation_info_hook;
static create_upper_paths_hook_type prev_create_upper_paths_hook;
static void cagg_reorder_groupby_clause(RangeTblEntry *subq_rte, Index rtno, List *outer_sortcl,
										List *outer_tlist);

/*
 * We mark range table entries (RTEs) in a query with TS_CTE_EXPAND if we'd like
 * to control table expansion ourselves. We exploit the ctename for this purpose
 * since it is not used for regular (base) relations.
 *
 * Note that we cannot use this mark as a general way to identify hypertable
 * RTEs. Child RTEs, for instance, will inherit this value from the parent RTE
 * during expansion. While we can prevent this happening in our custom table
 * expansion, we also have to account for the case when our custom expansion
 * is turned off with a GUC.
 */
static const char *TS_CTE_EXPAND = "ts_expand";
static const char *TS_FK_EXPAND = "ts_fk_expand";
static const char *TS_CTE_COMPRESSED_RELATION = "ts_compressed_relation";

/*
 * A simplehash hash table that records the chunks and their corresponding
 * hypertables, and also the plain baserels. We use it to tell whether a
 * relation is a hypertable chunk, inside the classify_relation function.
 * It is valid inside the scope of timescaledb_planner().
 * That function can be called recursively, e.g. when we evaluate a SQL function,
 * and this cache is initialized only at the top-level call.
 */
static struct BaserelInfo_hash *ts_baserel_info = NULL;

/*
 * Add information about a chunk to the baserel info cache. Used to cache the
 * chunk info at the plan time chunk exclusion.
 */
void
ts_add_baserel_cache_entry_for_chunk(Oid chunk_reloid, Hypertable *hypertable)
{
	Assert(hypertable != NULL);
	Assert(ts_baserel_info != NULL);

	Assert(ts_chunk_get_hypertable_id_by_reloid(chunk_reloid) == hypertable->fd.id);

	bool found = false;
	BaserelInfoEntry *entry = BaserelInfo_insert(ts_baserel_info, chunk_reloid, &found);
	if (found)
	{
		/* Already cached. */
		Assert(entry->ht != NULL);
		Assert(entry->ht->fd.id == hypertable->fd.id);
		return;
	}

	/* Fill the cache entry. */
	entry->ht = hypertable;
}

static void
rte_mark_for_expansion(RangeTblEntry *rte)
{
	Assert(rte->rtekind == RTE_RELATION);
	Assert(rte->ctename == NULL);
	rte->ctename = (char *) TS_CTE_EXPAND;
	/*
	 * Do not mark partitioned hypertables for inheritance, as Postgres
	 * is supposed to expand them.
	 */
	if (rte->relkind != RELKIND_PARTITIONED_TABLE)
	{
		rte->inh = false;
	}
}

static void
rte_mark_for_fk_expansion(RangeTblEntry *rte)
{
	Assert(rte->rtekind == RTE_RELATION);
	Assert(rte->ctename == NULL);
	rte->ctename = (char *) TS_FK_EXPAND;
	/*
	 * If this is for an FK lookup query inherit should be false
	 * initially for hypertables.
	 */
	Assert(!rte->inh);
}

void
ts_rte_mark_compressed_relation(RangeTblEntry *rte)
{
	Assert(rte->rtekind == RTE_RELATION);
	Assert(rte->ctename == NULL);
	rte->ctename = (char *) TS_CTE_COMPRESSED_RELATION;
}

static bool
ts_rte_is_compressed_relation(const RangeTblEntry *rte)
{
	return rte->ctename == TS_CTE_COMPRESSED_RELATION;
}

bool
ts_rte_is_marked_for_expansion(const RangeTblEntry *rte)
{
	if (NULL == rte->ctename)
	{
		return false;
	}

	if (rte->ctename == TS_CTE_EXPAND || rte->ctename == TS_FK_EXPAND)
	{
		return true;
	}

	return strcmp(rte->ctename, TS_CTE_EXPAND) == 0;
}

/*
 * Planner-global hypertable cache.
 *
 * Each invocation of the planner (and our hooks) should reference the same
 * cache object. Since we warm the cache when pre-processing the query (prior to
 * invoking the planner), we'd like to ensure that we use the same cache object
 * throughout the planning of that query so that we can trust that the cache
 * holds the objects it was warmed with. Since the planner can be invoked
 * recursively, we also need to stack and pop cache objects.
 */
static List *planner_hcaches = NIL;

static Cache *
planner_hcache_push(void)
{
	Cache *hcache = ts_hypertable_cache_pin();

	planner_hcaches = lcons(hcache, planner_hcaches);

	return hcache;
}

static void
planner_hcache_pop(bool release)
{
	Cache *hcache;

	Assert(list_length(planner_hcaches) > 0);

	hcache = linitial(planner_hcaches);

	planner_hcaches = list_delete_first(planner_hcaches);

	if (release)
	{
		ts_cache_release(&hcache);
		/* If we pop a stack and discover a new hypertable cache, the basrel
		 * cache can contain invalid entries, so we reset it. */
		if (planner_hcaches != NIL && hcache != linitial(planner_hcaches))
		{
			BaserelInfo_reset(ts_baserel_info);
		}
	}
}

static bool
planner_hcache_exists(void)
{
	return planner_hcaches != NIL;
}

static Cache *
planner_hcache_get(void)
{
	if (planner_hcaches == NIL)
	{
		return NULL;
	}

	return (Cache *) linitial(planner_hcaches);
}

/*
 * Get the Hypertable corresponding to the given relid.
 *
 * This function gets a hypertable from a pre-warmed hypertable cache. If
 * noresolve is specified (true), then it will do a cache-only lookup (i.e., it
 * will not try to scan metadata for a new entry to put in the cache). This
 * allows fast lookups during planning to also determine if something is _not_ a
 * hypertable.
 */
Hypertable *
ts_planner_get_hypertable(const Oid relid, const unsigned int flags)
{
	Cache *cache = planner_hcache_get();

	if (NULL == cache)
	{
		return NULL;
	}

	return ts_hypertable_cache_get_entry(cache, relid, flags);
}

bool
ts_rte_is_hypertable(const RangeTblEntry *rte)
{
	Hypertable *ht = ts_planner_get_hypertable(rte->relid, CACHE_FLAG_CHECK);

	return ht != NULL;
}

#define IS_UPDL_CMD(parse)                                                                         \
	((parse)->commandType == CMD_UPDATE || (parse)->commandType == CMD_DELETE)

typedef struct
{
	Query *rootquery;
	Query *current_query;
	PlannerInfo *root;
} PreprocessQueryContext;

static void preprocess_fk_checks(Query *query, Cache *hcache, PreprocessQueryContext *context);

void
replace_now_mock_walker(PlannerInfo *root, Node *clause, Oid funcid)
{
	/* whenever we encounter a FuncExpr with now(), replace it with the supplied funcid */
	switch (nodeTag(clause))
	{
		case T_FuncExpr:
		{
			if (is_valid_now_func(clause))
			{
				FuncExpr *fe = castNode(FuncExpr, clause);
				fe->funcid = funcid;
				return;
			}
			break;
		}
		case T_OpExpr:
		{
			ListCell *lc;
			OpExpr *oe = castNode(OpExpr, clause);
			foreach (lc, oe->args)
			{
				replace_now_mock_walker(root, (Node *) lfirst(lc), funcid);
			}
			break;
		}
		case T_BoolExpr:
		{
			ListCell *lc;
			BoolExpr *be = castNode(BoolExpr, clause);
			foreach (lc, be->args)
			{
				replace_now_mock_walker(root, (Node *) lfirst(lc), funcid);
			}
			break;
		}
		default:
			return;
	}
}

/*
 * Preprocess the query tree, including, e.g., subqueries.
 *
 * Preprocessing includes:
 *
 * 1. Identifying all range table entries (RTEs) that reference
 *    hypertables. This will also warm the hypertable cache for faster lookup
 *    of both hypertables (cache hit) and non-hypertables (cache miss),
 *    without having to scan the metadata in either case.
 *
 * 2. Turning off inheritance for hypertable RTEs that we expand ourselves.
 *
 * 3. Reordering of GROUP BY clauses for continuous aggregates.
 *
 * 4. Constifying now() expressions for primary time dimension.
 */
static bool
preprocess_query(Node *node, PreprocessQueryContext *context)
{
	if (node == NULL)
	{
		return false;
	}

	if (IsA(node, FromExpr) && ts_guc_enable_optimizations)
	{
		FromExpr *from = castNode(FromExpr, node);
		if (from->quals)
		{
			if (ts_guc_enable_now_constify)
			{
				from->quals =
					ts_constify_now(context->root, context->current_query->rtable, from->quals);
#ifdef TS_DEBUG
				/*
				 * only replace if GUC is also set. This is used for testing purposes only,
				 * so no need to change the output for other tests in DEBUG builds
				 */
				if (ts_current_timestamp_mock != NULL && strlen(ts_current_timestamp_mock) != 0)
				{
					Oid funcid_mock;
					const char *funcname = "ts_now_mock()";
					funcid_mock = DatumGetObjectId(
						DirectFunctionCall1(regprocedurein, CStringGetDatum(funcname)));
					replace_now_mock_walker(context->root, from->quals, funcid_mock);
				}
#endif
			}
			/*
			 * We only amend space constraints for UPDATE/DELETE and SELECT FOR UPDATE
			 * as for normal SELECT we use our own hypertable expansion which can handle
			 * constraints on hashed space dimensions without further help.
			 */
			if (context->current_query->commandType != CMD_SELECT ||
				context->current_query->rowMarks != NIL)
			{
				from->quals = ts_add_space_constraints(context->root,
													   context->current_query->rtable,
													   from->quals);
			}
		}
	}
	else if (IsA(node, Query))
	{
		Query *query = castNode(Query, node);
		Query *prev_query;
		Cache *hcache = planner_hcache_get();
		ListCell *lc;
		Index rti = 1;
		bool ret;

		if (ts_guc_enable_foreign_key_propagation)
		{
			preprocess_fk_checks(query, hcache, context);
		}

		foreach (lc, query->rtable)
		{
			RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
			Hypertable *ht;

			switch (rte->rtekind)
			{
				case RTE_SUBQUERY:
					if (ts_guc_enable_optimizations && ts_guc_enable_cagg_reorder_groupby &&
						query->commandType == CMD_SELECT)
					{
						/* applicable to selects on continuous aggregates */
						List *outer_tlist = query->targetList;
						List *outer_sortcl = query->sortClause;
						cagg_reorder_groupby_clause(rte, rti, outer_sortcl, outer_tlist);
					}
					break;
				case RTE_RELATION:
					/* This lookup will warm the cache with all hypertables in the query */
					ht = ts_hypertable_cache_get_entry(hcache, rte->relid, CACHE_FLAG_MISSING_OK);

					if (!ht)
					{
						/* To properly keep track of SELECT FROM ONLY <chunk> we
						 * have to mark the rte here because postgres will set
						 * rte->inh to false (when it detects the chunk has no
						 * children which is true for all our chunks) before it
						 * reaches set_rel_pathlist hook. But chunks from queries
						 * like SELECT ..  FROM ONLY <chunk> has rte->inh set to
						 * false and other chunks have rte->inh set to true.
						 * We want to distinguish between the two cases here by
						 * marking the chunk when rte->inh is true.
						 */
						Chunk *chunk =
							ts_chunk_get_by_relid_locked(rte->relid, NoLock, NULL, false);
						if (chunk && rte->inh)
						{
							rte_mark_for_expansion(rte);
						}
					}
					break;
				default:
					break;
			}
			rti++;
		}
		prev_query = context->current_query;
		context->current_query = query;
		ret = query_tree_walker(query, preprocess_query, context, 0);
		context->current_query = prev_query;
		return ret;
	}

	return expression_tree_walker(node, preprocess_query, context);
}

/*
 * Detect FOREIGN KEY lookup queries and mark the RTE for expansion.
 * Unfortunately postgres will create lookup queries for foreign keys
 * with `ONLY` preventing hypertable expansion. Only for declarative
 * partitioned tables the queries will be created without `ONLY`.
 * We try to detect these queries here and undo the `ONLY` flag for
 * these specific queries.
 *
 * The implementation of this on the postgres side can be found in
 * src/backend/utils/adt/ri_triggers.c
 */
static void
preprocess_fk_checks(Query *query, Cache *hcache, PreprocessQueryContext *context)
{
	/*
	 * RI_FKey_cascade_del
	 *
	 * DELETE FROM [ONLY] <fktable> WHERE $1 = fkatt1 [AND ...]
	 */
	if (query->commandType == CMD_DELETE && list_length(query->rtable) == 1 &&
		query->jointree->quals && IsA(query->jointree->quals, OpExpr) &&
		(context->root->glob->boundParams || query_contains_extern_params(query)))
	{
		RangeTblEntry *rte = linitial_node(RangeTblEntry, query->rtable);
		if (!rte->inh && rte->rtekind == RTE_RELATION)
		{
			Hypertable *ht =
				ts_hypertable_cache_get_entry(hcache, rte->relid, CACHE_FLAG_MISSING_OK);
			if (ht)
			{
				rte->inh = true;
			}
		}
	}

	/*
	 * RI_FKey_cascade_upd
	 *
	 *  UPDATE [ONLY] <fktable> SET fkatt1 = $1 [, ...]
	 *      WHERE $n = fkatt1 [AND ...]
	 */
	if (query->commandType == CMD_UPDATE && list_length(query->rtable) == 1 &&
		query->jointree->quals && IsA(query->jointree->quals, OpExpr) &&
		(context->root->glob->boundParams || query_contains_extern_params(query)))
	{
		RangeTblEntry *rte = linitial_node(RangeTblEntry, query->rtable);
		if (!rte->inh && rte->rtekind == RTE_RELATION)
		{
			Hypertable *ht =
				ts_hypertable_cache_get_entry(hcache, rte->relid, CACHE_FLAG_MISSING_OK);
			if (ht)
			{
				rte->inh = true;
			}
		}
	}

	/*
	 * RI_FKey_check
	 *
	 * The RI_FKey_check query string built is
	 *  SELECT 1 FROM [ONLY] <pktable> x WHERE pkatt1 = $1 [AND ...]
	 *       FOR KEY SHARE OF x
	 */
	if (query->commandType == CMD_SELECT && query->hasForUpdate &&
		list_length(query->rtable) == 1 &&
		(context->root->glob->boundParams || query_contains_extern_params(query)))
	{
		RangeTblEntry *rte = linitial_node(RangeTblEntry, query->rtable);
		if (!rte->inh && rte->rtekind == RTE_RELATION && rte->rellockmode == RowShareLock &&
			list_length(query->jointree->fromlist) == 1 && query->jointree->quals &&
			strcmp(rte->eref->aliasname, "x") == 0)
		{
			Hypertable *ht =
				ts_hypertable_cache_get_entry(hcache, rte->relid, CACHE_FLAG_MISSING_OK);
			if (ht)
			{
				rte_mark_for_fk_expansion(rte);
				if (TS_HYPERTABLE_HAS_COMPRESSION_ENABLED(ht))
				{
					query->rowMarks = NIL;
				}
			}
		}
	}
	/*
	 * RI_Initial_Check query
	 *
	 * The RI_Initial_Check query string built is:
	 *  SELECT fk.keycols FROM [ONLY] relname fk
	 *   LEFT OUTER JOIN [ONLY] pkrelname pk
	 *   ON (pk.pkkeycol1=fk.keycol1 [AND ...])
	 *   WHERE pk.pkkeycol1 IS NULL AND
	 * For MATCH SIMPLE:
	 *   (fk.keycol1 IS NOT NULL [AND ...])
	 * For MATCH FULL:
	 *   (fk.keycol1 IS NOT NULL [OR ...])
	 */
	if (query->commandType == CMD_SELECT && list_length(query->rtable) == 3)
	{
		RangeTblEntry *rte1 = linitial_node(RangeTblEntry, query->rtable);
		RangeTblEntry *rte2 = lsecond_node(RangeTblEntry, query->rtable);
		if (!rte1->inh && !rte2->inh && rte1->rtekind == RTE_RELATION &&
			rte2->rtekind == RTE_RELATION && strcmp(rte1->eref->aliasname, "fk") == 0 &&
			strcmp(rte2->eref->aliasname, "pk") == 0)
		{
			if (ts_hypertable_cache_get_entry(hcache, rte1->relid, CACHE_FLAG_MISSING_OK))
			{
				rte_mark_for_fk_expansion(rte1);
			}
			if (ts_hypertable_cache_get_entry(hcache, rte2->relid, CACHE_FLAG_MISSING_OK))
			{
				rte_mark_for_fk_expansion(rte2);
			}
		}
	}
}

static PlannedStmt *
timescaledb_planner(Query *parse, const char *query_string, int cursor_opts,
					ParamListInfo bound_params
#if PG19_GE
					,
					ExplainState *es
#endif
)
{
	PlannedStmt *stmt;
	ListCell *lc;
	/*
	 * Volatile is needed because these are the local variables that are
	 * modified between setjmp/longjmp calls.
	 */
	volatile bool reset_baserel_info = false;

	/*
	 * If we are in an aborted transaction, reject all queries.
	 * While this state will not happen during normal operation it
	 * can happen when executing plpgsql procedures.
	 */
	if (IsAbortedTransactionBlockState())
	{
		ereport(ERROR,
				(errcode(ERRCODE_IN_FAILED_SQL_TRANSACTION),
				 errmsg("current transaction is aborted, "
						"commands ignored until end of transaction block")));
	}

	planner_hcache_push();
	if (ts_baserel_info == NULL)
	{
		/*
		 * The calls to timescaledb_planner can be recursive (e.g. when
		 * evaluating an immutable SQL function at planning time). We want to
		 * create and destroy the per-query baserel info table only at the
		 * top-level call, hence this flag.
		 */
		reset_baserel_info = true;

		/*
		 * This is a per-query cache, so we create it in the current memory
		 * context for the top-level call of this function, which hopefully
		 * should exist for the duration of the query. Message or portal
		 * memory contexts could also be suitable, but they don't exist for
		 * SPI calls.
		 */
		ts_baserel_info = BaserelInfo_create(CurrentMemoryContext,
											 /* nelements = */ 1,
											 /* private_data = */ NULL);
	}

	PG_TRY();
	{
		PreprocessQueryContext context = { 0 };
		PlannerGlobal glob = {
			.boundParams = bound_params,
		};
		PlannerInfo root = {
			.glob = &glob,
		};

		context.root = &root;
		context.rootquery = parse;
		context.current_query = parse;

		if (ts_extension_is_loaded_and_not_upgrading())
		{
#ifdef USE_TELEMETRY
			ts_telemetry_function_info_gather(parse);
#endif
			if (ts_guc_enable_optimizations &&
				ts_cm_functions->continuous_agg_apply_rewrites_tsl != NULL)
			{
				context.rootquery = ts_cm_functions->continuous_agg_apply_rewrites_tsl(parse);
			}
			/*
			 * Preprocess the hypertables in the query and warm up the caches.
			 */
			preprocess_query((Node *) context.rootquery, &context);

			if (ts_guc_enable_optimizations)
			{
				ts_cm_functions->preprocess_query_tsl(context.rootquery, &cursor_opts);
			}
		}

		if (prev_planner_hook != NULL)
		{
			/* Call any earlier hooks */
			stmt = (prev_planner_hook) (context.rootquery,
										query_string,
										cursor_opts,
										bound_params
#if PG19_GE
										,
										es
#endif
			);
		}
		else
		{
			/* Call the standard planner */
			stmt = standard_planner(context.rootquery,
									query_string,
									cursor_opts,
									bound_params
#if PG19_GE
									,
									es
#endif
			);
		}

		if (ts_extension_is_loaded_and_not_upgrading())
		{
			/*
			 * Our top-level HypertableInsert plan node that wraps ModifyTable needs
			 * to have a final target list that is the same as the ModifyTable plan
			 * node, and we only have access to its final target list after
			 * set_plan_references() (setrefs.c) has run at the end of
			 * standard_planner. Therefore, we fixup the final target list for
			 * HypertableInsert here.
			 */
			ts_modify_hypertable_fixup_tlist(stmt->planTree);

			foreach (lc, stmt->subplans)
			{
				Plan *subplan = (Plan *) lfirst(lc);

				if (subplan)
				{
					ts_modify_hypertable_fixup_tlist(subplan);
				}
			}

			ts_cm_functions->tsl_postprocess_plan(stmt);
		}

		if (reset_baserel_info)
		{
			Assert(ts_baserel_info != NULL);
			BaserelInfo_destroy(ts_baserel_info);
			ts_baserel_info = NULL;
		}
	}
	PG_CATCH();
	{
		if (reset_baserel_info)
		{
			Assert(ts_baserel_info != NULL);
			BaserelInfo_destroy(ts_baserel_info);
			ts_baserel_info = NULL;
		}
		else
		{
			/* Drop entries that may point into this call's hypertable cache */
			BaserelInfo_reset(ts_baserel_info);
		}

		/* Pop the cache, but do not release since caches are auto-released on
		 * error */
		planner_hcache_pop(false);
		PG_RE_THROW();
	}
	PG_END_TRY();

	planner_hcache_pop(true);

	return stmt;
}

static RangeTblEntry *
get_parent_rte(const PlannerInfo *root, Index rti)
{
	ListCell *lc;

	/* Fast path when arrays are setup */
	if (root->append_rel_array != NULL && root->append_rel_array[rti] != NULL)
	{
		AppendRelInfo *appinfo = root->append_rel_array[rti];
		return planner_rt_fetch(appinfo->parent_relid, root);
	}

	foreach (lc, root->append_rel_list)
	{
		AppendRelInfo *appinfo = lfirst_node(AppendRelInfo, lc);

		if (appinfo->child_relid == rti)
		{
			return planner_rt_fetch(appinfo->parent_relid, root);
		}
	}

	return NULL;
}

/*
 * Fetch cached baserel entry. If it does not exists, create an entry for this
 * relid.
 * If this relid corresponds to a chunk, cache additional chunk
 * related metadata: like chunk_status and pointer to hypertable entry.
 * It is okay to cache a pointer to the hypertable, since this cache is
 * confined to the lifetime of the query and not used across queries.
 * If the parent relid is known, the caller can specify it to avoid the costly
 * lookup. Otherwise pass InvalidOid.
 */
static BaserelInfoEntry *
get_or_add_baserel_from_cache(Oid chunk_reloid, Oid parent_reloid)
{
	Hypertable *ht = NULL;
	/* First, check if this reloid is in cache. */
	bool found = false;
	BaserelInfoEntry *entry = BaserelInfo_lookup(ts_baserel_info, chunk_reloid);
	if (entry != NULL)
	{
		return entry;
	}

	if (OidIsValid(parent_reloid))
	{
		ht = ts_planner_get_hypertable(parent_reloid, CACHE_FLAG_CHECK);

#ifdef USE_ASSERT_CHECKING
		/* Sanity check on the caller-specified hypertable reloid. */
		int32 parent_hypertable_id = ts_chunk_get_hypertable_id_by_reloid(chunk_reloid);
		if (parent_hypertable_id != INVALID_HYPERTABLE_ID)
		{
			Assert(ts_hypertable_id_to_relid(parent_hypertable_id, false) == parent_reloid);

			if (ht != NULL)
			{
				Assert(ht->fd.id == parent_hypertable_id);
			}
		}
#endif
	}
	else
	{
		/* Hypertable reloid not specified by the caller, look it up by
		 * an expensive metadata scan.
		 */
		int32 hypertable_id = ts_chunk_get_hypertable_id_by_reloid(chunk_reloid);

		if (hypertable_id != INVALID_HYPERTABLE_ID)
		{
			/* Hypertable reloid not specified by the caller, look it up. */
			parent_reloid = ts_hypertable_id_to_relid(hypertable_id, /* return_invalid */ false);

			ht = ts_planner_get_hypertable(parent_reloid, CACHE_FLAG_NONE);
			Assert(ht != NULL);
			Assert(ht->fd.id == hypertable_id);
		}
	}

	/* Insert only after the lookups so an error cannot leave a half-filled entry */
	entry = BaserelInfo_insert(ts_baserel_info, chunk_reloid, &found);
	Assert(!found);
	entry->ht = ht;
	return entry;
}

/*
 * Classify a planned relation.
 *
 * This makes use of cache warming that happened during Query preprocessing in
 * the first planner hook.
 */
TsRelType
ts_classify_relation(const PlannerInfo *root, const RelOptInfo *rel, Hypertable **ht)
{
	Assert(ht != NULL);
	*ht = NULL;

	if (rel->reloptkind != RELOPT_BASEREL && rel->reloptkind != RELOPT_OTHER_MEMBER_REL)
	{
		return TS_REL_OTHER;
	}

	RangeTblEntry *rte = planner_rt_fetch(rel->relid, root);

	if (rte->relkind == RELKIND_FOREIGN_TABLE)
	{
		/*
		 * OSM chunk or other foreign chunk. We can't even access the
		 * fdw_private for it, because it's a foreign chunk managed by a
		 * different extension. Try to ignore it as much as possible.
		 */
		return TS_REL_OTHER;
	}

	if (!OidIsValid(rte->relid))
	{
		return TS_REL_OTHER;
	}

	if (rel->reloptkind == RELOPT_BASEREL)
	{
		/*
		 * To correctly classify relations in subqueries we cannot call
		 * ts_planner_get_hypertable with CACHE_FLAG_CHECK which includes
		 * CACHE_FLAG_NOCREATE flag because the rel might not be in cache yet.
		 */
		*ht = ts_planner_get_hypertable(rte->relid, CACHE_FLAG_MISSING_OK);

		if (*ht != NULL)
		{
			return TS_REL_HYPERTABLE;
		}

		/*
		 * This is either a chunk seen as a standalone table, a compressed chunk
		 * table, or a non-chunk baserel. We need a costly chunk metadata scan
		 * to distinguish between them, so we cache the result of this lookup to
		 * avoid doing it repeatedly.
		 */
		BaserelInfoEntry *entry = get_or_add_baserel_from_cache(rte->relid, InvalidOid);
		*ht = entry->ht;

		if (*ht)
		{
			/*
			 * Note that this works in a slightly weird way for compressed
			 * chunks expanded from a normal hypertable, always saying that they
			 * are standalone. In practice we filter them out by also checking
			 * that the respective hypertable is not an internal compression
			 * hypertable.
			 */
			return TS_REL_CHUNK_STANDALONE;
		}

		return TS_REL_OTHER;
	}

	Assert(rel->reloptkind == RELOPT_OTHER_MEMBER_REL);

	RangeTblEntry *parent_rte = get_parent_rte(root, rel->relid);

	/*
	 * An entry of reloptkind RELOPT_OTHER_MEMBER_REL might still
	 * be a hypertable or a chunk here if it was pulled up from a
	 * subquery as happens with UNION ALL for example. So we have to
	 * check for that to properly detect that pattern.
	 */
	if (parent_rte->rtekind == RTE_SUBQUERY)
	{
		*ht = ts_planner_get_hypertable(rte->relid,
										rte->inh ? CACHE_FLAG_MISSING_OK : CACHE_FLAG_CHECK);

		if (*ht)
		{
			return TS_REL_HYPERTABLE;
		}

		/*
		 * This is either a chunk seen as a standalone table or a non-chunk baserel.
		 * We need a costly chunk metadata scan to distinguish between them, so we
		 * cache the result of this lookup to avoid doing it repeatedly.
		 */
		BaserelInfoEntry *entry = get_or_add_baserel_from_cache(rte->relid, InvalidOid);
		*ht = entry->ht;

		if (*ht)
		{
			return TS_REL_CHUNK_STANDALONE;
		}

		return TS_REL_OTHER;
	}

	if (parent_rte->relid == rte->relid)
	{
		/*
		 * A PostgreSQL table expansion peculiarity -- "self child", the root
		 * table that is expanded as a child of itself. This happens when our
		 * expansion code is turned off.
		 */
		*ht = ts_planner_get_hypertable(rte->relid, CACHE_FLAG_CHECK);
		return *ht != NULL ? TS_REL_HYPERTABLE_CHILD : TS_REL_OTHER;
	}

	/*
	 * Either an other baserel or a chunk seen when expanding the hypertable.
	 * Use the baserel cache to determine what it is.
	 */
	BaserelInfoEntry *entry = get_or_add_baserel_from_cache(rte->relid, parent_rte->relid);
	*ht = entry->ht;
	if (*ht)
	{
		return TS_REL_CHUNK_CHILD;
	}

	return TS_REL_OTHER;
}

static inline bool
should_chunk_append(Hypertable *ht, PlannerInfo *root, RelOptInfo *rel, Path *path, bool ordered,
					int order_attno)
{
	if (!ts_guc_enable_chunk_append)
	{
		return false;
	}

	if ((root->parse->commandType == CMD_DELETE || root->parse->commandType == CMD_UPDATE) &&
		bms_num_members(root->all_baserels) > 1)
	{
		/*
		 * We only support chunk exclusion on UPDATE/DELETE when no JOIN is involved.
		 */
		return false;
	}

	if (path->param_info != NULL)
	{
		if (ordered)
		{
			/*
			 * Ordered ChunkAppend might create MergeAppend path for individual
			 * chunks when we have space partitioning or partial chunks. MergeAppend
			 * paths cannot be parameterized. Refuse to use parameterized ordered
			 * ChunkAppend altogether, because the more precise conditions are
			 * difficult to check.
			 */
			return false;
		}

		if (path->param_info->ppi_clauses != NIL)
		{
			/*
			 * If we have any clauses with join parameters, we can apply runtime
			 * chunk exclusion.
			 */
			return true;
		}

		/*
		 * The path can be parameterized but not have any parameterized clauses,
		 * effectively if it's a cross join written as LATERAL. Check the other
		 * conditions for chunk append in this case.
		 */
	}

	switch (nodeTag(path))
	{
		case T_AppendPath:
			/*
			 * If there are clauses that have mutable functions, or clauses that reference
			 * Params this Path might benefit from startup or runtime exclusion
			 */
			{
				AppendPath *append = castNode(AppendPath, path);
				ListCell *lc;

				/* Don't create ChunkAppend with no children */
				if (list_length(append->subpaths) == 0)
				{
					return false;
				}

				foreach (lc, rel->baserestrictinfo)
				{
					RestrictInfo *rinfo = (RestrictInfo *) lfirst(lc);

					if (contain_mutable_functions((Node *) rinfo->clause) ||
						ts_contains_external_param((Node *) rinfo->clause) ||
						ts_contains_join_param((Node *) rinfo->clause))
					{
						return true;
					}
				}
				return false;
				break;
			}
		case T_MergeAppendPath:
			/*
			 * Can we do ordered append
			 */
			{
				MergeAppendPath *merge = castNode(MergeAppendPath, path);
				PathKey *pk;
				ListCell *lc;

				if (!ordered || path->pathkeys == NIL || list_length(merge->subpaths) == 0)
				{
					return false;
				}

				/*
				 * Do not try to do ordered append if the OSM chunk range is noncontiguous
				 */
				if (ht && ts_hypertable_has_noncontiguous_osm_chunk(ht))
				{
					return false;
				}

				/*
				 * If we only have 1 child node there is no need for the
				 * ordered append optimization. We might still benefit from
				 * a ChunkAppend node here due to runtime chunk exclusion
				 * when we have non-immutable constraints.
				 */
				if (list_length(merge->subpaths) == 1)
				{
					foreach (lc, rel->baserestrictinfo)
					{
						RestrictInfo *rinfo = (RestrictInfo *) lfirst(lc);

						if (contain_mutable_functions((Node *) rinfo->clause) ||
							ts_contains_external_param((Node *) rinfo->clause) ||
							ts_contains_join_param((Node *) rinfo->clause))
						{
							return true;
						}
					}
					return false;
				}

				pk = linitial_node(PathKey, path->pathkeys);

				/*
				 * Check PathKey is compatible with Ordered Append ordering
				 * we created when expanding hypertable.
				 * Even though ordered is true on the RelOptInfo we have to
				 * double check that current Path fulfills requirements for
				 * Ordered Append transformation because the RelOptInfo may
				 * be used for multiple Paths.
				 */
				Expr *em_expr = ts_find_em_expr_for_rel(pk->pk_eclass, rel);

				/*
				 * If this is a join the ordering information might not be
				 * for the current rel and have no EquivalenceMember.
				 */

				if (!em_expr)
				{
					return false;
				}

				if (IsA(em_expr, Var) && castNode(Var, em_expr)->varattno == order_attno)
				{
					return true;
				}

				if (IsA(em_expr, FuncExpr) && list_length(path->pathkeys) == 1)
				{
					FuncExpr *func = castNode(FuncExpr, em_expr);
					FuncInfo *info = ts_func_cache_get_bucketing_func(func->funcid);
					Expr *transformed;

					if (info && info->sort_transform)
					{
						transformed = info->sort_transform(func);
						if (IsA(transformed, Var) &&
							castNode(Var, transformed)->varattno == order_attno)
						{
							return true;
						}
					}
				}

				return false;
				break;
			}
		default:
			return false;
	}
}

static inline bool
should_constraint_aware_append(PlannerInfo *root, Hypertable *ht, Path *path)
{
	/* Constraint-aware append currently expects children that scans a real
	 * "relation" (e.g., not an "upper" relation).
	 */
	if (root->parse->commandType != CMD_SELECT)
	{
		return false;
	}

	return ts_constraint_aware_append_possible(path);
}

static bool
rte_should_expand(const RangeTblEntry *rte)
{
	bool is_hypertable = ts_rte_is_hypertable(rte);

	return is_hypertable && !rte->inh && ts_rte_is_marked_for_expansion(rte) &&
		   rte->relkind != RELKIND_PARTITIONED_TABLE;
}

static void
expand_all_hypertables(PlannerInfo *root, RelOptInfo *rel, Index rti, RangeTblEntry *rte)
{
	bool set_pathlist_for_current_rel = false;
	double total_pages;
	bool expanded_some_hypertables = false;

	for (int i = 1; i < root->simple_rel_array_size; i++)
	{
		RangeTblEntry *in_rte = root->simple_rte_array[i];

		if (!in_rte)
		{
			/*
			 * Starting with PG18, an RTE can be removed due to self-join
			 * elimination optimization.
			 */
			continue;
		}

		if (rte_should_expand(in_rte) && root->simple_rel_array[i])
		{
			RelOptInfo *in_rel = root->simple_rel_array[i];
			Assert(in_rel != NULL);

			Hypertable *ht = ts_planner_get_hypertable(in_rte->relid, CACHE_FLAG_NOCREATE);
			Assert(ht != NULL);

			if (!IS_DUMMY_REL(in_rel))
			{
				ts_plan_expand_hypertable_chunks(ht, root, in_rel, in_rte->ctename != TS_FK_EXPAND);
			}

			in_rte->inh = true;
			expanded_some_hypertables = true;

			/*
			 * For DML target that is an inheritance parent, we need to properly
			 * create the row identity variables. Postgres didn't do this for us
			 * because we wanted to expand the inheritance hierarchy ourselves,
			 * and marked the table as inh = false to prevent expansion. Now just
			 * call the standard Postgres function to do this.
			 */
			if (bms_is_member(i, root->all_result_relids))
			{
				/*
				 * Side-effect of setting inh = false, Postgres might have included
				 * the hypertable into leaf_result_relids in latest PG versions.
				 * We remove it here because hypertable relation never contains
				 * any heap tuples. This is compatible with older versions
				 * which don't contain hypertable leaf result relid (its a no-op).
				 */
				root->leaf_result_relids = bms_del_member(root->leaf_result_relids, i);

				distribute_row_identity_vars(root);
			}

			if (IS_DUMMY_REL(in_rel))
			{
				continue;
			}

			/*
			 * An entry of reloptkind RELOPT_OTHER_MEMBER_REL might still
			 * be a hypertable here if it was pulled up from a subquery
			 * as happens with UNION ALL for example.
			 */
			if (in_rel->reloptkind == RELOPT_BASEREL ||
				in_rel->reloptkind == RELOPT_OTHER_MEMBER_REL)
			{
				Assert(in_rte->relkind == RELKIND_RELATION);
				ts_set_rel_size(root, in_rel, i, in_rte);
			}

			/* if we're activating inheritance during a hypertable's pathlist
			 * creation then we're past the point at which postgres will add
			 * paths for the children, and we have to do it ourselves. We delay
			 * the actual setting of the pathlists until after this loop,
			 * because set_append_rel_pathlist will eventually call this hook again.
			 */
			if (in_rte == rte)
			{
				Assert(rti == (Index) i);
				set_pathlist_for_current_rel = true;
			}
		}
	}

	if (!expanded_some_hypertables)
	{
		return;
	}

	total_pages = 0;
	for (int i = 1; i < root->simple_rel_array_size; i++)
	{
		RelOptInfo *brel = root->simple_rel_array[i];

		if (brel == NULL)
		{
			continue;
		}

		Assert(brel->relid == (Index) i); /* sanity check on array */

		if (IS_DUMMY_REL(brel))
		{
			continue;
		}

		if (IS_SIMPLE_REL(brel))
		{
			total_pages += (double) brel->pages;
		}
	}
	root->total_table_pages = total_pages;

	if (set_pathlist_for_current_rel)
	{
		rel->pathlist = NIL;
		rel->partial_pathlist = NIL;

		ts_set_append_rel_pathlist(root, rel, rti, rte);
	}
}

static void
apply_optimizations(PlannerInfo *root, TsRelType reltype, RelOptInfo *rel, RangeTblEntry *rte,
					Hypertable *ht)
{
	if (!ts_guc_enable_optimizations)
	{
		/*
		 * Decompression paths for compressed chunks must still be generated
		 * here, otherwise enable_optimizations = off would silently hide the
		 * data stored in the compressed chunk relation.
		 */
		if ((reltype == TS_REL_CHUNK_STANDALONE || reltype == TS_REL_CHUNK_CHILD) &&
			ts_cm_functions->set_rel_pathlist_query != NULL)
		{
			ts_cm_functions->set_rel_pathlist_query(root, rel, rel->relid, rte, ht);
		}
		return;
	}

	switch (reltype)
	{
		case TS_REL_HYPERTABLE_CHILD:
			/* empty table so nothing to optimize */
			break;
		case TS_REL_CHUNK_STANDALONE:
		case TS_REL_CHUNK_CHILD:
		{
			/*
			 * Since the sort optimization adds new paths to the rel it has
			 * to happen before any optimizations that replace pathlist.
			 */
			List *transformed_query_pathkeys = ts_sort_transform_get_pathkeys(root, rel);
			if (transformed_query_pathkeys != NIL)
			{
				List *orig_query_pathkeys = root->query_pathkeys;
				List *orig_sort_pathkeys = root->sort_pathkeys;
				List *orig_window_pathkeys = root->window_pathkeys;
				root->query_pathkeys = transformed_query_pathkeys;
				root->sort_pathkeys = transformed_query_pathkeys;
				root->window_pathkeys = transformed_query_pathkeys;

				/* Create index paths with transformed pathkeys */
				create_index_paths(root, rel);

				/*
				 * Call the TSL hooks with the transformed pathkeys as well, so
				 * that the decompression paths also use this optimization.
				 */
				if (ts_cm_functions->set_rel_pathlist_query != NULL)
				{
					ts_cm_functions->set_rel_pathlist_query(root, rel, rel->relid, rte, ht);
				}

				root->query_pathkeys = orig_query_pathkeys;
				root->sort_pathkeys = orig_sort_pathkeys;
				root->window_pathkeys = orig_window_pathkeys;

				/*
				 * change returned paths to use original pathkeys. have to go through
				 * all paths since create_index_paths might have modified existing
				 * pathkey. Always safe to do transform since ordering of
				 * transformed_query_pathkey implements ordering of
				 * orig_query_pathkeys.
				 */
				ts_sort_transform_replace_pathkeys(rel->pathlist,
												   transformed_query_pathkeys,
												   orig_query_pathkeys);
			}
			else
			{
				if (ts_cm_functions->set_rel_pathlist_query != NULL)
				{
					ts_cm_functions->set_rel_pathlist_query(root, rel, rel->relid, rte, ht);
				}
			}
			break;
		}
		default:
			break;
	}

	if (reltype == TS_REL_HYPERTABLE &&
		(root->parse->commandType == CMD_SELECT || root->parse->commandType == CMD_DELETE ||
		 root->parse->commandType == CMD_UPDATE))
	{
		TimescaleDBPrivate *private = ts_get_private_reloptinfo(rel);
		bool ordered = private->appends_ordered;
		int order_attno = private->order_attno;
		ListCell *lc;

		Assert(ht != NULL);

		foreach (lc, rel->pathlist)
		{
			Path **pathptr = (Path **) &lfirst(lc);

			switch (nodeTag(*pathptr))
			{
				case T_AppendPath:
				case T_MergeAppendPath:
					if (should_chunk_append(ht, root, rel, *pathptr, ordered, order_attno))
					{
						*pathptr =
							ts_chunk_append_path_create(root, rel, ht, *pathptr, false, ordered);
					}
					else if (should_constraint_aware_append(root, ht, *pathptr))
					{
						*pathptr = ts_constraint_aware_append_path_create(root, *pathptr);
					}
					break;
				default:
					break;
			}
		}

		foreach (lc, rel->partial_pathlist)
		{
			Path **pathptr = (Path **) &lfirst(lc);

			switch (nodeTag(*pathptr))
			{
				case T_AppendPath:
				case T_MergeAppendPath:
					if (should_chunk_append(ht, root, rel, *pathptr, false, 0))
					{
						*pathptr =
							ts_chunk_append_path_create(root, rel, ht, *pathptr, true, false);
					}
					else if (should_constraint_aware_append(root, ht, *pathptr))
					{
						*pathptr = ts_constraint_aware_append_path_create(root, *pathptr);
					}
					break;
				default:
					break;
			}
		}
	}
}

static bool
valid_hook_call(void)
{
	return ts_extension_is_loaded_and_not_upgrading() && planner_hcache_exists();
}

static bool
dml_involves_hypertable(PlannerInfo *root, Hypertable *ht, Index rti)
{
	Index result_rti = root->parse->resultRelation;
	RangeTblEntry *result_rte = planner_rt_fetch(result_rti, root);

	return result_rti == rti || ht->main_table_relid == result_rte->relid;
}

static void
timescaledb_set_rel_pathlist(PlannerInfo *root, RelOptInfo *rel, Index rti, RangeTblEntry *rte)
{
	TsRelType reltype;
	Hypertable *ht;

	/*
	 * Quick exit if this is a relation we're not interested in.
	 *
	 * If the rtekind is a named tuple store, it is a named tuple store *for*
	 * the relation rte->relid (e.g., a transition table for a trigger), but
	 * not the relation itself.
	 */
	if (!valid_hook_call() || rte->rtekind == RTE_NAMEDTUPLESTORE || !OidIsValid(rte->relid))
	{
		if (prev_set_rel_pathlist_hook != NULL)
		{
			(*prev_set_rel_pathlist_hook)(root, rel, rti, rte);
		}
		return;
	}

	reltype = ts_classify_relation(root, rel, &ht);

	/*
	 * Attach DeferredChunkAppend path for the (unexpanded) hypertable.
	 */
	if (reltype == TS_REL_HYPERTABLE && ht && ts_get_private_reloptinfo(rel)->deferred_chunk_append)
	{
		ts_deferred_chunk_append_add_path(root, rel, ht);
		if (prev_set_rel_pathlist_hook != NULL)
		{
			(*prev_set_rel_pathlist_hook)(root, rel, rti, rte);
		}
		return;
	}

	/*
	 * Check for unexpanded hypertable.
	 *
	 * We're going to expand all hypertables in the query when this hook is
	 * called for one of them. This control flow is somewhat unexpected, but
	 * unfortunately this is the best point available for some calculations,
	 * given the Postgres hook call sequence. Namely, we need a point where all
	 * hypertables are already expanded, but no paths are created yet, to update
	 * the PlannerInfo.total_table_pages which influences the index path cost.
	 */
	if (rte_should_expand(rte))
	{
		expand_all_hypertables(root, rel, rti, rte);

		Assert(!rte_should_expand(rte));
	}

	if (ts_guc_enable_optimizations)
	{
		ts_planner_constraint_cleanup(root, rel);
	}

	/* Call other extensions. Do it after table expansion. */
	if (prev_set_rel_pathlist_hook != NULL)
	{
		(*prev_set_rel_pathlist_hook)(root, rel, rti, rte);
	}

	switch (reltype)
	{
		case TS_REL_HYPERTABLE_CHILD:
			if (ts_guc_enable_optimizations && IS_UPDL_CMD(root->parse))
			{
				ts_planner_constraint_cleanup(root, rel);
			}
			break;

		case TS_REL_CHUNK_STANDALONE:
		case TS_REL_CHUNK_CHILD:
			if (IS_DUMMY_REL(rel))
			{
				break;
			}
			/* Check for UPDATE/DELETE/MERGE (DML) on compressed chunks */
			if ((IS_UPDL_CMD(root->parse) || root->parse->commandType == CMD_MERGE) &&
				dml_involves_hypertable(root, ht, rti))
			{
				if (ts_cm_functions->set_rel_pathlist_dml != NULL)
				{
					ts_cm_functions->set_rel_pathlist_dml(root, rel, rti, rte, ht);
				}
			}
			else
			{
				apply_optimizations(root, reltype, rel, rte, ht);
			}
			break;

		case TS_REL_HYPERTABLE:
			if (!rte->inh)
			{
				/*
				 * This happens with SELECT FROM ONLY hypertable or with an
				 * empty hypertable. Mark it as dummy, otherwise we'll get a
				 * scan on hypertable relation itself. It's always empty, so
				 * this scan is useless and looks misleading.
				 */
				mark_dummy_rel(rel);
			}
			else
			{
				apply_optimizations(root, reltype, rel, rte, ht);
			}
			break;

		default:
			apply_optimizations(root, reltype, rel, rte, ht);
			break;
	}
}

/* This hook is meant to editorialize about the information the planner gets
 * about a relation. We use it to attach our own metadata to hypertable and
 * chunk relations that we need during planning. We also expand hypertables
 * here. */
static void
timescaledb_get_relation_info(PlannerInfo *root, RelOptInfo *rel, bool inhparent)
{
	if (!valid_hook_call())
	{
		return;
	}

	RangeTblEntry *rte = planner_rt_fetch(rel->relid, root);

	/*
	 * Fast path for compressed relation built by ColumnarScan.
	 * Don't need to classify relation as we already know what it is.
	 */
	if (ts_rte_is_compressed_relation(rte))
	{
		ts_create_private_reloptinfo(rel);
		return;
	}

	Query *query = root->parse;
	Hypertable *ht;
	const TsRelType type = ts_classify_relation(root, rel, &ht);

	switch (type)
	{
		case TS_REL_HYPERTABLE:
		{
			/*
			 * The tables are not yet marked as dummy at this point, it happens
			 * after this hook is called. We have to have some special handling
			 * for dummy tables, but only at later stages.
			 */
			Assert(!IS_DUMMY_REL(rel));

			/*
			 * Postgres skips building rel->indexlist for a relation it
			 * considers an inheritance parent. But useless-join and self-join
			 * elimination need a populated indexlist to prove this relation is
			 * unique.
			 */
			if (ts_guc_enable_optimizations && inhparent)
			{
				ts_build_indexlist(root, rel);
			}

#if PG17_GE
			/*
			 * Postgres also skips filling rel->notnullattnums for an
			 * inheritance parent. Fill it manually as well, it is used for e.g.
			 * removing the always-false null tests.
			 */
			if (inhparent)
			{
				Relation relation = table_open(rte->relid, NoLock);
				for (int i = 0; i < relation->rd_att->natts; i++)
				{
#if PG18_GE
					CompactAttribute *attr = TupleDescCompactAttr(relation->rd_att, i);

					Assert(attr->attnullability != ATTNULLABLE_UNKNOWN);

					if (attr->attnullability == ATTNULLABLE_VALID)
					{
						rel->notnullattnums = bms_add_member(rel->notnullattnums, i + 1);
					}
#else
					FormData_pg_attribute *attr = TupleDescAttr(relation->rd_att, i);

					if (attr->attnotnull)
					{
						rel->notnullattnums = bms_add_member(rel->notnullattnums, attr->attnum);
					}
#endif
				}
				table_close(relation, NoLock);
			}
#endif

			/*
			 * Mark hypertable RTEs we'd like to expand ourselves. We do this
			 * for hypertables participating SELECT, UPDATE and DELETE,
			 * including the target relation. The support for expanding target
			 * relation of MERGE is not implemented at the moment.
			 *
			 * For DeferredChunkAppend we don't expand during planning.
			 *
			 * The hypertables that are not expanded by our custom code here
			 * fall back to the standard Postgres inheritance hierarchy
			 * expansion.
			 *
			 * `inhparent` goes to false in two cases: a hypertable without
			 * chunks or a SELECT FROM ONLY hypertable.
			 */
			bool use_deferred_chunk_append =
				inhparent && ts_should_deferred_chunk_append(query, ht);
			if (use_deferred_chunk_append)
			{
				rte->inh = false;
			}
			else if (ts_guc_enable_optimizations && ts_guc_enable_constraint_exclusion &&
					 inhparent && rte->ctename == NULL)
			{
				if (rel->relid != (Index) query->resultRelation)
				{
					rte_mark_for_expansion(rte);
				}
				else if (IS_UPDL_CMD(query) && ts_guc_enable_hypertable_expansion_for_dml)
				{
					rte_mark_for_expansion(rte);
				}
			}

			ts_create_private_reloptinfo(rel)->deferred_chunk_append = use_deferred_chunk_append;

			if (ts_guc_enable_optimizations)
			{
				ts_plan_expand_timebucket_annotate(root, rel);
			}
			break;
		}
		case TS_REL_CHUNK_STANDALONE:
		case TS_REL_CHUNK_CHILD:
			ts_create_private_reloptinfo(rel);

			/*
			 * Querying a compressed chunk requires Community Edition that
			 * lives in the TSL module. Under the Apache license the TSL
			 * module is not available, so without this check the planner
			 * would only return the contents of the uncompressed chunk
			 * relation. Raise an error instead.
			 *
			 * Skip the chunk fetch when the hypertable has no compression at
			 * all: no chunk under it can be compressed, and opening the chunk
			 * relation here has observable side effects (schema USAGE checks
			 * fire before the parent's table-level ACL check).
			 */
			if (ts_license_is_apache() && TS_HYPERTABLE_HAS_COMPRESSION_ENABLED(ht))
			{
				const Chunk *chunk = ts_planner_chunk_fetch(root, rel);

				if (chunk != NULL && ts_chunk_is_compressed(chunk))
				{
					ereport(ERROR,
							(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							 errmsg("querying compressed data is not supported under the "
									"current \"timescaledb.license\""),
							 errdetail("Chunk \"%s\" is compressed and requires "
									   "the TimescaleDB Community Edition to query.",
									   get_rel_name(chunk->fd.relid)),
							 errhint("Set timescaledb.license to 'timescale' and install the "
									 "TimescaleDB Community Edition to query compressed data.")));
				}
			}

			/*
			 * We don't want to plan index scans on empty uncompressed tables of
			 * fully compressed chunks. It takes a lot of time, and these tables
			 * are empty anyway. Just reset the indexlist in this case. For
			 * uncompressed or partially compressed chunks, the uncompressed
			 * tables are not empty, so we plan the index scans as usual.
			 *
			 * Normally the index list is reset in ts_set_append_rel_pathlist(),
			 * based on the Chunk struct cached by our hypertable expansion, but
			 * in cases when these functions don't run, we have to do it here.
			 */
			const bool use_columnar_scan =
				ts_guc_debug_enable_columnarscan && TS_HYPERTABLE_HAS_COMPRESSION_ENABLED(ht);
			const bool is_standalone_chunk = (type == TS_REL_CHUNK_STANDALONE);
			const bool is_child_chunk_in_update =
				(type == TS_REL_CHUNK_CHILD) && IS_UPDL_CMD(query);

			if (use_columnar_scan && (is_standalone_chunk || is_child_chunk_in_update))
			{
				const Chunk *chunk = ts_planner_chunk_fetch(root, rel);

				if (!ts_chunk_is_partial(chunk) && ts_chunk_is_compressed(chunk))
				{
					rel->indexlist = NIL;
				}
			}
			break;
		case TS_REL_HYPERTABLE_CHILD:
			/* When postgres expands an inheritance tree it also adds the
			 * parent hypertable as child relation. Since for a hypertable the
			 * parent will never have any data we can mark this relation as
			 * dummy relation so it gets ignored in later steps. This is only
			 * relevant for code paths that use the postgres inheritance code
			 * as we don't include the hypertable as child when expanding the
			 * hypertable ourself.
			 */
			if (IS_UPDL_CMD(root->parse))
			{
				mark_dummy_rel(rel);
			}
			break;
		case TS_REL_OTHER:
			break;
	}
}

/*
 * The hook fires once per base relation. PG19 renamed it and passes the range
 * table entry, whereas earlier versions passed the relation OID and inhparent
 * flag; adapt the arguments to our shared implementation here.
 */
#if PG19_GE
static void
timescaledb_get_relation_info_hook(PlannerInfo *root, RelOptInfo *rel, RangeTblEntry *rte)
{
	if (prev_get_relation_info_hook != NULL)
	{
		prev_get_relation_info_hook(root, rel, rte);
	}

	timescaledb_get_relation_info(root, rel, rte->inh);
}
#else
static void
timescaledb_get_relation_info_hook(PlannerInfo *root, Oid relation_objectid, bool inhparent,
								   RelOptInfo *rel)
{
	if (prev_get_relation_info_hook != NULL)
	{
		prev_get_relation_info_hook(root, relation_objectid, inhparent, rel);
	}

	timescaledb_get_relation_info(root, rel, inhparent);
}
#endif

static bool
join_involves_hypertable(const PlannerInfo *root, const RelOptInfo *rel)
{
	int relid = -1;

	while ((relid = bms_next_member(rel->relids, relid)) >= 0)
	{
		const RangeTblEntry *rte = planner_rt_fetch(relid, root);

		if (rte != NULL)
		{
			/* This might give a false positive for chunks in case of PostgreSQL
			 * expansion since the ctename is copied from the parent hypertable
			 * to the chunk */
			return ts_rte_is_marked_for_expansion(rte);
		}
	}
	return false;
}

static bool
involves_hypertable(PlannerInfo *root, RelOptInfo *rel)
{
	if (rel->reloptkind == RELOPT_JOINREL)
	{
		return join_involves_hypertable(root, rel);
	}

	Hypertable *ht;
	return ts_classify_relation(root, rel, &ht) == TS_REL_HYPERTABLE;
}

/*
 * Replace ModifyTablePath paths on hypertables.
 *
 * From the ModifyTable description: "Each ModifyTable node contains
 * a list of one or more subplans, much like an Append node.  There
 * is one subplan per result relation."
 *
 * The subplans produce the tuples for INSERT, while the result relation is the
 * table we'd like to insert into.
 *
 * Conceptually, the plan modification looks like this:
 *
 * Original plan:
 *
 *		  ^
 *		  |
 *	[ ModifyTable ] -> resultRelation
 *		  ^
 *		  | Tuple
 *		  |
 *	  [ subplan ]
 *
 *
 * Modified plan:
 *
 *	[ ModifyHypertable ]
 *		  ^
 *		  |
 *	[ ModifyTable ] -> resultRelation
 *		  ^
 *		  | Tuple
 *		  |
 *	  [ subplan ]
 *
 */
static List *
replace_modify_hypertable_paths(PlannerInfo *root, List *pathlist, RelOptInfo *input_rel)
{
	List *new_pathlist = NIL;
	ListCell *lc;

	foreach (lc, pathlist)
	{
		Path *path = lfirst(lc);

		if (IsA(path, ModifyTablePath))
		{
			ModifyTablePath *mt = castNode(ModifyTablePath, path);
			RangeTblEntry *rte = planner_rt_fetch(mt->nominalRelation, root);
			Hypertable *ht = ts_planner_get_hypertable(rte->relid, CACHE_FLAG_CHECK);

			/* Check for DML on chunk directly */
			if (!ht)
			{
				/*
				 * For operations on internal compressed chunks we block modifications
				 * if the chunk belongs to a frozen chunk.
				 * Direct modifications of uncompressed chunks is intercepted by chunk
				 * tuple routing.
				 * In all other cases of direct modification of chunks we dont interfere
				 * and do not add a ModifyHypertable node.
				 */
				Oid uncompressed_relid = ts_relation_get_uncompressed_relid(rte->relid);
				if (OidIsValid(uncompressed_relid))
				{
					Chunk *uncompressed = ts_chunk_get_by_relid(uncompressed_relid, true);
					if (ts_chunk_is_frozen(uncompressed))
					{
						ereport(ERROR,
								(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
								 errmsg("cannot modify compressed chunk belonging to a frozen "
										"chunk")));
					}

					new_pathlist = lappend(new_pathlist, path);
					continue;
				}

				int32 hypertable_id = ts_chunk_get_hypertable_id_by_reloid(rte->relid);
				if (hypertable_id == INVALID_HYPERTABLE_ID)
				{
					/* Not a hypertable or chunk, continue */
					new_pathlist = lappend(new_pathlist, path);
					continue;
				}

				ht = ts_hypertable_get_by_id(hypertable_id);
			}

			switch (mt->operation)
			{
				case CMD_INSERT:
				case CMD_UPDATE:
				case CMD_DELETE:
				{
					path = ts_modify_hypertable_path_create(root, mt, input_rel);
					break;
				}
				case CMD_MERGE:
				{
					/*
					 * Create ModifyHypertable node for MERGE when:
					 * - INSERT actions need chunk tuple routing
					 * - Compressed chunks need decompression for correct
					 *   join evaluation of matched vs not-matched rows
					 * - Continuous aggregates need invalidation for
					 *   UPDATE/DELETE actions
					 */
					bool need_modify = (ht != NULL && TS_HYPERTABLE_HAS_COMPRESSION_ENABLED(ht));
					if (!need_modify && ht != NULL)
					{
						need_modify = ts_hypertable_has_continuous_aggregates(ht->fd.id);
					}
					if (!need_modify)
					{
						List *firstMergeActionList = linitial(mt->mergeActionLists);
						ListCell *l;
						foreach (l, firstMergeActionList)
						{
							MergeAction *action = (MergeAction *) lfirst(l);
							if (action->commandType == CMD_INSERT)
							{
								need_modify = true;
								break;
							}
						}
					}
					if (need_modify)
					{
						path = ts_modify_hypertable_path_create(root, mt, input_rel);
					}
					break;
				}
				default:
					break;
			}
		}

		new_pathlist = lappend(new_pathlist, path);
	}

	return new_pathlist;
}

/*
 * Move a projection below a single-chunk Append, MergeAppend or ChunkAppend, so
 * the chunk scan computes it and no Result node is needed.
 */
static void
push_projection_below_single_child_append(PlannerInfo *root, List *pathlist)
{
	ListCell *lc;
	foreach (lc, pathlist)
	{
		ProjectionPath *projection = lfirst(lc);
		if (!IsA(projection, ProjectionPath))
		{
			continue;
		}

		Path *append = projection->subpath;
		List *subpaths;
		if (IsA(append, AppendPath))
		{
			subpaths = castNode(AppendPath, append)->subpaths;
		}
		else if (IsA(append, MergeAppendPath))
		{
			subpaths = castNode(MergeAppendPath, append)->subpaths;
		}
		else if (ts_is_chunk_append_path(append))
		{
			subpaths = castNode(CustomPath, append)->custom_paths;
		}
		else
		{
			continue;
		}

		/* Skip appends with several chunks and projections already pushed down. */
		if (list_length(subpaths) != 1 || append->pathtarget == projection->path.pathtarget)
		{
			continue;
		}

		/* ChunkAppend can have a MergeAppend over the whole hypertable as child. */
		Path *child = linitial(subpaths);
		if (child->parent->reloptkind != RELOPT_OTHER_MEMBER_REL)
		{
			continue;
		}

		AppendRelInfo *appinfo = ts_get_appendrelinfo(root, child->parent->relid, false);

		PathTarget *child_target = copy_pathtarget(projection->path.pathtarget);
		child_target->exprs =
			castNode(List, adjust_appendrel_attrs(root, (Node *) child_target->exprs, 1, &appinfo));
		List *new_subpaths =
			list_make1(create_projection_path(root, child->parent, child, child_target));

		Path *new_append;
		if (IsA(append, AppendPath))
		{
			AppendPath *copy = makeNode(AppendPath);
			memcpy(copy, append, sizeof(AppendPath));
			copy->subpaths = new_subpaths;
			new_append = &copy->path;
		}
		else if (IsA(append, MergeAppendPath))
		{
			MergeAppendPath *copy = makeNode(MergeAppendPath);
			memcpy(copy, append, sizeof(MergeAppendPath));
			copy->subpaths = new_subpaths;
			new_append = &copy->path;
		}
		else
		{
			ChunkAppendPath *copy = ts_chunk_append_path_copy((ChunkAppendPath *) append,
															  new_subpaths,
															  projection->path.pathtarget);
			new_append = &copy->cpath.path;
		}
		new_append->pathtarget = projection->path.pathtarget;
		projection->subpath = new_append;
	}
}

static void
timescaledb_create_upper_paths_hook(PlannerInfo *root, UpperRelationKind stage,
									RelOptInfo *input_rel, RelOptInfo *output_rel, void *extra)
{
	Query *parse = root->parse;
	TsRelType reltype = TS_REL_OTHER;
	Hypertable *ht = NULL;

	if (prev_create_upper_paths_hook != NULL)
	{
		prev_create_upper_paths_hook(root, stage, input_rel, output_rel, extra);
	}

	if (!ts_extension_is_loaded_and_not_upgrading())
	{
		return;
	}

	if (input_rel != NULL)
	{
		reltype = ts_classify_relation(root, input_rel, &ht);
	}

	if (output_rel != NULL)
	{
		/* Modify for INSERTs on a hypertable */
		if (output_rel->pathlist != NIL)
		{
			output_rel->pathlist =
				replace_modify_hypertable_paths(root, output_rel->pathlist, input_rel);
		}
	}

	if (stage == UPPERREL_GROUP_AGG && output_rel != NULL && ts_guc_enable_optimizations &&
		input_rel != NULL && !IS_DUMMY_REL(input_rel) && involves_hypertable(root, input_rel))
	{
		if (parse->hasAggs)
		{
			ts_preprocess_first_last_aggregates(root, root->processed_tlist);
		}
	}

	/*
	 * Skip ORDERED and FINAL: they add input_rel paths to output_rel as they
	 * are, and add_path frees the ones that lose to a cheaper path while
	 * they are still in input_rel->pathlist. Test the stage first, since
	 * IS_DUMMY_REL also reads that list.
	 */
	if (stage != UPPERREL_ORDERED && stage != UPPERREL_FINAL && reltype == TS_REL_HYPERTABLE &&
		ts_guc_enable_optimizations && !IS_DUMMY_REL(input_rel))
	{
		push_projection_below_single_child_append(root, input_rel->pathlist);
		push_projection_below_single_child_append(root, input_rel->partial_pathlist);
	}

	if (ts_cm_functions->create_upper_paths_hook != NULL)
	{
		ts_cm_functions
			->create_upper_paths_hook(root, stage, input_rel, output_rel, reltype, ht, extra);
	}
}

static bool
contains_join_param_walker(Node *node, void *context)
{
	if (node == NULL)
	{
		return false;
	}

	if (IsA(node, Param) && castNode(Param, node)->paramkind == PARAM_EXEC)
	{
		return true;
	}

	return expression_tree_walker(node, contains_join_param_walker, context);
}

bool
ts_contains_join_param(Node *node)
{
	return contains_join_param_walker(node, NULL);
}

static bool
contains_external_param_walker(Node *node, void *context)
{
	if (node == NULL)
	{
		return false;
	}

	if (IsA(node, Param) && castNode(Param, node)->paramkind == PARAM_EXTERN)
	{
		return true;
	}

	return expression_tree_walker(node, contains_external_param_walker, context);
}

bool
ts_contains_external_param(Node *node)
{
	return contains_external_param_walker(node, NULL);
}

static List *
fill_missing_groupclause(List *new_groupclause, List *orig_groupclause)
{
	if (new_groupclause != NIL)
	{
		ListCell *gl;
		foreach (gl, orig_groupclause)
		{
			SortGroupClause *gc = lfirst_node(SortGroupClause, gl);

			if (list_member_ptr(new_groupclause, gc))
			{
				continue; /* already in list */
			}
			new_groupclause = lappend(new_groupclause, gc);
		}
	}
	return new_groupclause;
}

static bool
check_cagg_view_rte(RangeTblEntry *rte)
{
	ContinuousAgg *cagg = NULL;
	ListCell *rtlc;
	bool found = false;
	Query *viewq = rte->subquery;
	Assert(rte->rtekind == RTE_SUBQUERY);

	if (list_length(viewq->rtable) != 3) /* a view has 3 entries */
	{
		return false;
	}

	/* should cache this information for cont. aggregates */
	foreach (rtlc, viewq->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, rtlc);

		if (!OidIsValid(rte->relid))
		{
			break;
		}

		cagg = ts_continuous_agg_find_by_relid(rte->relid);
		if (cagg != NULL)
		{
			found = true;
		}
	}
	return found;
}

/* Note that it modifies the passed in Query
* select * from (select a, b, max(c), min(d) from ...
				 group by a, b)
  order by b;
* is transformed as
* SELECT * from (select a, b, max(c), min(d) from ..
*                 group by B desc, A  <------ note the change in order here
*              )
*  order by b desc;
*  we transform only if order by is a subset of group-by
* transformation is applicable only to continuous aggregates
* Parameters:
* subq_rte - rte for subquery (inner query that will be modified)
* outer_sortcl -- outer query's sort clause
* outer_tlist - outer query's target list
*/
static void
cagg_reorder_groupby_clause(RangeTblEntry *subq_rte, Index rtno, List *outer_sortcl,
							List *outer_tlist)
{
	bool not_found = true;
	Query *subq;
	ListCell *lc;
	Assert(subq_rte->rtekind == RTE_SUBQUERY);
	subq = subq_rte->subquery;
	if (outer_sortcl && subq->groupClause && subq->sortClause == NIL &&
		check_cagg_view_rte(subq_rte))
	{
		List *new_groupclause = NIL;
		/* we are going to modify this. so make a copy and use it
		 if we replace */
		List *subq_groupclause_copy = copyObject(subq->groupClause);
		foreach (lc, outer_sortcl)
		{
			SortGroupClause *outer_sc = (SortGroupClause *) lfirst(lc);
			TargetEntry *outer_tle = get_sortgroupclause_tle(outer_sc, outer_tlist);
			not_found = true;
			if (IsA(outer_tle->expr, Var) && ((Index) ((Var *) outer_tle->expr)->varno == rtno))
			{
				int outer_attno = ((Var *) outer_tle->expr)->varattno;
				TargetEntry *subq_tle = list_nth(subq->targetList, outer_attno - 1);
				if (subq_tle->ressortgroupref > 0)
				{
					/* get group clause corresponding to this */
					SortGroupClause *subq_gclause =
						get_sortgroupref_clause(subq_tle->ressortgroupref, subq_groupclause_copy);
					subq_gclause->sortop = outer_sc->sortop;
					subq_gclause->nulls_first = outer_sc->nulls_first;
#if PG18_GE
					/* Track sort direction in SortGroupClause
					 * https://github.com/postgres/postgres/commit/0d2aa4d4
					 */
					subq_gclause->reverse_sort = outer_sc->reverse_sort;
#endif
					Assert(subq_gclause->eqop == outer_sc->eqop);
					new_groupclause = lappend(new_groupclause, subq_gclause);
					not_found = false;
				}
			}
			if (not_found)
			{
				break;
			}
		}
		/* all order by found in group by clause */
		if (new_groupclause != NIL && not_found == false)
		{
			/* use new groupby clause for this subquery/view */
			subq->groupClause = fill_missing_groupclause(new_groupclause, subq_groupclause_copy);
		}
	}
}

/*
 * Add Sort over a given plan if it's not sufficiently ordered.
 */
Plan *
ts_add_sort_if_needed(PlannerInfo *root, Plan *plan, Path *path, List *pathkeys,
					  const AttrNumber *reqColIdx, double limit_tuples)
{
	int numsortkeys;
	AttrNumber *sortColIdx;
	Oid *sortOperators;
	Oid *collations;
	bool *nullsFirst;

	/* Compute sort column info, and adjust the child's tlist as needed */
	plan = ts_prepare_sort_from_pathkeys(plan,
										 pathkeys,
										 path->parent->relids,
										 reqColIdx,
										 true,
										 &numsortkeys,
										 &sortColIdx,
										 &sortOperators,
										 &collations,
										 &nullsFirst);

	/* Now, insert a Sort node if child isn't sufficiently ordered */
	if (!pathkeys_contained_in(pathkeys, path->pathkeys))
	{
		Sort *sort;

		Assert(!IsA(plan, Sort));
		sort = ts_make_sort(plan, numsortkeys, sortColIdx, sortOperators, collations, nullsFirst);
		ts_label_sort_with_costsize(root, sort, limit_tuples);
		plan = (Plan *) sort;
	}

	return plan;
}

void
_planner_init(void)
{
	prev_planner_hook = planner_hook;
	planner_hook = timescaledb_planner;
	prev_set_rel_pathlist_hook = set_rel_pathlist_hook;
	set_rel_pathlist_hook = timescaledb_set_rel_pathlist;

	prev_get_relation_info_hook = build_simple_rel_hook;
	build_simple_rel_hook = timescaledb_get_relation_info_hook;

	prev_create_upper_paths_hook = create_upper_paths_hook;
	create_upper_paths_hook = timescaledb_create_upper_paths_hook;
}

void
_planner_fini(void)
{
	planner_hook = prev_planner_hook;
	set_rel_pathlist_hook = prev_set_rel_pathlist_hook;
	build_simple_rel_hook = prev_get_relation_info_hook;
	create_upper_paths_hook = prev_create_upper_paths_hook;
}
