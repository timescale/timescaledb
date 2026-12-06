/*
 * This file and its contents are licensed under the Apache License 2.0.
 * Please see the included NOTICE for copyright information and
 * LICENSE-APACHE for a copy of the license.
 */

/*
 * A hypertable is normally expanded into one base relation per chunk at plan
 * time, which makes planning scale linearly with the chunk count. For a LIMIT
 * query that is unnecessary. This node lets the planner treat the hypertable as
 * a single relation and defers chunk enumeration and scanning to execution time,
 * where the LIMIT stops the scan early.
 */
#include <postgres.h>
#include <access/htup_details.h>
#include <access/stratnum.h>
#include <access/sysattr.h>
#include <access/table.h>
#include <access/xact.h>
#include <catalog/pg_operator.h>
#include <catalog/pg_type.h>
#include <commands/explain.h>
#include <executor/execdesc.h>
#include <executor/executor.h>
#include <executor/tuptable.h>
#include <miscadmin.h>
#include <nodes/bitmapset.h>
#include <nodes/extensible.h>
#include <nodes/nodeFuncs.h>
#include <optimizer/appendinfo.h>
#include <optimizer/cost.h>
#include <optimizer/optimizer.h>
#include <optimizer/pathnode.h>
#include <parser/analyze.h>
#include <parser/parse_relation.h>
#include <parser/parsetree.h>
#include <rewrite/rewriteManip.h>
#include <storage/lockdefs.h>
#include <tcop/dest.h>
#include <tcop/tcopprot.h>
#include <utils/builtins.h>
#include <utils/fmgroids.h>
#include <utils/guc.h>
#include <utils/lsyscache.h>
#include <utils/rel.h>
#include <utils/ruleutils.h>
#include <utils/snapmgr.h>
#include <utils/syscache.h>
#include <utils/timestamp.h>
#include <utils/typcache.h>

#include "compat/compat.h"
#if PG18_GE
#include <commands/explain_format.h>
#endif
#include "chunk.h"
#include "dimension.h"
#include "dimension_slice.h"
#include "guc.h"
#include "hypertable.h"
#include "nodes/deferred_chunk_append/deferred_chunk_append.h"
#include "scan_iterator.h"
#include "ts_catalog/catalog.h"
#include "utils.h"

/* Rows fetched per batch when there is no pushed LIMIT to bound it. */
#define DCA_FETCH_MAX_BATCH_SIZE 1000

/*
 * custom_private is a three-element list: an int list (indexed by the enum
 * below), the deparsed where-clause string (or NULL), and the deparsed ORDER BY
 * string pushed into each per-chunk query (or NULL).
 */
typedef enum
{
	DCA_PRIV_ORDERED = 0, /* 1 if ordered by the primary dimension */
	DCA_PRIV_LIMIT,		  /* rows to push into each per-chunk query, 0 = none */
	DCA_PRIV_DESCENDING,  /* 1 if chunk enumeration runs in descending dimension order */
	DCA_PRIV_COUNT
} DeferredChunkAppendPrivIndex;

/* DestReceiver that copies each fetched row into the scan's chunk_mcxt. */
typedef struct DeferredChunkAppendDest
{
	DestReceiver pub;
	DeferredChunkAppendState *state;
} DeferredChunkAppendDest;

static bool
dca_receive_slot(TupleTableSlot *slot, DestReceiver *self)
{
	DeferredChunkAppendState *state = ((DeferredChunkAppendDest *) self)->state;
	MemoryContext old = MemoryContextSwitchTo(state->chunk_mcxt);
	state->cur_tuples[state->cur_nrows++] = ExecCopySlotHeapTuple(slot);
	MemoryContextSwitchTo(old);
	return true;
}

static void
dca_dest_noop(DestReceiver *self)
{
}

static void
dca_dest_startup(DestReceiver *self, int operation, TupleDesc typeinfo)
{
}

static DestReceiver *
dca_create_dest(DeferredChunkAppendState *state)
{
	DeferredChunkAppendDest *dest = palloc0(sizeof(DeferredChunkAppendDest));
	dest->pub.receiveSlot = dca_receive_slot;
	dest->pub.rStartup = dca_dest_startup;
	dest->pub.rShutdown = dca_dest_noop;
	dest->pub.rDestroy = dca_dest_noop;
	dest->pub.mydest = DestNone;
	dest->state = state;
	return (DestReceiver *) dest;
}

static Plan *deferred_chunk_append_plan_create(PlannerInfo *root, RelOptInfo *rel,
											   CustomPath *best_path, List *tlist, List *clauses,
											   List *custom_plans);
static Node *deferred_chunk_append_state_create(CustomScan *cscan);
static void deferred_chunk_append_begin(CustomScanState *node, EState *estate, int eflags);
static TupleTableSlot *deferred_chunk_append_exec(CustomScanState *node);
static void deferred_chunk_append_end(CustomScanState *node);
static void deferred_chunk_append_rescan(CustomScanState *node);
static void deferred_chunk_append_explain(CustomScanState *node, List *ancestors, ExplainState *es);

static CustomPathMethods deferred_chunk_append_path_methods = {
	.CustomName = "DeferredChunkAppend",
	.PlanCustomPath = deferred_chunk_append_plan_create,
};

static CustomScanMethods deferred_chunk_append_plan_methods = {
	.CustomName = "DeferredChunkAppend",
	.CreateCustomScanState = deferred_chunk_append_state_create,
};

static CustomExecMethods deferred_chunk_append_exec_methods = {
	.CustomName = "DeferredChunkAppend",
	.BeginCustomScan = deferred_chunk_append_begin,
	.ExecCustomScan = deferred_chunk_append_exec,
	.EndCustomScan = deferred_chunk_append_end,
	.ReScanCustomScan = deferred_chunk_append_rescan,
	.ExplainCustomScan = deferred_chunk_append_explain,
};

/* Returns the leading ORDER BY key if it sorts by the primary dimension in the column's
 * default order, else NULL. */
static SortGroupClause *
primary_dimension_sort_key(const Query *query, const Hypertable *ht)
{
	if (query->sortClause == NIL)
	{
		return NULL;
	}

	const Dimension *dim = hyperspace_get_open_dimension(ht->space, 0);
	if (dim == NULL)
	{
		return NULL;
	}

	/* Only support single-column primary dimensions for now. */
	if (ht->space->num_dimensions != 1)
	{
		return NULL;
	}

	SortGroupClause *sgc = linitial_node(SortGroupClause, query->sortClause);
	TargetEntry *tle = get_sortgroupclause_tle(sgc, query->targetList);
	if (!tle || !IsA(tle->expr, Var))
	{
		return NULL;
	}

	Var *var = (Var *) tle->expr;
	if (var->varlevelsup != 0 || var->varattno != dim->column_attno)
	{
		return NULL;
	}

	/* A non-default operator could sort the dimension differently from the chunk
	 * range order, so require the type's default ordering. */
	TypeCacheEntry *tc = lookup_type_cache(var->vartype, TYPECACHE_LT_OPR | TYPECACHE_GT_OPR);
	if (sgc->sortop != tc->lt_opr && sgc->sortop != tc->gt_opr)
	{
		return NULL;
	}

	return sgc;
}

typedef struct QualSupportContext
{
	Index rtindex;
	Bitmapset *dimension_attnos;
	bool supported;
} QualSupportContext;

static bool
is_own_column(Var *var, QualSupportContext *ctx)
{
	return (Index) var->varno == ctx->rtindex && var->varlevelsup == 0 && var->varattno > 0;
}

static bool
qual_walker(Node *node, QualSupportContext *ctx)
{
	if (node == NULL)
	{
		return false;
	}

	switch (nodeTag(node))
	{
		case T_Var:
		{
			Var *var = (Var *) node;
			/* Only allow vars that reference non-dimension columns. */
			if (!is_own_column(var, ctx) || bms_is_member(var->varattno, ctx->dimension_attnos))
			{
				ctx->supported = false;
				return true;
			}
			return false;
		}

		case T_NullTest:
		{
			/* NullTest is fine even on dimension columns. */
			NullTest *nt = (NullTest *) node;
			if (IsA(nt->arg, Var) && is_own_column((Var *) nt->arg, ctx))
			{
				return false;
			}
			return expression_tree_walker(node, qual_walker, ctx);
		}

		case T_Const:
		{
			/*
			 * The walked expression is the WHERE clause after preprocessing,
			 * so eval_const_expressions has already run over it. That clause is
			 * deparsed into the per-chunk query once at plan time and parsed
			 * back for every scanned chunk, so every Const has to survive the
			 * round trip. That requires a literal syntax for its type, and we
			 * use pseudo-type as a proxy for it.
			 *
			 * A cstring Const comes from eval_const_expressions on a CoerceViaIO
			 * into any type whose input function is not immutable. It rewrites
			 * 'x'::text::myenum into 'x'::cstring::myenum
			 *
			 */
			Const *con = (Const *) node;
			if (get_typtype(con->consttype) == TYPTYPE_PSEUDO)
			{
				ctx->supported = false;
				return true;
			}
			return false;
		}

		case T_List:
		case T_OpExpr:
		case T_DistinctExpr:
		case T_NullIfExpr:
		case T_ScalarArrayOpExpr:
		case T_BoolExpr:
		case T_FuncExpr:
		case T_RelabelType:
		case T_CoerceViaIO:
		case T_ArrayCoerceExpr:
		case T_CoerceToDomain:
		case T_CaseExpr:
		case T_CaseTestExpr:
		case T_CoalesceExpr:
		case T_MinMaxExpr:
		case T_BooleanTest:
		case T_ArrayExpr:
		case T_RowExpr:
		case T_RowCompareExpr:
		case T_FieldSelect:
		case T_SubscriptingRef:
		case T_SQLValueFunction:
			return expression_tree_walker(node, qual_walker, ctx);

		default:
			ctx->supported = false;
			return true;
	}
}

static bool
deferred_chunk_append_quals_supported(Node *quals, Index rtindex, Bitmapset *dimension_attnos)
{
	if (quals == NULL)
	{
		return true;
	}
	QualSupportContext ctx = { .rtindex = rtindex,
							   .dimension_attnos = dimension_attnos,
							   .supported = true };
	qual_walker(quals, &ctx);
	return ctx.supported && !contain_volatile_functions(quals);
}

static bool
deferred_chunk_append_is_candidate(const Query *query, const Hypertable *ht)
{
	if (!ts_guc_enable_optimizations || !ts_guc_enable_deferred_chunk_append || ht == NULL)
	{
		return false;
	}

	/* Skip REPEATABLE READ / SERIALIZABLE for now */
	if (IsolationUsesXactSnapshot())
	{
		return false;
	}

	/* A non-contiguous OSM (tiered) chunk has no real place in the chunk order the
	 * scan walks, so skip the node when the hypertable has one. */
	if (ts_hypertable_has_noncontiguous_osm_chunk(ht))
	{
		return false;
	}

	if (query->commandType != CMD_SELECT || !query->limitCount ||
		query->limitOption != LIMIT_OPTION_COUNT)
	{
		return false;
	}

	if (query->hasAggs || query->groupClause || query->groupingSets || query->hasWindowFuncs ||
		query->distinctClause || query->setOperations || query->havingQual ||
		query->hasModifyingCTE || query->rowMarks || query->hasTargetSRFs)
	{
		return false;
	}

	/*
	 * Exactly one from-list entry.
	 */
	if (query->jointree == NULL || list_length(query->jointree->fromlist) != 1)
	{
		return false;
	}

	/*
	 * The single entry must be the hypertable itself as a plain relation reference.
	 */
	Node *fl = linitial(query->jointree->fromlist);
	if (!IsA(fl, RangeTblRef))
	{
		return false;
	}

	Index rtindex = ((RangeTblRef *) fl)->rtindex;
	RangeTblEntry *rte = rt_fetch(rtindex, query->rtable);
	if (rte->rtekind != RTE_RELATION || rte->relid != ht->main_table_relid ||
		rte->tablesample != NULL)
	{
		return false;
	}

	/*
	 * WHERE clause must not have constraints on dimension columns.
	 */
	Bitmapset *dimension_attnos = NULL;
	for (int i = 0; i < ht->space->num_dimensions; i++)
	{
		dimension_attnos = bms_add_member(dimension_attnos, ht->space->dimensions[i].column_attno);
	}
	if (!deferred_chunk_append_quals_supported(query->jointree->quals, rtindex, dimension_attnos))
	{
		return false;
	}

	/*
	 * RLS policies attach to the hypertable, not its chunks. Scanning chunks
	 * directly would bypass them, so bail out.
	 */
	if (rte->securityQuals != NIL || ts_has_row_security(ht->main_table_relid))
	{
		return false;
	}

	/*
	 * A view checks base-table permissions as the view owner (checkAsUser), but
	 * the per-chunk query runs as the current user. When the two differ that
	 * would enforce the wrong permissions, so bail out.
	 */
	if (rte->perminfoindex > 0)
	{
		RTEPermissionInfo *perminfo = getRTEPermissionInfo(query->rteperminfos, rte);
		if (OidIsValid(perminfo->checkAsUser) && perminfo->checkAsUser != GetUserId())
		{
			return false;
		}
	}

	/*
	 * Reject system-column references (ctid, tableoid, ...) for now
	 */
	Bitmapset *attrs = NULL;
	pull_varattnos((Node *) query->targetList, rtindex, &attrs);
	int x = -1;
	while ((x = bms_next_member(attrs, x)) >= 0)
	{
		if (x + FirstLowInvalidHeapAttributeNumber < 0)
		{
			return false;
		}
	}

	if (query->sortClause != NIL)
	{
		if (primary_dimension_sort_key(query, ht) == NULL)
		{
			return false;
		}

		/*
		 * Sort keys are pushed into each per-chunk query verbatim, so they must
		 * pass the WHERE-qual whitelist
		 */
		List *sort_exprs = NIL;
		ListCell *lc;
		foreach (lc, query->sortClause)
		{
			SortGroupClause *sgc = lfirst_node(SortGroupClause, lc);
			sort_exprs = lappend(sort_exprs, get_sortgroupclause_tle(sgc, query->targetList)->expr);
		}
		if (!deferred_chunk_append_quals_supported((Node *) sort_exprs, rtindex, NULL))
		{
			return false;
		}
	}

	return true;
}

bool
ts_should_deferred_chunk_append(const Query *query, const Hypertable *ht)
{
	bool used = deferred_chunk_append_is_candidate(query, ht);

#ifdef TS_DEBUG
	if (!used && ts_guc_debug_require_deferred_chunk_append == DRO_Require)
	{
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("DeferredChunkAppend not used when required by the "
						"debug_require_deferred_chunk_append GUC")));
	}
	if (used && ts_guc_debug_require_deferred_chunk_append == DRO_Forbid)
	{
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("DeferredChunkAppend used when forbidden by the "
						"debug_require_deferred_chunk_append GUC")));
	}
#endif

	return used;
}

/*
 * When the LIMIT (and OFFSET) are plain constants, offset+count can be pushed
 * into each per-chunk query.
 */
static int64
deferred_chunk_append_push_limit(const Query *query)
{
	Node *lc = query->limitCount;
	Node *lo = query->limitOffset;

	if (lc == NULL || !IsA(lc, Const) || ((Const *) lc)->consttype != INT8OID ||
		((Const *) lc)->constisnull)
	{
		return 0;
	}
	int64 count = DatumGetInt64(((Const *) lc)->constvalue);
	if (count < 0)
	{
		return 0;
	}

	int64 offset = 0;
	if (lo != NULL)
	{
		if (!IsA(lo, Const) || ((Const *) lo)->consttype != INT8OID || ((Const *) lo)->constisnull)
		{
			return 0; /* non-constant offset: don't push down */
		}
		offset = Max(DatumGetInt64(((Const *) lo)->constvalue), 0);
	}

	/* Don't push down if offset+count overflows, or exceeds the int push_limit. */
	int64 sum;
	if (pg_add_s64_overflow(count, offset, &sum) || sum > INT_MAX)
	{
		return 0;
	}
	return sum;
}

/*
 * Pin the GUCs affecting how literals are written, so the clause survives the
 * trip through text.
 */
static void
dca_set_literal_gucs(void)
{
	static const struct
	{
		const char *name;
		const char *value;
	} settings[] = {
		{ "extra_float_digits", "3" },			 { "DateStyle", "ISO" },
		{ "IntervalStyle", "postgres" },		 { "bytea_output", "hex" },
		{ "standard_conforming_strings", "on" }, { "array_nulls", "on" },
	};

	for (size_t i = 0; i < lengthof(settings); i++)
	{
		set_config_option(settings[i].name,
						  settings[i].value,
						  PGC_USERSET,
						  PGC_S_SESSION,
						  GUC_ACTION_SAVE,
						  true,
						  ERROR,
						  false);
	}
}

static char *
deferred_chunk_append_deparse_quals(RelOptInfo *rel, Oid ht_relid)
{
	if (rel->baserestrictinfo == NIL)
	{
		return NULL;
	}

	List *context = deparse_context_for(get_rel_name(ht_relid), ht_relid);
	StringInfoData buf;
	initStringInfo(&buf);

	ListCell *lc;
	foreach (lc, rel->baserestrictinfo)
	{
		RestrictInfo *ri = lfirst_node(RestrictInfo, lc);
		/* deparse_context_for resolves Vars against a single relation at varno 1. */
		Node *clause = (Node *) copyObject(ri->clause);
		ChangeVarNodes(clause, rel->relid, 1, 0);
		if (buf.len > 0)
		{
			appendStringInfoString(&buf, " AND ");
		}
		appendStringInfo(&buf, "(%s)", deparse_expression(clause, context, false, false));
	}

	return buf.data;
}

/* Deparse the full ORDER BY for the per-chunk query, following ruleutils
 * get_rule_orderby (implicit ASC, explicit DESC/USING/NULLS). */
static char *
deferred_chunk_append_deparse_orderby(const Query *query, RelOptInfo *rel, Oid ht_relid)
{
	List *context = deparse_context_for(get_rel_name(ht_relid), ht_relid);
	StringInfoData buf;
	initStringInfo(&buf);

	ListCell *lc;
	foreach (lc, query->sortClause)
	{
		SortGroupClause *sgc = lfirst_node(SortGroupClause, lc);
		TargetEntry *tle = get_sortgroupclause_tle(sgc, query->targetList);
		Node *expr = (Node *) copyObject(tle->expr);
		ChangeVarNodes(expr, rel->relid, 1, 0);

		if (buf.len > 0)
		{
			appendStringInfoString(&buf, ", ");
		}
		appendStringInfoString(&buf, deparse_expression(expr, context, false, false));

		Oid sortcoltype = exprType((Node *) tle->expr);
		TypeCacheEntry *typentry =
			lookup_type_cache(sortcoltype, TYPECACHE_LT_OPR | TYPECACHE_GT_OPR);

		if (sgc->sortop == typentry->lt_opr)
		{
			if (sgc->nulls_first)
			{
				appendStringInfoString(&buf, " NULLS FIRST");
			}
		}
		else if (sgc->sortop == typentry->gt_opr)
		{
			appendStringInfoString(&buf, " DESC");
			if (!sgc->nulls_first)
			{
				appendStringInfoString(&buf, " NULLS LAST");
			}
		}
		else
		{
			HeapTuple optup = SearchSysCache1(OPEROID, ObjectIdGetDatum(sgc->sortop));
			if (!HeapTupleIsValid(optup))
			{
				elog(ERROR, "cache lookup failed for operator %u", sgc->sortop);
			}
			Oid opnsp = ((Form_pg_operator) GETSTRUCT(optup))->oprnamespace;
			ReleaseSysCache(optup);

			appendStringInfo(&buf,
							 " USING OPERATOR(%s.%s)",
							 quote_identifier(get_namespace_name(opnsp)),
							 get_opname(sgc->sortop));
			appendStringInfoString(&buf, sgc->nulls_first ? " NULLS FIRST" : " NULLS LAST");
		}
	}

	return buf.data;
}

void
ts_deferred_chunk_append_add_path(PlannerInfo *root, RelOptInfo *rel, const Hypertable *ht)
{
	CustomPath *cpath = makeNode(CustomPath);
	bool descending = false;
	int64 push_limit = deferred_chunk_append_push_limit(root->parse);

	cpath->path.pathtype = T_CustomScan;
	cpath->path.parent = rel;
	cpath->path.pathtarget = rel->reltarget;
	cpath->path.rows = clamp_row_est(rel->rows);
	/* startup_cost = locate+open the first chunk */
	cpath->path.startup_cost = random_page_cost;
	/* total_cost grows with rows so an enclosing Limit scales it */
	cpath->path.total_cost = cpath->path.startup_cost + cpath->path.rows * 2 * cpu_tuple_cost;
	cpath->methods = &deferred_chunk_append_path_methods;

	SortGroupClause *sgc = primary_dimension_sort_key(root->parse, ht);
	if (sgc != NULL)
	{
		Oid sortcoltype =
			exprType((Node *) get_sortgroupclause_tle(sgc, root->parse->targetList)->expr);
		TypeCacheEntry *tc = lookup_type_cache(sortcoltype, TYPECACHE_GT_OPR);
		descending = (sgc->sortop == tc->gt_opr);
		/* Advertise the ORDER BY ordering we produce so no Sort is added. */
		cpath->path.pathkeys = root->sort_pathkeys;
	}
	else
	{
		cpath->path.pathkeys = NIL;
	}

	/* Deparse under a locked-down search_path so names come out fully qualified. */
	int save_nestlevel = NewGUCNestLevel();
	RestrictSearchPath();
	dca_set_literal_gucs();
	char *where_clause = deferred_chunk_append_deparse_quals(rel, ht->main_table_relid);
	char *order_by =
		sgc != NULL ?
			deferred_chunk_append_deparse_orderby(root->parse, rel, ht->main_table_relid) :
			NULL;
	AtEOXact_GUC(false, save_nestlevel);

	List *ints = list_make3_int(sgc != NULL, (int) push_limit, descending);
	cpath->custom_private =
		list_make3(ints,
				   where_clause != NULL ? (Node *) makeString(where_clause) : NULL,
				   order_by != NULL ? (Node *) makeString(order_by) : NULL);

	rel->pathlist = NIL;
	rel->partial_pathlist = NIL;
	add_path(rel, &cpath->path);
	set_cheapest(rel);
}

static Plan *
deferred_chunk_append_plan_create(PlannerInfo *root, RelOptInfo *rel, CustomPath *best_path,
								  List *tlist, List *clauses, List *custom_plans)
{
	CustomScan *cscan = makeNode(CustomScan);

	cscan->scan.plan.targetlist = tlist;
	cscan->scan.plan.qual = NIL;
	cscan->scan.scanrelid = rel->relid;
	cscan->flags = best_path->flags;
	cscan->custom_plans = custom_plans;
	cscan->custom_private = best_path->custom_private;
	cscan->custom_scan_tlist = NIL;
	cscan->methods = &deferred_chunk_append_plan_methods;

	return &cscan->scan.plan;
}

static Node *
deferred_chunk_append_state_create(CustomScan *cscan)
{
	DeferredChunkAppendState *state =
		(DeferredChunkAppendState *) newNode(sizeof(DeferredChunkAppendState), T_CustomScanState);

	state->css.methods = &deferred_chunk_append_exec_methods;

	List *ints = linitial(cscan->custom_private);
	Assert(list_length(ints) == DCA_PRIV_COUNT);
	state->ordered = list_nth_int(ints, DCA_PRIV_ORDERED) != 0;
	state->push_limit = list_nth_int(ints, DCA_PRIV_LIMIT);
	state->descending = list_nth_int(ints, DCA_PRIV_DESCENDING) != 0;

	Node *where_node = lsecond(cscan->custom_private);
	state->where_clause = where_node != NULL ? strVal(where_node) : NULL;

	Node *order_by_node = lthird(cscan->custom_private);
	state->order_by = order_by_node != NULL ? strVal(order_by_node) : NULL;

	return (Node *) state;
}

/*
 * Determine which columns to fetch from this scan's output targetlist
 */
static void
compute_fetch_columns(DeferredChunkAppendState *state, CustomScanState *node)
{
	Scan *scan = (Scan *) node->ss.ps.plan;
	TupleDesc desc = RelationGetDescr(node->ss.ss_currentRelation);
	Bitmapset *attrs = NULL;
	pull_varattnos((Node *) scan->plan.targetlist, scan->scanrelid, &attrs);

	/*
	 * A whole-row reference (attno 0) needs every column; expand it to all live
	 * columns so it goes through the same by-attno assignment as any other column
	 * set. (System columns, attno < 0, are rejected in ts_should_deferred_chunk_append.)
	 */
	bool whole_row = bms_is_member(0 - FirstLowInvalidHeapAttributeNumber, attrs);

	state->fetch_attnos = palloc(sizeof(AttrNumber) * desc->natts);
	state->num_fetch_attnos = 0;
	if (whole_row)
	{
		for (int a = 0; a < desc->natts; a++)
		{
			if (!TupleDescAttr(desc, a)->attisdropped)
			{
				state->fetch_attnos[state->num_fetch_attnos++] = a + 1;
			}
		}
	}
	else
	{
		int i = -1;
		while ((i = bms_next_member(attrs, i)) >= 0)
		{
			state->fetch_attnos[state->num_fetch_attnos++] =
				(AttrNumber) (i + FirstLowInvalidHeapAttributeNumber);
		}
	}
}

/* Shut down and free a per-chunk executor. */
static void
dca_close_qd(QueryDesc *qd)
{
	if (!qd->estate->es_finished)
	{
		ExecutorFinish(qd);
	}
	ExecutorEnd(qd);
	FreeQueryDesc(qd);
}

/* Shut down every executor still open (current chunk plus any kept for EXPLAIN). */
static void
dca_close_all_qds(DeferredChunkAppendState *state)
{
	if (state->cur_qd != NULL)
	{
		dca_close_qd(state->cur_qd);
		state->cur_qd = NULL;
	}
	ListCell *lc;
	foreach (lc, state->chunk_qds)
	{
		dca_close_qd((QueryDesc *) lfirst(lc));
	}
	state->chunk_qds = NIL;
}

/* Reset the scan position to the start */
static void
deferred_chunk_append_reset(DeferredChunkAppendState *state)
{
	dca_close_all_qds(state);
	state->cur_nrows = 0;
	state->cur_row = 0;
	state->have_last = false;
	if (state->chunk_mcxt != NULL)
	{
		MemoryContextReset(state->chunk_mcxt);
	}
}

static void
deferred_chunk_append_begin(CustomScanState *node, EState *estate, int eflags)
{
	DeferredChunkAppendState *state = (DeferredChunkAppendState *) node;
	Oid ht_relid = RelationGetRelid(node->ss.ss_currentRelation);

	compute_fetch_columns(state, node);
	state->chunk_mcxt = AllocSetContextCreate(estate->es_query_cxt,
											  "DeferredChunkAppend chunk",
											  ALLOCSET_DEFAULT_SIZES);
	state->dest = dca_create_dest(state);
	deferred_chunk_append_reset(state);

	state->scan_slot =
		MakeSingleTupleTableSlot(RelationGetDescr(node->ss.ss_currentRelation), &TTSOpsVirtual);

	/*
	 * Non-fetched columns are always NULL, and their isnull flags never change
	 * between rows, so set them once here instead of per row. Fetched positions
	 * are overwritten for every row.
	 */
	memset(state->scan_slot->tts_isnull,
		   true,
		   state->scan_slot->tts_tupleDescriptor->natts * sizeof(bool));

	state->hypertable_id = ts_hypertable_relid_to_id(ht_relid);
	state->primary_dimension_id = 0;
	if (state->ordered)
	{
		Hypertable *ht = ts_hypertable_get_by_id(state->hypertable_id);
		state->primary_dimension_id = hyperspace_get_open_dimension(ht->space, 0)->fd.id;
	}

	/*
	 * Cap the batch at DCA_FETCH_MAX_BATCH_SIZE
	 */
	state->batch_size = state->push_limit > 0 ? Min(state->push_limit, DCA_FETCH_MAX_BATCH_SIZE) :
												DCA_FETCH_MAX_BATCH_SIZE;
}

/*
 * Build the per-chunk query.
 */
static char *
deferred_chunk_append_chunk_sql(DeferredChunkAppendState *state, Oid ht_relid)
{
	TupleDesc desc = RelationGetDescr(state->css.ss.ss_currentRelation);
	char *qualified = quote_qualified_identifier(get_namespace_name(get_rel_namespace(ht_relid)),
												 get_rel_name(ht_relid));
	StringInfoData sql;

	initStringInfo(&sql);
	appendStringInfoString(&sql, "SELECT ");
	for (int i = 0; i < state->num_fetch_attnos; i++)
	{
		Form_pg_attribute att = TupleDescAttr(desc, state->fetch_attnos[i] - 1);
		appendStringInfo(&sql, "%s%s", i > 0 ? ", " : "", quote_identifier(NameStr(att->attname)));
	}
	appendStringInfo(&sql, " FROM %s", qualified);
	if (state->where_clause != NULL)
	{
		appendStringInfo(&sql, " WHERE %s", state->where_clause);
	}
	if (state->ordered)
	{
		appendStringInfo(&sql, " ORDER BY %s", state->order_by);
	}
	if (state->push_limit > 0)
	{
		appendStringInfo(&sql, " LIMIT %d", state->push_limit);
	}
	return sql.data;
}

/*
 * In ordered mode we scan dimension slices ordered by range_start.
 */
static Oid
next_chunk_reloid_ordered(DeferredChunkAppendState *state)
{
	/* A slice's chunk may have been dropped since the slice was read; skip such
	 * slices and keep going so a mid-scan drop can't truncate the result. Only
	 * return InvalidOid once the slices are exhausted. */
	for (;;)
	{
		StrategyNumber start_strategy = InvalidStrategy;
		int64 start_value = 0;
		if (state->have_last)
		{
			start_strategy = state->descending ? BTLessStrategyNumber : BTGreaterStrategyNumber;
			start_value = state->last_range_start;
		}

		ScanIterator it = ts_dimension_slice_scan_iterator_create(NULL, CurrentMemoryContext);
		ts_dimension_slice_scan_iterator_set_range(&it,
												   state->primary_dimension_id,
												   start_strategy,
												   start_value,
												   InvalidStrategy,
												   0);
		it.ctx.scandirection = state->descending ? BackwardScanDirection : ForwardScanDirection;
		ts_scan_iterator_start_scan(&it);

		TupleInfo *ti = ts_scan_iterator_next(&it);
		if (ti == NULL)
		{
			ts_scan_iterator_close(&it);
			return InvalidOid;
		}

		bool isnull;
		int32 chunk_id =
			DatumGetInt32(slot_getattr(ti->slot, Anum_dimension_slice_chunk_id, &isnull));
		state->last_range_start =
			DatumGetInt64(slot_getattr(ti->slot, Anum_dimension_slice_range_start, &isnull));
		state->have_last = true;
		ts_scan_iterator_close(&it);

		Oid reloid = ts_chunk_get_relid(chunk_id, /* missing_ok = */ true);
		if (OidIsValid(reloid))
		{
			return reloid;
		}
	}
}

/*
 * In unordered mode we scan chunks in creation_time DESC order, with id DESC as a
 * tie breaker. In theory creation_time could have duplicates so we need to account
 * for that.
 * We only need to guarantee that we visit all the chunks not that we visit them in
 * a particular order. Since we have an index on hyppertable_id, creation_time it
 * is convenient to use that index to iterate over the chunks.
 */
static Oid
next_chunk_reloid_unordered(DeferredChunkAppendState *state)
{
	ScanIterator it = ts_scan_iterator_create(CHUNK, AccessShareLock, CurrentMemoryContext);
	it.ctx.index =
		catalog_get_index(ts_catalog_get(), CHUNK, CHUNK_HYPERTABLE_ID_CREATION_TIME_INDEX);
	ts_scan_iterator_scan_key_init(&it,
								   Anum_chunk_hypertable_id_creation_time_idx_hypertable_id,
								   BTEqualStrategyNumber,
								   F_INT4EQ,
								   Int32GetDatum(state->hypertable_id));
	if (state->have_last)
	{
		ts_scan_iterator_scan_key_init(&it,
									   Anum_chunk_hypertable_id_creation_time_idx_creation_time,
									   BTLessEqualStrategyNumber,
									   F_TIMESTAMPTZ_LE,
									   TimestampTzGetDatum(state->last_creation_time));
	}
	it.ctx.scandirection = BackwardScanDirection;
	ts_scan_iterator_start_scan(&it);

	Oid best_reloid = InvalidOid;
	int32 best_id = 0;
	TimestampTz best_ct = 0;
	bool found = false;
	TupleInfo *ti;
	while ((ti = ts_scan_iterator_next(&it)) != NULL)
	{
		bool isnull;
		Oid r = DatumGetObjectId(slot_getattr(ti->slot, Anum_chunk_relid, &isnull));
		if (isnull || !OidIsValid(r))
		{
			continue;
		}
		int32 id = DatumGetInt32(slot_getattr(ti->slot, Anum_chunk_id, &isnull));
		TimestampTz ct =
			DatumGetTimestampTz(slot_getattr(ti->slot, Anum_chunk_creation_time, &isnull));

		/* Already returned: same creation_time and id >= last_id (ids descend within
		 * a tie, so everything from last_id up was already emitted). */
		if (state->have_last && ct == state->last_creation_time && id >= state->last_id)
		{
			continue;
		}
		/* Scan is creation_time-descending; once past the best group, later groups
		 * have a smaller creation_time and can't win. */
		if (found && ct < best_ct)
		{
			break;
		}
		/* Highest creation_time wins; highest id within it. */
		if (!found || id > best_id)
		{
			best_reloid = r;
			best_id = id;
			best_ct = ct;
			found = true;
		}
	}
	ts_scan_iterator_close(&it);

	if (found)
	{
		state->last_creation_time = best_ct;
		state->last_id = best_id;
		state->have_last = true;
	}
	return best_reloid;
}

/* Next chunk relation to scan, or InvalidOid when exhausted. */
static Oid
next_chunk_reloid(DeferredChunkAppendState *state)
{
	return state->ordered ? next_chunk_reloid_ordered(state) : next_chunk_reloid_unordered(state);
}

/*
 * Analyze the per-chunk query and retarget it from the hypertable to the chunk.
 *
 * The SQL names the hypertable because naming the chunk would check USAGE on
 * the chunk schema. Inheritance children do not require independent table or
 * schema permissions: the outer statement checks permissions on the hypertable,
 * so drop the inner permission information just like inheritance expansion does
 * for child RTEs.
 */
static Bitmapset *
deferred_chunk_append_translate_attnums(Bitmapset *attnums, AppendRelInfo *appinfo)
{
	Bitmapset *result = NULL;
	int col = -1;

	while ((col = bms_next_member(attnums, col)) >= 0)
	{
		AttrNumber attno = col + FirstLowInvalidHeapAttributeNumber;
		AttrNumber child_attno = attno;

		if (attno > 0)
		{
			Node *translation = list_nth(appinfo->translated_vars, attno - 1);
			Assert(translation != NULL && IsA(translation, Var));
			child_attno = ((Var *) translation)->varattno;
		}
		result = bms_add_member(result, child_attno - FirstLowInvalidHeapAttributeNumber);
	}
	return result;
}

static Query *
deferred_chunk_append_analyze_chunk_query(const char *sql, Relation ht_rel, Relation chunk_rel)
{
	List *parsetree = pg_parse_query(sql);
	RawStmt *raw = linitial_node(RawStmt, parsetree);
	Query *query = parse_analyze_fixedparams(raw, sql, NULL, 0, NULL);
	Index rtindex = 1;
	RangeTblEntry *rte;
	AppendRelInfo *appinfo;
	AppendRelInfo **appinfos;

	Assert(list_length(query->rtable) == 1);
	rte = rt_fetch(rtindex, query->rtable);
	Assert(rte->rtekind == RTE_RELATION && rte->relid == RelationGetRelid(ht_rel));

	appinfo = make_append_rel_info(ht_rel, chunk_rel, rtindex, rtindex);
	appinfos = &appinfo;
	query->targetList =
		(List *) adjust_appendrel_attrs(NULL, (Node *) query->targetList, 1, appinfos);
	query->jointree->quals =
		(Node *) adjust_appendrel_attrs(NULL, query->jointree->quals, 1, appinfos);

	/*
	 * The planner requires a permission info entry for a baserel. Keep it
	 * consistent while planning; it is removed from the finished plan before
	 * execution.
	 */
	RTEPermissionInfo *perminfo = getRTEPermissionInfo(query->rteperminfos, rte);
	perminfo->relid = RelationGetRelid(chunk_rel);
	perminfo->selectedCols =
		deferred_chunk_append_translate_attnums(perminfo->selectedCols, appinfo);
	rte->relid = RelationGetRelid(chunk_rel);
	rte->relkind = chunk_rel->rd_rel->relkind;
	/*
	 * Keep inh set so PostgreSQL expands the chunk as its own inheritance
	 * child. That gives the scanned relation the same shape and compression
	 * handling as the direct per-chunk queries this node used before.
	 */
	rte->securityQuals = NIL;

	/*
	 * Do not rewrite the retargeted query. Rewriting happens before inheritance
	 * expansion for a regular hypertable query, so rules or row-security policies
	 * attached directly to a chunk must not fire here.
	 */
	return query;
}

/*
 * Remove the chunk scan's permission check from the finished plan. The planner
 * requires permission information for a baserel, but execution must follow
 * inheritance semantics where only the hypertable's permissions are checked.
 */
static void
deferred_chunk_append_remove_chunk_perminfo(PlannedStmt *plan, Oid chunk_relid)
{
	RangeTblEntry *scan_rte = rt_fetch(1, plan->rtable);
	Index scan_perminfoindex;
	ListCell *lc;

	Assert(scan_rte->relid == chunk_relid);
	scan_perminfoindex = scan_rte->perminfoindex;
	Assert(scan_perminfoindex > 0);

	plan->permInfos = list_delete_nth_cell(plan->permInfos, scan_perminfoindex - 1);
	scan_rte->perminfoindex = 0;

	foreach (lc, plan->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
		if (rte->perminfoindex > scan_perminfoindex)
		{
			rte->perminfoindex--;
		}
	}
}

/*
 * Start an executor for the next chunk's per-chunk query. Returns false when
 * there are no more chunks.
 */
static bool
open_next_chunk(DeferredChunkAppendState *state)
{
	EState *estate = state->css.ss.ps.state;
	Relation ht_rel = state->css.ss.ss_currentRelation;
	Relation chunk_rel;
	Oid reloid;

	/*
	 * Chunks are enumerated from the catalog but only locked here. A concurrent
	 * drop_chunks/retention could have removed one in the meantime, so lock it
	 * with try_table_open and skip to the next chunk when it is already gone.
	 * The AccessShareLock is kept for the transaction and blocks a drop while we
	 * scan the chunk.
	 */
	for (;;)
	{
		reloid = next_chunk_reloid(state);
		if (!OidIsValid(reloid))
		{
			return false;
		}
		chunk_rel = try_table_open(reloid, AccessShareLock);
		if (chunk_rel != NULL)
		{
			break;
		}
	}
	state->chunks_scanned++;

	char *sql = deferred_chunk_append_chunk_sql(state, RelationGetRelid(ht_rel));

	/* Reparse under the same settings used to deparse the quals. */
	int save_nestlevel = NewGUCNestLevel();
	RestrictSearchPath();
	dca_set_literal_gucs();
	Query *query = deferred_chunk_append_analyze_chunk_query(sql, ht_rel, chunk_rel);
	AtEOXact_GUC(false, save_nestlevel);
	table_close(chunk_rel, NoLock);

	/* Plan under the caller's search_path so function bodies resolve as usual. */
	PlannedStmt *plan =
		pg_plan_query_compat(query, sql, CURSOR_OPT_FAST_PLAN | CURSOR_OPT_NO_SCROLL, NULL, NULL);
	deferred_chunk_append_remove_chunk_perminfo(plan, reloid);

	/* Use QueryDesc directly so we can control es_instrument. Allocate it in the
	 * query context so it outlives the chunk. */
	MemoryContext old = MemoryContextSwitchTo(estate->es_query_cxt);
	QueryDesc *qd = CreateQueryDesc(plan,
									sql,
									GetActiveSnapshot(),
									InvalidSnapshot,
									state->dest,
									NULL,
									NULL,
									estate->es_instrument);
	ExecutorStart(qd, 0);
	MemoryContextSwitchTo(old);
	state->cur_qd = qd;

	/* Per-chunk result row type is the same for every chunk; capture it once. */
	if (state->cur_tupdesc == NULL)
	{
		old = MemoryContextSwitchTo(estate->es_query_cxt);
		state->cur_tupdesc = CreateTupleDescCopy(qd->tupDesc);
		MemoryContextSwitchTo(old);
	}

	/* sql backs qd->sourceText for the executor's lifetime, so don't free it here. */
	return true;
}

/* Current chunk exhausted: under ANALYZE keep its executor (for EXPLAIN), else
 * shut it down. */
static void
close_current_chunk(DeferredChunkAppendState *state)
{
	QueryDesc *qd = state->cur_qd;
	ExecutorFinish(qd);

	if (qd->instrument_options != 0)
	{
		state->chunk_qds = lappend(state->chunk_qds, qd);
	}
	else
	{
		dca_close_qd(qd);
	}
	state->cur_qd = NULL;
}

/* Make the next row of the current chunk available in cur_tuples, refilling the
 * batch and advancing to the next chunk as needed. False when fully exhausted. */
static bool
next_chunk_row(DeferredChunkAppendState *state)
{
	for (;;)
	{
		if (state->cur_row < state->cur_nrows)
		{
			return true; /* buffered row available */
		}
		if (state->cur_qd == NULL && !open_next_chunk(state))
		{
			return false; /* no more chunks */
		}
		/* Fetch the next batch into cur_tuples via our receiver. */
		MemoryContextReset(state->chunk_mcxt);
		state->cur_tuples =
			MemoryContextAlloc(state->chunk_mcxt, sizeof(HeapTuple) * state->batch_size);
		state->cur_nrows = 0;
		state->cur_row = 0;
		ExecutorRun_compat(state->cur_qd, ForwardScanDirection, state->batch_size, false);
		/*
		 * A batch shorter than requested means the chunk query reached its end.
		 * Close the executor right away, running it again would start the scan
		 * over and hand us the same rows a second time.
		 */
		if (state->cur_nrows < (uint64) state->batch_size)
		{
			close_current_chunk(state);
		}
	}
}

static TupleTableSlot *
deferred_chunk_append_next(ScanState *ss)
{
	DeferredChunkAppendState *state = (DeferredChunkAppendState *) ss;

	if (!next_chunk_row(state))
	{
		return NULL;
	}

	HeapTuple tuple = state->cur_tuples[state->cur_row++];

	/*
	 * Assign the fetched columns to their hypertable attno; the rest stay NULL
	 * (isnull was set once in begin). Fetched column i+1 is fetch_attnos[i].
	 */
	TupleTableSlot *slot = state->scan_slot;
	ExecClearTuple(slot);
	for (int i = 0; i < state->num_fetch_attnos; i++)
	{
		bool isnull;
		Datum v = heap_getattr(tuple, i + 1, state->cur_tupdesc, &isnull);
		AttrNumber attno = state->fetch_attnos[i];
		slot->tts_values[attno - 1] = v;
		slot->tts_isnull[attno - 1] = isnull;
	}
	ExecStoreVirtualTuple(slot);

	/* Copy into the scan slot ExecScan projects from; this materializes the byref
	 * data so it survives resetting chunk_mcxt for the next batch. */
	ExecCopySlot(ss->ss_ScanTupleSlot, slot);
	return ss->ss_ScanTupleSlot;
}

static bool
deferred_chunk_append_recheck(ScanState *ss, TupleTableSlot *slot)
{
	return true;
}

static TupleTableSlot *
deferred_chunk_append_exec(CustomScanState *node)
{
	return ExecScan(&node->ss,
					(ExecScanAccessMtd) deferred_chunk_append_next,
					(ExecScanRecheckMtd) deferred_chunk_append_recheck);
}

static void
deferred_chunk_append_end(CustomScanState *node)
{
	DeferredChunkAppendState *state = (DeferredChunkAppendState *) node;

	dca_close_all_qds(state);
	if (state->scan_slot != NULL)
	{
		ExecDropSingleTupleTableSlot(state->scan_slot);
		state->scan_slot = NULL;
	}
	if (state->chunk_mcxt != NULL)
	{
		MemoryContextDelete(state->chunk_mcxt);
		state->chunk_mcxt = NULL;
	}
}

static void
deferred_chunk_append_rescan(CustomScanState *node)
{
	deferred_chunk_append_reset((DeferredChunkAppendState *) node);
}

/* Show the ORDER BY key (ordered mode) and, under ANALYZE, the number of chunks
 * the LIMIT visited followed by each chunk's actual per-chunk plan. */
static void
deferred_chunk_append_explain(CustomScanState *node, List *ancestors, ExplainState *es)
{
	DeferredChunkAppendState *state = (DeferredChunkAppendState *) node;

	if (state->ordered)
	{
		ExplainPropertyList("Order", list_make1(pstrdup(state->order_by)), es);
	}
	if (state->where_clause != NULL)
	{
		ExplainPropertyText("Filter", state->where_clause, es);
	}
	if (!es->analyze)
	{
		return;
	}

	ExplainPropertyInteger("Chunks Visited", NULL, state->chunks_scanned, es);

	/*
	 * ExplainPrintPlan overwrites the range table and deparse state on es.
	 * Use a copy of es so we don't clobber the caller's state.
	 */
	ExplainState chunk_es = *es;

	ListCell *lc;
	foreach (lc, state->chunk_qds)
	{
		ExplainPrintPlan(&chunk_es, (QueryDesc *) lfirst(lc));
	}
	if (state->cur_qd != NULL)
	{
		ExplainPrintPlan(&chunk_es, state->cur_qd);
	}
}

void
_deferred_chunk_append_init(void)
{
	TryRegisterCustomScanMethods(&deferred_chunk_append_plan_methods);
}
