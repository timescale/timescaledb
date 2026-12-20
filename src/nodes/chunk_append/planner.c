/*
 * This file and its contents are licensed under the Apache License 2.0.
 * Please see the included NOTICE for copyright information and
 * LICENSE-APACHE for a copy of the license.
 */

#include <postgres.h>
#include <catalog/pg_namespace.h>
#include <nodes/extensible.h>
#include <nodes/makefuncs.h>
#include <nodes/nodeFuncs.h>
#include <optimizer/appendinfo.h>
#include <optimizer/clauses.h>
#include <optimizer/optimizer.h>
#include <optimizer/pathnode.h>
#include <optimizer/paths.h>
#include <optimizer/placeholder.h>
#include <optimizer/planmain.h>
#include <optimizer/prep.h>
#include <optimizer/subselect.h>
#include <optimizer/tlist.h>
#include <parser/parsetree.h>

#include "guc.h"
#include "import/createplan.h"
#include "import/planner.h"
#include "nodes/chunk_append/chunk_append.h"
#include "nodes/chunk_append/transform.h"
#include "nodes/modify_hypertable.h"
#include "nodes/vector_agg.h"
#include "planner/planner.h"

static CustomScanMethods chunk_append_plan_methods = {
	.CustomName = "ChunkAppend",
	.CreateCustomScanState = ts_chunk_append_state_create,
};

bool
ts_is_chunk_append_plan(Plan *plan)
{
	return IsA(plan, CustomScan) &&
		   castNode(CustomScan, plan)->methods == &chunk_append_plan_methods;
}

void
_chunk_append_init(void)
{
	TryRegisterCustomScanMethods(&chunk_append_plan_methods);
}

/*
 * Adjust the exclusion clauses to the chunk scanned by this plan. Returns NIL
 * when the plan does not scan a chunk.
 */
static List *
make_chunk_clauses(PlannerInfo *root, List *exclusion_clauses, Scan *scan)
{
	List *chunk_clauses = NIL;
	ListCell *lc;

	if (scan == NULL || scan->scanrelid == 0)
	{
		return NIL;
	}

	AppendRelInfo *appinfo = ts_get_appendrelinfo(root, scan->scanrelid, false);

	foreach (lc, exclusion_clauses)
	{
		Node *clause = (Node *) ts_transform_cross_datatype_comparison(lfirst(lc));
		clause = adjust_appendrel_attrs(root, clause, 1, &appinfo);
		chunk_clauses = lappend(chunk_clauses, clause);
	}

	return chunk_clauses;
}

static bool
collect_params_walker(Node *node, void *context)
{
	if (node == NULL)
	{
		/* Continue walking the rest of the tree. */
		return false;
	}

	if (IsA(node, SubPlan))
	{
		/*
		 * Do not descend into a subplan because it is evaluated separately.
		 * The parameters that might be needed inside it are not valid at the
		 * ChunkAppend node. Continue walking the rest of the tree.
		 */
		return false;
	}

	if (IsA(node, Param))
	{
		List **collected_params = (List **) context;
		*collected_params = lappend(*collected_params, node);

		/* Continue walking the rest of the tree. */
		return false;
	}

	if (IsA(node, RestrictInfo))
	{
		return collect_params_walker((Node *) castNode(RestrictInfo, node)->clause, context);
	}

	return expression_tree_walker(node, collect_params_walker, context);
}

Plan *
ts_chunk_append_plan_create(PlannerInfo *root, RelOptInfo *rel, CustomPath *path, List *tlist,
							List *clauses, List *custom_plans)
{
	ListCell *lc_child;
	List *parent_clauses = NIL;
	List *chunk_ri_clauses = NIL;
	List *chunk_rt_indexes = NIL;
	List *hash_values = NIL;
	List *sort_options = NIL;
	List *custom_private = NIL;
	uint32 limit = 0;
	List *orig_tlist = NIL;

	ChunkAppendPath *capath = (ChunkAppendPath *) path;
	CustomScan *cscan = makeNode(CustomScan);

	cscan->flags = path->flags;
	cscan->methods = &chunk_append_plan_methods;
	cscan->scan.scanrelid = rel->relid;

	orig_tlist = ts_build_path_tlist(root, (Path *) path);
	tlist = orig_tlist;

	/*
	 * If this is a child of ModifyHypertable we need to adjust
	 * targetlists to not have any ROWID_VAR references as postgres
	 * asserts that scan targetlists do not have them in setrefs.c
	 *
	 * We keep orig_tlist unaltered to let adjust_appendrel_attrs()
	 * replace ROWID_VARs for chunks' targetlists (it would assert
	 * trying to modify a "wholerow" target entry that has already
	 * been adjusted by ts_replace_rowid_vars(); we see these in
	 * foreign tables).
	 */
	if (root->parse->commandType != CMD_SELECT)
	{
		tlist = ts_replace_rowid_vars(root, tlist, rel->relid);
	}

	cscan->scan.plan.targetlist = tlist;

	/*
	 * For parameterized paths (e.g., LATERAL joins), transform outer-relation
	 * Vars to NestLoop Params. We store clauses in custom_private rather than
	 * custom_exprs because chunk_ri_clauses reference chunk relations (after
	 * adjust_appendrel_attrs), but setrefs.c processing of custom_exprs expects
	 * Vars to reference the parent relation (scanrelid). Since custom_private
	 * bypasses setrefs, we must transform outer Vars to Params ourselves.
	 */
	if (path->path.param_info && root->curOuterRels)
	{
		List *transformed_clauses = NIL;
		ListCell *lc;
		foreach (lc, clauses)
		{
			RestrictInfo *rinfo = lfirst_node(RestrictInfo, lc);
			RestrictInfo *newrinfo = makeNode(RestrictInfo);

			memcpy(newrinfo, rinfo, sizeof(RestrictInfo));
			newrinfo->clause = (Expr *) ts_replace_nestloop_params(root, (Node *) rinfo->clause);
			transformed_clauses = lappend(transformed_clauses, newrinfo);
		}
		clauses = transformed_clauses;
	}

	/*
	 * We need to put all Params used by clauses to custom_exprs, so that
	 * SS_finalize_plan() builds a correct set of Params required by this node.
	 * Otherwise the Params won't be initialized before this node runs. We can't
	 * put the chunk exclusion clauses themselves into custom_exprs, because
	 * they are evaluated only by the Postgres constraint exclusion machinery
	 * against the constraints of a given chunk, and cannot be evaluated against
	 * this node's scan targetlist (for example, it can just not have the
	 * required variables).
	 *
	 * In most cases, this node just inherits the list of parameters from its
	 * children (per-chunk scans), but there are some corner cases where the
	 * parameterized clauses are removed from children but not from parent.
	 *
	 * We can't directly fill the Plan.extParam/allParam bitmaps now, because
	 * they are built later in the planning and will be overwritten.
	 */
	List *clause_params = NIL;
	collect_params_walker((Node *) clauses, (void *) &clause_params);

	ListCell *lc_plan, *lc_path;
	forboth (lc_path, path->custom_paths, lc_plan, custom_plans)
	{
		Plan *child_plan = lfirst(lc_plan);
		Path *child_path = lfirst(lc_path);

		/*
		 * A Sort cannot project, and its targetlist can hold resjunk sort
		 * columns that sortColIdx refers to. Leave it as is: its input already
		 * returns ChunkAppend's columns first, and ChunkAppend reads by position.
		 */
		if (IsA(child_plan, Sort))
		{
			continue;
		}

		/* push down targetlist to children */
		if (child_path->parent->reloptkind == RELOPT_OTHER_MEMBER_REL)
		{
			/* if this is an append child we need to adjust targetlist references */
			AppendRelInfo *appinfo = ts_get_appendrelinfo(root, child_path->parent->relid, false);

			child_plan->targetlist =
				castNode(List, adjust_appendrel_attrs(root, (Node *) orig_tlist, 1, &appinfo));
		}
		else
		{
			/*
			 * This can also be a MergeAppend path building the entire
			 * hypertable, in case we have a single partial chunk.
			 */
			child_plan->targetlist = tlist;
		}
	}

	if (path->path.pathkeys != NIL)
	{
		/*
		 * If this is an ordered append node we need to ensure the columns
		 * required for sorting are present in the targetlist and all children
		 * return sorted output. Children not returning sorted output will be
		 * wrapped in a sort node.
		 */
		int numCols;
		AttrNumber *sortColIdx;
		Oid *sortOperators;
		Oid *collations;
		bool *nullsFirst;
		List *pathkeys = path->path.pathkeys;
		List *sort_indexes = NIL;
		List *sort_ops = NIL;
		List *sort_collations = NIL;
		List *sort_nulls = NIL;
		int i;

		/* Compute sort column info, and adjust MergeAppend's tlist as needed */
		ts_prepare_sort_from_pathkeys(&cscan->scan.plan,
									  pathkeys,
									  path->path.parent->relids,
									  NULL,
									  true,
									  &numCols,
									  &sortColIdx,
									  &sortOperators,
									  &collations,
									  &nullsFirst);

		/*
		 * collect sort information to make available to explain
		 */
		for (i = 0; i < numCols; i++)
		{
			sort_indexes = lappend_oid(sort_indexes, sortColIdx[i]);
			sort_ops = lappend_oid(sort_ops, sortOperators[i]);
			sort_collations = lappend_oid(sort_collations, collations[i]);
			sort_nulls = lappend_oid(sort_nulls, nullsFirst[i]);
		}

		sort_options = list_make4(sort_indexes, sort_ops, sort_collations, sort_nulls);

		forboth (lc_path, path->custom_paths, lc_plan, custom_plans)
		{
			/*
			 * Replacing the child targetlist above can turn a Result node into a
			 * no-op, remove it then. A Result that still computes expressions
			 * must stay, since ChunkAppend reads the child output by position.
			 */
			if (IsA(lfirst(lc_plan), Result) &&
				castNode(Result, lfirst(lc_plan))->resconstantqual == NULL &&
				tlist_same_exprs(((Plan *) lfirst(lc_plan))->targetlist,
								 ((Plan *) lfirst(lc_plan))->lefttree->targetlist))
			{
				lfirst(lc_plan) = ((Plan *) lfirst(lc_plan))->lefttree;
			}

			/*
			 * This could be a MergeAppend due to space partitioning, or
			 * due to partially compressed chunks. The MergeAppend plan adds
			 * sort to it children, and has the proper sorting itself, so no
			 * need to do anything for it.
			 * We can also have plain chunk scans here which might require a
			 * Sort.
			 */
			if (!IsA(lfirst(lc_plan), MergeAppend))
			{
				lfirst(lc_plan) = ts_add_sort_if_needed(root,
														lfirst(lc_plan),
														lfirst(lc_path),
														path->path.pathkeys,
														sortColIdx,
														capath->limit_tuples);
			}
		}
	}

	/* decouple input tlist from output tlist in case output tlist gets modified later */
	cscan->custom_scan_tlist = list_copy(tlist);
	cscan->custom_plans = custom_plans;

	/*
	 * If we do either startup or runtime exclusion, we need to pass restrictinfo
	 * clauses into executor.
	 */
	if (capath->startup_exclusion || capath->runtime_exclusion_children)
	{
		List *exclusion_clauses = NIL;
		ListCell *lc;

		foreach (lc, clauses)
		{
			Expr *clause = castNode(RestrictInfo, lfirst(lc))->clause;

			exclusion_clauses = lappend(exclusion_clauses, clause);

			/*
			 * Clauses on a space partitioning column need an additional clause
			 * on the partition hash to be able to exclude chunks.
			 */
			Expr *hash_clause =
				ts_make_partition_hash_clause(root, root->parse->rtable, rel->relid, clause);

			if (hash_clause != NULL)
			{
				Node *value_hash = lsecond(castNode(OpExpr, hash_clause)->args);

				exclusion_clauses = lappend(exclusion_clauses, hash_clause);

				/* the hash of the value is computed once for all chunks */
				if (!IsA(value_hash, Const) && !contain_volatile_functions(value_hash) &&
					!contain_subplans(value_hash))
				{
					hash_values = list_append_unique(hash_values, value_hash);
				}
			}
		}

		/* keep the clauses for every chunk of a child */
		foreach (lc_child, cscan->custom_plans)
		{
			List *member_clauses = NIL;
			List *member_rt_indexes = NIL;
			ListCell *lc_member;

			foreach (lc_member, ts_chunk_append_get_members(lfirst(lc_child)))
			{
				Scan *scan = ts_chunk_append_get_scan_plan(lfirst(lc_member));

				member_clauses =
					lappend(member_clauses, make_chunk_clauses(root, exclusion_clauses, scan));
				member_rt_indexes =
					lappend_oid(member_rt_indexes, scan != NULL ? scan->scanrelid : 0);
			}

			chunk_ri_clauses = lappend(chunk_ri_clauses, member_clauses);
			chunk_rt_indexes = lappend(chunk_rt_indexes, member_rt_indexes);
		}

		Assert(list_length(cscan->custom_plans) == list_length(chunk_ri_clauses));
		Assert(list_length(chunk_ri_clauses) == list_length(chunk_rt_indexes));
	}

	/* pass down the parent clauses if doing parent exclusion */
	if (capath->runtime_exclusion_parent)
	{
		ListCell *lc;
		foreach (lc, clauses)
		{
			parent_clauses = lappend(parent_clauses, castNode(RestrictInfo, lfirst(lc))->clause);
		}
	}

	if (capath->pushdown_limit && capath->limit_tuples > 0)
	{
		limit = capath->limit_tuples;
	}

	custom_private = list_make1(list_make5_int(capath->startup_exclusion,
											   capath->runtime_exclusion_parent,
											   capath->runtime_exclusion_children,
											   limit,
											   capath->first_partial_path));
	custom_private = lappend(custom_private, chunk_ri_clauses);
	custom_private = lappend(custom_private, chunk_rt_indexes);
	custom_private = lappend(custom_private, sort_options);
	custom_private = lappend(custom_private, parent_clauses);
	custom_private = lappend(custom_private, hash_values);

	cscan->custom_private = custom_private;

	cscan->custom_exprs = clause_params;

	return &cscan->scan.plan;
}

/*
 * Get the plans of the chunks of a child. A MergeAppend combines the chunks of
 * a time slice of a space partitioned hypertable, any other child is a single
 * chunk.
 */
List *
ts_chunk_append_get_members(Plan *plan)
{
	if (IsA(plan, MergeAppend))
	{
		return castNode(MergeAppend, plan)->mergeplans;
	}

	return list_make1(plan);
}

Scan *
ts_chunk_append_get_scan_plan(Plan *plan)
{
	if (plan == NULL)
	{
		return NULL;
	}

	switch (nodeTag(plan))
	{
		case T_BitmapHeapScan:
		case T_BitmapIndexScan:
		case T_CteScan:
		case T_ForeignScan:
		case T_FunctionScan:
		case T_IndexOnlyScan:
		case T_IndexScan:
		case T_SampleScan:
		case T_SeqScan:
		case T_SubqueryScan:
		case T_TidScan:
		case T_ValuesScan:
		case T_WorkTableScan:
		case T_TidRangeScan:
			return (Scan *) plan;
		case T_CustomScan:
		{
			CustomScan *custom = castNode(CustomScan, plan);
			if (custom->scan.scanrelid > 0)
			{
				/*
				 * The custom plan node is a scan itself. This handles the
				 * ColumnarScan node.
				 */
				return (Scan *) plan;
			}

			if (strcmp(custom->methods->CustomName, VECTOR_AGG_NODE_NAME) == 0)
			{
				/*
				 * This is a vectorized aggregation node, we have to recurse
				 * into its child, similar to the normal aggregation node.
				 *
				 * Unfortunately we have to hardcode the node name here, because
				 * we can't depend on the TSL library.
				 */
				return ts_chunk_append_get_scan_plan(linitial(custom->custom_plans));
			}
			break;
		}
		case T_Sort:
		case T_Result:
		case T_Agg:
			if (plan->lefttree != NULL)
			{
				Assert(plan->righttree == NULL);
				/* Let ts_chunk_append_get_scan_plan handle the subplan */
				return ts_chunk_append_get_scan_plan(plan->lefttree);
			}
			break;
		default:
			break;
	}

	return NULL;
}
