/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#include <postgres.h>

#include <optimizer/appendinfo.h>
#include <optimizer/cost.h>
#include <optimizer/optimizer.h>
#include <optimizer/pathnode.h>
#include <optimizer/paths.h>
#include <optimizer/prep.h>
#include <optimizer/tlist.h>
#include <utils/selfuncs.h>

#include "chunkwise_agg.h"

#include "guc.h"
#include "import/planner.h"
#include "nodes/chunk_append/chunk_append.h"
#include "nodes/columnar_scan/columnar_scan.h"
#include "nodes/vector_agg/plan.h"
#include "planner.h"

/* Helper function to find the first node of the provided type in the pathlist of the relation */
static Node *
find_node(const RelOptInfo *relation, NodeTag type)
{
	ListCell *lc;
	foreach (lc, relation->pathlist)
	{
		Node *node = lfirst(lc);
		if (nodeTag(node) == type)
		{
			return node;
		}
	}

	return NULL;
}

/* Check if the relation already has a min/max path */
static bool
has_min_max_agg_path(const RelOptInfo *relation)
{
	return find_node(relation, T_MinMaxAggPath) != NULL;
}

/*
 * Get an an existing aggregation path for the given relation or NULL if no aggregation path exists.
 */
static AggPath *
get_existing_agg_path(const RelOptInfo *relation)
{
	Node *node = find_node(relation, T_AggPath);
	return node ? castNode(AggPath, node) : NULL;
}

/*
 * Get all subpaths from a Append, MergeAppend, or ChunkAppend path
 */
static void
get_subpaths_from_append_path(Path *path, List **subpaths, Path **append, Path **gather)
{
	if (IsA(path, AppendPath))
	{
		AppendPath *append_path = castNode(AppendPath, path);
		*subpaths = append_path->subpaths;
		*append = path;
		return;
	}

	if (IsA(path, MergeAppendPath))
	{
		MergeAppendPath *merge_append_path = castNode(MergeAppendPath, path);
		*subpaths = merge_append_path->subpaths;
		*append = path;
		return;
	}

	if (ts_is_chunk_append_path(path))
	{
		CustomPath *custom_path = castNode(CustomPath, path);
		*subpaths = custom_path->custom_paths;
		*append = path;
		return;
	}

	if (IsA(path, GatherPath))
	{
		*gather = path;
		get_subpaths_from_append_path(castNode(GatherPath, path)->subpath,
									  subpaths,
									  append,
									  /* gather = */ NULL);
		return;
	}

	if (IsA(path, GatherMergePath))
	{
		*gather = path;
		get_subpaths_from_append_path(castNode(GatherMergePath, path)->subpath,
									  subpaths,
									  append,
									  /* gather = */ NULL);
		return;
	}

	if (IsA(path, SortPath))
	{
		/* Can see GatherMerge -> Sort -> Partial HashAggregate in parallel plans. */
		get_subpaths_from_append_path(castNode(SortPath, path)->subpath, subpaths, append, gather);
		return;
	}

	if (IsA(path, AggPath))
	{
		/* Can see GatherMerge -> Sort -> Partial HashAggregate in parallel plans. */
		get_subpaths_from_append_path(castNode(AggPath, path)->subpath, subpaths, append, gather);
		return;
	}

	if (IsA(path, ProjectionPath))
	{
		ProjectionPath *projection = castNode(ProjectionPath, path);
		get_subpaths_from_append_path(projection->subpath, subpaths, append, gather);
		return;
	}

	/* Aggregation push-down is not supported for other path types so far */
}

/*
 * Copy an AppendPath and set new subpaths.
 */
static AppendPath *
copy_append_path(PlannerInfo *root, AppendPath *path, List *subpaths, PathTarget *pathtarget)
{
	AppendPath *newPath = makeNode(AppendPath);
	memcpy(newPath, path, sizeof(AppendPath));
	newPath->subpaths = subpaths;
	newPath->path.pathtarget = copy_pathtarget(pathtarget);

#if PG19_GE
	cost_append(newPath, root);
#else
	cost_append(newPath);
#endif

	return newPath;
}

/*
 * Copy a MergeAppendPath and set new subpaths.
 */
static MergeAppendPath *
copy_merge_append_path(PlannerInfo *root, MergeAppendPath *path, List *subpaths,
					   PathTarget *pathtarget)
{
	MergeAppendPath *newPath = create_merge_append_path(root,
														path->path.parent,
														subpaths,
#if PG19_GE
														path->child_append_relid_sets,
#endif
														path->path.pathkeys,
														NULL);

	newPath->path.param_info = path->path.param_info;
	newPath->path.pathtarget = copy_pathtarget(pathtarget);

	return newPath;
}

/*
 * Copy an append-like path and set new subpaths
 */
static Path *
copy_append_like_path(PlannerInfo *root, Path *path, List *new_subpaths, PathTarget *pathtarget)
{
	if (IsA(path, AppendPath))
	{
		AppendPath *append_path = castNode(AppendPath, path);
		AppendPath *new_append_path = copy_append_path(root, append_path, new_subpaths, pathtarget);
		return &new_append_path->path;
	}
	else if (IsA(path, MergeAppendPath))
	{
		MergeAppendPath *merge_append_path = castNode(MergeAppendPath, path);
		MergeAppendPath *new_merge_append_path =
			copy_merge_append_path(root, merge_append_path, new_subpaths, pathtarget);
		return &new_merge_append_path->path;
	}
	else if (ts_is_chunk_append_path(path))
	{
		CustomPath *custom_path = castNode(CustomPath, path);
		ChunkAppendPath *chunk_append_path = (ChunkAppendPath *) custom_path;
		ChunkAppendPath *new_chunk_append_path =
			ts_chunk_append_path_copy(chunk_append_path, new_subpaths, pathtarget);
		return &new_chunk_append_path->cpath.path;
	}
	else if (IsA(path, ProjectionPath))
	{
		/*
		 * Projection goes under partial aggregation, so here we can just ignore
		 * it.
		 */
		return copy_append_like_path(root,
									 castNode(ProjectionPath, path)->subpath,
									 new_subpaths,
									 pathtarget);
	}

	/* Should never happen, already checked by caller */
	Ensure(false, "unknown path type");
	pg_unreachable();
}

/*
 * Generate a partially sorted aggregated agg path on top of a path
 */
static AggPath *
create_sorted_partial_agg_path(PlannerInfo *root, Path *path, PathTarget *target,
							   double d_num_groups, GroupPathExtraData *extra_data)
{
	Query *parse = root->parse;

	/* Determine costs for aggregations */
	AggClauseCosts *agg_partial_costs = &extra_data->agg_partial_costs;

	bool is_sorted = pathkeys_contained_in(root->group_pathkeys, path->pathkeys);

	if (!is_sorted)
	{
		path = (Path *) create_sort_path(root, path->parent, path, root->group_pathkeys, -1.0);
	}

	AggPath *sorted_agg_path = create_agg_path(root,
											   path->parent,
											   path,
											   target,
											   parse->groupClause ? AGG_SORTED : AGG_PLAIN,
											   AGGSPLIT_INITIAL_SERIAL,
											   root->processed_groupClause,
											   NIL,
											   agg_partial_costs,
											   d_num_groups);

	return sorted_agg_path;
}

/*
 * Generate a partially hashed aggregated add path on top of a path
 */
static AggPath *
create_hashed_partial_agg_path(PlannerInfo *root, Path *path, PathTarget *target,
							   double d_num_groups, GroupPathExtraData *extra_data)
{
	/* Determine costs for aggregations */
	AggClauseCosts *agg_partial_costs = &extra_data->agg_partial_costs;

	AggPath *hash_path = create_agg_path(root,
										 path->parent,
										 path,
										 target,
										 AGG_HASHED,
										 AGGSPLIT_INITIAL_SERIAL,
										 root->processed_groupClause,
										 NIL,
										 agg_partial_costs,
										 d_num_groups);
	return hash_path;
}

/*
 * Add partially aggregated subpath
 */
static void
add_partially_aggregated_subpaths(PlannerInfo *root, PathTarget *input_target,
								  PathTarget *partial_grouping_target,
								  GroupPathExtraData *extra_data, Path *subpath,
								  List **sorted_paths, List **hashed_paths)
{
	/*
	 * Translate the targetlist after grouping for the chunk.
	 */
	AppendRelInfo *appinfo = ts_get_appendrelinfo(root, subpath->parent->relid, false);
	PathTarget *chunk_grouped_target = copy_pathtarget(partial_grouping_target);
	chunk_grouped_target->exprs =
		castNode(List,
				 adjust_appendrel_attrs(root,
										(Node *) chunk_grouped_target->exprs,
										/* nappinfos = */ 1,
										&appinfo));

	/*
	 * We might have to project before aggregation. In declarative partitioning
	 * planning, the projection is applied by apply_scanjoin_target_to_path().
	 */
	PathTarget *chunk_target_before_grouping = copy_pathtarget(input_target);
	chunk_target_before_grouping->exprs =
		castNode(List,
				 adjust_appendrel_attrs(root,
										(Node *) chunk_target_before_grouping->exprs,
										/* nappinfos = */ 1,
										&appinfo));

	/*
	 * Estimate the number of groups produced by this chunk's subpath using
	 * its own row count and statistics.
	 */
	double d_num_groups;
	if (root->processed_groupClause)
	{
		List *group_exprs = NIL;
		ListCell *lc;
		int i = 0;
		foreach (lc, chunk_grouped_target->exprs)
		{
			Index sgref = get_pathtarget_sortgroupref(chunk_grouped_target, i++);
			if (sgref && get_sortgroupref_clause_noerr(sgref, root->processed_groupClause) != NULL)
			{
				group_exprs = lappend(group_exprs, lfirst(lc));
			}
		}
		d_num_groups = estimate_num_groups(root, group_exprs, subpath->rows, NULL, NULL);
	}
	else
	{
		d_num_groups = 1;
	}

	/*
	 * Note that we cannot use apply_projection_to_path() here, because it might
	 * modify the targetlist of the projection-capable paths in place, which
	 * would cause a mismatch when these paths are used in another context.
	 *
	 * In case of ColumnarScan path, we can make a copy of it and push the
	 * projection down to it.
	 *
	 * In general, the projection here arises because the pathtarget of the
	 * table scans is determined early based on the reltarget which lists all
	 * used columns in attno order, and the pathtarget before grouping is
	 * computed later and has the grouping columns in front.
	 */
	if (ts_is_columnar_scan_path(subpath))
	{
		subpath = (Path *) copy_columnar_scan_path((ColumnarScanPath *) subpath);
		subpath->pathtarget = chunk_target_before_grouping;
	}
	else
	{
		subpath = (Path *)
			create_projection_path(root, subpath->parent, subpath, chunk_target_before_grouping);
	}

	Path *hash_input = subpath;
	bool charge_tuple_cost = false;
	if (enable_hashagg && (extra_data->flags & GROUPING_CAN_USE_HASH) &&
		(extra_data->flags & GROUPING_CAN_USE_SORT) && ts_guc_enable_vectorized_aggregation &&
		ts_guc_enable_bulk_decompression && ts_is_columnar_scan_path(subpath) &&
		pathkeys_contained_in(root->group_pathkeys, subpath->pathkeys) &&
		vector_agg_ordering_prevents_vectorization(subpath, chunk_grouped_target))
	{
		ColumnarScanPath *scan = (ColumnarScanPath *) subpath;
		charge_tuple_cost = scan->enable_bulk_decompression;

		/*
		 * Batch sorted merge disables bulk decompression. Hash aggregation
		 * does not need that order, so consider the plain scan of this chunk.
		 * The parent append accounts for sorting the partial results.
		 */
		Path *cheapest = subpath->parent->cheapest_total_path;
		if (scan->batch_sorted_merge && cheapest && ts_is_columnar_scan_path(cheapest) &&
			((ColumnarScanPath *) cheapest)->enable_bulk_decompression &&
			cheapest->param_info == subpath->param_info && cheapest->parallel_workers == 0 &&
			subpath->parallel_workers == 0 && !((ColumnarScanPath *) cheapest)->metadata_only)
		{
			hash_input = (Path *) copy_columnar_scan_path((ColumnarScanPath *) cheapest);
			hash_input->pathtarget = chunk_target_before_grouping;
			charge_tuple_cost = true;
		}
	}

	if (extra_data->flags & GROUPING_CAN_USE_SORT)
	{
		AggPath *agg_path = create_sorted_partial_agg_path(root,
														   subpath,
														   chunk_grouped_target,
														   d_num_groups,
														   extra_data);

		/*
		 * Unlike VectorAgg, scalar GroupAggregate needs a tuple per input
		 * row. Charge that work only to the ordered path, leaving startup
		 * and the underlying scan cost unchanged.
		 */
		if (charge_tuple_cost)
		{
			agg_path->path.total_cost += cpu_tuple_cost * subpath->rows;
		}

		*sorted_paths = lappend(*sorted_paths, (Path *) agg_path);
	}

	if (extra_data->flags & GROUPING_CAN_USE_HASH)
	{
		AggPath *agg_path = create_hashed_partial_agg_path(root,
														   hash_input,
														   chunk_grouped_target,
														   d_num_groups,
														   extra_data);

		*hashed_paths = lappend(*hashed_paths, (Path *) agg_path);
	}
}

/*
 * Generate a total aggregation path for partial aggregations.
 *
 * The generated paths contain partial aggregations (created by using AGGSPLIT_INITIAL_SERIAL).
 * These aggregations need to be finished by the caller by adding a node that performs the
 * AGGSPLIT_FINAL_DESERIAL step.
 *
 * The original path can be either parallel or non-parallel aggregation, and the
 * resulting path will be parallel accordingly.
 */
static void
generate_agg_pushdown_path(PlannerInfo *root, Path *cheapest_total_path, RelOptInfo *input_rel,
						   RelOptInfo *output_rel, RelOptInfo *partially_grouped_rel,
						   PathTarget *grouping_target, PathTarget *partial_grouping_target,
						   GroupPathExtraData *extra_data)
{
	/* Get subpaths */
	List *subpaths = NIL;
	Path *top_gather = NULL;
	Path *top_append = NULL;
	get_subpaths_from_append_path(cheapest_total_path, &subpaths, &top_append, &top_gather);

	/* No subpaths available or unsupported append node */
	if (subpaths == NIL)
	{
		return;
	}

	Assert(top_append != NULL);

	/* Can't push the aggregation below Gather if it is not parallel safe */
	if (top_gather != NULL && !partially_grouped_rel->consider_parallel)
	{
		return;
	}

	if (list_length(subpaths) < 2)
	{
		/*
		 * Doesn't make sense to add per-chunk aggregation paths if there's
		 * only one chunk.
		 */
		return;
	}

	/* Generate agg paths on top of the append children */
	List *sorted_subpaths = NIL;
	List *hashed_subpaths = NIL;

	ListCell *lc;
	foreach (lc, subpaths)
	{
		Path *subpath = lfirst(lc);

		/* Check if we have an append path under an append path (e.g., a partially compressed
		 * chunk. The first append path merges the chunk results. The second append path merges the
		 * uncompressed and the compressed part of the chunk).
		 *
		 * In this case, the partial aggregation needs to be pushed down below the lower
		 * append path.
		 */
		List *partially_compressed_paths = NIL;
		Path *partially_compressed_append = NULL;
		Path *partially_compressed_gather = NULL;
		get_subpaths_from_append_path(subpath,
									  &partially_compressed_paths,
									  &partially_compressed_append,
									  &partially_compressed_gather);
		Assert(partially_compressed_gather == NULL);

		if (partially_compressed_append != NULL)
		{
			List *partially_compressed_sorted = NIL;
			List *partially_compressed_hashed = NIL;

			ListCell *lc2;
			foreach (lc2, partially_compressed_paths)
			{
				Path *partially_compressed_path = lfirst(lc2);

				add_partially_aggregated_subpaths(root,
												  input_rel->reltarget,
												  partial_grouping_target,
												  extra_data,
												  partially_compressed_path,
												  &partially_compressed_sorted /* Result path */,
												  &partially_compressed_hashed /* Result path */);
			}

			if (extra_data->flags & GROUPING_CAN_USE_SORT)
			{
				sorted_subpaths = lappend(sorted_subpaths,
										  copy_append_like_path(root,
																partially_compressed_append,
																partially_compressed_sorted,
																partial_grouping_target));
			}

			if (extra_data->flags & GROUPING_CAN_USE_HASH)
			{
				hashed_subpaths = lappend(hashed_subpaths,
										  copy_append_like_path(root,
																partially_compressed_append,
																partially_compressed_hashed,
																partial_grouping_target));
			}
		}
		else
		{
			add_partially_aggregated_subpaths(root,
											  input_rel->reltarget,
											  partial_grouping_target,
											  extra_data,
											  subpath,
											  &sorted_subpaths /* Result paths */,
											  &hashed_subpaths /* Result paths */);
		}
	}

	/*
	 * Create new append paths.
	 *
	 * We make the cost-based choice of the plans already at the level of the
	 * partially grouped relation, i.e. Append of individual chunk-wise Partial
	 * Aggregate nodes. This is not entrely correct, because different kinds of
	 * Append might require another plan node before final aggregation (e.g. Sort),
	 * that can change the total cost significantly.
	 *
	 * We add the append over hashed partial aggregates first, and then the
	 * append over grouped partial aggregation. If they have similar cost and
	 * pathkeys, only the first of them survives. The hash aggregation can be
	 * disabled with a GUC, but the group aggregation cannot, so adding them in
	 * this order lets the user try both by changing the GUC.
	 */
	if (top_gather == NULL)
	{
		/*
		 * The original aggregation plan was non-parallel, so we're creating a
		 * non-parallel plan as well.
		 */
		if (hashed_subpaths != NIL)
		{
			add_path(partially_grouped_rel,
					 copy_append_like_path(root,
										   top_append,
										   hashed_subpaths,
										   partial_grouping_target));
		}

		if (sorted_subpaths != NIL)
		{
			add_path(partially_grouped_rel,
					 copy_append_like_path(root,
										   top_append,
										   sorted_subpaths,
										   partial_grouping_target));
		}
	}
	else
	{
		/*
		 * The cheapest aggregation plan was parallel, so we're creating a
		 * parallel plan as well.
		 */
		if (hashed_subpaths != NIL)
		{
			Path *path =
				copy_append_like_path(root, top_append, hashed_subpaths, partial_grouping_target);
			add_partial_path(partially_grouped_rel, path);
		}

		if (sorted_subpaths != NIL)
		{
			Path *path =
				copy_append_like_path(root, top_append, sorted_subpaths, partial_grouping_target);
			add_partial_path(partially_grouped_rel, path);
		}
	}
}

/*
 * Replan the aggregation and create a partial aggregation at chunk level and finalize the
 * aggregation on top of an append node.
 *
 * The functionality is inspired by PostgreSQL's create_partitionwise_grouping_paths() function
 *
 * Generated aggregation paths:
 *
 * Finalize Aggregate
 *   -> Append
 *      -> Partial Aggregation
 *        - Chunk 1
 *      ...
 *      -> Append of partially compressed chunk 2
 *         -> Partial Aggregation
 *             -> Scan on uncompressed part of chunk 2
 *         -> Partial Aggregation
 *             -> Scan on compressed part of chunk 2
 *      ...
 *      -> Partial Aggregation N
 *        - Chunk N
 */
void
tsl_pushdown_partial_agg(PlannerInfo *root, Hypertable *ht, RelOptInfo *input_rel,
						 RelOptInfo *output_rel, void *extra)
{
	Query *parse = root->parse;

	/* We are only interested in hypertables */
	if (!ht)
	{
		return;
	}

	/* Grouping sets are not supported by the partial aggregation pushdown */
	if (parse->groupingSets)
	{
		return;
	}

	/* Don't replan aggregation if we already have a MinMaxAggPath (e.g., created by
	 * ts_preprocess_first_last_aggregates) */
	if (has_min_max_agg_path(output_rel))
	{
		return;
	}

	Assert(extra != NULL);
	GroupPathExtraData *extra_data = (GroupPathExtraData *) extra;

	/* Determine the number of groups from the already planned aggregation */
	AggPath *existing_agg_path = get_existing_agg_path(output_rel);
	if (existing_agg_path == NULL)
	{
		return;
	}

	/* Don't replan aggregation if it contains already partials or non-serializable aggregates */
	if (root->hasNonPartialAggs || root->hasNonSerialAggs)
	{
		return;
	}

	/* Construct partial group agg upper relation */
	RelOptInfo *partially_grouped_rel =
		fetch_upper_rel(root, UPPERREL_PARTIAL_GROUP_AGG, input_rel->relids);
	partially_grouped_rel->consider_parallel = output_rel->consider_parallel;
	partially_grouped_rel->consider_startup = input_rel->consider_startup;
	partially_grouped_rel->reloptkind = input_rel->reloptkind;
	partially_grouped_rel->serverid = input_rel->serverid;
	partially_grouped_rel->userid = input_rel->userid;
	partially_grouped_rel->useridiscurrent = input_rel->useridiscurrent;
	partially_grouped_rel->fdwroutine = input_rel->fdwroutine;

	/* Build target list for partial aggregate paths */
	PathTarget *grouping_target = output_rel->reltarget;
	PathTarget *partial_grouping_target = ts_make_partial_grouping_target(root, grouping_target);
	partially_grouped_rel->reltarget = partial_grouping_target;

	/* Calculate aggregation costs */
	if (!extra_data->partial_costs_set)
	{
		/* Init costs */
		MemSet(&extra_data->agg_partial_costs, 0, sizeof(AggClauseCosts));
		MemSet(&extra_data->agg_final_costs, 0, sizeof(AggClauseCosts));

		/* partial phase */
		get_agg_clause_costs(root, AGGSPLIT_INITIAL_SERIAL, &extra_data->agg_partial_costs);

		/* final phase */
		get_agg_clause_costs(root, AGGSPLIT_FINAL_DESERIAL, &extra_data->agg_final_costs);

		extra_data->partial_costs_set = true;
	}

	/*
	 * For queries with LIMIT, the aggregated relation can have a path with low
	 * total cost, and a path with low startup cost. We must partialize both, so
	 * loop through the entire pathlist.
	 */
	ListCell *lc;
	foreach (lc, output_rel->pathlist)
	{
		Node *path = lfirst(lc);
		if (!IsA(path, AggPath))
		{
			/*
			 * Shouldn't happen, but here we work with arbitrary paths we don't
			 * control, so it's not an assertion.
			 */
			continue;
		}

		/* Generate the aggregation pushdown path */
		generate_agg_pushdown_path(root,
								   (Path *) path,
								   input_rel,
								   output_rel,
								   partially_grouped_rel,
								   grouping_target,
								   partial_grouping_target,
								   extra_data);
	}

	/* Replan aggregation if we were able to generate partially grouped rel paths */
	List *partially_grouped_paths =
		list_concat(partially_grouped_rel->pathlist, partially_grouped_rel->partial_pathlist);
	if (partially_grouped_paths == NIL)
	{
		return;
	}

	/*
	 * We unconditionally discard the Postgres paths that work on the whole
	 * table without chunkwise aggregation. One of the main reasons we need the
	 * chunkwise aggregation is that it is a prerequisite for using
	 * vectorized aggregation. The vectorized aggregation is applied at late
	 * stages of planning and is not reflected in the cost model, so we can't
	 * make a cost-based decision here.
	 */
	output_rel->pathlist = NIL;
	output_rel->partial_pathlist = NIL;

	/*
	 * Finalize the created partially aggregated paths by adding a
	 * 'Finalize Aggregate' node on top of them, and adding Sort and Gather
	 * nodes as required.
	 */
	AggClauseCosts *agg_final_costs = &extra_data->agg_final_costs;
	foreach (lc, partially_grouped_paths)
	{
		Path *partially_aggregated_path = lfirst(lc);

		const bool partial_agg_is_sorted =
			pathkeys_contained_in(root->group_pathkeys, partially_aggregated_path->pathkeys);

		/*
		 * Try the final Group Aggregate if the append over the partial
		 * aggregation results produces the output that is appropriately
		 * sorted for this aggregation. Otherwise, it needs a costly Sort
		 * node. Group Aggregate mostly makes sense if the input is already
		 * cheaply sorted, and if we have to re-sort all input, it's normally
		 * inferior to Hash Aggregate. Theoretically, the cost of Sort is
		 * accounted for by the cost model, so this choice should be already
		 * happening based on cost, but in practice we're often seeing severe
		 * misestimates of grouping cardinality that lead to poor plan choice
		 * here.
		 *
		 * Also use GroupAggregate as a fallback for types that can't be
		 * hashed.
		 *
		 * Also use it if hash aggregation is disabled by GUC.
		 */
		const bool prefer_sorted_strategy = partial_agg_is_sorted ||
											!(extra_data->flags & GROUPING_CAN_USE_HASH) ||
											!enable_hashagg;
		const bool can_use_sorted_strategy = extra_data->flags & GROUPING_CAN_USE_SORT;

		AggStrategy final_strategy;
		if (parse->groupClause == NIL)
		{
			final_strategy = AGG_PLAIN;
		}
		else if (prefer_sorted_strategy && can_use_sorted_strategy)
		{
			Assert(extra_data->flags & GROUPING_CAN_USE_SORT);
			final_strategy = AGG_SORTED;
		}
		else
		{
			Assert(extra_data->flags & GROUPING_CAN_USE_HASH);
			final_strategy = AGG_HASHED;
		}

		/*
		 * If we chose GroupAggregate but the input is not properly sorted, we
		 * have to account for sorting it.
		 */
		if (final_strategy == AGG_SORTED && !partial_agg_is_sorted && root->group_pathkeys != NIL)
		{
			partially_aggregated_path = (Path *) create_sort_path(root,
																  output_rel,
																  partially_aggregated_path,
																  root->group_pathkeys,
																  -1.0);
		}

		/*
		 * We have to add a Gather or Gather Merge on top of parallel plans. It
		 * goes above the Sort we might have added just before, so that the Sort
		 * is parallelized as well.
		 */
		if (partially_aggregated_path->parallel_workers > 0)
		{
			double total_groups =
				partially_aggregated_path->rows * partially_aggregated_path->parallel_workers;
			if (partially_aggregated_path->pathkeys == NIL)
			{
				partially_aggregated_path =
					(Path *) create_gather_path(root,
												partially_grouped_rel,
												partially_aggregated_path,
												partially_grouped_rel->reltarget,
												/* required_outer = */ NULL,
												&total_groups);
			}
			else
			{
				partially_aggregated_path =
					(Path *) create_gather_merge_path(root,
													  partially_grouped_rel,
													  partially_aggregated_path,
													  partially_grouped_rel->reltarget,
													  partially_aggregated_path->pathkeys,
													  /* required_outer = */ NULL,
													  &total_groups);
			}
		}

		add_path(output_rel,
				 (Path *) create_agg_path(root,
										  output_rel,
										  partially_aggregated_path,
										  grouping_target,
										  final_strategy,
										  AGGSPLIT_FINAL_DESERIAL,
										  root->processed_groupClause,
										  (List *) parse->havingQual,
										  agg_final_costs,
										  existing_agg_path->numGroups));
	}
}
