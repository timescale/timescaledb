/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

#include <postgres.h>
#include <catalog/pg_operator.h>
#include <math.h>
#include <miscadmin.h>
#include <nodes/bitmapset.h>
#include <nodes/makefuncs.h>
#include <nodes/multibitmapset.h>
#include <nodes/nodeFuncs.h>
#include <optimizer/clauses.h>
#include <optimizer/cost.h>
#include <optimizer/optimizer.h>
#include <optimizer/pathnode.h>
#include <optimizer/paths.h>
#include <parser/parse_relation.h>
#include <parser/parsetree.h>
#include <storage/lockdefs.h>
#include <utils/builtins.h>
#include <utils/lsyscache.h>
#include <utils/selfuncs.h>
#include <utils/syscache.h>
#include <utils/typcache.h>

#include "compat/compat.h"
#include "chunk.h"
#include "compression/compression.h"
#include "compression/create.h"
#include "cross_module_fn.h"
#include "custom_type_cache.h"
#include "debug_assert.h"
#include "debug_point.h"
#include "expression_utils.h"
#include "hypertable_cache.h"
#include "import/allpaths.h"
#include "import/planner.h"
#include "nodes/columnar_scan/columnar_scan.h"
#include "nodes/columnar_scan/planner.h"
#include "nodes/columnar_scan/qual_pushdown.h"
#include "planner.h"
#include "planner/planner.h"
#include "ts_catalog/array_utils.h"
#include "utils.h"

static CustomPathMethods columnar_scan_path_methods = {
	.CustomName = "ColumnarScan",
	.PlanCustomPath = columnar_scan_plan_create,
};

typedef struct SortInfo
{
	List *required_compressed_pathkeys;

	/* Pathkey equivalence class members satisfying compressed sort order,
	 * needed to create leading/trailing orderby metadata pathkeys,
	 * also needed for batch sorted merge heap comparison setup */
	List *required_pathkey_ems;

	bool needs_orderby_metadata;
	bool use_compressed_sort; /* sort can be pushed below ColumnarScan */
	bool use_batch_sorted_merge;
	bool reverse;

	/* Segmentby columns which are in pathkey equivalence classes:
	 * needed for batch sorted merge cost estimation,
	 * as segmentwise batch sorted merge has 1 pathkeys segment on a heap at a time */
	Bitmapset *segmentby_pathkey_columns;

	List *decompressed_sort_pathkeys;
	QualCost decompressed_sort_pathkeys_cost;
} SortInfo;

static RangeTblEntry *columnar_scan_make_rte(Oid compressed_relid, LOCKMODE lockmode, Query *parse);
static void create_compressed_scan_paths(PlannerInfo *root, RelOptInfo *compressed_rel,
										 const CompressionInfo *compression_info,
										 const SortInfo *sort_info);

static ColumnarScanPath *columnar_scan_path_create(PlannerInfo *root, const CompressionInfo *info,
												   Path *compressed_path,
												   bool all_quals_pushed_down);

static void columnar_scan_add_plannerinfo(PlannerInfo *root, CompressionInfo *info,
										  const Chunk *chunk, RelOptInfo *chunk_rel,
										  bool needs_orderby_metadata);

static SortInfo build_sortinfo(PlannerInfo *root, const Chunk *chunk, RelOptInfo *chunk_rel,
							   const CompressionInfo *info, List *pathkeys);

static Bitmapset *find_const_segmentby(RelOptInfo *chunk_rel, const CompressionInfo *info);
static Var *extract_valid_column_from_em(EquivalenceMember *em);
static bool is_var_notnull(const CompressionInfo *compression_info, Var *var);

static EquivalenceClass *
append_ec_for_seqnum(PlannerInfo *root, const CompressionInfo *info, const SortInfo *sort_info,
					 Var *var, Oid sortop, bool nulls_first)
{
	MemoryContext oldcontext = MemoryContextSwitchTo(root->planner_cxt);

	Oid opfamily, opcintype, equality_op;
	CompareType strategy;
	List *opfamilies;
	EquivalenceClass *newec = makeNode(EquivalenceClass);
	EquivalenceMember *em = makeNode(EquivalenceMember);

	/* Find the operator in pg_amop --- failure shouldn't happen */
	if (!get_ordering_op_properties(sortop, &opfamily, &opcintype, &strategy))
	{
		elog(ERROR, "operator %u is not a valid ordering operator", sortop);
	}

	/*
	 * EquivalenceClasses need to contain opfamily lists based on the family
	 * membership of mergejoinable equality operators, which could belong to
	 * more than one opfamily.  So we have to look up the opfamily's equality
	 * operator and get its membership.
	 */
	equality_op = get_opfamily_member(opfamily, opcintype, opcintype, BTEqualStrategyNumber);
	if (!OidIsValid(equality_op)) /* shouldn't happen */
	{
		elog(ERROR,
			 "missing operator %d(%u,%u) in opfamily %u",
			 BTEqualStrategyNumber,
			 opcintype,
			 opcintype,
			 opfamily);
	}
	opfamilies = get_mergejoin_opfamilies(equality_op);
	if (!opfamilies) /* certainly should find some */
	{
		elog(ERROR, "could not find opfamilies for equality operator %u", equality_op);
	}

	em->em_expr = (Expr *) var;
	em->em_relids = bms_make_singleton(info->compressed_rel->relid);
	em->em_is_const = false;
	em->em_is_child = false;
	em->em_datatype = INT4OID;

	newec->ec_opfamilies = list_copy(opfamilies);
	newec->ec_collation = 0;
	newec->ec_members = list_make1(em);
	newec->ec_sources = NIL;
	newec->ec_derives_list = NIL;
	newec->ec_relids = bms_make_singleton(info->compressed_rel->relid);
	newec->ec_has_const = false;
	newec->ec_has_volatile = false;
	newec->ec_broken = false;
	newec->ec_sortref = 0;
	newec->ec_min_security = UINT_MAX;
	newec->ec_max_security = 0;
	newec->ec_merged = NULL;

	info->compressed_rel->eclass_indexes =
		bms_add_member(info->compressed_rel->eclass_indexes, list_length(root->eq_classes));
	root->eq_classes = lappend(root->eq_classes, newec);

	MemoryContextSwitchTo(oldcontext);

	return newec;
}

static EquivalenceClass *
append_ec_for_metadata_col(PlannerInfo *root, const CompressionInfo *info, Expr *expr, PathKey *pk,
						   Oid em_datatype)
{
	MemoryContext oldcontext = MemoryContextSwitchTo(root->planner_cxt);
	EquivalenceMember *em = makeNode(EquivalenceMember);

	em->em_expr = expr;
	em->em_relids = bms_make_singleton(info->compressed_rel->relid);
	em->em_is_const = false;
	em->em_is_child = false;
	em->em_datatype = em_datatype;
	EquivalenceClass *ec = makeNode(EquivalenceClass);
	ec->ec_opfamilies = pk->pk_eclass->ec_opfamilies;
	ec->ec_collation = pk->pk_eclass->ec_collation;
	ec->ec_members = list_make1(em);
	ec->ec_sources = list_copy(pk->pk_eclass->ec_sources);
	ec->ec_derives_list = list_copy(pk->pk_eclass->ec_derives_list);
	ec->ec_relids = bms_make_singleton(info->compressed_rel->relid);
	ec->ec_has_const = pk->pk_eclass->ec_has_const;
	ec->ec_has_volatile = pk->pk_eclass->ec_has_volatile;
	ec->ec_broken = pk->pk_eclass->ec_broken;
	ec->ec_sortref = pk->pk_eclass->ec_sortref;
	ec->ec_min_security = pk->pk_eclass->ec_min_security;
	ec->ec_max_security = pk->pk_eclass->ec_max_security;
	ec->ec_merged = pk->pk_eclass->ec_merged;
	root->eq_classes = lappend(root->eq_classes, ec);
	MemoryContextSwitchTo(oldcontext);
	info->compressed_rel->eclass_indexes =
		bms_add_member(info->compressed_rel->eclass_indexes, root->eq_classes->length - 1);

	return ec;
}

static List *
build_compressed_scan_pathkeys(SortInfo *sort_info, PlannerInfo *root, List *chunk_pathkeys,
							   const CompressionInfo *info)
{
	Var *var;
	int varattno;
	List *required_compressed_pathkeys = NIL;
	ListCell *lc = NULL;
	PathKey *pk;

	/* We have to rebuild required_compressed_pathkeys based on "compressed_ec_em_pairs"
	 * as we may exclude segmentby pathkeys in PG18+ when chunk's hypertable rel is a child */

	/*
	 * all segmentby columns need to be prefix of pathkeys
	 * except those with equality constraint in baserestrictinfo
	 */
	if (info->num_segmentby_columns > 0)
	{
		TimescaleDBPrivate *compressed_fdw_private =
			(TimescaleDBPrivate *) info->compressed_rel->fdw_private;
		/*
		 * We don't need any sorting for the segmentby columns that are equated
		 * to a constant. The respective constant ECs are excluded from
		 * canonical pathkeys, so we won't see these columns here. Count them as
		 * seen from the start, so that we arrive at the proper counts of seen
		 * segmentby columns in the end.
		 */
		for (lc = list_head(chunk_pathkeys); lc; lc = lnext(chunk_pathkeys, lc))
		{
			PathKey *pk = lfirst(lc);
			List *required_segmentby_ems = NIL;
			ListCell *ec_em_pair_cell;
			foreach (ec_em_pair_cell, compressed_fdw_private->compressed_ec_em_pairs)
			{
				List *pair = lfirst(ec_em_pair_cell);
				if (linitial(pair) == pk->pk_eclass)
				{
					required_segmentby_ems = lsecond(pair);
					break;
				}
			}

			/*
			 * We should exit the loop after we've seen all required segmentby
			 * columns. If we haven't seen them all, but the next pathkey
			 * already refers a compressed column, it is a bug. See
			 * build_sortinfo().
			 */
			if (!required_segmentby_ems)
			{
				break;
			}

			required_compressed_pathkeys = lappend(required_compressed_pathkeys, pk);
		}
	}

	/* Segmentby pathkeys were dropped in "add_segmentby_to_equivalence_class"
	 * when "compressed_ec_em_pairs" were constructed, due to chunk's hypertable rel being a child.
	 * Bail out on any sorting optimizations involving segmentby
	 * until we can handle ECs for child hypertables in PG18+.  */
	if (list_length(required_compressed_pathkeys) !=
		list_length(sort_info->required_compressed_pathkeys))
	{
		sort_info->required_compressed_pathkeys = NIL;
		sort_info->required_pathkey_ems = NIL;
		sort_info->use_compressed_sort = false;
		sort_info->use_batch_sorted_merge = false;
		sort_info->reverse = false;
		sort_info->needs_orderby_metadata = false;
		sort_info->segmentby_pathkey_columns = NULL;
		return NULL;
	}

	/*
	 * If pathkeys contains non-segmentby columns the rest of the ordering
	 * requirements will be satisfied by ordering by the batch metadata columns.
	 */
	if (sort_info->needs_orderby_metadata && info->has_seq_num)
	{
		/* TODO: split up legacy sequence number path and non-sequence number path into dedicated
		 * functions. */
		bool nulls_first;
		Oid sortop;
		varattno =
			get_attnum(info->compressed_rte->relid, COMPRESSION_COLUMN_METADATA_SEQUENCE_NUM_NAME);
		var = makeVar(info->compressed_rel->relid, varattno, INT4OID, -1, InvalidOid, 0);

		if (sort_info->reverse)
		{
			sortop = get_commutator(Int4LessOperator);
			nulls_first = true;
		}
		else
		{
			sortop = Int4LessOperator;
			nulls_first = false;
		}

		/*
		 * Create the EquivalenceClass for the sequence number column of this
		 * compressed chunk, so that we can build the PathKey that refers to it.
		 */
		EquivalenceClass *ec =
			append_ec_for_seqnum(root, info, sort_info, var, sortop, nulls_first);

		/* Find the operator in pg_amop --- failure shouldn't happen. */
		Oid opfamily, opcintype;
		CompareType strategy;
		if (!get_ordering_op_properties(sortop, &opfamily, &opcintype, &strategy))
		{
			elog(ERROR, "operator %u is not a valid ordering operator", sortop);
		}

		pk = make_canonical_pathkey(root, ec, opfamily, strategy, nulls_first);

		required_compressed_pathkeys = lappend(required_compressed_pathkeys, pk);
	}
	else if (sort_info->needs_orderby_metadata || sort_info->use_batch_sorted_merge)
	{
		int num_segmentby_pathkeys = list_length(required_compressed_pathkeys);
		Assert(sort_info->required_pathkey_ems &&
			   list_length(sort_info->required_pathkey_ems) == list_length(chunk_pathkeys));
		Expr *expr;
		char *column_name;
		for (int i = num_segmentby_pathkeys; i < list_length(sort_info->required_pathkey_ems); i++)
		{
			pk = (PathKey *) list_nth(chunk_pathkeys, i);
			List *chunk_ems = (List *) list_nth(sort_info->required_pathkey_ems, i);
			/* Can have only one EM matching compressed orderby order */
			Assert(list_length(chunk_ems) == 1);
			EquivalenceMember *chunk_em = linitial(chunk_ems);
			Assert(chunk_em);
			expr = chunk_em->em_expr;
			/*
			 * Use em_datatype from the original equivalence member as the
			 * opcintype. For polymorphic types like anyenum,
			 * canonicalize_ec_expression will not add a RelabelType (it
			 * replaces polymorphic req_type with the concrete type), so we
			 * must explicitly pass the correct em_datatype to the metadata
			 * column EC.
			 */
			Oid opcintype = chunk_em->em_datatype;
			Oid collation = exprCollation((Node *) expr);
			expr = (Expr *) ts_strip_relabel_types((Node *) expr);
			var = castNode(Var, expr);
			Assert(var->varattno > 0);

			column_name = get_attname(info->chunk_rte->relid, var->varattno, false);
			int16 orderby_index = ts_array_position(info->settings->fd.orderby, column_name);
			Assert(orderby_index != 0);

			bool orderby_desc =
				ts_array_get_element_bool(info->settings->fd.orderby_desc, orderby_index);

			bool orderby_nullsfirst =
				ts_array_get_element_bool(info->settings->fd.orderby_nullsfirst, orderby_index);

			bool nulls_first;
			CompareType strategy;

			if (sort_info->reverse)
			{
				strategy = orderby_desc ? BTLessStrategyNumber : BTGreaterStrategyNumber;
				nulls_first = !orderby_nullsfirst;
			}
			else
			{
				strategy = orderby_desc ? BTGreaterStrategyNumber : BTLessStrategyNumber;
				nulls_first = orderby_nullsfirst;
			}

			/* For Batch sorted merge we need to sort on specially chosen leading attribute for
			 * each pathkey */
			if (sort_info->use_batch_sorted_merge)
			{
				Oid sortop =
					get_opfamily_member(pk->pk_opfamily, opcintype, opcintype, pk->pk_cmptype);
				Oid opfamily, optype;
				CompareType bsm_strategy;
				if (!get_ordering_op_properties(sortop, &opfamily, &optype, &bsm_strategy))
				{
					elog(ERROR, "operator %u is not a valid ordering operator", sortop);
				}
				Assert(bsm_strategy == BTLessStrategyNumber ||
					   bsm_strategy == BTGreaterStrategyNumber);
				char *leading_name;
				char *trailing_name;
				orderby_sparse_metadata_names(info->settings,
											  orderby_index,
											  &leading_name,
											  &trailing_name);
				char *meta_col_name =
					strategy == BTLessStrategyNumber ? leading_name : trailing_name;

				AttrNumber attr_position = get_attnum(info->compressed_rte->relid, meta_col_name);

				if (attr_position == InvalidAttrNumber)
				{
					elog(ERROR, "couldn't find metadata column \"%s\"", meta_col_name);
				}
				Var *metadata_var = makeVar(info->compressed_rel->relid,
											attr_position,
											var->vartype,
											var->vartypmod,
											var->varcollid,
											var->varlevelsup);
				Expr *leading_expr =
					canonicalize_ec_expression((Expr *) metadata_var, opcintype, collation);
				EquivalenceClass *leading_ec =
					append_ec_for_metadata_col(root, info, leading_expr, pk, opcintype);
				PathKey *leading_pk = make_canonical_pathkey(root,
															 leading_ec,
															 pk->pk_opfamily,
															 strategy,
															 nulls_first);
				required_compressed_pathkeys = lappend(required_compressed_pathkeys, leading_pk);
			}
			/* Need to sort on compressed pathkeys matching compressed indexscan order */
			else
			{
				AttrNumber leading_attno;
				AttrNumber trailing_attno;
				orderby_sparse_metadata_attnos(info->settings,
											   info->compressed_rte->relid,
											   orderby_index,
											   &leading_attno,
											   &trailing_attno);
				/*
				 * Compressed chunk indexes based on firstlast sparse indexes can have two
				 * orderings. New chunks index them as (first, last); chunks compressed before
				 * that change index a DESC column as (last, first). Only DESC columns can
				 * differ, so for those we check the chunk's index and follow whichever order it
				 * has.
				 */
				if (orderby_desc &&
					orderby_sparse_kind(info->settings, orderby_index) == ORDERBY_SPARSE_FIRSTLAST)
				{
					orderby_firstlast_metadata_attnos(info->settings,
													  info->compressed_rte->relid,
													  orderby_index,
													  &leading_attno,
													  &trailing_attno);

					ListCell *index_lc;
					foreach (index_lc, info->compressed_rel->indexlist)
					{
						IndexOptInfo *index = lfirst(index_lc);
						int leading_pos = -1;
						int trailing_pos = -1;
						for (int k = 0; k < index->nkeycolumns; k++)
						{
							if (index->indexkeys[k] == leading_attno)
							{
								leading_pos = k;
							}
							else if (index->indexkeys[k] == trailing_attno)
							{
								trailing_pos = k;
							}
						}
						if (leading_pos >= 0 && trailing_pos >= 0)
						{
							if (trailing_pos < leading_pos)
							{
								AttrNumber tmp = leading_attno;
								leading_attno = trailing_attno;
								trailing_attno = tmp;
							}
							break;
						}
					}
				}
				Var *metadata_var;
				metadata_var = makeVar(info->compressed_rel->relid,
									   leading_attno,
									   var->vartype,
									   var->vartypmod,
									   var->varcollid,
									   var->varlevelsup);
				Expr *leading_expr =
					canonicalize_ec_expression((Expr *) metadata_var, opcintype, collation);
				EquivalenceClass *leading_ec =
					append_ec_for_metadata_col(root, info, leading_expr, pk, opcintype);
				PathKey *leading_pk = make_canonical_pathkey(root,
															 leading_ec,
															 pk->pk_opfamily,
															 strategy,
															 nulls_first);
				required_compressed_pathkeys = lappend(required_compressed_pathkeys, leading_pk);

				metadata_var = makeVar(info->compressed_rel->relid,
									   trailing_attno,
									   var->vartype,
									   var->vartypmod,
									   var->varcollid,
									   var->varlevelsup);
				Expr *trailing_expr =
					canonicalize_ec_expression((Expr *) metadata_var, opcintype, collation);
				EquivalenceClass *trailing_ec =
					append_ec_for_metadata_col(root, info, trailing_expr, pk, opcintype);
				PathKey *trailing_pk = make_canonical_pathkey(root,
															  trailing_ec,
															  pk->pk_opfamily,
															  strategy,
															  nulls_first);

				required_compressed_pathkeys = lappend(required_compressed_pathkeys, trailing_pk);
			}
		}
	}

	return required_compressed_pathkeys;
}

ColumnarScanPath *
copy_columnar_scan_path(ColumnarScanPath *src)
{
	Assert(ts_is_columnar_scan_path(&src->custom_path.path));

	ColumnarScanPath *dst = palloc(sizeof(ColumnarScanPath));
	memcpy(dst, src, sizeof(ColumnarScanPath));

	return dst;
}

/*
 * Maps the attno of a "lower" orderby metadata column on the compressed
 * chunk to the attno of the corresponding "upper" column, and vice versa.
 * Covers both minmax (lower=min, upper=max) and firstlast pairs.
 * Zero entries mean none or not applicable.
 */
typedef struct SelectivityEstimationContext
{
	AttrNumber *lower_to_upper;
	AttrNumber *upper_to_lower;

	List *vars;
} SelectivityEstimationContext;

/*
 * Collect the Vars referencing the orderby "lower" metadata columns
 * (min for minmax pairs, first/last for firstlast pairs) into context->vars.
 */
static bool
lower_metadata_vars_collector(Node *orig_node, SelectivityEstimationContext *context)
{
	if (orig_node == NULL)
	{
		/*
		 * An expression node can have a NULL field and the mutator will be
		 * still called for it, so we have to handle this.
		 */
		return false;
	}

	if (!IsA(orig_node, Var))
	{
		/*
		 * Recurse.
		 */
		return expression_tree_walker(orig_node, lower_metadata_vars_collector, context);
	}

	Var *orig_var = castNode(Var, orig_node);
	if (orig_var->varattno <= 0)
	{
		/*
		 * We don't handle special variables. Not sure how it could happen though.
		 */
		return false;
	}

	AttrNumber replaced_attno = context->lower_to_upper[orig_var->varattno];
	if (replaced_attno == InvalidAttrNumber)
	{
		/*
		 * No replacement for this column.
		 */
		return false;
	}

	context->vars = lappend(context->vars, orig_var);
	return false;
}

static void
set_compressed_baserel_size_estimates(PlannerInfo *root, RelOptInfo *rel,
									  CompressionInfo *compression_info)
{
	/*
	 * We need some custom selectivity estimation code for the compressed chunk
	 * table, because some pushed down filters require special handling.
	 *
	 * An equality condition can be pushed down to the minmax sparse index
	 * condition, and becomes x_min <= const and const <= x_max. Postgres
	 * treats the part of this condition as independent, which leads to
	 * significant overestimates when x has high cardinality, and therefore
	 * not using the Index Scan. This stems from the fact that Postgres doesn't
	 * know that x_max is always just very slightly more than x_min for the
	 * given compressed batch.

	 * To work around this, temporarily replace all conditions on x_min with
	 * conditions on x_max before feeding them to the Postgres clauselist
	 * selectivity functions. Since the range of x_min to x_max for a given
	 * batch is small relative to the range of x in the entire chunk, this
	 * should not introduce much error, but at the same time allow Postgres to
	 * see the correlation.
	 *
	 * We do this here for the entire baserestrictinfo and not per-rinfo as we
	 * add them during filter pushdown, because the Postgres clauselist
	 * selectivity estimator must see the entire clause list to detect the range
	 * conditions.
	 *
	 * First, build the correspondence of lower metadata attno -> upper
	 * metadata attno for all orderby metadata pairs (minmax and firstlast).
	 */
	const int storage_elements = 2 * (compression_info->compressed_rel->max_attr + 1);
	AttrNumber *storage = palloc0(storage_elements * sizeof(*storage));
	SelectivityEstimationContext context = {
		.lower_to_upper = &storage[0],
		.upper_to_lower = &storage[compression_info->compressed_rel->max_attr],
	};

	for (int uncompressed_attno = 1; uncompressed_attno <= compression_info->chunk_rel->max_attr;
		 uncompressed_attno++)
	{
		if (get_rte_attribute_is_dropped(compression_info->chunk_rte, uncompressed_attno))
		{
			/* Skip the dropped column. */
			continue;
		}

		const char *attname = get_attname(compression_info->chunk_rte->relid,
										  uncompressed_attno,
										  /* missing_ok = */ false);
		const int16 orderby_pos =
			ts_array_position(compression_info->settings->fd.orderby, attname);

		if (orderby_pos == 0)
		{
			/*
			 * This reasoning is only applicable to orderby columns, where each
			 * batch is a thin slice of the entire range of the column. It also does
			 * not have many intersections, because the compressed batches mostly
			 * follow the total order of orderby columns, that is relaxed for the
			 * last orderby  columns or unordered chunks.This does not necessarily
			 * hold for non-orderby columns that can also have a sparse index.
			 */
			continue;
		}

		AttrNumber min_attno =
			compressed_column_metadata_attno(compression_info->settings,
											 compression_info->chunk_rte->relid,
											 uncompressed_attno,
											 compression_info->compressed_rte->relid,
											 "min");
		AttrNumber max_attno =
			compressed_column_metadata_attno(compression_info->settings,
											 compression_info->chunk_rte->relid,
											 uncompressed_attno,
											 compression_info->compressed_rte->relid,
											 "max");

		if (min_attno != InvalidAttrNumber && max_attno != InvalidAttrNumber)
		{
			Assert(&context.lower_to_upper[min_attno] < &storage[storage_elements]);
			Assert(&context.upper_to_lower[max_attno] < &storage[storage_elements]);

			context.lower_to_upper[min_attno] = max_attno;
			context.upper_to_lower[max_attno] = min_attno;
		}

		/*
		 * Same correlation hint for the firstlast pair when present. Under ASC
		 * the lower bound is first and the upper is last; under DESC, the
		 * roles flip. Mapping is direction-aware so that the Var swap below
		 * collapses the predicate onto a single column regardless of shape.
		 */
		AttrNumber first_attno =
			compressed_column_metadata_attno(compression_info->settings,
											 compression_info->chunk_rte->relid,
											 uncompressed_attno,
											 compression_info->compressed_rte->relid,
											 "first");
		AttrNumber last_attno =
			compressed_column_metadata_attno(compression_info->settings,
											 compression_info->chunk_rte->relid,
											 uncompressed_attno,
											 compression_info->compressed_rte->relid,
											 "last");

		if (first_attno != InvalidAttrNumber && last_attno != InvalidAttrNumber)
		{
			bool desc =
				ts_array_get_element_bool(compression_info->settings->fd.orderby_desc, orderby_pos);
			AttrNumber lower_attno = desc ? last_attno : first_attno;
			AttrNumber upper_attno = desc ? first_attno : last_attno;

			Assert(&context.lower_to_upper[lower_attno] < &storage[storage_elements]);
			Assert(&context.upper_to_lower[upper_attno] < &storage[storage_elements]);

			context.lower_to_upper[lower_attno] = upper_attno;
			context.upper_to_lower[upper_attno] = lower_attno;
		}
	}

	/*
	 * Then, collect all Var references to lower-bound metadata columns in the
	 * restrict clauses so we can rewrite them to their upper-bound counterpart.
	 */
	ListCell *lc;
	foreach (lc, rel->baserestrictinfo)
	{
		RestrictInfo *orig_restrictinfo = castNode(RestrictInfo, lfirst(lc));
		Node *orig_clause = (Node *) orig_restrictinfo->clause;
		expression_tree_walker(orig_clause, lower_metadata_vars_collector, &context);
	}

	/*
	 * Temporarily replace lower-bound Vars with their upper-bound counterpart
	 * in-place to save on memory allocations.
	 */
	foreach (lc, context.vars)
	{
		Var *var = castNode(Var, lfirst(lc));

		Assert(var->varattno != InvalidAttrNumber);
		Assert(context.lower_to_upper[var->varattno] != InvalidAttrNumber);
		Assert(context.upper_to_lower[context.lower_to_upper[var->varattno]] == var->varattno);

		var->varattno = context.lower_to_upper[var->varattno];
	}

	/*
	 * Compute selectivity with the updated filters.
	 */
	set_baserel_size_estimates(root, rel);

	/*
	 * Replace the Vars back.
	 */
	foreach (lc, context.vars)
	{
		Var *var = castNode(Var, lfirst(lc));
		var->varattno = context.upper_to_lower[var->varattno];
	}

	pfree(storage);
}

static CompressionInfo *
build_compressioninfo(PlannerInfo *root, const Hypertable *ht, const Chunk *chunk,
					  RelOptInfo *chunk_rel)
{
	AppendRelInfo *appinfo;
	CompressionInfo *info = palloc0(sizeof(CompressionInfo));

	info->compresseddata_oid = ts_custom_type_cache_get(CUSTOM_TYPE_COMPRESSED_DATA)->type_oid;

	info->chunk_rel = chunk_rel;
	info->chunk_rte = planner_rt_fetch(chunk_rel->relid, root);
	info->settings = ts_compression_settings_get(chunk->fd.relid);
	Ensure(info->settings && OidIsValid(info->settings->fd.compress_relid),
		   "compression settings not found for chunk \"%s\"",
		   get_rel_name(chunk->fd.relid));

	if (chunk_rel->reloptkind == RELOPT_OTHER_MEMBER_REL)
	{
		appinfo = ts_get_appendrelinfo(root, chunk_rel->relid, false);
		RangeTblEntry *rte = planner_rt_fetch(appinfo->parent_relid, root);
		if (rte->rtekind == RTE_RELATION)
		{
			info->ht_rte = rte;
			info->ht_rel = root->simple_rel_array[appinfo->parent_relid];
		}
		else
		{
			/* In UNION queries referencing chunks directly, the parent rel can be a subquery */
			Assert(rte->rtekind == RTE_SUBQUERY);
			info->single_chunk = true;
			info->ht_rte = info->chunk_rte;
			info->ht_rel = info->chunk_rel;
		}
	}
	else
	{
		Assert(chunk_rel->reloptkind == RELOPT_BASEREL);
		info->single_chunk = true;
		info->ht_rte = info->chunk_rte;
		info->ht_rel = info->chunk_rel;
	}

	info->hypertable_id = ht->fd.id;

	info->num_orderby_columns = ts_array_length(info->settings->fd.orderby);
	info->num_segmentby_columns = ts_array_length(info->settings->fd.segmentby);

	if (info->num_segmentby_columns)
	{
		ArrayIterator it = array_create_iterator(info->settings->fd.segmentby, 0, NULL);
		Datum datum;
		bool isnull;
		while (array_iterate(it, &datum, &isnull))
		{
			Ensure(!isnull, "NULL element in catalog array");
			AttrNumber chunk_attno = get_attnum(info->chunk_rte->relid, TextDatumGetCString(datum));
			info->chunk_segmentby_attnos =
				bms_add_member(info->chunk_segmentby_attnos, chunk_attno);
		}
	}

	info->has_seq_num =
		get_attnum(info->settings->fd.compress_relid,
				   COMPRESSION_COLUMN_METADATA_SEQUENCE_NUM_NAME) != InvalidAttrNumber;

	info->chunk_const_segmentby = find_const_segmentby(chunk_rel, info);

	/*
	 * If the chunk is member of hypertable expansion or a UNION, find its
	 * parent relation ids. We will use it later to filter out some parameterized
	 * paths.
	 */
	if (chunk_rel->reloptkind == RELOPT_OTHER_MEMBER_REL)
	{
		info->parent_relids = find_childrel_parents(root, chunk_rel);
	}

	info->chunk_status = chunk->fd.status;

	return info;
}

/*
 * Estimate the average count of elements in the compressed batch based on the
 * Postgres statistics for _ts_meta_count column.
 * Returns TARGET_COMPRESSED_BATCH_SIZE when no pg_statistic entry exists.
 */
double
ts_columnar_estimate_compressed_batch_size(const Oid relid)
{
	AttrNumber attnum = get_attnum(relid, "_ts_meta_count");
	if (attnum == InvalidAttrNumber)
	{
		return TARGET_COMPRESSED_BATCH_SIZE;
	}

	/* fetch statistics */
	HeapTuple statsTuple = SearchSysCache3(STATRELATTINH,
										   ObjectIdGetDatum(relid),
										   Int16GetDatum(attnum),
										   BoolGetDatum(false));
	if (!HeapTupleIsValid(statsTuple))
	{
		return TARGET_COMPRESSED_BATCH_SIZE;
	}

	double mcv_sum = 0.0;
	double mcv_freq = 0.0;

	/* exact MCV contribution */
	AttStatsSlot mcvslot;
	if (get_attstatsslot(&mcvslot,
						 statsTuple,
						 STATISTIC_KIND_MCV,
						 InvalidOid,
						 ATTSTATSSLOT_VALUES | ATTSTATSSLOT_NUMBERS))
	{
		for (int i = 0; i < mcvslot.nvalues; i++)
		{
			double val = (double) DatumGetInt32(mcvslot.values[i]);
			double freq = (double) mcvslot.numbers[i];
			mcv_sum += val * freq;
			mcv_freq += freq;
		}
		free_attstatsslot(&mcvslot);
	}

	double hist_sum = 0.0;

	/* histogram contribution */
	AttStatsSlot histslot;
	if (get_attstatsslot(&histslot,
						 statsTuple,
						 STATISTIC_KIND_HISTOGRAM,
						 InvalidOid,
						 ATTSTATSSLOT_VALUES))
	{
		int buckets = histslot.nvalues - 1;

		if (buckets > 0 && mcv_freq < 1.0)
		{
			for (int i = 0; i < buckets; i++)
			{
				double lo = (double) DatumGetInt32(histslot.values[i]);
				double hi = (double) DatumGetInt32(histslot.values[i + 1]);
				hist_sum += (lo + hi) / 2.0;
			}
			hist_sum *= (1.0 - mcv_freq) / buckets;
		}
		free_attstatsslot(&histslot);
	}

	ReleaseSysCache(statsTuple);

	const double final_result = mcv_sum + hist_sum;
	if (final_result == 0)
	{
		/*
		 * For tables with few rows, the statistics tuple will contain all zero
		 * values. We shouldn't return zero in this case to avoid weird behavior.
		 */
		return TARGET_COMPRESSED_BATCH_SIZE;
	}

	return final_result;
}

/*
 * calculate cost for ColumnarScanPath
 *
 * since we have to read whole batch before producing tuple
 * we put cost of 1 tuple of compressed_scan as startup cost
 */
static void
cost_columnar_scan(const CompressionInfo *compression_info, ColumnarScanPath *columnar_scan,
				   Path *compressed_path)
{
	Path *path = &columnar_scan->custom_path.path;

	const double compressed_rows = Max(1, compressed_path->rows);

	/*
	 * Startup cost is cost before fetching the first tuple. For the columnar
	 * scan, it is composed of:
	 *
	 * 1) cost before fetching the first compressed tuple.
	 */
	path->startup_cost = compressed_path->startup_cost;

	/*
	 * 2) cost of actually fetching the first compressed tuple.
	 */
	path->startup_cost +=
		(compressed_path->total_cost - compressed_path->startup_cost) / compressed_rows;

	/*
	 * 3) in case of bulk decompression, cost of fully decompressing the first
	 * batch.
	 */
	if (columnar_scan->enable_bulk_decompression)
	{
		path->startup_cost += compression_info->compressed_batch_size * cpu_tuple_cost;
	}

	/*
	 * Estimate the resulting number of rows based on the batch size statistics.
	 */
	path->rows = compressed_path->rows * compression_info->compressed_batch_size;

	/*
	 * Bulk decompression is about 10x more efficient than row-by-row
	 * decompression. In the startup cost calculation above, we assume the cost
	 * of producing one uncompressed row by bulk decompression to be
	 * cpu_tuple_cost.
	 */
	const double decompression_cost_per_uncompressed_row =
		columnar_scan->enable_bulk_decompression ? cpu_tuple_cost : 10. * cpu_tuple_cost;

	/*
	 * total_cost is cost for fetching all tuples.
	 */
	path->total_cost =
		compressed_path->total_cost + path->rows * decompression_cost_per_uncompressed_row;

#if PG18_GE
	/* PG18 changes the way we handle disabled nodes so we
	 * need to take those into account as well.
	 *
	 * https://github.com/postgres/postgres/commit/e2225346
	 */
	path->disabled_nodes = compressed_path->disabled_nodes;
#endif
}

/* Smoothstep function S1 (the h01 cubic Hermite spline). */
static double
smoothstep(double x, double start, double end)
{
	x = (x - start) / (end - start);

	if (x < 0)
	{
		x = 0;
	}
	else if (x > 1)
	{
		x = 1;
	}

	return x * x * (3.0F - 2.0F * x);
}

/*
 * If the query 'order by' is prefix of the compression 'order by' (or equal), we can exploit
 * the ordering of the individual batches to create a total ordered result without resorting
 * the tuples. This speeds up all queries that use this ordering (because no sort node is
 * needed). In particular, queries that use a LIMIT are speed-up because only the top elements
 * of the affected batches needs to be decompressed. Without the optimization, the entire batches
 * are decompressed, sorted, and then the top elements are taken from the result.
 *
 * The idea is to do something similar to the MergeAppend node; a BinaryHeap is used
 * to merge the per segment by column sorted individual batches into a sorted result. So, we end
 * up which a data flow which looks as follows:
 *
 * ColumnarScan
 *   * Decompress Batch 1
 *   * Decompress Batch 2
 *   * Decompress Batch 3
 *       [....]
 *   * Decompress Batch N
 *
 * Using the presorted batches, we are able to open these batches dynamically. If we don't presort
 * them, we would have to open all batches at the same time. This would be similar to the work the
 * MergeAppend does, but this is not needed in our case and we could reduce the size of the heap and
 * the amount of parallel open batches.
 *
 * The algorithm works as follows:
 *
 *   (1) If sort on ("min" or "max" values) does not match compressed sort order,
 *       a sort node is placed below the decompress scan node and on top of the scan
 *       on the compressed chunk. This sort node uses the min/max values of the 'order by'
 *       columns from the metadata of the batch to get them into an order which can be
 *       used to merge them.
 *
 *       [Scan on compressed chunk] -> (if needed) [Sort on min/max values] -> [Decompress and
 * merge]
 *
 *       For example, the batches are sorted on the min value of the 'order by' metadata
 *       column: [0, 3] [0, 5] [3, 7] [6, 10]
 *
 *   (2) The decompress chunk node initializes a binary heap, opens the first batch and
 *       decompresses the first tuple from the batch. The tuple is put on the heap. In addition
 *       the opened batch is marked as the most recent batch (MRB).
 *
 *   (3) As soon as a tuple is requested from the heap, the following steps are performed:
 *       (3a) If the heap is empty, we are done.
 *       (3b) The top tuple from the heap is taken. It is checked if this tuple is from the
 *            MRB. If this is the case, the next batch is opened, the first tuple is decompressed,
 *            placed on the heap and this batch is marked as MRB. This is repeated until the
 *            top tuple from the heap is not from the MRB. After the top tuple is not from the
 *            MRB, all batches (and one ahead) which might contain the most recent tuple are
 *            opened and placed on the heap.
 *
 *            In the example above, the first three batches are opened because the first two
 *            batches might contain tuples with a value of 0.
 *       (3c) The top element from the heap is removed, the next tuple from the batch is
 *            decompressed (if present) and placed on the heap.
 *       (3d) The former top tuple of the heap is returned.
 *
 * This function calculate the costs for retrieving the decompressed in-order
 * using a binary heap.
 */
static void
cost_batch_sorted_merge(PlannerInfo *root, const CompressionInfo *compression_info,
						const SortInfo *sort_info, ColumnarScanPath *dcpath, Path *compressed_path)
{
	Path sort_path; /* dummy for result of cost_sort */

	/* We are utilizing compressed sort order for batch sorted merge: do not need extra sort */
	if (dcpath->required_compressed_pathkeys &&
		pathkeys_contained_in(dcpath->required_compressed_pathkeys, compressed_path->pathkeys))
	{
		sort_path.rows = compressed_path->rows;
		sort_path.startup_cost = compressed_path->startup_cost;
		sort_path.total_cost = compressed_path->total_cost;
#if PG18_GE
		/* PG18 changes the way we handle disabled nodes so we
		 * need to take those into account as well.
		 *
		 * https://github.com/postgres/postgres/commit/e2225346
		 */
		sort_path.disabled_nodes = compressed_path->disabled_nodes;
#endif
	}
	else
	{
		/*
		 * Don't disable the compressed batch sorted merge plan with the enable_sort
		 * GUC. We have a separate GUC for it, and this way you can try to force the
		 * batch sorted merge plan by disabling sort.
		 */
		const bool old_enable_sort = enable_sort;
		enable_sort = true;
		cost_sort(&sort_path,
				  root,
				  dcpath->required_compressed_pathkeys,
#if PG18_GE
				  compressed_path->disabled_nodes,
#endif
				  compressed_path->total_cost,
				  compressed_path->rows,
				  compressed_path->pathtarget->width,
				  0.0,
				  work_mem,
				  -1);
		enable_sort = old_enable_sort;
	}
	/*
	 * In compressed batch sorted merge, for each distinct segmentby value we
	 * have to keep the corresponding latest batch open. Estimate the number of
	 * these batches with the usual Postgres estimator for grouping cardinality.
	 */
	List *segmentby_groupexprs = NIL;
	for (int segmentby_attno = bms_next_member(compression_info->chunk_segmentby_attnos, -1);
		 segmentby_attno > 0;
		 segmentby_attno =
			 bms_next_member(compression_info->chunk_segmentby_attnos, segmentby_attno))
	{
		/* For segmentwise batch sorted merge we process batches one pathkey segment at a time,
		 * i.e. we do not keep open batches for those segments */
		if (bms_is_member(segmentby_attno, sort_info->segmentby_pathkey_columns))
		{
			continue;
		}
		char *colname = get_attname(compression_info->chunk_rte->relid,
									segmentby_attno,
									/* missing_ok = */ false);
		AttrNumber compressed_attno = get_attnum(compression_info->compressed_rte->relid, colname);
		Ensure(compressed_attno != InvalidAttrNumber,
			   "segmentby column %s not found in compressed chunk %d",
			   colname,
			   compression_info->compressed_rte->relid);
		Var *var = palloc(sizeof(Var));
		*var = (Var){ .xpr.type = T_Var,
					  .varno = compression_info->compressed_rel->relid,
					  .varattno = compressed_attno };
		segmentby_groupexprs = lappend(segmentby_groupexprs, var);
	}
	const double open_batches_estimated =
		estimate_num_groups(root, segmentby_groupexprs, dcpath->custom_path.path.rows, NULL, NULL);
	Assert(open_batches_estimated > 0);

	/*
	 * We can't have more open batches than the total number of compressed rows,
	 * so clamp it for sanity of the following calculations.
	 */
	const double open_batches_clamped = Min(open_batches_estimated, sort_path.rows);

	/*
	 * Keeping a lot of batches open might use a lot of memory. The batch sorted
	 * merge can't offload anything to disk, so we just penalize it heavily if
	 * we expect it to go over the work_mem. First, estimate the amount of
	 * memory we'll need. We do this on the basis of uncompressed chunk width,
	 * as if we had to materialize entire decompressed batches. This might
	 * be less precise when bulk decompression is not used, because we
	 * materialize only the compressed data which is smaller. But it accounts
	 * for projections, which is probably more important than precision, because
	 * we often read a small subset of columns in analytical queries. The
	 * compressed chunk is never projected so we can't use it for that.
	 */
	const double work_mem_bytes = work_mem * 1024.0;
	const double needed_memory_bytes = open_batches_clamped *
									   compression_info->compressed_batch_size *
									   dcpath->custom_path.path.pathtarget->width;

	/*
	 * Next, calculate the cost penalty. It is a smooth step, starting at 75% of
	 * work_mem, and ending at 125%. We want to effectively disable this plan
	 * if it doesn't fit into the available memory, so the penalty should be
	 * comparable to disable_cost but still less than it, so that the
	 * manual disables still have priority.
	 */
	const double work_mem_penalty =
		0.1 * disable_cost *
		smoothstep(needed_memory_bytes, 0.75 * work_mem_bytes, 1.25 * work_mem_bytes);
	Assert(work_mem_penalty >= 0);

	/*
	 * startup_cost is cost before fetching first tuple. Batch sorted merge has
	 * to load at least the number of batches we expect to be open
	 * simultaneously, before it can produce the first row.
	 */
	const double sort_path_cost_for_startup =
		sort_path.startup_cost +
		((sort_path.total_cost - sort_path.startup_cost) * (open_batches_clamped / sort_path.rows));
	Assert(sort_path_cost_for_startup >= 0);
	dcpath->custom_path.path.startup_cost = sort_path_cost_for_startup + work_mem_penalty;

	/*
	 * Finally, to run this path to completion, we have to complete the
	 * underlying sort path, and return all uncompressed rows. Getting one
	 * uncompressed row involves replacing the top row in the heap, which costs
	 * O(log(heap size)). The constant multiplier is found empirically by
	 * benchmarking the queries returning 1 - 1e9 tuples, with segmentby
	 * cardinality 1 to 1e4, and adjusting the cost so that the fastest plan is
	 * used. The "+ 1" under the logarithm is to avoid zero uncompressed row cost
	 * when we expect to have only 1 batch open.
	 */
	const double sort_path_cost_rest = sort_path.total_cost - sort_path_cost_for_startup;
	Assert(sort_path_cost_rest >= 0);
	const double uncompressed_row_cost = 1.5 * log(open_batches_clamped + 1) * cpu_tuple_cost;
	Assert(uncompressed_row_cost > 0);
	dcpath->custom_path.path.total_cost = dcpath->custom_path.path.startup_cost +
										  sort_path_cost_rest +
										  dcpath->custom_path.path.rows * uncompressed_row_cost;

#if PG18_GE
	/* PG18 changes the way we handle disabled nodes so we
	 * need to take those into account as well.
	 *
	 * https://github.com/postgres/postgres/commit/e2225346
	 */
	dcpath->custom_path.path.disabled_nodes = sort_path.disabled_nodes;
#endif
}

/*
 * This function adds per-chunk sorted paths for compressed chunks if beneficial. This has two
 * advantages:
 *
 *  (1) Make ChunkAppend possible. If at least one chunk of a hypertable is uncompressed, PostgreSQL
 * will generate a MergeAppend path in generate_orderedappend_paths() / create_merge_append_path()
 * due to the existing pathkeys of the index on the uncompressed chunk. If all chunks are
 * compressed, no path keys are present and no MergeAppend path is generated by PostgreSQL. In that
 * case, the ChunkAppend optimization cannot be used because MergeAppend path can be promoted in
 * ts_chunk_append_path_create(). Adding a sorted path with pathkeys makes ChunkAppend possible for
 * these queries.
 *
 *  (2) Sorting on a per-chunk basis and merging / appending these results could be faster than
 * sorting the whole input. Especially limit queries that use an ORDER BY that is compatible with
 * the partitioning of the hypertable could be inefficiently executed otherwise. For example, an
 * expensive query plan with a sort node on top of the append node could be chosen. Due to the sort
 * node at the high level in the query plan and the missing ChunkAppend node (see (1)), all chunks
 * are decompressed (instead of only the actually needed ones).
 *
 * If existing index pathkeys do not match query pathkeys and sort cannot be pushed down
 * into compressed index, for example "SELECT * FROM ... ORDER BY (segcol, time DESC, some_col)" if
 * compressed index is (segcol, time DESC), we should  allow SortPath over (ColumnarScan
 * <- IndexScan) for such cases, i.e. should consider IndexScan compressed paths along with SeqScan
 * compressed paths. IndexScans with useful index conditions can be cheaper than SeqScans.
 *
 * The logic is inspired by PostgreSQL's add_paths_with_pathkeys_for_rel() function.
 *
 * Note: This function adds only non-partial paths. In parallel plans PostgreSQL prefers sorting
 * directly under the gather (merge) node and the per-chunk sorting are not used in parallel plans.
 * To save planning time, we therefore refrain from adding them.
 */
static Path *
make_chunk_sorted_path(PlannerInfo *root, RelOptInfo *chunk_rel, Path *path, Path *compressed_path,
					   const SortInfo *sort_info)
{
	/*
	 * Don't have a useful sorting after decompression.
	 */
	if (sort_info->decompressed_sort_pathkeys == NIL)
	{
		return NULL;
	}

	Assert(ts_is_columnar_scan_path(path));

	/*
	 * We should be given an unsorted ColumnarScan path.
	 */
	Assert(path->pathkeys == NIL);

	/*
	 * Create the sorted path for these useful_pathkeys. Copy the decompress
	 * chunk path because the original can be recycled in add_path, and our
	 * sorted path must be independent.
	 */
	ColumnarScanPath *path_copy = copy_columnar_scan_path((ColumnarScanPath *) path);

	/*
	 * Create the Sort path.
	 */
	Path *sorted_path = (Path *) create_sort_path(root,
												  chunk_rel,
												  (Path *) path_copy,
												  sort_info->decompressed_sort_pathkeys,
												  root->limit_tuples);

	/* Set in "create_sort_path" in PG18GE, have to set separately for PG17LE.
	 * Need to preserve info for sort over parametrized index paths. */
	sorted_path->param_info = path->param_info;

	/*
	 * Now, we need another dumb workaround for Postgres problems. When creating
	 * a sort plan, it performs a linear search of equivalence member of a
	 * pathkey's equivalence class, that matches the sorted relation (see
	 * prepare_sort_from_pathkeys()). This is effectively quadratic in the
	 * number of chunks, and becomes a real CPU sink after we pass 1k chunks.
	 * Try to reflect this in the costs, because in some cases a chunk-wise sort
	 * might be avoided, e.g. Limit 1 over MergeAppend over chunk-wise Sort can
	 * be just as well replaced with a Limit 1 over Sort over Append of chunks,
	 * that is just marginally costlier.
	 *
	 * We can't easily know the number of chunks in the query here, so add some
	 * startup cost that is quadratic in the current chunk index, which
	 * hopefully should be a good enough replacement.
	 */
	const int parent_relindex = bms_next_member(chunk_rel->top_parent_relids, -1);
	if (parent_relindex)
	{
		const int chunk_index = chunk_rel->relid - parent_relindex;
		sorted_path->startup_cost += cpu_operator_cost * chunk_index * chunk_index;
		sorted_path->total_cost += cpu_operator_cost * chunk_index * chunk_index;
	}

	return sorted_path;
}

static List *build_on_single_compressed_path(
	PlannerInfo *root, const Chunk *chunk, RelOptInfo *chunk_rel, Path *compressed_path,
	bool add_uncompressed_part, List *uncompressed_table_pathlist, const SortInfo *sort_info,
	const CompressionInfo *compression_info, bool all_quals_pushed_down);

void
ts_columnar_scan_generate_paths(PlannerInfo *root, RelOptInfo *chunk_rel, const Hypertable *ht,
								const Chunk *chunk)
{
	/*
	 * The chunk status is read with a different snapshot than the query execution, so
	 * the uncompressed part can have visible rows even if the chunk looked
	 * fully compressed. The GUC instructs to scan the uncompressed chunks anyway.
	 * DML always needs this scan because it can decompress rows itself.
	 */
	bool add_uncompressed_part = ts_guc_scan_uncompressed_chunks || ts_chunk_is_partial(chunk);
	if (ts_chunk_is_compressed(chunk) && ts_cm_functions->decompress_target_segments &&
		!add_uncompressed_part)
	{
		for (PlannerInfo *proot = root->parent_root; proot != NULL && !add_uncompressed_part;
			 proot = proot->parent_root)
		{
			/*
			 * We could additionally check and compare that the relation involved in the subquery
			 * and the DML target relation are one and the same. But these kinds of queries
			 * should be rare.
			 */
			if (proot->parse->commandType == CMD_UPDATE ||
				proot->parse->commandType == CMD_DELETE || proot->parse->commandType == CMD_MERGE)
			{
				add_uncompressed_part = true;
			}
		}
	}

	DEBUG_WAITPOINT("columnar_scan_uncompressed_part_decided");

	CompressionInfo *compression_info = build_compressioninfo(root, ht, chunk, chunk_rel);

	/* double check we don't end up here on single chunk queries with ONLY */
	Assert(compression_info->chunk_rel->reloptkind == RELOPT_OTHER_MEMBER_REL ||
		   (compression_info->chunk_rel->reloptkind == RELOPT_BASEREL &&
			ts_rte_is_marked_for_expansion(compression_info->chunk_rte)));

	SortInfo sort_info =
		build_sortinfo(root, chunk, chunk_rel, compression_info, root->query_pathkeys);

	if (!sort_info.use_compressed_sort && !sort_info.use_batch_sorted_merge)
	{
		sort_info.required_compressed_pathkeys = NIL;
	}

	Assert(ts_chunk_is_compressed(chunk));

	List *uncompressed_table_pathlist = chunk_rel->pathlist;
	List *uncompressed_table_parallel_pathlist = chunk_rel->partial_pathlist;
	chunk_rel->pathlist = NIL;
	chunk_rel->partial_pathlist = NIL;

	/*
	 * We want to consider startup costs so that IndexScan is preferred to
	 * sorted SeqScan when we may have a chance to use SkipScan. We consider
	 * startup costs for LIMIT queries, and SkipScan is basically a
	 * "LIMIT 1" query run "ndistinct" times. At this point we don't have
	 * all information to check if SkipScan can be used, but we can narrow
	 * it down.
	 *
	 * First, check if this query is candidate for SELECT DISTINCT SkipScan.
	 */
	const bool potential_select_distinct = list_length(root->distinct_pathkeys) >= 1;

	/* Next, candidate for DISTINCT aggregate SkipScan */
	const bool potential_distinct_aggregate =
		root->numOrderedAggs >= 1 && list_length(root->group_pathkeys) == 1;

	if (potential_select_distinct || potential_distinct_aggregate)
	{
		chunk_rel->consider_startup = true;
	}

	/* add RangeTblEntry and RelOptInfo for compressed chunk */
	columnar_scan_add_plannerinfo(root,
								  compression_info,
								  chunk,
								  chunk_rel,
								  sort_info.needs_orderby_metadata);

	if (sort_info.use_compressed_sort || sort_info.use_batch_sorted_merge)
	{
		sort_info.required_compressed_pathkeys =
			build_compressed_scan_pathkeys(&sort_info,
										   root,
										   root->query_pathkeys,
										   compression_info);
	}

	RelOptInfo *compressed_rel = compression_info->compressed_rel;

	/* translate chunk_rel->baserestrictinfo */
	bool all_quals_pushed_down = false;
	if (ts_guc_enable_optimizations && ts_guc_enable_columnar_scan_filter_pushdown)
	{
		all_quals_pushed_down = columnar_scan_filter_pushdown(root,
															  compression_info->settings,
															  chunk_rel,
															  compressed_rel,
															  add_uncompressed_part);
	}
	/*
	 * Estimate the size of the compressed chunk table.
	 */
	set_compressed_baserel_size_estimates(root, compressed_rel, compression_info);

	/*
	 * Estimate the size of the compressed batch from Postgres
	 * statistics.
	 */
	compression_info->compressed_batch_size =
		ts_columnar_estimate_compressed_batch_size(compression_info->compressed_rte->relid);

	/*
	 * Add the decompressed row estimate to the chunk rel. The chunk_rel->rows
	 * already has the PG estimate for uncompressed chunk table, which is nonzero
	 * for partial chunks.
	 */
	const double compressed_row_estimate =
		compressed_rel->rows * compression_info->compressed_batch_size;
	const double compressed_tuples_estimate =
		compressed_rel->tuples * compression_info->compressed_batch_size;
	if (!compression_info->single_chunk)
	{
		AppendRelInfo *chunk_info = ts_get_appendrelinfo(root, chunk_rel->relid, false);
		const Index ht_relid = chunk_info->parent_relid;
		RelOptInfo *hypertable_rel = root->simple_rel_array[ht_relid];
		hypertable_rel->rows += compressed_row_estimate;
		/*
		 * For appendrel, set tuples to the same value as rows,
		 * like set_append_rel_size() does.
		 */
		hypertable_rel->tuples += compressed_row_estimate;
	}
	chunk_rel->rows += compressed_row_estimate;
	chunk_rel->tuples += compressed_tuples_estimate;

	/*
	 * Create the paths for the compressed chunk table.
	 */
	create_compressed_scan_paths(root, compressed_rel, compression_info, &sort_info);

	/* create non-parallel paths */
	ListCell *compressed_cell;
	foreach (compressed_cell, compressed_rel->pathlist)
	{
		Path *compressed_path = lfirst(compressed_cell);
		List *decompressed_paths = build_on_single_compressed_path(root,
																   chunk,
																   chunk_rel,
																   compressed_path,
																   add_uncompressed_part,
																   uncompressed_table_pathlist,
																   &sort_info,
																   compression_info,
																   all_quals_pushed_down);

		/*
		 * Add the paths to the chunk relation.
		 */
		ListCell *decompressed_cell;
		foreach (decompressed_cell, decompressed_paths)
		{
			Path *path = lfirst(decompressed_cell);
			add_path(chunk_rel, path);
		}
	}

	/* create parallel paths */
	List *uncompressed_paths_with_parallel =
		list_concat(uncompressed_table_parallel_pathlist, uncompressed_table_pathlist);
	foreach (compressed_cell, compressed_rel->partial_pathlist)
	{
		Path *compressed_path = lfirst(compressed_cell);
		/* Partial parameterized paths are not supported */
		Assert(bms_is_empty(PATH_REQ_OUTER(compressed_path)));
		List *decompressed_paths = build_on_single_compressed_path(root,
																   chunk,
																   chunk_rel,
																   compressed_path,
																   add_uncompressed_part,
																   uncompressed_paths_with_parallel,
																   &sort_info,
																   compression_info,
																   all_quals_pushed_down);
		/*
		 * Add the paths to the chunk relation.
		 */
		ListCell *decompressed_cell;
		foreach (decompressed_cell, decompressed_paths)
		{
			Path *path = lfirst(decompressed_cell);
			add_partial_path(chunk_rel, path);
		}
	}

	/* the chunk_rel now owns the paths, remove them from the compressed_rel so they can't be freed
	 * if it's planned */
	compressed_rel->pathlist = NIL;
	compressed_rel->partial_pathlist = NIL;

	/*
	 * Remove the compressed_rel from planner arrays to prevent it from being
	 * referenced again.
	 */
	root->simple_rel_array[compressed_rel->relid] = NULL;
	root->append_rel_array[compressed_rel->relid] = NULL;

	/* We should never get in the situation with no viable paths. */
	Ensure(chunk_rel->pathlist, "could not create decompression path");
}

/*
 * Check that the query reads only the first row of the scan, so that
 * producing just the first row of each batch gives a valid result.
 */
static bool
metadata_only_query_supported(PlannerInfo *root)
{
	Query *query = root->parse;

	if (!ts_guc_enable_optimizations || !ts_guc_enable_columnarscan_metadata_only ||
		root->limit_tuples != 1.0)
	{
		return false;
	}

	/* Most of these are already implied by limit_tuples being 1, but check them explicitly. */
	if (query->commandType != CMD_SELECT || query->limitCount == NULL ||
		query->limitOffset != NULL || query->limitOption != LIMIT_OPTION_COUNT || query->hasAggs ||
		query->groupClause || query->groupingSets || query->hasWindowFuncs ||
		query->distinctClause || query->setOperations || query->havingQual ||
		query->hasModifyingCTE || query->rowMarks || query->hasTargetSRFs)
	{
		return false;
	}

	/* limit_tuples is also set for stable LIMIT expressions that can change at execution. */
	Const *limit = (Const *) query->limitCount;
	if (!IsA(limit, Const) || limit->constisnull || DatumGetInt64(limit->constvalue) != 1)
	{
		return false;
	}

	/* A join could discard the first row and ask for the next one. */
	return bms_membership(root->all_baserels) == BMS_SINGLETON;
}

typedef enum MetadataOnlySource
{
	METADATA_ONLY_SEGMENTBY,
	METADATA_ONLY_FIRSTLAST,
	METADATA_ONLY_MINMAX,
} MetadataOnlySource;

/*
 * Find the compressed column holding the value of a chunk column in the
 * first output row of a batch.
 */
static AttrNumber
metadata_only_compressed_attno(const CompressionInfo *info, AttrNumber chunk_attno, bool reverse,
							   MetadataOnlySource *source)
{
	Oid chunk_relid = info->chunk_rte->relid;
	Oid compressed_relid = info->compressed_rte->relid;
	char *column_name = get_attname(chunk_relid, chunk_attno, false);

	if (ts_array_is_member(info->settings->fd.segmentby, column_name))
	{
		*source = METADATA_ONLY_SEGMENTBY;
		return get_attnum(compressed_relid, column_name);
	}

	AttrNumber attno = compressed_column_metadata_attno(info->settings,
														chunk_relid,
														chunk_attno,
														compressed_relid,
														reverse ? "last" : "first");
	if (attno != InvalidAttrNumber)
	{
		*source = METADATA_ONLY_FIRSTLAST;
		return attno;
	}

	/*
	 * Min/max holds the first or last row's value only for the leading NOT
	 * NULL orderby column.
	 */
	Var var = { .xpr.type = T_Var, .varno = info->chunk_rel->relid, .varattno = chunk_attno };
	if (ts_array_position(info->settings->fd.orderby, column_name) != 1 ||
		!is_var_notnull(info, &var))
	{
		return InvalidAttrNumber;
	}

	bool desc = ts_array_get_element_bool(info->settings->fd.orderby_desc, 1);
	*source = METADATA_ONLY_MINMAX;
	return compressed_column_metadata_attno(info->settings,
											chunk_relid,
											chunk_attno,
											compressed_relid,
											desc != reverse ? "max" : "min");
}

/*
 * Find a single NOT NULL ORDER BY column with min or max metadata. The top
 * value of each batch is a value of the column in that batch, so sorting the
 * batches on it puts the first row first.
 */
static EquivalenceMember *
metadata_only_minmax_member(PlannerInfo *root, const CompressionInfo *info,
							AttrNumber *compressed_attno)
{
	if (list_length(root->query_pathkeys) != 1)
	{
		return NULL;
	}

	PathKey *pk = linitial_node(PathKey, root->query_pathkeys);
	if (pk->pk_eclass->ec_has_volatile)
	{
		return NULL;
	}

	ListCell *lc;
	foreach (lc, ts_find_ems_for_rel(pk->pk_eclass, info->chunk_rel))
	{
		EquivalenceMember *em = lfirst_node(EquivalenceMember, lc);
		Var *var = extract_valid_column_from_em(em);
		if (var == NULL || var->varcollid != pk->pk_eclass->ec_collation ||
			pk->pk_opfamily !=
				lookup_type_cache(var->vartype, TYPECACHE_BTREE_OPFAMILY)->btree_opf ||
			!is_var_notnull(info, var))
		{
			continue;
		}

		AttrNumber attno =
			compressed_column_metadata_attno(info->settings,
											 info->chunk_rte->relid,
											 var->varattno,
											 info->compressed_rte->relid,
											 pk->pk_cmptype == COMPARE_GT ? "max" : "min");
		if (attno == InvalidAttrNumber)
		{
			continue;
		}

		*compressed_attno = attno;
		return em;
	}

	return NULL;
}

/* Build the compressed pathkey on the min or max metadata column. */
static PathKey *
metadata_only_minmax_pathkey(PlannerInfo *root, const CompressionInfo *info, EquivalenceMember *em,
							 AttrNumber compressed_attno)
{
	PathKey *pk = linitial_node(PathKey, root->query_pathkeys);
	Var *var = extract_valid_column_from_em(em);
	Var *metadata_var = makeVar(info->compressed_rel->relid,
								compressed_attno,
								var->vartype,
								var->vartypmod,
								var->varcollid,
								0);
	Expr *metadata_expr = canonicalize_ec_expression((Expr *) metadata_var,
													 em->em_datatype,
													 pk->pk_eclass->ec_collation);
	EquivalenceClass *ec =
		append_ec_for_metadata_col(root, info, metadata_expr, pk, em->em_datatype);

	return make_canonical_pathkey(root, ec, pk->pk_opfamily, pk->pk_cmptype, pk->pk_nulls_first);
}

/*
 * Create a path that outputs only the first row of each batch, built from
 * segmentby columns and sparse index metadata without decompression. The
 * output is a subset of the chunk rows that starts with the first row in the
 * requested order, if any, so it is only usable for LIMIT 1 queries.
 */
static Path *
columnar_scan_metadata_only_path_create(PlannerInfo *root, const CompressionInfo *info,
										Path *compressed_path, const SortInfo *sort_info,
										bool all_quals_pushed_down)
{
	if (!metadata_only_query_supported(root))
	{
		return NULL;
	}

	if (info->chunk_rel->baserestrictinfo != NIL && !all_quals_pushed_down)
	{
		return NULL;
	}

	if (compressed_path->parallel_workers > 0 || !bms_is_empty(PATH_REQ_OUTER(compressed_path)))
	{
		return NULL;
	}

	/*
	 * An ORDER BY must be fully satisfied by the order of the batches, or by
	 * sorting them on the min/max metadata of the ORDER BY column.
	 */
	const bool ordered = root->query_pathkeys != NIL;
	EquivalenceMember *minmax_em = NULL;
	AttrNumber minmax_chunk_attno = InvalidAttrNumber;
	AttrNumber minmax_compressed_attno = InvalidAttrNumber;
	if (ordered && !sort_info->use_compressed_sort && !sort_info->use_batch_sorted_merge)
	{
		minmax_em = metadata_only_minmax_member(root, info, &minmax_compressed_attno);
		if (minmax_em == NULL)
		{
			return NULL;
		}
		minmax_chunk_attno = extract_valid_column_from_em(minmax_em)->varattno;
	}
	const bool reverse = ordered && sort_info->reverse;

	Bitmapset *attrs_needed = NULL;
	pull_varattnos((Node *) info->chunk_rel->reltarget->exprs,
				   info->chunk_rel->relid,
				   &attrs_needed);

	List *metadata_chunk_attnos = NIL;
	List *metadata_compressed_attnos = NIL;
	bool has_minmax = false;
	bool has_firstlast = false;
	int bit = -1;
	while ((bit = bms_next_member(attrs_needed, bit)) >= 0)
	{
		AttrNumber chunk_attno = bit + FirstLowInvalidHeapAttributeNumber;
		if (chunk_attno == TableOidAttributeNumber)
		{
			continue;
		}

		if (chunk_attno <= 0)
		{
			return NULL;
		}

		MetadataOnlySource source = METADATA_ONLY_MINMAX;
		AttrNumber compressed_attno = minmax_compressed_attno;
		if (chunk_attno != minmax_chunk_attno)
		{
			compressed_attno = metadata_only_compressed_attno(info, chunk_attno, reverse, &source);
			/* Sorted on min/max, other columns must be constant within a batch. */
			if (compressed_attno == InvalidAttrNumber ||
				(minmax_em != NULL && source != METADATA_ONLY_SEGMENTBY))
			{
				return NULL;
			}
		}
		has_minmax |= source == METADATA_ONLY_MINMAX;
		has_firstlast |= source == METADATA_ONLY_FIRSTLAST;

		metadata_chunk_attnos = lappend_int(metadata_chunk_attnos, chunk_attno);
		metadata_compressed_attnos = lappend_int(metadata_compressed_attnos, compressed_attno);
	}

	/*
	 * In reverse, min/max holds the first of equal values rather than the
	 * last row's, so it must not be combined with last row values.
	 */
	if (reverse && has_minmax && has_firstlast)
	{
		return NULL;
	}

	ColumnarScanPath *path =
		columnar_scan_path_create(root, info, compressed_path, all_quals_pushed_down);
	path->metadata_only = true;
	path->metadata_chunk_attnos = metadata_chunk_attnos;
	path->metadata_compressed_attnos = metadata_compressed_attnos;
	path->enable_bulk_decompression = false;
	path->reverse = reverse;
	if (ordered)
	{
		path->needs_orderby_metadata = sort_info->needs_orderby_metadata;
		path->required_compressed_pathkeys =
			minmax_em ?
				list_make1(
					metadata_only_minmax_pathkey(root, info, minmax_em, minmax_compressed_attno)) :
				sort_info->required_compressed_pathkeys;
		path->custom_path.path.pathkeys = sort_info->decompressed_sort_pathkeys;
	}

	/* One output row per compressed tuple, and a top-1 sort if the input is not sorted. */
	Path *input_path = compressed_path;
	if (!pathkeys_contained_in(path->required_compressed_pathkeys, compressed_path->pathkeys))
	{
		input_path = (Path *) create_sort_path(root,
											   info->compressed_rel,
											   compressed_path,
											   path->required_compressed_pathkeys,
											   1.0);
	}

	path->custom_path.path.rows = compressed_path->rows;
	path->custom_path.path.startup_cost = input_path->startup_cost;
	path->custom_path.path.total_cost =
		input_path->total_cost + compressed_path->rows * cpu_tuple_cost;

	return &path->custom_path.path;
}

/*
 * Add various decompression paths that are possible based on the given
 * compressed path.
 */
static List *
build_on_single_compressed_path(PlannerInfo *root, const Chunk *chunk, RelOptInfo *chunk_rel,
								Path *compressed_path, bool add_uncompressed_part,
								List *uncompressed_table_pathlist, const SortInfo *sort_info,
								const CompressionInfo *compression_info, bool all_quals_pushed_down)
{
	/*
	 * We skip any BitmapScan parameterized paths here as supporting
	 * those would require fixing up the internal scan. Since we
	 * currently do not do this BitmapScans would be generated
	 * when we have a parameterized path on a compressed column
	 * that would have invalid references due to our
	 * EquivalenceClasses.
	 */
	if (IsA(compressed_path, BitmapHeapPath) && compressed_path->param_info)
	{
		return NIL;
	}

	/*
	 * Filter out all paths that try to JOIN the compressed chunk on the
	 * hypertable or the uncompressed chunk
	 * Ideally, we wouldn't create these paths in the first place.
	 * However, create_join_clause code is called by PG while generating paths for the
	 * compressed_rel via generate_implied_equalities_for_column.
	 * create_join_clause ends up creating rinfo's between compressed_rel and ht because
	 * PG does not know that compressed_rel is related to ht in anyway.
	 * The parent-child relationship between chunk_rel and ht is known
	 * to PG and so it does not try to create meaningless rinfos for that case.
	 */
	if (compressed_path->param_info != NULL)
	{
		if (bms_is_member(chunk_rel->relid, compressed_path->param_info->ppi_req_outer))
		{
			return NIL;
		}

		/* check if this is path made with references between
		 * compressed_rel + hypertable or a nesting subquery.
		 * The latter can happen in the case of UNION queries. see github 2917. This
		 * happens since PG is not aware that the nesting
		 * subquery that references the hypertable is a parent of compressed_rel as well.
		 */
		if (bms_overlap(compression_info->parent_relids,
						compressed_path->param_info->ppi_req_outer))
		{
			return NIL;
		}
	}

	/* Answering from metadata is always cheaper, so it replaces the other paths. */
	if (!add_uncompressed_part)
	{
		Path *metadata_path = columnar_scan_metadata_only_path_create(root,
																	  compression_info,
																	  compressed_path,
																	  sort_info,
																	  all_quals_pushed_down);
		if (metadata_path != NULL)
		{
			return list_make1(metadata_path);
		}
	}

	Path *chunk_path_no_sort = (Path *)
		columnar_scan_path_create(root, compression_info, compressed_path, all_quals_pushed_down);
	List *decompressed_paths = list_make1(chunk_path_no_sort);

	if (chunk_rel->consider_startup &&
		((ColumnarScanPath *) chunk_path_no_sort)->enable_bulk_decompression &&
		sort_info->decompressed_sort_pathkeys == NIL)
	{
		/*
		 * Planner requests paths with cheap startup, but there are no ordering
		 * requirements. Probably it's a LIMIT without ORDER BY. Such queries
		 * are poorly defined, but are often used for interactive data
		 * exploration. To reduce latency for this case, try a version with
		 * row-by-row decompression as well.
		 */
		ColumnarScanPath *path_copy =
			copy_columnar_scan_path((ColumnarScanPath *) chunk_path_no_sort);
		path_copy->enable_bulk_decompression = false;

		cost_columnar_scan(compression_info, path_copy, compressed_path);

		decompressed_paths = lappend(decompressed_paths, path_copy);
	}

	/*
	 * Create a path for the batch sorted merge optimization. This optimization
	 * performs a sorted merge of the involved batches by using a binary heap
	 * and preserving the compression order. This optimization is only
	 * considered if we can't push down the sort to the compressed chunk. If we
	 * can push down the sort, the batches can be directly consumed in this
	 * order and we don't need to use this optimization.
	 */
	if (sort_info->use_batch_sorted_merge && ts_guc_enable_decompression_sorted_merge)
	{
		Assert(!sort_info->use_compressed_sort);
		ColumnarScanPath *path_copy =
			copy_columnar_scan_path((ColumnarScanPath *) chunk_path_no_sort);

		path_copy->reverse = sort_info->reverse;
		path_copy->batch_sorted_merge = true;
		path_copy->enable_bulk_decompression = false;

		/*
		 * The segment by optimization is only enabled if it can deliver the tuples in the
		 * same order as the query requested it. So, we can just copy the pathkeys of the
		 * query here.
		 */
		path_copy->custom_path.path.pathkeys = sort_info->decompressed_sort_pathkeys;
		path_copy->required_compressed_pathkeys = sort_info->required_compressed_pathkeys;

		/* Setup batch sorted merge per-column comparison */
		path_copy->required_pathkey_ems = sort_info->required_pathkey_ems;

		cost_batch_sorted_merge(root, compression_info, sort_info, path_copy, compressed_path);

		if (ts_guc_debug_require_batch_sorted_merge == DRO_Force)
		{
			path_copy->custom_path.path.startup_cost = cpu_tuple_cost;
			path_copy->custom_path.path.total_cost = 2 * cpu_tuple_cost;
		}

		decompressed_paths = lappend(decompressed_paths, path_copy);
	}
	else if (ts_guc_debug_require_batch_sorted_merge == DRO_Require ||
			 ts_guc_debug_require_batch_sorted_merge == DRO_Force)
	{
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("debug: batch sorted merge is required but not possible at planning "
						"time")));
	}

	/*
	 * If we can push down the sort below the ColumnarScan node, we set the
	 * pathkeys of the decompress node to the decompressed_sort_pathkeys. We
	 * will determine whether to put an actual sort between the decompression
	 * node and the scan during plan creation.
	 */
	if (sort_info->use_compressed_sort)
	{
		ColumnarScanPath *columnar_scan_with_compressed_sort = NULL;
		Path dummy_sort_path; /* dummy for result of cost_sort */
		Path *compressed_path_for_cost = NULL;

		if (pathkeys_contained_in(sort_info->required_compressed_pathkeys,
								  compressed_path->pathkeys))
		{
			/*
			 * The compressed path already has the required ordering. Modify
			 * in place the no-sorting path we just created above.
			 */
			ColumnarScanPath *path = (ColumnarScanPath *) chunk_path_no_sort;
			path->reverse = sort_info->reverse;
			path->needs_orderby_metadata = sort_info->needs_orderby_metadata;
			path->required_compressed_pathkeys = sort_info->required_compressed_pathkeys;
			path->custom_path.path.pathkeys = sort_info->decompressed_sort_pathkeys;

			columnar_scan_with_compressed_sort = path;
			compressed_path_for_cost = linitial(path->custom_path.custom_paths);
		}
		else
		{
			/*
			 * We must sort the underlying compressed path to get the
			 * required ordering. Make a copy of no-sorting path and modify
			 * it accordingly
			 */
			ColumnarScanPath *path_copy =
				copy_columnar_scan_path((ColumnarScanPath *) chunk_path_no_sort);
			path_copy->reverse = sort_info->reverse;
			path_copy->needs_orderby_metadata = sort_info->needs_orderby_metadata;
			path_copy->required_compressed_pathkeys = sort_info->required_compressed_pathkeys;
			path_copy->custom_path.path.pathkeys = sort_info->decompressed_sort_pathkeys;

			/*
			 * Add costing for a sort. The standard Postgres pattern is to add the cost during
			 * path creation, but not add the sort path itself, that's done during plan
			 * creation. Examples of this in: create_merge_append_path &
			 * create_merge_append_plan
			 */

			cost_sort(&dummy_sort_path,
					  root,
					  sort_info->required_compressed_pathkeys,
#if PG18_GE
					  compressed_path->disabled_nodes,
#endif
					  compressed_path->total_cost,
					  compressed_path->rows,
					  compressed_path->pathtarget->width,
					  0.0,
					  work_mem,
					  -1);

			cost_columnar_scan(compression_info, path_copy, &dummy_sort_path);

			decompressed_paths = lappend(decompressed_paths, path_copy);

			columnar_scan_with_compressed_sort = path_copy;
			compressed_path_for_cost = &dummy_sort_path;
		}

		if (chunk_rel->consider_startup &&
			columnar_scan_with_compressed_sort->enable_bulk_decompression)
		{
			/*
			 * Try a version with row-by-row decompression too, if the planner
			 * requests the paths with cheap startup. Typically it happens with
			 * ORDER BY + LIMIT. Row-by-row decompression is only useful if
			 * there is no sort above the columnar scan, because a sort would
			 * require a full decompression anyway.
			 */
			ColumnarScanPath *path_copy =
				copy_columnar_scan_path(columnar_scan_with_compressed_sort);
			path_copy->enable_bulk_decompression = false;

			cost_columnar_scan(compression_info, path_copy, compressed_path_for_cost);

			decompressed_paths = lappend(decompressed_paths, path_copy);
		}
	}

	/*
	 * Also try explicit sort after decompression, if we couldn't push down the
	 * sort. Don't do this for parallel plans, because in this case it is
	 * typically done with Sort under Gather node. This splits the Sort in
	 * per-worker buckets, so splitting the buckets further per-chunk is less
	 * important.
	 */
	if (!sort_info->use_compressed_sort && chunk_path_no_sort->parallel_workers == 0)
	{
		Path *sort_above_chunk =
			make_chunk_sorted_path(root, chunk_rel, chunk_path_no_sort, compressed_path, sort_info);
		if (sort_above_chunk != NULL)
		{
			decompressed_paths = lappend(decompressed_paths, sort_above_chunk);
		}
	}

	if (!add_uncompressed_part)
	{
		/*
		 * If the chunk has only the compressed part, we're done.
		 */
		return decompressed_paths;
	}

	/*
	 * This is a partially compressed chunk, we have to combine data from
	 * compressed and uncompressed chunk.
	 */
	List *combined_paths = NIL;

	/*
	 * All decompressed paths we've built have the same parameterization since
	 * we're building on a single compressed path. We only inherit the
	 * parameterization from it and don't add our own.
	 */
	Bitmapset *req_outer = PATH_REQ_OUTER(chunk_path_no_sort);

	/*
	 * Look up the uncompressed chunk paths. We might need an unordered path
	 * (SeqScan) and an ordered path (e.g. IndexScan).
	 */
	Path *unordered_uncompressed_path = get_cheapest_path_for_pathkeys(uncompressed_table_pathlist,
																	   NIL,
																	   req_outer,
																	   TOTAL_COST,
																	   false);
	Ensure(unordered_uncompressed_path != NULL,
		   "couldn't find a scan path for uncompressed chunk table");

	Path *ordered_uncompressed_path = NULL;
	if (sort_info->decompressed_sort_pathkeys != NIL)
	{
		ordered_uncompressed_path =
			get_cheapest_path_for_pathkeys(uncompressed_table_pathlist,
										   sort_info->decompressed_sort_pathkeys,
										   req_outer,
										   TOTAL_COST,
										   false);
	}

	/*
	 * All children of an append path are required to have the same parameterization
	 * so we reparameterize here when we couldn't get a path with the parameterization
	 * we need. Reparameterization should always succeed here since uncompressed_path
	 * should always be a scan.
	 */
	if (!bms_equal(req_outer, PATH_REQ_OUTER(unordered_uncompressed_path)))
	{
		unordered_uncompressed_path =
			reparameterize_path(root, unordered_uncompressed_path, req_outer, 1.0);
		Ensure(unordered_uncompressed_path != NULL,
			   "couldn't reparameterize a scan path for uncompressed chunk table");
	}
	if (ordered_uncompressed_path != NULL &&
		!bms_equal(req_outer, PATH_REQ_OUTER(ordered_uncompressed_path)))
	{
		ordered_uncompressed_path =
			reparameterize_path(root, ordered_uncompressed_path, req_outer, 1.0);
	}

	/*
	 * Create plain Append, potentially parallel. It only makes sense for the
	 * unsorted input paths.
	 */
	{
		const int workers = Max(chunk_path_no_sort->parallel_workers,
								unordered_uncompressed_path->parallel_workers);

		List *parallel_paths = NIL;
		List *sequential_paths = NIL;

		if (chunk_path_no_sort->parallel_workers > 0)
		{
			parallel_paths = lappend(parallel_paths, chunk_path_no_sort);
		}
		else
		{
			sequential_paths = lappend(sequential_paths, chunk_path_no_sort);
		}

		if (unordered_uncompressed_path->parallel_workers > 0)
		{
			parallel_paths = lappend(parallel_paths, unordered_uncompressed_path);
		}
		else
		{
			sequential_paths = lappend(sequential_paths, unordered_uncompressed_path);
		}

		Path *plain_append =
			(Path *) create_append_path(/* root = */ root,
										/* rel = */ chunk_rel,
#if PG19_GE
										/* input = */
										(AppendPathInput){ .subpaths = sequential_paths,
														   .partial_subpaths = parallel_paths },
#else
										/* subpaths = */ sequential_paths,
										/* partial_subpaths = */ parallel_paths,
#endif
										/* pathkeys = */ NIL,
										/* required_outer = */ req_outer,
										/* parallel_workers = */ workers,
										/* parallel_aware = */ workers > 0,
										/* rows = */ chunk_path_no_sort->rows +
											unordered_uncompressed_path->rows);

		combined_paths = lappend(combined_paths, plain_append);
	}

	if (sort_info->decompressed_sort_pathkeys == NIL)
	{
		/*
		 * No sorting requested, so we're done after creating the plain Append
		 * above.
		 */
		return combined_paths;
	}

	/*
	 * We require sorting, try MergeAppend.
	 */
	Path *uncompressed_path_for_merge = ordered_uncompressed_path;
	if (uncompressed_path_for_merge == NULL || IsA(uncompressed_path_for_merge, SortPath))
	{
		/*
		 * Don't use explicit Sort as MergeAppend child, because the
		 * MergeAppend adds the required sorting anyway. With the explicit
		 * Sort it still works but performs the pathkey lookups twice, which
		 * leads to planning performance regression.
		 */
		uncompressed_path_for_merge = unordered_uncompressed_path;
	}
	if (uncompressed_path_for_merge->parallel_workers > 0)
	{
		/*
		 * MergeAppend can't be parallel.
		 */
		return combined_paths;
	}

	/*
	 * For Merge Append, we consider:
	 * 1) explicit sorting over decompressed path,
	 * 2) compressed sort pushdown path,
	 * 3) batch sorted merge path.
	 * We have to make a cost-based decision between them (i.e. batch sorted
	 * merge might be more expensive due to memory requirements).
	 */
	ListCell *lc;
	foreach (lc, decompressed_paths)
	{
		Path *decompression_path = lfirst(lc);
		if (decompression_path->parallel_workers > 0)
		{
			/*
			 * MergeAppend can't be parallel.
			 */
			continue;
		}

		if (!bms_is_empty(chunk_rel->lateral_relids) || !bms_is_empty(req_outer))
		{
			/*
			 * Parametrized MergeAppend paths are not supported.
			 */
			continue;
		}

		if (IsA(decompression_path, SortPath))
		{
			/*
			 * We have to remove the explicit Sort, otherwise it will lead to
			 * planning time regression because of double call of
			 * prepare_sort_from_pathkeys() in MergeAppend plan creation.
			 */
			decompression_path = castNode(SortPath, decompression_path)->subpath;
		}

		Path *merge_append =
			(Path *) create_merge_append_path(root,
											  chunk_rel,
											  list_make2(decompression_path,
														 uncompressed_path_for_merge),
#if PG19_GE
											  /* child_append_relid_sets = */ NIL,
#endif
											  sort_info->decompressed_sort_pathkeys,
											  req_outer);
		combined_paths = lappend(combined_paths, merge_append);
	}

	return combined_paths;
}

/*
 * Add a var for a particular column to the reltarget. attrs_used is a bitmap
 * of which columns we already have in reltarget. We do not add the columns that
 * are already there, and update it after adding something.
 */
static void
compressed_reltarget_add_var_for_column(RelOptInfo *compressed_rel, Oid compressed_relid,
										const char *column_name, Bitmapset **attrs_used)
{
	AttrNumber attnum = get_attnum(compressed_relid, column_name);
	Assert(attnum > 0);

	if (bms_is_member(attnum, *attrs_used))
	{
		/* This column is already in reltarget, we don't need duplicates. */
		return;
	}

	*attrs_used = bms_add_member(*attrs_used, attnum);

	Oid typid, collid;
	int32 typmod;
	get_atttypetypmodcoll(compressed_relid, attnum, &typid, &typmod, &collid);
	compressed_rel->reltarget->exprs =
		lappend(compressed_rel->reltarget->exprs,
				makeVar(compressed_rel->relid, attnum, typid, typmod, collid, 0));
}

/* copy over the vars from the chunk_rel->reltarget to the compressed_rel->reltarget
 * altering the fields that need it
 */
static void
compressed_rel_setup_reltarget(RelOptInfo *compressed_rel, CompressionInfo *info,
							   bool needs_orderby_metadata, bool needs_firstlast_metadata)
{
	bool have_whole_row_var = false;
	Bitmapset *attrs_used = NULL;

	Oid compressed_relid = info->compressed_rte->relid;

	/*
	 * We have to decompress three kinds of columns:
	 * 1) output targetlist of the relation,
	 * 2) columns required for the quals (WHERE),
	 * 3) columns required for joins.
	 */
	List *exprs = list_copy(info->chunk_rel->reltarget->exprs);
	ListCell *lc;
	foreach (lc, info->chunk_rel->baserestrictinfo)
	{
		exprs = lappend(exprs, ((RestrictInfo *) lfirst(lc))->clause);
	}
	foreach (lc, info->chunk_rel->joininfo)
	{
		exprs = lappend(exprs, ((RestrictInfo *) lfirst(lc))->clause);
	}

	/*
	 * Now go over the required expressions we prepared above, and add the
	 * required columns to the compressed reltarget.
	 */
	info->compressed_rel->reltarget->exprs = NIL;
	foreach (lc, exprs)
	{
		ListCell *lc2;
		List *chunk_vars = pull_var_clause(lfirst(lc), PVC_RECURSE_PLACEHOLDERS);
		foreach (lc2, chunk_vars)
		{
			char *column_name;
			Var *chunk_var = castNode(Var, lfirst(lc2));

			/* skip vars that aren't from the uncompressed chunk */
			if ((Index) chunk_var->varno != info->chunk_rel->relid)
			{
				continue;
			}

			/*
			 * If there's a system column or whole-row reference, add a whole-
			 * row reference, and we're done.
			 */
			if (chunk_var->varattno <= 0)
			{
				have_whole_row_var = true;
				continue;
			}

			column_name = get_attname(info->chunk_rte->relid, chunk_var->varattno, false);
			compressed_reltarget_add_var_for_column(compressed_rel,
													compressed_relid,
													column_name,
													&attrs_used);

			/* if the column is an orderby, add its metadata columns too */
			int16 index = ts_array_position(info->settings->fd.orderby, column_name);
			if (index != 0)
			{
				char *lower_name;
				char *upper_name;
				orderby_sparse_metadata_names(info->settings, index, &lower_name, &upper_name);
				compressed_reltarget_add_var_for_column(compressed_rel,
														compressed_relid,
														lower_name,
														&attrs_used);
				compressed_reltarget_add_var_for_column(compressed_rel,
														compressed_relid,
														upper_name,
														&attrs_used);
			}
		}
	}

	/* metadata only scans read the first/last or min/max value of non-segmentby output columns */
	if (needs_firstlast_metadata)
	{
		Bitmapset *output_attrs = NULL;
		pull_varattnos((Node *) info->chunk_rel->reltarget->exprs,
					   info->chunk_rel->relid,
					   &output_attrs);

		int bit = -1;
		while ((bit = bms_next_member(output_attrs, bit)) >= 0)
		{
			AttrNumber chunk_attno = bit + FirstLowInvalidHeapAttributeNumber;
			if (chunk_attno <= 0)
			{
				continue;
			}

			static const char *const metadata_types[] = { "first", "last", "min", "max" };
			for (size_t i = 0; i < lengthof(metadata_types); i++)
			{
				AttrNumber attno = compressed_column_metadata_attno(info->settings,
																	info->chunk_rte->relid,
																	chunk_attno,
																	compressed_relid,
																	metadata_types[i]);
				if (attno != InvalidAttrNumber)
				{
					compressed_reltarget_add_var_for_column(compressed_rel,
															compressed_relid,
															get_attname(compressed_relid,
																		attno,
																		false),
															&attrs_used);
				}
			}
		}
	}

	/* always add the count column */
	compressed_reltarget_add_var_for_column(compressed_rel,
											compressed_relid,
											COMPRESSION_COLUMN_METADATA_COUNT_NAME,
											&attrs_used);

	/* add the sequence number or orderby metadata columns if we try to order by them*/
	if (needs_orderby_metadata)
	{
		if (info->has_seq_num)
		{
			compressed_reltarget_add_var_for_column(compressed_rel,
													compressed_relid,
													COMPRESSION_COLUMN_METADATA_SEQUENCE_NUM_NAME,
													&attrs_used);
		}
		else
		{
			for (int i = 1; i <= ts_array_length(info->settings->fd.orderby); i++)
			{
				char *lower_name;
				char *upper_name;
				orderby_sparse_metadata_names(info->settings, i, &lower_name, &upper_name);
				compressed_reltarget_add_var_for_column(compressed_rel,
														compressed_relid,
														lower_name,
														&attrs_used);
				compressed_reltarget_add_var_for_column(compressed_rel,
														compressed_relid,
														upper_name,
														&attrs_used);
			}
		}
	}

	/*
	 * It doesn't make sense to request a whole-row var from the compressed
	 * chunk scan. If it is requested, just fetch the rest of columns. The
	 * whole-row var will be created by the projection of ColumnarScan node.
	 */
	if (have_whole_row_var)
	{
		for (int i = 1; i <= info->chunk_rel->max_attr; i++)
		{
			char *column_name = get_attname(info->chunk_rte->relid,
											i,
											/* missing_ok = */ false);
			AttrNumber chunk_attno = get_attnum(info->chunk_rte->relid, column_name);
			if (chunk_attno == InvalidAttrNumber)
			{
				/* Skip the dropped column. */
				continue;
			}

			AttrNumber compressed_attno = get_attnum(info->compressed_rte->relid, column_name);
			if (compressed_attno == InvalidAttrNumber)
			{
				elog(ERROR,
					 "column '%s' not found in the compressed chunk '%s'",
					 column_name,
					 get_rel_name(info->compressed_rte->relid));
			}

			if (bms_is_member(compressed_attno, attrs_used))
			{
				continue;
			}

			compressed_reltarget_add_var_for_column(compressed_rel,
													compressed_relid,
													column_name,
													&attrs_used);
		}
	}
}

static Bitmapset *
columnar_scan_adjust_child_relids(Bitmapset *src, int chunk_relid, int compressed_chunk_relid)
{
	Bitmapset *result = NULL;
	if (src != NULL)
	{
		result = bms_copy(src);
		result = bms_del_member(result, chunk_relid);
		result = bms_add_member(result, compressed_chunk_relid);
	}
	return result;
}

/* based on adjust_appendrel_attrs_mutator handling of RestrictInfo */
static Node *
chunk_joininfo_mutator(Node *node, CompressionInfo *context)
{
	if (node == NULL)
	{
		return NULL;
	}

	if (IsA(node, Var))
	{
		Var *var = castNode(Var, node);
		Var *compress_var = copyObject(var);
		char *column_name;
		AttrNumber compressed_attno;
		if ((Index) var->varno != context->chunk_rel->relid)
		{
			return (Node *) var;
		}

		column_name = get_attname(context->chunk_rte->relid, var->varattno, false);
		compressed_attno = get_attnum(context->compressed_rte->relid, column_name);
		compress_var->varno = context->compressed_rel->relid;
		compress_var->varattno = compressed_attno;

		return (Node *) compress_var;
	}
	else if (IsA(node, RestrictInfo))
	{
		RestrictInfo *oldinfo = (RestrictInfo *) node;
		RestrictInfo *newinfo = makeNode(RestrictInfo);

		/* Copy all flat-copiable fields */
		memcpy(newinfo, oldinfo, sizeof(RestrictInfo));

		/* Recursively fix the clause itself */
		newinfo->clause = (Expr *) chunk_joininfo_mutator((Node *) oldinfo->clause, context);

		/* and the modified version, if an OR clause */
		newinfo->orclause = (Expr *) chunk_joininfo_mutator((Node *) oldinfo->orclause, context);

		/* adjust relid sets too */
		newinfo->clause_relids = columnar_scan_adjust_child_relids(oldinfo->clause_relids,
																   context->chunk_rel->relid,
																   context->compressed_rel->relid);
		newinfo->required_relids =
			columnar_scan_adjust_child_relids(oldinfo->required_relids,
											  context->chunk_rel->relid,
											  context->compressed_rel->relid);
		newinfo->outer_relids = columnar_scan_adjust_child_relids(oldinfo->outer_relids,
																  context->chunk_rel->relid,
																  context->compressed_rel->relid);
		newinfo->left_relids = columnar_scan_adjust_child_relids(oldinfo->left_relids,
																 context->chunk_rel->relid,
																 context->compressed_rel->relid);
		newinfo->right_relids = columnar_scan_adjust_child_relids(oldinfo->right_relids,
																  context->chunk_rel->relid,
																  context->compressed_rel->relid);

		newinfo->eval_cost.startup = -1;
		newinfo->norm_selec = -1;
		newinfo->outer_selec = -1;
		newinfo->left_em = NULL;
		newinfo->right_em = NULL;
		newinfo->scansel_cache = NIL;
		newinfo->left_bucketsize = -1;
		newinfo->right_bucketsize = -1;
		newinfo->left_mcvfreq = -1;
		newinfo->right_mcvfreq = -1;
		return (Node *) newinfo;
	}
	return expression_tree_mutator(node, chunk_joininfo_mutator, context);
}

/* Check if the expression references a compressed column in compressed chunk. */
static bool
has_compressed_vars_walker(Node *node, CompressionInfo *info)
{
	if (node == NULL)
	{
		return false;
	}

	if (IsA(node, Var))
	{
		Var *var = castNode(Var, node);
		if ((Index) var->varno != info->compressed_rel->relid)
		{
			return false;
		}

		if (var->varattno <= 0)
		{
			/*
			 * Shouldn't see a system var here, might be a whole row var?
			 * In any case, we can't push it down to the compressed scan level.
			 */
			return true;
		}

		if (bms_is_member(var->varattno, info->compressed_attnos_in_compressed_chunk))
		{
			return true;
		}

		return false;
	}

	return expression_tree_walker(node, has_compressed_vars_walker, info);
}

static bool
has_compressed_vars(RestrictInfo *ri, CompressionInfo *info)
{
	return expression_tree_walker((Node *) ri->clause, has_compressed_vars_walker, info);
}

/* translate chunk_rel->joininfo for compressed_rel
 * this is necessary for create_index_path which gets join clauses from
 * rel->joininfo and sets up parameterized paths (in rel->ppilist).
 * ppi_clauses is finally used to add any additional filters on the
 * indexpath when creating a plan in create_indexscan_plan.
 * Otherwise we miss additional filters that need to be applied after
 * the index plan is executed (github issue 1558)
 */
static void
compressed_rel_setup_joininfo(RelOptInfo *compressed_rel, CompressionInfo *info)
{
	RelOptInfo *chunk_rel = info->chunk_rel;
	ListCell *lc;
	List *compress_joininfo = NIL;
	foreach (lc, chunk_rel->joininfo)
	{
		RestrictInfo *ri = (RestrictInfo *) lfirst(lc);

		RestrictInfo *adjusted = (RestrictInfo *) chunk_joininfo_mutator((Node *) ri, info);
		Assert(IsA(adjusted, RestrictInfo));

		if (has_compressed_vars(adjusted, info))
		{
			/*
			 * We can't check clauses that refer to compressed columns during
			 * the compressed scan.
			 */
			continue;
		}

		compress_joininfo = lappend(compress_joininfo, adjusted);
	}
	compressed_rel->joininfo = compress_joininfo;
}

typedef struct EMCreationContext
{
	Oid uncompressed_relid;
	Oid compressed_relid;
	Index uncompressed_relid_idx;
	Index compressed_relid_idx;
	CompressionSettings *settings;
} EMCreationContext;

static Node *
create_var_for_compressed_equivalence_member(Var *var, const EMCreationContext *context,
											 const char *attname)
{
	/* based on adjust_appendrel_attrs_mutator */
	Assert((Index) var->varno == context->uncompressed_relid_idx);
	Assert(var->varattno > 0);

	var = (Var *) copyObject(var);

	if (var->varlevelsup == 0)
	{
		var->varno = context->compressed_relid_idx;
		var->varattno = get_attnum(context->compressed_relid, attname);
		var->varnosyn = var->varno;
		var->varattnosyn = var->varattno;

		return (Node *) var;
	}

	return NULL;
}

/* This function is inspired by the Postgres add_child_rel_equivalences. */
static bool
add_segmentby_to_equivalence_class(PlannerInfo *root, EquivalenceClass *cur_ec,
								   CompressionInfo *info, EMCreationContext *context)
{
	TimescaleDBPrivate *compressed_fdw_private =
		(TimescaleDBPrivate *) info->compressed_rel->fdw_private;
	Assert(compressed_fdw_private != NULL);

	bool found = false;
	EquivalenceMember *cur_em;
	List *segmentby_ems = NIL;
#if PG18_GE
	/* Use specialized iterator to include child ems.
	 *
	 * https://github.com/postgres/postgres/commit/d69d45a5
	 */
	EquivalenceMemberIterator it;
	Bitmapset *relids = bms_make_singleton(info->chunk_rel->relid);
	/* If hypertable is itself a child, we need to look for it in child members iterator */
	if (info->ht_rel->reloptkind == RELOPT_OTHER_MEMBER_REL)
	{
		relids = bms_add_member(relids, info->ht_rel->relid);
	}
	setup_eclass_member_iterator(&it, cur_ec, relids);
	while ((cur_em = eclass_member_iterator_next(&it)) != NULL)
	{
#else
	ListCell *lc;
	foreach (lc, cur_ec->ec_members)
	{
		cur_em = (EquivalenceMember *) lfirst(lc);
#endif
		Expr *child_expr;
		Relids new_relids;

		/* only consider EquivalenceMembers that are Vars, possibly with RelabelType, of the
		 * uncompressed chunk */
		Var *var = extract_valid_column_from_em(cur_em);

		/* TODO: we'll need to handle child hypertables in PG18+ properly at some point,
		 * otherwise we have to discard segmentby sort optimizations on queries like
		 * select * from ht_seg UNION ALL select * from ht_seg ORDER BY seg */

		/*
		 * We want to base our equivalence member on the hypertable equivalence
		 * member, not on the uncompressed chunk one. We can't just check for
		 * em_is_child though because the hypertable might be a child itself and not
		 * a top-level EquivalenceMember. This is mostly relevant for PG16+ where
		 * we have to specify a parent for the newly created equivalence member.
		 */
		if (!var || (Index) var->varno != info->ht_rel->relid)
		{
			continue;
		}

		/* given that the em is a var of the uncompressed chunk, the relid of the chunk should
		 * be set on the em */
		Assert(bms_is_member(info->ht_rel->relid, cur_em->em_relids));
		Assert(OidIsValid(info->ht_rte->relid));

		const char *attname = get_attname(info->ht_rte->relid, var->varattno, false);

		if (!ts_array_is_member(context->settings->fd.segmentby, attname))
		{
			continue;
		}

		child_expr = (Expr *) create_var_for_compressed_equivalence_member(var, context, attname);
		if (child_expr == NULL)
		{
			continue;
		}

		/* #8681: coerce compressed var to current equivalence member type/collation,
		 *  in case we dug the "cur_em->em_expr" var from under RelabelTypes
		 */
		child_expr =
			canonicalize_ec_expression(child_expr, cur_em->em_datatype, cur_ec->ec_collation);

		/*
		 * Transform em_relids to match.  Note we do *not* do
		 * pull_varnos(child_expr) here, as for example the
		 * transformation might have substituted a constant, but we
		 * don't want the child member to be marked as constant.
		 */
		new_relids = bms_copy(cur_em->em_relids);
		new_relids = bms_del_member(new_relids, info->ht_rel->relid);
		new_relids = bms_add_members(new_relids, info->compressed_rel->relids);

		/* copied from add_eq_member */
		{
			EquivalenceMember *em = makeNode(EquivalenceMember);

			em->em_expr = child_expr;
			em->em_relids = new_relids;
			em->em_is_const = false;
			em->em_is_child = true;
			em->em_datatype = cur_em->em_datatype;
			em->em_jdomain = cur_em->em_jdomain;
			em->em_parent = cur_em;

			/*
			 * In some cases the new EC member is likely to be accessed soon, so
			 * it would make sense to add it to the front, but we cannot do that
			 * here. If we do that, the compressed chunk EM might get picked as
			 * SortGroupExpr by cost_incremental_sort, and estimate_num_groups
			 * will assert that the rel is simple rel, but it will fail because
			 * the compressed chunk rel is a deadrel. Anyway, it wouldn't make
			 * sense to estimate the group numbers by one append member,
			 * probably Postgres expects to see the parent relation first in the
			 * EMs.
			 */
#if PG18_LT
			cur_ec->ec_members = lappend(cur_ec->ec_members, em);
			cur_ec->ec_relids = bms_add_members(cur_ec->ec_relids, info->compressed_rel->relids);
#else
			ts_add_child_eq_member(root, cur_ec, em, info->compressed_rel->relid);
#endif

			segmentby_ems = lappend(segmentby_ems, em);
			found = true;
		}
	}
	if (found)
	{
		/*
		 * Cache the matching EquivalenceClass and EquivalenceMember for
		 * segmentby column for future use, if we want to build a path that
		 * sorts on it. Sorting is defined by PathKeys, which refer to
		 * EquivalenceClasses, so it's a convenient form.
		 */
		compressed_fdw_private->compressed_ec_em_pairs =
			lappend(compressed_fdw_private->compressed_ec_em_pairs,
					list_make2(cur_ec, segmentby_ems));
	}
	return found;
}

static void
compressed_rel_setup_equivalence_classes(PlannerInfo *root, CompressionInfo *info)
{
	EMCreationContext context = {
		.uncompressed_relid = info->ht_rte->relid,
		.compressed_relid = info->compressed_rte->relid,

		.uncompressed_relid_idx = info->ht_rel->relid,
		.compressed_relid_idx = info->compressed_rel->relid,
		.settings = info->settings,
	};

	Assert(info->chunk_rte->relid != info->compressed_rel->relid);
	Assert(info->chunk_rel->relid != info->compressed_rel->relid);
	/* based on add_child_rel_equivalences */
	int i = -1;
	Assert(root->ec_merging_done);
	/* use chunk rel's eclass_indexes to avoid traversing all
	 * the root's eq_classes
	 */
	while ((i = bms_next_member(info->chunk_rel->eclass_indexes, i)) >= 0)
	{
		EquivalenceClass *cur_ec = (EquivalenceClass *) list_nth(root->eq_classes, i);
		/*
		 * If this EC contains a volatile expression, then generating child
		 * EMs would be downright dangerous, so skip it.  We rely on a
		 * volatile EC having only one EM.
		 */
		if (cur_ec->ec_has_volatile)
		{
			continue;
		}

		/* if the compressed rel is already part of this EC,
		 * we don't need to re-add it
		 */
		if (bms_overlap(cur_ec->ec_relids, info->compressed_rel->relids))
		{
			continue;
		}

		bool em_added = add_segmentby_to_equivalence_class(root, cur_ec, info, &context);
		/* Record this EC index for the compressed rel */
		if (em_added)
		{
			info->compressed_rel->eclass_indexes =
				bms_add_member(info->compressed_rel->eclass_indexes, i);
		}
	}
	info->compressed_rel->has_eclass_joins = info->chunk_rel->has_eclass_joins;
}

/*
 * create RangeTblEntry and RelOptInfo for the compressed chunk
 * and add it to PlannerInfo
 */
static void
columnar_scan_add_plannerinfo(PlannerInfo *root, CompressionInfo *info, const Chunk *chunk,
							  RelOptInfo *chunk_rel, bool needs_orderby_metadata)
{
	Index compressed_index = root->simple_rel_array_size;

	/*
	 * Add the compressed chunk to the baserel cache. Note that it belongs to
	 * a different hypertable, the internal compression table.
	 *
	 * Ensure we do not grab a slice lock because that will assign a transaction ID that could
	 * unnecessarily block other operations.
	 */
	LockRelationOid(info->settings->fd.compress_relid, AccessShareLock);

	expand_planner_arrays(root, 1);
	info->compressed_rte = columnar_scan_make_rte(info->settings->fd.compress_relid,
												  info->chunk_rte->rellockmode,
												  root->parse);

	/* mark RTE to skip ts_classify_relation */
	ts_rte_mark_compressed_relation(info->compressed_rte);
	root->simple_rte_array[compressed_index] = info->compressed_rte;

	root->parse->rtable = lappend(root->parse->rtable, info->compressed_rte);

	root->simple_rel_array[compressed_index] = NULL;

	RelOptInfo *compressed_rel = build_simple_rel(root, compressed_index, NULL);

	/*
	 * When initially creating the RTE we add a RTEPerminfo entry for the
	 * RTE but that is only to make build_simple_rel happy.
	 * Asserts in the permission check code will fail with an RTEPerminfo
	 * with no permissions to check so we remove it again here as we don't
	 * want permission checks on the compressed chunks when querying
	 * hypertables with compressed data.
	 */
	root->parse->rteperminfos = list_delete_last(root->parse->rteperminfos);
	info->compressed_rte->perminfoindex = 0;

	/* github issue :1558
	 * set up top_parent_relids for this rel as the same as the
	 * original hypertable, otherwise eq classes are not computed correctly
	 * in generate_join_implied_equalities (called by
	 * get_baserel_parampathinfo <- create_index_paths)
	 */
	Assert(info->single_chunk || chunk_rel->top_parent_relids != NULL);
	compressed_rel->top_parent_relids = bms_copy(chunk_rel->top_parent_relids);
	compressed_rel->lateral_relids = bms_copy(chunk_rel->lateral_relids);

	root->simple_rel_array[compressed_index] = compressed_rel;
	info->compressed_rel = compressed_rel;

	Relation r = table_open(info->compressed_rte->relid, AccessShareLock);

	for (int i = 0; i < r->rd_att->natts; i++)
	{
		Form_pg_attribute attr = TupleDescAttr(r->rd_att, i);

		if (attr->attisdropped || attr->atttypid != info->compresseddata_oid)
		{
			continue;
		}

		info->compressed_attnos_in_compressed_chunk =
			bms_add_member(info->compressed_attnos_in_compressed_chunk, attr->attnum);
	}
	table_close(r, NoLock);

	compressed_rel_setup_reltarget(compressed_rel,
								   info,
								   needs_orderby_metadata,
								   metadata_only_query_supported(root));
	compressed_rel_setup_equivalence_classes(root, info);
	/* translate chunk_rel->joininfo for compressed_rel */
	compressed_rel_setup_joininfo(compressed_rel, info);

	compressed_rel->consider_parallel = chunk_rel->consider_parallel;
	compressed_rel->consider_startup = chunk_rel->consider_startup;

	/*
	 * Force parallel plan creation, see compute_parallel_worker().
	 * This is not compatible with ts_classify_relation(), but on the other hand
	 * the compressed chunk rel shouldn't exist anywhere outside of the
	 * decompression planning, it is removed at the end.
	 *
	 * This is not needed for direct select from a single chunk, in which case
	 * the chunk reloptkind will be RELOPT_BASEREL
	 */
	if (chunk_rel->reloptkind == RELOPT_OTHER_MEMBER_REL)
	{
		compressed_rel->reloptkind = RELOPT_OTHER_MEMBER_REL;

		/*
		 * We have to minimally initialize the append relation info for the
		 * compressed chunks, so that the generate_implied_equalities() works.
		 * Only the parent hypertable relindex is needed.
		 */
		root->append_rel_array[compressed_rel->relid] = makeNode(AppendRelInfo);
		root->append_rel_array[compressed_rel->relid]->parent_relid = info->ht_rel->relid;
	}
}

static ColumnarScanPath *
columnar_scan_path_create(PlannerInfo *root, const CompressionInfo *compression_info,
						  Path *compressed_path, bool all_quals_pushed_down)
{
	ColumnarScanPath *path;

	path = (ColumnarScanPath *) newNode(sizeof(ColumnarScanPath), T_CustomPath);

	path->info = compression_info;

	path->custom_path.path.pathtype = T_CustomScan;
	path->custom_path.path.parent = compression_info->chunk_rel;
	path->custom_path.path.pathtarget = compression_info->chunk_rel->reltarget;

	if (compressed_path->param_info != NULL)
	{
		/*
		 * Note that we have to separately generate the parameterized path info
		 * for decompressed chunk path. The compressed parameterized path only
		 * checks the clauses on segmentby columns, not on the compressed
		 * columns.
		 */
		path->custom_path.path.param_info =
			get_baserel_parampathinfo(root,
									  compression_info->chunk_rel,
									  compressed_path->param_info->ppi_req_outer);
		Assert(path->custom_path.path.param_info != NULL);
	}
	else
	{
		path->custom_path.path.param_info = NULL;
	}

	/*
	 * Setting this flags means that Postgres can change the result targetlist
	 * after the plan creation. This node can cope with this because it performs
	 * the usual Postgres projection to produce the result tuple from the scan
	 * tuple. The decompression-specific code works before that, and produces
	 * the scan tuple based on the compressed tuple. The scan tuple descriptor
	 * is based either on custom_scan_tlist or scanrelid, and the decompression
	 * map is based on the compressed tuple, so they are not dependent on the
	 * result targetlist, and we can allow it to be changed later. This allows
	 * us to avoid a separate Result node, for a small performance saving.
	 */
	path->custom_path.flags = CUSTOMPATH_SUPPORT_PROJECTION;

	path->custom_path.methods = &columnar_scan_path_methods;
	path->batch_sorted_merge = false;
	path->enable_bulk_decompression =
		ts_guc_enable_optimizations && ts_guc_enable_bulk_decompression;

	/*
	 * ColumnarScan doesn't manage any parallelism itself.
	 */
	path->custom_path.path.parallel_aware = false;

	/*
	 * It can be applied per parallel worker, if its underlying scan is parallel.
	 */
	path->custom_path.path.parallel_safe = compressed_path->parallel_safe;
	path->custom_path.path.parallel_workers = compressed_path->parallel_workers;

	path->custom_path.custom_paths = list_make1(compressed_path);
	path->reverse = false;
	path->chunk_status = compression_info->chunk_status;
	path->all_quals_pushed_down = all_quals_pushed_down;
	path->required_compressed_pathkeys = NIL;
	path->required_pathkey_ems = NIL;
	path->metadata_only = false;
	path->metadata_chunk_attnos = NIL;
	path->metadata_compressed_attnos = NIL;
	cost_columnar_scan(compression_info, path, compressed_path);

	return path;
}

/*
 * relation_byte_size, copied from costsize.c, PG 17.
 *	  Estimate the storage space in bytes for a given number of tuples
 *	  of a given width (size in bytes).
 */
static double
ts_relation_byte_size(double tuples, int width)
{
	return tuples * (MAXALIGN(width) + MAXALIGN(SizeofHeapTupleHeader));
}

/*
 * page_size, copied from costsize.c, PG 17.
 *	  Returns an estimate of the number of pages covered by a given
 *	  number of tuples of a given width (size in bytes).
 */
static double
ts_page_size(double tuples, int width)
{
	return ceil(ts_relation_byte_size(tuples, width) / BLCKSZ);
}

/* NOTE: this needs to be called strictly after all restrictinfos have been added
 *       to the compressed rel
 */

static void
create_compressed_scan_paths(PlannerInfo *root, RelOptInfo *compressed_rel,
							 const CompressionInfo *compression_info, const SortInfo *sort_info)
{
	Path *compressed_path;
	Relids required_outer = compressed_rel->lateral_relids;

	/* Must have same lateral relids as the chunk hypertable */
	Assert(bms_equal(required_outer, compression_info->chunk_rel->lateral_relids));

	/* clamp total_table_pages to 10 pages since this is the
	 * minimum estimate for number of pages.
	 * Add the value to any existing estimates
	 */
	root->total_table_pages += Max(compressed_rel->pages, 10);

	/* create non parallel scan path */
	compressed_path = create_seqscan_path(root, compressed_rel, required_outer, 0);
	add_path(compressed_rel, compressed_path);

	/*
	 * Create parallel seq scan path.
	 * We marked the compressed rel as RELOPT_OTHER_MEMBER_REL when creating it,
	 * so we should get a nonzero number of parallel workers even for small
	 * tables, so that they don't prevent parallelism in the entire append plan.
	 * See compute_parallel_workers(). This also applies to the creation of
	 * index paths below.
	 *
	 * Parameterized rels that depend on an outer rel are not allowed to form partial
	 * sequential scan paths
	 */
	if (compressed_rel->consider_parallel && required_outer == NULL)
	{
		const double effective_pages = ts_page_size(compression_info->chunk_rel->tuples,
													compression_info->chunk_rel->reltarget->width);
		int parallel_workers = compute_parallel_worker(compressed_rel,
													   effective_pages,
													   -1,
													   max_parallel_workers_per_gather);

		if (parallel_workers > 0)
		{
			add_partial_path(compressed_rel,
							 create_seqscan_path(root, compressed_rel, NULL, parallel_workers));
		}
	}

	/* We can use sorted input before decompression in both cases */
	if (sort_info->use_compressed_sort || sort_info->use_batch_sorted_merge)
	{
		/*
		 * If we can push down sort below decompression we temporarily switch
		 * out root->query_pathkeys to allow matching to pathkeys produces by
		 * decompression
		 */
		List *orig_query_pathkeys = root->query_pathkeys;
		List *orig_sort_pathkeys = root->sort_pathkeys;
		List *orig_window_pathkeys = root->window_pathkeys;
		List *orig_eq_classes = root->eq_classes;
		Bitmapset *orig_eclass_indexes = compression_info->compressed_rel->eclass_indexes;
		root->query_pathkeys = sort_info->required_compressed_pathkeys;
		root->sort_pathkeys = sort_info->required_compressed_pathkeys;
		root->window_pathkeys = sort_info->required_compressed_pathkeys;

		/* We can optimize iterating over EquivalenceClasses by reducing them to
		 * the subset which are from the compressed chunk. This only works if we don't
		 * have joins based on equivalence classes involved since those
		 * use eclass_indexes which is not valid with this optimization.
		 *
		 * Clauseless joins work fine since they don't rely on eclass_indexes.
		 */
		if (!compression_info->chunk_rel->has_eclass_joins)
		{
			int i = -1;
			List *required_eq_classes = NIL;
			while ((i = bms_next_member(compression_info->compressed_rel->eclass_indexes, i)) >= 0)
			{
				EquivalenceClass *cur_ec = (EquivalenceClass *) list_nth(root->eq_classes, i);
				required_eq_classes = lappend(required_eq_classes, cur_ec);
			}
			root->eq_classes = required_eq_classes;
			compression_info->compressed_rel->eclass_indexes = NULL;
		}

		check_index_predicates(root, compressed_rel);
		create_index_paths(root, compressed_rel);
		root->query_pathkeys = orig_query_pathkeys;
		root->sort_pathkeys = orig_sort_pathkeys;
		root->window_pathkeys = orig_window_pathkeys;
		root->eq_classes = orig_eq_classes;
		compression_info->compressed_rel->eclass_indexes = orig_eclass_indexes;
	}
	else
	{
		check_index_predicates(root, compressed_rel);
		create_index_paths(root, compressed_rel);
	}
}

/*
 * create RangeTblEntry for compressed chunk
 */
static RangeTblEntry *
columnar_scan_make_rte(Oid compressed_relid, LOCKMODE lockmode, Query *parse)
{
	RangeTblEntry *rte = makeNode(RangeTblEntry);
	Relation r = table_open(compressed_relid, lockmode);
	int varattno;

	rte->rtekind = RTE_RELATION;
	rte->relid = compressed_relid;
	rte->relkind = r->rd_rel->relkind;
	rte->rellockmode = lockmode;
	rte->eref = makeAlias(RelationGetRelationName(r), NULL);

	/*
	 * inlined from buildRelationAliases()
	 * alias handling has been stripped because we won't
	 * need alias handling at this level
	 */
	for (varattno = 0; varattno < r->rd_att->natts; varattno++)
	{
		Form_pg_attribute attr = TupleDescAttr(r->rd_att, varattno);
		/* Always insert an empty string for a dropped column */
		const char *attrname = attr->attisdropped ? "" : NameStr(attr->attname);
		rte->eref->colnames = lappend(rte->eref->colnames, makeString(pstrdup(attrname)));
	}

	/*
	 * Drop the rel refcount, but keep the access lock till end of transaction
	 * so that the table can't be deleted or have its schema modified
	 * underneath us.
	 */
	table_close(r, NoLock);

	/*
	 * Set flags and access permissions.
	 *
	 * The initial default on access checks is always check-for-READ-access,
	 * which is the right thing for all except target tables.
	 */
	rte->lateral = false;
	rte->inh = false;
	rte->inFromCl = false;

	/* Add empty perminfo for the new RTE to make build_simple_rel happy. */
	addRTEPermissionInfo(&parse->rteperminfos, rte);

	return rte;
}

/*
 * Find segmentby columns that are equated to a constant by a toplevel
 * baserestrictinfo.
 *
 * This will detect Var = Const and Var = Param and set the corresponding bit
 * in CompressionInfo->chunk_const_segmentby.
 */
static Bitmapset *
find_const_segmentby(RelOptInfo *chunk_rel, const CompressionInfo *info)
{
	Bitmapset *segmentby_columns = NULL;

	if (chunk_rel->baserestrictinfo != NIL)
	{
		ListCell *lc_ri;
		foreach (lc_ri, chunk_rel->baserestrictinfo)
		{
			RestrictInfo *ri = lfirst(lc_ri);

			if (IsA(ri->clause, OpExpr) && list_length(castNode(OpExpr, ri->clause)->args) == 2)
			{
				OpExpr *op = castNode(OpExpr, ri->clause);
				Node *lnode, *rnode;
				Var *var;
				Expr *other;
				Node *other_stripped;

				if (op->opretset)
				{
					continue;
				}

				lnode = ts_strip_relabel_types(linitial(op->args));
				rnode = ts_strip_relabel_types(lsecond(op->args));

				Assert(lnode && rnode);
				if (IsA(lnode, Var))
				{
					var = castNode(Var, lnode);
					other = lsecond(op->args);
					other_stripped = rnode;
				}
				else if (IsA(rnode, Var))
				{
					var = castNode(Var, rnode);
					other = linitial(op->args);
					other_stripped = lnode;
				}
				else
				{
					continue;
				}

				if ((Index) var->varno != chunk_rel->relid || var->varattno <= 0)
				{
					continue;
				}

				/* The operator was resolved for the relabeled expression, so keep the
				 * unstripped node for the type lookups below. */
				if (IsA(other_stripped, Const) || IsA(other_stripped, Param))
				{
					TypeCacheEntry *tce = lookup_type_cache(var->vartype, TYPECACHE_EQ_OPR);

					if (op->opno != tce->eq_opr)
					{
						/* Issue #9066: check if our OpExpr is still an equality (Var = Const)
						 * for Var and Const of different types
						 */
#if PG18_GE
						List *opinfos = get_op_index_interpretation(op->opno);
#else
						List *opinfos = get_op_btree_interpretation(op->opno);
#endif
						ListCell *lc;
						bool equality = false;
						foreach (lc, opinfos)
						{
#if PG18_GE
							OpIndexInterpretation *opinfo = (OpIndexInterpretation *) lfirst(lc);
							if (opinfo->cmptype == COMPARE_EQ)
#else
							OpBtreeInterpretation *opinfo = (OpBtreeInterpretation *) lfirst(lc);
							if (opinfo->strategy == BTEqualStrategyNumber)
#endif
							{
								Oid mixed_type_eqop = get_opfamily_member(opinfo->opfamily_id,
																		  var->vartype,
																		  exprType((Node *) other),
																		  BTEqualStrategyNumber);
								if (op->opno == mixed_type_eqop)
								{
									equality = true;
									break;
								}
							}
						}
						if (!equality)
						{
							continue;
						}
					}

					if (bms_is_member(var->varattno, info->chunk_segmentby_attnos))
					{
						segmentby_columns = bms_add_member(segmentby_columns, var->varattno);
					}
				}
			}
		}
	}

	return segmentby_columns;
}

static bool
is_var_notnull(const CompressionInfo *compression_info, Var *var)
{
	bool notnull = false;
	/* Is it declared NOT NULL? */
#if PG17_LT
	notnull = ts_get_attnotnull(compression_info->chunk_rte->relid, var->varattno);
#else
	/* Since PG18 "notnullattnums" contain only NOT NULL columns with validated NOT NULL constraints
	 */
	notnull = bms_is_member(var->varattno, compression_info->chunk_rel->notnullattnums);
#endif

	if (notnull)
	{
		return true;
	}

	/* even if this column is nullable it may participate in strict predicates which will exclude
	 * NULL values */
	RelOptInfo *chunk_rel = compression_info->chunk_rel;
	ListCell *l;
	foreach (l, chunk_rel->baserestrictinfo)
	{
		RestrictInfo *ri = castNode(RestrictInfo, lfirst(l));
		Bitmapset *clause_attnos = NULL;
		pull_varattnos((Node *) ri->clause, chunk_rel->relid, &clause_attnos);
		if (bms_is_member(var->varattno - FirstLowInvalidHeapAttributeNumber, clause_attnos))
		{
			/* Is this column made non-nullable by the query predicates? */
			List *nonnullable_vars = find_nonnullable_vars((Node *) ri->clause);
			if (mbms_is_member(var->varno,
							   var->varattno - FirstLowInvalidHeapAttributeNumber,
							   nonnullable_vars))
			{
				return true;
			}
		}
	}
	return false;
}

static Var *
extract_valid_column_from_em(EquivalenceMember *em)
{
	Node *node = ts_strip_relabel_types((Node *) em->em_expr);
	if (node == NULL || !IsA(node, Var))
	{
		return NULL;
	}

	Var *var = castNode(Var, node);

	if (var->varattno <= 0)
	{
		return NULL;
	}
	return var;
}

/*
 * Returns whether the pathkeys starting at the given offset match the compression
 * orderby, and whether the order is reverse.
 */
static bool
match_pathkeys_to_compression_orderby(List *pathkeys, List *chunk_eclasses,
									  int starting_pathkey_offset,
									  const CompressionInfo *compression_info, SortInfo *sort_info,
									  bool for_batch_sorted_merge)
{
	if (!compression_info->settings->fd.orderby)
	{
		return false;
	}
	bool out_reverse = false;

	int pathkey_idx = starting_pathkey_offset;
	PathKey *pk;
	List *ems;

	ListCell *lc;
	int orderby_index;
	int orderby_pk_index = 0;

	/* Try to match each orderby column to a current pathkey equivalence class member */
	ArrayIterator it = array_create_iterator(compression_info->settings->fd.orderby, 0, NULL);
	Datum datum;
	bool isnull;
	while (array_iterate(it, &datum, &isnull))
	{
		Ensure(!isnull, "array element was NULL");
		char *column_name = TextDatumGetCString(datum);

		/* advance to the next pathkey if it's there */
		if (pathkey_idx >= list_length(pathkeys))
		{
			break;
		}
		pk = list_nth_node(PathKey, pathkeys, pathkey_idx);
		ems = list_nth(chunk_eclasses, pathkey_idx);

		AttrNumber orderby_attnum = get_attnum(compression_info->chunk_rte->relid, column_name);
		orderby_index = ts_array_position(compression_info->settings->fd.orderby, column_name);

		Var *var;
		bool matched = false;
		foreach (lc, ems)
		{
			EquivalenceMember *em = castNode(EquivalenceMember, lfirst(lc));
			var = extract_valid_column_from_em(em);
			if (!var)
			{
				continue;
			}
			/* Pathkey collation different from underlying column collation may lead to different
			 * sort order */
			if (var->varcollid != pk->pk_eclass->ec_collation)
			{
				continue;
			}

			if (orderby_attnum != var->varattno)
			{
				continue;
			}

			/* Rows inside a batch keep the order they were compressed in, which is
			 * the one of the default btree opclass of the column type. A pathkey
			 * asking for another operator family is not satisfied by that order, a
			 * RelabelType keeps the value but int4 and oid compare differently.
			 */
			if (pk->pk_opfamily !=
				lookup_type_cache(var->vartype, TYPECACHE_BTREE_OPFAMILY)->btree_opf)
			{
				continue;
			}

			/* Matched orderby expression with a pathkey but it's not a Var: cannot do batch sorted
			 * merge */
			if (!IsA(em->em_expr, Var) && for_batch_sorted_merge)
			{
				return false;
			}

			/* Matched orderby column with a pathkey */
			sort_info->required_pathkey_ems =
				lappend(sort_info->required_pathkey_ems, list_make1(em));
			orderby_pk_index++;
			pathkey_idx++;
			matched = true;
			break;
		}

		if (!matched)
		{
			return false;
		}

		/* Special handling for Batch Sorted Merge with minmax-only index */
		if (for_batch_sorted_merge &&
			orderby_sparse_kind(compression_info->settings, orderby_index) !=
				ORDERBY_SPARSE_FIRSTLAST)
		{
			/* Bail out on Batch Sorted Merge if orderby column is nullable
			 * and does not have firstlast index
			 */
			if (!is_var_notnull(compression_info, var))
			{
				return false;
			}

			/* Bail out on Batch Sorted Merge with multiple order by keys
			 * if non-leading keys don't use firstlast index.
			 * Batches can be sorted incorrectly on multikey minmax index,
			 * for example
			 * [(1, 20) .. (1, 30), (2,0)...(2,30)] with min(1),(0)
			 * will be sorted before  [(1,1) ..  (1,19)] with min(1),(1)
			 * but it should be sorted after as (1,20) > (1,1): correct with firstlast index.
			 */
			if (orderby_pk_index > 1)
			{
				return false;
			}
		}

		bool orderby_desc =
			ts_array_get_element_bool(compression_info->settings->fd.orderby_desc, orderby_index);
		bool orderby_nullsfirst =
			ts_array_get_element_bool(compression_info->settings->fd.orderby_nullsfirst,
									  orderby_index);

		/*
		 * In PG18+: pk_cmptype is either COMPARE_LT (for ASC) or COMPARE_GT (for DESC)
		 * For previous PG versions we have compatibility macros to make these new names available.
		 */
		bool this_pathkey_reverse = false;

		if (pk->pk_cmptype == COMPARE_LT)
		{
			if (!orderby_desc && orderby_nullsfirst == pk->pk_nulls_first)
			{
				this_pathkey_reverse = false;
			}
			else if (orderby_desc && orderby_nullsfirst != pk->pk_nulls_first)
			{
				this_pathkey_reverse = true;
			}
			else
			{
				return false;
			}
		}
		else if (pk->pk_cmptype == COMPARE_GT)
		{
			if (orderby_desc && orderby_nullsfirst == pk->pk_nulls_first)
			{
				this_pathkey_reverse = false;
			}
			else if (!orderby_desc && orderby_nullsfirst != pk->pk_nulls_first)
			{
				this_pathkey_reverse = true;
			}
			else
			{
				return false;
			}
		}

		/*
		 * first pathkey match determines if this is forward or backward scan
		 * any further pathkey items need to have same direction
		 */
		if (orderby_pk_index == 1)
		{
			out_reverse = this_pathkey_reverse;
		}
		else if (this_pathkey_reverse != out_reverse)
		{
			return false;
		}
	}
	/* have unmatched pathkeys */
	if (pathkey_idx < list_length(pathkeys))
	{
		return false;
	}
	sort_info->reverse = out_reverse;
	return true;
}

/*
 * Check if we can push down the sort below the ColumnarScan node and fill
 * SortInfo accordingly
 *
 * The following conditions need to be true for pushdown:
 *  - all segmentby columns need to be prefix of pathkeys or have equality constraint
 *  - the rest of pathkeys needs to match compress_orderby
 *
 * If query pathkeys is shorter than segmentby + compress_orderby pushdown can still be done
 */
static SortInfo
build_sortinfo(PlannerInfo *root, const Chunk *chunk, RelOptInfo *chunk_rel,
			   const CompressionInfo *compression_info, List *pathkeys)
{
	Var *var;
	char *column_name;
	ListCell *lc;
	SortInfo sort_info = { 0 };

	if (pathkeys == NIL)
	{
		return sort_info;
	}

	/*
	 * With optimizations disabled we do not push sort below the ColumnarScan
	 * nor enable batch sorted merge.
	 */
	if (!ts_guc_enable_optimizations)
	{
		return sort_info;
	}

	/*
	 * Translate the pathkeys to chunk expressions, creating a List of them
	 * parallel to the pathkeys list, with NULL entries if we didn't find a
	 * match.
	 */
	List *chunk_eclasses = NIL;
	foreach (lc, pathkeys)
	{
		PathKey *pk = lfirst(lc);
		EquivalenceClass *ec = pk->pk_eclass;
		List *ems = NULL;
		if (!ec->ec_has_volatile)
		{
			ems = ts_find_ems_for_rel(pk->pk_eclass, compression_info->chunk_rel);

			/*
			 * We can't sort the ColumnarScan on a set-returning function. It is
			 * expanded by a ProjectSet node above the scan, so treat it as no
			 * match and let the sort happen there. The leading sort keys
			 * collected before it are still usable to sort the ColumnarScan.
			 */
			if (ems && expression_returns_set(
						   (Node *) castNode(EquivalenceMember, linitial(ems))->em_expr))
			{
				ems = NULL;
			}
		}
		chunk_eclasses = lappend(chunk_eclasses, ems);
	}
	Assert(list_length(chunk_eclasses) == list_length(pathkeys));

	/* Find the pathkeys we can use for explicitly sorting after decompression. */
	List *sort_pathkey_exprs = NIL;
	List *sort_pathkeys = NIL;
	for (int i = 0; i < list_length(chunk_eclasses); i++)
	{
		PathKey *pk = list_nth_node(PathKey, pathkeys, i);
		List *chunk_ems = (List *) list_nth(chunk_eclasses, i);
		if (chunk_ems == NULL)
		{
			break;
		}

		sort_pathkeys = lappend(sort_pathkeys, pk);
		/* Use the first equivalence member expression for cost estimate */
		sort_pathkey_exprs =
			lappend(sort_pathkey_exprs, castNode(EquivalenceMember, linitial(chunk_ems))->em_expr);
	}

	if (sort_pathkeys == NIL)
	{
		return sort_info;
	}

	sort_info.decompressed_sort_pathkeys = sort_pathkeys;
	cost_qual_eval(&sort_info.decompressed_sort_pathkeys_cost, sort_pathkey_exprs, root);

	/*
	 * Next, check if we can push the sort down to the compressed part.
	 *
	 * Batch sorted merge optimization is enabled for unordered chunks
	 * because we do merge the batches at execution time which
	 * only relies that the batches themselves are sorted which is
	 * always the case.
	 */

	bool forbid_batch_sorted_merge = false;

	/* all segmentby columns need to be prefix of pathkeys */
	int i = 0;
	if (compression_info->num_segmentby_columns > 0)
	{
		/*
		 * initialize segmentby with equality constraints from baserestrictinfo because
		 * those columns dont need to be prefix of pathkeys
		 */
		sort_info.segmentby_pathkey_columns = bms_copy(compression_info->chunk_const_segmentby);

		/*
		 * loop over pathkeys until we find one that is not a segmentby column
		 * we keep looping even if we found all segmentby columns in case a
		 * columns appears both in baserestrictinfo and in ORDER BY clause
		 */
		for (i = 0; i < list_length(pathkeys); i++)
		{
			Assert(bms_num_members(sort_info.segmentby_pathkey_columns) <=
				   compression_info->num_segmentby_columns);

			List *ems = list_nth(chunk_eclasses, i);
			PathKey *pk = list_nth(pathkeys, i);

			bool found = false;
			List *required_segmentby_ems = NIL;
			foreach (lc, ems)
			{
				EquivalenceMember *em = castNode(EquivalenceMember, lfirst(lc));
				var = extract_valid_column_from_em(em);
				if (!var)
				{
					continue;
				}

				column_name = get_attname(compression_info->chunk_rte->relid, var->varattno, false);
				if (!ts_array_is_member(compression_info->settings->fd.segmentby, column_name))
				{
					continue;
				}

				/* Currently batch sorted merge heap can only deal with Var sort keys (no relabel
				 * etc.), bail out on batch sorted merge if any sort keys are not Vars */
				if (!IsA(em->em_expr, Var))
				{
					forbid_batch_sorted_merge = true;
				}
				/* Record segmentby columns and EMs which appear in equivalence classes of pathkeys
				 */
				sort_info.segmentby_pathkey_columns =
					bms_add_member(sort_info.segmentby_pathkey_columns, var->varattno);
				/* We don't care about order of segmentby columns therefore we'll keep all segmentby
				 * possibilities */
				required_segmentby_ems = lappend(required_segmentby_ems, em);
				found = true;
			}
			if (!found)
			{
				break;
			}
			/* This is a pathkey on a segmentby column, record it */
			sort_info.required_compressed_pathkeys =
				lappend(sort_info.required_compressed_pathkeys, pk);
			/* Record pathkey equivalence class members which are segmentby columns */
			Assert(required_segmentby_ems);
			sort_info.required_pathkey_ems =
				lappend(sort_info.required_pathkey_ems, required_segmentby_ems);
		}

		/*
		 * Pathkeys satisfied by sorting the compressed data on segmentby columns.
		 * Can use compressed sort on segmentby cols for unordered chunks as well.
		 */
		if (i == list_length(pathkeys))
		{
			sort_info.use_compressed_sort = true;
			return sort_info;
		}

		/*
		 * If pathkeys still has items, but we didn't find all segmentby columns,
		 * we cannot satisfy these pathkeys by sorting the compressed chunk table.
		 */
		if (bms_num_members(sort_info.segmentby_pathkey_columns) !=
			compression_info->num_segmentby_columns)
		{
			/*
			 * If we didn't have all segmentby columns in pathkeys, try batch sorted merge
			 * instead.
			 */
			if (!forbid_batch_sorted_merge)
			{
				sort_info.use_batch_sorted_merge =
					match_pathkeys_to_compression_orderby(pathkeys,
														  chunk_eclasses,
														  /* starting_pathkey_offset = */ i,
														  compression_info,
														  &sort_info,
														  /* for_batch_sorted_merge = */ true);
			}
			return sort_info;
		}
	}

	/* We are here when either compression doesn't have segmentby
	 * or pathkeys prefix matches all segmentby columns but there are more pathkeys to match, for
	 * example: (order by segcol1, segcol2, obycol1, obycol2) for
	 * (compress.segmentby='segcol1,segcol2').
	 */

	/*
	 * Cannot push down sort on non-segmentby columns
	 * if the chunk has batches overlapping on orderby columns
	 */
	if (ts_chunk_is_unordered(chunk))
	{
		/*
		 * try batch sorted merge instead.
		 */
		sort_info.use_batch_sorted_merge =
			match_pathkeys_to_compression_orderby(pathkeys,
												  chunk_eclasses,
												  /* starting_pathkey_offset = */ i,
												  compression_info,
												  &sort_info,
												  /* for_batch_sorted_merge = */ true);
		return sort_info;
	}

	/*
	 * Pathkeys includes columns past segmentby columns, so we need the orderby
	 * in the targetlist for ordering.
	 */
	sort_info.needs_orderby_metadata = true;

	/*
	 * loop over the rest of pathkeys
	 * this needs to exactly match the configured compress_orderby
	 */
	sort_info.use_compressed_sort =
		match_pathkeys_to_compression_orderby(pathkeys,
											  chunk_eclasses,
											  i,
											  compression_info,
											  &sort_info,
											  /* for_batch_sorted_merge = */ false);

	return sort_info;
}

/* Check if the provided path is a ColumnarScanPath */
bool
ts_is_columnar_scan_path(Path *path)
{
	return IsA(path, CustomPath) &&
		   castNode(CustomPath, path)->methods == &columnar_scan_path_methods;
}
