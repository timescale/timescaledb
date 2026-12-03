/*
 * This file and its contents are licensed under the Apache License 2.0.
 * Please see the included NOTICE for copyright information and
 * LICENSE-APACHE for a copy of the license.
 */
#include <postgres.h>

#include <catalog/pg_inherits.h>
#include <optimizer/optimizer.h>
#include <parser/parse_coerce.h>
#include <parser/parsetree.h>
#include <tcop/tcopprot.h>
#include <utils/array.h>
#include <utils/builtins.h>
#include <utils/lsyscache.h>
#include <utils/typcache.h>

#include "hypertable_restrict_info.h"

#include "chunk.h"
#include "chunk_scan.h"
#include "dimension.h"
#include "dimension_slice.h"
#include "dimension_vector.h"
#include "expression_utils.h"
#include "guc.h"
#include "hypercube.h"
#include "partitioning.h"
#include "scan_iterator.h"
#include "ts_catalog/chunk_column_stats.h"
#include "utils.h"

/*
 * The values are kept in a Datum array rather than a List of pointers,
 * because a Datum can be wider than a pointer on 32-bit platforms.
 */
typedef struct DimensionValues
{
	Datum *values;
	int num_values;
	bool use_or; /* ORed or ANDed values */
	Oid type;	 /* Oid type for values */
} DimensionValues;

static DimensionValues *dimension_values_create(Datum *values, int num_values, Oid type,
												bool use_or);

/* Collect the non-null elements of an array. */
static Datum *
array_get_nonnull_values(Datum array, int *num_values)
{
	ArrayType *arr = DatumGetArrayTypeP(array);
	int nitems = ArrayGetNItems(ARR_NDIM(arr), ARR_DIMS(arr));
	Datum *values = palloc(sizeof(Datum) * Max(nitems, 1));
	ArrayIterator iterator = array_create_iterator(arr, 0, NULL);
	Datum elem;
	bool isnull;
	int n = 0;

	while (array_iterate(iterator, &elem, &isnull))
	{
		if (!isnull)
		{
			values[n++] = elem;
		}
	}
	array_free_iterator(iterator);

	*num_values = n;
	return values;
}

static DimensionRestrictInfoOpen *
dimension_restrict_info_open_create(const Dimension *d)
{
	DimensionRestrictInfoOpen *new = palloc(sizeof(DimensionRestrictInfoOpen));

	new->base.dimension = d;
	new->lower_strategy = InvalidStrategy;
	new->upper_strategy = InvalidStrategy;
	return new;
}

static DimensionRestrictInfoClosed *
dimension_restrict_info_closed_create(const Dimension *d)
{
	DimensionRestrictInfoClosed *new = palloc(sizeof(DimensionRestrictInfoClosed));

	new->partitions = NIL;
	new->base.dimension = d;
	new->strategy = InvalidStrategy;
	return new;
}

static DimensionRestrictInfo *
dimension_restrict_info_create(const Dimension *d)
{
	switch (d->type)
	{
		case DIMENSION_TYPE_OPEN:
			return &dimension_restrict_info_open_create(d)->base;
		case DIMENSION_TYPE_CLOSED:
			return &dimension_restrict_info_closed_create(d)->base;
		default:
			elog(ERROR, "unknown dimension type");
			return NULL;
	}
}

/*
 * Given a column from a hypertable, create a DimensionRestrictInfo entry
 * representing it. This gets used by the usual hypertable restrict info
 * machinery to identify if the query clauses are using expressions involving
 * this column. Note that this column is NOT a partitioning column but we are
 * tracking ranges for this column in the _timescaledb_catalog.chunk_column_stats
 * catalog table.
 *
 * The idea is to do chunk exclusion when queries have WHERE clauses using this
 * column. The logic at the "Dimension" entry level are the same, so we reuse the
 * same representation to benefit from it.
 */
static DimensionRestrictInfo *
chunk_column_stats_restrict_info_create(const Hypertable *ht, const Form_chunk_column_stats d)
{
	/* create a dummy dimension structure for this range entry */
	Dimension *dim = ts_chunk_column_stats_fill_dummy_dimension(d, ht->main_table_relid);

	/* similar to open dimensions */
	return &dimension_restrict_info_open_create(dim)->base;
}

/*
 * Check if the restriction on this dimension is trivial, that is, the entire
 * range of the dimension matches.
 */
static bool
dimension_restrict_info_is_trivial(const DimensionRestrictInfo *dri)
{
	switch (dri->dimension->type)
	{
		case DIMENSION_TYPE_OPEN:
		case DIMENSION_TYPE_STATS:
		{
			DimensionRestrictInfoOpen *open = (DimensionRestrictInfoOpen *) dri;
			return open->lower_strategy == InvalidStrategy &&
				   open->upper_strategy == InvalidStrategy;
		}
		case DIMENSION_TYPE_CLOSED:
			return ((DimensionRestrictInfoClosed *) dri)->strategy == InvalidStrategy;
		default:
			Assert(false);
			return false;
	}
}

/*
 * Add restriction for open (time) dimension.
 * Values are expected to be int64 (already converted by caller).
 */
static bool
dimension_restrict_info_open_add(DimensionRestrictInfoOpen *dri, StrategyNumber strategy,
								 DimensionValues *dimvalues)
{
	bool restriction_added = false;

	/*
	 * For IN/ANY with multiple equality values on an open dimension,
	 * use the bounding range [min, max] as an over-approximation.
	 * This may include extra chunks, which PG constraint exclusion
	 * will prune later. Much better than returning all chunks.
	 */
	if (dimvalues->use_or && dimvalues->num_values > 1)
	{
		if (strategy != BTEqualStrategyNumber)
		{
			return false;
		}

		int64 min_val = PG_INT64_MAX;
		int64 max_val = PG_INT64_MIN;
		for (int i = 0; i < dimvalues->num_values; i++)
		{
			int64 value = DatumGetInt64(dimvalues->values[i]);
			if (value < min_val)
			{
				min_val = value;
			}
			if (value > max_val)
			{
				max_val = value;
			}
		}

		Datum range_value = Int64GetDatum(min_val);
		DimensionValues range_values = (DimensionValues){
			.values = &range_value, .num_values = 1, .use_or = false, .type = dimvalues->type
		};

		dimension_restrict_info_open_add(dri, BTGreaterEqualStrategyNumber, &range_values);

		range_value = Int64GetDatum(max_val);
		dimension_restrict_info_open_add(dri, BTLessEqualStrategyNumber, &range_values);

		/*
		 * This scalar array operation is not true everywhere inside the hypertable
		 * restrictions, since we've used an approximation.
		 */
		return false;
	}

	/*
	 * We can end up with zero values in cases like "time = any(array[])",
	 * Postgres doesn't optimize out the empty array. time = any(array[]) is a
	 * constant false, and "= all(array[])" is constant true. It's awkward to
	 * do anything smart for these clauses from this place, so don't add them to
	 * hypertable restriction info and let the standard Postgres machinery
	 * handle them.
	 */
	Assert(dimvalues->num_values <= 1 || !dimvalues->use_or);

	for (int i = 0; i < dimvalues->num_values; i++)
	{
		int64 value = DatumGetInt64(dimvalues->values[i]);

		switch (strategy)
		{
			case BTLessEqualStrategyNumber:
			case BTLessStrategyNumber:
				if (dri->upper_strategy == InvalidStrategy || value < dri->upper_bound)
				{
					dri->upper_strategy = strategy;
					dri->upper_bound = value;
					restriction_added = true;
				}
				break;
			case BTGreaterEqualStrategyNumber:
			case BTGreaterStrategyNumber:
				if (dri->lower_strategy == InvalidStrategy || value > dri->lower_bound)
				{
					dri->lower_strategy = strategy;
					dri->lower_bound = value;
					restriction_added = true;
				}
				break;
			case BTEqualStrategyNumber:
				/* Intersect with the existing bounds, never widen them */
				if (dri->lower_strategy == InvalidStrategy || value > dri->lower_bound)
				{
					dri->lower_strategy = BTGreaterEqualStrategyNumber;
					dri->lower_bound = value;
				}
				if (dri->upper_strategy == InvalidStrategy || value < dri->upper_bound)
				{
					dri->upper_strategy = BTLessEqualStrategyNumber;
					dri->upper_bound = value;
				}
				restriction_added = true;
				break;
			default:
				/* unsupported strategy */
				break;
		}
	}
	return restriction_added;
}

static List *
dimension_restrict_info_get_partitions(DimensionRestrictInfoClosed *dri, Oid collation,
									   DimensionValues *dimvalues)
{
	List *partitions = NIL;

	for (int i = 0; i < dimvalues->num_values; i++)
	{
		Datum value = ts_dimension_transform_value(dri->base.dimension,
												   collation,
												   dimvalues->values[i],
												   dimvalues->type,
												   NULL);

		partitions = list_append_unique_int(partitions, DatumGetInt32(value));
	}

	return partitions;
}

static bool
dimension_restrict_info_closed_add(DimensionRestrictInfoClosed *dri, StrategyNumber strategy,
								   Oid collation, DimensionValues *dimvalues)
{
	List *partitions;
	bool restriction_added = false;

	if (strategy != BTEqualStrategyNumber)
	{
		return false;
	}

	partitions = dimension_restrict_info_get_partitions(dri, collation, dimvalues);

	/* the intersection is empty when using ALL operator (ANDing values)  */
	if (list_length(partitions) > 1 && !dimvalues->use_or)
	{
		dri->strategy = strategy;
		dri->partitions = NIL;
		return true;
	}

	if (dri->strategy == InvalidStrategy)
	/* first time through */
	{
		dri->partitions = partitions;
		dri->strategy = strategy;
		restriction_added = true;
	}
	else
	{
		/* intersection with NULL is NULL */
		if (dri->partitions == NIL)
		{
			return true;
		}

		/*
		 * We are always ANDing the expressions thus intersection is used.
		 */
		dri->partitions = list_intersection_int(dri->partitions, partitions);

		/* no intersection is also a restriction  */
		restriction_added = true;
	}
	return restriction_added;
}

HypertableRestrictInfo *
ts_hypertable_restrict_info_create(Hypertable *ht)
{
	/* If chunk skipping is disabled, we have to empty range_space
	 * in case it was cached earlier.
	 */
	ChunkRangeSpace *range_space = ht->range_space;
	if (!ts_guc_enable_chunk_skipping)
	{
		range_space = NULL;
	}

	int num_dimensions =
		ht->space->num_dimensions + (range_space ? range_space->num_range_cols : 0);
	HypertableRestrictInfo *res = palloc0(sizeof(HypertableRestrictInfo) +
										  (sizeof(DimensionRestrictInfo *) * num_dimensions));
	int i;
	int range_index = 0;

	res->num_dimensions = num_dimensions;

	for (i = 0; i < ht->space->num_dimensions; i++)
	{
		DimensionRestrictInfo *dri = dimension_restrict_info_create(&ht->space->dimensions[i]);

		res->dimension_restriction[i] = dri;
		range_index++;
	}

	/*
	 * We convert the range_space entries into dummy "DimensionRestrictInfo" entries. This allows
	 * the hypertable restrict info machinery to consider these as well.
	 */
	for (i = 0; range_space != NULL && i < range_space->num_range_cols; i++)
	{
		DimensionRestrictInfo *dri =
			chunk_column_stats_restrict_info_create(ht, &ht->range_space->range_cols[i]);

		res->dimension_restriction[range_index++] = dri;
	}

	return res;
}

static DimensionRestrictInfo *
hypertable_restrict_info_get(HypertableRestrictInfo *hri, AttrNumber attno)
{
	int i;

	for (i = 0; i < hri->num_dimensions; i++)
	{
		if (hri->dimension_restriction[i]->dimension->column_attno == attno)
		{
			return hri->dimension_restriction[i];
		}
	}
	return NULL;
}

typedef DimensionValues *(*get_dimension_values)(Const *c, bool use_or);

/*
 * Returns true if the restriction was accepted exactly. That means it's true
 * everywhere inside the HRI bounds. This is not the case for the expressions
 * which we translate into HRI in an approximated way. For example, the scalar
 * array operations are translated to the enclosing range of the array elements,
 * and the scalar array expression itself can be false in some points in this
 * range.
 */
static bool
hypertable_restrict_info_add_expr(HypertableRestrictInfo *hri, PlannerInfo *root, Var *v,
								  Expr *expr, Oid op_oid, Oid inputcollid,
								  get_dimension_values func_get_dim_values, bool use_or)
{
	DimensionRestrictInfo *dri;
	Const *c;
	RangeTblEntry *rte;
	Oid columntype;
	TypeCacheEntry *tce;
	int strategy;
	Oid lefttype, righttype;
	DimensionValues *dimvalues;

	dri = hypertable_restrict_info_get(hri, v->varattno);
	/* the attribute is not a dimension */
	if (dri == NULL)
	{
		return false;
	}

	expr = (Expr *) eval_const_expressions(root, (Node *) expr);

	if (!IsA(expr, Const) || !OidIsValid(op_oid) || !op_strict(op_oid))
	{
		return false;
	}

	c = (Const *) expr;

	if (IS_CLOSED_DIMENSION(dri->dimension) &&
		!ts_partitioning_collation_matches(inputcollid, v->varcollid))
	{
		return false;
	}

	/* quick check for a NULL constant */
	if (c->constisnull)
	{
		return false;
	}

	rte = rt_fetch(v->varno, root->parse->rtable);

	columntype = get_atttype(rte->relid, dri->dimension->column_attno);
	tce = lookup_type_cache(columntype, TYPECACHE_BTREE_OPFAMILY);

	if (!op_in_opfamily(op_oid, tce->btree_opf))
	{
		return false;
	}

	get_op_opfamily_properties(op_oid, tce->btree_opf, false, &strategy, &lefttype, &righttype);

	/*
	 * For arrays (ScalarArrayOpExpr), we work with the element type.
	 * Non-constant arrays were already filtered out above by the IsA(expr, Const)
	 * check after eval_const_expressions.
	 */
	Oid consttype = c->consttype;
	Oid const_element_type = get_element_type(consttype);
	bool is_array = OidIsValid(const_element_type);
	if (is_array)
	{
		/* ALL over an array with NULL is never true, so NULLs cannot be skipped */
		if (!use_or && array_contains_nulls(DatumGetArrayTypeP(c->constvalue)))
		{
			return false;
		}
		consttype = const_element_type;
	}

	/*
	 * Coerce literal values to column type if needed. Coercion is required when
	 * types differ and we use a partitioning function. The partitioning functions
	 * always expect the column type. It is always used for closed dimensions
	 * (space partitioning), and can be set for open dimensions too.
	 *
	 * Open dimensions without custom partitioning function don't need coercion
	 * because the ts_time_value_to_internal_or_infinite() handles the cross-type
	 * comparisons (e.g., date vs timestamp) and integer types directly.
	 *
	 * In Postgres, the cross-type integer inequalities (e.g. int4 column <= int8
	 * literal) work without coercion using cross-type functions like int48le().
	 * However, our partition function interface uses the column type, not the
	 * literal type.
	 *
	 * We only use implicit coercions because narrowing casts (int8 -> int4) can
	 * fail at runtime with "integer out of range". When no implicit coercion
	 * exists, we skip chunk exclusion for this clause - correct but slower.
	 */
	bool needs_coercion = (consttype != columntype) && (IS_CLOSED_DIMENSION(dri->dimension) ||
														dri->dimension->partitioning != NULL);

	if (needs_coercion)
	{
		Oid funcid;
		CoercionPathType pathtype =
			find_coercion_pathway(columntype, consttype, COERCION_IMPLICIT, &funcid);

		if (pathtype != COERCION_PATH_FUNC)
		{
			/*
			 * No usable implicit coercion, skip this clause for TimescaleDB
			 * chunk exclusion. It might be still handled by Postgres constraint
			 * exclusion.
			 *
			 * COERCION_PATH_RELABELTYPE (binary compatible) won't occur
			 * here because PostgreSQL coerces such literals at parse time and
			 * eval_const_expressions() folds any remaining RelabelType(Const).
			 */
			return false;
		}

		Assert(OidIsValid(funcid));

		if (is_array)
		{
			int num_values;
			Datum *values = array_get_nonnull_values(c->constvalue, &num_values);

			for (int i = 0; i < num_values; i++)
			{
				values[i] = OidFunctionCall1Coll(funcid, c->constcollid, values[i]);
			}
			dimvalues = dimension_values_create(values, num_values, columntype, use_or);
		}
		else
		{
			Datum *values = palloc(sizeof(Datum));

			values[0] = OidFunctionCall1Coll(funcid, c->constcollid, c->constvalue);
			dimvalues = dimension_values_create(values, 1, columntype, use_or);
		}
	}
	else
	{
		dimvalues = func_get_dim_values(c, use_or);
	}

	/*
	 * Add restriction based on dimension type.
	 */
	bool proven_true_by_hri = false;
	if (IS_CLOSED_DIMENSION(dri->dimension))
	{
		proven_true_by_hri = dimension_restrict_info_closed_add((DimensionRestrictInfoClosed *) dri,
																strategy,
																v->varcollid,
																dimvalues);
	}
	else
	{
		/* Open and stats dimensions: convert values to int64 in place */
		Oid valuetype = dimvalues->type;

		for (int i = 0; i < dimvalues->num_values; i++)
		{
			Datum value = dimvalues->values[i];
			int64 internal;

			if (dri->dimension->partitioning != NULL)
			{
				/* Apply partitioning function first, then convert result to int64 */
				Oid restype;
				value = ts_dimension_transform_value(dri->dimension,
													 v->varcollid,
													 value,
													 valuetype,
													 &restype);
				internal = ts_time_value_to_internal_or_infinite(value, restype);
			}
			else
			{
				internal = ts_time_value_to_internal_or_infinite(value, valuetype);
			}
			dimvalues->values[i] = Int64GetDatum(internal);
		}
		dimvalues->type = INT8OID;

		proven_true_by_hri = dimension_restrict_info_open_add((DimensionRestrictInfoOpen *) dri,
															  strategy,
															  dimvalues);

		/*
		 * A bound on the partitioning function result does not imply the clause.
		 * Neither does a bound on a UUID, which keeps only its millisecond time.
		 */
		if (dri->dimension->partitioning != NULL || getBaseType(columntype) == UUIDOID)
		{
			proven_true_by_hri = false;
		}
	}

	if (proven_true_by_hri)
	{
		hri->num_quals_proven_true_by_hri++;
	}

	return proven_true_by_hri;
}

static DimensionValues *
dimension_values_create(Datum *values, int num_values, Oid type, bool use_or)
{
	DimensionValues *dimvalues;

	dimvalues = palloc(sizeof(DimensionValues));
	dimvalues->values = values;
	dimvalues->num_values = num_values;
	dimvalues->use_or = use_or;
	dimvalues->type = type;

	return dimvalues;
}

static DimensionValues *
dimension_values_create_from_array(Const *c, bool user_or)
{
	int num_values;
	Datum *values = array_get_nonnull_values(c->constvalue, &num_values);
	Oid base_el_type;

	/* it's an array type, lets get the base element type */
	base_el_type = get_element_type(c->consttype);
	if (!OidIsValid(base_el_type))
	{
		elog(ERROR,
			 "invalid base element type for array type: \"%s\"",
			 format_type_be(c->consttype));
	}

	return dimension_values_create(values, num_values, base_el_type, user_or);
}

static DimensionValues *
dimension_values_create_from_single_element(Const *c, bool user_or)
{
	Datum *values = palloc(sizeof(Datum));

	values[0] = c->constvalue;
	return dimension_values_create(values, 1, c->consttype, user_or);
}

bool
ts_hypertable_restrict_info_add_clause(HypertableRestrictInfo *hri, PlannerInfo *root, Expr *e)
{
	Oid opno;
	Var *var;
	Expr *arg_value;

	/* Same as constraint_exclusion */
	if (contain_mutable_functions((Node *) e))
	{
		return false;
	}

	if (!ts_extract_expr_args(e, &var, &arg_value, &opno, NULL))
	{
		return false;
	}

	get_dimension_values value_func;
	bool use_or;
	Oid inputcollid;

	switch (nodeTag(e))
	{
		case T_OpExpr:
		{
			value_func = dimension_values_create_from_single_element;
			use_or = false;
			inputcollid = castNode(OpExpr, e)->inputcollid;
			break;
		}
		case T_ScalarArrayOpExpr:
		{
			value_func = dimension_values_create_from_array;
			use_or = castNode(ScalarArrayOpExpr, e)->useOr;
			inputcollid = castNode(ScalarArrayOpExpr, e)->inputcollid;
			break;
		}
		default:
			/* we don't support other node types */
			return false;
	}

	return hypertable_restrict_info_add_expr(hri,
											 root,
											 var,
											 arg_value,
											 opno,
											 inputcollid,
											 value_func,
											 use_or);
}

void
ts_hypertable_restrict_info_add(HypertableRestrictInfo *hri, PlannerInfo *root,
								List *base_restrict_infos)
{
	ListCell *lc;

	foreach (lc, base_restrict_infos)
	{
		RestrictInfo *ri = lfirst(lc);

		ts_hypertable_restrict_info_add_clause(hri, root, ri->clause);
	}
}

/*
 * Scan for dimension slices matching query constraints.
 *
 * Matching slices are appended to to the given dimension vector. Note that we
 * keep the table and index open as long as we do not change the number of
 * scan keys. If the keys change, but the number of keys is the same, we can
 * simply "rescan". If the number of keys change, however, we need to end the
 * scan and start again.
 */
static DimensionVec *
scan_and_append_slices(ScanIterator *it, int old_nkeys, DimensionVec **dv, bool unique)
{
	if (old_nkeys != -1 && old_nkeys != it->ctx.nkeys)
	{
		ts_scan_iterator_end(it);
	}

	ts_scan_iterator_start_or_restart_scan(it);

	while (ts_scan_iterator_next(it))
	{
		TupleInfo *ti = ts_scan_iterator_tuple_info(it);
		DimensionSlice *slice = ts_dimension_slice_from_tuple(ti);

		if (NULL != slice)
		{
			if (unique)
			{
				*dv = ts_dimension_vec_add_unique_slice(dv, slice);
			}
			else
			{
				*dv = ts_dimension_vec_add_slice(dv, slice);
			}
		}
	}

	return *dv;
}

/* search dimension_slice catalog table for slices that meet hri restriction
 */
static List *
gather_restriction_dimension_vectors(const HypertableRestrictInfo *hri)
{
	List *dimension_vecs = NIL;
	ScanIterator it;
	int i;
	int old_nkeys = -1;

	it = ts_dimension_slice_scan_iterator_create(NULL, CurrentMemoryContext);

	for (i = 0; i < hri->num_dimensions; i++)
	{
		DimensionRestrictInfo *dri = hri->dimension_restriction[i];
		DimensionVec *dv;

		Assert(NULL != dri);
		/* dimension ranges don't need dimension slices */
		dv = ts_dimension_vec_create(
			dri->dimension->type == DIMENSION_TYPE_STATS ? 1 : DIMENSION_VEC_DEFAULT_SIZE);
		dv->dri = dri;

		switch (dri->dimension->type)
		{
			case DIMENSION_TYPE_OPEN:
			{
				const DimensionRestrictInfoOpen *open = (const DimensionRestrictInfoOpen *) dri;

				/*
				 * If the WHERE clause contains contradictory qualifiers, we can
				 * arrive at a degenerate dimension restriction where
				 * upper_bound < lower_bound. No row can match such restriction,
				 * but some slices still can, because we're checking the slice
				 * ends separately:
				 * slice_start <= upper_bound < lower_bound <= slice_end
				 * The chunk will pass our hypertable expansion and will later
				 * be excluded by the Postgres constraint exclusion that handles
				 * contradictory clauses. We can easily avoid this unneeded work
				 * now. Return early when the lower bound is strictly above the
				 * upper bound.
				 */
				if (open->upper_strategy != InvalidStrategy &&
					open->lower_strategy != InvalidStrategy)
				{
					Assert(open->upper_strategy == BTLessEqualStrategyNumber ||
						   open->upper_strategy == BTLessStrategyNumber);
					Assert(open->lower_strategy == BTGreaterEqualStrategyNumber ||
						   open->lower_strategy == BTGreaterStrategyNumber);

					if (open->lower_bound > open->upper_bound)
					{
						/* No rows can match. */
						break;
					}
					else if (open->lower_bound == open->upper_bound)
					{
						/*
						 * Some rows can match if both intervals are inclusive.
						 */
						if (open->upper_strategy != BTLessEqualStrategyNumber ||
							open->lower_strategy != BTGreaterEqualStrategyNumber)
						{
							break;
						}
					}
				}

				/*
				 * Find the slices matching the dimension restriction.
				 */
				ts_dimension_slice_scan_iterator_set_range(&it,
														   open->base.dimension->fd.id,
														   open->upper_strategy,
														   open->upper_bound,
														   open->lower_strategy,
														   open->lower_bound);

				/*
				 * If we have a condition on the second index column
				 * range_start, use a backward scan direction, so that the index
				 * is able to use the second column as well to choose the
				 * starting point for the scan.
				 * If not, prefer forward direction, because backwards scan is
				 * slightly slower for some reason.
				 * Ideally we need some other index type than btree for this,
				 * because the btree index is not so suited for queries like
				 * "find an interval that contains a given point", which is what
				 * we're doing here.
				 * There is a comment in the Postgres code (_bt_start()) that
				 * explains the logic of selecting a starting point for a btree
				 * index scan in more detail.
				 */
				it.ctx.scandirection = open->upper_strategy != InvalidStrategy ?
										   BackwardScanDirection :
										   ForwardScanDirection;

				dv = scan_and_append_slices(&it, old_nkeys, &dv, false);
				break;
			}
			case DIMENSION_TYPE_CLOSED:
			{
				const DimensionRestrictInfoClosed *closed =
					(const DimensionRestrictInfoClosed *) dri;

				/* Shouldn't have trivial restriction infos here. */
				Assert(closed->strategy == BTEqualStrategyNumber);

				ListCell *cell;
				foreach (cell, closed->partitions)
				{
					int32 partition = lfirst_int(cell);

					/*
					 * slice_end >= value && slice_start <= value.
					 * See the comment about scan direction above.
					 */
					it.ctx.scandirection = BackwardScanDirection;
					ts_dimension_slice_scan_iterator_set_range(&it,
															   dri->dimension->fd.id,
															   BTLessEqualStrategyNumber,
															   partition,
															   BTGreaterEqualStrategyNumber,
															   partition);

					dv = scan_and_append_slices(&it, old_nkeys, &dv, true);
				}
				break;
			}
			case DIMENSION_TYPE_STATS:
			{
				/* an empty dv will be appended for this as a placeholder */
				break;
			}
			default:
				elog(ERROR, "unknown dimension type");
				return NULL;
		}

		Assert(dv->num_slices >= 0);

		/*
		 * If there is a dimension where no slices match, the result will be
		 * empty. But only do so if it's not a DIMENSION_TYPE_STATS entry.
		 *
		 * For DIMENSION_TYPE_STATS entries, we get the list of chunks
		 * directly later on from "chunk_column_stats" catalog. They do not
		 * have dimension slices.
		 */
		if (dv->num_slices == 0 && dri->dimension->type != DIMENSION_TYPE_STATS)
		{
			ts_scan_iterator_close(&it);

			return NIL;
		}

		dv = ts_dimension_vec_sort(&dv);
		dimension_vecs = lappend(dimension_vecs, dv);
		old_nkeys = it.ctx.nkeys;
	}

	ts_scan_iterator_close(&it);

	Assert(list_length(dimension_vecs) == hri->num_dimensions);

	return dimension_vecs;
}

Chunk **
ts_hypertable_restrict_info_get_chunks(HypertableRestrictInfo *hri, Hypertable *ht,
									   bool include_osm, unsigned int *num_chunks)
{
	/*
	 * Remove the dimensions for which we don't have a restriction, that is,
	 * the entire range of the dimension matches. Such dimensions do not
	 * influence the result set, because their every slice matches, so we can
	 * just ignore them when searching for the matching chunks.
	 */
	const int old_dimensions = hri->num_dimensions;
	hri->num_dimensions = 0;
	for (int i = 0; i < old_dimensions; i++)
	{
		DimensionRestrictInfo *dri = hri->dimension_restriction[i];
		if (!dimension_restrict_info_is_trivial(dri))
		{
			hri->dimension_restriction[hri->num_dimensions] = dri;
			hri->num_dimensions++;
		}
	}

	List *chunk_ids = NIL;
	if (hri->num_dimensions == 0)
	{
		/*
		 * No restrictions on hyperspace. Just enumerate all the chunks.
		 */
		chunk_ids = ts_chunk_get_chunk_ids_by_hypertable_id(ht->fd.id);

		/*
		 * If the hypertable has an OSM chunk it would end up in the list
		 * as well. We need to remove it when OSM reads are disabled via GUC
		 * variable.
		 */
		if (!include_osm || !ts_guc_enable_osm_reads)
		{
			int32 osm_chunk_id = ts_chunk_get_osm_chunk_id(ht->fd.id);

			chunk_ids = list_delete_int(chunk_ids, osm_chunk_id);
		}
	}
	else
	{
		/*
		 * Have some restrictions, enumerate the matching dimension slices.
		 */
		List *dimension_vectors = gather_restriction_dimension_vectors(hri);
		if (list_length(dimension_vectors) == 0)
		{
			/*
			 * No dimension slices match for some dimension for which there is
			 * a restriction. This means that no chunks match.
			 */
			chunk_ids = NIL;
		}
		else
		{
			/* Find the chunks matching these dimension ranges/slices. */
			chunk_ids = ts_chunk_id_find_in_subspace(ht, dimension_vectors);
		}

		int32 osm_chunk_id = ts_chunk_get_osm_chunk_id(ht->fd.id);

		if (osm_chunk_id != INVALID_CHUNK_ID)
		{
			if (!ts_guc_enable_osm_reads)
			{
				chunk_ids = list_delete_int(chunk_ids, osm_chunk_id);
			}
			else
			{
				/*
				 * At this point the OSM chunk was either:
				 * 1. added to the list because it has a valid range that agrees with the
				 * restrictions;
				 * 2. not added because it has a valid range and it was excluded;
				 * 3. not added because it has an invalid range and it was excluded.
				 * If the chunk's range is invalid, only then should we consider adding it,
				 * otherwise the exclusion logic should have correctly included or excluded it from
				 * the list. Also, if the range is invalid but the NONCONTIGUOUS flag is not set,
				 * indicating that the chunk is empty, we don't need to do a scan so we do not add
				 * it either.
				 */
				const Dimension *time_dim = hyperspace_get_open_dimension(ht->space, 0);
				DimensionSlice *slice = ts_chunk_get_osm_slice_and_lock(osm_chunk_id,
																		time_dim->fd.id,
																		LockTupleKeyShare,
																		RowShareLock);
				bool range_invalid =
					ts_osm_chunk_range_is_invalid(slice->fd.range_start, slice->fd.range_end);

				if (range_invalid &&
					ts_flags_are_set_32(ht->fd.status, HYPERTABLE_STATUS_OSM_CHUNK_NONCONTIGUOUS))
				{
					chunk_ids = list_append_unique_int(chunk_ids, osm_chunk_id);
				}
			}
		}
	}

	/*
	 * Sort the ids to have more favorable (closer to sequential) data access
	 * patterns to our catalog tables and indexes.
	 * We don't care about the locking order here, because this code uses
	 * AccessShareLock that doesn't conflict with itself.
	 */
	list_sort(chunk_ids, list_int_cmp);

	return ts_chunk_scan_by_chunk_ids(ht->space, chunk_ids, num_chunks);
}

/*
 * Compare two chunks along first dimension and chunk ID (in that priority and
 * order).
 */
static int
chunk_cmp_impl(const Chunk *c1, const Chunk *c2)
{
	int cmp = ts_dimension_slice_cmp(c1->cube->slices[0], c2->cube->slices[0]);

	if (cmp == 0)
	{
		cmp = VALUE_CMP(c1->fd.id, c2->fd.id);
	}

	return cmp;
}

static int
chunk_cmp(const void *c1, const void *c2)
{
	return chunk_cmp_impl(*((const Chunk **) c1), *((const Chunk **) c2));
}

static int
chunk_cmp_reverse(const void *c1, const void *c2)
{
	return chunk_cmp_impl(*((const Chunk **) c2), *((const Chunk **) c1));
}

/*
 * get chunk oids ordered by time dimension
 *
 * if "chunks" is NULL, we get all the chunks from the catalog. Otherwise we
 * restrict ourselves to the passed in chunks list.
 */
Chunk **
ts_hypertable_restrict_info_get_chunks_ordered(HypertableRestrictInfo *hri, Hypertable *ht,
											   bool include_osm, Chunk **chunks, bool reverse,
											   unsigned int *num_chunks)
{
	if (chunks == NULL)
	{
		chunks = ts_hypertable_restrict_info_get_chunks(hri, ht, include_osm, num_chunks);
	}

	if (*num_chunks == 0)
	{
		return NULL;
	}

	Assert(ht->space->num_dimensions > 0);
	Assert(IS_OPEN_DIMENSION(&ht->space->dimensions[0]));

	if (reverse)
	{
		qsort((void *) chunks, *num_chunks, sizeof(Chunk *), chunk_cmp_reverse);
	}
	else
	{
		qsort((void *) chunks, *num_chunks, sizeof(Chunk *), chunk_cmp);
	}

	return chunks;
}
