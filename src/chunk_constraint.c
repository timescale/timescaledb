/*
 * This file and its contents are licensed under the Apache License 2.0.
 * Please see the included NOTICE for copyright information and
 * LICENSE-APACHE for a copy of the license.
 */
#include <postgres.h>
#include <access/genam.h>
#include <access/heapam.h>
#include <access/xact.h>
#include <catalog/dependency.h>
#include <catalog/heap.h>
#include <catalog/index.h>
#include <catalog/indexing.h>
#include <catalog/objectaddress.h>
#include <catalog/pg_constraint.h>
#include <commands/tablecmds.h>
#include <nodes/makefuncs.h>
#include <storage/lockdefs.h>
#include <utils/builtins.h>
#include <utils/lsyscache.h>
#include <utils/rel.h>
#include <utils/relcache.h>
#include <utils/snapmgr.h>
#include <utils/syscache.h>
#include <utils/typcache.h>

#include "compat/compat.h"
#include "chunk.h"
#include "chunk_constraint.h"
#include "chunk_index.h"
#include "constraint.h"
#include "debug_assert.h"
#include "dimension.h"
#include "dimension_slice.h"
#include "errors.h"
#include "export.h"
#include "foreign_key.h"
#include "hypercube.h"
#include "hypertable.h"
#include "partitioning.h"
#include "process_utility.h"
#include "ts_catalog/catalog.h"
#include "utils.h"

/*
 * Build the deterministic "<chunk_id>_<parent>" chunk-side name so DROP/RENAME
 * paths can recompute it without consulting any metadata table.
 */
void
ts_chunk_constraint_choose_name(char *dst, int32 chunk_id, const char *hypertable_constraint_name)
{
	Assert(hypertable_constraint_name != NULL);

	snprintf(dst, NAMEDATALEN, "%d_%s", chunk_id, hypertable_constraint_name);
}

/*
 * Build the CHECK constraint name a dim CHECK uses on the chunk table.
 */
static inline void
dimension_constraint_choose_name(char *dst, int32 dimension_slice_id)
{
	snprintf(dst, NAMEDATALEN, "constraint_%d", dimension_slice_id);
}

/*
 * Build "arg <op> bound" using the default btree operator class of the type.
 * Types without one are compared as bigint.
 */
Expr *
ts_chunk_constraint_bound_expr(Node *arg, Oid type, int64 bound, StrategyNumber strategy)
{
	TypeCacheEntry *tce = lookup_type_cache(type, TYPECACHE_BTREE_OPFAMILY);
	int16 typlen;
	bool typbyval;

	if (!OidIsValid(tce->btree_opf))
	{
		tce = lookup_type_cache(INT8OID, TYPECACHE_BTREE_OPFAMILY);
	}

	Oid cmptype = tce->btree_opintype;
	Oid opno = get_opfamily_member(tce->btree_opf, cmptype, cmptype, strategy);
	Ensure(OidIsValid(opno), "no comparison operator for type %s", format_type_be(cmptype));

	if (cmptype != type)
	{
		arg = (Node *) makeRelabelType((Expr *) arg, cmptype, -1, InvalidOid, COERCE_EXPLICIT_CAST);
	}

	get_typlenbyval(cmptype, &typlen, &typbyval);
	Const *boundconst = makeConst(cmptype,
								  -1,
								  InvalidOid,
								  typlen,
								  ts_internal_to_time_value(bound, cmptype),
								  false,
								  typbyval);
	OpExpr *opexpr = castNode(OpExpr,
							  make_opclause(opno,
											BOOLOID,
											false,
											(Expr *) arg,
											(Expr *) boundconst,
											InvalidOid,
											InvalidOid));
	opexpr->opfuncid = get_opcode(opno);

	return (Expr *) opexpr;
}

/*
 * Create a dimensional CHECK constraint node for a partitioning dimension.
 */
Constraint *
ts_chunk_constraint_dimensional_create(Oid chunk_relid, const Dimension *dim,
									   const DimensionSlice *slice, const char *name)
{
	Constraint *constr = NULL;
	Node *dimdef;
	List *compexprs = NIL;
	Oid type;
	Oid coltype;
	int32 coltypmod;
	Oid colcollation;

	if (slice->fd.range_start == PG_INT64_MIN && slice->fd.range_end == PG_INT64_MAX)
	{
		return NULL;
	}

	AttrNumber attno = get_attnum(chunk_relid, NameStr(dim->fd.column_name));
	get_atttypetypmodcoll(chunk_relid, attno, &coltype, &coltypmod, &colcollation);
	dimdef = (Node *) makeVar(1, attno, coltype, coltypmod, colcollation, 0);
	type = coltype;

	/* Dimensions with a partitioning function compare the function result */
	if (dim->partitioning != NULL)
	{
		PartitioningFunc *partfunc = &dim->partitioning->partfunc;

		type = partfunc->rettype;
		dimdef = (Node *) makeFuncExpr(partfunc->func_fmgr.fn_oid,
									   type,
									   list_make1(dimdef),
									   InvalidOid,
									   colcollation,
									   COERCE_EXPLICIT_CALL);
	}

	/* Elide range constraint for +INF or -INF */
	if (slice->fd.range_start != PG_INT64_MIN)
	{
		compexprs = lappend(compexprs,
							ts_chunk_constraint_bound_expr(dimdef,
														   type,
														   slice->fd.range_start,
														   BTGreaterEqualStrategyNumber));
	}

	if (slice->fd.range_end != PG_INT64_MAX)
	{
		compexprs = lappend(compexprs,
							ts_chunk_constraint_bound_expr(dimdef,
														   type,
														   slice->fd.range_end,
														   BTLessStrategyNumber));
	}

	constr = makeNode(Constraint);
	constr->contype = CONSTR_CHECK;
	constr->conname = name ? pstrdup(name) : NULL;
	constr->deferrable = false;
	constr->skip_validation = true;
	constr->initially_valid = true;
#if PG18_GE
	constr->is_enforced = true;
#endif
	constr->cooked_expr = nodeToString(make_ands_explicit(compexprs));

	return constr;
}

/*
 * Decide whether a hypertable-side constraint needs to be copied to a chunk.
 *
 * CHECK and NOT NULL propagate via PG inheritance, and FKs are handled
 * separately by the chunk inheritance code. Everything else (PK, UNIQUE,
 * EXCLUSION, TRIGGER) we have to copy ourselves.
 */
static bool
chunk_constraint_need_on_chunk(Form_pg_constraint conform)
{
	if (conform->contype == CONSTRAINT_CHECK ||
		conform->contype == CONSTRAINT_FOREIGN
#if PG18_GE
		/* Avoid NOT NULL constraints
		 * https://github.com/postgres/postgres/commit/b0e96f31
		 */
		|| conform->contype == CONSTRAINT_NOTNULL
#endif
	)
	{
		return false;
	}

	return true;
}

/*
 * Create a PK, UNIQUE or EXCLUSION constraint on a chunk from the hypertable
 * constraint. The backing index is created directly from the hypertable
 * constraint's index, so no privilege on the chunk schema is needed.
 */
static void
create_non_dimensional_constraint(const Hypertable *ht, const Chunk *chunk,
								  const char *chunk_constraint_name, Form_pg_constraint con)
{
	Relation htrel;
	Relation chunkrel;
	Relation ht_idxrel;
	uint16 constr_flags = 0;

	if (ConstraintNameIsUsed(CONSTRAINT_RELATION, chunk->fd.relid, chunk_constraint_name))
	{
		return;
	}

	/* Constraint triggers are copied together with the other triggers */
	if (con->contype == CONSTRAINT_TRIGGER)
	{
		return;
	}

	Assert(con->contype == CONSTRAINT_PRIMARY || con->contype == CONSTRAINT_UNIQUE ||
		   con->contype == CONSTRAINT_EXCLUSION);
	Assert(OidIsValid(con->conindid));

	if (con->condeferrable)
	{
		constr_flags |= INDEX_CONSTR_CREATE_DEFERRABLE;
	}
	if (con->condeferred)
	{
		constr_flags |= INDEX_CONSTR_CREATE_INIT_DEFERRED;
	}
#if PG18_GE
	if (con->conperiod)
	{
		constr_flags |= INDEX_CONSTR_CREATE_WITHOUT_OVERLAPS;
	}
#endif

	htrel = table_open(ht->main_table_relid, AccessShareLock);
	/* CreateTrigger needs ShareRowExclusiveLock for deferrable constraints */
	chunkrel = table_open(chunk->fd.relid, ShareRowExclusiveLock);
	ht_idxrel = index_open(con->conindid, AccessShareLock);

	ts_chunk_index_create_constraint(htrel,
									 ht_idxrel,
									 chunkrel,
									 chunk_constraint_name,
									 constr_flags);

	index_close(ht_idxrel, NoLock);
	table_close(chunkrel, NoLock);
	table_close(htrel, NoLock);
}

typedef struct InheritableContext
{
	const Hypertable *ht;
	const Chunk *chunk;
} InheritableContext;

/*
 * Callback invoked for each hypertable constraint. For non-dim constraints
 * that need replication on the chunk side, create them from the hypertable
 * constraint.
 */
static ConstraintProcessStatus
inheritable_constraint_create(HeapTuple constraint_tuple, void *arg)
{
	InheritableContext *ctx = arg;
	Form_pg_constraint constraint = (Form_pg_constraint) GETSTRUCT(constraint_tuple);
	const char *hypertable_constraint_name;
	char chunk_constraint_name[NAMEDATALEN];
	Form_pg_constraint matching_const;
	Relation chunk_rel;

	if (ctx->chunk->relkind == RELKIND_FOREIGN_TABLE)
	{
		return CONSTR_IGNORED;
	}

	if (!chunk_constraint_need_on_chunk(constraint))
	{
		return CONSTR_IGNORED;
	}

	hypertable_constraint_name = NameStr(constraint->conname);

	/* If the chunk already has an equivalent constraint, reuse it under its
	 * existing name. */
	chunk_rel = table_open(ctx->chunk->fd.relid, AccessShareLock);
	matching_const = ts_constraint_find_matching(constraint_tuple, chunk_rel);
	table_close(chunk_rel, NoLock);

	if (matching_const != NULL)
	{
		return CONSTR_PROCESSED;
	}

	ts_chunk_constraint_choose_name(chunk_constraint_name,
									ctx->chunk->fd.id,
									hypertable_constraint_name);
	create_non_dimensional_constraint(ctx->ht, ctx->chunk, chunk_constraint_name, constraint);
	return CONSTR_PROCESSED;
}

/*
 * Create all of a chunk's constraints (dim CHECKs + inheritable non-dim).
 */
void
ts_chunk_constraints_create(const Hypertable *ht, const Chunk *chunk)
{
	List *newconstrs = NIL;

	/* Dimensional CHECKs, one per cube slice. Foreign-table chunks (OSM
	 * chunks) get their CHECKs cloned separately via
	 * ts_chunk_clone_check_constraints, so we skip dim CHECKs here for
	 * those. Skip ones that already exist on the chunk table so the
	 * merge/recreate paths can call us without tripping a
	 * "constraint already exists" error. */
	bool skip_dim_checks = (chunk->relkind == RELKIND_FOREIGN_TABLE || IS_OSM_CHUNK(chunk));
	for (int i = 0; !skip_dim_checks && i < chunk->cube->num_slices; i++)
	{
		const DimensionSlice *slice = chunk->cube->slices[i];
		const Dimension *dim = ts_hyperspace_get_dimension_by_id(ht->space, slice->fd.dimension_id);
		char name[NAMEDATALEN];
		Constraint *constr;

		Assert(dim != NULL);
		dimension_constraint_choose_name(name, slice->fd.id);

		if (OidIsValid(get_relation_constraint_oid(chunk->fd.relid, name, true)))
		{
			continue;
		}

		constr = ts_chunk_constraint_dimensional_create(chunk->fd.relid, dim, slice, name);
		if (constr != NULL)
		{
			newconstrs = lappend(newconstrs, constr);
		}
	}

	if (newconstrs != NIL)
	{
		List PG_USED_FOR_ASSERTS_ONLY *cookedconstrs = NIL;
		Relation rel = table_open(chunk->fd.relid, AccessExclusiveLock);
		cookedconstrs = AddRelationNewConstraints(rel,
												  NIL /* List *newColDefaults */,
												  newconstrs,
												  false /* allow_merge */,
												  true /* is_local */,
												  false /* is_internal */,
												  NULL /* query string */);
		table_close(rel, NoLock);
		Assert(list_length(cookedconstrs) == list_length(newconstrs));
		CommandCounterIncrement();
	}

	/* Non-dim inheritable constraints (PK, UNIQUE, EXCLUSION, TRIGGER). */
	if (chunk->relkind != RELKIND_FOREIGN_TABLE)
	{
		InheritableContext ctx = {
			.ht = ht,
			.chunk = chunk,
		};
		ts_constraint_process(ht->main_table_relid, inheritable_constraint_create, &ctx);
	}
}

static ConstraintProcessStatus
clone_check_constraint(HeapTuple tuple, void *arg)
{
	Form_pg_constraint con = (Form_pg_constraint) GETSTRUCT(tuple);
	Oid chunk_relid = *(Oid *) arg;

	if (con->contype != CONSTRAINT_CHECK)
	{
		return CONSTR_IGNORED;
	}

	CatalogInternalCall2(DDL_CONSTRAINT_CLONE,
						 ObjectIdGetDatum(con->oid),
						 ObjectIdGetDatum(chunk_relid));
	return CONSTR_PROCESSED;
}

/*
 * Clone CHECK constraints from a hypertable onto a foreign-table chunk.
 *
 * Foreign tables do not inherit CHECK constraints automatically, so we
 * have to recreate the hypertable's CHECKs on the foreign chunk under
 * the same name before running ALTER TABLE ... INHERIT. PostgreSQL will
 * then merge the foreign chunk's CHECKs with the parent's and propagate
 * subsequent renames or drops via normal inheritance.
 */
void
ts_chunk_clone_check_constraints(Oid chunk_relid, Oid hypertable_oid)
{
	ts_process_utility_set_expect_chunk_modification(true);
	ts_constraint_process(hypertable_oid, clone_check_constraint, &chunk_relid);
	ts_process_utility_set_expect_chunk_modification(false);
}

/*
 * Propagate a freshly-added hypertable constraint to a single chunk.
 */
void
ts_chunk_constraint_create_on_chunk(const Hypertable *ht, const Chunk *chunk, Oid constraint_oid)
{
	HeapTuple tuple;
	Form_pg_constraint con;

	tuple = SearchSysCache1(CONSTROID, ObjectIdGetDatum(constraint_oid));

	if (!HeapTupleIsValid(tuple))
	{
		elog(ERROR, "cache lookup failed for constraint %u", constraint_oid);
	}

	con = (Form_pg_constraint) GETSTRUCT(tuple);

	if (chunk->relkind != RELKIND_FOREIGN_TABLE)
	{
		if (con->contype == CONSTRAINT_FOREIGN && !OidIsValid(con->conparentid))
		{
			ts_chunk_inherit_outbound_fk_by_oid(chunk, constraint_oid);
		}
		else if (chunk_constraint_need_on_chunk(con))
		{
			char chunk_constraint_name[NAMEDATALEN];

			ts_chunk_constraint_choose_name(chunk_constraint_name,
											chunk->fd.id,
											NameStr(con->conname));
			create_non_dimensional_constraint(ht, chunk, chunk_constraint_name, con);
		}
	}

	ReleaseSysCache(tuple);
}

/*
 * Drop the chunk's dimensional CHECK constraints and recreate them. Used
 * after a slice's range has been adjusted (for instance during chunk merge).
 */
void
ts_chunk_constraints_recreate(const Hypertable *ht, const Chunk *chunk)
{
	for (int i = 0; i < chunk->cube->num_slices; i++)
	{
		const DimensionSlice *slice = chunk->cube->slices[i];
		char name[NAMEDATALEN];
		Oid constraint_oid;

		dimension_constraint_choose_name(name, slice->fd.id);
		constraint_oid = get_relation_constraint_oid(chunk->fd.relid, name, true);
		if (OidIsValid(constraint_oid))
		{
			ObjectAddress addr = {
				.classId = ConstraintRelationId,
				.objectId = constraint_oid,
			};
			performDeletion(&addr, DROP_RESTRICT, 0);
		}
	}

	ts_chunk_constraints_create(ht, chunk);
	ts_chunk_copy_referencing_fk(ht, chunk);
}

char *
ts_chunk_constraint_get_name_from_hypertable_constraint(Oid chunk_relid,
														const char *hypertable_constraint_name)
{
	/* CHECK and FK chunk-side constraints keep the parent's name. */
	if (OidIsValid(get_relation_constraint_oid(chunk_relid, hypertable_constraint_name, true)))
	{
		return pstrdup(hypertable_constraint_name);
	}

	/* Unique/PK/exclusion/trigger use the deterministic "<chunk_id>_<parent>"
	 * form. */
	int32 chunk_id =
		DatumGetInt32(DirectFunctionCall1(ts_chunk_id_from_relid, ObjectIdGetDatum(chunk_relid)));

	char chunk_con_name[NAMEDATALEN];
	ts_chunk_constraint_choose_name(chunk_con_name, chunk_id, hypertable_constraint_name);
	Oid chunk_con_oid = get_relation_constraint_oid(chunk_relid, chunk_con_name, true);
	if (OidIsValid(chunk_con_oid))
	{
		return pstrdup(chunk_con_name);
	}

	return NULL;
}

static void
check_chunk_constraint_violated(Oid chunk_relid, const Dimension *dim, const DimensionSlice *slice)
{
	Relation rel;
	TupleTableSlot *slot;
	TableScanDesc scandesc;
	bool isnull;
	int attno = get_attnum(chunk_relid, NameStr(dim->fd.column_name));
	Ensure(attno != InvalidAttrNumber, "invalid attribute number");

	PushActiveSnapshot(GetLatestSnapshot());
	rel = table_open(chunk_relid, AccessShareLock);
	ts_dimension_check_column_type(dim,
								   TupleDescAttr(RelationGetDescr(rel),
												 AttrNumberGetAttrOffset(attno))
									   ->atttypid);
	scandesc = table_beginscan_compat(rel, GetActiveSnapshot(), 0, NULL, 0);
	slot = table_slot_create(rel, NULL);

	while (table_scan_getnextslot(scandesc, ForwardScanDirection, slot))
	{
		Datum datum;
		int64 value;

		datum = slot_getattr(slot, attno, &isnull);
		if (isnull)
		{
			ereport(ERROR,
					(errcode(ERRCODE_NOT_NULL_VIOLATION),
					 errmsg("dimension not null constraint for column \"%s\" violated by some row",
							NameStr(dim->fd.column_name))));
		}

		if (NULL != dim->partitioning)
		{
			Oid collation = TupleDescAttr(slot->tts_tupleDescriptor, AttrNumberGetAttrOffset(attno))
								->attcollation;
			datum = ts_partitioning_func_apply(dim->partitioning, collation, datum);
		}

		if (dim->type == DIMENSION_TYPE_OPEN)
		{
			value = ts_time_value_to_internal(datum, ts_dimension_get_partition_type(dim));
		}
		else if (dim->type == DIMENSION_TYPE_CLOSED)
		{
			value = (int64) DatumGetInt32(datum);
		}
		else
		{
			elog(ERROR, "invalid dimension type when checking constraint");
		}

		if (value < slice->fd.range_start || value >= slice->fd.range_end)
		{
			ereport(ERROR,
					(errcode(ERRCODE_CHECK_VIOLATION),
					 errmsg("dimension constraint for column \"%s\" violated by some row",
							NameStr(dim->fd.column_name))));
		}
	}

	ExecDropSingleTupleTableSlot(slot);
	table_endscan(scandesc);
	table_close(rel, NoLock);
	PopActiveSnapshot();
}

/*
 * Check whether the chunk has any row that violates any of its dimensional constraints
 */
void
ts_chunk_constraint_check_violated(const Chunk *chunk, const Hyperspace *hs)
{
	for (int i = 0; i < chunk->cube->num_slices; i++)
	{
		const DimensionSlice *slice = chunk->cube->slices[i];
		const Dimension *dim = ts_hyperspace_get_dimension_by_id(hs, slice->fd.dimension_id);

		Assert(dim);
		check_chunk_constraint_violated(chunk->fd.relid, dim, slice);
	}
}
