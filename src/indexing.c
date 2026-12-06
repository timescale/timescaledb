/*
 * This file and its contents are licensed under the Apache License 2.0.
 * Please see the included NOTICE for copyright information and
 * LICENSE-APACHE for a copy of the license.
 */
#include <postgres.h>
#include <access/attmap.h>
#include <access/xact.h>
#include <catalog/index.h>
#include <catalog/indexing.h>
#include <catalog/namespace.h>
#include <catalog/pg_inherits.h>
#include <catalog/pg_tablespace.h>
#include <commands/defrem.h>
#include <commands/event_trigger.h>
#include <commands/tablecmds.h>
#include <commands/tablespace.h>
#include <fmgr.h>
#include <miscadmin.h>
#include <nodes/makefuncs.h>
#include <nodes/parsenodes.h>
#include <nodes/value.h>
#include <parser/parse_utilcmd.h>
#include <utils/acl.h>
#include <utils/builtins.h>
#include <utils/lsyscache.h>
#include <utils/syscache.h>

#include "annotations.h"
#include "dimension.h"
#include "errors.h"
#include "guc.h"
#include "hypertable_cache.h"
#include "indexing.h"
#include "partitioning.h"
#include "utils.h"

static bool
index_has_attribute(const List *indexelems, const char *attrname)
{
	ListCell *lc;

	foreach (lc, indexelems)
	{
		Node *node = lfirst(lc);
		const char *colname = NULL;

		/*
		 * The type of the element varies depending on whether the list is
		 * from an index or a constraint
		 */
		switch (nodeTag(node))
		{
			case T_IndexElem:
				colname = ((IndexElem *) node)->name;
				break;
			case T_String:
				colname = strVal(node);
				break;
			case T_List:
			{
				List *pair = lfirst_node(List, lc);

				if (list_length(pair) == 2 && IsA(linitial(pair), IndexElem) &&
					IsA(lsecond(pair), List))
				{
					colname = ((IndexElem *) linitial(pair))->name;
					break;
				}
			}
				TS_FALLTHROUGH;
			default:
				elog(ERROR, "unsupported index list element");
		}

		if (colname != NULL && strncmp(colname, attrname, NAMEDATALEN) == 0)
		{
			return true;
		}
	}

	return false;
}

/*
 * Verify that index columns cover all partitioning dimensions.
 *
 * A UNIQUE, PRIMARY KEY or EXCLUSION index on a chunk must cover all
 * partitioning dimensions to guarantee uniqueness (or exclusion) across the
 * entire hypertable. Therefore we check that all dimensions are present among
 * the index columns.
 */
void
ts_indexing_verify_columns(const Hyperspace *hs, const List *indexelems)
{
	int i;

	for (i = 0; i < hs->num_dimensions; i++)
	{
		const Dimension *dim = &hs->dimensions[i];

		if (!index_has_attribute(indexelems, NameStr(dim->fd.column_name)))
		{
			ereport(ERROR,
					(errcode(ERRCODE_TS_BAD_HYPERTABLE_INDEX_DEFINITION),
					 errmsg("cannot create a unique index without the column \"%s\" (used in "
							"partitioning)",
							NameStr(dim->fd.column_name)),
					 errhint(
						 "If you're creating a hypertable on a table with a primary key, ensure "
						 "the partitioning column is part of the primary or composite key.")));
		}
	}
}

/*
 * Verify index columns.
 *
 * We only care about UNIQUE, PRIMARY KEY or EXCLUSION indexes.
 */
void
ts_indexing_verify_index(const Hyperspace *hs, const IndexStmt *stmt)
{
	if (stmt->unique || stmt->excludeOpNames != NULL)
	{
		ts_indexing_verify_columns(hs, stmt->indexParams);
	}
}

/*
 * Build a list of string Values representing column names that an index covers.
 */
static List *
build_indexcolumn_list(const Relation idxrel)
{
	List *columns = NIL;
	int i;

	for (i = 0; i < idxrel->rd_att->natts; i++)
	{
		Form_pg_attribute idxattr = TupleDescAttr(idxrel->rd_att, i);

		columns = lappend(columns, makeString(NameStr(idxattr->attname)));
	}

	return columns;
}

static void
create_default_index(const Hypertable *ht, List *indexelems)
{
	IndexStmt stmt = {
		.type = T_IndexStmt,
		.accessMethod = DEFAULT_INDEX_TYPE,
		.idxname = NULL,
		.relation = makeRangeVar((char *) NameStr(ht->fd.schema_name),
								 (char *) NameStr(ht->fd.table_name),
								 0),
		.tableSpace = get_tablespace_name(get_rel_tablespace(ht->main_table_relid)),
		.indexParams = indexelems,
	};

	DefineIndexCompat(ht->main_table_relid,
					  &stmt,
					  InvalidOid, /* indexRelationId */
					  InvalidOid, /* parentIndexId */
					  InvalidOid, /* parentConstraintId */
					  -1,		  /* total_parts */
					  false,	  /* is_alter_table */
					  false,	  /* check_rights */
					  false,	  /* check_not_in_use */
					  false,	  /* skip_build */
					  true);	  /* quiet */
}

static const Node *
get_open_dim_expr(const Dimension *dim)
{
	if (dim == NULL || dim->partitioning == NULL)
	{
		return NULL;
	}

	return dim->partitioning->partfunc.func_fmgr.fn_expr;
}

static const char *
get_open_dim_name(const Dimension *dim)
{
	if (dim == NULL || dim->partitioning != NULL)
	{
		return NULL;
	}

	return NameStr(dim->fd.column_name);
}

static void
create_default_indexes(const Hypertable *ht, const Dimension *time_dim, const Dimension *space_dim,
					   bool has_time_idx, bool has_time_space_idx)
{
	const char *dimname = get_open_dim_name(time_dim);
	IndexElem telem = {
		.type = T_IndexElem,
		.name = dimname ? (char *) dimname : NULL,
		.ordering = SORTBY_DESC,
		.expr = (Node *) get_open_dim_expr(time_dim),
	};

	/* In case we'd allow tables that are only space partitioned */
	if (NULL == time_dim)
	{
		return;
	}

	/* Create ("time") index */
	if (!has_time_idx)
	{
		create_default_index(ht, list_make1(&telem));
	}

	/* Create ("space", "time") index */
	if (space_dim != NULL && !has_time_space_idx)
	{
		IndexElem selem = {
			.type = T_IndexElem,
			.name = pstrdup(NameStr(space_dim->fd.column_name)),
			.ordering = SORTBY_ASC,
		};

		create_default_index(ht, list_make2(&selem, &telem));
	}
}

/*
 * Verify that unique, primary and exclusion indexes on a hypertable cover all
 * partitioning columns and create any default indexes.
 *
 * Default indexes are assumed to cover the first open ("time") dimension, and,
 * optionally, the first closed ("space") dimension.
 */
static void
indexing_create_and_verify_hypertable_indexes(const Hypertable *ht, bool create_default,
											  bool verify)
{
	Relation tblrel = table_open(ht->main_table_relid, AccessShareLock);
	const Dimension *time_dim = ts_hyperspace_get_dimension(ht->space, DIMENSION_TYPE_OPEN, 0);
	const Dimension *space_dim = ts_hyperspace_get_dimension(ht->space, DIMENSION_TYPE_CLOSED, 0);
	List *indexlist = RelationGetIndexList(tblrel);
	bool has_time_idx = false;
	bool has_time_space_idx = false;
	ListCell *lc;

	foreach (lc, indexlist)
	{
		Relation idxrel = index_open(lfirst_oid(lc), AccessShareLock);

		if (verify && (idxrel->rd_index->indisunique || idxrel->rd_index->indisexclusion))
		{
			ts_indexing_verify_columns(ht->space, build_indexcolumn_list(idxrel));
		}

		/* Only non-partial indexes can replace the default indexes. */
		if (create_default && NULL != time_dim && RelationGetIndexPredicate(idxrel) == NIL)
		{
			Form_pg_attribute idxattr_time, idxattr_space;

			switch (idxrel->rd_att->natts)
			{
				case 1:
					/* ("time") index */
					idxattr_time = TupleDescAttr(idxrel->rd_att, 0);
					if (namestrcmp(&idxattr_time->attname, NameStr(time_dim->fd.column_name)) == 0)
					{
						has_time_idx = true;
					}
					break;
				case 2:
					/* ("space", "time") index */
					idxattr_space = TupleDescAttr(idxrel->rd_att, 0);
					idxattr_time = TupleDescAttr(idxrel->rd_att, 1);
					if (space_dim != NULL &&
						namestrcmp(&idxattr_space->attname, NameStr(space_dim->fd.column_name)) ==
							0 &&
						namestrcmp(&idxattr_time->attname, NameStr(time_dim->fd.column_name)) == 0)
					{
						has_time_space_idx = true;
					}
					break;
				default:
					break;
			}
		}
		index_close(idxrel, AccessShareLock);
	}

	if (create_default)
	{
		create_default_indexes(ht, time_dim, space_dim, has_time_idx, has_time_space_idx);
	}

	table_close(tblrel, AccessShareLock);
}

bool TSDLLEXPORT
ts_indexing_relation_has_primary_or_unique_index(Relation htrel)
{
	List *indexoidlist = RelationGetIndexList(htrel);
	ListCell *lc;
	bool result = false;

	if (OidIsValid(htrel->rd_pkindex))
	{
		return true;
	}

	foreach (lc, indexoidlist)
	{
		Oid indexoid = lfirst_oid(lc);
		HeapTuple index_tuple;
		Form_pg_index index;

		index_tuple = SearchSysCache1(INDEXRELID, ObjectIdGetDatum(indexoid));
		if (!HeapTupleIsValid(index_tuple)) /* should not happen */
		{
			elog(ERROR,
				 "cache lookup failed for index %u in \"%s\" ",
				 indexoid,
				 RelationGetRelationName(htrel));
		}
		index = (Form_pg_index) GETSTRUCT(index_tuple);
		result = index->indisunique;
		ReleaseSysCache(index_tuple);
		if (result)
		{
			break;
		}
	}

	list_free(indexoidlist);
	return result;
}

bool TSDLLEXPORT
ts_indexing_relation_has_exclusion_constraint(Relation htrel)
{
	List *indexoidlist = RelationGetIndexList(htrel);
	ListCell *lc;
	bool result = false;

	foreach (lc, indexoidlist)
	{
		Oid indexoid = lfirst_oid(lc);
		HeapTuple index_tuple;
		Form_pg_index index;

		index_tuple = SearchSysCache1(INDEXRELID, ObjectIdGetDatum(indexoid));
		if (!HeapTupleIsValid(index_tuple)) /* should not happen */
		{
			elog(ERROR,
				 "cache lookup failed for index %u in \"%s\" ",
				 indexoid,
				 RelationGetRelationName(htrel));
		}
		index = (Form_pg_index) GETSTRUCT(index_tuple);
		result = index->indisexclusion;
		ReleaseSysCache(index_tuple);
		if (result)
		{
			break;
		}
	}

	list_free(indexoidlist);
	return result;
}

/*
 * Collect the heap attribute numbers covered by any valid unique index
 * (PRIMARY KEY included) on the relation. Returns a Bitmapset of raw attribute
 * numbers, or NULL when the relation has no usable unique index.
 *
 * We do not use RelationGetIndexAttrBitmap(INDEX_ATTR_BITMAP_KEY): it leaves out
 * partial and expression unique indexes, whose columns we still need to cover.
 */
TSDLLEXPORT Bitmapset *
ts_indexing_relation_get_unique_columns(Relation rel)
{
	Bitmapset *unique_columns = NULL;
	ListCell *lc;

	foreach (lc, RelationGetIndexList(rel))
	{
		Relation index_rel = index_open(lfirst_oid(lc), AccessShareLock);
		Form_pg_index index = index_rel->rd_index;

		if (index->indisunique && index->indislive && index->indisvalid)
		{
			for (int i = 0; i < index->indnkeyatts; i++)
			{
				AttrNumber attno = index->indkey.values[i];
				if (attno != 0)
				{
					unique_columns = bms_add_member(unique_columns, attno);
				}
			}
		}
		index_close(index_rel, AccessShareLock);
	}

	return unique_columns;
}

/* create the index on the root table of a hypertable.
 * based on postgres CREATE INDEX
 * https://github.com/postgres/postgres/blob/ebfe20dc706bd3238a9bdf3b44cd8f82337e86a8/src/backend/tcop/utility.c#L1291-L1374
 * despite not allowing CONCURRENT index creation now, we expect to do so soon, so this code
 * retains those code paths
 */
extern ObjectAddress
ts_indexing_root_table_create_index(IndexStmt *stmt, const char *queryString,
									bool is_multitransaction, bool check_schema_permission)
{
	Oid relid;
	LOCKMODE lockmode;
	ObjectAddress root_table_address;
	int total_parts = -1;

	if (stmt->concurrent)
	{
		PreventInTransactionBlock(true, "CREATE INDEX CONCURRENTLY");
	}

	/*
	 * Look up the relation OID just once, right here at the
	 * beginning, so that we don't end up repeating the name
	 * lookup later and latching onto a different relation
	 * partway through.  To avoid lock upgrade hazards, it's
	 * important that we take the strongest lock that will
	 * eventually be needed here, so the lockmode calculation
	 * needs to match what DefineIndex() does.
	 */
	lockmode = stmt->concurrent ? ShareUpdateExclusiveLock : ShareLock;
	relid =
		RangeVarGetRelidExtended(stmt->relation, lockmode, 0, RangeVarCallbackOwnsRelation, NULL);

	/*
	 * single-transaction CREATE INDEX on a hypertable tables recurses to
	 * chunks, so we must acquire locks early to avoid deadlocks.
	 *
	 * We also take the opportunity to verify that all
	 * chunks are something we can put an index on, to
	 * avoid building some indexes only to fail later.
	 */
	if (!is_multitransaction)
	{
		ListCell *lc;
		List *inheritors = NIL;

		inheritors = find_all_inheritors(relid, lockmode, NULL);
		foreach (lc, inheritors)
		{
			char relkind = get_rel_relkind(lfirst_oid(lc));

			if (relkind != RELKIND_RELATION && relkind != RELKIND_MATVIEW &&
				relkind != RELKIND_FOREIGN_TABLE &&
				!(relkind == RELKIND_PARTITIONED_TABLE && ts_guc_enable_partitioned_hypertables))
			{
				ereport(ERROR,
						(errcode(ERRCODE_INVALID_OBJECT_DEFINITION),
						 errmsg("cannot create index on hypertable \"%s\"",
								stmt->relation->relname),
						 errdetail("Table \"%s\" contains chunks of the wrong type.",
								   stmt->relation->relname)));
			}
		}
		total_parts = list_length(inheritors) - 1;
		list_free(inheritors);
	}

	/* DefineIndex checks schema and tablespace permissions together */
	if (!check_schema_permission)
	{
		Oid tablespace = stmt->tableSpace ? get_tablespace_oid(stmt->tableSpace, false) :
											GetDefaultTablespace(get_rel_persistence(relid), false);

		if (OidIsValid(tablespace) && tablespace != MyDatabaseTableSpace)
		{
			AclResult aclresult =
				object_aclcheck(TableSpaceRelationId, tablespace, GetUserId(), ACL_CREATE);

			if (aclresult != ACLCHECK_OK)
			{
				aclcheck_error(aclresult, OBJECT_TABLESPACE, get_tablespace_name(tablespace));
			}
		}
	}

	/* Run parse analysis ... */
	stmt = transformIndexStmt(relid, stmt, queryString);

	/* ... and do it */
	EventTriggerAlterTableStart((Node *) stmt);

	(void) total_parts;
	root_table_address = DefineIndexCompat(relid, /* OID of heap relation */
										   stmt,
										   InvalidOid,				/* no predefined OID */
										   InvalidOid,				/* parentIndexId */
										   InvalidOid,				/* parentConstraintId */
										   total_parts,				/* total_parts */
										   false,					/* is_alter_table */
										   check_schema_permission, /* check_rights */
										   false,					/* check_not_in_use */
										   false,					/* skip_build */
										   false);					/* quiet */

	return root_table_address;
}

void
ts_indexing_verify_indexes(const Hypertable *ht)
{
	indexing_create_and_verify_hypertable_indexes(ht, false, true);
}

void
ts_indexing_create_default_indexes(const Hypertable *ht)
{
	indexing_create_and_verify_hypertable_indexes(ht, true, false);
}

TSDLLEXPORT Oid
ts_indexing_find_clustered_index(Oid table_relid)
{
	Relation rel;
	ListCell *index;
	Oid index_relid = InvalidOid;

	rel = table_open(table_relid, AccessShareLock);

	/* We need to find the index that has indisclustered set. */
	foreach (index, RelationGetIndexList(rel))
	{
		HeapTuple idxtuple;
		Form_pg_index indexForm;

		index_relid = lfirst_oid(index);
		idxtuple = SearchSysCache1(INDEXRELID, ObjectIdGetDatum(index_relid));
		if (!HeapTupleIsValid(idxtuple))
		{
			elog(ERROR,
				 "cache lookup failed for index %u when looking for a clustered index",
				 index_relid);
		}
		indexForm = (Form_pg_index) GETSTRUCT(idxtuple);

		if (indexForm->indisclustered)
		{
			ReleaseSysCache(idxtuple);
			break;
		}
		ReleaseSysCache(idxtuple);
		index_relid = InvalidOid;
	}

	table_close(rel, AccessShareLock);

	return index_relid;
}

typedef enum IndexValidity
{
	IndexInvalid = 0,
	IndexValid,
} IndexValidity;

static bool
ts_indexing_mark_as(Oid index_id, IndexValidity validity)
{
	Relation pg_index;
	HeapTuple indexTuple;
	HeapTuple new_tuple;
	Form_pg_index indexForm;
	bool was_valid;

	/* Open pg_index and fetch a writable copy of the index's tuple */
	pg_index = table_open(IndexRelationId, RowExclusiveLock);

	indexTuple = SearchSysCacheCopy1(INDEXRELID, ObjectIdGetDatum(index_id));

	if (!HeapTupleIsValid(indexTuple))
	{
		elog(ERROR, "cache lookup failed when marking index %u", index_id);
	}

	new_tuple = heap_copytuple(indexTuple);
	indexForm = (Form_pg_index) GETSTRUCT(new_tuple);

	was_valid = indexForm->indisvalid;

	/* Perform the requested state change on the copy */
	switch (validity)
	{
		case IndexValid:
			Assert(indexForm->indislive);
			Assert(indexForm->indisready);
			indexForm->indisvalid = true;
			break;
		case IndexInvalid:
			indexForm->indisvalid = false;
			indexForm->indisclustered = false;
			break;
	}

	/* ... and write it back */
	CatalogTupleUpdate(pg_index, &indexTuple->t_self, new_tuple);

	table_close(pg_index, RowExclusiveLock);
	return was_valid;
}

void
ts_indexing_mark_as_valid(Oid index_id)
{
	ts_indexing_mark_as(index_id, IndexValid);
}

/* returns if the index was valid */
bool
ts_indexing_mark_as_invalid(Oid index_id)
{
	return ts_indexing_mark_as(index_id, IndexInvalid);
}

TS_FUNCTION_INFO_V1(ts_index_matches);
Datum
ts_index_matches(PG_FUNCTION_ARGS)
{
	Oid index1 = PG_GETARG_OID(0);
	Oid index2 = PG_GETARG_OID(1);
	bool result;

	if (!OidIsValid(index1) || !OidIsValid(index2))
	{
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("invalid index")));
	}

	result = ts_indexing_compare(index1, index2);

	PG_RETURN_BOOL(result);
}

/* Build IndexInfo as the table owner since it can evaluate index expressions */
TSDLLEXPORT IndexInfo *
ts_indexing_build_index_info_as_owner(Relation indexrel)
{
	TSSecurityContext sec_ctx;
	IndexInfo *info;

	ts_security_context_enter(ts_rel_get_owner(indexrel->rd_index->indrelid), 0, &sec_ctx);
	info = BuildIndexInfo(indexrel);
	ts_security_context_exit(&sec_ctx);

	return info;
}

/* Returns true if the indexes are equivalent */
bool
ts_indexing_compare(Oid index1, Oid index2)
{
	Relation indexrel1 = index_open(index1, AccessShareLock);
	Relation indexrel2 = index_open(index2, AccessShareLock);
	Relation rel1 = table_open(indexrel1->rd_index->indrelid, AccessShareLock);
	Relation rel2 = table_open(indexrel2->rd_index->indrelid, AccessShareLock);

	if (indexrel1->rd_rel->relkind != RELKIND_INDEX || indexrel2->rd_rel->relkind != RELKIND_INDEX)
	{
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("expected both \"%s\" and \"%s\" to be indexes",
						RelationGetRelationName(indexrel1),
						RelationGetRelationName(indexrel2))));
	}

	IndexInfo *info1 = ts_indexing_build_index_info_as_owner(indexrel1);
	IndexInfo *info2 = ts_indexing_build_index_info_as_owner(indexrel2);

	AttrMap *attmap = build_attrmap_by_name(RelationGetDescr(rel1), RelationGetDescr(rel2), false);

	bool result = CompareIndexInfo(info1,
								   info2,
								   indexrel1->rd_indcollation,
								   indexrel2->rd_indcollation,
								   indexrel1->rd_opfamily,
								   indexrel2->rd_opfamily,
								   attmap);

	if (result)
	{
		/*
		 * CompareIndexInfo does not compare indoption, which means it will
		 * consider two indexes with different ASC/DESC or NULLS FIRST/LAST
		 * options as equivalent.
		 */
		for (int i = 0; i < IndexRelationGetNumberOfKeyAttributes(indexrel1); i++)
		{
			if (indexrel1->rd_indoption[i] != indexrel2->rd_indoption[i])
			{
				result = false;
				break;
			}
		}
	}

	index_close(indexrel1, NoLock);
	index_close(indexrel2, NoLock);
	table_close(rel1, NoLock);
	table_close(rel2, NoLock);

	return result;
}
