/*
 * This file and its contents are licensed under the Apache License 2.0.
 * Please see the included NOTICE for copyright information and
 * LICENSE-APACHE for a copy of the license.
 */

#include <postgres.h>
#include <access/genam.h>
#include <access/htup_details.h>
#include <access/table.h>
#include <access/xact.h>
#include <catalog/catalog.h>
#include <catalog/heap.h>
#include <catalog/index.h>
#include <catalog/namespace.h>
#include <catalog/objectaddress.h>
#include <catalog/pg_am.h>
#include <catalog/pg_authid.h>
#include <catalog/pg_class.h>
#include <catalog/pg_class_d.h>
#include <catalog/pg_constraint.h>
#include <catalog/pg_inherits.h>
#include <catalog/pg_proc.h>
#include <catalog/pg_publication.h>
#include <catalog/pg_trigger.h>
#include <commands/alter.h>
#include <commands/copy.h>
#include <commands/defrem.h>
#include <commands/event_trigger.h>
#include <commands/prepare.h>
#include <commands/progress.h>
#include <commands/tablecmds.h>
#include <commands/tablespace.h>
#include <commands/trigger.h>
#include <commands/user.h>
#include <commands/vacuum.h>
#include <executor/spi.h>
#include <miscadmin.h>
#include <nodes/lockoptions.h>
#include <nodes/makefuncs.h>
#include <nodes/nodes.h>
#include <nodes/parsenodes.h>
#include <optimizer/optimizer.h>
#include <parser/parse_expr.h>
#include <parser/parse_relation.h>
#include <parser/parse_type.h>
#include <parser/parse_utilcmd.h>
#include <storage/lmgr.h>
#include <storage/lockdefs.h>
#include <tcop/utility.h>
#include <utils/acl.h>
#include <utils/backend_progress.h>
#include <utils/builtins.h>
#include <utils/elog.h>
#include <utils/fmgroids.h>
#include <utils/guc.h>
#include <utils/inval.h>
#include <utils/lsyscache.h>
#include <utils/palloc.h>
#include <utils/regproc.h>
#include <utils/rel.h>
#include <utils/ruleutils.h>
#include <utils/snapmgr.h>
#include <utils/syscache.h>

#include "compat/compat.h"
#include "annotations.h"
#include "bgw/job.h"
#include "chunk.h"
#include "chunk_constraint.h"
#include "chunk_index.h"
#include "copy.h"
#include "cross_module_fn.h"
#include "debug_assert.h"
#include "debug_point.h"
#include "dimension_vector.h"
#include "errors.h"
#include "event_trigger.h"
#include "export.h"
#include "extension.h"
#include "extension_constants.h"
#include "foreign_key.h"
#include "guc.h"
#include "hypercube.h"
#include "hypertable.h"
#include "hypertable_cache.h"
#include "indexing.h"
#include "license_guc.h"
#include "partition_chunk.h"
#include "partitioning.h"
#include "process_utility.h"
#include "scan_iterator.h"
#include "time_utils.h"
#include "trigger.h"
#include "ts_catalog/array_utils.h"
#include "ts_catalog/catalog.h"
#include "ts_catalog/chunk_column_stats.h"
#include "ts_catalog/chunk_rewrite.h"
#include "ts_catalog/compression_settings.h"
#include "ts_catalog/continuous_agg.h"
#include "ts_catalog/continuous_aggs_watermark.h"
#include "ts_catalog/hypertable_cagg_settings.h"
#include "ts_stats/ts_stats_record.h"
#include "tss_callbacks.h"
#include "utils.h"
#include "with_clause/alter_table_with_clause.h"
#include "with_clause/create_materialized_view_with_clause.h"
#include "with_clause/create_table_with_clause.h"
#include "with_clause/with_clause_parser.h"

#ifdef USE_TELEMETRY
#include "telemetry/functions.h"
#endif

void _process_utility_init(void);
void _process_utility_fini(void);

static ProcessUtility_hook_type prev_ProcessUtility_hook;

static bool expect_chunk_modification = false;
static ProcessUtilityContext last_process_utility_context = PROCESS_UTILITY_TOPLEVEL;
static void check_no_timescale_options(AlterTableCmd *cmd, Oid reloid);
static DDLResult process_altertable_set_options(AlterTableCmd *cmd, Hypertable *ht);
static DDLResult process_altertable_reset_options(AlterTableCmd *cmd, Hypertable *ht);
static bool is_granular_refresh_tracking_column(Hypertable *ht, const char *colname);
static void ts_bgw_job_update_owner(Relation rel, HeapTuple tuple, TupleDesc tupledesc,
									Oid newrole_oid);

/* Call the default ProcessUtility and handle PostgreSQL version differences */
static void
prev_ProcessUtility(ProcessUtilityArgs *args)
{
	ProcessUtility_hook_type hook =
		prev_ProcessUtility_hook ? prev_ProcessUtility_hook : standard_ProcessUtility;

	hook(args->pstmt,
		 args->query_string,
		 args->readonly_tree,
		 args->context,
		 args->params,
		 args->queryEnv,
		 args->dest,
		 args->completion_tag);

	/*
	 * Reset the last_process_utility_context value that is saved at the
	 * entrance of the TS ProcessUtility hook and can be used for transaction
	 * checks inside refresh_cagg and other procedures.
	 */
	ts_process_utility_context_reset();
}

static void
check_chunk_alter_table_operation_allowed(Oid relid, AlterTableStmt *stmt)
{
	const Chunk *chunk;

	if (expect_chunk_modification)
	{
		return;
	}

	chunk = ts_chunk_get_by_relid(relid, false /* fail_if_not_found */);

	/* Columnstore relations are not chunks but need the same restrictions */
	if (chunk != NULL || ts_relation_is_compressed_chunk_relation(relid))
	{
		bool all_allowed = true;
		ListCell *lc;

		/* only allow if all commands are allowed */
		foreach (lc, stmt->cmds)
		{
			AlterTableCmd *cmd = (AlterTableCmd *) lfirst(lc);

			switch (cmd->subtype)
			{
				case AT_SetOptions:
				case AT_ResetOptions:
				case AT_SetRelOptions:
				case AT_ResetRelOptions:
				case AT_ReplaceRelOptions:
				case AT_SetStatistics:
				case AT_SetStorage:
				case AT_DropCluster:
				case AT_ClusterOn:
				case AT_EnableRowSecurity:
				case AT_DisableRowSecurity:
				case AT_SetTableSpace:
				case AT_ReAddStatistics:
				case AT_SetCompression:
				case AT_SetAccessMethod:
				case AT_SetLogged:
				case AT_SetUnLogged:
					/* allowed on chunks */
					break;
				case AT_AddConstraint:
				{
					/* if this is an OSM chunk, block the operation */
					if (chunk != NULL && chunk->fd.osm_chunk)
					{
						ereport(ERROR,
								(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
								 errmsg("operation not supported on OSM chunk tables")));
					}
					break;
				}
				case AT_DropConstraint:
				{
					/* if this is an OSM chunk, block the operation */
					if (chunk != NULL && chunk->fd.osm_chunk)
					{
						ereport(ERROR,
								(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
								 errmsg("operation not supported on OSM chunk tables")));
					}

					Assert(cmd->name);

					for (int i = 0; chunk != NULL && i < chunk->cube->num_slices; i++)
					{
						char dim_check_name[NAMEDATALEN];

						snprintf(dim_check_name,
								 NAMEDATALEN,
								 "constraint_%d",
								 chunk->cube->slices[i]->fd.id);
						if (strcmp(dim_check_name, cmd->name) == 0)
						{
							ereport(ERROR,
									(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
									 errmsg("cannot drop inherited constraint"),
									 errhint("Drop the constraint on the hypertable instead.")));
						}
					}
					break;
				}
				default:
					/* disable by default */
					all_allowed = false;
					break;
			}
		}

		if (!all_allowed)
		{
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("operation not supported on chunk tables")));
		}
	}
}

/* we block some ALTER commands on continuous aggregate materialization tables
 */
static void
check_continuous_agg_alter_table_allowed(Hypertable *ht, AlterTableStmt *stmt)
{
	ListCell *lc;
	ContinuousAggHypertableStatus status = ts_continuous_agg_hypertable_status(ht->fd.id);
	if ((status & HypertableIsMaterialization) == 0)
	{
		return;
	}

	/* only allow if all commands are allowed */
	foreach (lc, stmt->cmds)
	{
		AlterTableCmd *cmd = (AlterTableCmd *) lfirst(lc);

		switch (cmd->subtype)
		{
			case AT_AddIndex:
			case AT_ReAddIndex:
			case AT_SetRelOptions:
			case AT_ResetRelOptions:
			case AT_ReplicaIdentity:
			case AT_SetNotNull:
			case AT_DropNotNull:
				/* allowed on materialization tables */
				continue;
			default:
				/* disable by default */
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("operation not supported on materialization tables")));
				break;
		}
	}
}

/* check if hypertable has compressed chunks */
static bool
ts_hypertable_has_compressed_chunks(const Hypertable *ht)
{
	if (!TS_HYPERTABLE_HAS_COMPRESSION_ENABLED(ht))
	{
		return false;
	}

	return ts_chunk_exists_with_compression(ht->fd.id);
}

static void
check_alter_table_allowed_on_ht_with_compression(Hypertable *ht, AlterTableStmt *stmt)
{
	ListCell *lc;
	if (!TS_HYPERTABLE_HAS_COMPRESSION_ENABLED(ht))
	{
		return;
	}

	/* only allow if all commands are allowed */
	foreach (lc, stmt->cmds)
	{
		AlterTableCmd *cmd = (AlterTableCmd *) lfirst(lc);

		switch (cmd->subtype)
		{
			/*
			 * ALLOWED:
			 *
			 * This is a whitelist of allowed commands.
			 */
			case AT_AddIndex:
			case AT_AddConstraint:
			case AT_ReAddIndex:
			case AT_ResetRelOptions:
			case AT_ReplaceRelOptions:
			case AT_SetRelOptions:
			case AT_ClusterOn:
			case AT_DropCluster:
			case AT_ChangeOwner:
				/* this is passed down in `process_altertable_change_owner` */
			case AT_SetTableSpace:
				/* this is passed down in `process_altertable_set_tablespace_end` */
			case AT_SetStatistics:	/* should this be pushed down in some way? */
			case AT_AddColumn:		/* this is passed down */
			case AT_ColumnDefault:	/* this is passed down */
			case AT_DropColumn:		/* this is passed down */
			case AT_DropConstraint: /* this is passed down */
			case AT_ReplicaIdentity:
			case AT_ReAddStatistics:
			case AT_SetCompression:
			case AT_DropNotNull:
			case AT_SetNotNull:
			case AT_SetAccessMethod:
			case AT_SetLogged:
			case AT_SetUnLogged:
			case AT_EnableTrig:
			case AT_EnableAlwaysTrig:
			case AT_EnableReplicaTrig:
			case AT_DisableTrig:
			case AT_EnableTrigAll:
			case AT_DisableTrigAll:
			case AT_EnableTrigUser:
			case AT_DisableTrigUser:
				continue;
				/*
				 * BLOCKED:
				 *
				 * List things that we want to explicitly block for documentation purposes
				 * But also block everything else as well.
				 */
			case AT_AlterColumnType:
				/* Allow AT_AlterColumnType when no compressed chunks exist */
				if (!ts_hypertable_has_compressed_chunks(ht))
				{
					continue;
				}
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("operation not supported on hypertables with compressed chunks")));
				break;
			case AT_EnableRowSecurity:
			case AT_DisableRowSecurity:
			case AT_ForceRowSecurity:
			case AT_NoForceRowSecurity:
			default:
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("operation not supported on hypertables that have columnstore "
								"enabled")));
				break;
		}
	}
}

static void
check_altertable_add_column_for_compressed(ParseState *parse_state, Hypertable *ht, ColumnDef *col)
{
	if (col->constraints)
	{
		bool has_default = false;
		bool has_notnull = col->is_not_null;
		ListCell *lc;
		foreach (lc, col->constraints)
		{
			Constraint *constraint = lfirst_node(Constraint, lc);
			switch (constraint->contype)
			{
				/*
				 * These will fail in combination with ADD COLUMN because this will
				 * be a single column constraint and we require all partitioning
				 * columns to be part if the unique/primary key constraint.
				 */
				case CONSTR_PRIMARY:
				case CONSTR_UNIQUE:
					break;
				/*
				 * We can safely ignore NULL constraints because it does nothing
				 * and according to Postgres docs is useless and exist just for
				 * compatibility with other database systems
				 * https://www.postgresql.org/docs/current/ddl-constraints.html#id-1.5.4.6.6
				 */
				case CONSTR_NULL:
					continue;
				case CONSTR_NOTNULL:
					has_notnull = true;
					continue;
					/*
					 * check constraints are validated at end of alter table command
					 * in validate_check_constraint
					 */
				case CONSTR_CHECK:
					continue;
				case CONSTR_DEFAULT:
				{
					/*
					 * Since default expressions might trigger a table rewrite we
					 * only allow Const here for now.
					 */
					Oid typeoid;
					int32 typmod;
					typenameTypeIdAndMod(parse_state, col->typeName, &typeoid, &typmod);
					Node *transformed = cookDefault(parse_state,
													constraint->raw_expr,
													typeoid,
													typmod,
													col->colname,
													col->generated);
					Node *constified = eval_const_expressions(NULL, transformed);
					if (!IsA(constified, Const))
					{
						ereport(ERROR,
								(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
								 errmsg("cannot add column with non-constant default expression "
										"to a hypertable that has columnstore enabled")));
					}
					has_default = true;
					continue;
				}
				default:
					ereport(ERROR,
							(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							 errmsg("cannot add column with constraints "
									"to a hypertable that has columnstore enabled")));
					break;
			}
		}
		/* require a default for columns added with NOT NULL */
		if (has_notnull && !has_default)
		{
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("cannot add column with NOT NULL constraint without default "
							"to a hypertable that has columnstore enabled")));
		}
	}
	if (col->is_not_null || col->identitySequence != NULL)
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot add column with constraints to a hypertable that has "
						"columnstore enabled")));
	}
	/* not possible to get non-null value here this is set when
	 * ALTER TABLE ALTER COLUMN ... SET TYPE < > USING ...
	 * but check anyway.
	 */
	Assert(col->raw_default == NULL && col->cooked_default == NULL);
}

static void
relation_not_only(RangeVar *rv)
{
	if (!rv->inh)
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("ONLY option not supported on hypertable operations")));
	}
}

static bool
check_table_in_rangevar_list(List *rvlist, Name schema_name, Name table_name)
{
	ListCell *l;

	foreach (l, rvlist)
	{
		RangeVar *rvar = lfirst_node(RangeVar, l);

		/* Unqualified names never match; adding a duplicate entry is harmless */
		if (rvar->schemaname != NULL && strcmp(rvar->relname, NameStr(*table_name)) == 0 &&
			strcmp(rvar->schemaname, NameStr(*schema_name)) == 0)
		{
			return true;
		}
	}

	return false;
}

static void
add_chunk_oid(Hypertable *ht, Oid chunk_relid, void *vargs)
{
	NameData schema, table;
	ProcessUtilityArgs *args = vargs;
	GrantStmt *stmt = castNode(GrantStmt, args->parsetree);

	/* Switch to the parent context for persistent allocations */
	MemoryContext per_chunk_mcxt = MemoryContextSwitchTo(GetMemoryChunkContext(stmt));

	char *schema_name = get_namespace_name(get_rel_namespace(chunk_relid));
	char *table_name = get_rel_name(chunk_relid);

	/* Chunk was dropped concurrently */
	if (schema_name == NULL || table_name == NULL)
	{
		MemoryContextSwitchTo(per_chunk_mcxt);
		return;
	}

	namestrcpy(&schema, schema_name);
	namestrcpy(&table, table_name);

	if (!check_table_in_rangevar_list(stmt->objects, &schema, &table))
	{
		RangeVar *rv = makeRangeVar(schema_name, table_name, -1);
		stmt->objects = lappend(stmt->objects, rv);
	}
	MemoryContextSwitchTo(per_chunk_mcxt);
}

static DDLResult
process_drop_schema_start(DropStmt *stmt)
{
	/*
	 * An error will be raised when we start dropping the functions used by a
	 * background worker, so there is no point in doing anything here.
	 */
	if (stmt->behavior == DROP_RESTRICT)
	{
		return DDL_CONTINUE;
	}

	/*
	 * Here we are relying on that if we fail to drop one of the
	 * procedures/functions, this transaction will be rolled back so these
	 * changes will not be committed.
	 */
	ScanIterator iterator =
		ts_scan_iterator_create(BGW_JOB, RowExclusiveLock, CurrentMemoryContext);
	ts_scanner_foreach(&iterator)
	{
		ListCell *cell;
		TupleInfo *ti = ts_scan_iterator_tuple_info(&iterator);
		bool schema_isnull, job_id_isnull;
		int32 job_id = DatumGetInt32(slot_getattr(ti->slot, Anum_bgw_job_id, &job_id_isnull));
		Name proc_schema =
			DatumGetName(slot_getattr(ti->slot, Anum_bgw_job_proc_schema, &schema_isnull));
		Ensure(!job_id_isnull, "corrupt job entry: job id is null");
		Ensure(!schema_isnull, "corrupt job entry: schema for job %d is null", job_id);
		foreach (cell, stmt->objects)
		{
			String *object = lfirst_node(String, cell);
			if (namestrcmp(proc_schema, strVal(object)) == 0)
			{
				Assert(stmt->behavior == DROP_CASCADE);
				ereport(NOTICE, errmsg("drop cascades to job %d", job_id));
				ts_catalog_delete_tid(ti->scanrel, ts_scanner_get_tuple_tid(ti));
			}
		}
	}
	return DDL_CONTINUE;
}

/*
 * Start of dropping a procedure.
 *
 * We can abort the drop here by throwing an error.
 */
static void
process_drop_procedure_start(DropStmt *stmt)
{
	List *target_oids = NIL;
	List *target_objs = NIL;
	ListCell *lc;

	Assert(stmt->removeType == OBJECT_PROCEDURE || stmt->removeType == OBJECT_FUNCTION ||
		   stmt->removeType == OBJECT_ROUTINE);

	foreach (lc, stmt->objects)
	{
		Node *object = lfirst(lc);
		Relation relation = NULL;
		ObjectAddress address = get_object_address(stmt->removeType,
												   object,
												   &relation,
												   AccessExclusiveLock,
												   stmt->missing_ok);

		if (!OidIsValid(address.objectId))
		{
			continue;
		}

		target_oids = lappend_oid(target_oids, address.objectId);
		target_objs = lappend(target_objs, object);
	}

	if (target_oids == NIL)
	{
		return;
	}

	ScanIterator iterator =
		ts_scan_iterator_create(BGW_JOB, RowExclusiveLock, CurrentMemoryContext);
	ts_scanner_foreach(&iterator)
	{
		ListCell *lc_oid, *lc_obj;
		TupleInfo *ti = ts_scan_iterator_tuple_info(&iterator);
		bool schema_isnull, name_isnull, job_id_isnull;
		Name proc_schema =
			DatumGetName(slot_getattr(ti->slot, Anum_bgw_job_proc_schema, &schema_isnull));
		Name proc_name = DatumGetName(slot_getattr(ti->slot, Anum_bgw_job_proc_name, &name_isnull));
		int32 job_id = DatumGetInt32(slot_getattr(ti->slot, Anum_bgw_job_id, &job_id_isnull));
		Ensure(!job_id_isnull, "corrupt job entry: job id was null");
		Ensure(!schema_isnull, "corrupt job entry: schema for job %d was null", job_id);
		Ensure(!name_isnull, "corrupt job entry: name for job %d was null", job_id);
		TS_DEBUG_LOG("looking at job %d with %s.%s",
					 job_id,
					 NameStr(*proc_schema),
					 NameStr(*proc_name));

		/*
		 * Match on the function OID so that only the routine the job actually
		 * runs can block or cascade the drop.
		 */
		Oid job_funcid = ts_bgw_job_get_funcid_from_catalog(proc_schema, proc_name);
		if (!OidIsValid(job_funcid))
		{
			continue;
		}

		forboth (lc_oid, target_oids, lc_obj, target_objs)
		{
			if (lfirst_oid(lc_oid) != job_funcid)
			{
				continue;
			}

			ObjectWithArgs *object = castNode(ObjectWithArgs, lfirst(lc_obj));
			if (stmt->behavior == DROP_RESTRICT)
			{
				ereport(ERROR,
						errcode(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
						errmsg("cannot drop %s because background job %d depends on it",
							   NameListToString(object->objname),
							   job_id),
						errhint("Use delete_job() to drop the job first."));
			}
			else
			{
				ereport(NOTICE, errmsg("drop cascades to job %d", job_id));
				ts_catalog_delete_tid(ti->scanrel, ts_scanner_get_tuple_tid(ti));
			}
			break;
		}
	}
}

static void
replace_attr_if_changed(AttrNumber attno, const char *newvalue, Name name_buf, Datum *values,
						bool *replace)
{
	if (newvalue)
	{
		const Name orig_value = DatumGetName(values[AttrNumberGetAttrOffset(attno)]);
		if (namestrcmp(orig_value, newvalue) != 0)
		{
			namestrcpy(name_buf, newvalue);
			values[AttrNumberGetAttrOffset(attno)] = NameGetDatum(name_buf);
			replace[AttrNumberGetAttrOffset(attno)] = true;
		}
	}
}

/*
 * Update the schema or name of a procedure in the jobs tuple.
 */
static void
ts_bgw_job_update_proc(Relation rel, HeapTuple tuple, TupleDesc tupledesc, const char *newschema,
					   const char *newname)
{
	bool isnull[Natts_bgw_job];
	Datum values[Natts_bgw_job];
	bool replace[Natts_bgw_job] = { false };

	/* Allocated here to make sure that they are alive at the call of
	 * heap_modify_tuple */
	NameData proc_name_buf;
	NameData proc_schema_buf;

	heap_deform_tuple(tuple, tupledesc, values, isnull);

	replace_attr_if_changed(Anum_bgw_job_proc_name, newname, &proc_name_buf, values, replace);
	replace_attr_if_changed(Anum_bgw_job_proc_schema, newschema, &proc_schema_buf, values, replace);

	HeapTuple new_tuple = heap_modify_tuple(tuple, tupledesc, values, isnull, replace);
	ts_catalog_update(rel, new_tuple);
	heap_freetuple(new_tuple);
}

static void
ts_bgw_job_rename_schema_name(const char *old_schema_name, const char *new_schema_name)
{
	ScanIterator iterator =
		ts_scan_iterator_create(BGW_JOB, RowExclusiveLock, CurrentMemoryContext);
	ts_scanner_foreach(&iterator)
	{
		bool should_free, curr_schema_isnull, curr_name_isnull;
		TupleInfo *ti = ts_scan_iterator_tuple_info(&iterator);
		Name curr_proc_schema =
			DatumGetName(slot_getattr(ti->slot, Anum_bgw_job_proc_schema, &curr_schema_isnull));
		Name curr_proc_name =
			DatumGetName(slot_getattr(ti->slot, Anum_bgw_job_proc_name, &curr_name_isnull));
		if (!curr_schema_isnull && namestrcmp(curr_proc_schema, old_schema_name) == 0)
		{
			HeapTuple tuple = ts_scanner_fetch_heap_tuple(ti, false, &should_free);
			ts_bgw_job_update_proc(ti->scanrel,
								   tuple,
								   ts_scanner_get_tupledesc(ti),
								   new_schema_name,
								   NameStr(*curr_proc_name));

			if (should_free)
			{
				heap_freetuple(tuple);
			}
		}
	}
}

static DDLResult
ts_bgw_job_rename_proc(ObjectAddress address, const char *newschema, const char *newname)
{
	ScanIterator iterator =
		ts_scan_iterator_create(BGW_JOB, RowExclusiveLock, CurrentMemoryContext);
	ts_scanner_foreach(&iterator)
	{
		bool should_free, curr_schema_isnull, curr_name_isnull;
		TupleInfo *ti = ts_scan_iterator_tuple_info(&iterator);
		Name curr_proc_schema =
			DatumGetName(slot_getattr(ti->slot, Anum_bgw_job_proc_schema, &curr_schema_isnull));
		Name curr_proc_name =
			DatumGetName(slot_getattr(ti->slot, Anum_bgw_job_proc_name, &curr_name_isnull));
		/*
		 * Match on the function OID rather than on the name: a different
		 * overload with the same schema-qualified name must not retarget
		 * this job.
		 */
		if (!curr_schema_isnull && !curr_name_isnull &&
			ts_bgw_job_get_funcid_from_catalog(curr_proc_schema, curr_proc_name) ==
				address.objectId)
		{
			HeapTuple tuple = ts_scanner_fetch_heap_tuple(ti, false, &should_free);
			ts_bgw_job_update_proc(ti->scanrel,
								   tuple,
								   ts_scanner_get_tupledesc(ti),
								   newschema,
								   newname);

			if (should_free)
			{
				heap_freetuple(tuple);
			}
		}
	}
	return DDL_CONTINUE;
}

static void
process_alterprocedureschema(ProcessUtilityArgs *args)
{
	AlterObjectSchemaStmt *stmt = (AlterObjectSchemaStmt *) args->parsetree;
	Relation relation;

	Assert(stmt->objectType == OBJECT_PROCEDURE || stmt->objectType == OBJECT_FUNCTION ||
		   stmt->objectType == OBJECT_ROUTINE);
	ObjectAddress address =
		get_object_address(stmt->objectType, stmt->object, &relation, AccessExclusiveLock, false);
	ts_bgw_job_rename_proc(address, stmt->newschema, NULL);
}

/* We use this for both materialized views and views. */
static void
process_alterviewschema(ProcessUtilityArgs *args)
{
	AlterObjectSchemaStmt *stmt = (AlterObjectSchemaStmt *) args->parsetree;
	Oid relid;
	char *schema;
	char *name;

	Assert(stmt->objectType == OBJECT_MATVIEW || stmt->objectType == OBJECT_VIEW);

	if (NULL == stmt->relation)
	{
		return;
	}

	relid = RangeVarGetRelid(stmt->relation, NoLock, true);
	if (!OidIsValid(relid))
	{
		return;
	}

	schema = get_namespace_name(get_rel_namespace(relid));
	name = get_rel_name(relid);

	/* For a continuous aggregate, check ownership up front so the error refers
	 * to the continuous aggregate rather than the underlying view, which is
	 * what PG's own ownership check would report once the schema change is
	 * dispatched as a view operation. */
	if (ts_continuous_agg_find_by_relid(relid) != NULL)
	{
		ts_cagg_permissions_check(relid, GetUserId());
	}

	ts_continuous_agg_rename_view(schema, name, stmt->newschema, name, &stmt->objectType);
}

static void
process_altertableschema(ProcessUtilityArgs *args)
{
	AlterObjectSchemaStmt *alterstmt = (AlterObjectSchemaStmt *) args->parsetree;
	Oid relid;
	Cache *hcache;
	Hypertable *ht;

	Assert(alterstmt->objectType == OBJECT_TABLE);

	if (!alterstmt->relation)
	{
		return;
	}

	relid = RangeVarGetRelid(alterstmt->relation, NoLock, true);

	if (!OidIsValid(relid))
	{
		return;
	}

	ht = ts_hypertable_cache_get_cache_and_entry(relid, CACHE_FLAG_MISSING_OK, &hcache);

	if (ht)
	{
		Oid old_schema = get_rel_namespace(relid);
		Oid new_schema = get_namespace_oid(alterstmt->newschema, true);

		/*
		 * Chunks live in _timescaledb_internal and don't move with the root
		 * table, so a schema publication (which follows the root table's
		 * schema) leaves chunk rows behind. Reconcile them for the schema the
		 * hypertable is leaving and the one it is entering. This must run
		 * before ts_hypertable_set_schema flips the catalog schema, since
		 * ts_chunk_publication_reconcile_ht_schema_change resolves the
		 * hypertable's relid from the catalog (which still points at the old
		 * schema's physical table); the chunk rows themselves are stable.
		 */
		if (OidIsValid(new_schema))
		{
			ts_chunk_publication_reconcile_ht_schema_change(ht->fd.id, old_schema, new_schema);
		}

		ts_hypertable_set_schema(ht, alterstmt->newschema);
	}
	else
	{
		ContinuousAgg *cagg = ts_continuous_agg_find_by_relid(relid);

		if (cagg)
		{
			alterstmt->objectType = OBJECT_MATVIEW;
			process_alterviewschema(args);
		}
		else if (get_rel_relkind(relid) == RELKIND_VIEW)
		{
			/* Track partial and direct views moved with ALTER TABLE */
			char *name = get_rel_name(relid);
			ts_continuous_agg_rename_view(get_namespace_name(get_rel_namespace(relid)),
										  name,
										  alterstmt->newschema,
										  name,
										  &alterstmt->objectType);
		}
	}

	ts_cache_release(&hcache);
}

/* Change the schema of a hypertable or a chunk */
static DDLResult
process_alterobjectschema(ProcessUtilityArgs *args)
{
	AlterObjectSchemaStmt *alterstmt = (AlterObjectSchemaStmt *) args->parsetree;

	switch (alterstmt->objectType)
	{
		case OBJECT_TABLE:
			process_altertableschema(args);
			break;
		case OBJECT_MATVIEW:
		case OBJECT_VIEW:
			process_alterviewschema(args);
			break;
		case OBJECT_PROCEDURE:
		case OBJECT_FUNCTION:
		case OBJECT_ROUTINE:
			process_alterprocedureschema(args);
			break;
		default:
			break;
	}
	return DDL_CONTINUE;
}

static void
ts_copy_execute_in_tss_scope(CopyStmt *stmt, const char *query_string, uint64 *processed,
							 Hypertable *ht, volatile TsTssStatementScope *tss_scope)
{
	ts_tss_statement_scope_enter(tss_scope);
	PG_TRY();
	{
		timescaledb_DoCopy(stmt, query_string, processed, ht);
	}
	PG_FINALLY();
	{
		ts_tss_statement_scope_exit(tss_scope);
	}
	PG_END_TRY();
}

static DDLResult
process_copy(ProcessUtilityArgs *args)
{
	CopyStmt *stmt = (CopyStmt *) args->parsetree;
	volatile TsTssStatementScope tss_scope = TS_TSS_STATEMENT_SCOPE_INIT;

	/* Needed to add the appropriate number of tuples to the completion tag. */
	uint64 processed;
	Hypertable *ht = NULL;
	Cache *hcache = NULL;
	Oid relid;

	ts_begin_tss_store_callback(&tss_scope);

	if (stmt->relation)
	{
		relid = RangeVarGetRelid(stmt->relation, NoLock, true);

		if (!OidIsValid(relid))
		{
			return DDL_CONTINUE;
		}

		ht = ts_hypertable_cache_get_cache_and_entry(relid, CACHE_FLAG_MISSING_OK, &hcache);

		if (!ht)
		{
			/*
			 * For operations on internal compressed chunks we block modifications
			 * if the chunk belongs to a frozen chunk otherwise let postgres handle it.
			 * Uncompressed frozen chunks are intercepted as part of tuple routing.
			 */
			Oid uncompressed_relid = ts_relation_get_uncompressed_relid(relid);
			if (OidIsValid(uncompressed_relid))
			{
				Chunk *uncompressed = ts_chunk_get_by_relid(uncompressed_relid, true);
				if (ts_chunk_is_frozen(uncompressed))
				{
					ereport(ERROR,
							(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
							 errmsg("cannot COPY into chunk belonging to a frozen "
									"chunk")));
				}

				ts_cache_release(&hcache);
				return DDL_CONTINUE;
			}

			/* target is neither hypertable nor chunk so let postgres handle it */
			int32 hypertable_id = ts_chunk_get_hypertable_id_by_reloid(relid);
			if (hypertable_id == INVALID_HYPERTABLE_ID)
			{
				ts_cache_release(&hcache);
				return DDL_CONTINUE;
			}

			ht = ts_hypertable_get_by_id(hypertable_id);
		}
	}

	/* We only copy for COPY FROM (which copies into a hypertable). Since
	 * hypertable data are in the hypertable chunks and no data would be
	 * copied, we skip the copy for COPY TO, but print an informative
	 * message. */
	if (!stmt->is_from || !stmt->relation)
	{
		if (ht && stmt->relation)
		{
			ereport(NOTICE,
					(errmsg("hypertable data are in the chunks, no data will be copied"),
					 errdetail("Data for hypertables are stored in the chunks of a hypertable so "
							   "COPY TO of a hypertable will not copy any data."),
					 errhint("Use \"COPY (SELECT * FROM <hypertable>) TO ...\" to copy all data in "
							 "hypertable, or copy each chunk individually.")));
		}
		if (hcache)
		{
			ts_cache_release(&hcache);
		}

		return DDL_CONTINUE;
	}

	PreventCommandIfReadOnly("COPY FROM");

	/* Performs acl check in here inside `copy_security_check` */
	ts_copy_execute_in_tss_scope(stmt, args->query_string, &processed, ht, &tss_scope);

	args->completion_tag->commandTag = CMDTAG_COPY;
	args->completion_tag->nprocessed = processed;

	ts_cache_release(&hcache);

	ts_end_tss_store_callback(&tss_scope,
							  args->query_string,
							  args->pstmt->stmt_location,
							  args->pstmt->stmt_len,
							  args->pstmt->queryId,
							  args->completion_tag->nprocessed);

	return DDL_DONE;
}

typedef void (*process_chunk_t)(Hypertable *ht, Oid chunk_relid, void *arg);
typedef void (*mt_process_chunk_t)(int32 hypertable_id, Oid chunk_relid, void *arg);

/*
 * Applies a function to each chunk of a hypertable.
 *
 * Returns the number of processed chunks, or -1 if the table was not a
 * hypertable.
 */
static void
foreach_chunk(Hypertable *ht, process_chunk_t process_chunk, void *arg,
			  bool propagate_to_compressed)
{
	List *chunks;
	ListCell *lc;
	MemoryContext orig_mcxt = CurrentMemoryContext;
	MemoryContext chunk_mcxt;
	Ensure(ht, "hypertable cannot be null");

	chunks = find_inheritance_children(ht->main_table_relid, NoLock);

	/*
	 * Use a per-iteration temporary memory context to avoid accumulating
	 * allocations when processing hypertables with many chunks. Callbacks
	 * that need persistent allocations should switch to the parent context.
	 */
	chunk_mcxt = AllocSetContextCreate(orig_mcxt, "foreach_chunk", ALLOCSET_DEFAULT_SIZES);
	foreach (lc, chunks)
	{
		/* Skip chunks dropped concurrently since the children were listed */
		if (!SearchSysCacheExists1(RELOID, ObjectIdGetDatum(lfirst_oid(lc))))
		{
			continue;
		}

		MemoryContextSwitchTo(chunk_mcxt);
		if (propagate_to_compressed)
		{
			Oid compressed_relid = ts_relation_get_compressed_relid(lfirst_oid(lc));
			if (OidIsValid(compressed_relid))
			{
				process_chunk(ht, compressed_relid, arg);
			}
		}
		process_chunk(ht, lfirst_oid(lc), arg);
		MemoryContextSwitchTo(orig_mcxt);
		MemoryContextReset(chunk_mcxt);
	}

	MemoryContextDelete(chunk_mcxt);
	list_free(chunks);
}

static void
foreach_chunk_multitransaction(Oid relid, MemoryContext mctx, mt_process_chunk_t process_chunk,
							   void *arg)
{
	Cache *hcache;
	Hypertable *ht;
	int32 hypertable_id;
	List *chunks;
	ListCell *lc;

	StartTransactionCommand();
	MemoryContextSwitchTo(mctx);
	LockRelationOid(relid, AccessShareLock);

	ht = ts_hypertable_cache_get_cache_and_entry(relid, CACHE_FLAG_MISSING_OK, &hcache);
	if (NULL == ht)
	{
		ts_cache_release(&hcache);
		CommitTransactionCommand();
		return;
	}

	hypertable_id = ht->fd.id;
	chunks = find_inheritance_children(ht->main_table_relid, NoLock);

	ts_cache_release(&hcache);
	CommitTransactionCommand();

	pgstat_progress_update_param(PROGRESS_CREATEIDX_PARTITIONS_TOTAL, list_length(chunks));
	foreach (lc, chunks)
	{
		process_chunk(hypertable_id, lfirst_oid(lc), arg);
	}

	list_free(chunks);
}

typedef struct VacuumCtx
{
	bool is_vacuumfull;
	VacuumRelation *ht_vacuum_rel;
	List *chunk_rels;
	List *rebuild_columnstore_chunk_oids;
} VacuumCtx;

static bool
chunk_has_missing_attrs(Chunk *chunk)
{
	bool has_missing_attrs = false;
	Relation ht_rel = relation_open(chunk->hypertable_relid, AccessShareLock);
	Relation chunk_rel = relation_open(chunk->fd.relid, AccessShareLock);
	TupleDesc tupdesc = RelationGetDescr(chunk_rel);

	for (int i = 0; i < tupdesc->natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, i);

		if (att->atthasmissing)
		{
			has_missing_attrs = true;
			break;
		}
	}

	relation_close(chunk_rel, AccessShareLock);
	relation_close(ht_rel, AccessShareLock);
	return has_missing_attrs;
}

static void
register_chunk_for_rebuild_if_needed(Oid chunk_relid, VacuumCtx *ctx)
{
	/* Only VACUUM FULL does a complete table rewrite */
	if (!ctx->is_vacuumfull)
	{
		return;
	}

	Chunk *chunk = ts_chunk_get_by_relid(chunk_relid, false);
	if (!chunk)
	{
		return;
	}

	/*
	 * VACUUM FULL will materialize missing attributes. Propagate
	 * these changes to columnstore data by rebuilding it.
	 */
	if (chunk_has_missing_attrs(chunk))
	{
		/*
		 * Frozen chunks are not allowed to add columns with defaults
		 */
		Ensure(!ts_chunk_is_frozen(chunk),
			   "chunk \"%s.%s\" was altered unsafely after it was frozen",
			   ts_chunk_get_schema_name(chunk),
			   ts_chunk_get_table_name(chunk));
		ctx->rebuild_columnstore_chunk_oids =
			lappend_oid(ctx->rebuild_columnstore_chunk_oids, chunk_relid);
	}
}

/* Adds a chunk to the list of tables to be vacuumed */
static void
add_chunk_to_vacuum(Hypertable *ht, Oid chunk_relid, void *arg)
{
	VacuumCtx *ctx = (VacuumCtx *) arg;
	Chunk *chunk;
	VacuumRelation *chunk_vacuum_rel;
	RangeVar *chunk_range_var;

	/* Switch to the parent context for persistent allocations */
	MemoryContext per_chunk_mcxt = MemoryContextSwitchTo(GetMemoryChunkContext(ctx->ht_vacuum_rel));

	chunk = ts_chunk_get_by_relid(chunk_relid, true);

	chunk_range_var = copyObject(ctx->ht_vacuum_rel->relation);
	chunk_range_var->relname = ts_chunk_get_table_name(chunk);
	chunk_range_var->schemaname = ts_chunk_get_schema_name(chunk);
	chunk_vacuum_rel =
		makeVacuumRelation(chunk_range_var, chunk_relid, ctx->ht_vacuum_rel->va_cols);
	ctx->chunk_rels = lappend(ctx->chunk_rels, chunk_vacuum_rel);

	/* If we have a compressed chunk make sure to analyze it as well */
	if (ts_chunk_is_compressed(chunk))
	{
		Oid compressed_relid = ts_relation_get_compressed_relid(chunk->fd.relid);
		/* Compressed chunk might be missing due to concurrent operations */
		if (OidIsValid(compressed_relid))
		{
			chunk_vacuum_rel = makeVacuumRelation(NULL, compressed_relid, NIL);
			ctx->chunk_rels = lappend(ctx->chunk_rels, chunk_vacuum_rel);
		}
	}

	register_chunk_for_rebuild_if_needed(chunk_relid, ctx);
	MemoryContextSwitchTo(per_chunk_mcxt);
}

/*
 * Construct a list of VacuumRelations for all vacuumable rels in
 * the current database.  This is similar to the PostgresQL get_all_vacuum_rels
 * from vacuum.c.
 */
static List *
ts_get_all_vacuum_rels(bool is_vacuumcmd, VacuumCtx *ctx)
{
	List *vacrels = NIL;
	Relation pgclass;
	TableScanDesc scan;
	HeapTuple tuple;
	Cache *hcache = ts_hypertable_cache_pin();

	pgclass = table_open(RelationRelationId, AccessShareLock);

	scan = table_beginscan_catalog(pgclass, 0, NULL);

	while ((tuple = heap_getnext(scan, ForwardScanDirection)) != NULL)
	{
		Form_pg_class classform = (Form_pg_class) GETSTRUCT(tuple);
		Oid relid;

		relid = classform->oid;

		/* check permissions of relation */
		if (!vacuum_is_permitted_for_relation_compat(relid,
													 classform,
													 is_vacuumcmd ? VACOPT_VACUUM : VACOPT_ANALYZE))
		{
			continue;
		}

		/*
		 * We include partitioned tables here; depending on which operation is
		 * to be performed, caller will decide whether to process or ignore
		 * them.
		 */
		if (classform->relkind != RELKIND_RELATION && classform->relkind != RELKIND_MATVIEW &&
			classform->relkind != RELKIND_PARTITIONED_TABLE)
		{
			continue;
		}

		/*
		 * Build VacuumRelation(s) specifying the table OIDs to be processed.
		 * We omit a RangeVar since it wouldn't be appropriate to complain
		 * about failure to open one of these relations later.
		 */
		vacrels = lappend(vacrels, makeVacuumRelation(NULL, relid, NIL));

		register_chunk_for_rebuild_if_needed(relid, ctx);
	}

	table_endscan(scan);
	table_close(pgclass, AccessShareLock);
	ts_cache_release(&hcache);

	return vacrels;
}

/* Vacuums/Analyzes a hypertable and all of it's chunks */
static DDLResult
process_vacuum(ProcessUtilityArgs *args)
{
	VacuumStmt *stmt = (VacuumStmt *) args->parsetree;
	bool is_toplevel = (args->context == PROCESS_UTILITY_TOPLEVEL);
	VacuumCtx ctx = {
		.is_vacuumfull = false,
		.ht_vacuum_rel = NULL,
		.chunk_rels = NIL,
		.rebuild_columnstore_chunk_oids = NIL,
	};
	ListCell *lc;
	Hypertable *ht;
	List *vacuum_rels = NIL;
	bool is_vacuumcmd;
	/* save original VacuumRelation list */
	List *saved_stmt_rels = stmt->rels;

	is_vacuumcmd = stmt->is_vacuumcmd;

	/* Look for new option ONLY_DATABASE_STATS and FULL */
	foreach (lc, stmt->options)
	{
		DefElem *opt = (DefElem *) lfirst(lc);
		/* if "only_database_stats" is defined then don't execute our custom code and return to
		 * the postgres execution for the proper validations */
		if (is_vacuumcmd && strcmp(opt->defname, "only_database_stats") == 0)
		{
			return DDL_CONTINUE;
		}
		if (strcmp(opt->defname, "full") == 0)
		{
			ctx.is_vacuumfull = defGetBoolean(opt);
		}
	}

	if (stmt->rels == NIL)
	{
		vacuum_rels = ts_get_all_vacuum_rels(is_vacuumcmd, &ctx);
	}
	else
	{
		Cache *hcache = ts_hypertable_cache_pin();

		foreach (lc, stmt->rels)
		{
			VacuumRelation *vacuum_rel = lfirst_node(VacuumRelation, lc);
			Oid table_relid = vacuum_rel->oid;

			if (!OidIsValid(table_relid) && vacuum_rel->relation != NULL)
			{
				table_relid = RangeVarGetRelid(vacuum_rel->relation, NoLock, true);
			}

			if (OidIsValid(table_relid))
			{
				/*
				 * Continuous aggregates expose a view to the user, which
				 * VACUUM/ANALYZE refuses to process. Redirect to the
				 * underlying materialization hypertable so its chunks (and
				 * any compressed chunks) are processed instead.
				 */
				ContinuousAgg *cagg = ts_continuous_agg_find_by_relid(table_relid);
				if (cagg)
				{
					Hypertable *mat_ht = ts_hypertable_get_by_id(cagg->data.mat_hypertable_id);
					if (mat_ht)
					{
						RangeVar *mat_rv = makeRangeVar(pstrdup(NameStr(mat_ht->fd.schema_name)),
														pstrdup(NameStr(mat_ht->fd.table_name)),
														-1);
						vacuum_rel = makeVacuumRelation(mat_rv,
														mat_ht->main_table_relid,
														vacuum_rel->va_cols);
						table_relid = mat_ht->main_table_relid;
					}
				}

				ht = ts_hypertable_cache_get_entry(hcache, table_relid, CACHE_FLAG_MISSING_OK);

				if (ht)
				{
					ctx.ht_vacuum_rel = vacuum_rel;
					foreach_chunk(ht, add_chunk_to_vacuum, &ctx, false);
				}
				else
				{
					/* VACUUM targets a chunk directly. */
					Chunk *chunk = ts_chunk_get_by_relid(table_relid, false);
					if (chunk && ts_chunk_is_compressed(chunk))
					{
						Oid compressed_relid = ts_relation_get_compressed_relid(chunk->fd.relid);
						/* Compressed chunk might be missing due to concurrent operations */
						if (OidIsValid(compressed_relid))
						{
							ctx.chunk_rels =
								lappend(ctx.chunk_rels,
										makeVacuumRelation(NULL, compressed_relid, NIL));
						}
					}
					register_chunk_for_rebuild_if_needed(table_relid, &ctx);
				}
			}
			vacuum_rels = lappend(vacuum_rels, vacuum_rel);
		}
		ts_cache_release(&hcache);
	}

	stmt->rels = list_concat(ctx.chunk_rels, vacuum_rels);

	/* The list of rels to vacuum could be empty if we are only vacuuming a
	 * tiered hypertable with no local chunks. In that case, we don't want to vacuum locally. */
	if (list_length(stmt->rels) > 0)
	{
		PreventCommandDuringRecovery(is_vacuumcmd ? "VACUUM" : "ANALYZE");

		if (list_length(ctx.rebuild_columnstore_chunk_oids) > 0)
		{
			/* there are chunks that need rebuilding */
			ListCell *lc;
			foreach (lc, ctx.rebuild_columnstore_chunk_oids)
			{
				Oid chunk_relid = lfirst_oid(lc);
				(void) DirectFunctionCall1(ts_cm_functions->rebuild_columnstore,
										   ObjectIdGetDatum(chunk_relid));
			}
		}
		/* ACL permission checks inside vacuum_rel and analyze_rel called by this ExecVacuum */
		ExecVacuum(args->parse_state, stmt, is_toplevel);
	}
	/*
	Restore original list. stmt->rels which has references to
	VacuumRelation list is freed up, however VacuumStmt is not
	cleaned up because of which there is a crash.
	*/
	stmt->rels = saved_stmt_rels;
	return DDL_DONE;
}

static void
process_truncate_chunk(Hypertable *ht, Oid chunk_relid, void *arg)
{
	TruncateStmt *stmt = arg;
	ObjectAddress objaddr = {
		.classId = RelationRelationId,
		.objectId = chunk_relid,
	};

	/* Drop FKs referencing the chunk so CASCADE does not drop the hypertable FK */
	ts_chunk_drop_referencing_fk_by_relid(chunk_relid);
	performDeletion(&objaddr, stmt->behavior, 0);
}

static bool
relation_should_recurse(RangeVar *rv)
{
	return rv->inh;
}

/* handle forwarding TRUNCATEs to the chunks of a hypertable */
static void
handle_truncate_hypertable(ProcessUtilityArgs *args, TruncateStmt *stmt, Hypertable *ht)
{
	/* Delete the metadata */
	ts_chunk_delete_by_hypertable_id(ht->fd.id);

	/* Drop the chunk tables */
	foreach_chunk(ht, process_truncate_chunk, stmt, true);
}

/* Check the TRUNCATE privilege, PG checks the rest after taking the lock. */
static void
truncate_relation_rangevar_callback(const RangeVar *rv, Oid relid, Oid oldrelid, void *arg)
{
	bool is_missing = false;

	if (!OidIsValid(relid))
	{
		return;
	}

	/* Like PG, reject system catalogs before locking them */
	if (!allowSystemTableMods && !IsBinaryUpgrade && IsCatalogRelationOid(relid))
	{
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("permission denied: \"%s\" is a system catalog", rv->relname)));
	}

	AclResult aclresult = pg_class_aclcheck_ext(relid, GetUserId(), ACL_TRUNCATE, &is_missing);
	if (aclresult != ACLCHECK_OK && !is_missing)
	{
		aclcheck_error(aclresult, get_relkind_objtype(get_rel_relkind(relid)), rv->relname);
	}
}

/*
 * Truncate a hypertable.
 */
static DDLResult
process_truncate(ProcessUtilityArgs *args)
{
	TruncateStmt *stmt = (TruncateStmt *) args->parsetree;
	Cache *hcache = ts_hypertable_cache_pin();
	ListCell *cell;
	List *hypertables = NIL, *mat_hypertables = NIL;
	List *relations = NIL;
	bool list_changed = false;
	MemoryContext oldctx, parsetreectx = GetMemoryChunkContext(args->parsetree);

	/* For all hypertables, we drop the now empty chunks. We also propagate the
	 * TRUNCATE call to the compressed version of the hypertable, if it exists.
	 */
	foreach (cell, stmt->relations)
	{
		RangeVar *rv = lfirst(cell);
		Oid relid;
		bool list_append = false;

		if (!rv)
		{
			continue;
		}

		/* Check privileges before taking the AccessExclusiveLock that regular
		 * TRUNCATE processing grabs below. */
		relid = RangeVarGetRelidExtended(rv,
										 AccessExclusiveLock,
										 RVR_MISSING_OK,
										 truncate_relation_rangevar_callback,
										 NULL);

		if (!OidIsValid(relid))
		{
			/* We should add invalid relations to the list to raise error on the
			 * standard_ProcessUtility when we're trying to TRUNCATE a nonexistent relation */
			list_append = true;
		}
		else
		{
			switch (get_rel_relkind(relid))
			{
				case RELKIND_VIEW:
				{
					ContinuousAgg *cagg = ts_continuous_agg_find_by_relid(relid);

					if (cagg)
					{
						Hypertable *mat_ht, *raw_ht;

						if (!relation_should_recurse(rv))
						{
							ereport(ERROR,
									(errcode(ERRCODE_WRONG_OBJECT_TYPE),
									 errmsg("cannot truncate only a continuous aggregate")));
						}

						mat_ht = ts_hypertable_get_by_id(cagg->data.mat_hypertable_id);
						Assert(mat_ht != NULL);

						/* Create list item into the same context of the list */
						oldctx = MemoryContextSwitchTo(parsetreectx);
						rv = makeRangeVar(NameStr(mat_ht->fd.schema_name),
										  NameStr(mat_ht->fd.table_name),
										  -1);
						MemoryContextSwitchTo(oldctx);

						/* Invalidate the entire continuous aggregate since it no
						 * longer has any data */
						raw_ht = ts_hypertable_get_by_id(cagg->data.raw_hypertable_id);
						Assert(raw_ht != NULL);
						if (!ts_guc_skip_cagg_invalidation)
						{
							ts_cm_functions->continuous_agg_invalidate_mat_ht(raw_ht,
																			  mat_ht,
																			  TS_TIME_NOBEGIN,
																			  TS_TIME_NOEND);
						}

						/* Additionally, this cagg's materialization hypertable could be the
						 * underlying hypertable for other caggs defined on top of it, in that case
						 * we must update the hypertable invalidation log */
						ContinuousAggHypertableStatus agg_status;

						agg_status = ts_continuous_agg_hypertable_status(mat_ht->fd.id);
						if ((agg_status & HypertableIsRawTable) && !ts_guc_skip_cagg_invalidation)
						{
							ts_cm_functions->continuous_agg_invalidate_raw_ht(mat_ht,
																			  TS_TIME_NOBEGIN,
																			  TS_TIME_NOEND);
						}

						/* mark list as changed because we'll add the materialization hypertable */
						list_changed = true;

						/* list of materialization hypertables to reset the watermark */
						mat_hypertables = lappend(mat_hypertables, mat_ht);

						/* include the materialization hypertable to the list to be handled by the
						 * proper hypertable and chunk truncate code-path later */
						hypertables = lappend(hypertables, mat_ht);
					}

					list_append = true;
					break;
				}
				case RELKIND_RELATION:
				/* TRUNCATE for foreign tables not implemented yet. This will raise an error. */
				case RELKIND_FOREIGN_TABLE:
				{
					list_append = true;

					Hypertable *ht =
						ts_hypertable_cache_get_entry(hcache, relid, CACHE_FLAG_MISSING_OK);

					if (ht)
					{
						ContinuousAggHypertableStatus agg_status;

						agg_status = ts_continuous_agg_hypertable_status(ht->fd.id);

						if ((agg_status & HypertableIsMaterialization) != 0)
						{
							ereport(ERROR,
									(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
									 errmsg("cannot TRUNCATE a hypertable underlying a continuous "
											"aggregate"),
									 errhint("TRUNCATE the continuous aggregate instead.")));
						}

						if (agg_status == HypertableIsRawTable && !ts_guc_skip_cagg_invalidation)
						{
							/* The truncation invalidates all associated continuous aggregates */
							ts_cm_functions->continuous_agg_invalidate_raw_ht(ht,
																			  TS_TIME_NOBEGIN,
																			  TS_TIME_NOEND);
						}

						if (!relation_should_recurse(rv))
						{
							ereport(ERROR,
									(errcode(ERRCODE_WRONG_OBJECT_TYPE),
									 errmsg("cannot truncate only a hypertable"),
									 errhint("Do not specify the ONLY keyword, or use truncate"
											 " only on the chunks directly.")));
						}

						hypertables = lappend(hypertables, ht);
						break;
					}

					Chunk *chunk = ts_chunk_get_by_relid(relid, false);
					if (chunk != NULL)
					{ /* this is a chunk */
						ht = ts_hypertable_cache_get_entry(hcache,
														   chunk->hypertable_relid,
														   CACHE_FLAG_NONE);

						/*
						 * Block direct TRUNCATE on frozen chunk.
						 */
						if (ts_chunk_is_frozen(chunk))
						{
							ereport(ERROR,
									(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
									 errmsg("cannot TRUNCATE frozen chunk \"%s\"",
											get_rel_name(relid)),
									 errhint("Unfreeze the chunk to TRUNCATE it.")));
						}

						Assert(ht != NULL);

						/* If the hypertable has continuous aggregates, then invalidate
						 * the truncated region. */
						if (ts_continuous_agg_hypertable_status(ht->fd.id) ==
								HypertableIsRawTable &&
							!ts_guc_skip_cagg_invalidation)
						{
							ts_continuous_agg_invalidate_chunk(ht, chunk);
						}
						/* Truncate the compressed chunk too */
						if (ts_chunk_is_compressed(chunk))
						{
							Oid compressed_relid =
								ts_relation_get_compressed_relid(chunk->fd.relid);
							if (OidIsValid(compressed_relid))
							{
								/* Create list item into the same context of the list. */
								oldctx = MemoryContextSwitchTo(parsetreectx);
								char *schema_name =
									get_namespace_name(get_rel_namespace(compressed_relid));
								char *table_name = get_rel_name(compressed_relid);
								if (table_name == NULL)
								{
									ereport(ERROR,
											(errcode(ERRCODE_UNDEFINED_TABLE),
											 errmsg("columnstore relation of chunk \"%s\" does "
													"not exist",
													get_rel_name(chunk->fd.relid))));
								}
								relations =
									lappend(relations, makeRangeVar(schema_name, table_name, -1));
								MemoryContextSwitchTo(oldctx);
								list_changed = true;
							}
						}

						/* if the chunk has statistics enabled on it then reset them */
						ts_chunk_column_stats_reset_by_chunk_id(chunk->fd.id);
					}
					break;
				}
				default:
					/*
					 * Do nothing for other relation types. This is mostly to
					 * placate the static analyzers.
					 */
					break;
			}
		}

		/* Append the relation to the list in the same parse tree memory context */
		if (list_append)
		{
			MemoryContext oldctx = MemoryContextSwitchTo(parsetreectx);
			relations = lappend(relations, rv);
			MemoryContextSwitchTo(oldctx);
		}
	}

	/* Update relations list just when changed to include only tables
	 * that hold data.
	 */
	if (list_changed)
	{
		stmt->relations = relations;
	}

	if (stmt->relations != NIL)
	{
		/* Call standard PostgreSQL handler for remaining tables */
		prev_ProcessUtility(args);
	}

	/* For all hypertables, we drop the now empty chunks */
	foreach (cell, hypertables)
	{
		Hypertable *ht = lfirst(cell);
		handle_truncate_hypertable(args, stmt, ht);
	}

	/* For all materialization hypertables, reset the watermark */
	foreach (cell, mat_hypertables)
	{
		Hypertable *mat_ht = lfirst(cell);

		Assert(mat_ht != NULL);

		/* Force update the watermark */
		bool isnull;
		int64 watermark = ts_hypertable_get_open_dim_max_value(mat_ht, 0, &isnull);
		ts_cagg_watermark_update(mat_ht, watermark, isnull, true);
	}

	ts_cache_release(&hcache);

	return DDL_DONE;
}

static void
process_drop_table_chunk(Hypertable *ht, Oid chunk_relid, void *arg)
{
	DropStmt *stmt = arg;
	ObjectAddress objaddr = {
		.classId = RelationRelationId,
		.objectId = chunk_relid,
	};

	ts_compression_settings_delete(chunk_relid);
	ts_chunk_rewrite_delete(chunk_relid, false);
	performDeletion(&objaddr, stmt->behavior, 0);

	ts_stats_chunk_evict(chunk_relid);
}

/* Block drop compressed chunks directly and drop corresponding compressed chunks if
 * cascade is on. */
static void
process_drop_chunk(ProcessUtilityArgs *args, DropStmt *stmt)
{
	ListCell *lc;
	Cache *hcache = ts_hypertable_cache_pin();

	foreach (lc, stmt->objects)
	{
		List *object = lfirst(lc);
		RangeVar *relation = makeRangeVarFromNameList(object);
		ScanTupLock slice_lock = {
			.lockmode = LockTupleExclusive,
			.waitpolicy = LockWaitBlock,
			.lockflags = TUPLE_LOCK_FLAG_FIND_LAST_VERSION,
		};
		Chunk *chunk;

		if (!relation)
		{
			continue;
		}

		Oid relid = RangeVarGetRelid(relation, NoLock, true);
		if (ts_relation_is_compressed_chunk_relation(relid))
		{
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("dropping columnstore chunks not supported"),
					 errhint("Please drop the corresponding chunk on the rowstore hypertable "
							 "instead.")));
		}

		/* Chunks are tables or foreign tables, leave other relations to PG */
		char relkind = get_rel_relkind(relid);
		if (relkind != RELKIND_RELATION && relkind != RELKIND_FOREIGN_TABLE)
		{
			continue;
		}

		ts_check_relation_owner(relid, true);
		chunk = ts_chunk_get_by_relid_locked(relid, AccessExclusiveLock, &slice_lock, false);

		if (chunk)
		{
			Hypertable *ht;
			ht = ts_hypertable_cache_get_entry(hcache, chunk->hypertable_relid, CACHE_FLAG_NONE);

			Assert(ht != NULL);

			/* If the hypertable has continuous aggregates, then invalidate
			 * the dropped region. */
			if (ts_continuous_agg_hypertable_status(ht->fd.id) == HypertableIsRawTable &&
				!ts_guc_skip_cagg_invalidation)
			{
				ts_continuous_agg_invalidate_chunk(ht, chunk);
			}
		}
	}

	ts_cache_release(&hcache);
}

/*
 * We need to drop hypertable chunks and associated compressed hypertables
 * when dropping hypertables to maintain correct semantics wrt CASCADE modifiers.
 * Also block dropping compressed hypertables directly.
 */
static DDLResult
process_drop_hypertable(ProcessUtilityArgs *args, DropStmt *stmt)
{
	Cache *hcache = ts_hypertable_cache_pin();
	ListCell *lc;
	DDLResult result = DDL_CONTINUE;

	foreach (lc, stmt->objects)
	{
		List *object = lfirst(lc);
		RangeVar *relation = makeRangeVarFromNameList(object);
		Oid relid;

		if (NULL == relation)
		{
			continue;
		}

		relid = RangeVarGetRelid(relation, NoLock, true);

		if (OidIsValid(relid))
		{
			Hypertable *ht;

			ht = ts_hypertable_cache_get_entry(hcache, relid, CACHE_FLAG_MISSING_OK);

			if (ht)
			{
				/* Check ownership and lock the hypertable before dropping chunks */
				ts_check_relation_owner(relid, true);
				LockRelationOid(relid, AccessExclusiveLock);

				/*
				 *  We need to drop hypertable chunks before the hypertable to avoid the need
				 *  to CASCADE such drops;
				 */
				foreach_chunk(ht, process_drop_table_chunk, stmt, true);
			}

			result = DDL_DONE;
		}
	}

	ts_cache_release(&hcache);

	return result;
}

/*
 *  We need to ensure that DROP INDEX uses only one hypertable per query,
 *  otherwise query string might not be reusable for execution on a
 *  data node.
 */
static void
process_drop_hypertable_index(ProcessUtilityArgs *args, DropStmt *stmt)
{
	Cache *hcache = ts_hypertable_cache_pin();
	ListCell *lc;

	foreach (lc, stmt->objects)
	{
		List *object = lfirst(lc);
		RangeVar *relation = makeRangeVarFromNameList(object);
		Oid ht_relid, index_relid;
		Hypertable *ht;

		if (NULL == relation)
		{
			continue;
		}

		index_relid = RangeVarGetRelid(relation, NoLock, true);
		if (!OidIsValid(index_relid))
		{
			continue;
		}

		ht_relid = IndexGetRelation(index_relid, true);
		if (!OidIsValid(ht_relid))
		{
			continue;
		}

		ht = ts_hypertable_cache_get_entry(hcache, ht_relid, CACHE_FLAG_MISSING_OK);
		if (ht)
		{
			List *chunk_indexes = ts_chunk_index_get_mappings(ht, index_relid);
			ListCell *lc_index;
			foreach (lc_index, chunk_indexes)
			{
				ChunkIndexMapping *mapping = lfirst(lc_index);
				Oid chunk_relid = mapping->indexoid;
				char *schema_name = get_namespace_name(get_rel_namespace(chunk_relid));
				char *index_name = get_rel_name(chunk_relid);
				stmt->objects =
					lappend(stmt->objects,
							list_make2(makeString(schema_name), makeString(index_name)));
			}
		}
	}
	ts_cache_release(&hcache);
}

/* Note that DROP TABLESPACE does not have a hook in event triggers so cannot go
 * through process_ddl_sql_drop */
static DDLResult
process_drop_tablespace(ProcessUtilityArgs *args)
{
	DropTableSpaceStmt *stmt = (DropTableSpaceStmt *) args->parsetree;
	int count = ts_tablespace_count_attached(stmt->tablespacename);

	if (count > 0)
	{
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("tablespace \"%s\" is still attached to %d hypertables",
						stmt->tablespacename,
						count),
				 errhint("Detach the tablespace from all hypertables before removing it.")));
	}

	return DDL_CONTINUE;
}

static void
process_grant_add_by_rel(GrantStmt *stmt, RangeVar *relation)
{
	stmt->objects = lappend(stmt->objects, relation);
}

/*
 * If it is a "GRANT/REVOKE ON ALL TABLES IN SCHEMA" operation then we need to check if
 * the rangevar was already added when we added all objects inside the SCHEMA
 *
 * This could get a little expensive for schemas containing a lot of objects..
 */
static void
process_grant_add_by_name(GrantStmt *stmt, bool was_schema_op, Name schema_name, Name table_name)
{
	bool already_added = false;

	if (was_schema_op)
	{
		already_added = check_table_in_rangevar_list(stmt->objects, schema_name, table_name);
	}

	if (!already_added)
	{
		process_grant_add_by_rel(stmt,
								 makeRangeVar(NameStr(*schema_name), NameStr(*table_name), -1));
	}
}

static void
process_relations_in_namespace(GrantStmt *stmt, Name schema_name, Oid namespaceId, char relkind)
{
	ScanKeyData key[2];
	Relation rel;
	TableScanDesc scan;
	HeapTuple tuple;

	ScanKeyInit(&key[0],
				Anum_pg_class_relnamespace,
				BTEqualStrategyNumber,
				F_OIDEQ,
				ObjectIdGetDatum(namespaceId));
	ScanKeyInit(&key[1],
				Anum_pg_class_relkind,
				BTEqualStrategyNumber,
				F_CHAREQ,
				CharGetDatum(relkind));

	rel = table_open(RelationRelationId, AccessShareLock);
	scan = table_beginscan_catalog(rel, 2, key);

	while ((tuple = heap_getnext(scan, ForwardScanDirection)) != NULL)
	{
		Name relname = palloc(NAMEDATALEN);
		namestrcpy(relname, NameStr(((Form_pg_class) GETSTRUCT(tuple))->relname));

		/* these are being added for the first time into this list */
		process_grant_add_by_name(stmt, false, schema_name, relname);
	}

	table_endscan(scan);
	table_close(rel, AccessShareLock);
}

/*
 * For "GRANT ALL ON ALL TABLES IN SCHEMA" GrantStmt, the targtype field is ACL_TARGET_ALL_IN_SCHEMA
 * whereas in regular "GRANT ON TABLE table_name", the targtype field is ACL_TARGET_OBJECT. In the
 * latter case the objects list contains a list of relation range vars whereas in the former it is
 * the list of schema names.
 *
 * To make things work we change the targtype field from ACL_TARGET_ALL_IN_SCHEMA to
 * ACL_TARGET_OBJECT and then create a new list of rangevars of all relation type entities in it and
 * assign it to the "stmt->objects" field.
 *
 */
static void
process_grant_add_by_schema(GrantStmt *stmt)
{
	ListCell *cell;
	List *nspnames = stmt->objects;

	/*
	 * We will be adding rangevars to the "stmt->objects" field in the loop below. So
	 * we track the nspnames separately above and NIL out the objects list
	 */
	stmt->objects = NIL;
	foreach (cell, nspnames)
	{
		char *nspname = strVal(lfirst(cell));
		Oid namespaceId = LookupExplicitNamespace(nspname, false);
		Name schema;

		schema = (Name) palloc(NAMEDATALEN);

		namestrcpy(schema, nspname);

		/* Inspired from objectsInSchemaToOids PG function */
		process_relations_in_namespace(stmt, schema, namespaceId, RELKIND_RELATION);
		process_relations_in_namespace(stmt, schema, namespaceId, RELKIND_VIEW);
		process_relations_in_namespace(stmt, schema, namespaceId, RELKIND_MATVIEW);
		process_relations_in_namespace(stmt, schema, namespaceId, RELKIND_FOREIGN_TABLE);
		process_relations_in_namespace(stmt, schema, namespaceId, RELKIND_PARTITIONED_TABLE);
	}

	/* change targtype to ACL_TARGET_OBJECT now */
	stmt->targtype = ACL_TARGET_OBJECT;
}

/*
 * Handle GRANT / REVOKE.
 *
 * A revoke is a GrantStmt with 'is_grant' set to false.
 */
static DDLResult
process_grant_and_revoke(ProcessUtilityArgs *args)
{
	GrantStmt *stmt = (GrantStmt *) args->parsetree;
	DDLResult result = DDL_CONTINUE;

	/* We let the calling function handle anything that is not
	 * ACL_TARGET_OBJECT or ACL_TARGET_ALL_IN_SCHEMA */
	if (stmt->targtype != ACL_TARGET_OBJECT && stmt->targtype != ACL_TARGET_ALL_IN_SCHEMA)
	{
		return DDL_CONTINUE;
	}

	switch (stmt->objtype)
	{
		case OBJECT_TABLESPACE:
			/*
			 * If we are granting on a tablespace, we need to apply the REVOKE
			 * first to be able to check remaining permissions.
			 */
			prev_ProcessUtility(args);
			ts_tablespace_validate_revoke(stmt);
			result = DDL_DONE;
			break;

		case OBJECT_TABLE:
			/*
			 * Collect the hypertables in the grant statement. We only need to
			 * consider those when sending grants to other data nodes.
			 */
			{
				Cache *hcache;
				ListCell *cell;
				List *saved_schema_objects = NIL;
				bool was_schema_op = false;

				/*
				 * If it's a GRANT/REVOKE ALL IN SCHEMA then we need to collect all
				 * objects in this schema and convert this into an ACL_TARGET_OBJECT
				 * entry with its objects field pointing to rangevars
				 */
				if (stmt->targtype == ACL_TARGET_ALL_IN_SCHEMA)
				{
					saved_schema_objects = stmt->objects;
					process_grant_add_by_schema(stmt);
					was_schema_op = true;
				}

				hcache = ts_hypertable_cache_pin();
				/* First process all continuous aggregates in the list and add
				 * the associated hypertables and views to the list of objects
				 * to process */
				foreach (cell, stmt->objects)
				{
					RangeVar *relation = lfirst_node(RangeVar, cell);
					ContinuousAgg *const cagg = ts_continuous_agg_find_by_rv(relation);
					if (cagg)
					{
						Hypertable *mat_hypertable =
							ts_hypertable_get_by_id(cagg->data.mat_hypertable_id);
						process_grant_add_by_name(stmt,
												  was_schema_op,
												  &mat_hypertable->fd.schema_name,
												  &mat_hypertable->fd.table_name);
						process_grant_add_by_name(stmt,
												  was_schema_op,
												  &cagg->data.direct_view_schema,
												  &cagg->data.direct_view_name);
						process_grant_add_by_name(stmt,
												  was_schema_op,
												  &cagg->data.partial_view_schema,
												  &cagg->data.partial_view_name);
					}
				}

				/* Process all hypertables, including those added in the loop above */
				foreach (cell, stmt->objects)
				{
					RangeVar *relation = lfirst_node(RangeVar, cell);
					Hypertable *ht = ts_hypertable_cache_get_entry_rv(hcache, relation);

					if (ht)
					{
						foreach_chunk(ht, add_chunk_oid, args, true);
					}
				}

				ts_cache_release(&hcache);

				result = DDL_DONE;
				if (stmt->objects != NIL)
				{
					prev_ProcessUtility(args);
				}

				/* Restore ALL IN SCHEMA command type and it's objects */
				if (was_schema_op)
				{
					stmt->targtype = ACL_TARGET_ALL_IN_SCHEMA;
					stmt->objects = saved_schema_objects;
				}

				break;
			}
		default:
			break;
	}

	return result;
}

static DDLResult
process_grant_and_revoke_role(ProcessUtilityArgs *args)
{
	GrantRoleStmt *stmt = (GrantRoleStmt *) args->parsetree;

	/*
	 * Need to apply the REVOKE first to be able to check remaining
	 * permissions
	 */
	prev_ProcessUtility(args);

	/* We only care about revokes and setting privileges on a specific object */
	if (stmt->is_grant)
	{
		return DDL_DONE;
	}

	ts_tablespace_validate_revoke_role(stmt);

	return DDL_DONE;
}

static void
process_drop_view_start(ProcessUtilityArgs *args, DropStmt *stmt)
{
	ListCell *cell;
	foreach (cell, stmt->objects)
	{
		List *const object = lfirst(cell);
		RangeVar *const rv = makeRangeVarFromNameList(object);
		ContinuousAgg *const cagg = ts_continuous_agg_find_by_rv(rv);

		if (cagg)
		{
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("cannot drop continuous aggregate using DROP VIEW"),
					 errhint("Use DROP MATERIALIZED VIEW to drop a continuous aggregate.")));
		}
	}
}

static void
process_drop_continuous_aggregates(ProcessUtilityArgs *args, DropStmt *stmt)
{
	ListCell *lc;
	int caggs_count = 0;

	foreach (lc, stmt->objects)
	{
		List *const object = lfirst(lc);
		RangeVar *const rv = makeRangeVarFromNameList(object);
		ContinuousAgg *const cagg = ts_continuous_agg_find_by_rv(rv);

		if (cagg)
		{
			/* Check ownership up front so the error refers to the continuous
			 * aggregate rather than the underlying view, which is what PG's own
			 * ownership check below would report after we rewrite the drop into
			 * a DROP VIEW. */
			ts_cagg_permissions_check(cagg->relid, GetUserId());

			/* If there is at least one cagg, the drop should be treated as a
			 * DROP VIEW. */
			stmt->removeType = OBJECT_VIEW;
			++caggs_count;
		}
	}

	/* We check that there were only continuous aggregates or that there were
	   no continuous aggregates. Otherwise, we have a mixture of tables and
	   views and are looking for views only.*/
	if (caggs_count > 0 && caggs_count < list_length(stmt->objects))
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("mixing continuous aggregates and other objects not allowed"),
				 errhint("Drop continuous aggregates and other objects in separate statements.")));
	}
}

static bool
fetch_role_info(RoleSpec *rolespec, Oid *roleid)
{
	/* Special role specifiers should not be present when dropping a role,
	 * but if they are, we just ignore them */
	if (rolespec->roletype != ROLESPEC_CSTRING)
	{
		return false;
	}

	/* Fetch the heap tuple from system table. If heaptuple is not valid it
	 * means we did not find a role. We ignore it since the real execution
	 * will handle this. */
	HeapTuple tuple = SearchSysCache1(AUTHNAME, PointerGetDatum(rolespec->rolename));
	if (!HeapTupleIsValid(tuple))
	{
		return false;
	}

	Form_pg_authid roleform = (Form_pg_authid) GETSTRUCT(tuple);
	*roleid = roleform->oid;
	ReleaseSysCache(tuple);
	return true;
}

static DDLResult
process_drop_role(ProcessUtilityArgs *args)
{
	DropRoleStmt *stmt = (DropRoleStmt *) args->parsetree;
	ListCell *cell;
	foreach (cell, stmt->roles)
	{
		RoleSpec *rolespec = lfirst(cell);
		Oid roleid;

		if (!fetch_role_info(rolespec, &roleid))
		{
			continue;
		}

		ScanIterator iterator =
			ts_scan_iterator_create(BGW_JOB, AccessShareLock, CurrentMemoryContext);
		ts_scanner_foreach(&iterator)
		{
			bool isnull;
			TupleInfo *ti = ts_scan_iterator_tuple_info(&iterator);
			Datum value = slot_getattr(ti->slot, Anum_bgw_job_owner, &isnull);
			if (!isnull && DatumGetObjectId(value) == roleid)
			{
				Datum value = slot_getattr(ti->slot, Anum_bgw_job_id, &isnull);
				Ensure(!isnull, "job id was null");
				ereport(ERROR,
						(errcode(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
						 errmsg("role \"%s\" cannot be dropped because some objects depend on it",
								rolespec->rolename),
						 errdetail("owner of job %d", DatumGetInt32(value))));
			}
		}
	}
	return DDL_CONTINUE;
}

static DDLResult
process_drop_start(ProcessUtilityArgs *args)
{
	DropStmt *stmt = (DropStmt *) args->parsetree;

	switch (stmt->removeType)
	{
		case OBJECT_TABLE:
			process_drop_hypertable(args, stmt);
			TS_FALLTHROUGH;
		case OBJECT_FOREIGN_TABLE:
			/* Chunks can be either normal tables, or foreign tables in the case of a tiered
			 * hypertable */
			process_drop_chunk(args, stmt);
			break;
		case OBJECT_INDEX:
			process_drop_hypertable_index(args, stmt);
			break;
		case OBJECT_MATVIEW:
			process_drop_continuous_aggregates(args, stmt);
			break;
		case OBJECT_VIEW:
			process_drop_view_start(args, stmt);
			break;
		case OBJECT_PROCEDURE:
		case OBJECT_FUNCTION:
		case OBJECT_ROUTINE:
			process_drop_procedure_start(stmt);
			break;
		case OBJECT_SCHEMA:
			process_drop_schema_start(stmt);
			break;
		default:
			break;
	}

	return DDL_CONTINUE;
}

static void
reindex_chunk(Hypertable *ht, Oid chunk_relid, void *arg)
{
	ProcessUtilityArgs *args = arg;
	ReindexStmt *stmt = (ReindexStmt *) args->parsetree;

	switch (stmt->kind)
	{
		case REINDEX_OBJECT_TABLE:
		{
			char *relname = get_rel_name(chunk_relid);
			char *schemaname = get_namespace_name(get_rel_namespace(chunk_relid));

			/* Chunk was dropped concurrently */
			if (relname == NULL || schemaname == NULL)
			{
				break;
			}

			stmt->relation->relname = relname;
			stmt->relation->schemaname = schemaname;
			ExecReindex(NULL, stmt, false);
		}
		break;
		case REINDEX_OBJECT_INDEX:
			/* Not supported, a.t.m. See note in process_reindex(). */
			break;
		default:
			break;
	}
}

/*
 * Reindex a hypertable and all its chunks. Currently works only for REINDEX
 * TABLE.
 */
static DDLResult
process_reindex(ProcessUtilityArgs *args)
{
	ReindexStmt *stmt = (ReindexStmt *) args->parsetree;
	Oid relid;
	Cache *hcache;
	Hypertable *ht;
	DDLResult result = DDL_CONTINUE;

	if (NULL == stmt->relation)
	{
		/* Not a case we are interested in */
		return DDL_CONTINUE;
	}

	relid = RangeVarGetRelid(stmt->relation, NoLock, true);

	if (!OidIsValid(relid))
	{
		return DDL_CONTINUE;
	}

	hcache = ts_hypertable_cache_pin();

	switch (stmt->kind)
	{
		case REINDEX_OBJECT_TABLE:
			ht = ts_hypertable_cache_get_entry(hcache, relid, CACHE_FLAG_MISSING_OK);

			if (ht)
			{
				PreventCommandDuringRecovery("REINDEX");
				ts_hypertable_permissions_check_by_id(ht->fd.id);
				if (get_reindex_options(stmt) & REINDEXOPT_CONCURRENTLY)
				{
					ereport(ERROR,
							(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							 errmsg("concurrent index creation on hypertables is not supported")));
				}

				foreach_chunk(ht, reindex_chunk, args, true);
				result = DDL_DONE;
			}
			break;

		case REINDEX_OBJECT_INDEX:
			ht = ts_hypertable_cache_get_entry(hcache,
											   IndexGetRelation(relid, true),
											   CACHE_FLAG_MISSING_OK);

			if (NULL != ht)
			{
				ts_hypertable_permissions_check_by_id(ht->fd.id);

				/*
				 * Recursing to chunks is currently not supported. Need to
				 * look up all chunk indexes that corresponds to the
				 * hypertable's index.
				 */
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("reindexing of a specific index on a hypertable is unsupported"),
						 errhint(
							 "As a workaround, it is possible to run REINDEX TABLE to reindex all "
							 "indexes on a hypertable, including all indexes on chunks.")));
			}
			break;
		default:
			break;
	}

	ts_cache_release(&hcache);

	return result;
}

static void
process_rename_view(Oid relid, RenameStmt *stmt)
{
	char *schema = get_namespace_name(get_rel_namespace(relid));
	char *name = get_rel_name(relid);

	/* For a continuous aggregate, check ownership up front so the error refers
	 * to the continuous aggregate rather than the underlying view, which is
	 * what PG's own ownership check would report once the rename is dispatched
	 * as a view rename. */
	if (ts_continuous_agg_find_by_relid(relid) != NULL)
	{
		ts_cagg_permissions_check(relid, GetUserId());
	}

	ts_continuous_agg_rename_view(schema, name, schema, stmt->newname, &stmt->renameType);
}

/*
 * Rename a hypertable or continuous aggregate.
 */
static void
process_rename_table(ProcessUtilityArgs *args, Cache *hcache, Oid relid, RenameStmt *stmt)
{
	Hypertable *ht = ts_hypertable_cache_get_entry(hcache, relid, CACHE_FLAG_MISSING_OK);

	if (ht)
	{
		ts_hypertable_set_name(ht, stmt->newname);
	}
	else
	{
		ContinuousAgg *cagg = ts_continuous_agg_find_by_relid(relid);

		if (cagg)
		{
			stmt->renameType = OBJECT_MATVIEW;
			process_rename_view(relid, stmt);
		}
		else if (get_rel_relkind(relid) == RELKIND_VIEW)
		{
			/* Track partial and direct views renamed with ALTER TABLE or ALTER INDEX */
			process_rename_view(relid, stmt);
		}
	}
}

static DDLResult
process_rename_column(ProcessUtilityArgs *args, Cache *hcache, Oid relid, RenameStmt *stmt)
{
	Hypertable *ht = ts_hypertable_cache_get_entry(hcache, relid, CACHE_FLAG_MISSING_OK);
	Dimension *dim;
	bool is_cagg = false;

	if (ht && is_granular_refresh_tracking_column(ht, stmt->subname))
	{
		ereport(ERROR,
				(errcode(ERRCODE_TS_OPERATION_NOT_SUPPORTED),
				 errmsg("cannot rename column \"%s\" used to set up granular refresh",
						stmt->subname),
				 errdetail("Granular refresh on hypertable \"%s\" tracks changes using this "
						   "column.",
						   get_rel_name(relid))));
	}

	if (!ht)
	{
		Chunk *chunk = ts_chunk_get_by_relid(relid, false);

		if (chunk || ts_relation_is_compressed_chunk_relation(relid))
		{
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("cannot rename column \"%s\" of hypertable chunk \"%s\"",
							stmt->subname,
							get_rel_name(relid)),
					 errhint("Rename the hypertable column instead.")));
		}

		/* This was not a hypertable and not a chunk, but it could be a
		 * continuous aggregate.
		 *
		 * If this is a continuous aggregate, the rename should be done on the
		 * materialized table. Since the partial view and the direct view are
		 * not referencing the materialized table, we need to handle it here,
		 * and in addition, the dimension table contains the column name, we
		 * need to update the name there. */
		ContinuousAgg *cagg = ts_continuous_agg_find_by_relid(relid);
		if (cagg)
		{
			is_cagg = true;

			/* Check ownership up front so the error refers to the continuous
			 * aggregate rather than one of the internal views, which is what
			 * the ExecRenameStmt calls below would otherwise report. */
			ts_cagg_permissions_check(relid, GetUserId());

			/* Block renaming granular refresh column */
			Hypertable *raw_ht = ts_hypertable_get_by_id(cagg->data.raw_hypertable_id);
			if (raw_ht && is_granular_refresh_tracking_column(raw_ht, stmt->subname))
			{
				ereport(ERROR,
						(errcode(ERRCODE_TS_OPERATION_NOT_SUPPORTED),
						 errmsg("cannot rename column \"%s\" used to set up granular refresh",
								stmt->subname),
						 errdetail("Renaming the timescaledb.cagg_granular_refresh_column is not "
								   "supported.")));
			}

			RenameStmt *direct_view_stmt = castNode(RenameStmt, copyObject(stmt));
			direct_view_stmt->relation = makeRangeVar(NameStr(cagg->data.direct_view_schema),
													  NameStr(cagg->data.direct_view_name),
													  -1);
			ExecRenameStmt(direct_view_stmt);

			RenameStmt *partial_view_stmt = castNode(RenameStmt, copyObject(stmt));
			partial_view_stmt->relation = makeRangeVar(NameStr(cagg->data.partial_view_schema),
													   NameStr(cagg->data.partial_view_name),
													   -1);
			ExecRenameStmt(partial_view_stmt);

			/* Fetch the main table and it's relid and use that for the
			 * processing below. This is necessary to rebuild the view based
			 * on the table with the renamed columns. */
			ht = ts_hypertable_get_by_id(cagg->data.mat_hypertable_id);
			relid = ht->main_table_relid;

			RenameStmt *mat_hypertable_stmt = castNode(RenameStmt, copyObject(stmt));
			mat_hypertable_stmt->relation =
				makeRangeVar(NameStr(ht->fd.schema_name), NameStr(ht->fd.table_name), -1);
			ExecRenameStmt(mat_hypertable_stmt);

			/*
			 * Also rename the user view column now so that
			 * cagg_rename_view_columns() can update stored query trees for
			 * all views (including the user view) in a single pass. We
			 * return DDL_DONE below to skip PostgreSQL's standard rename
			 * which would otherwise fail on the already-renamed column.
			 * We need CommandCounterIncrement here so that
			 * cagg_rename_view_columns() sees the new column names when it
			 * opens the relations and reads their TupleDescs.
			 */
			ExecRenameStmt(stmt);
			CommandCounterIncrement();
		}
	}
	else
	{
		/* Block renaming columns on the materialization table of a continuous
		 * agg, but only if this was an explicit request for rename on a
		 * materialization table. */
		if ((ts_continuous_agg_hypertable_status(ht->fd.id) & HypertableIsMaterialization) != 0)
		{
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("renaming columns on materialization tables is not supported"),
					 errdetail("Column \"%s\" in materialization table \"%s\".",
							   stmt->subname,
							   get_rel_name(relid)),
					 errhint("Rename the column on the continuous aggregate instead.")));
		}
	}

	/*
	 * If there were a hypertable or a continuous aggregate, we need to rename
	 * the dimension that we used as well as rebuilding the view. Otherwise,
	 * we don't do anything.
	 *
	 * We also need to check if column statistics have been enabled on this
	 * column.
	 * */
	if (ht)
	{
		/* The column rename needs to be processed before the compression settings updated
		 * because the composite bloom filter renaming need to have the old column names
		 * and this comes from the compression settings.
		 */
		if (ts_cm_functions->process_rename_cmd)
		{
			ts_cm_functions->process_rename_cmd(relid, hcache, stmt);
		}

		/* The compression settings update can only proceed after the columns are renamed */
		ts_compression_settings_rename_column_cascade(ht->main_table_relid,
													  stmt->subname,
													  stmt->newname);
		dim = ts_hyperspace_get_mutable_dimension_by_name(ht->space,
														  DIMENSION_TYPE_ANY,
														  stmt->subname);

		if (dim)
		{
			ts_dimension_set_name(dim, stmt->newname);
		}

		Form_chunk_column_stats form =
			ts_chunk_column_stats_lookup(ht->fd.id, INVALID_CHUNK_ID, stmt->subname);
		if (form != NULL)
		{
			ts_chunk_column_stats_set_name(form, stmt->newname);

			/* refresh the ht entry to accommodate this rename */
			if (ht->range_space)
			{
				pfree(ht->range_space);
			}
			ht->range_space = ts_chunk_column_stats_range_space_scan(ht->fd.id,
																	 ht->main_table_relid,
																	 ts_cache_memory_ctx(hcache));
		}
	}

	/*
	 * For continuous aggregates we renamed the user view column above via
	 * ExecRenameStmt, so tell the caller to skip PostgreSQL's standard
	 * rename which would fail on the already-renamed column.
	 */
	return is_cagg ? DDL_DONE : DDL_CONTINUE;
}

static void
process_rename_index(ProcessUtilityArgs *args, Cache *hcache, Oid relid, RenameStmt *stmt)
{
	Oid tablerelid = IndexGetRelation(relid, true);
	Hypertable *ht;

	if (!OidIsValid(tablerelid))
	{
		return;
	}

	ht = ts_hypertable_cache_get_entry(hcache, tablerelid, CACHE_FLAG_MISSING_OK);
	if (ht)
	{
		ts_chunk_index_rename(ht, relid, stmt->newname);
	}
}

/* Visit all internal catalog tables with a schema column to check for applicable rename */
static void
process_rename_schema(RenameStmt *stmt)
{
	int i = 0;

	/* Block any renames of our internal schemas */
	for (i = 0; i < NUM_TIMESCALEDB_SCHEMAS; i++)
	{
		if (strncmp(stmt->subname, ts_extension_schema_names[i], NAMEDATALEN) == 0)
		{
			ereport(ERROR,
					(errcode(ERRCODE_TS_OPERATION_NOT_SUPPORTED),
					 errmsg("cannot rename schemas used by the TimescaleDB extension")));
			return;
		}
	}

	ts_bgw_job_rename_schema_name(stmt->subname, stmt->newname);
	ts_dimensions_rename_schema_name(stmt->subname, stmt->newname);
	ts_hypertables_rename_schema_name(stmt->subname, stmt->newname);
	ts_continuous_agg_rename_schema_name(stmt->subname, stmt->newname);
}

static void
process_rename_procedure(ProcessUtilityArgs *args)
{
	RenameStmt *stmt = (RenameStmt *) args->parsetree;
	Relation relation;
	ObjectAddress address =
		get_object_address(stmt->renameType, stmt->object, &relation, AccessExclusiveLock, false);
	ts_bgw_job_rename_proc(address, NULL, stmt->newname);
}

static void
rename_hypertable_constraint(Hypertable *ht, Oid chunk_relid, void *arg)
{
	RenameStmt *stmt = (RenameStmt *) arg;
	Chunk *chunk = ts_chunk_get_by_relid(chunk_relid, true);
	RangeVar *chunk_rel =
		makeRangeVar(ts_chunk_get_schema_name(chunk), ts_chunk_get_table_name(chunk), 0);
	char old_chunk_name[NAMEDATALEN];
	char new_chunk_name[NAMEDATALEN];
	Oid chunk_con_oid;

	/* Unmanaged FKs and constraint triggers share the parent's name on the
	 * chunk; PG handles CHECK and managed (conparentid) constraints through
	 * inheritance. */
	chunk_con_oid = get_relation_constraint_oid(chunk_relid, stmt->subname, true);
	if (OidIsValid(chunk_con_oid))
	{
		HeapTuple tup = SearchSysCache1(CONSTROID, ObjectIdGetDatum(chunk_con_oid));
		bool chunk_inherits_parent_name = false;

		if (HeapTupleIsValid(tup))
		{
			Form_pg_constraint con = (Form_pg_constraint) GETSTRUCT(tup);

			chunk_inherits_parent_name =
				(con->contype == CONSTRAINT_TRIGGER) ||
				(con->contype == CONSTRAINT_FOREIGN && !OidIsValid(con->conparentid));
			ReleaseSysCache(tup);
		}

		if (chunk_inherits_parent_name && strcmp(stmt->subname, stmt->newname) != 0)
		{
			RenameStmt rename = {
				.type = T_RenameStmt,
				.renameType = OBJECT_TABCONSTRAINT,
				.relation = chunk_rel,
				.subname = stmt->subname,
				.newname = stmt->newname,
			};
			RenameConstraint(&rename);
			return;
		}
	}

	/* Unique/PK/exclusion constraints on chunks use the deterministic "<chunk_id>_<parent>" form;
	 * rename both sides in lockstep. */
	ts_chunk_constraint_choose_name(old_chunk_name, chunk->fd.id, stmt->subname);
	ts_chunk_constraint_choose_name(new_chunk_name, chunk->fd.id, stmt->newname);

	if (strcmp(old_chunk_name, new_chunk_name) == 0)
	{
		return;
	}

	chunk_con_oid = get_relation_constraint_oid(chunk_relid, old_chunk_name, true);
	if (OidIsValid(chunk_con_oid))
	{
		RenameStmt rename = {
			.type = T_RenameStmt,
			.renameType = OBJECT_TABCONSTRAINT,
			.relation = chunk_rel,
			.subname = old_chunk_name,
			.newname = new_chunk_name,
		};
		RenameConstraint(&rename);
	}
}

static void
alter_hypertable_constraint(Hypertable *ht, Oid chunk_relid, void *arg)
{
	AlterTableCmd *cmd = (AlterTableCmd *) arg;
	char *hypertable_constraint_name;

#if PG18_LT
	Constraint *cmd_constraint;
	Assert(IsA(cmd->def, Constraint));
	cmd_constraint = (Constraint *) cmd->def;
#else
	/* PG18 adds ATAlterConstraint struct which is used
	 * instead of Constraint struct
	 *
	 * https://github.com/postgres/postgres/commit/80d7f990
	 */
	ATAlterConstraint *cmd_constraint;
	Assert(IsA(cmd->def, ATAlterConstraint));
	cmd_constraint = (ATAlterConstraint *) cmd->def;
#endif

	hypertable_constraint_name = cmd_constraint->conname;

	cmd_constraint->conname =
		ts_chunk_constraint_get_name_from_hypertable_constraint(chunk_relid,
																hypertable_constraint_name);

	if (cmd_constraint->conname != NULL)
	{
		ts_alter_table_with_event_trigger(chunk_relid, NULL, list_make1(cmd), false);
	}
	else
	{
		elog(DEBUG1,
			 "skipping ALTER CONSTRAINT \"%s\" on chunk \"%s\": no matching constraint",
			 hypertable_constraint_name,
			 get_rel_name(chunk_relid));
	}

	/* Restore for next iteration */
	cmd_constraint->conname = hypertable_constraint_name;
}

static void
validate_hypertable_constraint(Hypertable *ht, Oid chunk_relid, void *arg)
{
	AlterTableCmd *cmd = (AlterTableCmd *) arg;
	AlterTableCmd *chunk_cmd = copyObject(cmd);

	chunk_cmd->name =
		ts_chunk_constraint_get_name_from_hypertable_constraint(chunk_relid, cmd->name);

	if (chunk_cmd->name == NULL)
	{
		return;
	}

	/* do not pass down the VALIDATE RECURSE subtype */
	chunk_cmd->subtype = AT_ValidateConstraint;
	ts_alter_table_with_event_trigger(chunk_relid, NULL, list_make1(chunk_cmd), false);
}

static void
rename_hypertable_trigger(Hypertable *ht, Oid chunk_relid, void *arg)
{
	RenameStmt *stmt = copyObject(castNode(RenameStmt, arg));
	Chunk *chunk = ts_chunk_get_by_relid(chunk_relid, true);

	stmt->relation =
		makeRangeVar(ts_chunk_get_schema_name(chunk), ts_chunk_get_table_name(chunk), 0);
	renametrig(stmt);
}

static void
process_rename_constraint_or_trigger(ProcessUtilityArgs *args, Cache *hcache, Oid relid,
									 RenameStmt *stmt)
{
	Hypertable *ht;

	ht = ts_hypertable_cache_get_entry(hcache, relid, CACHE_FLAG_MISSING_OK);

	Assert(stmt->relation != NULL);

	if (NULL != ht)
	{
		relation_not_only(stmt->relation);

		if (stmt->renameType == OBJECT_TABCONSTRAINT)
		{
			foreach_chunk(ht, rename_hypertable_constraint, stmt, false);
		}
		else if (stmt->renameType == OBJECT_TRIGGER)
		{
			foreach_chunk(ht, rename_hypertable_trigger, stmt, false);
		}
	}
	else if (stmt->renameType == OBJECT_TABCONSTRAINT)
	{
		Chunk *chunk = ts_chunk_get_by_relid(relid, false);

		if (NULL != chunk)
		{
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("renaming constraints on chunks is not supported")));
		}
	}
}

/*
 * Block ALTER TYPE attribute changes that would reach a hypertable, chunk or
 * columnstore relation through a typed table of the composite type.
 */
static void
check_alter_composite_type_allowed(Oid type_relid)
{
	/* PostgreSQL reports a missing type or a non-owner itself */
	if (!OidIsValid(type_relid) || get_rel_relkind(type_relid) != RELKIND_COMPOSITE_TYPE ||
		!object_ownercheck(RelationRelationId, type_relid, GetUserId()))
	{
		return;
	}

	/* Take the locks PostgreSQL takes so concurrent changes are visible */
	LockRelationOid(type_relid, AccessExclusiveLock);

	Oid typid = get_rel_type_id(type_relid);
	ScanKeyData key;
	List *typed_relids = NIL;
	ListCell *lc;

	Relation classrel = table_open(RelationRelationId, AccessShareLock);
	ScanKeyInit(&key,
				Anum_pg_class_reloftype,
				BTEqualStrategyNumber,
				F_OIDEQ,
				ObjectIdGetDatum(typid));
	SysScanDesc scan = systable_beginscan(classrel, InvalidOid, false, NULL, 1, &key);
	HeapTuple tuple;
	while (HeapTupleIsValid(tuple = systable_getnext(scan)))
	{
		typed_relids = lappend_oid(typed_relids, ((Form_pg_class) GETSTRUCT(tuple))->oid);
	}
	systable_endscan(scan);
	table_close(classrel, AccessShareLock);

	foreach (lc, typed_relids)
	{
		LockRelationOid(lfirst_oid(lc), AccessExclusiveLock);
		List *relids = find_all_inheritors(lfirst_oid(lc), AccessExclusiveLock, NULL);
		ListCell *lc2;

		foreach (lc2, relids)
		{
			Oid relid = lfirst_oid(lc2);

			if (ts_is_hypertable(relid) || ts_chunk_get_hypertable_id_by_reloid(relid) != 0 ||
				ts_relation_is_compressed_chunk_relation(relid))
			{
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("cannot alter type \"%s\" because it is the type of a "
								"hypertable relation",
								format_type_be(typid)),
						 errdetail("Relation \"%s\" depends on the type.", get_rel_name(relid))));
			}
		}
	}
}

static DDLResult
process_rename(ProcessUtilityArgs *args)
{
	RenameStmt *stmt = (RenameStmt *) args->parsetree;
	Oid relid = InvalidOid;
	Cache *hcache;

	/* Only get the relid if it exists for this stmt */
	if (NULL != stmt->relation)
	{
		relid = RangeVarGetRelid(stmt->relation, NoLock, true);

		/* Lock before checking so the checks see the committed catalog state */
		if (OidIsValid(relid) &&
			(stmt->renameType == OBJECT_COLUMN || stmt->renameType == OBJECT_ATTRIBUTE) &&
			object_ownercheck(RelationRelationId, relid, GetUserId()))
		{
			relid = RangeVarGetRelidExtended(stmt->relation,
											 AccessExclusiveLock,
											 RVR_MISSING_OK,
											 RangeVarCallbackOwnsRelation,
											 NULL);
		}

		if (!OidIsValid(relid))
		{
			return DDL_CONTINUE;
		}
	}

	hcache = ts_hypertable_cache_pin();

	DDLResult result = DDL_CONTINUE;

	switch (stmt->renameType)
	{
		case OBJECT_TABLE:
			process_rename_table(args, hcache, relid, stmt);
			break;
		case OBJECT_ATTRIBUTE:
			if (stmt->behavior == DROP_CASCADE)
			{
				check_alter_composite_type_allowed(relid);
			}
			TS_FALLTHROUGH;
		case OBJECT_COLUMN:
			result = process_rename_column(args, hcache, relid, stmt);
			break;
		case OBJECT_INDEX:
			/* ALTER INDEX ... RENAME also accepts tables and views */
			if (get_rel_relkind(relid) != RELKIND_INDEX &&
				get_rel_relkind(relid) != RELKIND_PARTITIONED_INDEX)
			{
				process_rename_table(args, hcache, relid, stmt);
			}
			else
			{
				process_rename_index(args, hcache, relid, stmt);
			}
			break;
		case OBJECT_TABCONSTRAINT:
		case OBJECT_TRIGGER:
			process_rename_constraint_or_trigger(args, hcache, relid, stmt);
			break;
		case OBJECT_MATVIEW:
		case OBJECT_VIEW:
			process_rename_view(relid, stmt);
			break;
		case OBJECT_SCHEMA:
			process_rename_schema(stmt);
			break;
		case OBJECT_PROCEDURE:
		case OBJECT_FUNCTION:
		case OBJECT_ROUTINE:
			process_rename_procedure(args);
			break;
		default:
			break;
	}

	ts_cache_release(&hcache);
	return result;
}

static void
process_altertable_change_owner_chunk(Hypertable *ht, Oid chunk_relid, void *arg)
{
	AlterTableCmd *cmd = arg;
	Oid roleid = get_rolespec_oid(cmd->newowner, false);

	ATExecChangeOwner(chunk_relid, roleid, false, AccessExclusiveLock);
}

static void
process_altertable_change_owner_bgw_jobs(int32 hypertable_id, Oid newrole_oid)
{
	ScanIterator iterator =
		ts_scan_iterator_create(BGW_JOB, RowExclusiveLock, CurrentMemoryContext);
	ts_scanner_foreach(&iterator)
	{
		bool should_free, isnull;
		TupleInfo *ti = ts_scan_iterator_tuple_info(&iterator);
		Datum htid = slot_getattr(ti->slot, Anum_bgw_job_hypertable_id, &isnull);
		if (isnull || DatumGetInt32(htid) != hypertable_id)
		{
			continue;
		}

		/* Only policy jobs follow the hypertable owner, user-defined jobs keep theirs */
		Datum proc_schema = slot_getattr(ti->slot, Anum_bgw_job_proc_schema, &isnull);
		if (!isnull && namestrcmp(DatumGetName(proc_schema), FUNCTIONS_SCHEMA_NAME) == 0)
		{
			HeapTuple tuple = ts_scanner_fetch_heap_tuple(ti, false, &should_free);
			ts_bgw_job_update_owner(ti->scanrel, tuple, ts_scanner_get_tupledesc(ti), newrole_oid);
			if (should_free)
			{
				heap_freetuple(tuple);
			}
			continue;
		}

		Datum owner = slot_getattr(ti->slot, Anum_bgw_job_owner, &isnull);
		if (!isnull && DatumGetObjectId(owner) != newrole_oid)
		{
			Datum job_id = slot_getattr(ti->slot, Anum_bgw_job_id, &isnull);
			ereport(WARNING,
					(errmsg("owner of job %d not changed", DatumGetInt32(job_id)),
					 errdetail("Only policy jobs follow the hypertable owner."),
					 errhint("Use REASSIGN OWNED or recreate the job to change its owner.")));
		}
	}
}

static void
process_altertable_change_owner(Hypertable *ht, AlterTableCmd *cmd)
{
	Oid newrole_oid = get_rolespec_oid(cmd->newowner, false);

	Assert(IsA(cmd->newowner, RoleSpec));

	process_altertable_change_owner_bgw_jobs(ht->fd.id, newrole_oid);
	foreach_chunk(ht, process_altertable_change_owner_chunk, cmd, true);
}

typedef struct ChunkConstraintInfo
{
	const AlterTableCmd *cmd;
	const char *constraint_name;
	Oid hypertable_constraint_oid;
	const char *check_expr_deparsed;
} ChunkConstraintInfo;

/*
 * Unique constraints are validated by postgres during creation
 * but the postgres process does not cover data present in compressed
 * chunks or data split between compressed and uncompressed chunks.
 * When adding unique constraints to chunks with compressed data we
 * have to check for constraint violation ourself.
 *
 * The expressions and the predicate in the statement reference the columns of
 * stmt_relid, which is either the hypertable or the chunk itself.
 */
static void
validate_index_constraints(Chunk *chunk, const IndexStmt *stmt, Oid stmt_relid)
{
	if ((stmt->primary || stmt->unique) && ts_chunk_is_compressed(chunk))
	{
		StringInfoData command;
		Oid nspcid = get_rel_namespace(chunk->fd.relid);
		ListCell *lc;

		/*
		 * Run index constraint validation as chunk owner in security-restricted
		 * context. The query has to be built in this context too, because names
		 * are only schema-qualified if they are not visible in the search_path.
		 */
		TSSecurityContext sctx;
		ts_security_context_enter(ts_rel_get_owner(chunk->fd.relid), SECURITY_NOFORCE_RLS, &sctx);

		/*
		 * The attribute numbers of the chunk can differ from the hypertable, so
		 * look up the column names in the relation the statement refers to.
		 */
		List *dpcontext = deparse_context_for(get_rel_name(chunk->fd.relid), stmt_relid);

		initStringInfo(&command);
		const char *chunk_name = quote_identifier(get_rel_name(chunk->fd.relid));
		const char *chunk_schema = quote_identifier(get_namespace_name(nspcid));

		if (stmt->whereClause)
		{
			/*
			 * Rows that don't match the predicate of a partial index are not
			 * indexed. The index expressions can fail for these rows, so use
			 * OFFSET 0 to make sure that the predicate is evaluated first.
			 */
			appendStringInfo(&command,
							 "SELECT EXISTS(SELECT FROM (SELECT * FROM %s.%s WHERE %s OFFSET 0) %s",
							 chunk_schema,
							 chunk_name,
							 deparse_expression(stmt->whereClause, dpcontext, false, false),
							 chunk_name);
		}
		else
		{
			appendStringInfo(&command, "SELECT EXISTS(SELECT FROM %s.%s", chunk_schema, chunk_name);
		}

		if (!stmt->nulls_not_distinct)
		{
			int i = 0;
			appendStringInfo(&command, " WHERE ");
			foreach (lc, stmt->indexParams)
			{
				i++;
				IndexElem *elem = lfirst_node(IndexElem, lc);
				appendStringInfo(&command,
								 "%s IS NOT NULL",
								 elem->name ?
									 quote_identifier(elem->name) :
									 deparse_expression(elem->expr, dpcontext, false, false));
				if (i < list_length(stmt->indexParams))
				{
					appendStringInfo(&command, " AND ");
				}
			}
			Assert(i > 0);
		}

		appendStringInfo(&command, " GROUP BY ");
		int j = 0;
		foreach (lc, stmt->indexParams)
		{
			j++;
			IndexElem *elem = lfirst_node(IndexElem, lc);
			appendStringInfo(&command,
							 "%s",
							 elem->name ? quote_identifier(elem->name) :
										  deparse_expression(elem->expr, dpcontext, false, false));
			if (j < list_length(stmt->indexParams))
			{
				appendStringInfo(&command, ",");
			}
		}
		Assert(j > 0);

		appendStringInfo(&command, " HAVING count(*) > 1");

		appendStringInfo(&command, ")");

		if (SPI_connect() != SPI_OK_CONNECT)
		{
			elog(ERROR, "could not connect to SPI");
		}

		int res = SPI_execute(command.data, true /* read_only */, 0 /*count*/);

		if (res < 0)
		{
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 (errmsg("could not verify unique constraint on \"%s\"",
							 get_rel_name(chunk->fd.relid)))));
		}

		bool isnull;
		Datum has_conflicts =
			SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
		Assert(!isnull);

		if (isnull || DatumGetBool(has_conflicts))
		{
			ereport(ERROR,
					(errcode(ERRCODE_UNIQUE_VIOLATION),
					 (errmsg("duplicate key value violates unique constraint"))));
		}

		ts_security_context_exit(&sctx);

		res = SPI_finish();
		if (res != SPI_OK_FINISH)
		{
			elog(ERROR, "SPI_finish failed: %s", SPI_result_code_string(res));
		}
	}
}

static void
validate_check_constraint(Chunk *chunk, const char *conname, const char *deparsed)
{
	if (ts_chunk_is_compressed(chunk))
	{
		StringInfoData command;
		Oid nspcid = get_rel_namespace(chunk->fd.relid);
		Relation rel = table_open(chunk->fd.relid, AccessExclusiveLock);

		initStringInfo(&command);
		appendStringInfo(&command,
						 "SELECT EXISTS(SELECT FROM %s.%s WHERE NOT (%s))",
						 quote_identifier(get_namespace_name(nspcid)),
						 quote_identifier(RelationGetRelationName(rel)),
						 deparsed);

		if (SPI_connect() != SPI_OK_CONNECT)
		{
			elog(ERROR, "could not connect to SPI");
		}

		TSSecurityContext sctx;
		ts_security_context_enter(ts_rel_get_owner(chunk->fd.relid), SECURITY_NOFORCE_RLS, &sctx);

		int res = SPI_execute(command.data, true /* read_only */, 0 /*count*/);

		if (res < 0)
		{
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 (errmsg("could not verify check constraint on \"%s\"",
							 get_rel_name(chunk->fd.relid)))));
		}

		bool isnull;
		Datum has_conflicts =
			SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
		Assert(!isnull);

		if (isnull || DatumGetBool(has_conflicts))
		{
			ereport(ERROR,
					(errcode(ERRCODE_CHECK_VIOLATION),
					 errmsg("check constraint \"%s\" of relation \"%s\" is violated by some row",
							conname,
							RelationGetRelationName(rel)),
					 errtableconstraint(rel, conname)));
		}

		table_close(rel, NoLock);
		/* Restore search_path */
		ts_security_context_exit(&sctx);

		res = SPI_finish();
		if (res != SPI_OK_FINISH)
		{
			elog(ERROR, "SPI_finish failed: %s", SPI_result_code_string(res));
		}
	}
}

static void
process_add_constraint_chunk(Hypertable *ht, Oid chunk_relid, void *arg)
{
	const ChunkConstraintInfo *info = arg;
	Chunk *chunk = ts_chunk_get_by_relid(chunk_relid, true);

	switch (info->cmd->subtype)
	{
		case AT_AddIndex:
			if (ts_chunk_is_compressed(chunk))
			{
				validate_index_constraints(chunk,
										   castNode(IndexStmt, info->cmd->def),
										   ht->main_table_relid);
			}

			break;
		case AT_AddConstraint:
		{
			Constraint *con = castNode(Constraint, info->cmd->def);
			switch (con->contype)
			{
					/*
					 * Unique and primary key constraints are checked as part of
					 * creation of the index enforcing it so nothing to do here.
					 */
				case CONSTR_UNIQUE:
				case CONSTR_PRIMARY:
					/*
					 * Foreign key constraints are checked by postgres since
					 * the check happens through SPI and we adjust those queries
					 * to include compressed data.
					 */
				case CONSTR_FOREIGN:
					break;
#if PG18_GE
					/* NULL and NOT NULL constraints have been added to
					 * pg_constraints in PG18, we can safely ignore them at end
					 * just like at beginning.
					 *
					 * https://github.com/postgres/postgres/commit/b0e96f31
					 */
				case CONSTR_NULL:
				case CONSTR_NOTNULL:
					break;
#endif
				case CONSTR_CHECK:
				{
					Assert(info->check_expr_deparsed != NULL);
					validate_check_constraint(chunk, con->conname, info->check_expr_deparsed);
					break;
				}
				default:
					if (ts_chunk_is_compressed(chunk))
					{
						ereport(ERROR,
								(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
								 errmsg(
									 "operation not supported on hypertables that have columnstore "
									 "data"),
								 errhint("Convert the data to rowstore before retrying the "
										 "operation.")));
					}
			}
			break;
			/* Other AT commands might not be allowed on compressed chunks, but
			 * they are checked at hypertable level in that case */
		}
		default:
			break;
	}

	ts_chunk_constraint_create_on_chunk(ht, chunk, info->hypertable_constraint_oid);
}

/*
 * Transform and deparse a CHECK constraint expression using the given
 * relation. This must be done once as it is unsafe to call
 * repeatedly on the same node.
 *
 * Returns NULL if the command is not a CHECK constraint with a raw expression.
 */
static const char *
deparse_check_constraint_expr(Oid relid, const AlterTableCmd *cmd)
{
	if (cmd->subtype != AT_AddConstraint)
	{
		return NULL;
	}

	Constraint *con = castNode(Constraint, cmd->def);
	if (con->contype != CONSTR_CHECK)
	{
		return NULL;
	}

	/* For hypertable's ALTER TABLE ADD CONSTRAINT raw_expr should always be set */
	Assert(con->raw_expr != NULL);

	ParseState *pstate = make_parsestate(NULL);
	Relation rel = table_open(relid, AccessShareLock);
	ParseNamespaceItem *nsitem =
		addRangeTableEntryForRelation(pstate, rel, AccessShareLock, NULL, false, true);
	addNSItemToQuery(pstate, nsitem, true, true, true);
	List *context = deparse_context_for(get_rel_name(relid), relid);
	Node *tf = transformExpr(pstate, con->raw_expr, EXPR_KIND_CHECK_CONSTRAINT);
	const char *deparsed = deparse_expression(tf, context, false, false);
	table_close(rel, NoLock);
	free_parsestate(pstate);
	return deparsed;
}

static void
process_altertable_add_constraint(Hypertable *ht, const AlterTableCmd *cmd,
								  const char *constraint_name)
{
	ChunkConstraintInfo info = {
		.cmd = cmd,
		.constraint_name = constraint_name,
		.hypertable_constraint_oid =
			get_relation_constraint_oid(ht->main_table_relid, constraint_name, false),
		.check_expr_deparsed = deparse_check_constraint_expr(ht->main_table_relid, cmd),
	};

	foreach_chunk(ht, process_add_constraint_chunk, &info, false);
}

static void
process_altertable_alter_constraint_end(Hypertable *ht, AlterTableCmd *cmd)
{
	foreach_chunk(ht, alter_hypertable_constraint, cmd, false);
}

static void
process_altertable_validate_constraint_end(Hypertable *ht, AlterTableCmd *cmd)
{
	foreach_chunk(ht, validate_hypertable_constraint, cmd, false);
}

/*
 * Validate that SET NOT NULL is ok for this chunk.
 */
static void
validate_set_not_null(Hypertable *ht, Oid chunk_relid, void *arg)
{
	Chunk *chunk = ts_chunk_get_by_relid(chunk_relid, true);
	if (ts_chunk_is_compressed(chunk))
	{
		StringInfoData command;
		AlterTableCmd *cmd = (AlterTableCmd *) arg;
		const CompressionSettings *settings = ts_compression_settings_get(chunk->fd.relid);
		Oid nspcid = get_rel_namespace(settings->fd.compress_relid);

		initStringInfo(&command);
		appendStringInfo(&command,
						 "SELECT EXISTS(SELECT FROM %s.%s WHERE ",
						 quote_identifier(get_namespace_name(nspcid)),
						 quote_identifier(get_rel_name(settings->fd.compress_relid)));

		if (ts_array_is_member(settings->fd.segmentby, cmd->name))
		{
			/* For segmentby we can check directly whether NULLS are present */
			appendStringInfo(&command, "%s IS NULL", quote_identifier(cmd->name));
		}
		else
		{
			/* A NULL column value is fine when decompression fills in the
			 * missing value of the chunk column. */
			HeapTuple atttuple = SearchSysCacheAttName(chunk_relid, cmd->name);
			Form_pg_attribute attform = ((Form_pg_attribute) GETSTRUCT(atttuple));

			if (attform->atthasmissing)
			{
				appendStringInfo(&command,
								 "%s IS NOT NULL AND "
								 "_timescaledb_functions.compressed_data_has_nulls(%s)",
								 quote_identifier(cmd->name),
								 quote_identifier(cmd->name));
			}
			else
			{
				appendStringInfo(&command,
								 "%s IS NULL OR "
								 "_timescaledb_functions.compressed_data_has_nulls(%s)",
								 quote_identifier(cmd->name),
								 quote_identifier(cmd->name));
			}
			ReleaseSysCache(atttuple);
		}
		appendStringInfo(&command, ")");

		if (SPI_connect() != SPI_OK_CONNECT)
		{
			elog(ERROR, "could not connect to SPI");
		}

		/* Run NULL validation as compressed relation owner in security-restricted context */
		TSSecurityContext sctx;
		ts_security_context_enter(ts_rel_get_owner(settings->fd.compress_relid),
								  SECURITY_NOFORCE_RLS,
								  &sctx);

		int res = SPI_execute(command.data, true /* read_only */, 0 /*count*/);

		if (res < 0)
		{
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 (errmsg("could not verify presence of NULL values on \"%s\"",
							 get_rel_name(chunk_relid)))));
		}

		bool isnull;
		Datum has_nulls = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);

		if (isnull || DatumGetBool(has_nulls))
		{
			ereport(ERROR,
					(errcode(ERRCODE_NOT_NULL_VIOLATION),
					 (errmsg("column \"%s\" of relation \"%s\" contains null values",
							 cmd->name,
							 get_rel_name(chunk_relid)))));
		}

		ts_security_context_exit(&sctx);

		res = SPI_finish();
		if (res != SPI_OK_FINISH)
		{
			elog(ERROR, "SPI_finish failed: %s", SPI_result_code_string(res));
		}
	}
}

/*
 * This function checks that we are not dropping NOT NULL from partitioning columns and
 * that no NULL data is present when adding NOT NULL constraint.
 */
static void
process_altertable_alter_not_null(Hypertable *ht, AlterTableCmd *cmd)
{
	if (cmd->subtype == AT_SetNotNull)
	{
		/* Only the table owner may run the validation */
		if (!object_ownercheck(RelationRelationId, ht->main_table_relid, GetUserId()))
		{
			aclcheck_error(ACLCHECK_NOT_OWNER,
						   get_relkind_objtype(get_rel_relkind(ht->main_table_relid)),
						   get_rel_name(ht->main_table_relid));
		}

		foreach_chunk(ht, validate_set_not_null, cmd, false);
	}

	if (cmd->subtype == AT_DropNotNull)
	{
		for (int i = 0; i < ht->space->num_dimensions; i++)
		{
			Dimension *dim = &ht->space->dimensions[i];

			if (IS_OPEN_DIMENSION(dim) &&
				strncmp(NameStr(dim->fd.column_name), cmd->name, NAMEDATALEN) == 0)
			{
				ereport(ERROR,
						(errcode(ERRCODE_TS_OPERATION_NOT_SUPPORTED),
						 errmsg("cannot drop not-null constraint from a time-partitioned column")));
			}
		}
	}
}

static bool
is_granular_refresh_tracking_column(Hypertable *ht, const char *colname)
{
	FormData_hypertable_cagg_settings settings;

	return ts_hypertable_cagg_settings_get(ht->fd.id, &settings, NULL) &&
		   namestrcmp(&settings.granular_refresh_column, colname) == 0;
}

static void
process_altertable_drop_column(Hypertable *ht, const char *colname)
{
	int i;
	bool dropped;

	for (i = 0; i < ht->space->num_dimensions; i++)
	{
		Dimension *dim = &ht->space->dimensions[i];

		if (namestrcmp(&dim->fd.column_name, colname) == 0)
		{
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_TABLE_DEFINITION),
					 errmsg("cannot drop column named in partition key"),
					 errdetail("Cannot drop column that is a hypertable partitioning (space or "
							   "time) dimension.")));
		}
	}

	if (is_granular_refresh_tracking_column(ht, colname))
	{
		ereport(ERROR,
				(errcode(ERRCODE_TS_OPERATION_NOT_SUPPORTED),
				 errmsg("cannot drop column \"%s\" used to set up granular refresh", colname),
				 errdetail("Granular refresh on hypertable \"%s\" tracks changes using this "
						   "column.",
						   get_rel_name(ht->main_table_relid))));
	}

	/* Delete dimension range entries on this column, if any.  */
	ts_chunk_column_stats_drop(ht, colname, &dropped);
}

/*
 * Verify that a constraint is supported on a hypertable.
 */
static void
verify_constraint_hypertable(Hypertable *ht, Node *constr_node)
{
	ConstrType contype;
	const char *indexname;
	List *keys;

	if (IsA(constr_node, Constraint))
	{
		Constraint *constr = (Constraint *) constr_node;

		contype = constr->contype;
		keys = (contype == CONSTR_EXCLUSION) ? constr->exclusions : constr->keys;
		indexname = constr->indexname;

		if (contype == CONSTR_FOREIGN)
		{
			Oid confrelid = ts_hypertable_relid(constr->pktable);
			if (OidIsValid(confrelid) && !is_partitioning_allowed(ht->main_table_relid))
			{
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("hypertables cannot be used as foreign key references of "
								"hypertables")));
			}
		}

		/* NO INHERIT constraints do not really make sense on a hypertable */
		if (constr->is_no_inherit)
		{
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_TABLE_DEFINITION),
					 errmsg("cannot have NO INHERIT constraints on hypertable \"%s\"",
							get_rel_name(ht->main_table_relid))));
		}
	}
	else if (IsA(constr_node, IndexStmt))
	{
		IndexStmt *stmt = (IndexStmt *) constr_node;

		contype = stmt->primary ? CONSTR_PRIMARY : CONSTR_UNIQUE;
		keys = stmt->indexParams;
		indexname = stmt->idxname;
	}
	else
	{
		elog(ERROR, "unexpected constraint type");
		return;
	}

	switch (contype)
	{
		case CONSTR_FOREIGN:
			break;
		case CONSTR_UNIQUE:
		case CONSTR_PRIMARY:

			/*
			 * If this constraints is created using an existing index we need
			 * not re-verify it's columns
			 */
			if (indexname != NULL)
			{
				return;
			}

			ts_indexing_verify_columns(ht->space, keys);
			break;
		case CONSTR_EXCLUSION:
			ts_indexing_verify_columns(ht->space, keys);
			break;
		default:
			break;
	}
}

static void
verify_constraint(RangeVar *relation, Constraint *constr)
{
	Cache *hcache = ts_hypertable_cache_pin();
	Hypertable *ht = ts_hypertable_cache_get_entry_rv(hcache, relation);

	if (ht)
	{
		verify_constraint_hypertable(ht, (Node *) constr);
	}

	ts_cache_release(&hcache);
}

static void
verify_constraint_list(RangeVar *relation, List *constraint_list)
{
	ListCell *lc;

	foreach (lc, constraint_list)
	{
		Constraint *constraint = lfirst(lc);

		verify_constraint(relation, constraint);
	}
}

typedef struct HypertableIndexOptions
{
	/*
	 * true if we should run one transaction per chunk, otherwise use one
	 * transaction for all the chunks
	 */
	bool multitransaction;
	TupleDesc ht_desc;

	/* Concurrency testing options. */
#ifdef DEBUG
	/*
	 * If barrier_table is a valid Oid we try to acquire a lock on it at the
	 * start of each chunks sub-transaction.
	 */
	Oid barrier_table;

	/*
	 * if max_chunks >= 0 we'll create indices on at most max_chunks, and
	 * leave the table marked as Invalid when the command ends.
	 */
	int32 max_chunks;
#endif
} HypertableIndexOptions;

typedef struct CreateIndexInfo
{
	IndexStmt *stmt;
	ObjectAddress obj;
	Oid main_table_relid;
	HypertableIndexOptions extended_options;
	MemoryContext mctx;
} CreateIndexInfo;

/*
 * Create index on a chunk.
 *
 * A chunk index is created based on the original IndexStmt that created the
 * "parent" index on the hypertable.
 */
static void
process_index_chunk(Hypertable *ht, Oid chunk_relid, void *arg)
{
	CreateIndexInfo *info = (CreateIndexInfo *) arg;
	Relation hypertable_index_rel;
	Relation chunk_rel;
	IndexInfo *indexinfo;
	Chunk *chunk;

	chunk = ts_chunk_get_by_relid(chunk_relid, true);
	if (IS_OSM_CHUNK(chunk)) /*cannot create index on foreign OSM chunk */
	{
		ereport(NOTICE, (errmsg("skipping index creation for tiered data")));
		return;
	}

	validate_index_constraints(chunk, info->stmt, info->main_table_relid);

	chunk_rel = table_open(chunk_relid, ShareLock);
	hypertable_index_rel = index_open(info->obj.objectId, AccessShareLock);
	indexinfo = ts_indexing_build_index_info_as_owner(hypertable_index_rel);

	if (chunk_index_need_attnos_adjustment(info->extended_options.ht_desc,
										   RelationGetDescr(chunk_rel)))
	{
		ts_adjust_indexinfo_attnos(indexinfo, info->main_table_relid, chunk_rel);
	}

	ts_chunk_index_create_from_adjusted_index_info(ht->fd.id,
												   hypertable_index_rel,
												   chunk_rel,
												   indexinfo);

	index_close(hypertable_index_rel, NoLock);
	table_close(chunk_rel, NoLock);

	pgstat_progress_incr_param(PROGRESS_CREATEIDX_PARTITIONS_DONE, 1);
	DEBUG_WAITPOINT("process_index_chunk_done");
}

/*
 * Compare the chunk's column layout with the hypertable's current catalog
 * entries. Uses the syscache so no lock on the hypertable is needed.
 */
static bool
chunk_layout_matches_hypertable(Oid ht_relid, TupleDesc chunkdesc)
{
	for (int i = 0; i < chunkdesc->natts; i++)
	{
		Form_pg_attribute chunkatt = TupleDescAttr(chunkdesc, i);
		HeapTuple tuple = SearchSysCache2(ATTNUM,
										  ObjectIdGetDatum(ht_relid),
										  Int16GetDatum(AttrOffsetGetAttrNumber(i)));
		Form_pg_attribute htatt;
		bool match;

		if (!HeapTupleIsValid(tuple))
		{
			return false;
		}

		htatt = (Form_pg_attribute) GETSTRUCT(tuple);
		match = htatt->attisdropped == chunkatt->attisdropped &&
				(htatt->attisdropped ||
				 strcmp(NameStr(htatt->attname), NameStr(chunkatt->attname)) == 0);
		ReleaseSysCache(tuple);

		if (!match)
		{
			return false;
		}
	}

	return !SearchSysCacheExists2(ATTNUM,
								  ObjectIdGetDatum(ht_relid),
								  Int16GetDatum(chunkdesc->natts + 1));
}

static void
process_index_chunk_multitransaction(int32 hypertable_id, Oid chunk_relid, void *arg)
{
	CreateIndexInfo *info = (CreateIndexInfo *) arg;
	Chunk *chunk;
	Relation hypertable_index_rel;
	Relation chunk_rel;
	IndexInfo *indexinfo;

	Assert(info->extended_options.multitransaction);

	/* Start a new transaction for each relation. */
	StartTransactionCommand();
	PushActiveSnapshot(GetTransactionSnapshot());

#ifdef DEBUG
	if (info->extended_options.max_chunks == 0)
	{
		PopActiveSnapshot();
		CommitTransactionCommand();
		return;
	}

	/*
	 * if max_chunks is < 0 then we're indexing all the chunks, if it's >= 0
	 * then we're only indexing some of the chunks, and leaving the root index
	 * marked as invalid
	 */
	if (info->extended_options.max_chunks > 0)
	{
		info->extended_options.max_chunks -= 1;
	}

	if (OidIsValid(info->extended_options.barrier_table))
	{
		/*
		 * For isolation tests, and debugging, it's useful to be able to
		 * pause CREATE INDEX immediately before it starts working on chunks.
		 * We acquire and immediately release a lock on a barrier table to do
		 * this.
		 */
		Relation barrier = relation_open(info->extended_options.barrier_table, AccessExclusiveLock);

		relation_close(barrier, AccessExclusiveLock);
	}
#endif

	/*
	 * Hold a lock on the hypertable index, and the chunk to prevent
	 * from being altered. Since we use the same relids across transactions,
	 * there is a potential issue if the id gets reassigned between one
	 * sub-transaction and the next. CLUSTER has a similar issue.
	 *
	 * We grab a ShareLock on the chunk, because that's what CREATE INDEX
	 * does. For the hypertable's index, we are ok using the weaker
	 * AccessShareLock, since we only need to prevent the index itself from
	 * being ALTERed or DROPped during this part of index creation.
	 */
	chunk_rel = table_open(chunk_relid, ShareLock);
	chunk = ts_chunk_get_by_relid(chunk_relid, true);

	if (chunk->hypertable_relid != info->main_table_relid)
	{
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("relation \"%s\" is no longer a chunk of hypertable \"%s\"",
						get_rel_name(chunk_relid),
						get_rel_name(info->main_table_relid))));
	}

	/*
	 * Validation happens when creating the hypertable's index, which goes
	 * through the usual DefineIndex mechanism.
	 */
	if (!IS_OSM_CHUNK(chunk)) /*cannot create index on foreign OSM chunk */
	{
		hypertable_index_rel = index_open(info->obj.objectId, AccessShareLock);
		indexinfo = ts_indexing_build_index_info_as_owner(hypertable_index_rel);
		if (!chunk_layout_matches_hypertable(info->main_table_relid, RelationGetDescr(chunk_rel)))
		{
			ts_adjust_indexinfo_attnos(indexinfo, info->main_table_relid, chunk_rel);
		}

		ts_chunk_index_create_from_adjusted_index_info(hypertable_id,
													   hypertable_index_rel,
													   chunk_rel,
													   indexinfo);

		index_close(hypertable_index_rel, NoLock);
	}
	else
	{
		ereport(NOTICE, (errmsg("skipping index creation for tiered data")));
	}

	validate_index_constraints(chunk, info->stmt, info->main_table_relid);

	table_close(chunk_rel, NoLock);

	pgstat_progress_incr_param(PROGRESS_CREATEIDX_PARTITIONS_DONE, 1);
	DEBUG_WAITPOINT("process_index_chunk_multitransaction_done");

	PopActiveSnapshot();
	CommitTransactionCommand();
}

typedef enum HypertableIndexFlags
{
	HypertableIndexFlagMultiTransaction = 0,
#ifdef DEBUG
	HypertableIndexFlagBarrierTable,
	HypertableIndexFlagMaxChunks,
#endif
} HypertableIndexFlags;

static const WithClauseDefinition index_with_clauses[] = {
	[HypertableIndexFlagMultiTransaction] = {.arg_names = {"transaction_per_chunk", NULL}, .type_id = BOOLOID,},
#ifdef DEBUG
	[HypertableIndexFlagBarrierTable] = {.arg_names = {"barrier_table", NULL}, .type_id = REGCLASSOID,},
	[HypertableIndexFlagMaxChunks] = {.arg_names = {"max_chunks", NULL}, .type_id = INT4OID, .default_val = (Datum)-1},
#endif
};

static bool
multitransaction_create_index_mark_valid(CreateIndexInfo info)
{
#ifdef DEBUG
	return info.extended_options.max_chunks < 0;
#else
	return true;
#endif
}

/*
 * Create an index on a hypertable
 *
 * We override CREATE INDEX on hypertables in order to ensure that the index is
 * created on all of the hypertable's chunks, and to ensure that locks on all
 * of said chunks are acquired at the correct time.
 */
static DDLResult
process_index_start(ProcessUtilityArgs *args)
{
	IndexStmt *stmt = (IndexStmt *) args->parsetree;
	Cache *hcache;
	Hypertable *ht;
	List *postgres_options = NIL;
	List *hypertable_options = NIL;
	WithClauseResult *parsed_with_clauses;
	CreateIndexInfo info = {
		.stmt = stmt,
#ifdef DEBUG
		.extended_options = {0, .max_chunks = -1,},
#endif
	};
	ObjectAddress root_table_index;
	Relation main_table_relation;
	Relation main_table_index_relation;
	LockRelId main_table_index_lock_relid;
	ContinuousAgg *cagg = NULL;

	Assert(IsA(stmt, IndexStmt));

	/*
	 * PG11 adds some cases where the relation is not there, namely on
	 * declaratively partitioned tables, with partitioned indexes:
	 * https://github.com/postgres/postgres/commit/8b08f7d4820fd7a8ef6152a9dd8c6e3cb01e5f99
	 * we don't deal with them so we will just return immediately
	 */
	if (NULL == stmt->relation)
	{
		return DDL_CONTINUE;
	}

	hcache = ts_hypertable_cache_pin();
	ht = ts_hypertable_cache_get_entry_rv(hcache, stmt->relation);

	if (!ht)
	{
		/* Check if the relation is a Continuous Aggregate */
		cagg = ts_continuous_agg_find_by_rv(stmt->relation);

		if (cagg)
		{
			ht = ts_hypertable_get_by_id(cagg->data.mat_hypertable_id);

			if (stmt->unique)
			{
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("continuous aggregates do not support UNIQUE indexes")));
			}
		}

		if (stmt->unique || stmt->primary)
		{
			/*
			 * When building a unique index on a chunk, there may be compressed data
			 * present on the chunk that would not be considered by postgres validity
			 * check. We need to check for constraint violations ourselves in those
			 * cases.
			 *
			 * That validation runs the index expression as the chunk owner, so
			 * the caller has to pass the same ownership check that DefineIndex
			 * would apply later.
			 */
			Oid relid = RangeVarGetRelidExtended(stmt->relation,
												 AccessShareLock,
												 RVR_MISSING_OK,
												 RangeVarCallbackOwnsRelation,
												 NULL);

			if (OidIsValid(relid))
			{
				Chunk *chunk = ts_chunk_get_by_relid(relid, false);

				if (chunk && ts_chunk_is_compressed(chunk))
				{
					/*
					 * Expression index elements are still raw parse trees at that point
					 * and cannot be passed to deparse_expression directly, so run the
					 * standard PostgreSQL transformation first.
					 */
					IndexStmt *transformed = transformIndexStmt(chunk->fd.relid, stmt, NULL);
					validate_index_constraints(chunk, transformed, chunk->fd.relid);
				}
			}
		}

		if (!ht)
		{
			ts_cache_release(&hcache);
			return DDL_CONTINUE;
		}

		/* Make the RangeVar for the underlying materialization hypertable */
		stmt->relation = makeRangeVar(NameStr(ht->fd.schema_name), NameStr(ht->fd.table_name), -1);
	}

	if (cagg != NULL)
	{
		/*
		 * The database owner must not be allowed to create an index on a
		 * continuous aggregate it does not own, so require actual ownership
		 * instead of ts_cagg_permissions_check().
		 */
		if (!object_ownercheck(RelationRelationId, cagg->relid, GetUserId()))
		{
			ereport(ERROR,
					(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
					 errmsg("must be owner of continuous aggregate \"%s\"",
							get_rel_name(cagg->relid))));
		}
	}
	else
	{
		ts_hypertable_permissions_check_by_id(ht->fd.id);
	}

	ts_with_clause_filter(stmt->options, &hypertable_options, NULL, &postgres_options);

	stmt->options = postgres_options;

	parsed_with_clauses = ts_with_clauses_parse(hypertable_options,
												index_with_clauses,
												TS_ARRAY_LEN(index_with_clauses));

	info.extended_options.multitransaction =
		DatumGetBool(parsed_with_clauses[HypertableIndexFlagMultiTransaction].parsed);
#ifdef DEBUG
	info.extended_options.max_chunks =
		DatumGetInt32(parsed_with_clauses[HypertableIndexFlagMaxChunks].parsed);
	info.extended_options.barrier_table =
		DatumGetObjectId(parsed_with_clauses[HypertableIndexFlagBarrierTable].parsed);
#endif

	/* Make sure this index is allowed */
	if (stmt->concurrent)
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("hypertables do not support concurrent "
						"index creation")));
	}

	if (info.extended_options.multitransaction &&
		(stmt->unique || stmt->primary || stmt->isconstraint))
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg(
					 "cannot use timescaledb.transaction_per_chunk with UNIQUE or PRIMARY KEY")));
	}

	ts_indexing_verify_index(ht->space, stmt);

	if (info.extended_options.multitransaction)
	{
		PreventInTransactionBlock(args->context == PROCESS_UTILITY_TOPLEVEL,
								  "CREATE INDEX ... WITH (timescaledb.transaction_per_chunk)");
	}

	/*
	 * CREATE INDEX on the root table of the hypertable. The owner of a
	 * continuous aggregate usually has no CREATE permission on the schema
	 * of the materialization hypertable.
	 */
	root_table_index = ts_indexing_root_table_create_index(stmt,
														   args->query_string,
														   info.extended_options.multitransaction,
														   cagg == NULL);

	/* root_table_index will have 0 objectId if the index already exists
	 * and if_not_exists is true. In that case there is nothing else
	 * to do here. */
	if (!OidIsValid(root_table_index.objectId) && stmt->if_not_exists)
	{
		ts_cache_release(&hcache);
		return DDL_DONE;
	}
	Assert(OidIsValid(root_table_index.objectId));

	/* support ONLY ON clause, index on root table already created */
	if (!stmt->relation->inh)
	{
		ts_cache_release(&hcache);
		return DDL_DONE;
	}

	info.obj.objectId = root_table_index.objectId;
	/* collect information required for per chunk index creation */
	main_table_relation = table_open(ht->main_table_relid, AccessShareLock);
	info.extended_options.ht_desc = CreateTupleDescCopy(RelationGetDescr(main_table_relation));

	main_table_index_relation = index_open(info.obj.objectId, AccessShareLock);
	main_table_index_lock_relid = main_table_index_relation->rd_lockInfo.lockRelId;

	info.main_table_relid = ht->main_table_relid;

	index_close(main_table_index_relation, NoLock);
	table_close(main_table_relation, NoLock);

	/*
	 * Start progress reporting for chunk index creation. The root table's
	 * DefineIndex already started and ended its own progress command, so we
	 * start a new one to track progress across chunks.
	 */
	pgstat_progress_start_command(PROGRESS_COMMAND_CREATE_INDEX, ht->main_table_relid);
	pgstat_progress_update_param(PROGRESS_CREATEIDX_COMMAND, PROGRESS_CREATEIDX_COMMAND_CREATE);
	pgstat_progress_update_param(PROGRESS_CREATEIDX_INDEX_OID, info.obj.objectId);

	/* create chunk indexes using the same transaction for all the chunks */
	if (!info.extended_options.multitransaction)
	{
		List *chunks;

		chunks = find_inheritance_children(ht->main_table_relid, NoLock);
		pgstat_progress_update_param(PROGRESS_CREATEIDX_PARTITIONS_TOTAL, list_length(chunks));
		list_free(chunks);

		/* Recurse to each chunk and create a corresponding index. */
		foreach_chunk(ht, process_index_chunk, &info, false);

		ts_cache_release(&hcache);

		pgstat_progress_end_command();
		return DDL_DONE;
	}

	/* create chunk indexes using a separate transaction for each chunk */

	/*
	 * Lock the index for the remainder of the command. Since we're using
	 * multiple transactions for index creation, a regular
	 * transaction-level lock won't prevent the index from being
	 * concurrently ALTERed or DELETEd. Instead, we grab a session level
	 * lock on the index, which we'll release when the command is
	 * finished. (This is the same strategy postgres uses in CREATE INDEX
	 * CONCURRENTLY)
	 */
	LockRelationIdForSession(&main_table_index_lock_relid, AccessShareLock);

	/*
	 * mark the hypertable's index as invalid until all the chunk indexes
	 * are created. This allows us to determine if the CREATE INDEX
	 * completed successfully or  not
	 */
	ts_indexing_mark_as_invalid(info.obj.objectId);
	CacheInvalidateRelcacheByRelid(info.main_table_relid);
	CacheInvalidateRelcacheByRelid(info.obj.objectId);

	ts_cache_release(&hcache);

	/* we need a long-lived context in which to store the list of chunks since the per-transaction
	 * context will get freed at the end of each transaction. Fortunately we're within just such a
	 * context now; the PortalContext. */
	info.mctx = CurrentMemoryContext;
	PopActiveSnapshot();
	CommitTransactionCommand();

	foreach_chunk_multitransaction(info.main_table_relid,
								   info.mctx,
								   process_index_chunk_multitransaction,
								   &info);

	pgstat_progress_end_command();

	StartTransactionCommand();
	PushActiveSnapshot(GetTransactionSnapshot());
	MemoryContextSwitchTo(info.mctx);

	if (multitransaction_create_index_mark_valid(info))
	{
		/* we're done, the index is now valid */
		ts_indexing_mark_as_valid(info.obj.objectId);

		CacheInvalidateRelcacheByRelid(info.main_table_relid);
		CacheInvalidateRelcacheByRelid(info.obj.objectId);
	}

	PopActiveSnapshot();
	CommitTransactionCommand();
	StartTransactionCommand();

	UnlockRelationIdForSession(&main_table_index_lock_relid, AccessShareLock);

	DEBUG_WAITPOINT("process_index_start_indexing_done");

	return DDL_DONE;
}

static int
chunk_index_mappings_cmp(const void *p1, const void *p2)
{
	const ChunkIndexMapping *lhs = *((ChunkIndexMapping *const *) p1);
	const ChunkIndexMapping *rhs = *((ChunkIndexMapping *const *) p2);

	if (lhs->chunkoid < rhs->chunkoid)
	{
		return -1;
	}
	if (lhs->chunkoid > rhs->chunkoid)
	{
		return 1;
	}
	return 0;
}

/*
 * Cluster a hypertable.
 *
 * The functionality to cluster all chunks of a hypertable is based on the
 * regular cluster function's mode to cluster multiple tables. Since clustering
 * involves taking exclusive locks on all tables for extensive periods of time,
 * each subtable is clustered in its own transaction. This will release all
 * locks on subtables once they are done.
 */
static DDLResult
process_cluster_start(ProcessUtilityArgs *args)
{
#if PG19_GE
	RepackStmt *stmt = (RepackStmt *) args->parsetree;
	Cache *hcache;
	Hypertable *ht;
	DDLResult result = DDL_CONTINUE;
	RangeVar *cluster_rv = stmt->relation ? stmt->relation->relation : NULL;
	/*
	 * CLUSTER and REPACK ... USING INDEX reorder each chunk by an index; plain
	 * REPACK rewrites each chunk without an index, like VACUUM FULL.
	 */
	bool index_based = (stmt->command == REPACK_COMMAND_CLUSTER) || stmt->usingindex;
	const char *cmdname = (stmt->command == REPACK_COMMAND_CLUSTER) ? "CLUSTER" : "REPACK";

	Assert(IsA(stmt, RepackStmt));

	/* VACUUM FULL arrives as a VacuumStmt, so it never reaches this handler */
	if (stmt->command == REPACK_COMMAND_VACUUMFULL)
	{
		return DDL_CONTINUE;
	}
#else
	ClusterStmt *stmt = (ClusterStmt *) args->parsetree;
	Cache *hcache;
	Hypertable *ht;
	DDLResult result = DDL_CONTINUE;
	RangeVar *cluster_rv = stmt->relation;
	bool index_based = true;
	const char *cmdname = "CLUSTER";

	Assert(IsA(stmt, ClusterStmt));
#endif

	/* If this is a re-cluster on all tables, there is nothing we need to do */
	if (NULL == cluster_rv)
	{
		return DDL_CONTINUE;
	}

	hcache = ts_hypertable_cache_pin();
	ht = ts_hypertable_cache_get_entry_rv(hcache, cluster_rv);

	if (NULL != ht)
	{
		bool is_top_level = (args->context == PROCESS_UTILITY_TOPLEVEL);
		Oid index_relid = InvalidOid;
		List *chunk_indexes;
		ListCell *lc;
		MemoryContext old, mcxt;
		LockRelId cluster_index_lockid = { 0 };
		bool have_index_lock = false;
		ChunkIndexMapping **mappings = NULL;
		int i;

		ts_hypertable_permissions_check_by_id(ht->fd.id);

		/*
		 * If run inside a user transaction block we bail out or otherwise we'd
		 * be holding locks way too long.
		 */
		PreventInTransactionBlock(is_top_level, cmdname);

#if PG19_GE
		/*
		 * CONCURRENTLY and ANALYZE would each need per-chunk handling we don't
		 * do yet, so reject them clearly instead of silently ignoring them.
		 */
		foreach (lc, stmt->params)
		{
			DefElem *opt = (DefElem *) lfirst(lc);

			if ((strcmp(opt->defname, "concurrently") == 0 ||
				 strcmp(opt->defname, "analyze") == 0) &&
				defGetBoolean(opt))
			{
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("REPACK option \"%s\" is not supported on hypertables",
								opt->defname)));
			}
		}
#endif

		if (index_based)
		{
			Relation index_rel;

			if (NULL == stmt->indexname)
			{
				index_relid = ts_indexing_find_clustered_index(ht->main_table_relid);
				if (!OidIsValid(index_relid))
				{
					ereport(ERROR,
							(errcode(ERRCODE_UNDEFINED_OBJECT),
							 errmsg("there is no previously clustered index for table \"%s\"",
									get_rel_name(ht->main_table_relid))));
				}
			}
			else
			{
				index_relid =
					get_relname_relid(stmt->indexname, get_rel_namespace(ht->main_table_relid));
			}

			if (!OidIsValid(index_relid))
			{
				/* Let regular process utility handle */
				ts_cache_release(&hcache);
				return DDL_CONTINUE;
			}

			LockRelationOid(ht->main_table_relid, AccessShareLock);
			index_rel = index_open(index_relid, AccessShareLock);
			cluster_index_lockid = index_rel->rd_lockInfo.lockRelId;
			index_close(index_rel, NoLock);

			/* mark main table as clustered, so future calls to CLUSTER don't need to pass index */
			ts_chunk_index_mark_clustered(ht->main_table_relid, index_relid);

			/* keep index lock throughout CLUSTER */
			LockRelationIdForSession(&cluster_index_lockid, AccessShareLock);
			have_index_lock = true;
		}

		/*
		 * The list of chunks and their indexes need to be on a memory context
		 * that will survive moving to a new transaction for each chunk
		 */
		mcxt = AllocSetContextCreate(PortalContext, "Hypertable cluster", ALLOCSET_DEFAULT_SIZES);

		/*
		 * Get a list of chunks to process. For an index-based rewrite we pair
		 * each chunk with its matching index; a plain REPACK has no index.
		 */
		old = MemoryContextSwitchTo(mcxt);
		if (index_based)
		{
			chunk_indexes = ts_chunk_index_get_mappings(ht, index_relid);
		}
		else
		{
			chunk_indexes = NIL;
			foreach (lc, find_inheritance_children(ht->main_table_relid, NoLock))
			{
				ChunkIndexMapping *cim = palloc0(sizeof(ChunkIndexMapping));

				cim->chunkoid = lfirst_oid(lc);
				cim->indexoid = InvalidOid;
				chunk_indexes = lappend(chunk_indexes, cim);
			}
		}

		if (list_length(chunk_indexes) > 0)
		{
			/* Sort the mappings on chunk OID. This makes the verbose output more
			 * predictable in tests, but isn't strictly necessary. We could also do
			 * it only for "verbose" output, but this doesn't seem worth it as the
			 * cost of sorting is quickly amortized over the actual work to cluster
			 * the chunks. */
			mappings = (ChunkIndexMapping **) palloc(sizeof(ChunkIndexMapping *) *
													 list_length(chunk_indexes));

			i = 0;
			foreach (lc, chunk_indexes)
			{
				mappings[i++] = lfirst(lc);
			}

			qsort((void *) mappings,
				  list_length(chunk_indexes),
				  sizeof(ChunkIndexMapping *),
				  chunk_index_mappings_cmp);
		}

		MemoryContextSwitchTo(old);

		/* The options are the same for every chunk, so parse them once. */
		ClusterParams *cluster_params = get_cluster_options(stmt->params);

		hcache->release_on_commit = false;

		/* Commit to get out of starting transaction */
		PopActiveSnapshot();
		CommitTransactionCommand();

		for (i = 0; i < list_length(chunk_indexes); i++)
		{
			ChunkIndexMapping *cim = mappings[i];

			/* Start a new transaction for each relation. */
			StartTransactionCommand();
			/* functions in indexes may want a snapshot set */
			PushActiveSnapshot(GetTransactionSnapshot());

			/*
			 * We must mark each chunk index as clustered before calling
			 * cluster_rel() because it expects indexes that need to be
			 * rechecked (due to new transaction) to already have that mark
			 * set
			 */
			if (OidIsValid(cim->indexoid))
			{
				ts_chunk_index_mark_clustered(cim->chunkoid, cim->indexoid);
			}

			/* Do the job. */

			/*
			 * Since we keep OIDs between transactions, there is a potential
			 * issue if an OID gets reassigned between two subtransactions
			 */
#if PG19_GE
			Relation rel = table_open(cim->chunkoid, AccessExclusiveLock);
			cluster_rel(stmt->command, rel, cim->indexoid, cluster_params, is_top_level);
#elif PG18_GE
			Relation rel = table_open(cim->chunkoid, AccessExclusiveLock);
			cluster_rel(rel, cim->indexoid, cluster_params);
#else
			cluster_rel(cim->chunkoid, cim->indexoid, cluster_params);
#endif
			PopActiveSnapshot();
			CommitTransactionCommand();
		}

		hcache->release_on_commit = true;
		/* Start a new transaction for the cleanup work. */
		StartTransactionCommand();

		/* Clean up working storage */
		MemoryContextDelete(mcxt);

		if (have_index_lock)
		{
			UnlockRelationIdForSession(&cluster_index_lockid, AccessShareLock);
		}
		result = DDL_DONE;
	}

	ts_cache_release(&hcache);
	return result;
}

typedef struct CreateTableInfo
{
	bool hypertable;
	WithClauseResult *with_clauses;
} CreateTableInfo;

static CreateTableInfo create_table_info = { 0 };

/*
 * Scan the table for a suitable default partitioning column.
 *
 * The default partitioning column is the first timestamp column
 *
 * Caller is expected to have appropriate lock on the table.
 */
static char *
get_default_partition_column(Oid relid)
{
	Relation rel;
	TupleDesc tupdesc;
	int i;
	char *column_name = NULL;

	rel = relation_open(relid, NoLock);
	tupdesc = RelationGetDescr(rel);

	for (i = 0; i < tupdesc->natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, i);

		if (att->attisdropped)
		{
			continue;
		}

		if (att->atttypid == TIMESTAMPOID || att->atttypid == TIMESTAMPTZOID)
		{
			column_name = pstrdup(NameStr(att->attname));
			break;
		}
	}

	relation_close(rel, NoLock);
	return column_name;
}

/*
 * Process create table statements.
 *
 * NOTE that this function should be called after parse analysis (in an end DDL
 * trigger or by running parse analysis manually).
 */
static void
process_create_table_end(Node *parsetree)
{
	CreateStmt *stmt = (CreateStmt *) parsetree;
	ListCell *lc;

	verify_constraint_list(stmt->relation, stmt->constraints);

	/*
	 * Only after parse analysis does tableElts contain only ColumnDefs. So,
	 * if we capture this in processUtility, we should be prepared to have
	 * constraint nodes and TableLikeClauses intermixed
	 */
	foreach (lc, stmt->tableElts)
	{
		ColumnDef *coldef;

		switch (nodeTag(lfirst(lc)))
		{
			case T_ColumnDef:
				coldef = lfirst(lc);
				verify_constraint_list(stmt->relation, coldef->constraints);
				break;
			case T_Constraint:

				/*
				 * There should be no Constraints in the list after parse
				 * analysis, but this case is included anyway for completeness
				 */
				verify_constraint(stmt->relation, lfirst(lc));
				break;
			case T_TableLikeClause:
				/* Some as above case */
				break;
			default:
				break;
		}
	}

	if (create_table_info.hypertable)
	{
		Oid table_relid = RangeVarGetRelid(stmt->relation, NoLock, true);
		char *time_column = NULL;
		if (stmt->partspec != NULL)
		{
			time_column = ((PartitionElem *) linitial(stmt->partspec->partParams))->name;
			if (time_column == NULL)
			{
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("cannot use an expression as partitioning column for hypertables"),
						 errhint("Use a plain column in PARTITION BY.")));
			}
		}
		else if (create_table_info.with_clauses[CreateTableFlagTimeColumn].is_default)
		{
			time_column = get_default_partition_column(table_relid);
			if (time_column)
			{
				ereport(NOTICE,
						(errmsg("using column \"%s\" as partitioning column", time_column),
						 errhint("Use \"timescaledb.partition_column\" to specify a different "
								 "column to use as "
								 "partitioning column.")));
			}
			else
			{
				ereport(ERROR,
						(errcode(ERRCODE_UNDEFINED_COLUMN),
						 errmsg("partition column could not be determined"),
						 errhint(
							 "Use \"timescaledb.partition_column\" to specify the column to use as "
							 "partitioning column.")));
			}
		}
		else
		{
			time_column = TextDatumGetCString(
				create_table_info.with_clauses[CreateTableFlagTimeColumn].parsed);
		}

		NameData time_column_name;
		NameData associated_schema_name;
		NameData associated_table_prefix;
		namestrcpy(&time_column_name, time_column);
		uint32 flags = 0;
		bool has_associated_schema = false;
		bool has_associated_table_prefix = false;

		if (get_attnum(table_relid, time_column) == InvalidAttrNumber)
		{
			ereport(ERROR,
					(errcode(ERRCODE_UNDEFINED_COLUMN),
					 errmsg("column \"%s\" does not exist", time_column)));
		}

		Oid interval_type = InvalidOid;
		Datum interval = UnassignedDatum;

		if (!create_table_info.with_clauses[CreateTableFlagChunkTimeInterval].is_default)
		{
			AttrNumber time_attno = get_attnum(table_relid, time_column);
			Oid time_type = get_atttype(table_relid, time_attno);

			interval = ts_create_table_parse_interval_value(create_table_info.with_clauses
																[CreateTableFlagChunkTimeInterval],
															time_type,
															&interval_type);
		}

		if (!create_table_info.with_clauses[CreateTableFlagCreateDefaultIndexes].is_default)
		{
			if (!DatumGetBool(
					create_table_info.with_clauses[CreateTableFlagCreateDefaultIndexes].parsed))
			{
				flags |= HYPERTABLE_CREATE_DISABLE_DEFAULT_INDEXES;
			}
		}

		if (!create_table_info.with_clauses[CreateTableFlagAssociatedSchema].is_default)
		{
			has_associated_schema = true;
			namestrcpy(&associated_schema_name,
					   TextDatumGetCString(
						   create_table_info.with_clauses[CreateTableFlagAssociatedSchema].parsed));
		}

		if (!create_table_info.with_clauses[CreateTableFlagAssociatedTablePrefix].is_default)
		{
			has_associated_table_prefix = true;
			namestrcpy(&associated_table_prefix,
					   TextDatumGetCString(
						   create_table_info.with_clauses[CreateTableFlagAssociatedTablePrefix]
							   .parsed));
		}

		DimensionInfo *open_dim_info =
			ts_dimension_info_create_open(table_relid,
										  &time_column_name, /* column name */
										  interval,			 /* interval */
										  interval_type,	 /* interval type */
										  InvalidOid		 /* partitioning func */
			);

		int32 ht_id = ts_catalog_table_next_seq_id(ts_catalog_get(), HYPERTABLE);

		if (ts_hypertable_create_from_info(table_relid,
										   ht_id,
										   flags,		  /* flags */
										   open_dim_info, /* open_dim_info */
										   NULL,		  /* closed_dim_info */
										   has_associated_schema ?
											   &associated_schema_name :
											   NULL, /* associated_schema_name */
										   has_associated_table_prefix ?
											   &associated_table_prefix :
											   NULL /* associated_table_prefix */
										   ))
		{
			bool enable_columnstore;
			if (ts_license_is_apache() &&
				create_table_info.with_clauses[CreateTableFlagColumnstore].is_default)
			{
				enable_columnstore = false;
			}
			else
			{
				enable_columnstore =
					DatumGetBool(create_table_info.with_clauses[CreateTableFlagColumnstore].parsed);
			}

			if (enable_columnstore)
			{
				Hypertable *ht = ts_hypertable_get_by_id(ht_id);
				ts_cm_functions->columnstore_setup(ht, create_table_info.with_clauses);
			}
		}
	}
}

static void
process_alter_column_type_start(ParseState *pstate, Hypertable *ht, AlterTableCmd *cmd)
{
	int i;

	/* check if it's a partitioning column */
	for (i = 0; i < ht->space->num_dimensions; i++)
	{
		Dimension *dim = &ht->space->dimensions[i];

		if (IS_CLOSED_DIMENSION(dim) &&
			strncmp(NameStr(dim->fd.column_name), cmd->name, NAMEDATALEN) == 0)
		{
			ereport(ERROR,
					(errcode(ERRCODE_TS_OPERATION_NOT_SUPPORTED),
					 errmsg("cannot change the type of a hash-partitioned column")));
		}

		if (dim->partitioning != NULL &&
			strncmp(NameStr(dim->fd.column_name), cmd->name, NAMEDATALEN) == 0)
		{
			ereport(ERROR,
					(errcode(ERRCODE_TS_OPERATION_NOT_SUPPORTED),
					 errmsg("cannot change the type of a column with a custom partitioning "
							"function")));
		}
	}

	/*
	 * Check if column has statistics enabled on it, if yes we need to check that the
	 * new type is a permissible type.
	 */
	Form_chunk_column_stats form =
		ts_chunk_column_stats_lookup(ht->fd.id, INVALID_CHUNK_ID, cmd->name);

	if (form != NULL)
	{
		ColumnDef *def = (ColumnDef *) cmd->def;
		TypeName *typeName = def->typeName;
		Oid newtypid = typenameTypeId(pstate, typeName);

		/*
		 * We only support a subset of types for ranges right now. If it's a
		 * supported type and ranges have been calculated then we should
		 * still be able to use them for chunk exclusion.
		 *
		 * So, we only do a basic check for compatible new data type. Nothing
		 * else needs to be done.
		 */
		switch (newtypid)
		{
			case INT2OID:
			case INT4OID:
			case INT8OID:
			case TIMESTAMPOID:
			case TIMESTAMPTZOID:
			case DATEOID:
				break;
			default:
				ereport(ERROR,
						(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						 errmsg("data type \"%s\" unsupported for statistics calculation",
								format_type_be(newtypid)),
						 errhint("Integer-like, timestamp-like data types supported currently."
								 " Disable the stats using disable_column_stats function"
								 " before changing the type")));
		}
	}

	if (is_granular_refresh_tracking_column(ht, cmd->name))
	{
		ereport(ERROR,
				(errcode(ERRCODE_TS_OPERATION_NOT_SUPPORTED),
				 errmsg("cannot change type of column \"%s\" used to set up granular refresh",
						cmd->name),
				 errdetail("Granular refresh on hypertable \"%s\" tracks changes using this "
						   "column.",
						   get_rel_name(ht->main_table_relid))));
	}
}

static void
process_alter_column_type_end(Hypertable *ht, AlterTableCmd *cmd)
{
	Dimension *dim =
		ts_hyperspace_get_mutable_dimension_by_name(ht->space, DIMENSION_TYPE_ANY, cmd->name);

	if (NULL == dim)
	{
		return;
	}

	/* Use the column's actual type, not a lookup of the unqualified type name */
	AttrNumber attnum = get_attnum(ht->main_table_relid, cmd->name);
	Ensure(attnum != InvalidAttrNumber, "column \"%s\" not found", cmd->name);
	Oid new_type = get_atttype(ht->main_table_relid, attnum);

	ts_dimension_set_type(dim, new_type);
	ts_process_utility_set_expect_chunk_modification(true);
	ts_chunk_recreate_all_constraints_for_dimension(ht, dim->fd.id);
	ts_process_utility_set_expect_chunk_modification(false);
}

static void
process_altertable_clusteron_end(Hypertable *ht, AlterTableCmd *cmd)
{
	Oid index_relid = ts_get_relation_relid(NameStr(ht->fd.schema_name), cmd->name, true);

	/* If this is part of changing the type of a column that is used in a clustered index
	 * the above lookup might fail. But in this case we don't need to mark the index clustered
	 * as postgres takes care of that already */
	if (!OidIsValid(index_relid))
	{
		return;
	}

	List *chunk_indexes = ts_chunk_index_get_mappings(ht, index_relid);
	ListCell *lc;

	foreach (lc, chunk_indexes)
	{
		ChunkIndexMapping *cim = lfirst(lc);

		ts_chunk_index_mark_clustered(cim->chunkoid, cim->indexoid);
	}
}

/*
 * Generic function to recurse ALTER TABLE commands to chunks.
 *
 * Call with foreach_chunk().
 */
static void
process_altertable_chunk(Hypertable *ht, Oid chunk_relid, void *arg)
{
	AlterTableCmd *cmd = arg;

	/* Don't propagate ALTER TABLE SET to foreign tables */
	if (get_rel_relkind(chunk_relid) == RELKIND_FOREIGN_TABLE &&
		(cmd->subtype == AT_SetOptions || cmd->subtype == AT_ResetOptions ||
		 cmd->subtype == AT_SetRelOptions || cmd->subtype == AT_ReplaceRelOptions ||
		 cmd->subtype == AT_ResetRelOptions))
	{
		return;
	}

	ts_alter_table_with_event_trigger(chunk_relid, NULL, list_make1(cmd), false);
}

/*
 * Recurse ENABLE/DISABLE TRIGGER to chunks.
 *
 * Only row triggers are cloned to chunks, so a command naming a specific
 * trigger must be skipped on chunks that do not have it (e.g. statement-level
 * triggers, which live only on the hypertable root). The ALL/USER variants
 * carry no name and apply to whatever triggers a chunk has.
 */
static void
process_altertable_chunk_trigger(Hypertable *ht, Oid chunk_relid, void *arg)
{
	AlterTableCmd *cmd = arg;

	if (cmd->name != NULL && !OidIsValid(get_trigger_oid(chunk_relid, cmd->name, true)))
	{
		return;
	}

	ts_alter_table_with_event_trigger(chunk_relid, NULL, list_make1(cmd), false);
}

static void
process_altertable_chunk_replica_identity(Hypertable *ht, Oid chunk_relid, void *arg)
{
	AlterTableCmd *cmd = castNode(AlterTableCmd, copyObject(arg));
	ReplicaIdentityStmt *stmt = castNode(ReplicaIdentityStmt, cmd->def);
	char relkind = get_rel_relkind(chunk_relid);

	/* If this is not a local chunk (e.g., it is foreign table representing a
	 * data node or OSM chunk), then we don't set replica identity locally */
	if (relkind != RELKIND_RELATION)
	{
		return;
	}

	if (stmt->identity_type == REPLICA_IDENTITY_INDEX)
	{
		Chunk *chunk = ts_chunk_get_by_relid(chunk_relid, true);
		Oid hyper_schema_oid = get_rel_namespace(ht->main_table_relid);
		Oid hyper_index_oid = get_relname_relid(stmt->name, hyper_schema_oid);

		Assert(OidIsValid(hyper_index_oid));

		Relation chunk_rel = table_open(chunk_relid, AccessExclusiveLock);
		Oid chunk_index_relid =
			ts_chunk_index_get_by_hypertable_indexrelid(chunk_rel, hyper_index_oid);
		table_close(chunk_rel, NoLock);
		if (!OidIsValid(chunk_index_relid))
		{
			elog(ERROR,
				 "chunk \"%s.%s\" has no index corresponding to hypertable index \"%s\"",
				 ts_chunk_get_schema_name(chunk),
				 ts_chunk_get_table_name(chunk),
				 stmt->name);
		}

		stmt->name = get_rel_name(chunk_index_relid);
	}

	ts_alter_table_with_event_trigger(chunk_relid, NULL, list_make1(cmd), false);
}

static void
process_altertable_replica_identity(Hypertable *ht, AlterTableCmd *cmd)
{
	ReplicaIdentityStmt *stmt = castNode(ReplicaIdentityStmt, cmd->def);

	if (stmt->identity_type == REPLICA_IDENTITY_INDEX)
	{
		Oid hyper_schema_oid = get_rel_namespace(ht->main_table_relid);
		Oid hyper_index_oid;

		hyper_index_oid = get_relname_relid(stmt->name, hyper_schema_oid);

		if (!OidIsValid(hyper_index_oid))
		{
			ereport(ERROR,
					(errcode(ERRCODE_UNDEFINED_OBJECT),
					 errmsg("index \"%s\" for table \"%s.%s\" does not exist",
							stmt->name,
							NameStr(ht->fd.schema_name),
							NameStr(ht->fd.table_name))));
		}
	}

	foreach_chunk(ht, process_altertable_chunk_replica_identity, cmd, false);
}

static void
process_altertable_set_tablespace_end(Hypertable *ht, AlterTableCmd *cmd)
{
	NameData tspc_name;
	Tablespaces *tspcs;

	namestrcpy(&tspc_name, cmd->name);

	tspcs = ts_tablespace_scan(ht->fd.id);

	if (tspcs->num_tablespaces > 1)
	{
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("cannot set new tablespace when multiple tablespaces are attached to "
						"hypertable \"%s\"",
						get_rel_name(ht->main_table_relid)),
				 errhint("Detach tablespaces before altering the hypertable.")));
	}

	if (tspcs->num_tablespaces == 1)
	{
		Assert(ts_hypertable_has_tablespace(ht, tspcs->tablespaces[0].tablespace_oid));
		ts_tablespace_delete(ht->fd.id, NameStr(tspcs->tablespaces[0].fd.tablespace_name));
	}

	ts_tablespace_attach_internal(&tspc_name, ht->main_table_relid, true);
	foreach_chunk(ht, process_altertable_chunk, cmd, true);
}

static void
process_altertable_end_index(Node *parsetree, CollectedCommand *cmd)
{
	AlterTableStmt *stmt = (AlterTableStmt *) parsetree;
	Oid indexrelid;
	Oid tablerelid;
	Cache *hcache;
	Hypertable *ht;

	/* Use the index PostgreSQL altered, the name may resolve differently now */
	if (cmd->type != SCT_AlterTable || !OidIsValid(cmd->d.alterTable.objectId))
	{
		return;
	}

	indexrelid = cmd->d.alterTable.objectId;
	tablerelid = IndexGetRelation(indexrelid, true);

	if (!OidIsValid(tablerelid))
	{
		return;
	}

	ht = ts_hypertable_cache_get_cache_and_entry(tablerelid, CACHE_FLAG_MISSING_OK, &hcache);

	if (NULL != ht)
	{
		ListCell *lc;

		foreach (lc, stmt->cmds)
		{
			AlterTableCmd *cmd = (AlterTableCmd *) lfirst(lc);

			switch (cmd->subtype)
			{
				case AT_SetTableSpace:
					ts_chunk_index_set_tablespace(ht, indexrelid, cmd->name);
					break;
				default:
					break;
			}
		}
	}

	ts_cache_release(&hcache);
}

static void
process_altertable_chunk_propagate_to_compressed(AlterTableCmd *cmd, Oid relid)
{
	if (ts_relation_is_compressed_chunk_relation(relid))
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("changing tablespace of columnstore chunk is not supported"),
				 errhint("Please use the corresponding chunk on the rowstore hypertable "
						 "instead.")));
	}

	Oid compressed_relid = ts_relation_get_compressed_relid(relid);

	/* set tablespace for compressed chunk */
	if (OidIsValid(compressed_relid))
	{
		ts_alter_table_with_event_trigger(compressed_relid, NULL, list_make1(cmd), false);
	}
}

static DDLResult
process_altertable_start_table(ProcessUtilityArgs *args)
{
	AlterTableStmt *stmt = (AlterTableStmt *) args->parsetree;
	/*
	 * Lock before checking so the checks see the committed catalog state.
	 * Weaker locks are skipped since later code could need to upgrade them.
	 */
	LOCKMODE lockmode = AlterTableGetLockLevel(stmt->cmds);
	Oid reloid =
		AlterTableLookupRelation(stmt,
								 lockmode == AccessExclusiveLock ? AccessExclusiveLock : NoLock);
	Cache *hcache;
	Hypertable *ht;
	ListCell *lc;

	if (!OidIsValid(reloid))
	{
		return DDL_CONTINUE;
	}

	check_chunk_alter_table_operation_allowed(reloid, stmt);

	ht = ts_hypertable_cache_get_cache_and_entry(reloid, CACHE_FLAG_MISSING_OK, &hcache);
	if (ht != NULL)
	{
		ts_hypertable_permissions_check_by_id(ht->fd.id);
		check_continuous_agg_alter_table_allowed(ht, stmt);
		check_alter_table_allowed_on_ht_with_compression(ht, stmt);

		if (!stmt->relation->inh)
		{
			/* only allow ALTER TABLE ... SET (option) with ONLY */
			foreach (lc, stmt->cmds)
			{
				AlterTableCmd *cmd = (AlterTableCmd *) lfirst(lc);
				switch (cmd->subtype)
				{
					case AT_SetRelOptions:
					case AT_ResetRelOptions:
					case AT_ReplaceRelOptions:
					case AT_SetOptions:
					case AT_ResetOptions:
						continue;

					default:
						relation_not_only(stmt->relation);
						break;
				}
			}
		}
	}
	foreach (lc, stmt->cmds)
	{
		AlterTableCmd *cmd = (AlterTableCmd *) lfirst(lc);

		switch (cmd->subtype)
		{
			case AT_AddIndex:
			{
				IndexStmt *istmt = (IndexStmt *) cmd->def;

				Assert(IsA(cmd->def, IndexStmt));

				if (NULL != ht && istmt->isconstraint)
				{
					verify_constraint_hypertable(ht, cmd->def);
				}
			}
			break;
			case AT_SetNotNull:
			case AT_DropNotNull:
				if (ht)
				{
					process_altertable_alter_not_null(ht, cmd);
				}
				break;
			case AT_AddColumn:
			{
				ColumnDef *col;
				ListCell *constraint_lc;

				Assert(IsA(cmd->def, ColumnDef));
				col = (ColumnDef *) cmd->def;
				if (ht && TS_HYPERTABLE_HAS_COMPRESSION_ENABLED(ht))
				{
					check_altertable_add_column_for_compressed(args->parse_state, ht, col);
				}
				if (ht)
				{
					foreach (constraint_lc, col->constraints)
					{
						verify_constraint_hypertable(ht, lfirst(constraint_lc));
					}
				}
				break;
			}
			case AT_DropColumn:
				if (ht)
				{
					process_altertable_drop_column(ht, cmd->name);
				}
				break;
			case AT_AddConstraint:
				Assert(IsA(cmd->def, Constraint));

				if (ht)
				{
					verify_constraint_hypertable(ht, cmd->def);
				}
				break;
			case AT_AlterColumnType:
				Assert(IsA(cmd->def, ColumnDef));

				if (ht)
				{
					process_alter_column_type_start(args->parse_state, ht, cmd);
				}
				break;
			case AT_AttachPartition:
			{
				RangeVar *relation;
				PartitionCmd *partstmt;

				partstmt = (PartitionCmd *) cmd->def;
				relation = partstmt->name;
				Assert(relation);

				if (OidIsValid(ts_hypertable_relid(relation)))
				{
					ereport(ERROR,
							(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							 errmsg("hypertables do not support native "
									"postgres partitioning")));
				}
				break;
			}
			case AT_AddInherit:
			{
				/* A plain table cannot inherit from a hypertable, since the
				 * child would not be a chunk and its rows would be hidden from
				 * queries on the hypertable. */
				RangeVar *parent = castNode(RangeVar, cmd->def);
				Oid parent_relid = RangeVarGetRelid(parent, NoLock, true);

				if (OidIsValid(parent_relid) && ts_is_hypertable(parent_relid))
				{
					ereport(ERROR,
							(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							 errmsg("cannot inherit from hypertable \"%s\"",
									get_rel_name(parent_relid))));
				}
				break;
			}

			case AT_SetRelOptions:
			{
				if (ht != NULL)
				{
					/* If we dealt with the option, we remove it from the
					 * list. We do not set the result variable since there
					 * could be other options that are not dealt with. */
					if (process_altertable_set_options(cmd, ht) == DDL_DONE)
					{
						stmt->cmds = foreach_delete_current(stmt->cmds, lc);
					}
				}
				else
				{
					check_no_timescale_options(cmd, reloid);
				}
				break;
			}
			case AT_ResetRelOptions:
			case AT_ReplaceRelOptions:
				if (ht)
				{
					process_altertable_reset_options(cmd, ht);
				}
				else
				{
					check_no_timescale_options(cmd, reloid);
				}
				break;
			case AT_SetTableSpace:
			case AT_SetLogged:
			case AT_SetUnLogged:
				if (!ht)
				{
					process_altertable_chunk_propagate_to_compressed(cmd, reloid);
				}
				break;
			default:
				break;
		}
	}

	ts_cache_release(&hcache);

	/* If there are any commands remaining in the list, we need to deal with
	 * them. Otherwise, we just skip the rest. */
	return (list_length(stmt->cmds) > 0) ? DDL_CONTINUE : DDL_DONE;
}

static List *
process_altercontinuousagg_set_with(ContinuousAgg *cagg, Oid view_relid, const List *defelems)
{
	WithClauseResult *parse_results;
	List *pg_options = NIL, *other_namespace_options = NIL, *cagg_options = NIL;

	ts_with_clause_filter(defelems, &cagg_options, &other_namespace_options, &pg_options);

	if (list_length(pg_options) > 0)
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("only timescaledb parameters allowed in WITH clause for continuous "
						"aggregate")));
	}

	if (list_length(cagg_options) > 0)
	{
		parse_results = ts_create_materialized_view_with_clause_parse(cagg_options);
		ts_cm_functions->continuous_agg_update_options(cagg, parse_results);
	}
	if (list_length(other_namespace_options) > 0)
	{
		return other_namespace_options;
	}
	else
	{
		return NIL;
	}
}

/* Run an alter table command on a relation */
static void
alter_table_by_relation(RangeVar *relation, AlterTableCmd *cmd)
{
	const Oid relid = RangeVarGetRelid(relation, NoLock, true);
	ts_alter_table_with_event_trigger(relid, NULL, list_make1(cmd), false);
}

/* Run an alter table command on a relation given by name */
static void
alter_table_by_name(Name schema_name, Name table_name, AlterTableCmd *cmd)
{
	alter_table_by_relation(makeRangeVar(NameStr(*schema_name), NameStr(*table_name), -1), cmd);
}

/* Alter a hypertable and do some extra processing */
static void
alter_hypertable_by_id(int32 hypertable_id, AlterTableStmt *stmt, AlterTableCmd *cmd,
					   void (*extra)(Hypertable *, AlterTableCmd *))
{
	Cache *hcache = ts_hypertable_cache_pin();
	Hypertable *ht = ts_hypertable_cache_get_entry_by_id(hcache, hypertable_id);
	Assert(ht); /* Broken continuous aggregate */
	ts_hypertable_permissions_check_by_id(ht->fd.id);
	check_alter_table_allowed_on_ht_with_compression(ht, stmt);
	relation_not_only(stmt->relation);
	ts_alter_table_with_event_trigger(ht->main_table_relid, NULL, list_make1(cmd), false);
	(*extra)(ht, cmd);
	ts_cache_release(&hcache);
}

static DDLResult
process_altertable_start_matview(ProcessUtilityArgs *args)
{
	AlterTableStmt *stmt = (AlterTableStmt *) args->parsetree;
	const Oid view_relid = RangeVarGetRelid(stmt->relation, NoLock, true);
	ContinuousAgg *cagg;
	ListCell *lc;

	DDLResult ddl_res = DDL_DONE;
	if (!OidIsValid(view_relid))
	{
		return DDL_CONTINUE;
	}

	cagg = ts_continuous_agg_find_by_relid(view_relid);

	if (cagg == NULL)
	{
		return DDL_CONTINUE;
	}

	ts_cagg_permissions_check(view_relid, GetUserId());

	/*
	 * CAgg add column handler.
	 * Split `stmt->cmds` into the GENERATED ALWAYS AS and everything else
	 * (handled by the switch below). Process all ADD COLUMNs at once since
	 * they require a rewrite of the view, and doing them one by one would
	 * be inefficient.
	 */
	{
		List *addcol_cmds = NIL;
		List *other_cmds = NIL;
		foreach (lc, stmt->cmds)
		{
			AlterTableCmd *cmd = (AlterTableCmd *) lfirst(lc);
			if (cmd->subtype == AT_AddColumn)
			{
				addcol_cmds = lappend(addcol_cmds, cmd);
			}
			else
			{
				other_cmds = lappend(other_cmds, cmd);
			}
		}

		if (addcol_cmds != NIL)
		{
			AlterTableStmt addcol_stmt = *stmt;
			addcol_stmt.cmds = addcol_cmds;
			ts_cm_functions->continuous_agg_add_column(cagg, &addcol_stmt);
			CommandCounterIncrement();

			stmt->cmds = other_cmds;
		}
	}

	foreach (lc, stmt->cmds)
	{
		AlterTableCmd *cmd = (AlterTableCmd *) lfirst(lc);

		switch (cmd->subtype)
		{
			case AT_SetRelOptions:
				if (!IsA(cmd->def, List))
				{
					ereport(ERROR,
							(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							 errmsg("expected set options to contain a list")));
				}
				List *other_namespace_opt =
					process_altercontinuousagg_set_with(cagg, view_relid, (List *) cmd->def);
				/* pass on SET options to other extensions like timescaledb-lake. only if
				 * there are additional PG related ones, we error out
				 */
				if (other_namespace_opt != NIL)
				{
					cmd->def = (Node *) other_namespace_opt;
					ddl_res = DDL_CONTINUE;
				}
				break;

			case AT_ChangeOwner:
				alter_table_by_relation(stmt->relation, cmd);
				alter_table_by_name(&cagg->data.partial_view_schema,
									&cagg->data.partial_view_name,
									cmd);
				alter_table_by_name(&cagg->data.direct_view_schema,
									&cagg->data.direct_view_name,
									cmd);
				alter_hypertable_by_id(cagg->data.mat_hypertable_id,
									   stmt,
									   cmd,
									   process_altertable_change_owner);
				break;

			case AT_SetTableSpace:
				alter_hypertable_by_id(cagg->data.mat_hypertable_id,
									   stmt,
									   cmd,
									   process_altertable_set_tablespace_end);
				break;

			default:
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("cannot alter only SET options of a continuous "
								"aggregate")));
		}
	}
	return ddl_res;
}

static DDLResult
process_altertable_start_view(ProcessUtilityArgs *args)
{
	AlterTableStmt *stmt = (AlterTableStmt *) args->parsetree;
	Oid relid = AlterTableLookupRelation(stmt, NoLock);
	ContinuousAgg *cagg;
	ContinuousAggViewType vtyp;
	const char *view_name;
	const char *view_schema;

	/* Check if this is a materialized view and give error if it is. */
	cagg = ts_continuous_agg_find_by_relid(relid);

	if (cagg)
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot alter continuous aggregate using ALTER VIEW"),
				 errhint("Use ALTER MATERIALIZED VIEW to alter a continuous aggregate.")));
	}

	/* Check if this is an internal view of a continuous aggregate and give
	 * error if attempts are made to alter them. */
	view_name = get_rel_name(relid);
	view_schema = get_namespace_name(get_rel_namespace(relid));
	cagg = ts_continuous_agg_find_by_view_name(view_schema, view_name, ContinuousAggAnyView);

	if (cagg == NULL)
	{
		return DDL_CONTINUE;
	}

	vtyp = ts_continuous_agg_view_type(&cagg->data, view_schema, view_name);

	if (vtyp == ContinuousAggPartialView || vtyp == ContinuousAggDirectView)
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot alter the internal view of a continuous aggregate")));
	}

	return DDL_DONE;
}

static DDLResult
process_altertable_start(ProcessUtilityArgs *args)
{
	AlterTableStmt *stmt = (AlterTableStmt *) args->parsetree;
	switch (stmt->objtype)
	{
		case OBJECT_TABLE:
			return process_altertable_start_table(args);
		case OBJECT_MATVIEW:
			return process_altertable_start_matview(args);
		case OBJECT_VIEW:
			return process_altertable_start_view(args);
		case OBJECT_TYPE:
		{
			/* Without CASCADE PostgreSQL rejects changes to types of typed tables */
			ListCell *lc;
			foreach (lc, stmt->cmds)
			{
				if (lfirst_node(AlterTableCmd, lc)->behavior == DROP_CASCADE)
				{
					check_alter_composite_type_allowed(AlterTableLookupRelation(stmt, NoLock));
					break;
				}
			}
			return DDL_CONTINUE;
		}
		default:
			return DDL_CONTINUE;
	}
}

static void
process_altertable_end_subcmd(Hypertable *ht, Node *parsetree, ObjectAddress *obj)
{
	AlterTableCmd *cmd = (AlterTableCmd *) parsetree;

	Assert(IsA(parsetree, AlterTableCmd));

	switch (cmd->subtype)
	{
		case AT_ChangeOwner:
			process_altertable_change_owner(ht, cmd);
			break;
		case AT_AddIndexConstraint:
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("hypertables do not support adding a constraint "
							"using an existing index")));
			break;
		case AT_AddIndex:
		{
			IndexStmt *stmt = (IndexStmt *) cmd->def;
			const char *idxname = stmt->idxname;

			Assert(IsA(cmd->def, IndexStmt));

			Assert(stmt->isconstraint);

			if (idxname == NULL)
			{
				idxname = get_rel_name(obj->objectId);
			}

			process_altertable_add_constraint(ht, cmd, idxname);
		}
		break;
		case AT_AddConstraint:
		{
			Constraint *stmt = (Constraint *) cmd->def;
			const char *conname = stmt->conname;

			Assert(IsA(cmd->def, Constraint));

			if (conname == NULL)
			{
				conname = get_rel_name(obj->objectId);
			}

			/*
			 * Implicit constraints (e.g., those created by PRIMARY KEY or UNIQUE
			 * constraints) have already been processed when the index was created.
			 * These will have no objectId in the ObjectAddress passed to this
			 * function and no conname.
			 */
			if (conname)
			{
				process_altertable_add_constraint(ht, cmd, conname);
			}
		}
		break;
		case AT_AlterColumnType:
			Assert(IsA(cmd->def, ColumnDef));
			process_alter_column_type_end(ht, cmd);
			break;
		case AT_EnableTrig:
		case AT_EnableAlwaysTrig:
		case AT_EnableReplicaTrig:
		case AT_DisableTrig:
		case AT_EnableTrigAll:
		case AT_DisableTrigAll:
		case AT_EnableTrigUser:
		case AT_DisableTrigUser:
			foreach_chunk(ht, process_altertable_chunk_trigger, cmd, false);
			break;
		case AT_ClusterOn:
			process_altertable_clusteron_end(ht, cmd);
			break;
		case AT_ReplicaIdentity:
			process_altertable_replica_identity(ht, cmd);
			break;
		case AT_EnableRule:
		case AT_EnableAlwaysRule:
		case AT_EnableReplicaRule:
		case AT_DisableRule:
			/* should never actually get here but just in case */
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("hypertables do not support rules")));
			/* Break here to silence compiler */
			break;
		case AT_AlterConstraint:
			process_altertable_alter_constraint_end(ht, cmd);
			break;
		case AT_ValidateConstraint:
			process_altertable_validate_constraint_end(ht, cmd);
			break;
		case AT_SetLogged:
		case AT_SetUnLogged:
			foreach_chunk(ht, process_altertable_chunk, cmd, true);
			break;
		case AT_DropCluster:
		case AT_SetNotNull:
		case AT_DropNotNull:
		case AT_SetRelOptions:
		case AT_ResetRelOptions:
		case AT_ReplaceRelOptions:
		case AT_DropOids:
		case AT_SetOptions:
		case AT_ResetOptions:
		case AT_ReAddStatistics:
		case AT_SetCompression:
			foreach_chunk(ht, process_altertable_chunk, cmd, false);
			break;
		case AT_SetTableSpace:
			process_altertable_set_tablespace_end(ht, cmd);
			break;
		case AT_AddInherit:
		case AT_DropInherit:
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("hypertables do not support inheritance")));
		case AT_SetStatistics:
		case AT_SetStorage:
		case AT_ColumnDefault:
		case AT_CookedColumnDefault:
		case AT_AddOf:
		case AT_DropOf:
		case AT_AddIdentity:
		case AT_SetIdentity:
		case AT_DropIdentity:
			/* all of the above are handled by default recursion */
			break;
		case AT_EnableRowSecurity:
		case AT_DisableRowSecurity:
		case AT_ForceRowSecurity:
		case AT_NoForceRowSecurity:
			/* RLS commands should not recurse to chunks */
			break;
		case AT_ReAddConstraint:
		case AT_ReAddIndex:

			/*
			 * all of the above are internal commands that are hit in tests
			 * and correctly handled
			 */
			break;
		case AT_AddColumn:
			/* this is handled for compressed hypertables by tsl code */
			break;
		case AT_DropColumn:
		case AT_DropExpression:

			/*
			 * adding and dropping columns handled in
			 * process_altertable_start_table
			 */
			break;
		case AT_DropConstraint:
			/* drop constraints handled by process_ddl_sql_drop */
			break;
		case AT_ReAddComment:			   /* internal command never hit in our test
											* code, so don't know how to handle */
		case AT_AddColumnToView:		   /* only used with views */
		case AT_AlterColumnGenericOptions: /* only used with foreign tables */
		case AT_GenericOptions:			   /* only used with foreign tables */
		case AT_ReAddDomainConstraint:	   /* We should handle this in future,
											* new subset of constraints in PG11
											* currently not hit in test code */
		case AT_AttachPartition:		   /* handled in
											* process_altertable_start_table but also
											* here as failsafe */
		case AT_DetachPartition:
		case AT_DetachPartitionFinalize:
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("operation not supported on hypertables %d", cmd->subtype)));
			break;
		default:
			break;
	}
	/* column drops reach the columnstore code from the sql_drop event */
	if (ts_cm_functions->process_altertable_cmd && cmd->subtype != AT_DropColumn)
	{
		ts_cm_functions->process_altertable_cmd(ht, cmd);
	}
}

static void
process_altertable_end_subcmds(Hypertable *ht, List *cmds)
{
	ListCell *lc;

	foreach (lc, cmds)
	{
		CollectedATSubcmd *cmd = lfirst(lc);

		process_altertable_end_subcmd(ht, cmd->parsetree, &cmd->address);
	}
}

static void
process_altertable_end_table(Node *parsetree, CollectedCommand *cmd)
{
	AlterTableStmt *stmt = (AlterTableStmt *) parsetree;
	Oid relid;
	Cache *hcache;
	Hypertable *ht;

	Assert(IsA(stmt, AlterTableStmt));

	/* Use the relation PostgreSQL altered, the name may resolve differently now */
	if (cmd->type != SCT_AlterTable)
	{
		return;
	}

	relid = cmd->d.alterTable.objectId;

	if (!OidIsValid(relid))
	{
		return;
	}

	ht = ts_hypertable_cache_get_cache_and_entry(relid, CACHE_FLAG_MISSING_OK, &hcache);

	if (ht)
	{
		switch (cmd->type)
		{
			case SCT_Simple:
				process_altertable_end_subcmd(ht,
											  linitial(stmt->cmds),
											  &cmd->d.simple.secondaryObject);
				break;
			case SCT_AlterTable:
				process_altertable_end_subcmds(ht, cmd->d.alterTable.subcmds);
				break;
			default:
				break;
		}
	}

	/*
	 * Check any ALTER TABLE command is adding a FOREIGN KEY constraint
	 * referencing a hypertable.
	 */
	if (cmd->type == SCT_AlterTable)
	{
		ListCell *lc;

		foreach (lc, cmd->d.alterTable.subcmds)
		{
			CollectedATSubcmd *collected = lfirst(lc);
			AlterTableCmd *subcmd = castNode(AlterTableCmd, collected->parsetree);

			if (subcmd->subtype != AT_AddConstraint || !IsA(subcmd->def, Constraint) ||
				castNode(Constraint, subcmd->def)->contype != CONSTR_FOREIGN ||
				collected->address.classId != ConstraintRelationId)
			{
				continue;
			}

			/* Take the referenced table from the created constraint, not by name */
			HeapTuple contup =
				SearchSysCache1(CONSTROID, ObjectIdGetDatum(collected->address.objectId));
			if (!HeapTupleIsValid(contup))
			{
				continue;
			}
			Oid confrelid = ((Form_pg_constraint) GETSTRUCT(contup))->confrelid;
			ReleaseSysCache(contup);

			Hypertable *pk =
				ts_hypertable_cache_get_entry(hcache, confrelid, CACHE_FLAG_MISSING_OK);
			if (pk)
			{
				if (ht && !is_partitioning_allowed(ht->main_table_relid))
				{
					ereport(ERROR,
							(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							 errmsg("hypertables cannot be used as foreign key references of "
									"hypertables")));
				}
				ts_fk_propagate(relid, pk);
			}
		}
	}

	ts_cache_release(&hcache);
}

static void
process_altertable_end(Node *parsetree, CollectedCommand *cmd)
{
	AlterTableStmt *stmt = (AlterTableStmt *) parsetree;

	switch (stmt->objtype)
	{
		case OBJECT_TABLE:
			process_altertable_end_table(parsetree, cmd);
			break;
		case OBJECT_INDEX:
			process_altertable_end_index(parsetree, cmd);
			break;
		default:
			break;
	}
}

static DDLResult
process_create_trigger_start(ProcessUtilityArgs *args)
{
	CreateTrigStmt *stmt = (CreateTrigStmt *) args->parsetree;
	Cache *hcache;
	Hypertable *ht;
	ObjectAddress PG_USED_FOR_ASSERTS_ONLY address;
	Oid relid = RangeVarGetRelid(stmt->relation, NoLock, true);
	int16 tgtype;

	TRIGGER_CLEAR_TYPE(tgtype);
	if (stmt->row)
	{
		TRIGGER_SETT_ROW(tgtype);
	}
	tgtype |= stmt->timing;
	tgtype |= stmt->events;

	hcache = ts_hypertable_cache_pin();
	ht = ts_hypertable_cache_get_entry(hcache, relid, CACHE_FLAG_MISSING_OK);
	if (ht == NULL)
	{
		ts_cache_release(&hcache);
		/* check if it's a cagg. We don't support triggers on them yet */
		if (ts_continuous_agg_find_by_relid(relid) != NULL)
		{
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("triggers are not supported on continuous aggregate")));
		}

		if (stmt->transitionRels)
		{
			if (ts_chunk_get_by_relid(relid, false) != NULL)
			{
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("triggers with transition tables are not supported on "
								"hypertable chunks")));
			}
		}
		return DDL_CONTINUE;
	}

	/*
	 * We do not support ROW triggers with transition tables on hypertables
	 * since these are not supported on inheritance children, and we use
	 * inheritance for our chunks (it is actually not supported for
	 * declarative partition tables either).
	 */
	if (stmt->transitionRels && TRIGGER_FOR_ROW(tgtype))
	{
		ts_cache_release(&hcache);
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("ROW triggers with transition tables are not supported on hypertables")));
	}

	/*
	 * We currently don't support delete triggers with transition tables on
	 * compressed tables because deleting a complete segment will not build
	 * a transition table for the delete.
	 */
	if (stmt->transitionRels && TRIGGER_FOR_DELETE(tgtype) &&
		TS_HYPERTABLE_HAS_COMPRESSION_ENABLED(ht))
	{
		ts_cache_release(&hcache);
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("DELETE triggers with transition tables not supported")));
	}

	/*
	 * If it is not a ROW trigger, we do not need to create the ROW triggers
	 * on the chunks, so we can return early.
	 */
	if (!stmt->row)
	{
		ts_cache_release(&hcache);
		return DDL_CONTINUE;
	}

	address = ts_hypertable_create_trigger(ht, stmt, args->query_string);
	Assert(OidIsValid(address.objectId));

	ts_cache_release(&hcache);
	return DDL_DONE;
}

static DDLResult
process_create_rule_start(ProcessUtilityArgs *args)
{
	RuleStmt *stmt = (RuleStmt *) args->parsetree;

	if (!OidIsValid(ts_hypertable_relid(stmt->relation)))
	{
		return DDL_CONTINUE;
	}

	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("hypertables do not support rules")));

	return DDL_CONTINUE;
}

/*
 * Update the owner of a background job given by a heap tuple.
 *
 * Note that there is no check for correct privileges here and this is the
 * responsibility of the caller.
 */
static void
ts_bgw_job_update_owner(Relation rel, HeapTuple tuple, TupleDesc tupledesc, Oid newrole_oid)
{
	bool isnull[Natts_bgw_job];
	Datum values[Natts_bgw_job];
	bool replace[Natts_bgw_job] = { false };
	HeapTuple new_tuple;

	heap_deform_tuple(tuple, tupledesc, values, isnull);

	if (DatumGetObjectId(values[AttrNumberGetAttrOffset(Anum_bgw_job_owner)]) != newrole_oid)
	{
		values[AttrNumberGetAttrOffset(Anum_bgw_job_owner)] = ObjectIdGetDatum(newrole_oid);
		replace[AttrNumberGetAttrOffset(Anum_bgw_job_owner)] = true;
		new_tuple = heap_modify_tuple(tuple, tupledesc, values, isnull, replace);
		ts_catalog_update(rel, new_tuple);
		heap_freetuple(new_tuple);
	}
}

static DDLResult
process_reassign_owned_start(ProcessUtilityArgs *args)
{
	ReassignOwnedStmt *stmt = (ReassignOwnedStmt *) args->parsetree;
	List *role_ids = roleSpecsToIds(stmt->roles);
	ScanIterator iterator =
		ts_scan_iterator_create(BGW_JOB, RowExclusiveLock, CurrentMemoryContext);
	ts_scanner_foreach(&iterator)
	{
		bool should_free, isnull;
		TupleInfo *ti = ts_scan_iterator_tuple_info(&iterator);
		Datum value = slot_getattr(ti->slot, Anum_bgw_job_owner, &isnull);
		if (!isnull && list_member_oid(role_ids, DatumGetObjectId(value)))
		{
			Oid newrole_oid = get_rolespec_oid(stmt->newrole, false);
			HeapTuple tuple = ts_scanner_fetch_heap_tuple(ti, false, &should_free);

			/* We do not need to check privileges here since ReassignOwnedObjects() will check
			 * the privileges and error out if they are not correct. */
			ts_bgw_job_update_owner(ti->scanrel, tuple, ts_scanner_get_tupledesc(ti), newrole_oid);

			if (should_free)
			{
				heap_freetuple(tuple);
			}
		}
	}
	return DDL_CONTINUE;
}

static void
check_no_timescale_options(AlterTableCmd *cmd, Oid reloid)
{
	List *pg_options = NIL, *compress_options = NIL;
	Ensure(IsA(cmd->def, List), "wrong node type used as ALTER TABLE command definition");
	List *inpdef = (List *) cmd->def;
	ts_with_clause_filter(inpdef, &compress_options, NULL, &pg_options);

	if (compress_options != NIL)
	{
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("timescaledb table options can only be specified for hypertables"),
				 errdetail("%s is not a hypertable", get_rel_name(reloid))));
	}
}

/* ALTER TABLE <name> SET ( timescaledb.compress, ...) */
static DDLResult
process_altertable_set_options(AlterTableCmd *cmd, Hypertable *ht)
{
	List *pg_options = NIL, *tsdb_options = NIL;
	WithClauseResult *parse_results = NULL;

	/* split postgres and timescaledb options */
	ts_with_clause_filter(castNode(List, cmd->def), &tsdb_options, NULL, &pg_options);

	if (!tsdb_options)
	{
		return DDL_CONTINUE;
	}

	parse_results = ts_alter_table_with_clause_parse(tsdb_options);

	if (ht && !parse_results[AlterTableFlagChunkTimeInterval].is_default)
	{
		Dimension *dim = ts_hyperspace_get_mutable_dimension(ht->space, DIMENSION_TYPE_OPEN, 0);
		Ensure(dim, "hypertable without open dimension");
		Oid time_type = get_atttype(dim->main_table_relid, dim->column_attno);
		Oid interval_type = InvalidOid;
		Datum interval =
			ts_create_table_parse_interval_value(parse_results[AlterTableFlagChunkTimeInterval],
												 time_type,
												 &interval_type);

		int64 chunk_interval = ts_interval_value_to_internal(interval, interval_type);
		ts_dimension_set_chunk_interval(dim, chunk_interval);
	}

	if (!parse_results[AlterTableFlagColumnstore].is_default ||
		!parse_results[AlterTableFlagOrderBy].is_default ||
		!parse_results[AlterTableFlagSegmentBy].is_default ||
		!parse_results[AlterTableFlagCompressChunkTimeInterval].is_default ||
		!parse_results[AlterTableFlagIndex].is_default ||
		!parse_results[AlterTableFlagDirectCompress].is_default ||
		!parse_results[AlterTableFlagDirectCompressScheduleInterval].is_default)
	{
		ts_cm_functions->process_compress_table(ht, parse_results);
	}

	if (ht && (!parse_results[AlterTableFlagGranularRefreshColumn].is_default ||
			   !parse_results[AlterTableFlagGranularRefreshStartOffset].is_default ||
			   !parse_results[AlterTableFlagGranularRefreshEndOffset].is_default ||
			   !parse_results[AlterTableFlagCaggEnableGranularRefresh].is_default))
	{
		ts_cm_functions->process_granular_refresh_options(ht, parse_results);
	}

	cmd->def = (Node *) pg_options;

	return cmd->def ? DDL_CONTINUE : DDL_DONE;
}

static DDLResult
process_altertable_reset_options(AlterTableCmd *cmd, Hypertable *ht)
{
	List *pg_options = NIL, *tsdb_options = NIL;
	WithClauseResult *parse_results = NULL;

	/* split postgres and timescaledb options */
	ts_with_clause_filter(castNode(List, cmd->def), &tsdb_options, NULL, &pg_options);

	if (!tsdb_options)
	{
		return DDL_CONTINUE;
	}

	parse_results = ts_alter_table_reset_with_clause_parse(tsdb_options);
	if (parse_results[AlterTableFlagOrderBy].is_default &&
		parse_results[AlterTableFlagSegmentBy].is_default &&
		parse_results[AlterTableFlagIndex].is_default)
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("only columnstore options segmentby and orderby can be reset")));
	}

	CompressionSettings *settings = ts_compression_settings_get(ht->main_table_relid);
	if (!settings)
	{
		return DDL_CONTINUE;
	}

	if (!parse_results[AlterTableFlagSegmentBy].is_default)
	{
		settings->fd.segmentby = NULL;
	}

	if (!parse_results[AlterTableFlagOrderBy].is_default)
	{
		settings->fd.index = ts_remove_orderby_sparse_index(settings);
		settings->fd.orderby = NULL;
		settings->fd.orderby_desc = NULL;
		settings->fd.orderby_nullsfirst = NULL;
	}

	if (!parse_results[AlterTableFlagIndex].is_default)
	{
		settings->fd.index = NULL;
		ts_add_orderby_sparse_index(settings);
	}

	ts_compression_settings_update(settings);

	return DDL_CONTINUE;
}

static DDLResult
process_viewstmt(ProcessUtilityArgs *args)
{
	ViewStmt *stmt = castNode(ViewStmt, args->parsetree);
	List *pg_options = NIL;
	List *cagg_options = NIL;

	/* Check if user is passing continuous aggregate parameters and print a
	 * useful error message if that is the case. */
	ts_with_clause_filter(stmt->options, &cagg_options, NULL, &pg_options);
	if (cagg_options)
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot create continuous aggregate with CREATE VIEW"),
				 errhint("Use CREATE MATERIALIZED VIEW to create a continuous aggregate.")));
	}
	return DDL_CONTINUE;
}

static DDLResult
process_create_table_as(ProcessUtilityArgs *args)
{
	CreateTableAsStmt *stmt = castNode(CreateTableAsStmt, args->parsetree);
	WithClauseResult *parse_results = NULL;
	bool is_cagg = false;
	List *pg_options = NIL, *cagg_options = NIL, *other_namespace_options = NIL;

	if (stmt->objtype == OBJECT_MATVIEW)
	{
		/* Check for creation of continuous aggregate */
		ts_with_clause_filter(stmt->into->options,
							  &cagg_options,
							  &other_namespace_options,
							  &pg_options);

		if (cagg_options)
		{
			parse_results = ts_create_materialized_view_with_clause_parse(cagg_options);
			is_cagg = DatumGetBool(parse_results[CreateMaterializedViewFlagContinuous].parsed);
		}

		if (!is_cagg)
		{
			return DDL_CONTINUE;
		}

		if (pg_options != NIL)
		{
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("unsupported combination of storage parameters"),
					 errdetail("A continuous aggregate does not support standard storage "
							   "parameters."),
					 errhint("Use only parameters with the \"timescaledb.\" prefix when "
							 "creating a continuous aggregate.")));
		}
		if (other_namespace_options)
		{
			ereport(ERROR,
					(errcode(ERRCODE_UNDEFINED_COLUMN),
					 errmsg("non \"timescaledb\" namespace options can be set only via ALTER")));
		}
		if (!stmt->into->skipData)
		{
			PreventInTransactionBlock(args->context == PROCESS_UTILITY_TOPLEVEL,
									  "CREATE MATERIALIZED VIEW ... WITH DATA");
		}

		return ts_cm_functions->process_cagg_viewstmt(args->parsetree,
													  args->query_string,
													  args->pstmt,
													  parse_results);
	}

	return DDL_CONTINUE;
}

/*
 * Get the default partition column from the column definitions. The default
 * partition column is the first column of type TIMESTAMP/TZ.
 */
static char *
get_default_partition_column_by_definitions(List *definitions)
{
	char *column_name = NULL;
	ListCell *lc, *lc2;

	foreach (lc, definitions)
	{
		Node *node = lfirst(lc);
		if (!IsA(node, ColumnDef))
		{
			continue;
		}

		ColumnDef *coldef = castNode(ColumnDef, node);

		if (coldef->typeName->names == NIL)
		{
			continue;
		}

		foreach (lc2, coldef->typeName->names)
		{
			char *typename = strVal(lfirst(lc2));
			if (strstr(typename, "timestamp") || strstr(typename, "timestamptz"))
			{
				column_name = pstrdup(coldef->colname);
				break;
			}
		}
	}
	return column_name;
}

static DDLResult
process_create_stmt(ProcessUtilityArgs *args)
{
	CreateStmt *stmt = castNode(CreateStmt, args->parsetree);
	ListCell *lc;

	foreach (lc, stmt->inhRelations)
	{
		RangeVar *parent = lfirst_node(RangeVar, lc);
		Oid parent_relid = RangeVarGetRelid(parent, NoLock, true);

		if (OidIsValid(parent_relid) && ts_is_hypertable(parent_relid))
		{
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("hypertables do not support inheritance")));
		}
	}

	List *pg_options = NIL, *hypertable_options = NIL;
	ts_with_clause_filter(stmt->options, &hypertable_options, NULL, &pg_options);
	stmt->options = pg_options;

	memset(&create_table_info, 0, sizeof(create_table_info));
	/*
	 * We can only convert the table into a hypertable after postgres has created
	 * the initial table so we store the information passed in the WITH clause
	 * and do some initial sanity check and do the actual work of creating the hypertable
	 * in process_create_table_end.
	 */
	if (hypertable_options)
	{
		create_table_info.with_clauses = ts_create_table_with_clause_parse(hypertable_options);
		create_table_info.hypertable =
			DatumGetBool(create_table_info.with_clauses[CreateTableFlagHypertable].parsed);

		if (!create_table_info.hypertable)
		{
			if (create_table_info.with_clauses[CreateTableFlagHypertable].is_default)
			{
				ereport(ERROR,
						(errcode(ERRCODE_UNDEFINED_COLUMN),
						 errmsg("timescaledb options requires hypertable option"),
						 errhint(
							 "Use \"timescaledb.hypertable\" to enable creating a hypertable.")));
			}

			/*
			 * Allow specifying with (tsdb.hypertable = false) for ease of testing.
			 * This creates a plain Postgres table.
			 */
			create_table_info.with_clauses = NULL;
			return DDL_CONTINUE;
		}

		if (ts_guc_enable_partitioned_hypertables)
		{
			if (stmt->partspec == NULL)
			{
				/*
				 * For partitioned hypertables, we need to decide the default partition column here
				 * instead of process_create_table_end() as opposed to regular hypertable case. This
				 * is because in partitioned hypertable case, we need to set the PartitionSpec in
				 * CreateStmt.
				 */
				char *time_column = NULL;
				if (create_table_info.with_clauses[CreateTableFlagTimeColumn].is_default)
				{
					time_column = get_default_partition_column_by_definitions(stmt->tableElts);
					if (time_column)
					{
						ereport(NOTICE,
								(errmsg("using column \"%s\" as partitioning column", time_column),
								 errhint(
									 "Use \"timescaledb.partition_column\" to specify a different "
									 "column to use as "
									 "partitioning column.")));
					}
					else
					{
						ereport(ERROR,
								(errcode(ERRCODE_UNDEFINED_COLUMN),
								 errmsg("partition column could not be determined"),
								 errhint("Use \"timescaledb.partition_column\" to specify the "
										 "column to use as "
										 "partitioning column.")));
					}
				}
				else
				{
					time_column = TextDatumGetCString(
						create_table_info.with_clauses[CreateTableFlagTimeColumn].parsed);
				}

				PartitionElem *pelem = makeNode(PartitionElem);
				pelem->name = time_column;
				pelem->location = -1;

				PartitionSpec *partspec = makeNode(PartitionSpec);
				partspec->strategy = PARTITION_STRATEGY_RANGE;
				partspec->partParams = list_make1(pelem);
				partspec->location = -1;
				stmt->partspec = partspec;
			}
			else
			{
				/* User has specified PARTITION BY clause */
				if (stmt->partspec->strategy != PARTITION_STRATEGY_RANGE)
				{
					ereport(ERROR,
							(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							 errmsg("only RANGE partitioning is supported for partitioned "
									"hypertables")));
				}

				if (list_length(stmt->partspec->partParams) != 1)
				{
					ereport(ERROR,
							(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							 errmsg("only single column partitioning is supported for partitioned "
									"hypertables")));
				}

				if (!create_table_info.with_clauses[CreateTableFlagTimeColumn].is_default)
				{
					ereport(ERROR,
							(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							 errmsg("cannot specify both PARTITION BY and "
									"timescaledb.partition_column")));
				}
			}
		}
	}
	return DDL_CONTINUE;
}

static DDLResult
process_refresh_mat_view_start(ProcessUtilityArgs *args)
{
	RefreshMatViewStmt *stmt = castNode(RefreshMatViewStmt, args->parsetree);
	Oid view_relid = RangeVarGetRelid(stmt->relation, NoLock, true);
	const ContinuousAgg *cagg;

	if (!OidIsValid(view_relid))
	{
		return DDL_CONTINUE;
	}

	cagg = ts_continuous_agg_find_by_relid(view_relid);

	if (cagg)
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("operation not supported on continuous aggregate"),
				 errdetail("A continuous aggregate does not support REFRESH MATERIALIZED VIEW."),
				 errhint("Use \"refresh_continuous_aggregate\" or set up a policy to refresh the "
						 "continuous aggregate.")));
	}

	return DDL_CONTINUE;
}

static DDLResult
preprocess_execute(ProcessUtilityArgs *args)
{
#ifdef USE_TELEMETRY
	ListCell *lc;
	ExecuteStmt *stmt = (ExecuteStmt *) args->parsetree;
	PreparedStatement *entry = FetchPreparedStatement(stmt->name, false);
	if (!entry)
	{
		return DDL_CONTINUE;
	}

	foreach (lc, entry->plansource->query_list)
	{
		Query *query = lfirst_node(Query, lc);
		ts_telemetry_function_info_gather(query);
	}
#endif
	return DDL_CONTINUE;
}

/*
 * Collect the Oids of schemas named by FOR TABLES IN SCHEMA in a
 * CREATE/ALTER PUBLICATION object list. Mirrors PostgreSQL's schema handling
 * in ObjectsInPublicationToOids; FOR TABLE / EXCEPT TABLE objects are left to
 * PostgreSQL, which already expands inheritance children (chunks) itself.
 */
static List *
publication_schema_oids(List *pubobjects)
{
	List *schemas = NIL;
	ListCell *lc;

	foreach (lc, pubobjects)
	{
		PublicationObjSpec *pubobj = lfirst(lc);
		Oid schemaid;

		switch (pubobj->pubobjtype)
		{
			case PUBLICATIONOBJ_TABLES_IN_SCHEMA:
				schemaid = get_namespace_oid(pubobj->name, false);
				break;
			case PUBLICATIONOBJ_TABLES_IN_CUR_SCHEMA:
			{
				List *search_path = fetch_search_path(false);

				if (search_path == NIL)
				{
					ereport(ERROR,
							(errcode(ERRCODE_UNDEFINED_SCHEMA),
							 errmsg("no schema has been selected for CURRENT_SCHEMA")));
				}
				schemaid = linitial_oid(search_path);
				list_free(search_path);
				break;
			}
			default:
				continue;
		}
		schemas = list_append_unique_oid(schemas, schemaid);
	}
	return schemas;
}

/*
 * Add or remove chunk rows for the schemas named in this publication command;
 * see ts_chunk_publication_reconcile_schema_chunks for the rationale. For SET,
 * PostgreSQL has already dropped every chunk row it tracked, so we rebuild for
 * the full new schema set rather than a difference; only DROP removes chunks.
 */
static void
reconcile_publication_schemas(const char *pubname, List *schema_oids, bool add)
{
	Publication *pub = GetPublicationByName(pubname, true);
	if (pub)
	{
		ts_chunk_publication_reconcile_schema_chunks(pub->oid, schema_oids, add);
	}
}

/*
 * Keep chunk membership of a schema publication in sync with the schemas named
 * by ALTER PUBLICATION ... ADD/DROP/SET TABLES IN SCHEMA. CREATE PUBLICATION is
 * handled later in process_ddl_event_command_end, where the publication's Oid
 * is already available.
 */
static DDLResult
process_publication(ProcessUtilityArgs *args)
{
	AlterPublicationStmt *stmt = castNode(AlterPublicationStmt, args->parsetree);
	List *schema_oids;

	/* Let PostgreSQL alter the publication first. */
	prev_ProcessUtility(args);

	schema_oids = publication_schema_oids(stmt->pubobjects);
	if (schema_oids == NIL)
	{
		return DDL_DONE;
	}

	reconcile_publication_schemas(stmt->pubname, schema_oids, stmt->action != AP_DropObjects);

	return DDL_DONE;
}

/*
 * Handle DDL commands before they have been processed by PostgreSQL.
 */
static DDLResult
process_ddl_command_start(ProcessUtilityArgs *args)
{
	bool check_read_only = true;
	ts_process_utility_handler_t handler;

	switch (nodeTag(args->parsetree))
	{
		case T_AlterObjectSchemaStmt:
			handler = process_alterobjectschema;
			break;
		case T_TruncateStmt:
			handler = process_truncate;
			break;
		case T_AlterTableStmt:
			handler = process_altertable_start;
			break;
		case T_RenameStmt:
			handler = process_rename;
			break;
		case T_IndexStmt:
			handler = process_index_start;
			break;
		case T_CreateTrigStmt:
			handler = process_create_trigger_start;
			break;
		case T_RuleStmt:
			handler = process_create_rule_start;
			break;
		case T_ReassignOwnedStmt:
			handler = process_reassign_owned_start;
			break;
		case T_DropStmt:
			/*
			 * Drop associated metadata/chunks but also continue on to drop
			 * the main table. Because chunks are deleted before the main
			 * table is dropped, the drop respects CASCADE in the expected
			 * way.
			 */
			handler = process_drop_start;
			break;
		case T_DropRoleStmt:
			handler = process_drop_role;
			break;
		case T_DropTableSpaceStmt:
			handler = process_drop_tablespace;
			break;
		case T_GrantStmt:
			handler = process_grant_and_revoke;
			break;
		case T_GrantRoleStmt:
			handler = process_grant_and_revoke_role;
			break;
		case T_CopyStmt:
			check_read_only = false;
			handler = process_copy;
			break;
		case T_VacuumStmt:
			handler = process_vacuum;
			break;
		case T_ReindexStmt:
			handler = process_reindex;
			break;
#if PG19_GE
		case T_RepackStmt:
			handler = process_cluster_start;
			break;
#else
		case T_ClusterStmt:
			handler = process_cluster_start;
			break;
#endif
		case T_ViewStmt:
			handler = process_viewstmt;
			break;
		case T_RefreshMatViewStmt:
			handler = process_refresh_mat_view_start;
			break;
		case T_CreateTableAsStmt:
			handler = process_create_table_as;
			break;
		case T_CreateStmt:
			handler = process_create_stmt;
			break;

		case T_ExecuteStmt:
			check_read_only = false;
			handler = preprocess_execute;
			break;

		/* ALTER PUBLICATION is reconciled here; CREATE PUBLICATION is reconciled
		 * later in process_ddl_event_command_end (where the publication's Oid is
		 * available). check_read_only stays off to match prior behavior; PG
		 * rejects publication DDL on read-only standbys itself. */
		case T_AlterPublicationStmt:
			check_read_only = false;
			handler = process_publication;
			break;

		default:
			handler = NULL;
			break;
	}

	if (handler == NULL)
	{
		return DDL_CONTINUE;
	}

	if (check_read_only)
	{
		PreventCommandIfReadOnly(CreateCommandName(args->parsetree));
	}

	return handler(args);
}

/*
 * Backfill chunk membership for a publication created with FOR TABLES IN
 * SCHEMA. Runs in the ddl_command_end event trigger, so the publication (and
 * its Oid) already exists.
 */
static void
process_create_publication_end(Node *parsetree)
{
	CreatePublicationStmt *stmt = castNode(CreatePublicationStmt, parsetree);
	List *schema_oids = publication_schema_oids(stmt->pubobjects);

	if (schema_oids == NIL)
	{
		return;
	}

	reconcile_publication_schemas(stmt->pubname, schema_oids, true);
}

/*
 * Handle DDL commands after they've been processed by PostgreSQL.
 */
static void
process_ddl_command_end(CollectedCommand *cmd)
{
	switch (nodeTag(cmd->parsetree))
	{
		case T_CreateStmt:
			process_create_table_end(cmd->parsetree);
			break;
		case T_AlterTableStmt:
			process_altertable_end(cmd->parsetree, cmd);
			break;
		case T_CreatePublicationStmt:
			process_create_publication_end(cmd->parsetree);
			break;
		default:
			break;
	}
}

static void
process_drop_constraint_on_chunk(Hypertable *ht, Oid chunk_relid, void *arg)
{
	const char *hypertable_constraint_name = arg;
	Chunk *chunk = ts_chunk_get_by_relid(chunk_relid, true);
	Oid chunk_con_oid;

	/* Inherited FKs share the parent's name on the chunk; drop the unmanaged
	 * ones (PG cascades the rest via conparentid). Foreign-table OSM chunks
	 * also need explicit CHECK drops because PG inheritance does not flow
	 * through to foreign tables, but ts_chunk_clone_check_constraints did put
	 * the CHECK on the chunk at attach time. */
	chunk_con_oid =
		get_relation_constraint_oid(chunk_relid, hypertable_constraint_name, true /* missing_ok */);
	if (OidIsValid(chunk_con_oid))
	{
		HeapTuple tup = SearchSysCache1(CONSTROID, ObjectIdGetDatum(chunk_con_oid));

		if (HeapTupleIsValid(tup))
		{
			Form_pg_constraint con = (Form_pg_constraint) GETSTRUCT(tup);
			bool drop_it = (con->contype == CONSTRAINT_FOREIGN && !OidIsValid(con->conparentid)) ||
						   (con->contype == CONSTRAINT_CHECK && IS_OSM_CHUNK(chunk));

			ReleaseSysCache(tup);

			if (drop_it)
			{
				ObjectAddress conobj = {
					.classId = ConstraintRelationId,
					.objectId = chunk_con_oid,
				};
				performDeletion(&conobj, DROP_RESTRICT, 0);
			}
		}
	}

	/* Unique/PK/exclusion/trigger use the deterministic "<chunk_id>_<parent>"
	 * name and aren't covered by PG inheritance; recompute and drop. */
	char chunk_con_name[NAMEDATALEN];
	ts_chunk_constraint_choose_name(chunk_con_name, chunk->fd.id, hypertable_constraint_name);
	chunk_con_oid = get_relation_constraint_oid(chunk_relid, chunk_con_name, true);
	if (OidIsValid(chunk_con_oid))
	{
		ObjectAddress addr;

		ObjectAddressSet(addr, ConstraintRelationId, chunk_con_oid);
		performDeletion(&addr, DROP_CASCADE, 0);
	}
}

static void
process_drop_table_constraint(EventTriggerDropObject *obj)
{
	EventTriggerDropTableConstraint *constraint = (EventTriggerDropTableConstraint *) obj;
	Hypertable *ht;

	Assert(obj->type == EVENT_TRIGGER_DROP_TABLE_CONSTRAINT);

	/* do not use relids because underlying table could be gone */
	ht = ts_hypertable_get_by_name(constraint->schema, constraint->table);

	if (ht != NULL)
	{
		/* Recurse to each chunk and drop the corresponding constraint */
		foreach_chunk(ht,
					  process_drop_constraint_on_chunk,
					  (void *) constraint->constraint_name,
					  false);
	}
}

static void
process_drop_table(EventTriggerDropObject *obj, DropBehavior behavior)
{
	EventTriggerDropRelation *table = (EventTriggerDropRelation *) obj;

	Assert(obj->type == EVENT_TRIGGER_DROP_TABLE || obj->type == EVENT_TRIGGER_DROP_FOREIGN_TABLE);

	/* Block indirect drops of a columnstore relation whose chunk still exists */
	Oid chunk_relid = ts_relation_get_uncompressed_relid(table->relid);
	if (OidIsValid(chunk_relid) && SearchSysCacheExists1(RELOID, ObjectIdGetDatum(chunk_relid)))
	{
		ereport(ERROR,
				(errcode(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
				 errmsg("cannot drop columnstore relation \"%s.%s\" of chunk \"%s\"",
						table->schema,
						table->name,
						get_rel_name(chunk_relid)),
				 errhint("Convert the chunk to rowstore or drop the chunk instead.")));
	}

	ts_chunk_delete_by_relid(table->relid, behavior);
	ts_hypertable_delete_by_name(table->schema, table->name, table->relid);
	/*
	 * Normally, dependent catalogs (like compression settings) are cleaned up
	 * when deleting the hypertable or chunk. However, in some cases, e.g.,
	 * when a hypertable delete cascades to chunks, the chunk relids cannot be
	 * resolved from the schema and name because the chunk relations are
	 * already dropped by PostgreSQL when the "drop eventtrigger" is
	 * called. Therefore, also try to delete dependent catalog entries here
	 * since the eventtrigger gives us the relid of dropped objects.
	 */
	ts_compression_settings_delete_any(table->relid);
	ts_chunk_rewrite_delete(table->relid, false);
	ts_stats_chunk_evict(table->relid);
}

static void
process_sql_drop_schema(EventTriggerDropObject *obj)
{
	EventTriggerDropSchema *schema = (EventTriggerDropSchema *) obj;
	int count;

	Assert(obj->type == EVENT_TRIGGER_DROP_SCHEMA);

	if (strcmp(schema->schema, INTERNAL_SCHEMA_NAME) == 0)
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot drop the internal schema for extension \"%s\"", EXTENSION_NAME),
				 errhint("Use DROP EXTENSION to remove the extension and the schema.")));
	}

	/*
	 * Check for any remaining hypertables that use the schema as its
	 * associated schema. For matches, we reset their associated schema to the
	 * INTERNAL schema
	 */
	count = ts_hypertable_reset_associated_schema_name(schema->schema);

	if (count > 0)
	{
		ereport(NOTICE,
				(errmsg("the chunk storage schema changed to \"%s\" for %d hypertable%c",
						INTERNAL_SCHEMA_NAME,
						count,
						(count > 1) ? 's' : '\0')));
	}
}

static void
process_drop_trigger(EventTriggerDropObject *obj)
{
	EventTriggerDropTrigger *trigger_event = (EventTriggerDropTrigger *) obj;
	Hypertable *ht;

	Assert(obj->type == EVENT_TRIGGER_DROP_TRIGGER);

	/* do not use relids because underlying table could be gone */
	ht = ts_hypertable_get_by_name(trigger_event->schema, trigger_event->table);

	if (ht != NULL)
	{
		/* Recurse to each chunk and drop the corresponding trigger */
		ts_hypertable_drop_trigger(ht->main_table_relid, trigger_event->trigger_name);
	}
}

static void
process_drop_view(EventTriggerDropView *dropped_view)
{
	ts_continuous_agg_drop(dropped_view->schema, dropped_view->view_name);
}

/* Catch column drops cascaded from other objects, e.g. DROP TYPE ... CASCADE */
static void
process_drop_table_column(EventTriggerDropTableColumn *obj)
{
	Cache *hcache;
	Hypertable *ht =
		ts_hypertable_cache_get_cache_and_entry(obj->relid, CACHE_FLAG_MISSING_OK, &hcache);

	if (ht)
	{
		process_altertable_drop_column(ht, obj->column);

		/* skip when the whole table is dropped too */
		if (ts_cm_functions->process_altertable_cmd &&
			SearchSysCacheExists1(RELOID, ObjectIdGetDatum(obj->relid)))
		{
			AlterTableCmd cmd = {
				.type = T_AlterTableCmd,
				.subtype = AT_DropColumn,
				.name = pstrdup(obj->column),
			};

			/* keep the compressed chunk changes out of the collected commands */
			EventTriggerInhibitCommandCollection();
			ts_cm_functions->process_altertable_cmd(ht, &cmd);
			EventTriggerUndoInhibitCommandCollection();
		}
	}

	ts_cache_release(&hcache);
}

static void
process_ddl_sql_drop(EventTriggerDropObject *obj, DropBehavior behavior)
{
	switch (obj->type)
	{
		case EVENT_TRIGGER_DROP_TABLE_CONSTRAINT:
			process_drop_table_constraint(obj);
			break;
		case EVENT_TRIGGER_DROP_TABLE:
			process_drop_table(obj, behavior);
			break;
		case EVENT_TRIGGER_DROP_SCHEMA:
			process_sql_drop_schema(obj);
			break;
		case EVENT_TRIGGER_DROP_TRIGGER:
			process_drop_trigger(obj);
			break;
		case EVENT_TRIGGER_DROP_VIEW:
			process_drop_view((EventTriggerDropView *) obj);
			break;
		case EVENT_TRIGGER_DROP_TABLE_COLUMN:
			process_drop_table_column((EventTriggerDropTableColumn *) obj);
			break;
		case EVENT_TRIGGER_DROP_FOREIGN_TABLE:
		case EVENT_TRIGGER_DROP_FOREIGN_SERVER:
		case EVENT_TRIGGER_DROP_INDEX:
			break;
	}
}

/*
 * ProcessUtility hook for DDL commands that have not yet been processed by
 * PostgreSQL.
 */
static void
timescaledb_ddl_command_start(PlannedStmt *pstmt, const char *query_string, bool readonly_tree,
							  ProcessUtilityContext context, ParamListInfo params,
							  QueryEnvironment *queryEnv, DestReceiver *dest,
							  QueryCompletion *completion_tag)
{
	last_process_utility_context = context;

	ProcessUtilityArgs args = { .query_string = query_string,
								.context = context,
								.params = params,
								.readonly_tree = readonly_tree,
								.dest = dest,
								.completion_tag = completion_tag,
								.pstmt = pstmt,
								.parsetree = pstmt->utilityStmt,
								.queryEnv = queryEnv,
								.parse_state = make_parsestate(NULL) };

	bool altering_timescaledb = false;
	DDLResult result;

	args.parse_state->p_sourcetext = query_string;

	if (IsA(args.parsetree, AlterExtensionStmt))
	{
		AlterExtensionStmt *stmt = (AlterExtensionStmt *) args.parsetree;

		altering_timescaledb = (strcmp(stmt->extname, EXTENSION_NAME) == 0);
	}

	/*
	 * We don't want to load the extension if we just got the command to alter
	 * it.
	 */
	if (altering_timescaledb || !ts_extension_is_loaded_and_not_upgrading())
	{
		prev_ProcessUtility(&args);
		return;
	}

	/*
	 * Since we might alter the parsetree and strip timescaledb options
	 * before passing it to Postgres, we need to make a copy of the original
	 * statement in case it is cached.
	 */
	args.pstmt = copyObject(pstmt);
	args.parsetree = args.pstmt->utilityStmt;

	/* Keep CREATE TABLE options scoped to this statement, also for nested statements */
	CreateTableInfo saved_create_table_info = create_table_info;

	PG_TRY();
	{
		result = process_ddl_command_start(&args);

		if (result == DDL_CONTINUE)
		{
			prev_ProcessUtility(&args);
		}
	}
	PG_FINALLY();
	{
		create_table_info = saved_create_table_info;
	}
	PG_END_TRY();
}

static void
process_ddl_event_command_end(EventTriggerData *trigdata)
{
	ListCell *lc;

	/* Inhibit collecting new commands while in the trigger */
	EventTriggerInhibitCommandCollection();

	switch (nodeTag(trigdata->parsetree))
	{
		case T_AlterTableStmt:
		case T_CreateTrigStmt:
		case T_CreateStmt:
		case T_IndexStmt:
		case T_CreatePublicationStmt:
			foreach (lc, ts_event_trigger_ddl_commands())
			{
				process_ddl_command_end(lfirst(lc));
			}
			break;
		default:
			break;
	}

	EventTriggerUndoInhibitCommandCollection();
}

/* Get the drop behavior of the statement that caused the drop. */
static DropBehavior
event_trigger_drop_behavior(Node *parsetree)
{
	if (parsetree != NULL)
	{
		switch (nodeTag(parsetree))
		{
			case T_DropStmt:
				return castNode(DropStmt, parsetree)->behavior;
			case T_DropOwnedStmt:
				return castNode(DropOwnedStmt, parsetree)->behavior;
			default:
				break;
		}
	}

	return DROP_RESTRICT;
}

static void
process_ddl_event_sql_drop(EventTriggerData *trigdata)
{
	ListCell *lc;
	List *dropped_objects = ts_event_trigger_dropped_objects();
	DropBehavior behavior = event_trigger_drop_behavior(trigdata->parsetree);

	foreach (lc, dropped_objects)
	{
		process_ddl_sql_drop(lfirst(lc), behavior);
	}
}

TS_FUNCTION_INFO_V1(ts_timescaledb_process_ddl_event);

/*
 * Event trigger hook for DDL commands that have already been handled by
 * PostgreSQL (i.e., "ddl_command_end" and "sql_drop" events).
 */
Datum
ts_timescaledb_process_ddl_event(PG_FUNCTION_ARGS)
{
	EventTriggerData *trigdata = (EventTriggerData *) fcinfo->context;

	if (!CALLED_AS_EVENT_TRIGGER(fcinfo))
	{
		elog(ERROR, "not fired by event trigger manager");
	}

	if (!ts_extension_is_loaded_and_not_upgrading())
	{
		PG_RETURN_NULL();
	}

	if (strcmp("ddl_command_end", trigdata->event) == 0)
	{
		process_ddl_event_command_end(trigdata);
	}
	else if (strcmp("sql_drop", trigdata->event) == 0)
	{
		process_ddl_event_sql_drop(trigdata);
	}

	PG_RETURN_NULL();
}

extern void
ts_process_utility_set_expect_chunk_modification(bool expect)
{
	expect_chunk_modification = expect;
}

bool
ts_process_utility_is_context_nonatomic(void)
{
	ProcessUtilityContext context = last_process_utility_context;
	return context == PROCESS_UTILITY_TOPLEVEL || context == PROCESS_UTILITY_QUERY_NONATOMIC;
}

void
ts_process_utility_context_reset(void)
{
	last_process_utility_context = PROCESS_UTILITY_TOPLEVEL;
}

static void
process_utility_xact_abort(XactEvent event, void *arg)
{
	switch (event)
	{
		case XACT_EVENT_ABORT:
		case XACT_EVENT_PARALLEL_ABORT:

			/*
			 * Reset the expect_chunk_modification flag because it this is an
			 * internal safety flag that is set to true only temporarily
			 * during chunk operations. It should never remain true across
			 * transactions.
			 */
			expect_chunk_modification = false;
			break;
		default:
			break;
	}
}

static void
process_utility_subxact_abort(SubXactEvent event, SubTransactionId mySubid,
							  SubTransactionId parentSubid, void *arg)
{
	switch (event)
	{
		case SUBXACT_EVENT_ABORT_SUB:
			/* see note in process_utility_xact_abort */
			expect_chunk_modification = false;
			break;
		default:
			break;
	}
}

void
_process_utility_init(void)
{
	prev_ProcessUtility_hook = ProcessUtility_hook;
	ProcessUtility_hook = timescaledb_ddl_command_start;
	RegisterXactCallback(process_utility_xact_abort, NULL);
	RegisterSubXactCallback(process_utility_subxact_abort, NULL);
}

void
_process_utility_fini(void)
{
	ProcessUtility_hook = prev_ProcessUtility_hook;
	UnregisterXactCallback(process_utility_xact_abort, NULL);
	UnregisterSubXactCallback(process_utility_subxact_abort, NULL);
}
