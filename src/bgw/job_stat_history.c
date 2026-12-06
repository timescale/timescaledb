/*
 * This file and its contents are licensed under the Apache License 2.0.
 * Please see the included NOTICE for copyright information and
 * LICENSE-APACHE for a copy of the license.
 */
#include <postgres.h>

#include <access/xact.h>
#include <utils/jsonb.h>

#include "compat/compat.h"
#include "guc.h"
#include "hypertable.h"
#include "job_stat_history.h"
#include "jsonb_utils.h"
#include "timer.h"
#include "utils.h"

typedef struct BgwJobStatHistoryContext
{
	JobResult result;
	BgwJobStatHistoryUpdateType update_type;
	BgwJob *job;
	Jsonb *edata;
} BgwJobStatHistoryContext;

/*
 * The job execution currently running in this process, if any. Opened and
 * closed by the background worker around the execution of the job, see
 * ts_bgw_job_entrypoint().
 *
 * While running, the job can record information about what it did with
 * ts_bgw_job_execution_set_info(). The information is a JSON value that ends
 * up under the "info" key of the history entry of the execution.
 */
typedef struct BgwJobExecution
{
	/* Owns this struct and the information. The job commits between
	 * transactions while running, so it must outlive all of them. */
	MemoryContext mcxt;
	Jsonb *info;
} BgwJobExecution;

static BgwJobExecution *current_execution = NULL;

void
ts_bgw_job_execution_begin(void)
{
	Assert(current_execution == NULL);

	MemoryContext mcxt =
		AllocSetContextCreate(TopMemoryContext, "BgwJobExecution", ALLOCSET_SMALL_SIZES);
	current_execution = MemoryContextAllocZero(mcxt, sizeof(BgwJobExecution));
	current_execution->mcxt = mcxt;
}

void
ts_bgw_job_execution_end(void)
{
	Assert(current_execution != NULL);

	MemoryContextDelete(current_execution->mcxt);
	current_execution = NULL;
}

/*
 * Set the information recorded for the running job execution, replacing what
 * was set before. The information is copied, so the caller keeps ownership of
 * it.
 *
 * Nothing is recorded when the job is not run by a background worker, for
 * example by run_job(), since there is no history entry for the execution.
 */
void
ts_bgw_job_execution_set_info(const Jsonb *info)
{
	Assert(info != NULL);

	if (current_execution == NULL)
	{
		return;
	}

	Jsonb *copy = MemoryContextAlloc(current_execution->mcxt, VARSIZE(info));
	memcpy(copy, info, VARSIZE(info));

	if (current_execution->info != NULL)
	{
		pfree(current_execution->info);
	}
	current_execution->info = copy;
}

static Jsonb *
build_job_info(BgwJob *job)
{
	JsonbInState parse_state = { 0 };
	pushJsonbValueCompat(&parse_state, WJB_BEGIN_OBJECT, NULL);

	/* all fields that is possible to change with `alter_job` API */
	ts_jsonb_add_interval(&parse_state, "schedule_interval", &job->fd.schedule_interval);
	ts_jsonb_add_interval(&parse_state, "max_runtime", &job->fd.max_runtime);
	ts_jsonb_add_int32(&parse_state, "max_retries", job->fd.max_retries);
	ts_jsonb_add_interval(&parse_state, "retry_period", &job->fd.retry_period);
	ts_jsonb_add_str(&parse_state, "proc_schema", NameStr(job->fd.proc_schema));
	ts_jsonb_add_str(&parse_state, "proc_name", NameStr(job->fd.proc_name));
	ts_jsonb_add_str(&parse_state, "owner", GetUserNameFromId(job->fd.owner, false));
	ts_jsonb_add_bool(&parse_state, "scheduled", job->fd.scheduled);
	ts_jsonb_add_bool(&parse_state, "fixed_schedule", job->fd.fixed_schedule);

	if (job->fd.initial_start)
	{
		ts_jsonb_add_timestamptz(&parse_state, "initial_start", job->fd.initial_start);
	}

	if (job->fd.hypertable_id != INVALID_HYPERTABLE_ID)
	{
		ts_jsonb_add_int32(&parse_state, "hypertable_id", job->fd.hypertable_id);
	}

	if (job->fd.config != NULL)
	{
		/* config information jsonb*/
		JsonbValue value = { 0 };
		JsonbToJsonbValue(job->fd.config, &value);
		ts_jsonb_add_value(&parse_state, "config", &value);
	}

	if (strlen(NameStr(job->fd.check_schema)) > 0)
	{
		ts_jsonb_add_str(&parse_state, "check_schema", NameStr(job->fd.check_schema));
	}

	if (strlen(NameStr(job->fd.check_name)) > 0)
	{
		ts_jsonb_add_str(&parse_state, "check_name", NameStr(job->fd.check_name));
	}

	if (job->fd.timezone != NULL)
	{
		ts_jsonb_add_str(&parse_state, "timezone", text_to_cstring(job->fd.timezone));
	}

	pushJsonbValueCompat(&parse_state, WJB_END_OBJECT, NULL);
	return JsonbValueToJsonb(parse_state.result);
}

static Jsonb *
ts_bgw_job_stat_history_build_data_info(BgwJobStatHistoryContext *context)
{
	JsonbInState parse_state = { 0 };
	JsonbValue value = { 0 };
	pushJsonbValueCompat(&parse_state, WJB_BEGIN_OBJECT, NULL);

	Assert(context != NULL && context->job != NULL);

	/* job information jsonb */
	JsonbToJsonbValue(build_job_info(context->job), &value);
	ts_jsonb_add_value(&parse_state, "job", &value);

	if (context->edata != NULL)
	{
		/* error information jsonb */
		JsonbToJsonbValue(context->edata, &value);
		ts_jsonb_add_value(&parse_state, "error_data", &value);
	}

	if (current_execution != NULL && current_execution->info != NULL)
	{
		JsonbToJsonbValue(current_execution->info, &value);
		ts_jsonb_add_value(&parse_state, "info", &value);
	}

	pushJsonbValueCompat(&parse_state, WJB_END_OBJECT, NULL);
	return JsonbValueToJsonb(parse_state.result);
}

static void
bgw_job_stat_history_insert(BgwJobStatHistoryContext *context, bool track_only_errors)
{
	Assert(context != NULL);

	Relation rel = table_open(catalog_get_table_id(ts_catalog_get(), BGW_JOB_STAT_HISTORY),
							  ShareRowExclusiveLock);
	TupleDesc desc = RelationGetDescr(rel);
	NullableDatum values[Natts_bgw_job_stat_history] = { { 0 } };

	ts_datum_set_int32(Anum_bgw_job_stat_history_job_id, values, context->job->fd.id, false);
	ts_datum_set_timestamptz(Anum_bgw_job_stat_history_execution_start,
							 values,
							 context->job->job_history.execution_start,
							 false);
	if (track_only_errors)
	{
		int32 pid = context->job->job_history.pid != 0 ? context->job->job_history.pid : MyProcPid;

		/* In case of logging only ERRORs */
		ts_datum_set_int32(Anum_bgw_job_stat_history_pid, values, pid, false);
		ts_datum_set_timestamptz(Anum_bgw_job_stat_history_execution_finish,
								 values,
								 ts_timer_get_current_timestamp(),
								 false);
		ts_datum_set_bool(Anum_bgw_job_stat_history_succeeded, values, false, false);
	}
	else
	{
		/* When tracking history first we INSERT the job without the FINISH execution timestamp,
		 * PID and SUCCEED flag because it will be marked once the job finishes */
		ts_datum_set_int32(Anum_bgw_job_stat_history_pid, values, 0, true);
		ts_datum_set_timestamptz(Anum_bgw_job_stat_history_execution_finish, values, 0, true);
		ts_datum_set_bool(Anum_bgw_job_stat_history_succeeded, values, false, true);
	}

	ts_datum_set_jsonb(Anum_bgw_job_stat_history_data,
					   values,
					   ts_bgw_job_stat_history_build_data_info(context));

	if (context->job->job_history.id == INVALID_BGW_JOB_STAT_HISTORY_ID)
	{
		/* We need to get a new job id to mark the end later */
		context->job->job_history.id =
			ts_catalog_table_next_seq_id(ts_catalog_get(), BGW_JOB_STAT_HISTORY);
	}
	ts_datum_set_int64(Anum_bgw_job_stat_history_id, values, context->job->job_history.id, false);

	ts_catalog_insert_datums(rel, desc, values);

	table_close(rel, NoLock);
}

static void
bgw_job_stat_history_mark_start(BgwJobStatHistoryContext *context)
{
	/* Don't mark the start in case of the GUC be disabled */
	if (!ts_guc_enable_job_execution_logging)
	{
		return;
	}

	bgw_job_stat_history_insert(context, false);
}

static ScanFilterResult
bgw_job_stat_history_tuple_unfinished(const TupleInfo *ti, void *data)
{
	bool isnull;

	slot_getattr(ti->slot, Anum_bgw_job_stat_history_execution_finish, &isnull);
	return isnull ? SCAN_INCLUDE : SCAN_EXCLUDE;
}

static ScanTupleResult
bgw_job_stat_history_tuple_id(TupleInfo *ti, void *data)
{
	bool isnull;
	Datum id = slot_getattr(ti->slot, Anum_bgw_job_stat_history_id, &isnull);

	Assert(!isnull);
	*(int64 *) data = DatumGetInt64(id);
	return SCAN_DONE;
}

/*
 * Find the unfinished history entry for a job execution. The scheduler uses
 * this when it reports a crash after a restart, where the in-memory history
 * id of the worker is no longer available.
 */
int64
ts_bgw_job_stat_history_find_unfinished(int32 job_id, TimestampTz execution_start)
{
	int64 history_id = INVALID_BGW_JOB_STAT_HISTORY_ID;
	ScanKeyData scankey[2];
	Catalog *catalog = ts_catalog_get();
	ScannerCtx scanctx = {
		.table = catalog_get_table_id(catalog, BGW_JOB_STAT_HISTORY),
		.index = catalog_get_index(catalog,
								   BGW_JOB_STAT_HISTORY,
								   BGW_JOB_STAT_HISTORY_JOB_ID_EXECUTION_START_IDX),
		.nkeys = 2,
		.scankey = scankey,
		.flags = SCANNER_F_KEEPLOCK,
		.tuple_found = bgw_job_stat_history_tuple_id,
		.filter = bgw_job_stat_history_tuple_unfinished,
		.data = &history_id,
		.lockmode = AccessShareLock,
		.scandirection = ForwardScanDirection,
	};

	ScanKeyInit(&scankey[0],
				Anum_bgw_job_stat_history_job_id_execution_start_idx_job_id,
				BTEqualStrategyNumber,
				F_INT4EQ,
				Int32GetDatum(job_id));
	ScanKeyInit(&scankey[1],
				Anum_bgw_job_stat_history_job_id_execution_start_idx_execution_start,
				BTEqualStrategyNumber,
				F_TIMESTAMPTZ_EQ,
				TimestampTzGetDatum(execution_start));

	ts_scanner_scan(&scanctx);
	return history_id;
}

static void
bgw_job_stat_history_update_entry(int64 bgw_job_history_id, tuple_found_func tuple_found,
								  tuple_filter_func tuple_filter, void *data, LOCKMODE lockmode)
{
	if (bgw_job_history_id == INVALID_BGW_JOB_STAT_HISTORY_ID)
	{
		return;
	}

	ScanKeyData scankey[1];

	ScanKeyInit(&scankey[0],
				Anum_bgw_job_stat_history_pkey_idx_id,
				BTEqualStrategyNumber,
				F_INT8EQ,
				Int64GetDatum(bgw_job_history_id));

	Catalog *catalog = ts_catalog_get();
	ScannerCtx scanctx = {
		.table = catalog_get_table_id(catalog, BGW_JOB_STAT_HISTORY),
		.index = catalog_get_index(catalog, BGW_JOB_STAT_HISTORY, BGW_JOB_STAT_HISTORY_PKEY_IDX),
		.nkeys = 1,
		.scankey = scankey,
		.flags = SCANNER_F_KEEPLOCK,
		.tuple_found = tuple_found,
		.filter = tuple_filter,
		.data = data,
		.lockmode = lockmode,
		.scandirection = ForwardScanDirection,
	};

	int num_found = ts_scanner_scan(&scanctx);

	/* We do not want to raise an error in case there is something wrong with history entries */
	if (num_found == 0)
	{
		/* This might happen due to job history retention deleting entries */
		ereport(DEBUG1,
				(errmsg("could not find job stat history entry with id " INT64_FORMAT,
						bgw_job_history_id)));
	}
	else if (num_found > 1)
	{
		ereport(DEBUG1,
				(errmsg("found multiple job stat history entries with id " INT64_FORMAT,
						bgw_job_history_id)));
	}
}

static ScanTupleResult
bgw_job_stat_history_tuple_update(TupleInfo *ti, void *const data)
{
	bool should_free;
	HeapTuple tuple = ts_scanner_fetch_heap_tuple(ti, false, &should_free);
	BgwJobStatHistoryContext *context = (BgwJobStatHistoryContext *) data;
	Jsonb *job_history_data = NULL;

	Datum values[Natts_bgw_job_stat_history] = { 0 };
	bool nulls[Natts_bgw_job_stat_history] = { 0 };
	bool doReplace[Natts_bgw_job_stat_history] = { 0 };

	switch (context->update_type)
	{
		case JOB_STAT_HISTORY_UPDATE_PID:
		{
			values[AttrNumberGetAttrOffset(Anum_bgw_job_stat_history_pid)] =
				Int32GetDatum(MyProcPid);
			doReplace[AttrNumberGetAttrOffset(Anum_bgw_job_stat_history_pid)] = true;
			break;
		}

		case JOB_STAT_HISTORY_UPDATE_END:
		{
			values[AttrNumberGetAttrOffset(Anum_bgw_job_stat_history_execution_finish)] =
				TimestampTzGetDatum(ts_timer_get_current_timestamp());
			doReplace[AttrNumberGetAttrOffset(Anum_bgw_job_stat_history_execution_finish)] = true;

			values[AttrNumberGetAttrOffset(Anum_bgw_job_stat_history_succeeded)] =
				BoolGetDatum((context->result == JOB_SUCCESS));
			doReplace[AttrNumberGetAttrOffset(Anum_bgw_job_stat_history_succeeded)] = true;

			job_history_data = ts_bgw_job_stat_history_build_data_info(context);

			if (job_history_data != NULL)
			{
				values[AttrNumberGetAttrOffset(Anum_bgw_job_stat_history_data)] =
					JsonbPGetDatum(job_history_data);
				doReplace[AttrNumberGetAttrOffset(Anum_bgw_job_stat_history_data)] = true;
			}
			break;
		}

		case JOB_STAT_HISTORY_UPDATE_START:
			pg_unreachable();
			break;
	}

	HeapTuple new_tuple =
		heap_modify_tuple(tuple, ts_scanner_get_tupledesc(ti), values, nulls, doReplace);

	ts_catalog_update(ti->scanrel, new_tuple);

	heap_freetuple(new_tuple);

	if (should_free)
	{
		heap_freetuple(tuple);
	}

	return SCAN_DONE;
}

static void
bgw_job_stat_history_update(BgwJobStatHistoryContext *context)
{
	/* Don't execute in case of the GUC is false and the job succeeded, because failures are always
	 * logged
	 */
	if (!ts_guc_enable_job_execution_logging && context->result == JOB_SUCCESS)
	{
		return;
	}

	/* Re-read the job information because it can change during the execution by using the
	 * `alter_job` API inside the function/procedure (i.e. job config) */
	BgwJob *new_job = ts_bgw_job_find(context->job->fd.id, CurrentMemoryContext, true);

	/* Set the job history information */
	new_job->job_history = context->job->job_history;

	/* Use the newly loaded job in the current context to use this information to register the
	 * execution history */
	context->job = new_job;

	/* Failures are always logged so in case of the GUC is false and a failure happens then we need
	 * to insert all the information in the job error history table */
	if (!ts_guc_enable_job_execution_logging && context->result != JOB_SUCCESS)
	{
		bgw_job_stat_history_insert(context, true);
	}
	else
	{
		/* Mark the end of the previous inserted start execution */
		bgw_job_stat_history_update_entry(new_job->job_history.id,
										  bgw_job_stat_history_tuple_update,
										  NULL,
										  context,
										  RowExclusiveLock);
	}
}

void
ts_bgw_job_stat_history_update(BgwJobStatHistoryUpdateType update_type, BgwJob *job,
							   JobResult result, Jsonb *edata)
{
	BgwJobStatHistoryContext context = {
		.result = result,
		.update_type = update_type,
		.job = job,
		.edata = edata,
	};

	switch (update_type)
	{
		case JOB_STAT_HISTORY_UPDATE_START:
			bgw_job_stat_history_mark_start(&context);
			break;
		case JOB_STAT_HISTORY_UPDATE_END:
		case JOB_STAT_HISTORY_UPDATE_PID:
			bgw_job_stat_history_update(&context);
			break;
	}
}
