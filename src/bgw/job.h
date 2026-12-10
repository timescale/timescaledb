/*
 * This file and its contents are licensed under the Apache License 2.0.
 * Please see the included NOTICE for copyright information and
 * LICENSE-APACHE for a copy of the license.
 */
#pragma once

#include <postgres.h>
#include <postmaster/bgworker.h>

#include "export.h"
#include "ts_catalog/catalog.h"

#define TELEMETRY_INITIAL_NUM_RUNS 12
#define SCHEDULER_APPNAME "TimescaleDB Background Worker Scheduler"

/*
 * This is copied from mem_guard and have to be the same as the type in
 * mem_guard.
 *
 * These are intended as an interim solution and will be removed once we have
 * a stable plugin ABI for TimescaleDB.
 */

#define MG_CALLBACKS_VERSION 1
#define MG_CALLBACKS_VAR_NAME "mg_callbacks"

typedef void (*mg_toggle_allocation_blocking)(bool enable);
typedef size_t (*mg_get_allocated_memory)();
typedef size_t (*mg_get_total_allocated_memory)();
typedef bool (*mg_enabled)();

typedef struct MGCallbacks
{
	int64 version_num;
	mg_toggle_allocation_blocking toggle_allocation_blocking;
	mg_get_allocated_memory get_allocated_memory;
	mg_get_total_allocated_memory get_total_allocated_memory;
	mg_enabled enabled;
} MGCallbacks;

typedef struct BgwJobHistory
{
	int64 id;
	TimestampTz execution_start;
	int32 pid;
} BgwJobHistory;

typedef struct BgwJob
{
	FormData_bgw_job fd;
	BgwJobHistory job_history;
} BgwJob;

/* Positive result numbers reserved for success */
typedef enum JobResult
{
	JOB_FAILURE_TO_START = -1,
	JOB_FAILURE_IN_EXECUTION = 0,
	JOB_SUCCESS = 1,
} JobResult;

typedef bool job_main_func(void);
typedef bool (*scheduler_test_hook_type)(BgwJob *job);

extern BackgroundWorkerHandle *ts_bgw_job_start(BgwJob *job, Oid user_oid);

extern List *ts_bgw_job_get_all(size_t alloc_size, MemoryContext mctx);
extern List *ts_bgw_job_get_scheduled(size_t alloc_size, MemoryContext mctx);

extern TSDLLEXPORT List *ts_bgw_job_find_by_hypertable_id(int32 hypertable_id);
extern TSDLLEXPORT List *ts_bgw_job_find_by_proc_and_hypertable_id(const char *proc_name,
																   const char *proc_schema,
																   int32 hypertable_id);

TSDLLEXPORT BgwJob *ts_bgw_job_find(int job_id, MemoryContext mctx, bool fail_if_not_found);

extern bool ts_bgw_job_has_timeout(BgwJob *job);
extern TimestampTz ts_bgw_job_timeout_at(BgwJob *job, TimestampTz start_time);

extern TSDLLEXPORT bool ts_bgw_job_delete_by_id(int32 job_id);
extern void ts_bgw_job_cancel_worker(pid_t pid);
extern TSDLLEXPORT bool ts_bgw_job_update_by_id(int32 job_id, BgwJob *job);
extern TSDLLEXPORT int32 ts_bgw_job_insert_relation(
	Name application_name, Interval *schedule_interval, Interval *max_runtime, int32 max_retries,
	Interval *retry_period, Name proc_schema, Name proc_name, Name check_schema, Name check_name,
	Oid owner, bool scheduled, bool fixed_schedule, int32 hypertable_id, Jsonb *config,
	TimestampTz initial_start, const char *timezone);
extern TSDLLEXPORT void ts_bgw_job_permission_check(BgwJob *job, const char *cmd);

extern TSDLLEXPORT void ts_bgw_job_validate_job_owner(Oid owner);
#define BGW_JOB_OWNER_BLOCKED_DETAIL "The owner of the database is not a superuser."

extern bool ts_bgw_job_owner_is_blocked(Oid owner);
extern void ts_bgw_job_owner_blocked_error(Oid owner);

extern JobResult ts_bgw_job_execute(BgwJob *job);
extern TSDLLEXPORT void ts_bgw_job_run_config_check(Oid check, int32 job_id, Oid owner,
													Jsonb *config);

extern TSDLLEXPORT Datum ts_bgw_job_entrypoint(PG_FUNCTION_ARGS);
extern void ts_bgw_job_set_scheduler_test_hook(scheduler_test_hook_type hook);
extern void ts_bgw_job_set_job_entrypoint_function_name(char *func_name);
extern TSDLLEXPORT bool ts_bgw_job_run_and_set_next_start(BgwJob *job, job_main_func func,
														  int64 initial_runs,
														  Interval *next_interval, bool atomic,
														  bool mark);
extern TSDLLEXPORT void ts_bgw_job_validate_schedule_interval(Interval *schedule_interval);
extern bool ts_bgw_job_add_interval(TimestampTz ts, const Interval *interval, TimestampTz *result);
extern TSDLLEXPORT char *ts_bgw_job_validate_timezone(Datum timezone);

extern TSDLLEXPORT bool ts_is_telemetry_job(BgwJob *job);

extern TSDLLEXPORT Oid ts_bgw_job_get_funcid_from_catalog(const NameData *proc_schema,
														  const NameData *proc_name);
extern TSDLLEXPORT Oid ts_bgw_job_get_funcid(BgwJob *job);
extern TSDLLEXPORT const char *ts_bgw_job_function_call_string(BgwJob *job);

extern TSDLLEXPORT MGCallbacks *ts_get_mem_guard_callbacks(void);
