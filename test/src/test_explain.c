/*
 * This file and its contents are licensed under the Apache License 2.0.
 * Please see the included NOTICE for copyright information and
 * LICENSE-APACHE for a copy of the license.
 */
#include <postgres.h>
#include <access/xact.h>
#include <commands/explain.h>
#include <executor/executor.h>
#include <fmgr.h>
#include <nodes/parsenodes.h>
#include <tcop/dest.h>
#include <tcop/tcopprot.h>
#include <utils/builtins.h>
#include <utils/snapmgr.h>

#include "compat/compat.h"
#if PG18_GE
#include <commands/explain_state.h>
#endif

#include "export.h"
#include "test_utils.h"

/*
 * Execute a DML statement and return its plan as printed between ExecutorStart
 * and ExecutorRun. Extensions that monitor running queries print the plan from
 * an ExecutorStart hook, so it must work before the first row is processed.
 */
TS_TEST_FN(ts_test_explain_after_executor_start)
{
	const char *sql = text_to_cstring(PG_GETARG_TEXT_PP(0));
	ExplainState *es = NewExplainState();

	es->costs = false;
	es->verbose = PG_GETARG_BOOL(1);

	List *parsed = pg_parse_query(sql);
	TestAssertTrue(list_length(parsed) == 1);
	List *queries =
		pg_analyze_and_rewrite_fixedparams(linitial_node(RawStmt, parsed), sql, NULL, 0, NULL);
	TestAssertTrue(list_length(queries) == 1);

	PushActiveSnapshot(GetTransactionSnapshot());
	PlannedStmt *stmt = pg_plan_query_compat(linitial_node(Query, queries),
											 sql,
											 CURSOR_OPT_PARALLEL_OK,
											 NULL,
											 NULL);
	PopActiveSnapshot();

	CommandCounterIncrement();
	PushActiveSnapshot(GetTransactionSnapshot());
	QueryDesc *query_desc = CreateQueryDesc(stmt,
											sql,
											GetActiveSnapshot(),
											InvalidSnapshot,
											None_Receiver,
											NULL,
											NULL,
											0);

	ExecutorStart(query_desc, 0);
	ExplainPrintPlan(es, query_desc);
	ExecutorRun_compat(query_desc, ForwardScanDirection, 0, true);
	ExecutorFinish(query_desc);
	ExecutorEnd(query_desc);
	FreeQueryDesc(query_desc);
	PopActiveSnapshot();
	CommandCounterIncrement();

	PG_RETURN_TEXT_P(cstring_to_text_with_len(es->str->data, es->str->len));
}
