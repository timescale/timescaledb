/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#include <postgres.h>

#include <access/sysattr.h>
#include <executor/executor.h>
#include <nodes/extensible.h>
#include <nodes/plannodes.h>
#include <utils/builtins.h>
#include <utils/rel.h>

#include "columnar_index_scan.h"

typedef struct ColumnarIndexScanState
{
	CustomScanState custom;
	int num_outputs;
	AttrNumber *child_resnos; /* one per output column */
} ColumnarIndexScanState;

static void
columnar_index_scan_begin(CustomScanState *node, EState *estate, int eflags)
{
	ColumnarIndexScanState *state = (ColumnarIndexScanState *) node;
	CustomScan *cscan = castNode(CustomScan, node->ss.ps.plan);

	/*
	 * Parse output_map from custom_private: a flat list of Integer values,
	 * one child_resno per output column.
	 */
	List *output_map = linitial(cscan->custom_private);
	int num_outputs = list_length(output_map);
	state->num_outputs = num_outputs;

	if (num_outputs > 0)
	{
		state->child_resnos = palloc(sizeof(AttrNumber) * num_outputs);

		ListCell *lc;
		int i = 0;
		foreach (lc, output_map)
		{
			state->child_resnos[i++] = intVal(lfirst(lc));
		}
	}

	Assert(list_length(cscan->custom_plans) == 1);
	PlanState *child_ps = ExecInitNode(linitial(cscan->custom_plans), estate, eflags);
	node->custom_ps = list_make1(child_ps);

	/* Check that the compressed columns have the types the output expects. */
	TupleDesc child_desc = ExecGetResultType(child_ps);
	TupleDesc result_desc = node->ss.ps.ps_ResultTupleSlot->tts_tupleDescriptor;
	for (i = 0; i < num_outputs; i++)
	{
		if (state->child_resnos[i] == TableOidAttributeNumber)
		{
			continue;
		}

		Oid expected_typid = TupleDescAttr(result_desc, i)->atttypid;
		Oid child_typid =
			TupleDescAttr(child_desc, AttrNumberGetAttrOffset(state->child_resnos[i]))->atttypid;
		if (child_typid != expected_typid)
		{
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("compressed data of chunk \"%s\" has a column of type %s instead of %s",
							RelationGetRelationName(node->ss.ss_currentRelation),
							format_type_be(child_typid),
							format_type_be(expected_typid))));
		}
	}
}

static TupleTableSlot *
columnar_index_scan_exec(CustomScanState *node)
{
	ColumnarIndexScanState *state = (ColumnarIndexScanState *) node;
	PlanState *child_ps = linitial(node->custom_ps);
	TupleTableSlot *child_slot = ExecProcNode(child_ps);
	if (state->num_outputs == 0)
	{
		// node->ss.ps.ps_ResultTupleSlot = child_slot;
		return child_slot;
	}

	TupleTableSlot *result_slot = node->ss.ps.ps_ResultTupleSlot;
	ExecClearTuple(result_slot);

	if (TupIsNull(child_slot))
	{
		return NULL;
	}

	/*
	 * Copy values from the child slot to the output slot using the output_map.
	 * Each output column i gets its value from child_resnos[i].
	 */
	Datum *values = result_slot->tts_values;
	bool *nulls = result_slot->tts_isnull;

	for (int i = 0; i < state->num_outputs; i++)
	{
		if (state->child_resnos[i] == TableOidAttributeNumber)
		{
			values[i] = ObjectIdGetDatum(node->ss.ss_currentRelation->rd_id);
			nulls[i] = false;
		}
		else
		{
			values[i] = slot_getattr(child_slot, state->child_resnos[i], &nulls[i]);
		}
	}

	return ExecStoreVirtualTuple(result_slot);
}

static void
columnar_index_scan_end(CustomScanState *node)
{
	ExecEndNode(linitial(node->custom_ps));
}

static void
columnar_index_scan_rescan(CustomScanState *node)
{
	if (node->ss.ps.chgParam != NULL)
	{
		UpdateChangedParamSet(linitial(node->custom_ps), node->ss.ps.chgParam);
	}

	ExecReScan(linitial(node->custom_ps));
}

static struct CustomExecMethods exec_methods = {
	.CustomName = COLUMNAR_INDEX_SCAN_NAME,
	.BeginCustomScan = columnar_index_scan_begin,
	.ExecCustomScan = columnar_index_scan_exec,
	.EndCustomScan = columnar_index_scan_end,
	.ReScanCustomScan = columnar_index_scan_rescan,
	.ExplainCustomScan = NULL,
};

Node *
columnar_index_scan_state_create(CustomScan *cscan)
{
	ColumnarIndexScanState *state =
		(ColumnarIndexScanState *) newNode(sizeof(ColumnarIndexScanState), T_CustomScanState);
	state->custom.methods = &exec_methods;

	if (IsA(linitial(cscan->custom_plans), Sort))
	{
		state->custom.slotOps = &TTSOpsMinimalTuple;
	}

	return (Node *) state;
}
