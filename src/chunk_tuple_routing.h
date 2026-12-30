/*
 * This file and its contents are licensed under the Apache License 2.0.
 * Please see the included NOTICE for copyright information and
 * LICENSE-APACHE for a copy of the license.
 */
#pragma once

#include <postgres.h>
#include <access/tupconvert.h>
#include <executor/nodeModifyTable.h>

#include "chunk_insert_state.h"
#include "hypertable.h"

typedef struct ModifyHypertableState ModifyHypertableState;

typedef struct ChunkTupleRouting
{
	Hypertable *hypertable;
	/*
	 * When single_chunk_insert is true, root_rel and root_rri point to the
	 * chunk being inserted into. Otherwise, they point to the hypertable.
	 */
	Relation root_rel;
	ResultRelInfo *root_rri;
	bool single_chunk_insert;
	/* Conversion of chunk-layout rows to hypertable layout for single chunk inserts */
	TupleConversionMap *chunk_to_hyper_map;
	TupleTableSlot *hyper_slot;

	SubspaceStore *subspace;
	EState *estate;
	bool create_compressed_chunk;

	ModifyHypertableState *mht_state; /* state for the ModifyHypertable custom scan node */
	ChunkInsertState *cis;

	SharedCounters *counters; /* shared counters for the current statement */

	/*
	 * Cached ON CONFLICT DO UPDATE unique-column check. The check is statement-constant,
	 * so it runs once on the first compressed-chunk route and is reused for every later row.
	 * conflict_update_col is the attribute number of a changed unique column to report,
	 * or InvalidAttrNumber when no unique column changes. AttrNumber is only used for error
	 * reporting.
	 */
	bool conflict_update_col_checked;
	AttrNumber conflict_update_col;
} ChunkTupleRouting;

ChunkTupleRouting *ts_chunk_tuple_routing_create(EState *estate, Hypertable *ht,
												 ResultRelInfo *rri);
void ts_chunk_tuple_routing_destroy(ChunkTupleRouting *ctr);
ChunkInsertState *ts_chunk_tuple_routing_find_chunk(ChunkTupleRouting *ctr, Point *point);
TupleTableSlot *ts_chunk_tuple_routing_hypertable_slot(ChunkTupleRouting *ctr,
													   TupleTableSlot *slot);
extern void ts_chunk_tuple_routing_decompress_for_insert(ChunkTupleRouting *ctr,
														 ChunkInsertState *cis,
														 TupleTableSlot *slot, bool update_counter);
