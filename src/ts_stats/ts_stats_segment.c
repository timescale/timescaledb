/*
 * This file and its contents are licensed under the Apache License 2.0.
 * Please see the included NOTICE for copyright information and
 * LICENSE-APACHE for a copy of the license.
 */

#include "ts_stats_segment.h"

#include <postgres.h>
#include "utils/syscache.h"
#include <miscadmin.h>
#include <storage/lwlock.h>

#include "../loader/ts_stats_handles.h"
#include <storage/dsm.h>
#include <storage/shmem.h>

/*
 * The memory segments for each database are registered in a global handle
 * table, created by the loader. We cannot use the DSM registry
 * (GetNamedDSMSegment) here, because it pins the named segments forever and
 * offers no way to remove them, so the segments of dropped databases would
 * leak.
 *
 * When a new segment is created, we sweep through the entries and remove the
 * segments for the databases that have been dropped. If there are more than
 * TS_STATS_MAX_DATABASES databases, or if the segment creation fails for any
 * reason, we disable stats tracking for the current database.
 */

static TsObservHandleEntry *
ts_stats_handle_find_free_entry(TsObservHandleTable *tbl)
{
	for (uint32 i = 0; i < tbl->max_entries; i++)
	{
		if (!OidIsValid(tbl->entries[i].dboid))
		{
			return &tbl->entries[i];
		}
	}
	return NULL;
}

static TsObservHandleEntry *
ts_stats_handle_find_entry(TsObservHandleTable *tbl, Oid dboid, int segment_type)
{
	for (uint32 i = 0; i < tbl->max_entries; i++)
	{
		if (tbl->entries[i].dboid == dboid && tbl->entries[i].segment_type == segment_type)
		{
			return &tbl->entries[i];
		}
	}
	return NULL;
}

static void
ts_stats_handle_sweep_stale(TsObservHandleTable *tbl)
{
	Assert(IsTransactionState());

	typedef struct
	{
		uint32 idx;
		Oid dboid;
	} SnapEntry;

	SnapEntry snap[TS_STATS_MAX_DATABASES];
	SnapEntry gone[TS_STATS_MAX_DATABASES];
	dsm_handle unpin[TS_STATS_MAX_DATABASES];
	uint32 snap_n = 0, gone_n = 0, unpin_n = 0;

	/* Sweep through the handle table and take a snapshot of valid entries */
	LWLockAcquire(&tbl->lock, LW_EXCLUSIVE);
	for (uint32 i = 0; i < TS_STATS_MAX_DATABASES; i++)
	{
		if (OidIsValid(tbl->entries[i].dboid))
		{
			snap[snap_n++] = (SnapEntry){ i, tbl->entries[i].dboid };
		}
	}
	LWLockRelease(&tbl->lock);

	/* Check which entries are no longer valid */
	for (uint32 j = 0; j < snap_n; j++)
	{
		HeapTuple tup = SearchSysCache1(DATABASEOID, ObjectIdGetDatum(snap[j].dboid));
		if (!HeapTupleIsValid(tup))
		{
			gone[gone_n++] = snap[j];
		}
		else
		{
			ReleaseSysCache(tup);
		}
	}

	/* Remove stale entries from the handle table */
	LWLockAcquire(&tbl->lock, LW_EXCLUSIVE);
	for (uint32 k = 0; k < gone_n; k++)
	{
		TsObservHandleEntry *e = &tbl->entries[gone[k].idx];
		if (e->dboid == gone[k].dboid)
		{
			unpin[unpin_n++] = e->handle;
			e->dboid = InvalidOid;
			e->handle = 0;
		}
	}
	LWLockRelease(&tbl->lock);

	/* Unpin the stale segments */
	for (uint32 m = 0; m < unpin_n; m++)
	{
		dsm_unpin_segment(unpin[m]);
	}
}

static void *
ts_stats_segment_create(TsObservHandleTable *tbl, const TsStatsSegmentDesc *desc)
{
	/*
	 * A new segment is needed, which usually means that this backend
	 * connected to a freshly created database. Take this opportunity to
	 * remove the segments of the databases that have been dropped, so that
	 * they don't accumulate.
	 */
	ts_stats_handle_sweep_stale(tbl);

	Size seg_size = desc->size_fn();

	dsm_segment *local_seg = dsm_create(seg_size, 0);
	if (local_seg == NULL)
	{
		return NULL;
	}

	dsm_pin_segment(local_seg);
	dsm_pin_mapping(local_seg);
	dsm_handle local_handle = dsm_segment_handle(local_seg);

	void *obs = dsm_segment_address(local_seg);
	desc->init_fn(obs);

	LWLockAcquire(&tbl->lock, LW_EXCLUSIVE);

	TsObservHandleEntry *entry = ts_stats_handle_find_entry(tbl, MyDatabaseId, desc->segment_type);
	if (entry != NULL)
	{
		dsm_handle winner_handle = entry->handle;
		LWLockRelease(&tbl->lock);

		dsm_unpin_segment(local_handle);
		dsm_detach(local_seg);

		dsm_segment *winner_seg = dsm_attach(winner_handle);
		if (winner_seg == NULL)
		{
			return NULL;
		}
		dsm_pin_mapping(winner_seg);
		return dsm_segment_address(winner_seg);
	}

	entry = ts_stats_handle_find_free_entry(tbl);

	/* Table full. */
	if (entry == NULL)
	{
		LWLockRelease(&tbl->lock);
		dsm_unpin_segment(local_handle);
		dsm_detach(local_seg);
		elog(LOG,
			 "%s: handle table full, %s disabled "
			 "for database %u",
			 desc->name,
			 desc->description,
			 MyDatabaseId);
		return NULL;
	}

	/* Publish. */
	entry->dboid = MyDatabaseId;
	entry->handle = local_handle;
	entry->segment_type = desc->segment_type;
	LWLockRelease(&tbl->lock);
	return obs;
}

/*
 * Finds the segment of the current database, or creates and publishes it.
 * Returns NULL if there is none to use.
 */
static void *
ts_stats_segment_attach_or_create(const TsStatsSegmentDesc *desc)
{
	TsObservHandleTable **rv =
		(TsObservHandleTable **) find_rendezvous_variable("ts_stats_handles");
	TsObservHandleTable *tbl = *rv;
	if (tbl == NULL)
	{
		return NULL;
	}

	LWLockAcquire(&tbl->lock, LW_SHARED);
	TsObservHandleEntry *entry = ts_stats_handle_find_entry(tbl, MyDatabaseId, desc->segment_type);

	if (entry != NULL)
	{
		dsm_segment *seg = dsm_find_mapping(entry->handle);
		if (seg == NULL)
		{
			seg = dsm_attach(entry->handle);
			if (seg != NULL)
			{
				dsm_pin_mapping(seg);
			}
		}
		LWLockRelease(&tbl->lock);

		if (seg != NULL)
		{
			void *addr = dsm_segment_address(seg);
			if (*(uint32 *) addr != TS_STATS_SHMEM_MAGIC)
			{
				elog(WARNING,
					 "%s: segment for database %u has unexpected magic, disabling",
					 desc->name,
					 MyDatabaseId);
				return NULL;
			}
			return addr;
		}
	}
	else
	{
		LWLockRelease(&tbl->lock);
	}

	return ts_stats_segment_create(tbl, desc);
}

/*
 * Per-backend result of the segment lookup, one per segment type. MyDatabaseId
 * is fixed for a backend's lifetime, so the result is safe to reuse.
 */
typedef enum TsStatsSegmentStatus
{
	TS_STATS_SEGMENT_UNTRIED = 0,
	TS_STATS_SEGMENT_FOUND,
	TS_STATS_SEGMENT_UNAVAILABLE,
} TsStatsSegmentStatus;

typedef struct TsStatsSegmentState
{
	TsStatsSegmentStatus status;
	void *seg; /* set when status is FOUND */
} TsStatsSegmentState;

static TsStatsSegmentState segment_state[TS_STATS_TYPE_MAX + 1];

void *
ts_stats_segment_get_or_create(const TsStatsSegmentDesc *desc)
{
	Assert(desc->segment_type > 0 && desc->segment_type <= TS_STATS_TYPE_MAX);
	TsStatsSegmentState *state = &segment_state[desc->segment_type];

	if (likely(state->status == TS_STATS_SEGMENT_FOUND))
	{
		return state->seg;
	}

	if (state->status == TS_STATS_SEGMENT_UNAVAILABLE)
	{
		return NULL;
	}

	/* Set before the lookup, so that an error during it is not retried. */
	state->status = TS_STATS_SEGMENT_UNAVAILABLE;
	state->seg = ts_stats_segment_attach_or_create(desc);
	if (state->seg != NULL)
	{
		state->status = TS_STATS_SEGMENT_FOUND;
	}
	return state->seg;
}
