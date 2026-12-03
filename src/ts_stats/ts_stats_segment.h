/*
 * This file and its contents are licensed under the Apache License 2.0.
 * Please see the included NOTICE for copyright information and
 * LICENSE-APACHE for a copy of the license.
 */
#pragma once

#include "ts_stats_defs.h"

/*
 * Descriptor of one kind of per-database statistics segment, for example the
 * chunk statistics.
 *
 * Creating a segment and finding the segment of the current database works
 * the same way for every kind. The descriptor holds the parts that differ:
 * the type number, the names used in log messages, the size of a new segment
 * and how to initialize it.
 *
 * Each kind defines one static descriptor and sets the fields up to init_fn.
 * The last two fields are managed by ts_stats_segment_get(), which uses them
 * to remember, for this backend, the segment it found or that there is none
 * to use. Leave them zero.
 *
 * init_fn must set the first four bytes of the segment to
 * TS_STATS_SHMEM_MAGIC, so the segment's struct must start with a uint32
 * magic field. A backend that attaches to an existing segment checks it.
 */
typedef struct TsStatsSegmentDesc
{
	int segment_type;			/* TS_STATS_TYPE_* from loader/ts_stats_handles.h */
	const char *name;			/* for log messages */
	const char *description;	/* what is disabled without the segment, for log messages */
	Size (*size_fn)(void);		/* size of a new segment */
	void (*init_fn)(void *seg); /* one-time init of a freshly created segment */
	void *cached;				/* per-backend: the mapped segment */
	bool rendezvous_checked;	/* per-backend: looked for the segment, don't do it again */
} TsStatsSegmentDesc;

/*
 * Returns the segment described by desc for the current database, creating it
 * lazily on first call. Returns NULL if the loader's handle table is not
 * available or is full, if the segment cannot be created, or if a published
 * segment is found with an unexpected magic.
 *
 * The returned pointer is cached per-backend in desc. A NULL result is
 * remembered as well, so the lookup is not repeated in this backend.
 */
void *ts_stats_segment_get(TsStatsSegmentDesc *desc);

/*
 * Returns the chunk statistics segment for the current database, creating it
 * lazily on first call.  Returns NULL if statistics collection is disabled
 * (max_chunks == 0), if DSM allocation fails, or if a published segment is
 * found with an unexpected magic, i.e. not initialized.
 *
 * The returned pointer is cached per-backend.
 */
TsStatsChunkSegment *ts_get_stats_chunk_segment(void);

/*
 * Logical reset — clears all cached chunks WITHOUT touching the segment's
 * structural fields.
 */
void ts_stats_chunk_segment_reset(TsStatsChunkSegment *seg);

/* Try to find the location of the next available slot for upsert.
 *  - if the chunk already exists, return its slot index, and sets the
 *    in-progress flag for the slot
 *  - if the chunk doesn't exists, find try to find an empty slot for it and
 *    sets the in-progress flag for the slot
 *  - if there are no empty slots, find the oldest candidate in the oldest
 *    bucket and evict it by updating the slot's compressed_relid and setting
 *    the in-progress flag for the slot
 *  - the search is limited to the search window (TS_STATS_PROBE_WIDTH slots) in each
 *    bucket, and the buckets are traversed in recency order. if all slots are
 *    in-progress in the window, the function returns TS_STATS_INVALID_IDX
 *
 * Note that this call updates:
 *  - the in-progress flag of the slot, as mentioned above
 *  - the sequence number of the slot, which by itself should prevent eviction
 *  - the last update sequence for the bucket, which affects the recency order of the buckets
 */
int32 ts_stats_chunk_segment_prepare_upsert(TsStatsChunkSegment *seg, TsStatsRelids relids);

/* Once the caller prepared the slot for upsert and updated the stats, it should call this
 * function to clear the in-progress flag and thus make the slot eligible for eviction and
 * communicate to the readers that the slot can be read consistently.
 */
void ts_stats_chunk_segment_finish_upsert(TsStatsChunkSegment *seg, int32 slot_idx,
										  Oid compressed_relid);

/* Lookup — find an existing slot without allocating a new one. Return the global position of the
 * slot within all slots, ignoring buckets. Returns TS_STATS_INVALID_IDX on miss.
 */
int32 ts_stats_chunk_segment_lookup(TsStatsChunkSegment *seg, Oid compressed_relid);
