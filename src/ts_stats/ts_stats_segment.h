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
