/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#include <postgres.h>
#include <nodes/pathnodes.h>
#include <nodes/plannodes.h>
#include <utils/relcache.h>

#include "nodes/columnar_scan/vector_quals.h"

/*
 * The indexes of settings that we have to pass through the custom_private list.
 */
typedef enum
{
	VASI_GroupingType = 0,
	VASI_PostgresQuals,
	VASI_Count
} VectorAggSettingsIndex;

extern void _vector_agg_init(void);
extern bool vector_agg_ordering_prevents_vectorization(Path *path, PathTarget *target);
extern void vectoragg_plan_columnar_scan(Plan *childplan, VectorQualInfo *vqi);
Plan *try_insert_vector_agg_node(Plan *plan);
bool has_vector_agg_node(Plan *plan, bool *has_some_agg);
bool ts_is_vector_agg_plan(Plan *plan);
