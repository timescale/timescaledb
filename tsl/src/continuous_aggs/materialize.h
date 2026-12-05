/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

#include <postgres.h>
#include "common.h"
#include "ts_catalog/continuous_agg.h"
#include <fmgr.h>
#include <nodes/pg_list.h>
#include <utils/array.h>

typedef struct SchemaAndName
{
	Name schema;
	Name name;
} SchemaAndName;

/***********************
 * Time ranges
 ***********************/

typedef struct TimeRange
{
	Oid type;
	Datum start;
	Datum end;
} TimeRange;

typedef struct InternalTimeRange
{
	Oid type;
	int64 start; /* inclusive */
	int64 end;	 /* exclusive */
	bool start_isnull;
	bool end_isnull;
} InternalTimeRange;

/* Stats about cagg materializations */
typedef struct MaterializationStats
{
	/* Whether any range that changed rows was materialized tenant-scoped, and
	 * whether any was materialized in full. A range that changed nothing is skipped */
	bool any_granular;
	bool any_full;
	uint64 rows_materialized;
	uint64 rows_deleted;
} MaterializationStats;

/*
 * stats accumulates what this materialization did; pass NULL to not collect.
 */
void continuous_agg_update_materialization(Hypertable *mat_ht, const ContinuousAgg *cagg,
										   SchemaAndName partial_view,
										   SchemaAndName materialization_table,
										   const NameData *time_column_name,
										   InternalTimeRange materialization_range,
										   const char *tenant_column, const char *tenant_coltype,
										   ArrayType *tenant_list, MaterializationStats *stats);
void continuous_agg_update_watermark(Hypertable *mat_ht, SchemaAndName materialization_table,
									 const NameData *time_column_name, InternalTimeRange range);
