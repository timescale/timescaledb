/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

#include <postgres.h>
#include <fmgr.h>
#include <utils.h>

#include "chunk.h"
#include "ts_catalog/compression_settings.h"

extern Datum tsl_create_compressed_chunk(PG_FUNCTION_ARGS);
extern Datum tsl_compress_chunk(PG_FUNCTION_ARGS);
extern Datum tsl_decompress_chunk(PG_FUNCTION_ARGS);
extern Datum tsl_rebuild_columnstore(PG_FUNCTION_ARGS);
extern bool compressed_chunk_uses_missing_values(Relation rel);
extern void rebuild_compressed_chunk(Chunk *chunk);
extern Datum tsl_rebuild_sparse_index(PG_FUNCTION_ARGS);
extern Datum tsl_move_to_columnstore(PG_FUNCTION_ARGS);
extern Oid tsl_compress_chunk_wrapper(Chunk *chunk, bool if_not_compressed, bool recompress);
extern void tsl_compression_chunk_create(Chunk *src_chunk);
extern Oid compression_get_chunk_owner(const Chunk *chunk);

extern Datum tsl_get_compressed_chunk_index_for_recompression(
	PG_FUNCTION_ARGS); // arg is oid of uncompressed chunk

extern void compression_chunk_size_catalog_insert(int32 src_chunk_id, const RelationSize *src_size,
												  const RelationSize *compress_size,
												  int64 rowcnt_pre_compression,
												  int64 rowcnt_post_compression,
												  int64 rowcnt_frozen);
extern Datum tsl_estimate_compressed_batch_size(PG_FUNCTION_ARGS);

extern bool is_chunk_orderby_nullhandling(CompressionSettings *settings);
