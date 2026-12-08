/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

#include <postgres.h>
#include "compression/algorithms/common/validity.h"
#include "compression/compression.h"
#include <guc.h>

#define AFC_RLE_CHECKPOINT 16
#define AFC_FIXED_BLOCK_MAX_COUNT 256
#define AFC_DICT_K_CEIL 128
#define AFC_SCATTER_RUN_THRESHOLD 4

#define AFC_FL_MAX_ALIGNMENT 32
#define AFC_SCRATCH_STAGING_BYTES (sizeof(uint64) * AFC_FIXED_BLOCK_MAX_COUNT)
#define AFC_SCRATCH_BYTES (AFC_SCRATCH_STAGING_BYTES + AFC_FL_MAX_ALIGNMENT)
#define AFC_SCRATCH_WORDS (((AFC_SCRATCH_BYTES + 63) / 64) * 8)

#define AFC_PASTE2_(a, b) a##b
#define AFC_PASTE2(a, b) AFC_PASTE2_(a, b)
#define AFC_TFN(prefix) AFC_PASTE2(prefix, AFC_TY)
#define AFC_FN(base) AFC_PASTE2(base, AFC_SUFFIX)

#define AFC_PICK_(name, f) name##f
#define AFC_PICK(name, f) AFC_PICK_(name, f)
#define AFC_TY AFC_PICK(AFC_TY_, AFC_FLOAT)
#define AFC_TY_0 uint64
#define AFC_TY_1 uint32
#define AFC_SUFFIX AFC_PICK(AFC_SUFFIX_, AFC_FLOAT)
#define AFC_SUFFIX_0 _double
#define AFC_SUFFIX_1 _float

typedef union AFCBlockBuffer
{
	uint64 elem_double[AFC_FIXED_BLOCK_MAX_COUNT];
	uint32 elem_float[AFC_FIXED_BLOCK_MAX_COUNT];
} AFCBlockBuffer;

typedef enum AFCGlobalFlags
{
	/* bit 0 is the validity format of common/validity.h */
	AFC_FLAG_NULL_RAW = CM_VALIDITY_RAW,
	AFC_FLAG_NULL_SUMMARY = CM_VALIDITY_SUMMARY,
	AFC_FLAG_FLOAT32 = 0x02,
} AFCGlobalFlags;

/* these ensure that we don't get unexpected changes coming from the common headers */
StaticAssertDecl(AFC_FLAG_NULL_RAW == 0x0, "CM_VALIDITY_RAW value has changed, must be 0x0");
StaticAssertDecl(AFC_FLAG_NULL_SUMMARY == 0x1,
				 "CM_VALIDITY_SUMMARY value has changed, must be 0x1");
StaticAssertDecl((AFC_FLAG_FLOAT32 & CM_VALIDITY_MASK) == 0,
				 "AFC_FLAG_FLOAT32 overlaps the validity bit");

typedef struct AFCCompressed
{
	CompressedDataHeaderFields;
	uint8 flags;
	uint16 valid_count;
	uint16 null_count;
	uint16 num_blocks;
	uint8 values[FLEXIBLE_ARRAY_MEMBER];
} AFCCompressed;

/* checks the header and decodes the validity bitmap, leaves `si` at the first block */
static inline const AFCCompressed *
afc_parse_header(StringInfo si, Oid element_type, MemoryContext mctx, uint64 **validity_bitmap,
				 size_t *n_valid_runs)
{
	const AFCCompressed *header =
		(const AFCCompressed *) consumeCompressedData(si, sizeof(AFCCompressed));
	bool f32 = (header->flags & AFC_FLAG_FLOAT32) != 0;

	CheckCompressedData(header->valid_count > 0);
	CheckCompressedData(header->num_blocks > 0);
	CheckCompressedData(element_type == (f32 ? FLOAT4OID : FLOAT8OID));

	size_t total_count = (size_t) header->valid_count + header->null_count;

	CheckCompressedData(total_count <= GLOBAL_MAX_ROWS_PER_COMPRESSION);
	CheckCompressedData(header->num_blocks <= header->valid_count);

	*validity_bitmap = NULL;
	*n_valid_runs = 0;
	if (header->null_count > 0)
	{
		size_t validity_size = ((total_count + 63) / 64) * 8;
		size_t decoded;

		*validity_bitmap = MemoryContextAlloc(mctx, validity_size);
		decoded = cm_validity_bitmap_decode(si,
											total_count,
											header->null_count,
											*validity_bitmap,
											header->flags,
											n_valid_runs);
		CheckCompressedData(
			(decoded == validity_size && (header->flags & AFC_FLAG_NULL_SUMMARY) == 0) ||
			(decoded < validity_size && (header->flags & AFC_FLAG_NULL_SUMMARY) != 0));
	}

	CheckCompressedData(header->num_blocks <=
						((GLOBAL_MAX_ROWS_PER_COMPRESSION / AFC_RLE_CHECKPOINT) + 1));
	return header;
}
