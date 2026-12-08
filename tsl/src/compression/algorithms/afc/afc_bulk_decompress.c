/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

#include <string.h>
#include "afc_bulk_decompress.h"
#include "afc_blocks.h"
#include "afc_internal.h"
#include "compression/algorithms/common/utils.h"
#include "compression/compression.h"
#include <port/pg_bitutils.h>
#include <stdint.h>

/* NOLINTBEGIN(bugprone-macro-parentheses) */

#define AFC_SCATTER_LOOP(NAME, STY, MEMMOVE_SCATTER)                                               \
	static inline void NAME(uint8 *dest,                                                           \
							const uint64 *validity,                                                \
							size_t total_count,                                                    \
							size_t valid_count)                                                    \
	{                                                                                              \
		STY *data = (STY *) dest;                                                                  \
		int32 last_word = (int32) ((total_count - 1) / 64);                                        \
		uint32 src_end = valid_count;                                                              \
		for (int32 w = last_word; w >= 0; --w)                                                     \
		{                                                                                          \
			uint64 word = validity[w];                                                             \
			uint32 chunk = (w == last_word) ? (total_count - (uint32) w * 64) : 64;                \
			uint32 nbits = (uint32) cm_popcount64(word);                                           \
			uint32 src_start = src_end - nbits;                                                    \
			uint32 dst_start = (uint32) w * 64;                                                    \
			if (nbits == chunk)                                                                    \
			{                                                                                      \
				if (src_start != dst_start)                                                        \
				{                                                                                  \
					memmove(data + dst_start, data + src_start, nbits * sizeof(STY));              \
				}                                                                                  \
			}                                                                                      \
			else if (nbits > 0)                                                                    \
			{                                                                                      \
				if (MEMMOVE_SCATTER)                                                               \
				{                                                                                  \
					uint32 src_idx = src_start + nbits;                                            \
					uint64 bits = word;                                                            \
					while (bits != 0)                                                              \
					{                                                                              \
						int hi = pg_leftmost_one_pos64(bits);                                      \
						uint64 zeros = ~bits & (((uint64) 1 << hi) - 1);                           \
						int lo = (zeros == 0) ? 0 : pg_leftmost_one_pos64(zeros) + 1;              \
						uint32 len = (uint32) (hi - lo + 1);                                       \
						src_idx -= len;                                                            \
						memmove(data + dst_start + (uint32) lo,                                    \
								data + src_idx,                                                    \
								len * sizeof(STY));                                                \
						bits &= (lo == 0) ? 0 : (((uint64) 1 << lo) - 1);                          \
					}                                                                              \
				}                                                                                  \
				else                                                                               \
				{                                                                                  \
					uint32 src_idx = src_start + nbits - 1;                                        \
					uint64 bits = word;                                                            \
					while (bits != 0)                                                              \
					{                                                                              \
						int b = pg_leftmost_one_pos64(bits);                                       \
						data[dst_start + (uint32) b] = data[src_idx--];                            \
						bits ^= ((uint64) 1 << b);                                                 \
					}                                                                              \
				}                                                                                  \
			}                                                                                      \
			src_end = src_start;                                                                   \
		}                                                                                          \
	}

#define AFC_BACKWARD_SCATTER(TY, STY)                                                              \
	AFC_SCATTER_LOOP(afc_backward_scatter_##TY##_bits, STY, 0)                                     \
	AFC_SCATTER_LOOP(afc_backward_scatter_##TY##_runs, STY, 1)                                     \
	static inline void afc_backward_scatter_##TY(uint8 *dest,                                      \
												 const uint64 *validity,                           \
												 size_t total_count,                               \
												 size_t valid_count,                               \
												 bool memmove_scatter)                             \
	{                                                                                              \
		if (memmove_scatter)                                                                       \
			afc_backward_scatter_##TY##_runs(dest, validity, total_count, valid_count);            \
		else                                                                                       \
			afc_backward_scatter_##TY##_bits(dest, validity, total_count, valid_count);            \
	}

AFC_BACKWARD_SCATTER(uint64, int64)
AFC_BACKWARD_SCATTER(uint32, int32)
#undef AFC_BACKWARD_SCATTER
#undef AFC_SCATTER_LOOP

/* NOLINTEND(bugprone-macro-parentheses) */

extern ArrowArray *
afc_decompress_all(Datum compressed, Oid element_type, MemoryContext dest_mctx)
{
	StringInfoData si = { .data = DatumGetPointer(compressed),
						  .len = VARSIZE(DatumGetPointer(compressed)) };
	uint64 *validity_bitmap;
	size_t n_valid_runs;

	/* the header validation is done in `afc_parse_header` below */
	const AFCCompressed *header =
		afc_parse_header(&si, element_type, dest_mctx, &validity_bitmap, &n_valid_runs);

	bool f32 = (header->flags & AFC_FLAG_FLOAT32) != 0;
	size_t total_count = (size_t) header->valid_count + header->null_count;
	bool memmove_scatter =
		(header->null_count > 0 && n_valid_runs * AFC_SCATTER_RUN_THRESHOLD <= header->valid_count);

	size_t values_size = total_count * (f32 ? sizeof(uint32) : sizeof(uint64));
	size_t arrow_data_size = sizeof(ArrowArray) + sizeof(void *) * 2;

	/*
	 * the conversion to Datum always reads 8 bytes, so a float4 at the end
	 * needs 4 more. zeroed, so the unused Datum bytes are defined.
	 */
	const size_t values_padding = 8;
	ArrowArray *array =
		(ArrowArray *) MemoryContextAlloc(dest_mctx,
										  arrow_data_size + values_size + values_padding);

	memset(array, 0, arrow_data_size);
	const void **buffers = (const void **) &array[1];
	uint8 *decompressed_values = ((uint8 *) array) + arrow_data_size;
	memset(decompressed_values + values_size, 0, values_padding);

	array->length = total_count;
	array->null_count = header->null_count;
	array->n_buffers = 2;
	array->buffers = buffers;
	array->buffers[0] = validity_bitmap;
	array->buffers[1] = decompressed_values;

	uint64 unaligned_scratch_buffer[AFC_SCRATCH_WORDS];
	uint8 *scratch_buffer =
		(uint8 *) (((uintptr_t) unaligned_scratch_buffer + (AFC_FL_MAX_ALIGNMENT - 1)) &
				   ~(uintptr_t) (AFC_FL_MAX_ALIGNMENT - 1));

	size_t num_decompressed = f32 ? afc_decompress_blocks_float(header->num_blocks,
																&si,
																decompressed_values,
																scratch_buffer,
																header->valid_count) :
									afc_decompress_blocks_double(header->num_blocks,
																 &si,
																 decompressed_values,
																 scratch_buffer,
																 header->valid_count);
	CheckCompressedData(num_decompressed == header->valid_count);

	if (header->null_count > 0 && f32)
	{
		afc_backward_scatter_uint32(decompressed_values,
									validity_bitmap,
									total_count,
									header->valid_count,
									memmove_scatter);
	}
	else if (header->null_count > 0)
	{
		afc_backward_scatter_uint64(decompressed_values,
									validity_bitmap,
									total_count,
									header->valid_count,
									memmove_scatter);
	}

	return array;
}
