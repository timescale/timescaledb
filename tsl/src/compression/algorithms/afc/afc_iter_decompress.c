/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

#include <string.h>
#include "afc_iter_decompress.h"
#include "afc_blocks.h"
#include "afc_internal.h"
#include "compression/arrow_c_data_interface.h"

typedef struct AFCDecompressionIterator
{
	DecompressionIterator base;

	StringInfoData si;
	bool is_float;

	uint64 *validity_bitmap;
	size_t total_count;
	size_t row;
	uint32 blocks_left;
	size_t valid_remaining;

	AFCBlock blk;
	uint32 block_fill;
	uint32 block_pos;

	uint32 *block_offsets;
	uint32 block_idx;

	MemoryContext lazy_context;
	uint8 *buf;
	uint8 *scratch;
} AFCDecompressionIterator;

static inline size_t
afc_iter_parse_block(AFCDecompressionIterator *it, AFCBlock *blk)
{
	return it->is_float ? afc_parse_one_block_float(blk, &it->si) :
						  afc_parse_one_block(blk, &it->si);
}

static uint32
afc_iter_load_block(AFCDecompressionIterator *it, size_t max_elements)
{
	size_t count = afc_iter_parse_block(it, &it->blk);

	CheckCompressedData(count <= max_elements);
	if (it->blk.type != AFC_BT_RLE)
	{
		Assert(count <= AFC_FIXED_BLOCK_MAX_COUNT);
		if (it->buf == NULL)
		{
			size_t scratch_bytes = AFC_SCRATCH_BYTES - AFC_FL_MAX_ALIGNMENT;
			size_t buf_bytes = (size_t) AFC_FIXED_BLOCK_MAX_COUNT * sizeof(uint64);
			MemoryContext old_context = MemoryContextSwitchTo(it->lazy_context);
			uint8 *raw = palloc_aligned(scratch_bytes + buf_bytes, AFC_FL_MAX_ALIGNMENT, 0);
			MemoryContextSwitchTo(old_context);

			it->scratch = raw;
			it->buf = raw + scratch_bytes;
		}
		if (it->is_float)
		{
			afc_decompress_one_block_float(&it->blk, it->buf, it->scratch);
		}
		else
		{
			afc_decompress_one_block_double(&it->blk, it->buf, it->scratch);
		}
	}
	return (uint32) count;
}

static inline uint64
afc_iter_raw_value_double(const AFCDecompressionIterator *it, uint32 pos)
{
	if (it->blk.type == AFC_BT_RLE)
	{
		return afc_block_rle_value_double(&it->blk.data.rle);
	}
	return ((const uint64 *) it->buf)[pos];
}

static inline uint32
afc_iter_raw_value_float(const AFCDecompressionIterator *it, uint32 pos)
{
	if (it->blk.type == AFC_BT_RLE)
	{
		return afc_block_rle_value_float(&it->blk.data.rle);
	}
	return ((const uint32 *) it->buf)[pos];
}

static inline Datum
afc_iter_value_datum(const AFCDecompressionIterator *it, uint32 pos)
{
	if (it->is_float)
	{
		uint32 v = afc_iter_raw_value_float(it, pos);
		float f;

		memcpy(&f, &v, sizeof(f));
		return Float4GetDatum(f);
	}

	uint64 v = afc_iter_raw_value_double(it, pos);
	double d;

	memcpy(&d, &v, sizeof(d));
	return Float8GetDatum(d);
}

static DecompressResult
afc_iter_try_next_forward(DecompressionIterator *base)
{
	AFCDecompressionIterator *it = (AFCDecompressionIterator *) base;

	if (it->row == it->total_count)
	{
		CheckCompressedData(it->blocks_left == 0 && it->block_pos == it->block_fill);
		return (DecompressResult){ .is_done = true };
	}

	size_t row = it->row++;
	if (!arrow_row_is_valid(it->validity_bitmap, row))
	{
		return (DecompressResult){ .is_null = true };
	}

	if (it->block_pos == it->block_fill)
	{
		CheckCompressedData(it->blocks_left > 0);
		it->blocks_left--;
		it->block_fill = afc_iter_load_block(it, it->valid_remaining);
		it->valid_remaining -= it->block_fill;
		it->block_pos = 0;
	}

	return (DecompressResult){ .val = afc_iter_value_datum(it, it->block_pos++) };
}

static DecompressResult
afc_iter_try_next_reverse(DecompressionIterator *base)
{
	AFCDecompressionIterator *it = (AFCDecompressionIterator *) base;

	if (it->row == 0)
	{
		return (DecompressResult){ .is_done = true };
	}

	size_t row = --it->row;
	if (!arrow_row_is_valid(it->validity_bitmap, row))
	{
		return (DecompressResult){ .is_null = true };
	}

	if (it->block_pos == 0)
	{
		CheckCompressedData(it->block_idx > 0);
		it->block_idx--;
		it->si.cursor = it->block_offsets[it->block_idx];
		it->block_fill = afc_iter_load_block(it, it->total_count);
		it->block_pos = it->block_fill;
	}

	return (DecompressResult){ .val = afc_iter_value_datum(it, --it->block_pos) };
}

static AFCDecompressionIterator *
afc_iter_create(Datum compressed, Oid element_type, bool forward, const AFCCompressed **header_out)
{
	StringInfoData si = { .data = DatumGetPointer(compressed),
						  .len = VARSIZE(DatumGetPointer(compressed)) };
	uint64 *validity_bitmap;
	size_t n_valid_runs;
	const AFCCompressed *header =
		afc_parse_header(&si, element_type, CurrentMemoryContext, &validity_bitmap, &n_valid_runs);
	AFCDecompressionIterator *it = palloc0(sizeof(AFCDecompressionIterator));

	it->is_float = (header->flags & AFC_FLAG_FLOAT32) != 0;
	it->base.compression_algorithm = COMPRESSION_ALGORITHM_AFC;
	it->base.forward = forward;
	it->base.element_type = element_type;
	it->base.try_next = forward ? afc_iter_try_next_forward : afc_iter_try_next_reverse;
	it->total_count = (size_t) header->valid_count + header->null_count;
	it->validity_bitmap = validity_bitmap;
	it->lazy_context = CurrentMemoryContext;
	it->si = si;
	*header_out = header;
	return it;
}

DecompressionIterator *
afc_decompression_iterator_from_datum_forward(Datum compressed, Oid element_type)
{
	const AFCCompressed *header;
	AFCDecompressionIterator *it = afc_iter_create(compressed, element_type, true, &header);

	it->blocks_left = header->num_blocks;
	it->valid_remaining = header->valid_count;
	return &it->base;
}

DecompressionIterator *
afc_decompression_iterator_from_datum_reverse(Datum compressed, Oid element_type)
{
	const AFCCompressed *header;
	AFCDecompressionIterator *it = afc_iter_create(compressed, element_type, false, &header);
	size_t total_packed = 0;

	it->block_offsets = palloc(sizeof(uint32) * header->num_blocks);
	for (uint32 b = 0; b < header->num_blocks; b++)
	{
		AFCBlock blk;

		it->block_offsets[b] = (uint32) it->si.cursor;
		total_packed += afc_iter_parse_block(it, &blk);
		CheckCompressedData(total_packed <= header->valid_count);
	}
	CheckCompressedData(total_packed == header->valid_count);

	it->block_idx = header->num_blocks;
	it->row = it->total_count;
	return &it->base;
}
