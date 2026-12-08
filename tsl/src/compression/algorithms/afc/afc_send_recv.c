/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

#include <string.h>
#include "afc_send_recv.h"
#include "afc_blocks.h"
#include "afc_internal.h"
#include "compression/algorithms/common/validity.h"
#include <guc.h>
#include <lib/stringinfo.h>
#include <libpq/pqformat.h>

void
afc_compressed_send(CompressedDataHeader *header, StringInfo buffer)
{
	const AFCCompressed *data = (const AFCCompressed *) header;

	Assert(header->compression_algorithm == COMPRESSION_ALGORITHM_AFC);

	uint32 stream_size = VARSIZE(data) - sizeof(AFCCompressed);

	pq_sendbyte(buffer, data->flags);
	pq_sendint16(buffer, data->valid_count);
	pq_sendint16(buffer, data->null_count);
	pq_sendint16(buffer, data->num_blocks);
	pq_sendbytes(buffer, (const char *) data->values, stream_size);
}

static void
afc_recv_validate(const AFCCompressed *compressed)
{
	StringInfoData si = { .data = (char *) compressed, .len = VARSIZE(compressed) };

	(void) consumeCompressedData(&si, sizeof(AFCCompressed));

	size_t total_count = (size_t) compressed->valid_count + compressed->null_count;

	if (compressed->null_count > 0)
	{
		size_t bitmap_words = (total_count + 63) / 64;
		size_t validity_size = bitmap_words * sizeof(uint64);
		uint64 *bitmap = palloc(validity_size);
		size_t n_valid_runs;
		size_t decoded = cm_validity_bitmap_decode(&si,
												   total_count,
												   compressed->null_count,
												   bitmap,
												   compressed->flags,
												   &n_valid_runs);

		CheckCompressedData(
			(decoded == validity_size && (compressed->flags & AFC_FLAG_NULL_SUMMARY) == 0) ||
			(decoded < validity_size && (compressed->flags & AFC_FLAG_NULL_SUMMARY) != 0));
		pfree(bitmap);
	}

	CheckCompressedData(compressed->num_blocks <=
						((GLOBAL_MAX_ROWS_PER_COMPRESSION / AFC_RLE_CHECKPOINT) + 1));

	bool f32 = (compressed->flags & AFC_FLAG_FLOAT32) != 0;
	size_t num_elements = 0;

	for (uint16 i = 0; i < compressed->num_blocks; i++)
	{
		AFCBlock blk;

		num_elements += f32 ? afc_parse_one_block_float(&blk, &si) : afc_parse_one_block(&blk, &si);
		CheckCompressedData(num_elements <= compressed->valid_count);
	}
	CheckCompressedData(num_elements == compressed->valid_count);
	CheckCompressedData(si.cursor == si.len);
}

Datum
afc_compressed_recv(StringInfo buffer)
{
	uint8 flags = pq_getmsgbyte(buffer);
	uint16 valid_count = pq_getmsgint(buffer, 2);
	uint16 null_count = pq_getmsgint(buffer, 2);
	uint16 num_blocks = pq_getmsgint(buffer, 2);

	CheckCompressedData((flags & ~0x03) == 0);
	CheckCompressedData(valid_count > 0);
	CheckCompressedData(num_blocks > 0);
	CheckCompressedData(num_blocks <= valid_count);
	CheckCompressedData((uint32) valid_count + null_count <= GLOBAL_MAX_ROWS_PER_COMPRESSION);

	int stream_size = buffer->len - buffer->cursor;
	size_t total_size = sizeof(AFCCompressed) + (size_t) stream_size;

	CheckCompressedData(total_size <= MaxAllocSize);

	AFCCompressed *compressed = palloc(total_size);

	SET_VARSIZE(&compressed->vl_len_, total_size);
	compressed->compression_algorithm = COMPRESSION_ALGORITHM_AFC;
	compressed->flags = flags;
	compressed->valid_count = valid_count;
	compressed->null_count = null_count;
	compressed->num_blocks = num_blocks;
	memcpy(compressed->values, pq_getmsgbytes(buffer, stream_size), (size_t) stream_size);

	afc_recv_validate(compressed);

	PG_RETURN_POINTER(compressed);
}
