/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

#include <string.h>
#include "afc_blocks.h"
#include "afc_decimal.h"
#include "afc_ef_array.h"
#include "afc_utils.h"
#include "compression/algorithms/common/dict.h"
#include "compression/algorithms/fastlanes/fastlanes.h"

static inline size_t afc_block_rle_size(const AFCBlockRLE *block);
static inline uint8 *afc_block_rle_serialize(const AFCBlockRLE *block, uint8 *dest,
											 size_t *max_size);
static inline size_t afc_block_rle_prepare(AFCBlockRLE *block, uint8 lead, StringInfo si);
static inline size_t afc_block_rle_decompress_double(const AFCBlockRLE *block, uint8 *dest);

static inline size_t afc_block_raw_size(const AFCBlockRAW *block);
static inline uint8 *afc_block_raw_serialize(const AFCBlockRAW *block, uint8 *dest,
											 size_t *max_size);
static inline size_t afc_block_raw_prepare(AFCBlockRAW *block, uint8 lead, StringInfo si);
static inline size_t afc_block_raw_decompress_double(const AFCBlockRAW *block, uint8 *dest);

static inline size_t afc_block_dict_size(const AFCBlockDICT *block);
static inline uint8 *afc_block_dict_serialize(const AFCBlockDICT *block, uint8 *dest,
											  size_t *max_size);
static inline size_t afc_block_dict_prepare(AFCBlockDICT *block, uint8 lead, StringInfo si);
static inline size_t afc_block_dict_decompress_double(const AFCBlockDICT *block, uint8 *dest,
													  uint8 *scratch_buffer);

static inline size_t afc_block_dec_size(const AFCBlockDEC *block);
static inline uint8 *afc_block_dec_serialize(const AFCBlockDEC *block, uint8 *dest,
											 size_t *max_size);
static pg_attribute_always_inline size_t afc_block_dec_prepare(AFCBlockDEC *block, uint8 lead,
															   StringInfo si);
static pg_attribute_always_inline size_t afc_block_dec_decompress_double(const AFCBlockDEC *block,
																		 uint8 *dest,
																		 uint8 *scratch_buffer);

static inline size_t afc_block_dictdec_size(const AFCBlockDICTDEC *block);
static inline uint8 *afc_block_dictdec_serialize(const AFCBlockDICTDEC *block, uint8 *dest,
												 size_t *max_size);
static inline size_t afc_block_dictdec_prepare(AFCBlockDICTDEC *block, uint8 lead, StringInfo si);
static inline size_t afc_block_dictdec_decompress_double(const AFCBlockDICTDEC *block, uint8 *dest,
														 uint8 *scratch_buffer);

static inline size_t afc_block_rd_size(const AFCBlockRD *block);
static inline uint8 *afc_block_rd_serialize(const AFCBlockRD *block, uint8 *dest, size_t *max_size);
static inline size_t afc_block_rd_prepare(AFCBlockRD *block, uint8 lead, StringInfo si);
static inline size_t afc_block_rd_decompress_double(const AFCBlockRD *block, uint8 *dest,
													uint8 *scratch_buffer);

static inline size_t afc_block_rle_decompress_float(const AFCBlockRLE *block, uint8 *dest);
static inline size_t afc_block_raw_decompress_float(const AFCBlockRAW *block, uint8 *dest);
static inline size_t afc_block_dict_decompress_float(const AFCBlockDICT *block, uint8 *dest,
													 uint8 *scratch_buffer);
static pg_attribute_always_inline size_t afc_block_dec_decompress_float(const AFCBlockDEC *block,
																		uint8 *dest,
																		uint8 *scratch_buffer);
static inline size_t afc_block_dictdec_decompress_float(const AFCBlockDICTDEC *block, uint8 *dest,
														uint8 *scratch_buffer);
static inline size_t afc_block_rd_decompress_float(const AFCBlockRD *block, uint8 *dest,
												   uint8 *scratch_buffer);
static inline void afc_block_check_float(const AFCBlock *block);

/* clang-format off */

#define AFC_FLOAT 0
#include "afc_blocks_impl.h"

#define AFC_FLOAT 1
#include "afc_blocks_impl.h"

/* clang-format on */

void
afc_free_blocks(AFCBlock *block)
{
	while (block != NULL)
	{
		AFCBlock *next = block->next;
		pfree(block);
		block = next;
	}
}

static inline uint8
afc_block_lead(AFCBlockType type, uint32 bits)
{
	return (uint8) ((type & 0x7) | (bits << 3));
}

void
afc_block_rle_init_double(AFCBlockRLE *block, uint32 count, uint64 double_value)
{
	bool narrow = afc_double_bits_narrow_to_float(double_value);
	uint32 float_value = narrow ? afc_double_bits_to_float_bits(double_value) : 0;

	Assert(count >= 1 && count <= GLOBAL_MAX_ROWS_PER_COMPRESSION);
	block->count = count;
	block->narrow = narrow;
	block->value_len =
		narrow ? afc_high_bytes_needed(float_value, 4) : afc_high_bytes_needed(double_value, 8);
	block->double_value = double_value;
	block->float_value = float_value;
}

void
afc_block_rle_init_float(AFCBlockRLE *block, uint32 count, uint32 float_value)
{
	Assert(count >= 1 && count <= GLOBAL_MAX_ROWS_PER_COMPRESSION);
	block->count = count;
	block->narrow = true;
	block->value_len = afc_high_bytes_needed(float_value, 4);
	block->double_value = afc_float_bits_to_double_bits(float_value);
	block->float_value = float_value;
}

void
afc_block_raw_init(AFCBlockRAW *block, uint32 count, bool narrow, uint8 *body)
{
	Assert(count >= 1 && count <= AFC_FIXED_BLOCK_MAX_COUNT);
	block->count = count;
	block->narrow = narrow;
	block->body = body;
	block->body_size = (size_t) count * (narrow ? sizeof(uint32) : sizeof(uint64));
}

static void
afc_corr_section_init(AFCCorrSection *sec, uint16 m, uint8 W_pd, uint8 W_c, uint8 *section)
{
	sec->m = m;
	sec->W_pd = W_pd;
	sec->W_c = W_c;
	sec->packed_position_deltas_size = m > 0 ? fl_result_bytes(m, W_pd, FL_ELEM_W8) : 0;
	sec->packed_corrections_size = m > 0 ? fl_result_bytes(m, W_c, afc_fl_tier_for(W_c)) : 0;
	sec->position_deltas_body = m > 0 ? section : NULL;
	sec->corrections_body = m > 0 ? section + sec->packed_position_deltas_size + 1 : NULL;
}

static uint8 *
afc_corr_section_serialize(const AFCCorrSection *sec, uint8 *dest)
{
	if (sec->m == 0)
	{
		return dest;
	}
	memcpy(dest, sec->position_deltas_body, sec->packed_position_deltas_size);
	dest += sec->packed_position_deltas_size;
	*dest++ = sec->W_c;
	memcpy(dest, sec->corrections_body, sec->packed_corrections_size);
	return dest + sec->packed_corrections_size;
}

static pg_attribute_always_inline void
afc_corr_section_prepare(AFCCorrSection *sec, uint16 m, uint8 W_pd, StringInfo si)
{
	sec->m = 0;
	sec->W_pd = 0;
	sec->W_c = 0;
	sec->position_deltas_body = NULL;
	sec->corrections_body = NULL;
	sec->packed_position_deltas_size = 0;
	sec->packed_corrections_size = 0;
	if (m == 0)
	{
		return;
	}
	sec->packed_position_deltas_size = fl_result_bytes(m, W_pd, FL_ELEM_W8);
	sec->position_deltas_body =
		(uint8 *) consumeCompressedData(si, sec->packed_position_deltas_size);

	const uint8 *wc_ptr = (const uint8 *) consumeCompressedData(si, 1);
	uint8 W_c = *wc_ptr;

	CheckCompressedData(W_c <= 64);
	sec->packed_corrections_size = fl_result_bytes(m, W_c, afc_fl_tier_for(W_c));
	sec->corrections_body = (uint8 *) consumeCompressedData(si, sec->packed_corrections_size);
	sec->m = m;
	sec->W_pd = W_pd;
	sec->W_c = W_c;
}

void
afc_block_dec_init(AFCBlockDEC *block, uint32 count, uint8 row, uint8 W_int, int64 base,
				   uint8 base_len, uint8 *base_body, uint8 *int_body, uint16 m, uint8 W_pd,
				   uint8 W_c, uint8 *section)
{
	Assert(count >= 1 && count <= AFC_FIXED_BLOCK_MAX_COUNT);
	Assert(row < AFC_EF_ARRAY_ROWS);
	Assert(W_int <= 64);
	Assert(base_len <= 8);
	Assert(m <= count);
	Assert(W_pd <= 8);

	block->count = count;
	block->row = row;
	block->W_int = W_int;
	block->base_len = base_len;
	block->base_body = base_body;
	block->int_body = int_body;
	block->packed_int_size = fl_result_bytes(count, W_int, afc_fl_tier_for(W_int));
	afc_corr_section_init(&block->corr, m, m > 0 ? W_pd : 0, W_c, section);
	cm_store_le64(base_body, (uint64) base, base_len);
}

void
afc_block_dictdec_init(AFCBlockDICTDEC *block, uint32 count, uint16 K, uint8 W_idx,
					   bool zigzag_idxs, uint8 row, uint8 W_key, int64 key_base, uint8 key_base_len,
					   uint8 *key_base_body, uint8 *keys_body, uint8 *idx_body, uint16 m,
					   uint8 W_pd, uint8 W_c, uint8 *section)
{
	fl_elem_width_t idx_T = zigzag_idxs ? FL_ELEM_W16 : FL_ELEM_W8;

	Assert(count >= 1 && count <= AFC_FIXED_BLOCK_MAX_COUNT);
	Assert(K >= 2 && K <= AFC_DICT_K_CEIL);
	Assert(W_idx >= 1 && W_idx <= 8);
	Assert(row < AFC_EF_ARRAY_ROWS);
	Assert(W_key <= 64);
	Assert(key_base_len <= 8);
	Assert(m <= K);

	block->count = count;
	block->K = K;
	block->W_idx = W_idx;
	block->zigzag_idxs = zigzag_idxs;
	block->row = row;
	block->W_key = W_key;
	block->key_base_len = key_base_len;
	block->key_base_body = key_base_body;
	block->keys_body = keys_body;
	block->idx_body = idx_body;
	block->packed_keys_size = fl_result_bytes(K, W_key, afc_fl_tier_for(W_key));
	block->packed_idx_size = fl_result_bytes(count, W_idx, idx_T);
	afc_corr_section_init(&block->corr, m, W_pd, W_c, section);
	cm_store_le64(key_base_body, (uint64) key_base, key_base_len);
}

void
afc_block_dict_init(AFCBlockDICT *block, uint32 count, uint16 K, bool narrow, uint8 W_idx,
					bool zigzag_idxs, uint8 *keys_body, uint8 *idx_body)
{
	fl_elem_width_t idx_T = zigzag_idxs ? FL_ELEM_W16 : FL_ELEM_W8;

	Assert(count >= 1 && count <= AFC_FIXED_BLOCK_MAX_COUNT);
	Assert(K >= 2 && K <= AFC_DICT_K_CEIL);
	Assert(W_idx >= 1 && W_idx <= 8);

	block->count = count;
	block->K = K;
	block->W_idx = W_idx;
	block->zigzag_idxs = zigzag_idxs;
	block->narrow = narrow;
	block->keys_body = keys_body;
	block->packed_keys_size = (size_t) K * (narrow ? sizeof(uint32) : sizeof(uint64));
	block->idx_body = idx_body;
	block->packed_idx_size = fl_result_bytes(count, W_idx, idx_T);
}

void
afc_block_rd_init(AFCBlockRD *block, uint32 count, bool narrow, uint8 l, uint16 K, uint8 *keys_body,
				  uint8 *idx_body, uint8 *right_body)
{
	uint8 r = (uint8) ((narrow ? 32 : 64) - l);
	uint8 W_idx = cm_bit_width_u64((uint64) (K - 1));

	Assert(count >= 1 && count <= AFC_FIXED_BLOCK_MAX_COUNT);
	Assert(K >= 1 && K <= AFC_DICT_K_CEIL);
	Assert(l >= 1 && r >= 1);

	block->count = count;
	block->narrow = narrow;
	block->l = l;
	block->K = K;
	block->keys_body = keys_body;
	block->idx_body = idx_body;
	block->right_body = right_body;
	block->packed_keys_size = fl_result_bytes(K, l, afc_fl_tier_for(l));
	block->packed_idx_size = fl_result_bytes(count, W_idx, FL_ELEM_W8);
	block->packed_right_size = fl_result_bytes(count, r, afc_fl_tier_for(r));
}

size_t
afc_block_rle_size(const AFCBlockRLE *block)
{
	return AFC_BLOCK_RLE_HEADER_BYTES + block->value_len;
}

size_t
afc_block_raw_size(const AFCBlockRAW *block)
{
	return AFC_BLOCK_RAW_HEADER_BYTES + block->body_size;
}

size_t
afc_block_dict_size(const AFCBlockDICT *block)
{
	return AFC_BLOCK_DICT_HEADER_BYTES + block->packed_keys_size + block->packed_idx_size;
}

size_t
afc_block_dec_size(const AFCBlockDEC *block)
{
	return AFC_BLOCK_DEC_HEADER_BYTES + block->base_len + block->packed_int_size +
		   (block->corr.m > 0 ? AFC_BLOCK_DEC_CORR_HEADER_BYTES : 0) +
		   afc_corr_section_size(&block->corr);
}

size_t
afc_block_dictdec_size(const AFCBlockDICTDEC *block)
{
	return AFC_BLOCK_DICTDEC_HEADER_BYTES + block->key_base_len + block->packed_keys_size +
		   block->packed_idx_size + (block->corr.m > 0 ? AFC_BLOCK_DICTDEC_CORR_HEADER_BYTES : 0) +
		   afc_corr_section_size(&block->corr);
}

size_t
afc_block_rd_size(const AFCBlockRD *block)
{
	return AFC_BLOCK_RD_HEADER_BYTES + block->packed_keys_size + block->packed_idx_size +
		   block->packed_right_size;
}

size_t
afc_total_block_size(AFCBlock *block)
{
	size_t total_size = 0;
	while (block != NULL)
	{
		switch (block->type)
		{
			case AFC_BT_RLE:
				total_size += afc_block_rle_size(&block->data.rle);
				break;
			case AFC_BT_RAW:
				total_size += afc_block_raw_size(&block->data.raw);
				break;
			case AFC_BT_DICT_RAW:
				total_size += afc_block_dict_size(&block->data.dict);
				break;
			case AFC_BT_DECIMAL:
				total_size += afc_block_dec_size(&block->data.dec);
				break;
			case AFC_BT_DICT_DEC:
				total_size += afc_block_dictdec_size(&block->data.dictdec);
				break;
			case AFC_BT_ALP_RD:
				total_size += afc_block_rd_size(&block->data.rd);
				break;
			default:
				Assert(false);
		}
		block = block->next;
	}
	return total_size;
}

uint8 *
afc_block_rle_serialize(const AFCBlockRLE *block, uint8 *dest, size_t *max_size)
{
	Assert(block != NULL);
	Assert(dest != NULL);
	Assert(max_size != NULL);

	size_t required_size = afc_block_rle_size(block);
	Assert(required_size <= *max_size);

	dest[0] = afc_block_lead(AFC_BT_RLE, (uint32) block->narrow | ((uint32) block->value_len << 1));
	dest[1] = (uint8) (block->count - 1);
	dest[2] = (uint8) ((block->count - 1) >> 8);
	if (block->narrow)
	{
		afc_store_high(dest + 3, block->float_value, 4, block->value_len);
	}
	else
	{
		afc_store_high(dest + 3, block->double_value, 8, block->value_len);
	}
	*max_size -= required_size;
	return dest + required_size;
}

uint8 *
afc_block_raw_serialize(const AFCBlockRAW *block, uint8 *dest, size_t *max_size)
{
	Assert(block != NULL);
	Assert(dest != NULL);
	Assert(max_size != NULL);

	size_t required_size = afc_block_raw_size(block);
	Assert(required_size <= *max_size);

	dest[0] = afc_block_lead(AFC_BT_RAW, (uint32) block->narrow);
	dest[1] = (uint8) (block->count - 1);
	memcpy(dest + 2, block->body, block->body_size);
	*max_size -= required_size;
	return dest + required_size;
}

uint8 *
afc_block_dict_serialize(const AFCBlockDICT *block, uint8 *dest, size_t *max_size)
{
	Assert(block != NULL);
	Assert(dest != NULL);
	Assert(max_size != NULL);

	size_t required_size = afc_block_dict_size(block);
	Assert(required_size <= *max_size);

	dest[0] = afc_block_lead(AFC_BT_DICT_RAW,
							 (uint32) block->narrow | ((uint32) block->zigzag_idxs << 1) |
								 ((uint32) (block->W_idx - 1) << 2));
	dest[1] = (uint8) (block->count - 1);
	dest[2] = (uint8) (block->K - 1);
	memcpy(dest + 3, block->keys_body, block->packed_keys_size);
	memcpy(dest + 3 + block->packed_keys_size, block->idx_body, block->packed_idx_size);
	*max_size -= required_size;
	return dest + required_size;
}

uint8 *
afc_block_rd_serialize(const AFCBlockRD *block, uint8 *dest, size_t *max_size)
{
	Assert(block != NULL);
	Assert(dest != NULL);
	Assert(max_size != NULL);

	size_t required_size = afc_block_rd_size(block);
	Assert(required_size <= *max_size);

	dest[0] = afc_block_lead(AFC_BT_ALP_RD, (uint32) block->narrow);
	dest[1] = (uint8) (block->count - 1);
	dest[2] = block->l;
	dest[3] = (uint8) (block->K - 1);
	dest += 4;
	memcpy(dest, block->keys_body, block->packed_keys_size);
	dest += block->packed_keys_size;
	memcpy(dest, block->idx_body, block->packed_idx_size);
	dest += block->packed_idx_size;
	memcpy(dest, block->right_body, block->packed_right_size);
	*max_size -= required_size;
	return dest + block->packed_right_size;
}

uint8 *
afc_block_dec_serialize(const AFCBlockDEC *block, uint8 *dest, size_t *max_size)
{
	Assert(block != NULL);
	Assert(dest != NULL);
	Assert(max_size != NULL);

	size_t required_size = afc_block_dec_size(block);
	Assert(required_size <= *max_size);

	dest[0] = afc_block_lead(AFC_BT_DECIMAL,
							 (uint32) (block->corr.m == 0) | ((uint32) block->corr.W_pd << 1));
	dest[1] = (uint8) (block->count - 1);
	dest[2] = block->W_int;
	dest[3] = block->row;
	dest[4] = block->base_len;
	dest += 5;
	memcpy(dest, block->base_body, block->base_len);
	dest += block->base_len;
	memcpy(dest, block->int_body, block->packed_int_size);
	dest += block->packed_int_size;
	if (block->corr.m > 0)
	{
		*dest++ = (uint8) (block->corr.m - 1);
	}
	dest = afc_corr_section_serialize(&block->corr, dest);
	*max_size -= required_size;
	return dest;
}

bool
afc_serialize_blocks(AFCBlock *block, uint8 *dest, size_t max_size)
{
	while (block != NULL)
	{
		AFCBlock *next = block->next;
		switch (block->type)
		{
			case AFC_BT_RLE:
				dest = afc_block_rle_serialize(&block->data.rle, dest, &max_size);
				break;
			case AFC_BT_RAW:
				dest = afc_block_raw_serialize(&block->data.raw, dest, &max_size);
				break;
			case AFC_BT_DICT_RAW:
				dest = afc_block_dict_serialize(&block->data.dict, dest, &max_size);
				break;
			case AFC_BT_DECIMAL:
				dest = afc_block_dec_serialize(&block->data.dec, dest, &max_size);
				break;
			case AFC_BT_DICT_DEC:
				dest = afc_block_dictdec_serialize(&block->data.dictdec, dest, &max_size);
				break;
			case AFC_BT_ALP_RD:
				dest = afc_block_rd_serialize(&block->data.rd, dest, &max_size);
				break;
			default:
				Assert(false);
		}
		Assert(dest != NULL);
		block = next;
	}
	return true;
}

size_t
afc_block_rle_prepare(AFCBlockRLE *block, uint8 lead, StringInfo si)
{
	Assert(block != NULL);
	Assert(si != NULL);

	bool narrow = (bool) ((lead >> 3) & 0x1);
	uint8 value_len = (uint8) (lead >> 4);
	const uint8 *count_ptr = (const uint8 *) consumeCompressedData(si, AFC_BLOCK_RLE_COUNT_BYTES);
	uint32 count_m1 = (uint32) count_ptr[0] | ((uint32) count_ptr[1] << 8);

	CheckCompressedData((count_m1 >> 15) == 0);
	CheckCompressedData(value_len <= (narrow ? 4 : 8));

	const uint8 *value_ptr = (const uint8 *) consumeCompressedData(si, value_len);

	block->count = count_m1 + 1;
	block->narrow = narrow;
	block->value_len = value_len;
	if (narrow)
	{
		uint32 f32_bits = (uint32) afc_read_high(value_ptr, 4, value_len);

		block->double_value = afc_float_bits_to_double_bits(f32_bits);
		block->float_value = f32_bits;
	}
	else
	{
		block->double_value = afc_read_high(value_ptr, 8, value_len);
		block->float_value = 0;
	}
	return block->count;
}

static inline uint32
afc_block_read_count(StringInfo si)
{
	return (uint32) * (const uint8 *) consumeCompressedData(si, AFC_BLOCK_COUNT_BYTES) + 1;
}

size_t
afc_block_raw_prepare(AFCBlockRAW *block, uint8 lead, StringInfo si)
{
	Assert(block != NULL);
	Assert(si != NULL);

	bool narrow = (bool) ((lead >> 3) & 0x1);

	CheckCompressedData((lead >> 4) == 0);

	uint32 count = afc_block_read_count(si);
	size_t body_size = (size_t) count * (narrow ? sizeof(uint32) : sizeof(uint64));

	block->count = count;
	block->narrow = narrow;
	block->body = (uint8 *) consumeCompressedData(si, body_size);
	block->body_size = body_size;
	return count;
}

size_t
afc_block_dict_prepare(AFCBlockDICT *block, uint8 lead, StringInfo si)
{
	Assert(block != NULL);
	Assert(si != NULL);

	bool narrow = (bool) ((lead >> 3) & 0x1);
	bool zigzag_idxs = (bool) ((lead >> 4) & 0x1);
	uint8 W_idx = (uint8) ((lead >> 5) + 1);
	uint32 count = afc_block_read_count(si);
	uint8 K_m1 = *(const uint8 *) consumeCompressedData(si, 1);
	uint16 K = (uint16) K_m1 + 1;
	fl_elem_width_t idx_T = zigzag_idxs ? FL_ELEM_W16 : FL_ELEM_W8;

	CheckCompressedData(K >= 2);
	CheckCompressedData(K <= AFC_DICT_K_CEIL);

	block->count = count;
	block->K = K;
	block->W_idx = W_idx;
	block->zigzag_idxs = zigzag_idxs;
	block->narrow = narrow;
	block->packed_keys_size = (size_t) K * (narrow ? sizeof(uint32) : sizeof(uint64));
	block->packed_idx_size = fl_result_bytes(count, W_idx, idx_T);

	uint8 *body_ptr =
		(uint8 *) consumeCompressedData(si, block->packed_keys_size + block->packed_idx_size);
	block->keys_body = body_ptr;
	block->idx_body = body_ptr + block->packed_keys_size;
	return count;
}

size_t
afc_block_dec_prepare(AFCBlockDEC *block, uint8 lead, StringInfo si)
{
	Assert(block != NULL);
	Assert(si != NULL);

	bool skip_corrections = (bool) ((lead >> 3) & 0x1);
	uint8 W_pd = (uint8) (lead >> 4);
	uint32 count = afc_block_read_count(si);
	const uint8 *fields = (const uint8 *) consumeCompressedData(si, 3);
	uint8 W_int = fields[0];
	uint8 row = fields[1];
	uint8 base_len = fields[2];

	CheckCompressedData(W_int <= 64);
	CheckCompressedData(row < AFC_EF_ARRAY_ROWS);
	CheckCompressedData(base_len <= 8);

	block->count = count;
	block->row = row;
	block->W_int = W_int;
	block->base_len = base_len;
	block->packed_int_size = fl_result_bytes(count, W_int, afc_fl_tier_for(W_int));
	block->base_body = (uint8 *) consumeCompressedData(si, base_len);
	block->int_body = (uint8 *) consumeCompressedData(si, block->packed_int_size);

	uint16 m = 0;

	if (skip_corrections)
	{
		CheckCompressedData(W_pd == 0);
	}
	else
	{
		const uint8 *corr_header =
			(const uint8 *) consumeCompressedData(si, AFC_BLOCK_DEC_CORR_HEADER_BYTES);

		m = (uint16) corr_header[0] + 1;
		CheckCompressedData(m <= count);
		CheckCompressedData(W_pd <= 8);
	}
	afc_corr_section_prepare(&block->corr, m, W_pd, si);
	return count;
}

uint8 *
afc_block_dictdec_serialize(const AFCBlockDICTDEC *block, uint8 *dest, size_t *max_size)
{
	Assert(block != NULL);
	Assert(dest != NULL);
	Assert(max_size != NULL);

	size_t required_size = afc_block_dictdec_size(block);
	Assert(required_size <= *max_size);

	dest[0] = afc_block_lead(AFC_BT_DICT_DEC,
							 (uint32) (block->corr.m == 0) | ((uint32) block->zigzag_idxs << 1) |
								 ((uint32) (block->W_idx - 1) << 2));
	dest[1] = (uint8) (block->count - 1);
	dest[2] = (uint8) (block->K - 1);
	dest[3] = block->W_key;
	dest[4] = block->row;
	dest[5] = block->key_base_len;
	dest += 6;
	memcpy(dest, block->key_base_body, block->key_base_len);
	dest += block->key_base_len;
	memcpy(dest, block->keys_body, block->packed_keys_size);
	dest += block->packed_keys_size;
	memcpy(dest, block->idx_body, block->packed_idx_size);
	dest += block->packed_idx_size;
	if (block->corr.m > 0)
	{
		*dest++ = (uint8) (block->corr.m - 1);
		*dest++ = block->corr.W_pd;
	}
	dest = afc_corr_section_serialize(&block->corr, dest);
	*max_size -= required_size;
	return dest;
}

size_t
afc_block_dictdec_prepare(AFCBlockDICTDEC *block, uint8 lead, StringInfo si)
{
	Assert(block != NULL);
	Assert(si != NULL);

	bool skip_corrections = (bool) ((lead >> 3) & 0x1);
	bool zigzag_idxs = (bool) ((lead >> 4) & 0x1);
	uint8 W_idx = (uint8) ((lead >> 5) + 1);
	uint32 count = afc_block_read_count(si);
	const uint8 *fields = (const uint8 *) consumeCompressedData(si, 4);
	uint16 K = (uint16) fields[0] + 1;
	uint8 W_key = fields[1];
	uint8 row = fields[2];
	uint8 key_base_len = fields[3];
	fl_elem_width_t idx_T = zigzag_idxs ? FL_ELEM_W16 : FL_ELEM_W8;

	CheckCompressedData(K >= 2);
	CheckCompressedData(K <= AFC_DICT_K_CEIL);
	CheckCompressedData(W_key <= 64);
	CheckCompressedData(row < AFC_EF_ARRAY_ROWS);
	CheckCompressedData(key_base_len <= 8);

	block->count = count;
	block->K = K;
	block->W_idx = W_idx;
	block->zigzag_idxs = zigzag_idxs;
	block->row = row;
	block->W_key = W_key;
	block->key_base_len = key_base_len;
	block->key_base_body = (uint8 *) consumeCompressedData(si, key_base_len);
	block->packed_keys_size = fl_result_bytes(K, W_key, afc_fl_tier_for(W_key));
	block->keys_body = (uint8 *) consumeCompressedData(si, block->packed_keys_size);
	block->packed_idx_size = fl_result_bytes(count, W_idx, idx_T);
	block->idx_body = (uint8 *) consumeCompressedData(si, block->packed_idx_size);

	uint16 m = 0;
	uint8 W_pd = 0;

	if (!skip_corrections)
	{
		const uint8 *corr_header =
			(const uint8 *) consumeCompressedData(si, AFC_BLOCK_DICTDEC_CORR_HEADER_BYTES);

		m = (uint16) corr_header[0] + 1;
		W_pd = corr_header[1];
		CheckCompressedData(m <= K);
		CheckCompressedData(W_pd <= 7);
	}
	afc_corr_section_prepare(&block->corr, m, W_pd, si);
	return count;
}

size_t
afc_block_rd_prepare(AFCBlockRD *block, uint8 lead, StringInfo si)
{
	Assert(block != NULL);
	Assert(si != NULL);

	bool narrow = (bool) ((lead >> 3) & 0x1);

	CheckCompressedData((lead >> 4) == 0);

	uint32 count = afc_block_read_count(si);
	const uint8 *fields = (const uint8 *) consumeCompressedData(si, 2);
	uint8 l = fields[0];
	uint16 K = (uint16) fields[1] + 1;
	uint8 B = narrow ? 32 : 64;

	CheckCompressedData(l >= 1);
	CheckCompressedData(l < B);
	CheckCompressedData(K <= count);
	CheckCompressedData(K <= AFC_DICT_K_CEIL);

	uint8 r = (uint8) (B - l);
	uint8 W_idx = cm_bit_width_u64((uint64) (K - 1));

	block->count = count;
	block->narrow = narrow;
	block->l = l;
	block->K = K;
	block->packed_keys_size = fl_result_bytes(K, l, afc_fl_tier_for(l));
	block->packed_idx_size = fl_result_bytes(count, W_idx, FL_ELEM_W8);
	block->packed_right_size = fl_result_bytes(count, r, afc_fl_tier_for(r));
	block->keys_body = (uint8 *) consumeCompressedData(si, block->packed_keys_size);
	block->idx_body = (uint8 *) consumeCompressedData(si, block->packed_idx_size);
	block->right_body = (uint8 *) consumeCompressedData(si, block->packed_right_size);
	return count;
}

size_t
afc_parse_one_block(AFCBlock *block, StringInfo si)
{
	uint8 lead = *(const uint8 *) consumeCompressedData(si, AFC_BLOCK_LEAD_BYTES);
	uint8 type = (uint8) (lead & 0x7);

	CheckCompressedData(type < AFC_BT_COUNT_);
	block->type = (AFCBlockType) type;
	block->next = NULL;

	switch (block->type)
	{
		case AFC_BT_RLE:
			return afc_block_rle_prepare(&block->data.rle, lead, si);
		case AFC_BT_RAW:
			return afc_block_raw_prepare(&block->data.raw, lead, si);
		case AFC_BT_DICT_RAW:
			return afc_block_dict_prepare(&block->data.dict, lead, si);
		case AFC_BT_DECIMAL:
			return afc_block_dec_prepare(&block->data.dec, lead, si);
		case AFC_BT_DICT_DEC:
			return afc_block_dictdec_prepare(&block->data.dictdec, lead, si);
		case AFC_BT_ALP_RD:
			return afc_block_rd_prepare(&block->data.rd, lead, si);
		default:
			CheckCompressedData(false);
	}
	return 0;
}

static inline void
afc_block_check_float(const AFCBlock *block)
{
	switch (block->type)
	{
		case AFC_BT_RLE:
			CheckCompressedData(block->data.rle.narrow);
			break;
		case AFC_BT_RAW:
			CheckCompressedData(block->data.raw.narrow);
			break;
		case AFC_BT_DICT_RAW:
			CheckCompressedData(block->data.dict.narrow);
			break;
		case AFC_BT_DECIMAL:
			CheckCompressedData(block->data.dec.W_int <= 32);
			CheckCompressedData(block->data.dec.row <= AFC_DECIMAL_FLOAT_MAX_D);
			CheckCompressedData(block->data.dec.base_len <= 4);
			CheckCompressedData(block->data.dec.corr.W_c <= 32);
			break;
		case AFC_BT_DICT_DEC:
			CheckCompressedData(block->data.dictdec.W_key <= 32);
			CheckCompressedData(block->data.dictdec.row <= AFC_DECIMAL_FLOAT_MAX_D);
			CheckCompressedData(block->data.dictdec.key_base_len <= 4);
			CheckCompressedData(block->data.dictdec.corr.W_c <= 32);
			break;
		case AFC_BT_ALP_RD:
			CheckCompressedData(block->data.rd.narrow);
			break;
		default:
			CheckCompressedData(false);
	}
}

size_t
afc_parse_one_block_float(AFCBlock *block, StringInfo si)
{
	size_t count = afc_parse_one_block(block, si);

	afc_block_check_float(block);
	return count;
}
