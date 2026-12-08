/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

#if !defined(AFC_FLOAT)
#error "afc_blocks_impl.h requires AFC_FLOAT (0 for double, 1 for float32)"
#endif

static inline void
AFC_TFN(afc_rle_broadcast_)(uint8 *dest, uint64 value, uint32 count)
{
	AFC_TY *ptr = (AFC_TY *) dest;

	for (uint32 i = 0; i < count; ++i)
	{
		ptr[i] = (AFC_TY) value;
	}
}

#if !AFC_FLOAT
static inline void
AFC_TFN(afc_raw_copy_)(uint8 *dest, const uint8 *body, size_t body_size)
{
	afc_load_le64_words((AFC_TY *) dest, body, body_size);
}

static inline void
AFC_TFN(afc_raw_widen_)(uint8 *dest, const uint8 *body, uint32 count)
{
	AFC_TY *ptr = (AFC_TY *) dest;

#ifndef WORDS_BIGENDIAN
	for (uint32 i = 0; i < count; ++i)
	{
		uint32 bits;

		memcpy(&bits, body + (size_t) i * sizeof(uint32), sizeof(bits));
		ptr[i] = (AFC_TY) afc_float_bits_to_double_bits(bits);
	}
#else
	for (uint32 i = 0; i < count; ++i)
	{
		ptr[i] = (AFC_TY) afc_float_bits_to_double_bits(
			cm_load_le32(body + (size_t) i * sizeof(uint32)));
	}
#endif
}
#endif

static inline void
AFC_TFN(afc_raw_load_)(uint8 *dest, const uint8 *body, uint32 count, size_t size, bool narrow)
{
#if AFC_FLOAT
	(void) size;
	(void) narrow;
	afc_load_le32_words((uint32 *) dest, body, count);
#else
	if (narrow)
	{
		afc_raw_widen_uint64(dest, body, count);
	}
	else
	{
		afc_raw_copy_uint64(dest, body, size);
	}
#endif
}

#define CM_DICT_TY AFC_TY
#include "compression/algorithms/common/dict_impl.h"
#undef CM_DICT_TY

size_t
AFC_FN(afc_block_rle_decompress)(const AFCBlockRLE *block, uint8 *dest)
{
	AFC_TFN(afc_rle_broadcast_)(dest, AFC_FN(afc_block_rle_value)(block), block->count);
	return block->count;
}

size_t
AFC_FN(afc_block_raw_decompress)(const AFCBlockRAW *block, uint8 *dest)
{
	AFC_TFN(afc_raw_load_)(dest, block->body, block->count, block->body_size, block->narrow);
	return block->count;
}

size_t
AFC_FN(afc_block_dict_decompress)(const AFCBlockDICT *block, uint8 *dest, uint8 *scratch_buffer)
{
	Assert(block != NULL);
	Assert(dest != NULL);

	AFC_TY keys[AFC_FIXED_BLOCK_MAX_COUNT];
	uint16 idx[AFC_FIXED_BLOCK_MAX_COUNT];

	uint16 K = block->K;
	uint8 W_idx = block->W_idx;
	bool zigzag_idxs = block->zigzag_idxs;
	bool narrow = block->narrow;
	uint32 num_elements = block->count;

	AFC_TFN(afc_raw_load_)((uint8 *) keys, block->keys_body, K, block->packed_keys_size, narrow);

	uint32 idx_mask = cm_dict_unpack_indices(block->idx_body,
											 block->packed_idx_size,
											 num_elements,
											 K,
											 W_idx,
											 zigzag_idxs,
											 keys,
											 sizeof(AFC_TY),
											 scratch_buffer,
											 idx);

	AFC_TFN(cm_dict_reconstruct_)(dest, keys, idx, num_elements, idx_mask, zigzag_idxs);
	return (size_t) num_elements;
}

size_t
AFC_FN(afc_block_rd_decompress)(const AFCBlockRD *block, uint8 *dest, uint8 *scratch_buffer)
{
	uint32 count = block->count;
	bool narrow = AFC_FLOAT || block->narrow;
	uint8 l = block->l;
	uint16 K = block->K;
	uint8 r = (uint8) ((narrow ? 32 : 64) - l);
	uint8 W_idx = cm_bit_width_u64((uint64) (K - 1));
	uint64 keys[AFC_DICT_K_CEIL];
	AFC_TY shifted[AFC_DICT_K_CEIL];
	uint16 idx[AFC_FIXED_BLOCK_MAX_COUNT];
	uint64 right[AFC_FIXED_BLOCK_MAX_COUNT];

	memcpy(scratch_buffer, block->keys_body, block->packed_keys_size);
	afc_unpack_u64(scratch_buffer, K, l, afc_fl_tier_for(l), keys);

	uint32 idx_mask = cm_dict_unpack_indices(block->idx_body,
											 block->packed_idx_size,
											 count,
											 K,
											 W_idx,
											 false,
											 keys,
											 sizeof(uint64),
											 scratch_buffer,
											 idx);

	memcpy(scratch_buffer, block->right_body, block->packed_right_size);
	afc_unpack_u64(scratch_buffer, count, r, afc_fl_tier_for(r), right);
	for (uint32 k = 0; k <= idx_mask; k++)
	{
		shifted[k] = (AFC_TY) (keys[k] << r);
	}
#if !AFC_FLOAT
	if (narrow)
	{
		uint64 left[AFC_FIXED_BLOCK_MAX_COUNT];

		cm_dict_reconstruct_plain_uint64(left, shifted, (const uint8 *) idx, count, idx_mask);
		for (uint32 i = 0; i < count; i++)
		{
			uint64 bits = afc_float_bits_to_double_bits((uint32) (left[i] | right[i]));

			memcpy(dest + (size_t) i * sizeof(uint64), &bits, sizeof(uint64));
		}
		return count;
	}
#endif

	AFC_TY *values = (AFC_TY *) dest;

	AFC_TFN(cm_dict_reconstruct_plain_)(values, shifted, (const uint8 *) idx, count, idx_mask);
	for (uint32 i = 0; i < count; i++)
	{
		values[i] |= (AFC_TY) right[i];
	}
	return count;
}

#if AFC_FLOAT
typedef struct AFC_TFN(AFCDecScale_)
{
	int d;
} AFC_TFN(AFCDecScale_);
#else
typedef struct AFC_TFN(AFCDecScale_)
{
	int e;
	int f;
} AFC_TFN(AFCDecScale_);
#endif

static inline AFC_TFN(AFCDecScale_) AFC_TFN(afc_dec_scale_)(uint8 row)
{
#if AFC_FLOAT
	return (AFC_TFN(AFCDecScale_)){ .d = row };
#else
	return (AFC_TFN(AFCDecScale_)){ .e = afc_ef_array[row].e, .f = afc_ef_array[row].f };
#endif
}

static inline AFC_TY
AFC_TFN(afc_dec_decode_)(int64 enc, AFC_TFN(AFCDecScale_) scale)
{
#if AFC_FLOAT
	return afc_decimal_decode_bits_float(enc, scale.d);
#else
	return afc_decimal_decode_bits_double(enc, scale.e, scale.f);
#endif
}

static void
AFC_FN(afc_corr_section_apply)(const AFCCorrSection *sec, uint8 *scratch_buffer, AFC_TY *values,
							   uint32 bound, AFC_TFN(AFCDecScale_) scale)
{
	uint8 position_deltas[AFC_FIXED_BLOCK_MAX_COUNT];
	uint64 corrections[AFC_FIXED_BLOCK_MAX_COUNT];
	uint16 m = sec->m;

	memcpy(scratch_buffer, sec->position_deltas_body, sec->packed_position_deltas_size);
	fl_unpack(scratch_buffer, position_deltas, m, sec->W_pd, FL_ELEM_W8);
	if (sec->W_c == 0)
	{
		/* codes of zero width are all 0, whose difference is the one-ULP step */
		memset(corrections, 0, (size_t) m * sizeof(uint64));
	}
	else
	{
		memcpy(scratch_buffer, sec->corrections_body, sec->packed_corrections_size);
		afc_unpack_u64(scratch_buffer, m, sec->W_c, afc_fl_tier_for(sec->W_c), corrections);
	}

#if AFC_FLOAT
	(void) scale;
	AFC_TY negate = 0;
#else
	AFC_TY negate = 0 - (AFC_TY) (afc_decimal_corr_sign[scale.e] < 0);
#endif

	uint32 pos = 0;
	uint32 bad = 0;

	for (uint16 j = 0; j < m; j++)
	{
		AFC_TY z = (AFC_TY) corrections[j] + 1;
		AFC_TY d = (z >> 1) ^ (0 - (z & 1));

		bad |= (uint32) (position_deltas[j] == 0) & (uint32) (j != 0);
		pos += position_deltas[j];
		values[pos < bound ? pos : bound - 1] += (d ^ negate) - negate;
	}
	CheckCompressedData(bad == 0 && pos < bound);
}

#define AFC_DEC_UNPACK_DECODE(TY)                                                                  \
	do                                                                                             \
	{                                                                                              \
		TY integers[AFC_FIXED_BLOCK_MAX_COUNT];                                                    \
		fl_unpack(packed, integers, n, W, T);                                                      \
		for (uint32 i = 0; i < n; i++)                                                             \
		{                                                                                          \
			out[i] = AFC_TFN(afc_dec_decode_)((int64) integers[i] + base, scale);                  \
		}                                                                                          \
	} while (0)

static pg_attribute_always_inline void
AFC_TFN(afc_dec_unpack_decode_)(const uint8 *packed, uint32 n, uint8 W, int64 base,
								AFC_TFN(AFCDecScale_) scale, AFC_TY *out)
{
	fl_elem_width_t T = afc_fl_tier_for(W);

	switch (T)
	{
		case FL_ELEM_W8:
			AFC_DEC_UNPACK_DECODE(uint8);
			break;
		case FL_ELEM_W16:
			AFC_DEC_UNPACK_DECODE(uint16);
			break;
#if AFC_FLOAT
		default:
			AFC_DEC_UNPACK_DECODE(uint32);
			break;
#else
		case FL_ELEM_W32:
			AFC_DEC_UNPACK_DECODE(uint32);
			break;
		default:
			AFC_DEC_UNPACK_DECODE(uint64);
			break;
#endif
	}
}

#undef AFC_DEC_UNPACK_DECODE

size_t
AFC_FN(afc_block_dec_decompress)(const AFCBlockDEC *block, uint8 *dest, uint8 *scratch_buffer)
{
	uint32 count = block->count;
	AFC_TFN(AFCDecScale_) scale = AFC_TFN(afc_dec_scale_)(block->row);
	int64 base = cm_read_signed(block->base_body, block->base_len);
	AFC_TY *values = (AFC_TY *) dest;

	memcpy(scratch_buffer, block->int_body, block->packed_int_size);
	AFC_TFN(afc_dec_unpack_decode_)(scratch_buffer, count, block->W_int, base, scale, values);
	if (block->corr.m > 0)
	{
		AFC_FN(afc_corr_section_apply)(&block->corr, scratch_buffer, values, count, scale);
	}
	return count;
}

size_t
AFC_FN(afc_block_dictdec_decompress)(const AFCBlockDICTDEC *block, uint8 *dest,
									 uint8 *scratch_buffer)
{
	uint32 count = block->count;
	uint16 K = block->K;
	uint8 W_idx = block->W_idx;
	bool zigzag_idxs = block->zigzag_idxs;
	AFC_TFN(AFCDecScale_) scale = AFC_TFN(afc_dec_scale_)(block->row);
	int64 key_base = cm_read_signed(block->key_base_body, block->key_base_len);
	AFC_TY keys[AFC_FIXED_BLOCK_MAX_COUNT];
	uint16 idx[AFC_FIXED_BLOCK_MAX_COUNT];

	memcpy(scratch_buffer, block->keys_body, block->packed_keys_size);
	AFC_TFN(afc_dec_unpack_decode_)(scratch_buffer, K, block->W_key, key_base, scale, keys);
	if (block->corr.m > 0)
	{
		AFC_FN(afc_corr_section_apply)(&block->corr, scratch_buffer, keys, K, scale);
	}

	uint32 idx_mask = cm_dict_unpack_indices(block->idx_body,
											 block->packed_idx_size,
											 count,
											 K,
											 W_idx,
											 zigzag_idxs,
											 keys,
											 sizeof(AFC_TY),
											 scratch_buffer,
											 idx);

	AFC_TFN(cm_dict_reconstruct_)(dest, keys, idx, count, idx_mask, zigzag_idxs);
	return (size_t) count;
}

size_t
AFC_FN(afc_decompress_one_block)(const AFCBlock *block, uint8 *dest, uint8 *scratch_buffer)
{
	switch (block->type)
	{
		case AFC_BT_RAW:
			return AFC_FN(afc_block_raw_decompress)(&block->data.raw, dest);
		case AFC_BT_DICT_RAW:
			return AFC_FN(afc_block_dict_decompress)(&block->data.dict, dest, scratch_buffer);
		case AFC_BT_DECIMAL:
			return AFC_FN(afc_block_dec_decompress)(&block->data.dec, dest, scratch_buffer);
		case AFC_BT_DICT_DEC:
			return AFC_FN(afc_block_dictdec_decompress)(&block->data.dictdec, dest, scratch_buffer);
		case AFC_BT_ALP_RD:
			return AFC_FN(afc_block_rd_decompress)(&block->data.rd, dest, scratch_buffer);
		default:
			CheckCompressedData(false);
	}
	return 0;
}

static inline void
AFC_TFN(afc_block_width_check_)(const AFCBlock *block)
{
#if AFC_FLOAT
	afc_block_check_float(block);
#else
	(void) block;
#endif
}

size_t
AFC_FN(afc_decompress_blocks)(uint32 num_blocks, StringInfo si, uint8 *dest, uint8 *scratch_buffer,
							  size_t max_elements)
{
	size_t num_elements = 0;

	for (uint32 i = 0; i < num_blocks; ++i)
	{
		AFCBlock block;
		size_t count = 0;
		uint8 lead = *(const uint8 *) consumeCompressedData(si, AFC_BLOCK_LEAD_BYTES);
		uint8 type = (uint8) (lead & 0x7);

		CheckCompressedData(type < AFC_BT_COUNT_);
		block.type = (AFCBlockType) type;
		switch (block.type)
		{
			case AFC_BT_RLE:
				count = afc_block_rle_prepare(&block.data.rle, lead, si);
				AFC_TFN(afc_block_width_check_)(&block);
				CheckCompressedData(num_elements + count <= max_elements);
				AFC_FN(afc_block_rle_decompress)(&block.data.rle, dest);
				break;
			case AFC_BT_RAW:
				count = afc_block_raw_prepare(&block.data.raw, lead, si);
				AFC_TFN(afc_block_width_check_)(&block);
				CheckCompressedData(num_elements + count <= max_elements);
				AFC_FN(afc_block_raw_decompress)(&block.data.raw, dest);
				break;
			case AFC_BT_DICT_RAW:
				count = afc_block_dict_prepare(&block.data.dict, lead, si);
				AFC_TFN(afc_block_width_check_)(&block);
				CheckCompressedData(num_elements + count <= max_elements);
				AFC_FN(afc_block_dict_decompress)(&block.data.dict, dest, scratch_buffer);
				break;
			case AFC_BT_DECIMAL:
				count = afc_block_dec_prepare(&block.data.dec, lead, si);
				AFC_TFN(afc_block_width_check_)(&block);
				CheckCompressedData(num_elements + count <= max_elements);
				AFC_FN(afc_block_dec_decompress)(&block.data.dec, dest, scratch_buffer);
				break;
			case AFC_BT_DICT_DEC:
				count = afc_block_dictdec_prepare(&block.data.dictdec, lead, si);
				AFC_TFN(afc_block_width_check_)(&block);
				CheckCompressedData(num_elements + count <= max_elements);
				AFC_FN(afc_block_dictdec_decompress)(&block.data.dictdec, dest, scratch_buffer);
				break;
			case AFC_BT_ALP_RD:
				count = afc_block_rd_prepare(&block.data.rd, lead, si);
				AFC_TFN(afc_block_width_check_)(&block);
				CheckCompressedData(num_elements + count <= max_elements);
				AFC_FN(afc_block_rd_decompress)(&block.data.rd, dest, scratch_buffer);
				break;
			default:
				CheckCompressedData(false);
		}
		num_elements += count;
		dest += count * sizeof(AFC_TY);
	}
	return num_elements;
}

#undef AFC_FLOAT
