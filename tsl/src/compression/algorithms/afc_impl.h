/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

#if !defined(AFC_FLOAT)
#error "afc_impl.h requires AFC_FLOAT (0 for double, 1 for float32)"
#endif

static void
AFC_TFN(afc_encode_rle_block_)(AFCCompressorImpl *impl)
{
	AFCBlock *block = palloc0(sizeof(AFCBlock));

	block->type = AFC_BT_RLE;
	AFC_FN(afc_block_rle_init)(&block->data.rle, impl->n_rle_elements, (AFC_TY) impl->rle_base);
	afc_add_block(impl, block);
	impl->rle_base = 0;
	impl->n_rle_elements = 0;
}

static void
AFC_TFN(afc_encode_raw_block_)(AFCCompressorImpl *impl, bool narrow)
{
	uint32 n = impl->n_buffered;
	size_t body_size = (size_t) n * (narrow ? sizeof(uint32) : sizeof(uint64));
	AFCBlock *block = palloc0(sizeof(AFCBlock) + body_size);
	uint8 *body = (uint8 *) block + sizeof(AFCBlock);
	const AFC_TY *buf = impl->input_buffer.AFC_FN(elem);

	AFC_FN(afc_store_raw_body)(body, buf, n, narrow);
	block->type = AFC_BT_RAW;
	afc_block_raw_init(&block->data.raw, n, narrow, body);
	afc_add_block(impl, block);
}

static void
AFC_TFN(afc_encode_dec_block_)(AFCCompressorImpl *impl)
{
	const AFCDecResult *d = &impl->analyze_result.dec;
	uint32 n = impl->n_buffered;
	fl_elem_width_t T = afc_fl_tier_for(d->W);
	size_t int_bytes = fl_required_bytes(n, d->W, T);
	size_t packed_int = fl_result_bytes(n, d->W, T);
	size_t section_bytes = afc_decimal_corr_section_bytes(d->m, d->W_pd, d->W_c);
	size_t alignment = fl_alignment(n, T);
	size_t padded_block = ((sizeof(AFCBlock) + alignment - 1) / alignment) * alignment;
	uint8 *mem = palloc_aligned(padded_block + AFC_SCALAR_SLOT_BYTES + int_bytes + section_bytes,
								alignment,
								0);
	uint8 *base_body = mem + padded_block;
	uint8 *int_body = base_body + AFC_SCALAR_SLOT_BYTES;
	uint8 *section = int_body + packed_int;
	AFCBlock *block = (AFCBlock *) mem;

	memset(block, 0, sizeof(AFCBlock));
	block->type = AFC_BT_DECIMAL;
	afc_block_dec_init(&block->data.dec,
					   n,
					   d->row,
					   d->W,
					   d->base,
					   d->base_len,
					   base_body,
					   int_body,
					   d->m,
					   d->W_pd,
					   d->W_c,
					   section);
	afc_add_block(impl, block);

	uint64 stage_u64[(AFC_FL_PACKED_MAX_BYTES + AFC_CORR_SECTION_MAX_BYTES + 7) / 8];
	uint8 *int_stage = (uint8 *) stage_u64;
	uint8 *section_stage = int_stage + packed_int;

	afc_pack_u64(d->integers, n, d->W, T, int_stage);
	if (d->m > 0)
	{
		size_t written PG_USED_FOR_ASSERTS_ONLY = afc_decimal_corr_section_write(section_stage,
																				 d->m,
																				 d->correction_pos,
																				 d->corrections,
																				 d->W_pd,
																				 d->W_c);

		Assert(written == section_bytes);
	}
	memcpy(int_body, int_stage, packed_int + section_bytes);
}

static void
AFC_TFN(afc_encode_dictdec_block_)(AFCCompressorImpl *impl)
{
	AFCAnalyzeResult *ar = &impl->analyze_result;
	const AFCDecResult *d = &ar->dictdec;
	uint32 n = impl->n_buffered;
	uint16 K = ar->dict.K;
	uint8 W_idx = ar->dict.W_idx;
	bool zigzag_idxs = ar->dict.zigzag_idxs;
	fl_elem_width_t idx_T = zigzag_idxs ? FL_ELEM_W16 : FL_ELEM_W8;
	fl_elem_width_t key_T = afc_fl_tier_for(d->W);
	size_t keys_bytes = fl_required_bytes(K, d->W, key_T);
	size_t idx_bytes = fl_required_bytes(n, W_idx, idx_T);
	size_t packed_keys = fl_result_bytes(K, d->W, key_T);
	size_t packed_idx = fl_result_bytes(n, W_idx, idx_T);
	size_t section_bytes = afc_decimal_corr_section_bytes(d->m, d->W_pd, d->W_c);
	size_t alignment = fl_alignment(n, idx_T);
	size_t padded_block = ((sizeof(AFCBlock) + alignment - 1) / alignment) * alignment;
	uint8 *mem = palloc_aligned(padded_block + AFC_SCALAR_SLOT_BYTES + keys_bytes + idx_bytes +
									section_bytes,
								alignment,
								0);
	uint8 *key_base_body = mem + padded_block;
	uint8 *keys_body = key_base_body + AFC_SCALAR_SLOT_BYTES;
	uint8 *idx_body = keys_body + packed_keys;
	uint8 *section = idx_body + packed_idx;
	AFCBlock *block = (AFCBlock *) mem;

	memset(block, 0, sizeof(AFCBlock));
	block->type = AFC_BT_DICT_DEC;
	afc_block_dictdec_init(&block->data.dictdec,
						   n,
						   K,
						   W_idx,
						   zigzag_idxs,
						   d->row,
						   d->W,
						   d->base,
						   d->base_len,
						   key_base_body,
						   keys_body,
						   idx_body,
						   d->m,
						   d->W_pd,
						   d->W_c,
						   section);
	afc_add_block(impl, block);

	uint64 stage_u64[(4 * AFC_FL_MAX_ALIGNMENT + 2 * AFC_FL_PACKED_MAX_BYTES +
					  AFC_CORR_SECTION_MAX_BYTES + 7) /
					 8];
	uint8 *keys_stage = (uint8 *) stage_u64 + AFC_FL_MAX_ALIGNMENT;
	uint8 *idx_stage =
		keys_stage + AFC_FL_MAX_ALIGNMENT + TYPEALIGN(AFC_FL_MAX_ALIGNMENT, keys_bytes);
	uint8 *section_stage =
		idx_stage + AFC_FL_MAX_ALIGNMENT + TYPEALIGN(AFC_FL_MAX_ALIGNMENT, idx_bytes);
	const uint64 *integers = d->integers;
	const uint64 *corrections = d->corrections;

	afc_pack_u64(integers, K, d->W, key_T, keys_stage);
	cm_dict_pack_indices(ar->dict.idx,
						 ar->dict.idx_zz,
						 n,
						 ar->dict.W_idx,
						 ar->dict.zigzag_idxs,
						 idx_stage);
	memcpy(keys_body, keys_stage, packed_keys);
	memcpy(idx_body, idx_stage, packed_idx);
	if (d->m > 0)
	{
		size_t written PG_USED_FOR_ASSERTS_ONLY = afc_decimal_corr_section_write(section_stage,
																				 d->m,
																				 d->correction_pos,
																				 corrections,
																				 d->W_pd,
																				 d->W_c);

		Assert(written == section_bytes);
		memcpy(section, section_stage, section_bytes);
	}
}

static void
AFC_TFN(afc_encode_dict_block_)(AFCCompressorImpl *impl)
{
	AFCAnalyzeResult *ar = &impl->analyze_result;
	uint32 n = impl->n_buffered;
	uint16 K = ar->dict.K;
	uint8 w_idx = ar->dict.W_idx;
	bool zigzag_idxs = ar->dict.zigzag_idxs;
	bool narrow = ar->narrow;
	fl_elem_width_t idx_T = zigzag_idxs ? FL_ELEM_W16 : FL_ELEM_W8;

	size_t keys_bytes = (size_t) K * (narrow ? sizeof(uint32) : sizeof(uint64));
	size_t idx_bytes = fl_required_bytes(n, w_idx, idx_T);
	size_t alignment = fl_alignment(n, idx_T);
	size_t padded_block = ((sizeof(AFCBlock) + alignment - 1) / alignment) * alignment;
	size_t padded_keys = ((keys_bytes + alignment - 1) / alignment) * alignment;
	uint8 *mem = palloc_aligned(padded_block + padded_keys + idx_bytes, alignment, 0);
	AFCBlock *block = (AFCBlock *) mem;
	memset(block, 0, sizeof(AFCBlock));
	block->type = AFC_BT_DICT_RAW;
	afc_block_dict_init(&block->data.dict,
						n,
						K,
						narrow,
						w_idx,
						zigzag_idxs,
						mem + padded_block,
						mem + padded_block + padded_keys);
	afc_add_block(impl, block);

	AFC_FN(afc_store_raw_body)(block->data.dict.keys_body, ar->dict.AFC_FN(keys), K, narrow);

	block->data.dict.packed_idx_size = cm_dict_pack_indices(ar->dict.idx,
															ar->dict.idx_zz,
															n,
															ar->dict.W_idx,
															ar->dict.zigzag_idxs,
															block->data.dict.idx_body);
}

static void
AFC_TFN(afc_encode_rd_block_)(AFCCompressorImpl *impl)
{
	AFCAnalyzeResult *ar = &impl->analyze_result;
	AFCRdResult *rd = &ar->rd;
	const AFC_TY *vals = impl->input_buffer.AFC_FN(elem);
	uint32 n = impl->n_buffered;
	bool narrow = ar->narrow;
	uint8 l = rd->l;
	uint8 r = (uint8) ((narrow ? 32 : 64) - l);
	uint8 W_idx = cm_bit_width_u64((uint64) (rd->K - 1));
	fl_elem_width_t key_T = afc_fl_tier_for(l);
	fl_elem_width_t right_T = afc_fl_tier_for(r);
	size_t packed_keys = fl_result_bytes(rd->K, l, key_T);
	size_t packed_idx = fl_result_bytes(n, W_idx, FL_ELEM_W8);
	size_t packed_right = fl_result_bytes(n, r, right_T);
	size_t padded_block = ((sizeof(AFCBlock) + AFC_FL_MAX_ALIGNMENT - 1) / AFC_FL_MAX_ALIGNMENT) *
						  AFC_FL_MAX_ALIGNMENT;
	uint8 *mem = palloc_aligned(padded_block + packed_keys + packed_idx + packed_right,
								AFC_FL_MAX_ALIGNMENT,
								0);
	uint8 *keys_body = mem + padded_block;
	uint8 *idx_body = keys_body + packed_keys;
	uint8 *right_body = idx_body + packed_idx;
	AFCBlock *block = (AFCBlock *) mem;
	uint64 right[AFC_FIXED_BLOCK_MAX_COUNT];
	uint64 mask = ((uint64) 1 << r) - 1;

	memset(block, 0, sizeof(AFCBlock));
	block->type = AFC_BT_ALP_RD;
	afc_block_rd_init(&block->data.rd, n, narrow, l, rd->K, keys_body, idx_body, right_body);
	afc_add_block(impl, block);

	for (uint32 i = 0; i < n; i++)
	{
		uint64 word = AFC_FN(afc_rd_word)(vals[i], narrow);

		right[i] = word & mask;
	}

	uint64 stage_u64[(3 * AFC_FL_MAX_ALIGNMENT + 3 * AFC_FL_PACKED_MAX_BYTES + 7) / 8];
	uint8 *keys_stage = (uint8 *) stage_u64 + AFC_FL_MAX_ALIGNMENT;
	uint8 *idx_stage = keys_stage + AFC_FL_MAX_ALIGNMENT + AFC_FL_PACKED_MAX_BYTES;
	uint8 *right_stage = idx_stage + AFC_FL_PACKED_MAX_BYTES;

	afc_pack_u64(rd->keys, rd->K, l, key_T, keys_stage);

	size_t idx_written PG_USED_FOR_ASSERTS_ONLY =
		cm_dict_pack_indices(rd->idx, NULL, n, W_idx, false, idx_stage);

	Assert(idx_written == packed_idx);
	afc_pack_u64(right, n, r, right_T, right_stage);
	memcpy(keys_body, keys_stage, packed_keys);
	memcpy(idx_body, idx_stage, packed_idx);
	memcpy(right_body, right_stage, packed_right);
}

static void
AFC_TFN(afc_encode_block_)(AFCCompressorImpl *impl)
{
	if (impl->n_buffered == 0)
	{
		return;
	}
	const AFC_TY *buf = impl->input_buffer.AFC_FN(elem);
	AFCAnalyzeResult *ar = &impl->analyze_result;

	AFC_FN(afc_analyze)(buf, impl->n_buffered, ar);
	switch (ar->type)
	{
		case AFC_BT_RLE:
			Assert(impl->n_buffered <= AFC_RLE_CHECKPOINT);
			impl->rle_base = (uint64) buf[0];
			impl->n_rle_elements = impl->n_buffered;
			AFC_TFN(afc_encode_rle_block_)(impl);
			break;
		case AFC_BT_RAW:
			AFC_TFN(afc_encode_raw_block_)(impl, ar->narrow);
			break;
		case AFC_BT_DICT_RAW:
			AFC_TFN(afc_encode_dict_block_)(impl);
			break;
		case AFC_BT_DICT_DEC:
			AFC_TFN(afc_encode_dictdec_block_)(impl);
			break;
		case AFC_BT_DECIMAL:
			AFC_TFN(afc_encode_dec_block_)(impl);
			break;
		case AFC_BT_ALP_RD:
			AFC_TFN(afc_encode_rd_block_)(impl);
			break;
		default:
			Assert(false);
			break;
	}
}

static AFCOpMode
AFC_TFN(afc_append_val_)(AFCCompressorImpl *impl, AFC_TY v)
{
	AFC_TY *buf = impl->input_buffer.AFC_FN(elem);

	buf[impl->n_buffered] = v;
	++(impl->n_buffered);

	if (impl->n_buffered == AFC_RLE_CHECKPOINT)
	{
		bool all_same = true;

		for (int i = 1; i < AFC_RLE_CHECKPOINT; ++i)
		{
			if (buf[i] != buf[0])
			{
				all_same = false;
				break;
			}
		}
		if (all_same)
		{
			impl->rle_base = (uint64) buf[0];
			impl->n_rle_elements = AFC_RLE_CHECKPOINT;
			impl->op_mode = AFC_OP_MODE_RLE;
			impl->n_buffered = 0;
		}
	}
	else if (impl->n_buffered == AFC_FIXED_BLOCK_MAX_COUNT)
	{
		AFC_TFN(afc_encode_block_)(impl);
		impl->n_buffered = 0;
	}
	return impl->op_mode;
}

static AFCOpMode
AFC_TFN(afc_append_rle_val_)(AFCCompressorImpl *impl, AFC_TY v)
{
	if ((uint64) v == impl->rle_base)
	{
		++(impl->n_rle_elements);
	}
	else
	{
		AFC_TFN(afc_encode_rle_block_)(impl);
		impl->op_mode = AFC_OP_MODE_NORMAL;
		AFC_TY *buf = impl->input_buffer.AFC_FN(elem);
		buf[0] = v;
		impl->n_buffered = 1;
	}
	return impl->op_mode;
}

static AFCCompressorImpl *
AFC_TFN(afc_compressor_impl_alloc_)(void)
{
	AFCCompressorImpl *ret = palloc(sizeof(*ret));

	ret->op_mode = AFC_OP_MODE_NORMAL;
	ret->float32 = (bool) AFC_FLOAT;
	ret->n_valid_elements = 0;
	ret->n_buffered = 0;
	ret->n_rle_elements = 0;
	ret->rle_base = 0;
	ret->n_nulls = 0;
	ret->null_bitmap = NULL;
	ret->n_blocks = 0;
	ret->first_block = NULL;
	ret->last_block = NULL;
	return ret;
}

#undef AFC_FLOAT
