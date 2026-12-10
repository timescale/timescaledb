/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

#if !defined(AFC_FLOAT)
#error "afc_analyze_impl.h requires AFC_FLOAT (0 for double, 1 for float32)"
#endif

#define AFC_DICT_MIN_COUNT 4

StaticAssertDecl(AFC_DICT_K_CEIL <= CM_DICT_K_CEIL,
				 "int8 ht_idx cannot represent dict key indexes above 127");

/* reuse the common dictionary code with the proper type */
#define CM_DICT_TY AFC_TY
#include "compression/algorithms/common/dict_impl.h"
#undef CM_DICT_TY

/*
 * the estimated cost, using a given `row` and the implied (e,f) pair. the cost is based
 * on the samples taken from the block
 */
static int32
AFC_FN(afc_sample_cost_estimate)(const AFC_TY *vals, uint32 n, int row, AFCBlockType type,
								 uint32 n_positions, int32 idx_bytes)
{
	int64 smin = INT64_MAX;
	int64 smax = INT64_MIN;
	uint32 n_samples = afc_ef_probe_count(n);
	AFC_TY fillers[AFC_EF_PROBE_SAMPLES_MAX];
	uint32 n_fillers = 0;

	for (uint32 s = 0; s < n_samples; s++)
	{
		AFC_TY v = vals[afc_ef_probe_index(s, n)];
		int64 enc = 0;

		if (AFC_FN(afc_row_encode)(v, row, &enc))
		{
			smin = enc < smin ? enc : smin;
			smax = enc > smax ? enc : smax;
		}
		else
		{
			fillers[n_fillers++] = v;
		}
	}
	if (smin > smax)
	{
		return 0;
	}

	int32 filler_plain = 0;
	int32 filler_dict = 0;

	if (n_fillers > 0)
	{
		uint64 codes = 0;

		for (uint32 i = 0; i < n_fillers; i++)
		{
			codes |= AFC_FN(afc_row_filler_code)(fillers[i], row, smin);
		}

		uint8 W_c = cm_bit_width_u64(codes);

		filler_plain = AFC_BLOCK_DEC_CORR_HEADER_BYTES +
					   afc_ef_filler_bytes(n_fillers, n_samples, n_positions, W_c);
		filler_dict =
			AFC_BLOCK_DICTDEC_CORR_HEADER_BYTES + afc_ef_filler_bytes(n_fillers, n_samples, n, W_c);
	}

	uint8 W = cm_bit_width_u64((uint64) smax - (uint64) smin);
	uint8 base_len = cm_block_header_scalar_len(smin);
	int32 plain = (int32) (AFC_BLOCK_DEC_HEADER_BYTES + base_len +
						   fl_result_bytes(n_positions, W, afc_fl_tier_for(W))) +
				  filler_plain;

	if (type == AFC_BT_DECIMAL)
	{
		return plain;
	}

	int32 dict = (int32) (AFC_BLOCK_DICTDEC_HEADER_BYTES + base_len +
						  fl_result_bytes(n, W, afc_fl_tier_for(W))) +
				 idx_bytes + filler_dict;

	return dict < plain ? dict : plain;
}

/*
 * analyze the whole block using a given `row` (and the implied e,f pair)
 * and return the metrics in AFCDecResult dec
 */
static void
AFC_FN(afc_analyze_row)(const AFC_TY *vals, uint32 n, int row, AFCDecResult *dec)
{
	int64 enc[AFC_FIXED_BLOCK_MAX_COUNT];
	AFC_TY dec_bits[AFC_FIXED_BLOCK_MAX_COUNT];
	uint8 kind[AFC_FIXED_BLOCK_MAX_COUNT];
	int64 emin;
	int64 emax;
	bool have = AFC_FN(afc_decimal_round_trip)(vals, n, row, enc, dec_bits, kind, &emin, &emax);

	uint64 *restrict integers = dec->integers;
	uint64 base = have ? (uint64) emin : 0;

	dec->row = (uint8) row;
	dec->base = (int64) base;
	for (uint32 i = 0; i < n; i++)
	{
		integers[i] = kind[i] == AFC_DECIMAL_FILLER ? 0 : (uint64) enc[i] - base;
	}
	dec->m = AFC_FN(afc_decimal_corrections)(vals,
											 n,
											 row,
											 dec_bits,
											 kind,
											 dec->base,
											 dec->correction_pos,
											 dec->corrections,
											 &dec->W_c);
	dec->W_pd = afc_ef_pd_width(dec->correction_pos, dec->m);
	dec->W = have ? cm_bit_width_u64((uint64) emax - (uint64) emin) : 0;
	dec->base_len = cm_block_header_scalar_len(dec->base);
}

/*
 * the term `row` is used to represent the scale parameter(s) of the decimal representation.
 * for doubles, this is an (e,f) pair pointed by the row index. for floats the `row` is the
 * exact scale.
 */
static int
AFC_FN(afc_select_row)(const AFC_TY *vals, uint32 n, AFCBlockType type, uint32 n_positions,
					   int32 best_cost, int32 idx_bytes)
{
	int row = AFC_FN(afc_row_probe)(vals, n);

	if (row < 0)
	{
		return -1;
	}
	if (AFC_FN(afc_sample_cost_estimate)(vals, n, row, type, n_positions, idx_bytes) >= best_cost)
	{
		return -1;
	}
	return row;
}

/*
 * run the decimal representation analysis on the block and return its cost. if the cost
 * is already higher than what we had so far, then it returns -1
 */
static inline int32
AFC_FN(afc_analyze_dec)(const AFC_TY *vals, uint32 n, int32 best_cost, AFCDecResult *dec)
{
	/* calculate the `row` parameter based on a sample */
	int row = AFC_FN(afc_select_row)(vals, n, AFC_BT_DECIMAL, n, best_cost, 0);
	if (row < 0)
	{
		return -1;
	}
	/* runs the full block analysis using the selected `row` parameter */
	AFC_FN(afc_analyze_row)(vals, n, row, dec);
	return afc_dec_cost(dec, n, AFC_BT_DECIMAL);
}

/*
 * run the decimal representation analysis on the keys that we may use for dictionary
 * encoding. if the cost is higher than what we had so far, then return -1
 */
static inline int32
AFC_FN(afc_analyze_dictdec)(const AFC_TY *keys, uint32 K, uint32 n, int32 best_cost,
							int32 idx_bytes, AFCDecResult *dictdec)
{
	/* calculate the `row` parameter based on a sample */
	int row = AFC_FN(afc_select_row)(keys, K, AFC_BT_DICT_DEC, n, best_cost, idx_bytes);
	if (row < 0)
	{
		return -1;
	}
	/* runs the full block analysis using the selected `row` parameter */
	AFC_FN(afc_analyze_row)(keys, K, row, dictdec);
	return afc_dec_cost(dictdec, K, AFC_BT_DICT_DEC) + idx_bytes;
}

/*
 * checks if we can use dictionary encoding on the values based on
 * the cardinality cap
 */
static inline int32
AFC_FN(afc_dict_probe)(const AFC_TY *values, uint32 n, AFCAnalyzeResult *r)
{
	const int32 k_cap = Min(AFC_DICT_K_CEIL, (int32) (n / 2));

	int32 K;
	uint8 w_idx;
	int32 idx_bytes;
	bool zz_idx;
	bool narrow;
	int32 dict_cost;

	Assert(n >= AFC_DICT_MIN_COUNT);
	idx_bytes = AFC_TFN(cm_dict_probe_)(values,
										n,
										k_cap,
										true,
										r->dict.AFC_FN(keys),
										r->dict.idx,
										r->dict.idx_zz,
										&K,
										&w_idx,
										&zz_idx);
	if (idx_bytes < 0)
	{
		return -1;
	}

	/* the cardinality is less than the cap, now check if we could narrow
	 * the keys */
	narrow = AFC_FN(afc_analyze_narrow)(r->dict.AFC_FN(keys), (uint32) K);
	r->dict.K = (uint16) K;
	r->dict.W_idx = w_idx;
	r->dict.zigzag_idxs = zz_idx;
	r->dict.idx_bytes = idx_bytes;
	r->narrow = narrow;

	/* calculate the cost of the dictionary encoding based on raw (or narrowed)
	 * values. */
	dict_cost = (int32) AFC_BLOCK_DICT_HEADER_BYTES +
				K * (int32) (narrow ? sizeof(uint32) : sizeof(uint64)) + idx_bytes;

	if (dict_cost >= r->cost)
	{
		return -1;
	}
	return dict_cost;
}

static void
AFC_FN(afc_analyze_dict_and_decimal)(const AFC_TY *values, uint32 n, AFCAnalyzeResult *r)
{
	int32 dict_cost = -1;

	r->type = AFC_BT_RAW;
	r->narrow = (bool) AFC_FLOAT;
	r->cost = afc_cost_raw(n, (bool) AFC_FLOAT);
	r->dict.K = 0;

	if (n >= AFC_DICT_MIN_COUNT)
	{
		dict_cost = AFC_FN(afc_dict_probe)(values, n, r);
	}
	if (dict_cost < 0)
	{
		int32 dec_cost = AFC_FN(afc_analyze_dec)(values, n, r->cost, &r->dec);
		bool found = dec_cost >= 0;

		int32 raw_narrow_cost = afc_cost_raw(n, true);

		/* if the decimal representation beats the narrow cost
		 * we can spare the narrow check later */
		if (found && dec_cost < raw_narrow_cost)
		{
			r->type = AFC_BT_DECIMAL;
			r->cost = dec_cost;
			return;
		}

		/* check if we can narrow the whole block. */
		r->narrow = AFC_FN(afc_analyze_narrow)(values, n);

		r->cost = afc_cost_raw(n, r->narrow);
		if (found && dec_cost < r->cost)
		{
			r->type = AFC_BT_DECIMAL;
			r->cost = dec_cost;
		}
		return;
	}

	/* so far the best cost is the dictionary on the raw values */
	r->type = AFC_BT_DICT_RAW;
	r->cost = dict_cost;

	int32 dictdec_cost = AFC_FN(afc_analyze_dictdec)(r->dict.AFC_FN(keys),
													 r->dict.K,
													 n,
													 r->cost,
													 r->dict.idx_bytes,
													 &r->dictdec);

	if (dictdec_cost < 0 || dictdec_cost >= r->cost)
	{
		return;
	}

	/* the keys are smaller as decimals, so DICT_DEC is the best so far */
	r->type = AFC_BT_DICT_DEC;
	r->cost = dictdec_cost;

	/* this is a cheap test before we actually calculate the full cost of
	 * the DECIMAL block. if the cost of the DECIMAL block without the
	 * corrections is already >= DICT_DEC, then we can safely spare the
	 * rest of the analysis */
	if (afc_dec_cost_without_corrections(&r->dictdec, n) >= r->cost)
	{
		return;
	}

	int32 dec_cost = afc_analyze_dec_from_dictdec(&r->dictdec, r->dict.idx, n, &r->dec);

	if (dec_cost < r->cost)
	{
		r->type = AFC_BT_DECIMAL;
		r->cost = dec_cost;
	}
}

static int32
AFC_FN(afc_rd_cost)(uint32 n, uint8 B, uint8 l, uint32 K)
{
	uint8 r = (uint8) (B - l);

	return (int32) (AFC_BLOCK_RD_HEADER_BYTES + fl_result_bytes(K, l, afc_fl_tier_for(l)) +
					fl_result_bytes(n, cm_bit_width_u64((uint64) (K - 1)), FL_ELEM_W8) +
					fl_result_bytes(n, r, afc_fl_tier_for(r)));
}

/*
 * the afc_rd_search is the heart of the ALP_RD analysis. it tries to find the cutoff point
 * where we store the left parts as a dictionary and the right part verbatim. the outcome of
 * the search is stored in AFCRdResult, and in particular the `keys` hold the left part keys
 * of the dictionary, `K` is the number of keys, `l` is the cutoff point, and `idx` are
 * the key value positions.
 */
static int32
AFC_FN(afc_rd_search)(const AFC_TY *values, uint32 n, bool narrow, int32 best_cost, AFCRdResult *rd)
{
	uint8 B = narrow ? 32 : 64;
	uint64 words[AFC_FIXED_BLOCK_MAX_COUNT];
	uint64 diff = 0;
	uint64 first = AFC_FN(afc_rd_word)(values[0], narrow);

	/* collect which bits differ from the first value */
	if (narrow)
	{
		for (uint32 i = 0; i < n; i++)
		{
			uint64 word = AFC_FN(afc_rd_word)(values[i], true);

			words[i] = word;
			diff |= word ^ first;
		}
	}
	else
	{
		for (uint32 i = 0; i < n; i++)
		{
			uint64 word = AFC_FN(afc_rd_word)(values[i], false);

			words[i] = word;
			diff |= word ^ first;
		}
	}

	/* `base` is the number of shared leading bits. the below search
	 * looks at a window of maximum 8 bits beyond the `base` to
	 * determine the cardinality of each position.
	 */
	uint8 base = (uint8) Min(B - cm_bit_width_u64(diff), B - 1);
	uint8 wbits = (uint8) Min(8, B - 1 - base);
	uint8 shift = (uint8) (B - base - wbits);
	/* the flags hold a uint8 for a `level` of values 256+128+64...+1 */
	uint8 flags[512];
	/* we store the `wbits` portion below the shared bits (base) in the window */
	uint8 window[AFC_FIXED_BLOCK_MAX_COUNT];

	/* `level` is an array of pointers into `flags` */
	uint8 *level[9];
	uint32 size = 1U << wbits;

	level[wbits] = flags;

	/* we only need to clear the first level because the rest of the levels
	 * are overwritten before they are read. */
	memset(flags, 0, size);

	/* we initialize the `window` to hold the `wbits` bits we want to analyze
	 * from the values. */
	for (uint32 i = 0; i < n; i++)
	{
		window[i] = (uint8) ((words[i] >> shift) & (size - 1));
	}
	/* we set the flag array to tell which values are present in the window */
	for (uint32 i = 0; i < n; i++)
	{
		flags[window[i]] = 1;
	}

	int best_k = -1;

	/* iterate over the max 9 possibilities to expand
	 * the shared common prefix and calculate the cost.
	 * each choice is associated with a `K` value which
	 * is the cardinality of the dictionary and the outcome
	 * is the `best_k` which is the chosen number of window
	 * bits.
	 */
	for (int k = wbits; k >= 0; k--)
	{
		uint8 l = (uint8) (base + k);
		const uint8 *current_flags = level[k];
		uint32 width = 1U << k;
		uint32 K = 0;

		for (uint32 v = 0; v < width; v++)
		{
			K += current_flags[v];
		}
		if (l >= 1 && K <= AFC_DICT_K_CEIL)
		{
			int32 cost = AFC_FN(afc_rd_cost)(n, B, l, K);

			if (cost < best_cost)
			{
				best_cost = cost;
				best_k = k;
			}
		}
		if (k > 0)
		{
			uint8 *next_flags = level[k] + width;

			level[k - 1] = next_flags;
			for (uint32 v = 0; v < width / 2; v++)
			{
				next_flags[v] = current_flags[2 * v] | current_flags[2 * v + 1];
			}
		}
	}

	if (best_k < 0)
	{
		return -1;
	}

	/* drop is the number of dropped bits from the window, that we
	 * will not store in the left part */
	uint8 drop = (uint8) (wbits - best_k);
	uint64 prefix = base > 0 ? (words[0] >> (B - base)) << best_k : 0;
	const uint8 *chosen_flags = level[best_k];
	uint8 index_of_left_part[256];
	uint16 K = 0;

	for (uint32 v = 0; v < (1U << best_k); v++)
	{
		index_of_left_part[v] = (uint8) K;
		if (chosen_flags[v])
		{
			rd->keys[K] = prefix | v;
			++K;
		}
	}
	for (uint32 i = 0; i < n; i++)
	{
		rd->idx[i] = index_of_left_part[window[i] >> drop];
	}
	rd->l = (uint8) (base + best_k);
	rd->K = K;
	return best_cost;
}

static inline bool
AFC_TFN(afc_analyze_constant_)(const AFC_TY *values, uint32 n)
{
	for (uint32 i = 1; i < n; ++i)
	{
		if (values[i] != values[0])
		{
			return false;
		}
	}
	return true;
}

void
AFC_FN(afc_analyze)(const AFC_TY *values, uint32 n, AFCAnalyzeResult *result)
{
	Assert(n >= 1 && n <= AFC_FIXED_BLOCK_MAX_COUNT);
	/* The RLE case for n >= AFC_RLE_CHECKPOINT is captured during buffering */
	if (n < AFC_RLE_CHECKPOINT && AFC_TFN(afc_analyze_constant_)(values, n))
	{
		result->type = AFC_BT_RLE;
		result->dict.K = 0;
		result->narrow = AFC_FLOAT || afc_double_bits_narrow_to_float((uint64) values[0]);
		result->cost = AFC_FN(afc_cost_rle)((uint64) values[0], result->narrow);
		return;
	}
	/* first check if dictionary, the decimal representation or their combination
	 * leads to a better result than storing the values verbatim. if not we try
	 * the ALP_RD search */
	AFC_FN(afc_analyze_dict_and_decimal)(values, n, result);
	if (result->type == AFC_BT_RAW && n >= AFC_DICT_MIN_COUNT)
	{
		int32 rd_cost = AFC_FN(afc_rd_search)(values, n, result->narrow, result->cost, &result->rd);

		if (rd_cost >= 0)
		{
			result->type = AFC_BT_ALP_RD;
			result->cost = rd_cost;
		}
	}
}

#undef AFC_FLOAT

/* Status: Reviewed */
