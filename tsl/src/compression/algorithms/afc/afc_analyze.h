/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

#include <postgres.h>
#include "afc_blocks.h"
#include "afc_decimal.h"
#include "afc_internal.h"

/*
 * this header contains the declarations for the analyzer code
 * that is responsible for deciding which codec we use to encode
 * a block. (this only runs in NORMAL mode, so RLE is handled earlier.
 * see README.md)
 *
 * `afc_analyze_{double,float}(values, n, result)` analyzes
 * the input `values` that contains `n` elements of the matching
 * integer type.
 *
 * the `result`output variable stores the analysis decision and
 * staged data that are byproducts of the analysis. these staged
 * data can be reused in the encoding and thus saves time and
 * effort later.
 */

/* please read the README.md file for more details. */

/* parameters for the dictionary encoding of AFC_BT_DICT_RAW or AFC_BT_DICT_DEC */
typedef struct AFCDictResult
{
	/* number of keys */
	uint16 K;

	/* bitwidth of the indices */
	uint8 W_idx;

	/* is the indexes cheaper to store as a zigzag delta stream? */
	bool zigzag_idxs;

	int32 idx_bytes;

	/* the keys_* are stored as verbatim, but deduplicated input values */
	union
	{
		uint64 keys_double[AFC_FIXED_BLOCK_MAX_COUNT];
		uint32 keys_float[AFC_FIXED_BLOCK_MAX_COUNT];
	};

	/* staged the raw index values is a byproduct of the analysis,
	 * we either use this or the zigzag version depending on the analysis
	 * decision (zigzag_idxs)
	 */
	uint8 idx[AFC_FIXED_BLOCK_MAX_COUNT];

	/* staged zigzag index values, similar to the raw index values (idx) */
	uint16 idx_zz[AFC_FIXED_BLOCK_MAX_COUNT];
} AFCDictResult;

/*
 * the AFCDecResult is shared between the AFC_BT_DICT_RAW and AFC_BT_DICT_DEC encoding
 * because the AFC_BT_DICT_DEC encoding is a decimal encoding of the dictionary
 * keys, so the task is the same, but for less values to encode
 */
typedef struct AFCDecResult
{
	/* the index into the afc_ef_array, that represents an (e,f) pair */
	uint8 row;

	/* the bitwidth of the integer part of the decimals */
	uint8 W;

	/* the stored length of the base with the variable length encoding */
	uint8 base_len;

	/* the base value for the integer component of the decimals */
	int64 base;

	/* the number of corrections */
	uint16 m;

	/* the bitwidth of the position deltas */
	uint8 W_pd;

	/* the bitwidth of the corrections */
	uint8 W_c;

	/* the positions of the corrections */
	uint8 correction_pos[AFC_FIXED_BLOCK_MAX_COUNT];

	/* the integer part of the encoded decimals, minus base */
	uint64 integers[AFC_FIXED_BLOCK_MAX_COUNT];

	/* the corrections for the decimals */
	uint64 corrections[AFC_FIXED_BLOCK_MAX_COUNT];
} AFCDecResult;

typedef struct AFCRdResult
{
	/* the bitwidth of the left part */
	uint8 l;

	/* the number of keys */
	uint16 K;

	/* the `left` keys */
	uint64 keys[AFC_DICT_K_CEIL];

	/* the index into the keys array */
	uint8 idx[AFC_FIXED_BLOCK_MAX_COUNT];
} AFCRdResult;

typedef struct AFCAnalyzeResult
{
	/* the analysis outcome */
	AFCBlockType type;

	/* the result bytes for the chosen encoder */
	int32 cost;

	/* if the block is stored at 32bits */
	bool narrow;

	AFCDictResult dict;
	AFCDecResult dec;
	AFCDecResult dictdec;
	AFCRdResult rd;
} AFCAnalyzeResult;

extern void afc_analyze_double(const uint64 *values, uint32 n, AFCAnalyzeResult *result);
extern void afc_analyze_float(const uint32 *values, uint32 n, AFCAnalyzeResult *result);

/* shared utility functions related to the analysis */

static inline int32
afc_cost_raw(uint32 n, bool narrow)
{
	return (int32) (AFC_BLOCK_RAW_HEADER_BYTES +
					(size_t) n * (narrow ? sizeof(uint32) : sizeof(uint64)));
}

/*
 * we sample every 16th value, but at least 8. if the number of values in a block
 * are less than 8, we sample all.
 */
#define AFC_EF_PROBE_SAMPLES_MIN 8
#define AFC_EF_PROBE_SPACING 16
#define AFC_EF_PROBE_SAMPLES_MAX                                                                   \
	((AFC_FIXED_BLOCK_MAX_COUNT + AFC_EF_PROBE_SPACING - 1) / AFC_EF_PROBE_SPACING)

StaticAssertDecl(AFC_EF_PROBE_SAMPLES_MAX >= AFC_EF_PROBE_SAMPLES_MIN,
				 "AFC_EF_PROBE_SAMPLES_MAX must hold the largest count of the sampling rule");

static inline uint32
afc_ef_probe_count(uint32 n)
{
	if (n < AFC_EF_PROBE_SAMPLES_MIN)
	{
		return n;
	}

	uint32 k = (n + AFC_EF_PROBE_SPACING - 1) / AFC_EF_PROBE_SPACING;

	return k < AFC_EF_PROBE_SAMPLES_MIN ? AFC_EF_PROBE_SAMPLES_MIN : k;
}

static inline uint32
afc_ef_probe_index(uint32 s, uint32 n)
{
	uint32 count = afc_ef_probe_count(n);

	return count < n ? ((2 * s + 1) * n) / (2 * count) : s;
}

static inline uint8
afc_ef_pd_width(const uint8 *correction_pos, uint32 m)
{
	uint32 deltas = m > 0 ? correction_pos[0] : 0;

	for (uint32 j = 1; j < m; j++)
	{
		deltas |= (uint32) correction_pos[j] - correction_pos[j - 1];
	}
	return cm_bit_width_u64(deltas);
}

static inline int32
afc_ef_filler_bytes(uint32 n_fillers, uint32 n_samples, uint32 n_out, uint8 W_c)
{
	uint32 m = n_samples > 0 ? (n_fillers * n_out + n_samples - 1) / n_samples : 0;

	return (int32) afc_decimal_corr_section_bytes((uint16) m, m > 1 ? 1 : 0, W_c);
}

static inline int32
afc_dec_cost(const AFCDecResult *dec, uint32 n, AFCBlockType type)
{
	Assert(type == AFC_BT_DECIMAL || type == AFC_BT_DICT_DEC);

	bool dictdec = type == AFC_BT_DICT_DEC;
	uint32 header_bytes = dictdec ? AFC_BLOCK_DICTDEC_HEADER_BYTES : AFC_BLOCK_DEC_HEADER_BYTES;
	uint32 corr_header_bytes =
		dictdec ? AFC_BLOCK_DICTDEC_CORR_HEADER_BYTES : AFC_BLOCK_DEC_CORR_HEADER_BYTES;

	return (int32) (header_bytes + dec->base_len +
					fl_result_bytes(n, dec->W, afc_fl_tier_for(dec->W)) +
					(dec->m > 0 ? corr_header_bytes : 0)) +
		   (int32) afc_decimal_corr_section_bytes(dec->m, dec->W_pd, dec->W_c);
}

static inline int32
afc_dec_cost_without_corrections(const AFCDecResult *dec, uint32 n)
{
	return (int32) (AFC_BLOCK_DEC_HEADER_BYTES + dec->base_len +
					fl_result_bytes(n, dec->W, afc_fl_tier_for(dec->W)));
}

static inline int32
afc_analyze_dec_from_dictdec(const AFCDecResult *dictdec, const uint8 *idx, uint32 n,
							 AFCDecResult *dec)
{
	uint16 m = 0;

	for (uint32 i = 0; i < n; i++)
	{
		dec->integers[i] = dictdec->integers[idx[i]];
	}
	if (dictdec->m > 0)
	{
		int16 key_correction[AFC_DICT_K_CEIL];

		for (uint32 k = 0; k < AFC_DICT_K_CEIL; k++)
		{
			key_correction[k] = -1;
		}
		for (uint16 j = 0; j < dictdec->m; j++)
		{
			key_correction[dictdec->correction_pos[j]] = (int16) j;
		}
		for (uint32 i = 0; i < n; i++)
		{
			int16 j = key_correction[idx[i]];

			if (j >= 0)
			{
				dec->correction_pos[m] = (uint8) i;
				dec->corrections[m] = dictdec->corrections[j];
				m++;
			}
		}
	}
	dec->row = dictdec->row;
	dec->W = dictdec->W;
	dec->base_len = dictdec->base_len;
	dec->base = dictdec->base;
	dec->m = m;
	dec->W_pd = afc_ef_pd_width(dec->correction_pos, m);
	dec->W_c = dictdec->W_c;
	return afc_dec_cost(dec, n, AFC_BT_DECIMAL);
}
