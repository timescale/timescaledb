/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#include "afc_analyze.h"
#include "afc_decimal.h"
#include "afc_ef_array.h"
#include "afc_utils.h"
#include "compression/algorithms/common/dict.h"
#include "compression/algorithms/fastlanes/fastlanes.h"
#include "compression/algorithms/fastlanes/fastlanes_types.h"

static pg_attribute_always_inline bool
afc_analyze_narrow_double(const uint64 *values, uint32 n)
{
	/*
	 * the loop_size is chosen to strike a balance between how many checks we want to
	 * do in the vectorised loop vs how likely the check will fail.
	 */
	const int loop_size = 8;
	uint32 full = n - n % loop_size;

	for (uint32 i = 0; i < full; i += loop_size)
	{
		int narrow = 0;

		for (uint32 j = i; j < i + loop_size; ++j)
		{
			narrow += afc_double_bits_narrow_to_float(values[j]);
		}
		if (narrow != loop_size)
		{
			return false;
		}
	}
	for (uint32 i = full; i < n; ++i)
	{
		if (!afc_double_bits_narrow_to_float(values[i]))
		{
			return false;
		}
	}
	return true;
}

static inline int32
afc_cost_rle_double(uint64 value, bool narrow)
{
	uint8 value_len = narrow ? afc_high_bytes_needed(afc_double_bits_to_float_bits(value), 4) :
							   afc_high_bytes_needed(value, 8);

	return (int32) (AFC_BLOCK_RLE_HEADER_BYTES + value_len);
}

#define AFC_EF_EXACT 0
#define AFC_EF_NEAR_BELOW 1
#define AFC_EF_NEAR_ABOVE 2
#define AFC_EF_FAR 3
#define AFC_EF_SAMPLE_HITS_MAX 32

typedef struct AFCEfSampleHit
{
	int16 row;
	uint8 exact;
	uint8 near_miss;
} AFCEfSampleHit;

typedef struct AFCEfSampleHits
{
	uint32 n;
	AFCEfSampleHit hits[AFC_EF_SAMPLE_HITS_MAX];
} AFCEfSampleHits;

/*
 * try to encode and decode a `value` using an (e,f) pair and return
 * the encoded value in `encoded` and type of the match in the return
 * value
 */
static inline int
afc_ef_try(uint64 value, int e, int f, int64 *encoded)
{
	uint64 decoded;

	if (!afc_decimal_encode_double(value, e, f, encoded))
	{
		*encoded = INT64_MAX;
		return AFC_EF_FAR;
	}
	decoded = afc_decimal_decode_bits_double(*encoded, e, f);
	if (decoded == value)
	{
		return AFC_EF_EXACT;
	}
	if (value - decoded == 1)
	{
		return AFC_EF_NEAR_BELOW;
	}
	if (decoded - value == 1)
	{
		return AFC_EF_NEAR_ABOVE;
	}
	return AFC_EF_FAR;
}

/*
 * calculates the number of trailing decimal digits of the `encoded` values
 * if encoded with `row` and comes up with a tighter row in the `afc_ef_array`
 * table (a better row)
 */
static inline int
afc_ef_tighten_row(int row, int64 encoded)
{
	const AFCEfRow *ef_row = &afc_ef_array[row];
	int p = ef_row->e - ef_row->f - afc_tz10(encoded < 0 ? 0 - (uint64) encoded : (uint64) encoded);

	return afc_ef_exact_row[ef_row->e][p < 0 ? 0 : p];
}

/*
 * record the `row` and the outcome of the try in the `hits_register`.
 * the `hits` will be used to decide which `row` is used for the whole
 * block.
 */
static void
afc_ef_sample_record_hit(AFCEfSampleHits *hits_register, int row, int outcome)
{
	uint32 i = 0;

	while (i < hits_register->n && hits_register->hits[i].row < row)
	{
		i++;
	}
	if (i == hits_register->n || hits_register->hits[i].row != row)
	{
		if (hits_register->n == AFC_EF_SAMPLE_HITS_MAX)
		{
			return;
		}
		memmove(&hits_register->hits[i + 1],
				&hits_register->hits[i],
				(hits_register->n - i) * sizeof(hits_register->hits[0]));
		hits_register->hits[i] = (AFCEfSampleHit){ .row = (int16) row, .exact = 0, .near_miss = 0 };
		hits_register->n++;
	}
	if (outcome == AFC_EF_EXACT)
	{
		hits_register->hits[i].exact++;
	}
	else
	{
		hits_register->hits[i].near_miss++;
	}
}

/*
 * tries to tighten `row` for the `encoded` value. it checks if the result is still an
 * exact match and returns the original row if it is not
 */
static int
afc_ef_try_tighten_row(uint64 value, int row, int64 encoded)
{
	int tighter_row = afc_ef_tighten_row(row, encoded);
	int64 k2;

	if (tighter_row == row || (encoded < 0 ? -encoded : encoded) <= afc_ef_array[row].kmax)
	{
		return tighter_row;
	}
	return afc_ef_try(value, afc_ef_array[tighter_row].e, afc_ef_array[tighter_row].f, &k2) ==
				   AFC_EF_EXACT ?
			   tighter_row :
			   row;
}

/*
 * follow the jump rows after a near miss until the table's jumps are exhausted or an exact match
 * is found. on the exact match we try to tighten it. if the jump chain leads to a far miss,
 * then we also stop the search.
 */
static int
afc_ef_follow_near_jumps(uint64 value, int first, int outcome, AFCEfSampleHits *hits_register)
{
	Assert(outcome == AFC_EF_NEAR_BELOW || outcome == AFC_EF_NEAR_ABOVE);
	int i = first;

	for (;;)
	{
		const AFCEfRow *row = &afc_ef_array[i];
		int j = outcome == AFC_EF_NEAR_BELOW ? row->jump_near_below : row->jump_near_above;
		int64 encoded;

		if (j >= AFC_EF_ARRAY_ROWS)
		{
			return -1;
		}
		outcome = afc_ef_try(value, afc_ef_array[j].e, afc_ef_array[j].f, &encoded);
		if (outcome == AFC_EF_FAR)
		{
			return -1;
		}
		afc_ef_sample_record_hit(hits_register, j, outcome);
		if (outcome == AFC_EF_EXACT)
		{
			int a = afc_ef_try_tighten_row(value, j, encoded);

			if (a != j)
			{
				afc_ef_sample_record_hit(hits_register, a, AFC_EF_EXACT);
			}
			return a;
		}
		/* we need to make progress forward in the table. it is a table
		 * data content issue if we stay at the current position or not
		 * moving forward. */
		Assert(j > i);
		i = j;
	}
}

static inline bool
afc_ef_row_far_trusted(int row)
{
	return afc_ef_array[row].kmax >= 0;
}

/*
 * pick the row where the walk of a sample starts, based on the size of the value.
 * `afc_ef_start_limit[d]` is the largest magnitude that keeps the encoded integer
 * exact at d decimal places, so smaller values allow more decimal places. we start
 * at the e = 14 row with the most decimal places the value allows, because 10^-14
 * has the smallest rounding error of all exponents. large values start at row 13,
 * the (0,0) pair.
 */
static inline int
afc_ef_first_row(uint64 value)
{
	/* the number of decimal places depends on the magnitude only */
	uint64 magnitude = afc_double_bits_magnitude(value);
	double v = bits_get_double(magnitude);

	/* up to 12 decimal places each bound is half of the previous one, so the binary
	 * exponent of the value names the number of decimal places, give or take one */
	int decimal_places = AFC_EF_START_LIMIT_LOG2 - afc_double_bits_exponent(magnitude);

	/* the bounds of 13 and 14 decimal places come from the 2^50 integer limit, so
	 * small values are compared with the last three bounds directly */
	if (v < afc_ef_start_limit[12])
	{
		return afc_ef_exact_row[14]
							   [12 + (v < afc_ef_start_limit[13]) + (v < afc_ef_start_limit[14])];
	}

	/* values with fewer than two decimal places start at row 13 */
	if (decimal_places < 2)
	{
		return AFC_EF_ROW_ZERO_EXPONENTS;
	}

	/* the bound of `decimal_places` lies inside the binary range of the value, so one
	 * compare decides between `decimal_places` and the one below */
	decimal_places -= v >= afc_ef_start_limit[decimal_places];
	return decimal_places < 2 ? AFC_EF_ROW_ZERO_EXPONENTS : afc_ef_exact_row[14][decimal_places];
}

/*
 * walks the table for a given `value` starting from `start_row` and registers
 * the near/exact hits in the `hits_register`.
 */
static int
afc_ef_walk_value(uint64 value, int start_row, AFCEfSampleHits *hits_register)
{
	int current_row = start_row;
	int kept = -1;
	int kept_from = -1;

	while (current_row < AFC_EF_ARRAY_ROWS)
	{
		const AFCEfRow *row = &afc_ef_array[current_row];
		int64 encoded;
		int outcome;

		outcome = afc_ef_try(value, row->e, row->f, &encoded);

		if (outcome != AFC_EF_FAR)
		{
			afc_ef_sample_record_hit(hits_register, current_row, outcome);
		}
		if (outcome == AFC_EF_EXACT)
		{
			int a = afc_ef_try_tighten_row(value, current_row, encoded);

			if (a != current_row)
			{
				afc_ef_sample_record_hit(hits_register, a, AFC_EF_EXACT);
			}
			return a;
		}
		if (outcome != AFC_EF_FAR)
		{
			Assert(outcome == AFC_EF_NEAR_BELOW || outcome == AFC_EF_NEAR_ABOVE);
			int a = afc_ef_follow_near_jumps(value, current_row, outcome, hits_register);

			if (a >= 0)
			{
				return a;
			}
			kept_from = current_row;
			kept = afc_ef_tighten_row(current_row, encoded);
		}

		/* `kmax` determines the limit at which we can trust the far row jump.
		 * if we cannot trust it, we simply move to the next row */
		if ((encoded < 0 ? -encoded : encoded) <= row->kmax)
		{
			current_row = row->jump_far;
		}
		else
		{
			current_row++;
		}
	}
	if (kept >= 0 && kept != kept_from)
	{
		afc_ef_sample_record_hit(hits_register, kept, AFC_EF_NEAR_BELOW);
	}
	return kept;
}

/*
 * find the best row for the block of `values` based on a sample. we try to find the best
 * row for a given sampled value and try to cut down the search by using the first row in
 * the sampled hits.
 *
 * note: the sampled hits are ordered by row, so new sampled rows may insert lower rows
 *       and thus allow more rows to be searched for later samples.
 */
static int
afc_row_probe_double(const uint64 *values, uint32 n)
{
	int max_decimal_places = -1;
	uint32 best = 0;
	int row = -1;
	AFCEfSampleHits sample_results = { 0 };

	for (uint32 s = 0; s < afc_ef_probe_count(n); s++)
	{
		uint64 value = values[afc_ef_probe_index(s, n)];
		int hit_row;
		int first;
		int curr_sample_row;

		/* we only probe non-special values and skip NaN, Inf, -0.0 */
		if (afc_decimal_special_double(value))
		{
			continue;
		}

		/* check if we have a previous starting point */
		hit_row = sample_results.n > 0 ? sample_results.hits[0].row : -1;
		if (hit_row >= 0 && !afc_ef_row_far_trusted(hit_row))
		{
			first = hit_row;
		}
		else
		{
			first = afc_ef_first_row(value);
		}

		/* do the walk in the jump table */
		curr_sample_row = afc_ef_walk_value(value, first, &sample_results);
		if (curr_sample_row < 0)
		{
			return -1;
		}
		max_decimal_places = Max(max_decimal_places,
								 afc_ef_array[curr_sample_row].e - afc_ef_array[curr_sample_row].f);
	}
	if (max_decimal_places < 0)
	{
		return -1;
	}
	/* find the best exact match */
	for (uint32 i = 1; i < sample_results.n; i++)
	{
		if (sample_results.hits[i].exact > sample_results.hits[best].exact)
		{
			best = i;
		}
	}
	/* if there are no exact matches, then try the best near match */
	if (sample_results.hits[best].exact == 0)
	{
		for (uint32 i = 1; i < sample_results.n; i++)
		{
			if (sample_results.hits[i].near_miss > sample_results.hits[best].near_miss)
			{
				best = i;
			}
		}
	}

	int winning_row = sample_results.hits[best].row;
	int winning_exponent = afc_ef_array[winning_row].e;
	row = afc_ef_exact_row[winning_exponent][max_decimal_places];

	/* fallback if the resulting exponent doesn't have an exact row at `max_decimal_places` */
	if (row < 0)
	{
		for (uint32 i = 0; i < sample_results.n && row < 0; i++)
		{
			int hit_exponent = afc_ef_array[sample_results.hits[i].row].e;
			row = afc_ef_exact_row[hit_exponent][max_decimal_places];
		}
	}

	return row;
}

static inline bool
afc_row_encode_double(uint64 value, int row, int64 *encoded)
{
	return !afc_decimal_special_double(value) &&
		   afc_decimal_encode_double(value, afc_ef_array[row].e, afc_ef_array[row].f, encoded);
}

static inline uint64
afc_row_filler_code_double(uint64 value, int row, int64 base)
{
	int e = afc_ef_array[row].e;
	uint64 negate = 0 - (uint64) (afc_decimal_corr_sign[e] < 0);
	uint64 d =
		((value - afc_decimal_decode_bits_double(base, e, afc_ef_array[row].f)) ^ negate) - negate;

	return cm_zigzag_encode_uint64(d) - 1;
}

/* clang-format off */

#define AFC_FLOAT 0
#include "afc_analyze_impl.h"

/* clang-format on */
