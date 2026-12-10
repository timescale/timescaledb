/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#include "afc_analyze.h"
#include "afc_decimal.h"
#include "afc_utils.h"
#include "compression/algorithms/common/dict.h"
#include "compression/algorithms/fastlanes/fastlanes.h"
#include "compression/algorithms/fastlanes/fastlanes_types.h"

/*
 * the float analysis differs from the double because the rounding of the float values in
 * the double space is exact so the rounded value of the multiplication of 10^d and 10^-d
 * produces the same result, so a single (d,0) pair is sufficient for the scaling factor.
 * this reduces the search space to the powers of ten that can be represented as a floating
 * point number. furthermore, the floats larger than abs 2^31 can never be represented as a
 * decimal, and the ones larger than abs 2^23 cannot have fractional part.
 */

#define AFC_D_EXACT 0
#define AFC_D_NEAR 1
#define AFC_D_FAR 2

static inline int
afc_try_float(uint32 value, int d, int64 *encoded)
{
	uint32 decoded;

	if (!afc_decimal_encode_float(value, d, encoded))
	{
		*encoded = INT64_MAX;
		return AFC_D_FAR;
	}
	decoded = afc_decimal_decode_bits_float(*encoded, d);
	if (decoded == value)
	{
		return AFC_D_EXACT;
	}
	if (value - decoded == 1 || decoded - value == 1)
	{
		return AFC_D_NEAR;
	}
	return AFC_D_FAR;
}

static inline int
afc_tighten_row_float(int row, int64 encoded)
{
	int places = row - afc_tz10(encoded < 0 ? 0 - (uint64) encoded : (uint64) encoded);

	return places < 0 ? 0 : places;
}

static int
afc_walk_value_float(uint32 value)
{
	int exponent = afc_float_bits_exponent(value);
	int64 encoded;
	int fractional_row;
	int always_exact_row;
	int outcome;

	if (exponent >= AFC_DECIMAL_FLOAT_LIMIT_EXPONENT)
	{
		return -1;
	}
	if (exponent >= AFC_DECIMAL_FLOAT_INTEGER_EXPONENT)
	{
		return 0;
	}
	fractional_row = afc_decimal_fractional_row_float(value);
	outcome = afc_try_float(value, fractional_row, &encoded);
	if (outcome == AFC_D_EXACT)
	{
		return afc_tighten_row_float(fractional_row, encoded);
	}
	always_exact_row = afc_decimal_always_exact_row_float(value);
	if (always_exact_row <= AFC_DECIMAL_FLOAT_MAX_D)
	{
		Assert(always_exact_row == fractional_row + 1 || always_exact_row == fractional_row + 2);
		if (always_exact_row == fractional_row + 2)
		{
			if (afc_try_float(value, fractional_row + 1, &encoded) == AFC_D_EXACT)
			{
				return fractional_row + 1;
			}
		}
		return always_exact_row;
	}
	if (fractional_row < AFC_DECIMAL_FLOAT_MAX_D)
	{
		outcome = afc_try_float(value, AFC_DECIMAL_FLOAT_MAX_D, &encoded);
	}
	return outcome == AFC_D_FAR ? -1 : AFC_DECIMAL_FLOAT_MAX_D;
}

/*
 * sample the `values` in the block and return the maximum `d` in
 * the sample that can be used for the decimal encoding.
 */
static int
afc_row_probe_float(const uint32 *values, uint32 n)
{
	int max_decimal_places = -1;

	for (uint32 s = 0; s < afc_ef_probe_count(n); s++)
	{
		uint32 value = values[afc_ef_probe_index(s, n)];
		int curr_sample_row;

		if (afc_decimal_special_float(value))
		{
			continue;
		}
		curr_sample_row = afc_walk_value_float(value);
		if (curr_sample_row < 0)
		{
			return -1;
		}
		max_decimal_places = Max(max_decimal_places, curr_sample_row);
	}
	return max_decimal_places;
}

static inline bool
afc_row_encode_float(uint32 value, int row, int64 *encoded)
{
	return !afc_decimal_special_float(value) && afc_decimal_encode_float(value, row, encoded);
}

static inline uint64
afc_row_filler_code_float(uint32 value, int row, int64 base)
{
	return (uint64) (cm_zigzag_encode_uint32(value - afc_decimal_decode_bits_float(base, row)) - 1);
}

static inline bool
afc_analyze_narrow_float(const uint32 *values, uint32 n)
{
	(void) values;
	(void) n;
	return true;
}

static inline int32
afc_cost_rle_float(uint64 value, bool narrow)
{
	(void) narrow;
	return (int32) (AFC_BLOCK_RLE_HEADER_BYTES + afc_high_bytes_needed((uint32) value, 4));
}

/* clang-format off */

#define AFC_FLOAT 1
#include "afc_analyze_impl.h"

/* clang-format on */
