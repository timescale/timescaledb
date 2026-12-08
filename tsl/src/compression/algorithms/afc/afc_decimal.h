/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

#include <postgres.h>

#include <math.h>

#include "afc_ef_array.h"
#include "afc_utils.h"

#define AFC_DECIMAL_MAX_EXPONENT 22
#define AFC_DECIMAL_ROUND_BIAS ((double) ((1ULL << 51) + (1ULL << 52)))
#define AFC_DECIMAL_MAX_SAFE_INT 9.2e18
#define AFC_DECIMAL_MAX_SAFE_INT_BITS UINT64CONST(0x43DFEB3DD0676600)
#define AFC_DECIMAL_MIN_MAGNITUDE_BITS UINT64CONST(0x3C22725DD1D243AC)

static const double afc_decimal_f10[AFC_DECIMAL_MAX_EXPONENT + 1] = {
	1e0,  1e1,	1e2,  1e3,	1e4,  1e5,	1e6,  1e7,	1e8,  1e9,	1e10, 1e11,
	1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22
};

static const double afc_decimal_f10_inv[AFC_DECIMAL_MAX_EXPONENT + 1] = {
	1.0,		  0.1,			 0.01,			 0.001,			  0.0001,
	0.00001,	  0.000001,		 0.0000001,		 0.00000001,	  0.000000001,
	0.0000000001, 0.00000000001, 0.000000000001, 0.0000000000001, 0.00000000000001,
	1e-15,		  1e-16,		 1e-17,			 1e-18,			  1e-19,
	1e-20,		  1e-21,		 1e-22
};

/* the direction of the rounding error depends on the decimal exponent when we miss the
 * encode-decode round trip by one ULP */
static const int8 afc_decimal_corr_sign[AFC_DECIMAL_MAX_EXPONENT + 1] = {
	+1, +1, +1, +1, +1, +1, -1, -1, +1, +1, +1, -1, -1, +1, -1, +1, -1, +1, +1, -1, -1, -1, +1
};

static inline int64
afc_decimal_round(double n)
{
	return (int64) (n + AFC_DECIMAL_ROUND_BIAS) - (int64) AFC_DECIMAL_ROUND_BIAS;
}

/*
 * negative zero, an infinity or a NaN, and a magnitude at or above 9.2e18
 * (AFC_DECIMAL_MAX_SAFE_INT_BITS) or below 0.5e-18 (AFC_DECIMAL_MIN_MAGNITUDE_BITS)
 */
static inline bool
afc_decimal_special_double(uint64 b)
{
	uint64 ab = afc_double_bits_magnitude(b);

	return (b != 0) & ((b == 0x8000000000000000ULL) | (ab >= AFC_DECIMAL_MAX_SAFE_INT_BITS) |
					   (ab < AFC_DECIMAL_MIN_MAGNITUDE_BITS));
}

/*
 * double decimal encoding with the (e,f) parameter
 */
static inline bool
afc_decimal_encode_double(uint64 value_bits, int e, int f, int64 *enc)
{
	double v = bits_get_double(value_bits);
	double product = v * (double) afc_decimal_f10[e] * afc_decimal_f10_inv[f];

	if (!(fabs(product) < AFC_DECIMAL_MAX_SAFE_INT))
	{
		return false;
	}
	*enc = afc_decimal_round(product);
	return true;
}

/*
 * double decimal decoding with the (e,f) parameter
 */
static inline uint64
afc_decimal_decode_bits_double(int64 enc, int e, int f)
{
	double dec = (double) enc * (double) afc_decimal_f10[f] * afc_decimal_f10_inv[e];
	uint64 bits;
	memcpy(&bits, &dec, sizeof(bits));
	return bits;
}

/*
 * k is a multiple of 10^t when k * inv5[t] (mod 2^64) <= max5[t] and the low t bits of k are zero;
 * inv5[t] is the inverse of 5^t modulo 2^64 and max5[t] is (2^64 - 1) / 5^t.
 * The quotient k / 10^t is then (k * inv5[t]) >> t.
 */

/*
 * this is used in the test for trailing decimal zeros where we decompose the
 * power of 10 to 2^t * 5^t. this table is used in the 5^t testing because
 *
 *  if  `x * afc_ef_inv5[t] <= afc_ef_max5[t]` then x is divisible by 5^t
 */
static const uint64 afc_ef_inv5[AFC_DECIMAL_MAX_D + 1] = {
	1ULL,
	14757395258967641293ULL,
	10330176681277348905ULL,
	2066035336255469781ULL,
	15170602326218735249ULL,
	6723469279985657373ULL,
	8723391485480952121ULL,
	16502073556063831717ULL,
	14368461155438497313ULL,
	10252389860571520109ULL,
	5739826786856214345ULL,
	1147965357371242869ULL,
	3918941886216158897ULL,
	11851834821468962749ULL,
	6059715779035702873ULL,
};

static const uint64 afc_ef_max5[AFC_DECIMAL_MAX_D + 1] = {
	18446744073709551615ULL, 3689348814741910323ULL, 737869762948382064ULL, 147573952589676412ULL,
	29514790517935282ULL,	 5902958103587056ULL,	 1180591620717411ULL,	236118324143482ULL,
	47223664828696ULL,		 9444732965739ULL,		 1888946593147ULL,		377789318629ULL,
	75557863725ULL,			 15111572745ULL,		 3022314549ULL,
};

static inline uint64
afc_divisible_by_pow10(uint64 k, int power)
{
	return (uint64) ((k * afc_ef_inv5[power] <= afc_ef_max5[power]) &
					 ((k & ((UINT64CONST(1) << power) - 1)) == 0));
}

/*
 * the trailing decimal zeros of `k`, in four rounds over 8, 4, 2 and 1.
 * it can test up to 15 trailing decimal zeroes
 */
static inline int
afc_tz10(uint64 k)
{
	int t = 0;

	for (int j = 8; j >= 1; j /= 2)
	{
		uint64 div = afc_divisible_by_pow10(k, j);
		uint64 mask = 0 - div;

		k = (k & ~mask) | (((k * afc_ef_inv5[j]) >> j) & mask);
		t += (int) (div * (uint64) j);
	}
	return t;
}

#define AFC_DECIMAL_EXACT 0
#define AFC_DECIMAL_MISS 1
#define AFC_DECIMAL_FILLER 2

/* clang-format off */

#define AFC_FLOAT 0
#define AFC_DECIMAL_SPECIAL afc_decimal_special_double
#define AFC_DECIMAL_TO_DOUBLE bits_get_double
#define AFC_DECIMAL_FROM_DOUBLE double_get_bits
#define AFC_DECIMAL_LIMIT AFC_DECIMAL_MAX_SAFE_INT
#include "afc_decimal_impl.h"

/* clang-format on */

static inline bool
afc_decimal_round_trip_double(const uint64 *restrict vals, uint32 n, int row, int64 *restrict enc,
							  uint64 *restrict dec_bits, uint8 *restrict kind, int64 *emin_out,
							  int64 *emax_out)
{
	int e = afc_ef_array[row].e;
	int f = afc_ef_array[row].f;

	return afc_decimal_round_trip_uint64(vals,
										 n,
										 (double) afc_decimal_f10[e],
										 afc_decimal_f10_inv[f],
										 (double) afc_decimal_f10[f],
										 afc_decimal_f10_inv[e],
										 enc,
										 dec_bits,
										 kind,
										 emin_out,
										 emax_out);
}

static inline uint16
afc_decimal_corrections_double(const uint64 *restrict vals, uint32 n, int row,
							   const uint64 *restrict dec_bits, const uint8 *restrict kind,
							   int64 base, uint8 *restrict correction_pos,
							   uint64 *restrict corrections, uint8 *W_c_out)
{
	int e = afc_ef_array[row].e;
	int f = afc_ef_array[row].f;

	return afc_decimal_corrections_uint64(vals,
										  n,
										  0 - (uint64) (afc_decimal_corr_sign[e] < 0),
										  dec_bits,
										  kind,
										  afc_decimal_decode_bits_double(base, e, f),
										  correction_pos,
										  corrections,
										  W_c_out);
}

static inline size_t
afc_decimal_corr_section_bytes(uint16 m, uint8 W_pd, uint8 W_c)
{
	if (m == 0)
	{
		return 0;
	}
	return 1 + fl_result_bytes(m, W_pd, FL_ELEM_W8) + fl_result_bytes(m, W_c, afc_fl_tier_for(W_c));
}

static inline size_t
afc_decimal_corr_section_write(uint8 *dest, uint16 m, const uint8 *correction_pos,
							   const uint64 *corrections, uint8 W_pd, uint8 W_c)
{
	uint8 position_deltas[AFC_FIXED_BLOCK_MAX_COUNT];
	uint8 position_deltas_stage[AFC_FIXED_BLOCK_MAX_COUNT + AFC_FL_MAX_ALIGNMENT];
	uint8 corrections_stage[2048 + AFC_FL_MAX_ALIGNMENT];
	fl_elem_width_t T = afc_fl_tier_for(W_c);
	size_t at = 0;

	Assert(m >= 1 && m <= AFC_FIXED_BLOCK_MAX_COUNT);
	for (uint16 j = 0; j < m; j++)
	{
		position_deltas[j] = (uint8) (correction_pos[j] - (j == 0 ? 0 : correction_pos[j - 1]));
	}
	for (uint32 j = (uint32) m; j < fl_input_count(m, FL_ELEM_W8); j++)
	{
		position_deltas[j] = 0;
	}
	memset(position_deltas_stage, 0, sizeof(position_deltas_stage));
	size_t position_deltas_bytes =
		fl_pack(position_deltas, position_deltas_stage, m, W_pd, FL_ELEM_W8);
	memcpy(dest + at, position_deltas_stage, position_deltas_bytes);
	at += position_deltas_bytes;

	dest[at++] = W_c;
	size_t corrections_bytes = 0;

	uint8 *cstage = (uint8 *) (((uintptr_t) corrections_stage + (AFC_FL_MAX_ALIGNMENT - 1)) &
							   ~(uintptr_t) (AFC_FL_MAX_ALIGNMENT - 1));

	memset(corrections_stage, 0, sizeof(corrections_stage));
	corrections_bytes = afc_pack_u64(corrections, m, W_c, T, cstage);
	memcpy(dest + at, cstage, corrections_bytes);
	return at + corrections_bytes;
}

static inline uint64
afc_decimal_corr_decode_double(uint64 dec_bits, uint64 c, int e)
{
	uint64 d = cm_zigzag_decode_uint64(c + 1);

	if (afc_decimal_corr_sign[e] < 0)
	{
		d = 0 - d;
	}
	return dec_bits + d;
}

/*
 * the float32 functions. the float `x` decimal encoding and decoding works and results `d`
 * decimal places when 0 <= d <= 10 and k = round(x * 10^d) < 2^31 and x = k * 10^-d.
 */
#define AFC_DECIMAL_FLOAT_MAX_D 10
#define AFC_DECIMAL_FLOAT_LIMIT 2147483648.0
#define AFC_DECIMAL_FLOAT_ALWAYS_EXACT_LIMIT 21474836.48
#define AFC_DECIMAL_FLOAT_FRACTIONAL_LIMIT 8388608.0
#define AFC_DECIMAL_FLOAT_INTEGER_EXPONENT (FLT_MANT_DIG - 1)
#define AFC_DECIMAL_FLOAT_LIMIT_EXPONENT 31

static inline bool
afc_decimal_special_float(uint32 b)
{
	return (b == 0x80000000U) | ((b & 0x7F800000U) == 0x7F800000U);
}

static inline bool
afc_decimal_encode_float(uint32 value_bits, int d, int64 *enc)
{
	double product = (double) bits_get_float(value_bits) * (double) afc_decimal_f10[d];

	if (!(fabs(product) < AFC_DECIMAL_FLOAT_LIMIT))
	{
		return false;
	}
	*enc = afc_decimal_round(product);
	return true;
}

static inline uint32
afc_decimal_decode_bits_float(int64 enc, int d)
{
	return float_get_bits((float) ((double) enc * afc_decimal_f10_inv[d]));
}

/* clang-format off */

#define AFC_FLOAT 1
#define AFC_DECIMAL_SPECIAL afc_decimal_special_float
#define AFC_DECIMAL_TO_DOUBLE(bits) ((double) bits_get_float(bits))
#define AFC_DECIMAL_FROM_DOUBLE(d) float_get_bits((float) (d))
#define AFC_DECIMAL_LIMIT AFC_DECIMAL_FLOAT_LIMIT
#include "afc_decimal_impl.h"

/* clang-format on */

static inline bool
afc_decimal_round_trip_float(const uint32 *restrict vals, uint32 n, int d, int64 *restrict enc,
							 uint32 *restrict dec_bits, uint8 *restrict kind, int64 *emin_out,
							 int64 *emax_out)
{
	return afc_decimal_round_trip_uint32(vals,
										 n,
										 (double) afc_decimal_f10[d],
										 1.0,
										 1.0,
										 afc_decimal_f10_inv[d],
										 enc,
										 dec_bits,
										 kind,
										 emin_out,
										 emax_out);
}

static inline uint16
afc_decimal_corrections_float(const uint32 *restrict vals, uint32 n, int d,
							  const uint32 *restrict dec_bits, const uint8 *restrict kind,
							  int64 base, uint8 *restrict correction_pos,
							  uint64 *restrict corrections, uint8 *W_c_out)
{
	return afc_decimal_corrections_uint32(vals,
										  n,
										  0,
										  dec_bits,
										  kind,
										  afc_decimal_decode_bits_float(base, d),
										  correction_pos,
										  corrections,
										  W_c_out);
}

static inline uint32
afc_decimal_corr_decode_float(uint32 dec_bits, uint64 c)
{
	return dec_bits + cm_zigzag_decode_uint32((uint32) c + 1);
}

/* clang-format off */

/*
 * for each binary exponent from 22 down to -11: the most decimal places d
 * at which x * 10^d stays below 2^23
 */
static const int8 afc_decimal_fractional_row_by_exponent_float[34] = {
	0, 0, 0, 0, 1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4,
	5, 5, 5, 6, 6, 6, 6, 7, 7, 7, 8, 8, 8, 9, 9, 9, 9
};

static const int8 afc_decimal_always_exact_row_by_exponent_float[32] = {
	1, 1, 2, 2, 2, 2, 3, 3, 3, 4, 4, 4, 5, 5, 5, 5,
	6, 6, 6, 7, 7, 7, 8, 8, 8, 8, 9, 9, 9, 10, 10, 10
};
/* clang-format on */

static inline int
afc_decimal_fractional_row_float(uint32 value)
{
	int exponent = afc_float_bits_exponent(value);
	int index = AFC_DECIMAL_FLOAT_INTEGER_EXPONENT - 1 - exponent;
	int entries = (int) (sizeof(afc_decimal_fractional_row_by_exponent_float) /
						 sizeof(afc_decimal_fractional_row_by_exponent_float[0]));
	double x = (double) bits_get_float(afc_float_bits_magnitude(value));
	int fractional_row;

	if (exponent >= AFC_DECIMAL_FLOAT_INTEGER_EXPONENT)
	{
		return -1;
	}
	fractional_row = index >= entries ? 10 : afc_decimal_fractional_row_by_exponent_float[index];
	fractional_row += (fractional_row < 10) & (x * (double) afc_decimal_f10[fractional_row + 1] <
											   AFC_DECIMAL_FLOAT_FRACTIONAL_LIMIT);
	return fractional_row;
}

static inline int
afc_decimal_always_exact_row_float(uint32 value)
{
	int exponent = afc_float_bits_exponent(value);
	int index = AFC_DECIMAL_FLOAT_INTEGER_EXPONENT - 1 - exponent;
	int entries = (int) (sizeof(afc_decimal_always_exact_row_by_exponent_float) /
						 sizeof(afc_decimal_always_exact_row_by_exponent_float[0]));
	double x = (double) bits_get_float(afc_float_bits_magnitude(value));
	int always_exact_row;

	if (index >= entries || exponent >= AFC_DECIMAL_FLOAT_LIMIT_EXPONENT)
	{
		return 11;
	}
	always_exact_row = index < 0 ? 0 : afc_decimal_always_exact_row_by_exponent_float[index];
	always_exact_row +=
		x * (double) afc_decimal_f10[always_exact_row] < AFC_DECIMAL_FLOAT_ALWAYS_EXACT_LIMIT;
	return always_exact_row;
}
