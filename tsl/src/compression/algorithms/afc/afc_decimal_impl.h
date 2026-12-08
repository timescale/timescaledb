/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

#if !defined(AFC_FLOAT) || !defined(AFC_DECIMAL_SPECIAL) || !defined(AFC_DECIMAL_TO_DOUBLE) ||     \
	!defined(AFC_DECIMAL_FROM_DOUBLE) || !defined(AFC_DECIMAL_LIMIT)
#error "afc_decimal_impl.h requires AFC_FLOAT and the four AFC_DECIMAL_ hooks"
#endif

/*
 * we round trip every value in `vals` at one scale. we multiply the value by `mul_e` and
 * `inv_f` and round the product to the integer `enc[i]`. then we multiply the integer by
 * `mul_f` and `inv_e` and store the bits of the result in `dec_bits[i]`.
 *
 * `kind[i]` tells how the round trip went. it is `AFC_DECIMAL_EXACT` when we get the value's
 * bits back and `AFC_DECIMAL_MISS` when we get other bits. it is `AFC_DECIMAL_FILLER` when the
 * value is special or when the product reaches `AFC_DECIMAL_LIMIT`, because no integer holds
 * such a product.
 *
 * we return true when at least one value encodes. `emin_out` and `emax_out` get the smallest
 * and the largest integer, and the fillers do not count for them.
 */
static inline bool
AFC_TFN(afc_decimal_round_trip_)(const AFC_TY *restrict vals, uint32 n, double mul_e, double inv_f,
								 double mul_f, double inv_e, int64 *restrict enc,
								 AFC_TY *restrict dec_bits, uint8 *restrict kind, int64 *emin_out,
								 int64 *emax_out)
{
	const double limit = AFC_DECIMAL_LIMIT;
	uint64 limit_bits;
	int64 emin = INT64_MAX;
	int64 emax = INT64_MIN;

	memcpy(&limit_bits, &limit, sizeof(limit_bits));
	for (uint32 i = 0; i < n; i++)
	{
		AFC_TY b = vals[i];
		bool special = AFC_DECIMAL_SPECIAL(b);
		double product = AFC_DECIMAL_TO_DOUBLE(b) * mul_e * inv_f;
		uint64 pb;
		uint64 sb;
		double safe;

		memcpy(&pb, &product, sizeof(pb));

		bool encodable = afc_double_bits_magnitude(pb) < limit_bits;

		sb = pb & (0 - (uint64) encodable);
		memcpy(&safe, &sb, sizeof(safe));

		int64 k = afc_decimal_round(safe);
		AFC_TY db = AFC_DECIMAL_FROM_DOUBLE((double) k * mul_f * inv_e);
		bool filler = special | !encodable;
		uint64 fm = 0 - (uint64) filler;
		int64 kmin = (int64) (((uint64) k & ~fm) | ((uint64) INT64_MAX & fm));
		int64 kmax = (int64) (((uint64) k & ~fm) | ((uint64) INT64_MIN & fm));

		enc[i] = k;
		dec_bits[i] = db;
		kind[i] = (uint8) (2 * filler + (!filler & (db != b)));
		emin = kmin < emin ? kmin : emin;
		emax = kmax > emax ? kmax : emax;
	}
	*emin_out = emin;
	*emax_out = emax;
	return emin <= emax;
}

/*
 * we compute a correction for every value that does not round trip exactly. we correct a miss
 * against its own decoded bits in `dec_bits`. a filler has no integer of its own, so the block
 * stores the base as its integer and the decoder writes the decoded base at its position. we
 * correct a filler against this decoded base in `dec_base`. we take the difference of the two
 * bit patterns, zigzag encode it and subtract one. a miss never has a zero difference, so the
 * codes start at 0.
 *
 * the direction of a one ULP miss depends on the exponent. the double path sets `negate` from
 * `afc_decimal_corr_sign`, so the usual miss gets the code 0 at every exponent. the float32
 * path passes 0.
 *
 * we write the position of each corrected value to `correction_pos`, and its code to
 * `corrections` when `corrections` is not NULL. we return the number of corrections.
 * `W_c_out` gets the bit width of the largest code.
 *
 * please read the README.md for more information about the corrections
 */
static inline uint16
AFC_TFN(afc_decimal_corrections_)(const AFC_TY *restrict vals, uint32 n, AFC_TY negate,
								  const AFC_TY *restrict dec_bits, const uint8 *restrict kind,
								  AFC_TY dec_base, uint8 *restrict correction_pos,
								  uint64 *restrict corrections, uint8 *W_c_out)
{
	uint64 code[AFC_FIXED_BLOCK_MAX_COUNT];
	uint64 any = 0;
	uint32 count = 0;
	uint16 m = 0;

	for (uint32 i = 0; i < n; i++)
	{
		AFC_TY miss = 0 - (AFC_TY) (kind[i] == AFC_DECIMAL_MISS);
		AFC_TY decoded = (dec_bits[i] & miss) | (dec_base & ~miss);
		AFC_TY d = ((vals[i] - decoded) ^ negate) - negate;
		uint64 c = (uint64) (AFC_TFN(cm_zigzag_encode_)(d) - 1);

		code[i] = c;
		any |= c & (0 - (uint64) (kind[i] != AFC_DECIMAL_EXACT));
		count += kind[i] != AFC_DECIMAL_EXACT;
	}
	for (uint32 i = 0; i < n && count > 0; i++)
	{
		correction_pos[m] = (uint8) i;
		if (corrections != NULL)
		{
			corrections[m] = code[i];
		}
		m += kind[i] != AFC_DECIMAL_EXACT;
	}
	*W_c_out = cm_bit_width_u64(any);
	return m;
}

#undef AFC_FLOAT
#undef AFC_DECIMAL_SPECIAL
#undef AFC_DECIMAL_TO_DOUBLE
#undef AFC_DECIMAL_FROM_DOUBLE
#undef AFC_DECIMAL_LIMIT
