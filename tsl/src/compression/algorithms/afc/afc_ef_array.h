/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

#pragma once

#include <postgres.h>

#define AFC_EF_ARRAY_ROWS 240
#define AFC_EF_EXPONENTS 23
#define AFC_DECIMAL_MAX_D 14

typedef struct AFCEfRow
{
	/* redundant value, the same as its position in the afc_ef_array */
	uint8 id;

	/* where to jump on a near miss closer to zero */
	uint8 jump_near_below;

	/* where to jump on a near miss on the other side of zero */
	uint8 jump_near_above;

	/* where to jump on a farm miss if the value is less than kmax */
	uint8 jump_far;

	/* threshold for the far jumps */
	int64 kmax;

	/* the (e,f) parameters */
	uint8 e;
	uint8 f;
} AFCEfRow;

/*
 * the jump table used for the double (e,f) param search. the rows are
 * ordered based on the probability measured in the test corpus.
 */
extern const AFCEfRow afc_ef_array[AFC_EF_ARRAY_ROWS];

/*
 * sometimes the exact match can be tightened, because there could be more than one
 * that roundtrip exactly, but some have extra trailing decimal zeros which can be reduced.
 * the `afc_ef_exact_row` array holds the row positions to jump to and has two dimensions:
 *
 * - the `e` scaling factor
 * - the `p` fractional decimal digits of the original value (before scaling)
 *
 * based on these two we store a `row` position that is a tight match for the value
 * if exists, or -1 if not
 */
extern const int16 afc_ef_exact_row[AFC_EF_EXPONENTS][AFC_DECIMAL_MAX_D + 1];

/*
 * the row position of (0,0) which is used as the start position for the
 * search when the value is too large to hold at least two fractional digits
 */
#define AFC_EF_ROW_ZERO_EXPONENTS 13

/*
 * we start the walk at exponent 14 whenever we can. the double for 10^-14 is almost exact,
 * about 18 times closer than for any other exponent, so most values decode back exactly at
 * exponent 14. extra decimal places cost nothing at the start, because tightening removes them.
 *
 * the size of the integer limits the start. at exponent 14 with d fractional digits a value
 * becomes the integer value * 10^d, and we trust this integer only while it stays small.
 * `afc_ef_start_limit[d]` holds the largest value that may start with d fractional digits.
 * larger values start with fewer digits. values with fewer than two digits start at the
 * (0,0) row.
 */
extern const double afc_ef_start_limit[AFC_DECIMAL_MAX_D + 1];

/*
 * the limit for zero fractional digits lies between 2^20 and 2^21. each extra digit halves the
 * limit, up to 12 digits, so the limit for d digits lies between 2^(20 - d) and 2^(21 - d).
 * a value with the binary exponent E can therefore start with 20 - E digits or one fewer.
 */
#define AFC_EF_START_LIMIT_LOG2 20
