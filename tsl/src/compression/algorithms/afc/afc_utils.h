/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

#include <postgres.h>

#include <float.h>

#include "afc_internal.h"
#include "compression/algorithms/common/utils.h"
#include "compression/algorithms/fastlanes/fastlanes.h"
#include "compression/algorithms/fastlanes/fastlanes_types.h"
#include "compression/algorithms/float_utils.h"

static inline uint8
afc_high_bytes_needed(uint64 w, uint8 width)
{
	return w == 0 ? 0 : (uint8) (width - pg_rightmost_one_pos64(w) / 8);
}

static inline void
afc_store_high(uint8 *dst, uint64 w, uint8 width, uint8 n)
{
	for (uint8 i = 0; i < n; i++)
	{
		dst[i] = (uint8) (w >> (8 * (width - n + i)));
	}
}

static inline uint64
afc_read_high(const uint8 *src, uint8 width, uint8 n)
{
	uint64 w = 0;

	for (uint8 i = 0; i < n; i++)
	{
		w |= (uint64) src[i] << (8 * (width - n + i));
	}
	return w;
}

static inline fl_elem_width_t
afc_fl_tier_for(uint8 w)
{
	return w <= 8 ? FL_ELEM_W8 : w <= 16 ? FL_ELEM_W16 : w <= 32 ? FL_ELEM_W32 : FL_ELEM_W64;
}

static inline uint64
afc_double_bits_magnitude(uint64 bits)
{
	return bits & ~(UINT64CONST(1) << 63);
}

static inline uint32
afc_float_bits_magnitude(uint32 bits)
{
	return bits & ~((uint32) 1 << 31);
}

static inline uint64
afc_double_bits_exponent_field(uint64 bits)
{
	return (bits >> 52) & 0x7FF;
}

static inline uint32
afc_float_bits_exponent_field(uint32 bits)
{
	return (bits >> 23) & 0xFF;
}

static inline int
afc_double_bits_exponent(uint64 bits)
{
	return (int) afc_double_bits_exponent_field(bits) - (DBL_MAX_EXP - 1);
}

static inline int
afc_float_bits_exponent(uint32 bits)
{
	return (int) afc_float_bits_exponent_field(bits) - (FLT_MAX_EXP - 1);
}

static inline bool
afc_double_bits_narrow_to_float(uint64 b)
{
	uint64 m = b & 0xFFFFFFFFFFFFFULL;
	int64 e = (int64) afc_double_bits_exponent_field(b);
	int64 need = 926 - e;

	need = need < 29 ? 29 : need;
	need = need > 52 ? 52 : need;

	uint64 in_range = (e >= 874) & (e <= 1150);
	uint64 bits_ok = (m << (64 - need)) == 0;
	uint64 is_zero = (b << 1) == 0;
	uint64 is_inf = (e == 0x7FF) & (m == 0);
	uint64 nan_ok = (e == 0x7FF) & (m != 0) & ((m & 0x1FFFFFFF) == 0) & ((m >> 51) & 1);

	return is_zero | (in_range & bits_ok) | is_inf | nan_ok;
}

static inline uint32
afc_double_bits_to_float_bits(uint64 bits)
{
	double d;
	float f;
	uint32 out;

	memcpy(&d, &bits, sizeof(d));
	f = (float) d;
	memcpy(&out, &f, sizeof(out));
	return out;
}

static inline uint64
afc_float_bits_to_double_bits(uint32 bits)
{
	float f;
	double d;
	uint64 out;

	memcpy(&f, &bits, sizeof(f));
	d = (double) f;
	memcpy(&out, &d, sizeof(out));
	return out;
}

static inline uint64
afc_rd_word_double(uint64 value, bool narrow)
{
	return narrow ? (uint64) afc_double_bits_to_float_bits(value) : value;
}

static inline uint64
afc_rd_word_float(uint32 value, bool narrow)
{
	(void) narrow;
	return value;
}

static inline void
afc_load_le64_words(uint64 *dst, const uint8 *src, size_t nbytes)
{
#ifndef WORDS_BIGENDIAN
	memcpy(dst, src, nbytes);
#else
	for (size_t off = 0; off < nbytes; off += 8)
	{
		dst[off / 8] = cm_load_le64(src + off);
	}
#endif
}

static inline void
afc_store_le32_narrowed(uint8 *dst, const uint64 *src, uint32 n)
{
#ifndef WORDS_BIGENDIAN
	for (uint32 i = 0; i < n; ++i)
	{
		uint32 bits = afc_double_bits_to_float_bits(src[i]);

		memcpy(dst + (size_t) i * sizeof(uint32), &bits, sizeof(bits));
	}
#else
	for (uint32 i = 0; i < n; ++i)
	{
		cm_store_le32(dst + (size_t) i * sizeof(uint32), afc_double_bits_to_float_bits(src[i]));
	}
#endif
}

static inline void
afc_store_le32_words(uint8 *dst, const uint32 *src, uint32 n)
{
#ifndef WORDS_BIGENDIAN
	memcpy(dst, src, (size_t) n * sizeof(uint32));
#else
	for (uint32 i = 0; i < n; ++i)
	{
		cm_store_le32(dst + (size_t) i * sizeof(uint32), src[i]);
	}
#endif
}

static inline void
afc_load_le32_words(uint32 *dst, const uint8 *src, uint32 n)
{
#ifndef WORDS_BIGENDIAN
	memcpy(dst, src, (size_t) n * sizeof(uint32));
#else
	for (uint32 i = 0; i < n; ++i)
	{
		dst[i] = cm_load_le32(src + (size_t) i * sizeof(uint32));
	}
#endif
}

#define AFC_PACK_STAGED(TY)                                                                        \
	do                                                                                             \
	{                                                                                              \
		TY tmp[AFC_FIXED_BLOCK_MAX_COUNT];                                                         \
		for (uint32 i = 0; i < staged; i++)                                                        \
		{                                                                                          \
			tmp[i] = (TY) (i < n ? src[i] : 0);                                                    \
		}                                                                                          \
		return fl_pack(tmp, dst, n, W, T);                                                         \
	} while (0)

static inline size_t
afc_pack_u64(const uint64 *src, uint32 n, uint8 W, fl_elem_width_t T, uint8 *dst)
{
	uint32 staged = fl_input_count(n, T);

	Assert(staged <= AFC_FIXED_BLOCK_MAX_COUNT);
	switch (T)
	{
		case FL_ELEM_W8:
			AFC_PACK_STAGED(uint8);
		case FL_ELEM_W16:
			AFC_PACK_STAGED(uint16);
		case FL_ELEM_W32:
			AFC_PACK_STAGED(uint32);
		default:
			AFC_PACK_STAGED(uint64);
	}
}
#undef AFC_PACK_STAGED

#define AFC_UNPACK_WIDEN(TY)                                                                       \
	do                                                                                             \
	{                                                                                              \
		TY tmp[AFC_FIXED_BLOCK_MAX_COUNT];                                                         \
		fl_unpack(packed, tmp, n, W, T);                                                           \
		for (uint32 i = 0; i < n; i++)                                                             \
		{                                                                                          \
			dst[i] = tmp[i];                                                                       \
		}                                                                                          \
	} while (0)

static inline void
afc_unpack_u64(const uint8 *packed, uint32 n, uint8 W, fl_elem_width_t T, uint64 *dst)
{
	Assert(fl_input_count(n, T) <= AFC_FIXED_BLOCK_MAX_COUNT);
	switch (T)
	{
		case FL_ELEM_W8:
			AFC_UNPACK_WIDEN(uint8);
			break;
		case FL_ELEM_W16:
			AFC_UNPACK_WIDEN(uint16);
			break;
		case FL_ELEM_W32:
			AFC_UNPACK_WIDEN(uint32);
			break;
		default:
			fl_unpack(packed, dst, n, W, T);
			break;
	}
}
#undef AFC_UNPACK_WIDEN
