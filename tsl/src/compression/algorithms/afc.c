/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

#include <string.h>
#include "afc.h"
#include "afc/afc_analyze.h"
#include "afc/afc_blocks.h"
#include "afc/afc_decimal.h"
#include "afc/afc_ef_array.h"
#include "afc/afc_internal.h"
#include "afc/afc_utils.h"
#include "compression/algorithms/common/dict.h"
#include "compression/algorithms/common/validity.h"
#include "compression/algorithms/fastlanes/fastlanes.h"
#include "compression/arrow_c_data_interface.h"
#include "compression/compression.h"

#define AFC_NULL_BITMAP_BYTES_MAX ((GLOBAL_MAX_ROWS_PER_COMPRESSION + 7) / 8)

typedef enum AFCOpMode
{
	AFC_OP_MODE_NORMAL = 0,
	AFC_OP_MODE_RLE = 1,
} AFCOpMode;

typedef struct AFCCompressorImpl
{
	AFCOpMode op_mode;
	bool float32;
	uint16 n_valid_elements;

	AFCBlockBuffer input_buffer;
	uint16 n_buffered;

	AFCAnalyzeResult analyze_result;

	uint16 n_rle_elements;
	uint64 rle_base;

	uint16 n_nulls;
	uint64 *null_bitmap;

	uint16 n_blocks;
	AFCBlock *first_block;
	AFCBlock *last_block;
} AFCCompressorImpl;

typedef struct AFCCompressor
{
	Compressor base;
	AFCCompressorImpl *impl;
} AFCCompressor;

static inline void afc_mark_null(AFCCompressorImpl *impl);

static inline void
afc_check_row_cap(const AFCCompressorImpl *impl)
{
	uint32 pos = (uint32) impl->n_valid_elements + impl->n_nulls;
	Ensure(pos < GLOBAL_MAX_ROWS_PER_COMPRESSION, "batch exceeds the compression row cap");
}

static void
afc_compressor_free_impl(AFCCompressorImpl **implptr)
{
	Assert(implptr != NULL);
	AFCCompressorImpl *impl = *implptr;
	Assert(impl != NULL);
	if (impl->null_bitmap != NULL)
	{
		pfree(impl->null_bitmap);
	}
	afc_free_blocks(impl->first_block);
	pfree(impl);
	*implptr = NULL;
}

static inline void
afc_add_block(AFCCompressorImpl *impl, AFCBlock *block)
{
	if (impl->first_block == NULL)
	{
		impl->first_block = block;
		impl->last_block = block;
	}
	else
	{
		impl->last_block->next = block;
		impl->last_block = block;
	}
	impl->n_blocks++;
}

static void *
afc_compressor_assemble(AFCCompressorImpl *impl)
{
	Assert(impl != NULL);
	size_t total_elements = impl->n_valid_elements + impl->n_nulls;
	size_t nulls_size_cap = impl->n_nulls > 0 ? cm_validity_size_cap(total_elements) : 0;
	size_t block_size = afc_total_block_size(impl->first_block);
	uint8 *compressed = (uint8 *) palloc(sizeof(AFCCompressed) + block_size + nulls_size_cap);
	AFCCompressed *afc_compressed = (AFCCompressed *) compressed;

	afc_compressed->compression_algorithm = COMPRESSION_ALGORITHM_AFC;
	afc_compressed->flags = AFC_FLAG_NULL_RAW | (impl->float32 ? AFC_FLAG_FLOAT32 : 0);
	afc_compressed->valid_count = impl->n_valid_elements;
	afc_compressed->null_count = impl->n_nulls;
	afc_compressed->num_blocks = impl->n_blocks;

	uint8 *cursor = afc_compressed->values;
	size_t nulls_size = 0;

	if (nulls_size_cap > 0)
	{
		if ((total_elements & 63) != 0)
		{
			impl->null_bitmap[(total_elements - 1) / 64] &= ((1ULL << (total_elements & 63)) - 1);
		}

		CmValidityFlags flags = cm_validity_bitmap_encode(impl->null_bitmap,
														  total_elements,
														  impl->n_nulls,
														  cursor,
														  &nulls_size);

		Assert(nulls_size > 0);
		Assert(nulls_size < nulls_size_cap);
		afc_compressed->flags |= flags;
		cursor += nulls_size;
	}

	SET_VARSIZE(&afc_compressed->vl_len_, sizeof(AFCCompressed) + nulls_size + block_size);

	if (impl->n_valid_elements > 0)
	{
		bool serialized = afc_serialize_blocks(impl->first_block, cursor, block_size);
		CheckCompressedData(serialized == true);
	}
	return compressed;
}

static inline void
afc_store_raw_body_double(uint8 *body, const uint64 *buf, uint32 n, bool narrow)
{
	if (narrow)
	{
		afc_store_le32_narrowed(body, buf, n);
	}
	else
	{
		cm_store_le64_words(body, buf, (size_t) n * sizeof(uint64));
	}
}

static inline void
afc_store_raw_body_float(uint8 *body, const uint32 *buf, uint32 n, bool narrow)
{
	(void) narrow;
	afc_store_le32_words(body, buf, n);
}

/* need to disable clang-format so it doesn't move the
 * headers up to the beginning of the file */
/* clang-format off */

#define AFC_FLOAT 0
#include "afc_impl.h"

#define AFC_FLOAT 1
#include "afc_impl.h"

/* clang-format on */

static inline uint64
afc_datum_get_float8_bits(Datum val)
{
	double d = DatumGetFloat8(val);
	uint64 v;
	memcpy(&v, &d, sizeof(v));
	return v;
}

static inline uint32
afc_datum_get_float4_bits(Datum val)
{
	float f = DatumGetFloat4(val);
	uint32 v;
	memcpy(&v, &f, sizeof(v));
	return v;
}

/* NOLINTBEGIN(bugprone-macro-parentheses) */

#define AFC_COMPRESSOR_APPEND_FN(SUFFIX, TY, DATUM_GET)                                            \
	static void afc_append_##SUFFIX(Compressor *compressor, Datum val)                             \
	{                                                                                              \
		TY v = DATUM_GET(val);                                                                     \
		AFCCompressor *ci = (AFCCompressor *) compressor;                                          \
		if (ci->impl == NULL)                                                                      \
		{                                                                                          \
			ci->impl = afc_compressor_impl_alloc_##TY();                                           \
		}                                                                                          \
		afc_check_row_cap(ci->impl);                                                               \
		++(ci->impl->n_valid_elements);                                                            \
		switch (ci->impl->op_mode)                                                                 \
		{                                                                                          \
			case AFC_OP_MODE_NORMAL:                                                               \
				afc_append_val_##TY(ci->impl, v);                                                  \
				break;                                                                             \
			default:                                                                               \
				afc_append_rle_val_##TY(ci->impl, v);                                              \
				break;                                                                             \
		}                                                                                          \
	}

#define AFC_COMPRESSOR_APPEND_NULL_FN(SUFFIX, TY)                                                  \
	static void afc_append_null_##SUFFIX(Compressor *compressor)                                   \
	{                                                                                              \
		AFCCompressor *ci = (AFCCompressor *) compressor;                                          \
		if (ci->impl == NULL)                                                                      \
		{                                                                                          \
			ci->impl = afc_compressor_impl_alloc_##TY();                                           \
		}                                                                                          \
		afc_mark_null(ci->impl);                                                                   \
	}

#define AFC_COMPRESSOR_FINISH_RESET_FN(SUFFIX, TY)                                                 \
	static void *afc_finish_and_reset_##SUFFIX(Compressor *compressor)                             \
	{                                                                                              \
		AFCCompressor *ci = (AFCCompressor *) compressor;                                          \
		if (ci == NULL || ci->impl == NULL)                                                        \
		{                                                                                          \
			return NULL;                                                                           \
		}                                                                                          \
		if (ci->impl->n_valid_elements == 0)                                                       \
		{                                                                                          \
			afc_compressor_free_impl(&ci->impl);                                                   \
			return NULL;                                                                           \
		}                                                                                          \
		if (ci->impl->op_mode == AFC_OP_MODE_NORMAL)                                               \
		{                                                                                          \
			afc_encode_block_##TY(ci->impl);                                                       \
		}                                                                                          \
		else                                                                                       \
		{                                                                                          \
			afc_encode_rle_block_##TY(ci->impl);                                                   \
		}                                                                                          \
		void *result = afc_compressor_assemble(ci->impl);                                          \
		afc_compressor_free_impl(&ci->impl);                                                       \
		return result;                                                                             \
	}

#define AFC_COMPRESSOR_STRUCT_DEF(SUFFIX)                                                          \
	const Compressor afc_compressor_##SUFFIX = {                                                   \
		.append_val = afc_append_##SUFFIX,                                                         \
		.append_null = afc_append_null_##SUFFIX,                                                   \
		.is_full = NULL,                                                                           \
		.finish = afc_finish_and_reset_##SUFFIX,                                                   \
	};

#define AFC_COMPRESSOR_STRUCT(SUFFIX, TY, DATUM_GET)                                               \
	AFC_COMPRESSOR_APPEND_FN(SUFFIX, TY, DATUM_GET)                                                \
	AFC_COMPRESSOR_APPEND_NULL_FN(SUFFIX, TY)                                                      \
	AFC_COMPRESSOR_FINISH_RESET_FN(SUFFIX, TY)                                                     \
	AFC_COMPRESSOR_STRUCT_DEF(SUFFIX)

AFC_COMPRESSOR_STRUCT(double, uint64, afc_datum_get_float8_bits)
AFC_COMPRESSOR_STRUCT(float, uint32, afc_datum_get_float4_bits)
#undef AFC_COMPRESSOR_STRUCT
#undef AFC_COMPRESSOR_APPEND_FN
#undef AFC_COMPRESSOR_FINISH_RESET_FN
#undef AFC_COMPRESSOR_STRUCT_DEF

/* NOLINTEND(bugprone-macro-parentheses) */

extern Compressor *
afc_compressor_for_type(Oid element_type)
{
	AFCCompressor *compressor = palloc(sizeof(*compressor));
	switch (element_type)
	{
		case FLOAT8OID:
			*compressor = (AFCCompressor){ .base = afc_compressor_double };
			break;
		case FLOAT4OID:
			*compressor = (AFCCompressor){ .base = afc_compressor_float };
			break;
		default:
			elog(ERROR, "invalid type for ww compressor \"%s\"", format_type_be(element_type));
	};

	return &compressor->base;
}

static inline void
afc_mark_null(AFCCompressorImpl *impl)
{
	afc_check_row_cap(impl);
	uint32 pos = (uint32) impl->n_valid_elements + impl->n_nulls;

	if (impl->null_bitmap == NULL)
	{
		impl->null_bitmap = palloc(AFC_NULL_BITMAP_BYTES_MAX);
		memset(impl->null_bitmap, 0xFF, AFC_NULL_BITMAP_BYTES_MAX);
	}

	arrow_set_row_validity(impl->null_bitmap, pos, false);
	++impl->n_nulls;
}

bool
afc_compressed_has_nulls(const CompressedDataHeader *header)
{
	const AFCCompressed *c = (const AFCCompressed *) header;
	return c->null_count > 0;
}

Datum
tsl_afc_compressor_append(PG_FUNCTION_ARGS)
{
	MemoryContext old_context;
	MemoryContext agg_context;
	AFCCompressor *compressor = (AFCCompressor *) (PG_ARGISNULL(0) ? NULL : PG_GETARG_POINTER(0));

	if (!AggCheckCallContext(fcinfo, &agg_context))
	{
		elog(ERROR, "tsl_afc_compressor_append called in non-aggregate context");
	}

	old_context = MemoryContextSwitchTo(agg_context);

	if (compressor == NULL)
	{
		compressor =
			(AFCCompressor *) afc_compressor_for_type(get_fn_expr_argtype(fcinfo->flinfo, 1));
	}

	if (PG_ARGISNULL(1))
	{
		compressor->base.append_null(&compressor->base);
	}
	else
	{
		compressor->base.append_val(&compressor->base, PG_GETARG_DATUM(1));
	}

	MemoryContextSwitchTo(old_context);
	PG_RETURN_POINTER(compressor);
}

Datum
tsl_afc_compressor_finish(PG_FUNCTION_ARGS)
{
	AFCCompressor *compressor = PG_ARGISNULL(0) ? NULL : (AFCCompressor *) PG_GETARG_POINTER(0);
	void *compressed;
	if (compressor == NULL)
	{
		PG_RETURN_NULL();
	}

	compressed = compressor->base.finish(&compressor->base);
	if (compressed == NULL)
	{
		PG_RETURN_NULL();
	}
	PG_RETURN_POINTER(compressed);
}
