/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

#include <postgres.h>

#include <executor/tuptable.h>
#include <nodes/bitmapset.h>
#include <utils/builtins.h>
#include <utils/date.h>
#include <utils/datum.h>
#include <utils/timestamp.h>
#include <utils/uuid.h>

#include "compression/arrow_c_data_interface.h"
#include "compression/compression.h"
#include "debug_assert.h"
#include "guc.h"
#include "nodes/columnar_scan/compressed_batch.h"
#include "nodes/columnar_scan/vector_dict.h"
#include "nodes/columnar_scan/vector_predicates.h"
#include "nodes/columnar_scan/vector_quals.h"

/*
 * Create a single-value ArrowArray of an arithmetic type. This is a specialized
 * function because arithmetic types have a particular layout of ArrowArrays.
 */
static ArrowArray *
make_single_value_arrow_arithmetic(Oid arithmetic_type, Datum datum, bool isnull)
{
	struct ArrowWithBuffers
	{
		ArrowArray arrow;
		uint64 arrow_buffers_array_storage[2];
		uint64 validity_buffer[1];
		/* The value buffer has 64-byte padding as required by Arrow. */
		uint64 values_buffer[8];
	};

	struct ArrowWithBuffers *with_buffers = palloc0(sizeof(struct ArrowWithBuffers));
	ArrowArray *arrow = &with_buffers->arrow;
	arrow->length = 1;
	arrow->buffers = (const void **) with_buffers->arrow_buffers_array_storage;
	arrow->n_buffers = 2;
	arrow->buffers[0] = with_buffers->validity_buffer;
	arrow->buffers[1] = with_buffers->values_buffer;

	if (isnull)
	{
		/*
		 * The validity bitmap was initialized to invalid on allocation, and
		 * the Datum might be invalid if the value is null (important on i386
		 * where it might be pass-by-reference), so don't read it.
		 */
		arrow->null_count = 1;
		return arrow;
	}

	arrow_set_row_validity((uint64 *) arrow->buffers[0], 0, true);

#define FOR_TYPE(PGTYPE, CTYPE, FROMDATUM)                                                         \
	case PGTYPE:                                                                                   \
		*((CTYPE *) arrow->buffers[1]) = FROMDATUM(datum);                                         \
		break

	switch (arithmetic_type)
	{
		FOR_TYPE(INT8OID, int64, DatumGetInt64);
		FOR_TYPE(INT4OID, int32, DatumGetInt32);
		FOR_TYPE(INT2OID, int16, DatumGetInt16);
		FOR_TYPE(FLOAT8OID, float8, DatumGetFloat8);
		FOR_TYPE(FLOAT4OID, float4, DatumGetFloat4);
		FOR_TYPE(TIMESTAMPTZOID, TimestampTz, DatumGetTimestampTz);
		FOR_TYPE(TIMESTAMPOID, Timestamp, DatumGetTimestamp);
		FOR_TYPE(DATEOID, DateADT, DatumGetDateADT);
		FOR_TYPE(UUIDOID, pg_uuid_t, *DatumGetUUIDP);
		case BOOLOID:
			arrow_set_row_validity((uint64 *) arrow->buffers[1], 0, DatumGetBool(datum));
			break;
		default:
			elog(ERROR, "unexpected column type '%s'", format_type_be(arithmetic_type));
			pg_unreachable();
	}

#undef FOR_TYPE

	return arrow;
}

/*
 * Create a single-value ArrowArray of text. This is a specialized function
 * because the text ArrowArray has a specialized layout.
 */
static ArrowArray *
make_single_value_arrow_text(Datum datum, bool isnull)
{
	struct ArrowWithBuffers
	{
		ArrowArray arrow;
		uint64 arrow_buffers_array_storage[3];
		uint64 validity_buffer[1];
		uint32 offsets_buffer[2];
		/* The value buffer has 64-byte padding as required by Arrow. */
		uint64 values_buffer[8];
	};

	struct ArrowWithBuffers *with_buffers = palloc0(sizeof(struct ArrowWithBuffers));
	ArrowArray *arrow = &with_buffers->arrow;
	arrow->length = 1;
	arrow->buffers = (const void **) with_buffers->arrow_buffers_array_storage;
	arrow->n_buffers = 3;
	arrow->buffers[0] = with_buffers->validity_buffer;
	arrow->buffers[1] = with_buffers->offsets_buffer;
	arrow->buffers[2] = with_buffers->values_buffer;

	if (isnull)
	{
		/*
		 * The validity bitmap was initialized to invalid on allocation, and
		 * the Datum might be invalid if the value is null (important on i386
		 * where it might be pass-by-reference), so don't read it.
		 */
		arrow->null_count = 1;
		return arrow;
	}

	arrow_set_row_validity((uint64 *) arrow->buffers[0], 0, true);

	text *detoasted = PG_DETOAST_DATUM(datum);
	((uint32 *) arrow->buffers[1])[1] = VARSIZE_ANY_EXHDR(detoasted);
	arrow->buffers[2] = VARDATA(detoasted);
	return arrow;
}

/*
 * Create a single value ArrowArray from Postgres Datum. This is used to run
 * the usual vectorized predicates on compressed columns with default values.
 */
ArrowArray *
make_single_value_arrow(Oid pgtype, Datum datum, bool isnull)
{
	if (pgtype == TEXTOID)
	{
		return make_single_value_arrow_text(datum, isnull);
	}

	return make_single_value_arrow_arithmetic(pgtype, datum, isnull);
}

int
get_max_varlena_bytes(ArrowArray *text_array)
{
	if (text_array->dictionary != NULL)
	{
		Ensure(text_array->dictionary->dictionary == NULL,
			   "got dictionary-encoded dictionary for a text arrow array");
		return get_max_varlena_bytes(text_array->dictionary);
	}

	int maxbytes = 0;
	uint32 *offsets = (uint32 *) text_array->buffers[1];
	for (int i = 0; i < text_array->length; i++)
	{
		const int curbytes = offsets[i + 1] - offsets[i];
		if (curbytes > maxbytes)
		{
			maxbytes = curbytes;
		}
	}

	return VARHDRSZ + maxbytes;
}

static void
decompress_scalar_column(CompressedColumnValues *column, Datum value, bool isnull, bool by_value)
{
	column->decompression_type = DT_Scalar;
	column->storage.scalar.isnull = isnull;
	column->storage.scalar.value = value;

	if (by_value)
	{
		column->by_ref_output_storage = NULL;
	}
	else
	{
		column->by_ref_output_storage = DatumGetPointer(value);
	}

	*column->output_isnull = isnull;
	*column->output_value = value;
}

void
compressed_column_values_from_arrow(CompressedColumnValues *column_values, ArrowArray *arrow,
									Oid typid, int value_bytes, MemoryContext text_context)
{
	column_values->arrow = arrow;

	if (value_bytes > 0)
	{
		/* Fixed-width column. */
		column_values->decompression_type = value_bytes;
		column_values->storage.buffers[0] = arrow->buffers[0];
		column_values->storage.buffers[1] = arrow->buffers[1];
		column_values->storage.buffers[2] = NULL;
		column_values->storage.buffers[3] = NULL;

		if (typid == BOOLOID)
		{
			/* The bool columns have a dedicated storage format. */
			column_values->decompression_type = DT_ArrowBits;
		}
	}
	else
	{
		/*
		 * Text column. Pre-allocate memory for its text Datum. We can't put
		 * direct references to Arrow memory into the output, because it
		 * doesn't have the varlena headers that Postgres expects for text.
		 */
		const int maxbytes = get_max_varlena_bytes(arrow);
		column_values->by_ref_output_storage = MemoryContextAlloc(text_context, maxbytes);
		*column_values->output_value = PointerGetDatum(column_values->by_ref_output_storage);

		/*
		 * Set up the datum conversion based on whether we use the dictionary.
		 */
		if (arrow->dictionary == NULL)
		{
			column_values->decompression_type = DT_ArrowText;
			column_values->storage.buffers[0] = arrow->buffers[0];
			column_values->storage.buffers[1] = arrow->buffers[1];
			column_values->storage.buffers[2] = arrow->buffers[2];
			column_values->storage.buffers[3] = NULL;
		}
		else
		{
			column_values->decompression_type = DT_ArrowTextDict;
			column_values->storage.buffers[0] = arrow->buffers[0];
			column_values->storage.buffers[1] = arrow->dictionary->buffers[1];
			column_values->storage.buffers[2] = arrow->dictionary->buffers[2];
			column_values->storage.buffers[3] = arrow->buffers[1];
		}
	}
}

/*
 * Decompress a column from the compressed datum saved at batch setup.
 */
static void
decompress_column(DecompressContext *dcontext, DecompressBatchState *batch_state, int i)
{
	CompressionColumnDescription *column_description = &dcontext->compressed_chunk_columns[i];
	CompressedColumnValues *column_values = &batch_state->compressed_columns[i];
	Assert(column_values->decompression_type == DT_Invalid);

	column_values->arrow = NULL;

	/* Detoast the compressed datum. */
	Datum detoasted =
		PointerGetDatum(detoaster_detoast_attr_copy((struct varlena *) DatumGetPointer(
														column_values->storage.compressed),
													&dcontext->detoaster,
													batch_state->per_batch_context));

	CompressedDataHeader *header = (CompressedDataHeader *) detoasted;
	CheckCompressedData(VARSIZE(header) >= sizeof(CompressedDataHeader));

	/* First check if this is a block of NULL values. */
	if (header->compression_algorithm == COMPRESSION_ALGORITHM_NULL)
	{
		decompress_scalar_column(column_values,
								 (Datum) NULL,
								 /* isnull = */ true,
								 column_description->by_value);
		return;
	}

	dcontext->batches_decompressed++;
	/* to backfill the column's compressed bytes. */
	ts_stats_compression_acc_column(&dcontext->observ_acc,
									VARSIZE_ANY_EXHDR(DatumGetPointer(detoasted)));

	/* Decompress the entire batch if it is supported. */
	ArrowArray *arrow = NULL;
	if (dcontext->enable_bulk_decompression && column_description->bulk_decompression_supported)
	{
		if (dcontext->bulk_decompression_context == NULL)
		{
			dcontext->bulk_decompression_context = create_bulk_decompression_mctx(
				MemoryContextGetParent(batch_state->per_batch_context));
		}

		DecompressAllFunction decompress_all =
			tsl_get_decompress_all_function(header->compression_algorithm,
											column_description->typid);
		/* Because we can attach compressed chunks to a hypertable, there
		 * is a possibility that the planner thinks we can do bulk decompression
		 * but the attached data type doesn't support that. This is a class of
		 * corrupt data that we need to check here. */
		CheckCompressedData(decompress_all != NULL);

		MemoryContext context_before_decompression =
			MemoryContextSwitchTo(dcontext->bulk_decompression_context);

		arrow = decompress_all(PointerGetDatum(header),
							   column_description->typid,
							   batch_state->per_batch_context);

		MemoryContextSwitchTo(context_before_decompression);

		MemoryContextReset(dcontext->bulk_decompression_context);
	}

	if (arrow == NULL)
	{
		/* As a fallback, decompress row-by-row. */
		column_values->decompression_type = DT_Iterator;
		MemoryContext old_context = MemoryContextSwitchTo(batch_state->per_batch_context);
		column_values->storage.iterator =
			tsl_get_decompression_iterator_init(header->compression_algorithm,
												dcontext->reverse)(PointerGetDatum(header),
																   column_description->typid);
		MemoryContextSwitchTo(old_context);
		return;
	}

	/* Should have been filled from the count metadata column. */
	Assert(batch_state->total_batch_rows != 0);
	if (batch_state->total_batch_rows != arrow->length)
	{
		elog(ERROR, "compressed column out of sync with batch counter");
	}

	compressed_column_values_from_arrow(column_values,
										arrow,
										column_description->typid,
										column_description->value_bytes,
										batch_state->per_batch_context);
}

/*
 * Get the arrow array for the compressed batch via the VectorQualState.
 *
 * This is a ColumnarScan-specific implementation of the
 * VectorQualState->get_arrow_array() function used to interface with the
 * vector qual code across different scan nodes.
 */
const ArrowArray *
compressed_batch_get_arrow_array(VectorQualState *vqstate, Expr *expr, bool *is_default_value)
{
	CompressedBatchVectorQualState *cbvqstate = (CompressedBatchVectorQualState *) vqstate;
	DecompressContext *dcontext = cbvqstate->dcontext;
	DecompressBatchState *batch_state = cbvqstate->batch_state;
	CompressionColumnDescription *column_description = NULL;
	const Var *var = castNode(Var, expr);
	int column_index = 0;

	for (; column_index < dcontext->num_data_columns; column_index++)
	{
		column_description = &dcontext->compressed_chunk_columns[column_index];
		if (var->varno == INDEX_VAR)
		{
			/*
			 * Reference into custom scan tlist, happens when we are using a
			 * non-default custom scan tuple.
			 */
			if (column_description->custom_scan_attno == var->varattno)
			{
				break;
			}
		}
		else
		{
			/*
			 * Reference into uncompressed chunk tuple.
			 *
			 * Note that this is somewhat redundant, because this branch is
			 * taken when we do not use a custom scan tuple, and in this case
			 * the custom scan attno is the same as the uncompressed chunk attno,
			 * so the above branch would do as well. This difference might
			 * become relevant in the future, if we stop outputting the
			 * columns that are needed only for the vectorized quals.
			 */
			if (column_description->uncompressed_chunk_attno == var->varattno)
			{
				break;
			}
		}
	}
	Ensure(column_index < dcontext->num_data_columns,
		   "decompressed column %d not found in batch",
		   var->varattno);
	Assert(column_description != NULL);
	Assert(column_description->typid == var->vartype);

	CompressedColumnValues *column_values = &batch_state->compressed_columns[column_index];

	if (column_values->decompression_type == DT_Invalid)
	{
		/*
		 * We decompress the compressed columns on demand, so that we can
		 * skip decompressing some columns if the entire batch doesn't pass
		 * the quals.
		 */
		decompress_column(dcontext, batch_state, column_index);
		Assert(column_values->decompression_type != DT_Invalid);
	}

	Ensure(column_values->decompression_type != DT_Iterator,
		   "expected arrow array but got iterator for column index %d",
		   column_index);

	/*
	 * Prepare to compute the vector predicate. We have to handle the
	 * default values in a special way because they don't produce the usual
	 * decompressed ArrowArrays.
	 */
	const ArrowArray *vector = column_values->arrow;
	if (column_values->arrow == NULL)
	{
		/*
		 * The compressed column had a default value. We can't fall back to
		 * the non-vectorized quals now, so build a single-value ArrowArray
		 * with this default value, check if it passes the predicate, and apply
		 * it to the entire batch.
		 */
		Assert(column_values->decompression_type == DT_Scalar);

		/*
		 * We saved the actual default value into the decompressed scan slot
		 * above, so pull it from there.
		 */
		vector = make_single_value_arrow(column_description->typid,
										 column_values->storage.scalar.value,
										 column_values->storage.scalar.isnull);

		/*
		 * We start from an all-valid bitmap, because the predicate is
		 * AND-ed to it.
		 */
		*is_default_value = true;
	}
	else
	{
		*is_default_value = false;
	}

	return vector;
}

static void
compute_plain_qual(VectorQualState *vqstate, Node *qual, uint64 *restrict result)
{
	/*
	 * Some predicates can be evaluated to a Const at run time.
	 */
	if (IsA(qual, Const))
	{
		Const *c = castNode(Const, qual);
		if (c->constisnull || !DatumGetBool(c->constvalue))
		{
			/*
			 * Some predicates are evaluated to a null Const, like a
			 * strict comparison with stable expression that evaluates to null.
			 * No rows pass.
			 */
			const size_t n_batch_result_words = (vqstate->num_results + 63) / 64;
			for (size_t i = 0; i < n_batch_result_words; i++)
			{
				result[i] = 0;
			}
		}
		else
		{
			/*
			 * This is a constant true qual, every row passes and we can
			 * just ignore it. No idea how it can happen though.
			 */
			Assert(false);
		}
		return;
	}

	/*
	 * For now, we support NullTest, "Var ? Const" predicates,
	 * boolean Variables, the negation of boolean variables
	 * and ScalarArrayOperations.
	 */
	List *args = NULL;
	RegProcedure vector_const_opcode = InvalidOid;
	ScalarArrayOpExpr *saop = NULL;
	OpExpr *opexpr = NULL;
	NullTest *nulltest = NULL;
	BooleanTest *booltest = NULL;
	Var *bool_var = NULL;
	bool negate_bool_var = false;
	if (IsA(qual, NullTest))
	{
		nulltest = castNode(NullTest, qual);
		args = list_make1(nulltest->arg);
	}
	else if (IsA(qual, ScalarArrayOpExpr))
	{
		saop = castNode(ScalarArrayOpExpr, qual);
		args = saop->args;
		vector_const_opcode = get_opcode(saop->opno);
	}
	else if (IsA(qual, Var))
	{
		bool_var = castNode(Var, qual);
		Ensure(bool_var->vartype == BOOLOID, "expected boolean Var");
		args = list_make1(bool_var);
	}
	else if (IsA(qual, BoolExpr))
	{
		BoolExpr *boolexpr = castNode(BoolExpr, qual);
		Ensure(boolexpr->boolop == NOT_EXPR, "expected NOT BoolExpr");
		Ensure(list_length(boolexpr->args) == 1, "expected one argument in NOT BoolExpr");
		Ensure(IsA(linitial(boolexpr->args), Var), "expected Var in NOT BoolExpr");

		bool_var = castNode(Var, linitial(boolexpr->args));
		Ensure(bool_var->vartype == BOOLOID, "expected boolean Var");

		/*
		 * We can vectorize boolean variables like 'COL = false' which is
		 * transformed to BoolExpr(NOT_EXPR, Var).
		 */
		negate_bool_var = true;
		bool_var = castNode(Var, linitial(boolexpr->args));
		args = list_make1(bool_var);
	}
	else if (IsA(qual, BooleanTest))
	{
		booltest = castNode(BooleanTest, qual);
		Ensure(IsA(booltest->arg, Var), "expected Var in BooleanTest");
		args = list_make1(booltest->arg);
	}
	else
	{
		Ensure(IsA(qual, OpExpr), "expected OpExpr");
		opexpr = castNode(OpExpr, qual);
		args = opexpr->args;
		vector_const_opcode = get_opcode(opexpr->opno);
	}

	/*
	 * Find the compressed column referred to by the Var.
	 */
	Expr *expr = linitial(args);
	uint64 default_value_predicate_result[1];
	uint64 *predicate_result = result;
	bool default_value = false;
	const ArrowArray *vector = vqstate->get_arrow_array(vqstate, expr, &default_value);

	if (default_value)
	{
		/*
		 * We start from an all-valid bitmap, because the predicate is
		 * AND-ed to it.
		 */
		default_value_predicate_result[0] = 1;
		predicate_result = default_value_predicate_result;
	}

	if (nulltest)
	{
		vector_nulltest(vector, nulltest->nulltesttype, predicate_result);
	}
	else if (bool_var)
	{
		vector_booleantest(vector, (negate_bool_var ? IS_FALSE : IS_TRUE), predicate_result);
	}
	else if (booltest)
	{
		vector_booleantest(vector, booltest->booltesttype, predicate_result);
	}
	else
	{
		/*
		 * Find the vector_const predicate.
		 */
		VectorPredicate *vector_const_predicate = get_vector_const_predicate(vector_const_opcode);
		Assert(vector_const_predicate != NULL);

		Ensure(IsA(lsecond(args), Const),
			   "failed to evaluate runtime constant in vectorized filter");

		/*
		 * The vectorizable predicates should be STRICT, so we shouldn't see null
		 * constants here. However, a null constant can still come from a scalar
		 * array expression like x = any(null::int[]). Such a predicate fails
		 * for all rows.
		 */
		Const *constnode = castNode(Const, lsecond(args));
		Ensure(saop != NULL || !constnode->constisnull,
			   "vectorized predicate called for a null value");
		if (constnode->constisnull)
		{
			const size_t n_batch_result_words = (vqstate->num_results + 63) / 64;
			for (size_t i = 0; i < n_batch_result_words; i++)
			{
				result[i] = 0;
			}
			return;
		}

		/*
		 * If the data is dictionary-encoded, we are going to compute the
		 * predicate on dictionary and then translate the results.
		 */
		const ArrowArray *vector_nodict = NULL;
		uint64 *restrict predicate_result_nodict = NULL;
		uint64 dict_result[(GLOBAL_MAX_ROWS_PER_COMPRESSION + 63) / 64];
		if (vector->dictionary)
		{
			const size_t dict_rows = vector->dictionary->length;
			const size_t dict_result_words = (dict_rows + 63) / 64;
			memset(dict_result, 0xFF, dict_result_words * 8);
			predicate_result_nodict = dict_result;
			vector_nodict = vector->dictionary;
		}
		else
		{
			predicate_result_nodict = predicate_result;
			vector_nodict = vector;
		}

		/*
		 * At last, compute the predicate.
		 */
		if (saop)
		{
			vector_array_predicate(vector_const_predicate,
								   saop->useOr,
								   vector_nodict,
								   constnode->constvalue,
								   predicate_result_nodict);
		}
		else
		{
			vector_const_predicate(vector_nodict, constnode->constvalue, predicate_result_nodict);
		}

		/*
		 * If the vector is dictionary-encoded, we have just computed the
		 * predicate for dictionary and now have to translate it.
		 */
		if (vector->dictionary)
		{
			translate_bitmap_from_dictionary(vector, predicate_result_nodict, predicate_result);
		}

		/*
		 * Account for nulls which shouldn't pass the predicate. Note that the
		 * vector here might have only one row, in contrast with the number of
		 * rows in the batch, if the column has a default value in this batch.
		 */
		const size_t n_vector_result_words = (vector->length + 63) / 64;
		Assert((predicate_result != default_value_predicate_result) ||
			   n_vector_result_words == 1); /* to placate Coverity. */
		const uint64 *validity = (const uint64 *) vector->buffers[0];
		if (validity)
		{
			for (size_t i = 0; i < n_vector_result_words; i++)
			{
				predicate_result[i] &= validity[i];
			}
		}
		else
		{
			Assert(vector->null_count == 0);
		}
	}

	/* Translate the result if the column had a default value. */
	if (default_value)
	{
		if (!(default_value_predicate_result[0] & 1))
		{
			/*
			 * We had a default value for the compressed column, and it
			 * didn't pass the predicate, so the entire batch didn't pass.
			 */
			const size_t n_batch_result_words = (vqstate->num_results + 63) / 64;
			for (size_t i = 0; i < n_batch_result_words; i++)
			{
				result[i] = 0;
			}
		}
	}
}

static void compute_one_qual(VectorQualState *vqstate, Node *qual, uint64 *restrict result);
static void
compute_qual_conjunction(VectorQualState *vqstate, List *quals, uint64 *restrict result)
{
	ListCell *lc;
	foreach (lc, quals)
	{
		compute_one_qual(vqstate, lfirst(lc), result);
		if (get_vector_qual_summary(result, vqstate->num_results) == NoRowsPass)
		{
			/*
			 * Exit early if no rows pass already. This might allow us to avoid
			 * reading the columns required for the subsequent quals.
			 */
			return;
		}
	}
}

static void
compute_qual_disjunction(VectorQualState *vqstate, List *quals, uint64 *restrict result)
{
	const size_t n_rows = vqstate->num_results;
	const size_t n_result_words = (n_rows + 63) / 64;
	uint64 *or_result =
		MemoryContextAlloc(vqstate->per_vector_mcxt, (sizeof(uint64) * n_result_words));
	for (size_t i = 0; i < n_result_words; i++)
	{
		or_result[i] = 0;
	}

	uint64 *one_qual_result =
		MemoryContextAlloc(vqstate->per_vector_mcxt, (sizeof(uint64) * n_result_words));

	ListCell *lc;
	foreach (lc, quals)
	{
		for (size_t i = 0; i < n_result_words; i++)
		{
			one_qual_result[i] = (uint64) -1;
		}
		compute_one_qual(vqstate, lfirst(lc), one_qual_result);
		for (size_t i = 0; i < n_result_words; i++)
		{
			or_result[i] |= one_qual_result[i];
		}

		if (get_vector_qual_summary(or_result, n_rows) == AllRowsPass)
		{
			/*
			 * We can sometimes avoing reading the columns required for the
			 * rest of conditions if we break out early here.
			 */
			return;
		}
	}

	for (size_t i = 0; i < n_result_words; i++)
	{
		result[i] &= or_result[i];
	}
}

static void
compute_one_qual(VectorQualState *vqstate, Node *qual, uint64 *restrict result)
{
	if (!IsA(qual, BoolExpr))
	{
		compute_plain_qual(vqstate, qual, result);
		return;
	}

	BoolExpr *boolexpr = castNode(BoolExpr, qual);
	if (boolexpr->boolop == AND_EXPR)
	{
		compute_qual_conjunction(vqstate, boolexpr->args, result);
		return;
	}

	/*
	 * Postgres removes NOT for operators we can vectorize, so we don't support
	 * NOT in general, except when the column is boolean and the expression is
	 * like 'Col = false'. In this case, the NOT is present and we can vectorize
	 * it.
	 *
	 * Apart from these cases, only OR is left.
	 */
	if (boolexpr->boolop == NOT_EXPR)
	{
		if (list_length(boolexpr->args) == 1 && IsA(linitial(boolexpr->args), Var))
		{
			compute_plain_qual(vqstate, qual, result);
			return;
		}
	}

	Ensure(boolexpr->boolop == OR_EXPR, "expected OR");
	compute_qual_disjunction(vqstate, boolexpr->args, result);
}

/*
 * Compute the vectorized filters. Returns true if we have any passing rows. If not,
 * it means the entire batch is filtered out, and we use this for further
 * optimizations.
 */
BatchQualSummary
vector_qual_compute(VectorQualState *vqstate)
{
	/*
	 * Allocate the bitmap that will hold the vectorized qual results. We will
	 * initialize it to all ones and AND the individual quals to it.
	 */
	const size_t n_rows = vqstate->num_results;
	const int bitmap_bytes = sizeof(uint64) * ((n_rows + 63) / 64);
	vqstate->vector_qual_result = MemoryContextAlloc(vqstate->per_vector_mcxt, bitmap_bytes);
	memset(vqstate->vector_qual_result, 0xFF, bitmap_bytes);

	if (n_rows % 64 != 0)
	{
		/*
		 * We have to zero out the bits for past-the-end elements in the last
		 * bitmap word. Since all predicates are ANDed to the result bitmap,
		 * we can do it here once instead of doing it in each predicate.
		 */
		const uint64 mask = ((uint64) -1) >> (64 - vqstate->num_results % 64);
		vqstate->vector_qual_result[vqstate->num_results / 64] = mask;
	}

	/*
	 * Compute the quals.
	 */
	compute_qual_conjunction(vqstate,
							 vqstate->vectorized_quals_constified,
							 vqstate->vector_qual_result);

	return get_vector_qual_summary(vqstate->vector_qual_result, n_rows);
}

/*
 * Scrolls the compressed batch to the end, discarding any tuples left in it.
 * This makes the batch ready to accept the next compressed tuple, but without
 * de-initializing its expensive reusable parts such as memory context and tuple
 * slots. This is used when vectorized quals don't pass for the entire batch,
 * and also in batch array to free the batch state for reuse.
 */
void
compressed_batch_discard_tuples(DecompressBatchState *batch_state)
{
	batch_state->next_batch_row = batch_state->total_batch_rows;
	batch_state->vector_qual_result = NULL;

	if (batch_state->per_batch_context != NULL)
	{
		ExecClearTuple(&batch_state->decompressed_scan_slot_data.base);
		MemoryContextReset(batch_state->per_batch_context);
	}
	else
	{
		/*
		 * Check that we have a valid zero-initialized batch here.
		 */
		Assert(IsA(&batch_state->decompressed_scan_slot_data, Invalid));
		Assert(batch_state->decompressed_scan_slot_data.base.tts_ops == NULL);
	}
}

/*
 * Initializes the zero-initialized batch state. We do this on demand, because
 * it involves the creation of memory context and tuple slots, which are
 * relatively expensive.
 */
static void
compressed_batch_lazy_init(DecompressContext *dcontext, DecompressBatchState *batch_state)
{
	/* Init memory context */
	batch_state->per_batch_context = create_per_batch_mctx(dcontext);
	Assert(batch_state->per_batch_context != NULL);

	/* Get a reference to the decompressed scan TupleTableSlot */
	TupleTableSlot *decompressed_slot = dcontext->custom_scan_slot;

	/*
	 * This code follows Postgres' MakeTupleTableSlot().
	 */
	TupleTableSlot *slot = &batch_state->decompressed_scan_slot_data.base;
	Assert(IsA(slot, Invalid));
	Assert(slot->tts_ops == NULL);

	slot->type = T_TupleTableSlot;
	slot->tts_flags = TTS_FLAG_EMPTY | TTS_FLAG_FIXED;

	/*
	 * The decompressed slot and the respective tuple descriptor are owned by
	 * DecompressContext and live throughout the entire decompression process,
	 * so here we can reuse a plain pointer to the tuple descriptor without
	 * additional reference counting.
	 */
	slot->tts_tupleDescriptor = decompressed_slot->tts_tupleDescriptor;

	slot->tts_mcxt = CurrentMemoryContext;
	slot->tts_nvalid = 0;
	slot->tts_values = palloc0(MAXALIGN(slot->tts_tupleDescriptor->natts * sizeof(Datum)) +
							   MAXALIGN(slot->tts_tupleDescriptor->natts * sizeof(bool)));
	slot->tts_isnull = (bool *) ((char *) slot->tts_values) +
					   MAXALIGN(slot->tts_tupleDescriptor->natts * sizeof(Datum));

	/*
	 * Have to initially set nulls to true, because this is the uncompressed chunk
	 * tuple, and some of its columns might be not even decompressed. The tuple
	 * slot functions will get confused by them, because they expect a non-null
	 * value for attributes not marked as null.
	 */
	memset(slot->tts_isnull, true, slot->tts_tupleDescriptor->natts * sizeof(bool));

	/*
	 * ColumnarScan produces virtual tuple slots.
	 */
	*((const TupleTableSlotOps **) &slot->tts_ops) = &TTSOpsVirtual;
	slot->tts_ops->init(slot);
}

static void
make_first_tuple_from_metadata(DecompressContext *dcontext, DecompressBatchState *batch_state,
							   TupleTableSlot *compressed_slot)
{
	for (int i = 0; i < dcontext->num_data_columns; i++)
	{
		CompressionColumnDescription *column_description = &dcontext->compressed_chunk_columns[i];
		if (column_description->type != COMPRESSED_COLUMN)
		{
			continue;
		}

		CompressedColumnValues *column_values = &batch_state->compressed_columns[i];
		if (column_values->decompression_type != DT_Invalid)
		{
			continue;
		}

		Assert(AttributeNumberIsValid(column_description->boundary_metadata_attno));

		bool isnull;
		Datum value =
			slot_getattr(compressed_slot, column_description->boundary_metadata_attno, &isnull);

		if (isnull)
		{
			/* The boundary row of the batch has a null in this column. */
			*column_values->output_isnull = true;
			continue;
		}

		/*
		 * The batch does not own the compressed slot, so copy a by-reference
		 * value into the per-batch context, like the segmentby values.
		 */
		if (!column_description->by_value && DatumGetPointer(value) != NULL)
		{
			if (column_description->value_bytes < 0)
			{
				/* This is a varlena type. */
				value = PointerGetDatum(
					detoaster_detoast_attr_copy((struct varlena *) DatumGetPointer(value),
												&dcontext->detoaster,
												batch_state->per_batch_context));
			}
			else
			{
				/* This is a fixed-length by-reference type. */
				void *tmp = MemoryContextAlloc(batch_state->per_batch_context,
											   column_description->value_bytes);
				memcpy(tmp, DatumGetPointer(value), column_description->value_bytes);
				value = PointerGetDatum(tmp);
			}
		}

		*column_values->output_value = value;
		*column_values->output_isnull = false;
	}
}

static void
decompress_data_columns(DecompressContext *dcontext, DecompressBatchState *batch_state)
{
	for (int i = 0; i < dcontext->num_data_columns; i++)
	{
		CompressedColumnValues *column_values = &batch_state->compressed_columns[i];
		if (column_values->decompression_type != DT_Invalid)
		{
			continue;
		}

		decompress_column(dcontext, batch_state, i);

		/*
		 * Advance the fresh row-by-row iterators past the rows already
		 * consumed from the batch, so that they stay in sync with the batch
		 * counter.
		 */
		if (column_values->decompression_type == DT_Iterator)
		{
			DecompressionIterator *iterator = column_values->storage.iterator;
			for (uint16 row = 0; row < batch_state->next_batch_row; row++)
			{
				DecompressResult result = iterator->try_next(iterator);
				Ensure(!result.is_done,
					   "iterator column %d out of sync at row %d after lazy decompression",
					   i,
					   row);
			}
		}
	}
}

/*
 * Initialize the batch decompression state with the new compressed  tuple.
 */
void
compressed_batch_set_compressed_tuple(DecompressContext *dcontext,
									  DecompressBatchState *batch_state,
									  TupleTableSlot *compressed_slot)
{
	Assert(TupIsNull(compressed_batch_current_tuple(batch_state)));

	/*
	 * The batch states are initialized on demand, because creating the memory
	 * context and the tuple table slots is expensive.
	 */
	if (batch_state->per_batch_context == NULL)
	{
		compressed_batch_lazy_init(dcontext, batch_state);
	}
	TupleTableSlot *decompressed_tuple = compressed_batch_current_tuple(batch_state);
	Assert(decompressed_tuple != NULL);

	batch_state->total_batch_rows = 0;
	batch_state->next_batch_row = 0;

	MemoryContextReset(batch_state->per_batch_context);

	dcontext->compressed_relid = compressed_slot->tts_tableOid;

	for (int i = 0; i < dcontext->num_columns_with_metadata; i++)
	{
		CompressionColumnDescription *column_description = &dcontext->compressed_chunk_columns[i];

		switch (column_description->type)
		{
			case COMPRESSED_COLUMN:
			{
				Assert(i < dcontext->num_data_columns);
				CompressedColumnValues *column_values = &batch_state->compressed_columns[i];
				column_values->decompression_type = DT_Invalid;
				column_values->arrow = NULL;
				column_values->by_ref_output_storage = NULL;

				const AttrNumber attr =
					AttrNumberGetAttrOffset(column_description->custom_scan_attno);
				column_values->output_value = &decompressed_tuple->tts_values[attr];
				column_values->output_isnull = &decompressed_tuple->tts_isnull[attr];

				bool isnull;
				Datum value = slot_getattr(compressed_slot,
										   column_description->compressed_scan_attno,
										   &isnull);
				if (isnull)
				{
					/*
					 * The column will have a default value for the entire
					 * batch, set it now.
					 *
					 * We might use a custom targetlist-based scan tuple which
					 * has no default values, so the default values are fetched
					 * from the uncompressed chunk tuple descriptor.
					 */
					Datum default_value =
						getmissingattr(dcontext->uncompressed_chunk_tdesc,
									   column_description->uncompressed_chunk_attno,
									   &isnull);
					decompress_scalar_column(column_values,
											 default_value,
											 isnull,
											 column_description->by_value);
					break;
				}

				/*
				 * We decompress the compressed columns on demand, so that we
				 * can skip decompressing some columns, for example, if the
				 * entire batch doesn't pass the quals.
				 *
				 * Save a batch-owned copy of the compressed datum in its
				 * stored form, so that the column can be decompressed later.
				 * In usual cases, this datum is a toast pointer, so copying it
				 * is cheap. Do not detoast here, this is done on demand using
				 * our custom optimized detoaster mechanism.
				 */
				MemoryContext old_context = MemoryContextSwitchTo(batch_state->per_batch_context);
				column_values->storage.compressed =
					datumCopy(value, /* typByVal = */ false, /* typLen = */ -1);
				MemoryContextSwitchTo(old_context);
				break;
			}
			case SEGMENTBY_COLUMN:
			{
				/*
				 * A segmentby column is not going to change during one batch,
				 * and our output tuples are read-only, so it's enough to only
				 * save it once per batch, which we do here.
				 */
				Assert(i < dcontext->num_data_columns);
				CompressedColumnValues *column_values = &batch_state->compressed_columns[i];

				bool isnull;
				Datum value = slot_getattr(compressed_slot,
										   column_description->compressed_scan_attno,
										   &isnull);

				/*
				 * Note that if it's not a by-value type, we should copy it into
				 * the slot context.
				 */
				if (!column_description->by_value && !isnull && DatumGetPointer(value) != NULL)
				{
					if (column_description->value_bytes < 0)
					{
						/* This is a varlena type. */
						value = PointerGetDatum(
							detoaster_detoast_attr_copy((struct varlena *) value,
														&dcontext->detoaster,
														batch_state->per_batch_context));
					}
					else
					{
						/* This is a fixed-length by-reference type. */
						void *tmp = MemoryContextAlloc(batch_state->per_batch_context,
													   column_description->value_bytes);
						memcpy(tmp, DatumGetPointer(value), column_description->value_bytes);
						value = PointerGetDatum(tmp);
					}
				}
				const AttrNumber attr =
					AttrNumberGetAttrOffset(column_description->custom_scan_attno);
				column_values->output_value = &decompressed_tuple->tts_values[attr];
				column_values->output_isnull = &decompressed_tuple->tts_isnull[attr];
				decompress_scalar_column(column_values,
										 value,
										 isnull,
										 column_description->by_value);
				break;
			}
			case COUNT_COLUMN:
			{
				bool isnull;
				Datum value = slot_getattr(compressed_slot,
										   column_description->compressed_scan_attno,
										   &isnull);
				/* count column should never be NULL */
				CheckCompressedData(!isnull);

				int count_value = DatumGetInt32(value);
				if (count_value <= 0)
				{
					ereport(ERROR,
							(errmsg("the compressed data is corrupt: got a segment with length %d",
									count_value)));
				}

				Assert(batch_state->total_batch_rows == 0);
				CheckCompressedData(count_value <= UINT16_MAX);
				/* With metadata only output, the batch yields just its first row. */
				batch_state->total_batch_rows = dcontext->metadata_only ? 1 : count_value;

				break;
			}
			case SEQUENCE_NUM_COLUMN:
				/*
				 * nothing to do here for sequence number
				 * we only needed this for sorting in node below
				 */
				break;
		}
	}

	/* Metadata only output decompresses nothing. */
	if (!dcontext->metadata_only)
	{
		dcontext->tuples_decompressed += batch_state->total_batch_rows;
		ts_stats_compression_acc_batch(&dcontext->observ_acc, batch_state->total_batch_rows);
	}

	if (dcontext->first_row_from_metadata)
	{
		Assert(dcontext->vectorized_quals_constified == NIL);
		batch_state->vector_qual_result = NULL;
		make_first_tuple_from_metadata(dcontext, batch_state, compressed_slot);
		return;
	}

	CompressedBatchVectorQualState cbvqstate = {
		.vqstate = {
			.vectorized_quals_constified = dcontext->vectorized_quals_constified,
			.num_results = batch_state->total_batch_rows,
			.per_vector_mcxt = batch_state->per_batch_context,
			.get_arrow_array = compressed_batch_get_arrow_array,
		},
		.batch_state = batch_state,
		.dcontext = dcontext,
	};
	VectorQualState *vqstate = &cbvqstate.vqstate;

	BatchQualSummary vector_qual_summary =
		vqstate->vectorized_quals_constified != NIL ? vector_qual_compute(vqstate) : AllRowsPass;

	batch_state->vector_qual_result = vqstate->vector_qual_result;

	if (vector_qual_summary == NoRowsPass && !dcontext->batch_sorted_merge)
	{
		/*
		 * The entire batch doesn't pass the vectorized quals, so we might be
		 * able to avoid reading and decompressing other columns. Scroll it to
		 * the end.
		 * Note that this optimization can't work with "batch sorted merge",
		 * because the latter always has to read the first row of the batch for
		 * its sorting needs, so it always has to read and decompress all
		 * columns. This can be improved by only decompressing the columns
		 * needed for sorting.
		 */
		compressed_batch_discard_tuples(batch_state);

		InstrCountTuples2(dcontext->ps, 1);
		InstrCountFiltered1(dcontext->ps, batch_state->total_batch_rows);
	}
	else
	{
		/*
		 * We have some rows in the batch that pass the vectorized filters, so
		 * we have to decompress the rest of the compressed columns.
		 */
		decompress_data_columns(dcontext, batch_state);

		/*
		 * If all rows pass, no need to test the vector qual for each row. This
		 * is a common case for time range conditions.
		 */
		if (vector_qual_summary == AllRowsPass)
		{
			batch_state->vector_qual_result = NULL;
			vqstate->vector_qual_result = NULL;
		}
	}
}

/*
 * Construct the next tuple in the decompressed scan slot.
 * Doesn't check the quals.
 */
static void
make_next_tuple(DecompressContext *dcontext, DecompressBatchState *batch_state, uint16 arrow_row)
{
	TupleTableSlot *decompressed_scan_slot = &batch_state->decompressed_scan_slot_data.base;
	const int num_data_columns = dcontext->num_data_columns;

	Assert(batch_state->total_batch_rows > 0);
	Assert(batch_state->next_batch_row < batch_state->total_batch_rows);

	/*
	 * The typical Postgres protocol is to re-construct each output tuple anew
	 * because it might have been modified by the caller. We know we're working
	 * with a virtual tuple here, so we can make some simplifications below to
	 * speed things up.
	 */
	Assert(TTS_IS_VIRTUAL(decompressed_scan_slot));

	/*
	 * If the caller materialized the tuple into caller's memory context, have
	 * to free it. Materializing it also overwrites the attribute values in
	 * place, see tts_virtual_materialize().
	 */
	if (TTS_SHOULDFREE(decompressed_scan_slot))
	{
		ExecClearTuple(decompressed_scan_slot);
	}

	/*
	 * If the tuple was cleared, have to mark it valid again. Also have to reset
	 * the pointers for by-refrence data in the tuple, that might have been
	 * overwritten by materialization.
	 */
	if (TTS_EMPTY(decompressed_scan_slot))
	{
		for (int i = 0; i < num_data_columns; i++)
		{
			CompressedColumnValues *column = &batch_state->compressed_columns[i];
			if (column->by_ref_output_storage != NULL)
			{
				*column->output_value = PointerGetDatum(column->by_ref_output_storage);
			}
		}
		ExecStoreVirtualTuple(decompressed_scan_slot);
	}

	if (unlikely(dcontext->first_row_from_metadata && batch_state->next_batch_row == 0))
	{
		/*
		 * The first row of the batch was already filled from the boundary
		 * sparse metadata at batch setup.
		 */
		return;
	}

	compressed_columns_to_postgres_data(batch_state->compressed_columns,
										num_data_columns,
										arrow_row);
}

static bool
vector_qual(DecompressBatchState *batch_state, uint16 arrow_row)
{
	Assert(batch_state->total_batch_rows > 0);
	Assert(batch_state->next_batch_row < batch_state->total_batch_rows);

	if (!batch_state->vector_qual_result)
	{
		return true;
	}

	return arrow_row_is_valid(batch_state->vector_qual_result, arrow_row);
}

static bool
postgres_qual(DecompressContext *dcontext, DecompressBatchState *batch_state)
{
	TupleTableSlot *decompressed_scan_slot = &batch_state->decompressed_scan_slot_data.base;
	Assert(IsA(decompressed_scan_slot, TupleTableSlot));
	Assert(!TupIsNull(decompressed_scan_slot));

	if (dcontext->ps == NULL || dcontext->ps->qual == NULL)
	{
		return true;
	}

	/* Perform the usual Postgres selection. */
	ExprContext *econtext = dcontext->ps->ps_ExprContext;
	econtext->ecxt_scantuple = decompressed_scan_slot;
	ResetExprContext(econtext);
	return ExecQual(dcontext->ps->qual, econtext);
}

/*
 * Decompress the next tuple from the batch indicated by batch state. The result is stored
 * in batch_state->decompressed_scan_slot. The slot will be empty if the batch
 * is entirely processed.
 */
void
compressed_batch_advance(DecompressContext *dcontext, DecompressBatchState *batch_state)
{
	Assert(batch_state->total_batch_rows > 0);

	TupleTableSlot *decompressed_scan_slot = &batch_state->decompressed_scan_slot_data.base;

	const bool reverse = dcontext->reverse;
	const bool first_row_from_metadata = dcontext->first_row_from_metadata;
	const int num_data_columns = dcontext->num_data_columns;

	for (; batch_state->next_batch_row < batch_state->total_batch_rows;
		 batch_state->next_batch_row++)
	{
		const uint16 output_row = batch_state->next_batch_row;
		const uint16 arrow_row =
			unlikely(reverse) ? batch_state->total_batch_rows - 1 - output_row : output_row;

		if (unlikely(first_row_from_metadata && output_row == 1))
		{
			/*
			 * The data columns were not decompressed at batch setup because
			 * the first row came from the sparse metadata. Decompress now.
			 */
			decompress_data_columns(dcontext, batch_state);
		}

		if (!vector_qual(batch_state, arrow_row))
		{
			/*
			 * This row doesn't pass the vectorized quals. Advance the iterated
			 * compressed columns if we have any.
			 */
			for (int i = 0; i < num_data_columns; i++)
			{
				CompressedColumnValues *column_values = &batch_state->compressed_columns[i];
				if (column_values->decompression_type == DT_Iterator)
				{
					DecompressionIterator *iterator =
						(DecompressionIterator *) column_values->storage.iterator;
					iterator->try_next(iterator);
				}
			}

			InstrCountFiltered1(dcontext->ps, 1);
			continue;
		}

		make_next_tuple(dcontext, batch_state, arrow_row);

		if (!postgres_qual(dcontext, batch_state))
		{
			/*
			 * The tuple didn't pass the qual, fetch the next one in the next
			 * iteration.
			 */
			InstrCountFiltered1(dcontext->ps, 1);
			continue;
		}

		/* The tuple passed the qual. */
		batch_state->next_batch_row++;
		return;
	}

	/*
	 * Reached end of batch. Check that the columns that we're decompressing
	 * row-by-row have also ended.
	 */
	Assert(batch_state->next_batch_row == batch_state->total_batch_rows);
	for (int i = 0; i < num_data_columns; i++)
	{
		CompressedColumnValues *column_values = &batch_state->compressed_columns[i];
		if (column_values->decompression_type == DT_Iterator)
		{
			DecompressionIterator *iterator =
				(DecompressionIterator *) column_values->storage.iterator;
			DecompressResult result = iterator->try_next(iterator);
			if (!result.is_done)
			{
				elog(ERROR, "compressed column out of sync with batch counter");
			}
		}
	}

	/* Clear old slot state */
	ExecClearTuple(decompressed_scan_slot);
}

/*
 * Before loading the first matching tuple from the batch, also save the very
 * first one into the given slot, even if it doesn't pass the quals. This is
 * needed for batch sorted merge.
 */
void
compressed_batch_save_first_tuple(DecompressContext *dcontext, DecompressBatchState *batch_state,
								  TupleTableSlot *first_tuple_slot)
{
	Assert(batch_state->next_batch_row == 0);
	Assert(batch_state->total_batch_rows > 0);
	Assert(TupIsNull(compressed_batch_current_tuple(batch_state)));

	const uint16 arrow_row = dcontext->reverse ? batch_state->total_batch_rows - 1 : 0;
	make_next_tuple(dcontext, batch_state, arrow_row);
	ExecCopySlot(first_tuple_slot, &batch_state->decompressed_scan_slot_data.base);

	/*
	 * Check the quals and advance, so that the batch is in the correct state
	 * for the subsequent calls (matching tuple is in decompressed scan slot).
	 */
	const bool qual_passed =
		vector_qual(batch_state, arrow_row) && postgres_qual(dcontext, batch_state);
	batch_state->next_batch_row++;

	if (!qual_passed)
	{
		InstrCountFiltered1(dcontext->ps, 1);
		compressed_batch_advance(dcontext, batch_state);
	}
}

/*
 * Frees all resources used by the compressed batch.
 *
 * If the batch is intended to be reused, use compressed_batch_discard_tuples()
 * instead.
 */
void
compressed_batch_destroy(DecompressBatchState *batch_state)
{
	Assert(batch_state != NULL);

	if (batch_state->per_batch_context != NULL)
	{
		MemoryContextDelete(batch_state->per_batch_context);
		batch_state->per_batch_context = NULL;
	}

	if (batch_state->decompressed_scan_slot_data.base.tts_values != NULL)
	{
		/*
		 * Can be separately NULL in the current simplified prototype for
		 * vectorized aggregation, but ideally it should change together with
		 * per-batch context.
		 */
		pfree(batch_state->decompressed_scan_slot_data.base.tts_values);
		batch_state->decompressed_scan_slot_data.base.tts_values = NULL;
	}
}
