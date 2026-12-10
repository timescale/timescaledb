/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

#include <postgres.h>
#include <lib/stringinfo.h>

#include "afc/afc_bulk_decompress.h"
#include "afc/afc_iter_decompress.h"
#include "afc/afc_send_recv.h"
#include "compression/compression.h"

extern Compressor *afc_compressor_for_type(Oid element_type);
extern bool afc_compressed_has_nulls(const CompressedDataHeader *header);
extern Datum tsl_afc_compressor_append(PG_FUNCTION_ARGS);
extern Datum tsl_afc_compressor_finish(PG_FUNCTION_ARGS);

#define AFC_ALGORITHM_DEFINITION                                                                   \
	{                                                                                              \
		.iterator_init_forward = afc_decompression_iterator_from_datum_forward,                    \
		.iterator_init_reverse = afc_decompression_iterator_from_datum_reverse,                    \
		.decompress_all = afc_decompress_all, .compressed_data_send = afc_compressed_send,         \
		.compressed_data_recv = afc_compressed_recv,                                               \
		.compressor_for_type = afc_compressor_for_type,                                            \
		.compressed_data_storage = TOAST_STORAGE_EXTERNAL,                                         \
	}
