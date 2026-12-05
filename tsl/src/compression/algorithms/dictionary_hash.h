/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

/*
 * The Dictionary compressions scheme can store any type of data but is optimized for
 * low-cardinality data sets. The dictionary of distinct items is stored as an `array` compressed
 * object. The row->dictionary item mapping is stored as a series of integer-based indexes into the
 * dictionary array ordered by row number (called dictionary_indexes; compressed using
 * `simple8b_rle`).
 */
#include <postgres.h>
#include <utils/datum.h>
#include <utils/typcache.h>

typedef struct HashMeta
{
	int16 typlen;
	bool typbyval;
} HashMeta;

typedef struct DictionaryHashItem
{
	Datum key;
	/* hash entry status */
	uint32 hash;
	uint16 status;
	uint16 index;
} DictionaryHashItem;

typedef struct dictionary_hash dictionary_hash;
static uint32 datum_hash(dictionary_hash *tb, Datum key);
static bool datum_eq(dictionary_hash *tb, Datum a, Datum b);

#define SH_PREFIX dictionary
#define SH_ELEMENT_TYPE DictionaryHashItem
#define SH_KEY_TYPE Datum
#define SH_KEY key
#define SH_HASH_KEY(tb, key) datum_hash(tb, key)
#define SH_EQUAL(tb, a, b) datum_eq(tb, a, b)
#define SH_STORE_HASH
#define SH_GET_HASH(tb, entry) entry->hash
#define SH_SCOPE static inline
#define SH_DEFINE
#define SH_DECLARE
#include "lib/simplehash.h"

/*
 * Dictionary entries are keyed by the binary image of the value, not by the
 * type's = operator. Values the operator treats as equal can still differ, for
 * example interval '1 mon' and '30 days' or jsonb '1.0' and '1.00', and sharing
 * an entry would decompress all of them to the first one seen. The image hash
 * and comparison both detoast varlena inputs and ignore whether the header is
 * short or long, so identical images always hash the same.
 */
static uint32
datum_hash(dictionary_hash *tb, Datum key)
{
	HashMeta *meta = (HashMeta *) tb->private_data;

	return datum_image_hash(key, meta->typbyval, meta->typlen);
}

static bool
datum_eq(dictionary_hash *tb, Datum a, Datum b)
{
	HashMeta *meta = (HashMeta *) tb->private_data;

	return datum_image_eq(a, b, meta->typbyval, meta->typlen);
}

static dictionary_hash *
dictionary_hash_alloc(TypeCacheEntry *tentry)
{
	HashMeta *meta = palloc(sizeof(*meta));

	/*
	 * datum_hash() and datum_eq() do not use the type's hash function or =
	 * operator, but the dictionary stays limited to types that have both.
	 */
	if (tentry->hash_proc_finfo.fn_addr == NULL || tentry->eq_opr_finfo.fn_addr == NULL)
	{
		elog(ERROR,
			 "invalid type for dictionary compression, type must have both a hash function and "
			 "equality function");
	}

	meta->typlen = tentry->typlen;
	meta->typbyval = tentry->typbyval;

	return dictionary_create(CurrentMemoryContext, 10, meta);
}
