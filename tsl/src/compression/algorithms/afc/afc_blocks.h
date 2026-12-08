/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

#include <postgres.h>
#include "afc_internal.h"
#include "compression/compression.h"

/*
 * every block starts with byte that holds:
 *  - the block type in bits 0-2
 *  - the block's flags and small fields in bits 3-7
 *
 * for non-RLE blocks, the second byte holds the count
 * of values minus one. RLE blocks can have more than 256
 * values, so we store the count in two bytes, little-endian.
 *
 * depending the block type, more header bytes follow.
 *
 * in some block types we have a few unused, spare bits
 * that are zeroed
 */

typedef enum AFCBlockType
{
	AFC_BT_RLE = 0,
	AFC_BT_RAW = 1,
	AFC_BT_DICT_RAW = 2,
	AFC_BT_DECIMAL = 3,
	AFC_BT_DICT_DEC = 4,
	AFC_BT_ALP_RD = 5,
	AFC_BT_COUNT_,
} AFCBlockType;

#define AFC_BLOCK_LEAD_BYTES 1
#define AFC_BLOCK_COUNT_BYTES 1
#define AFC_BLOCK_RLE_COUNT_BYTES 2
#define AFC_BLOCK_RLE_HEADER_BYTES (AFC_BLOCK_LEAD_BYTES + AFC_BLOCK_RLE_COUNT_BYTES)
#define AFC_BLOCK_RAW_HEADER_BYTES (AFC_BLOCK_LEAD_BYTES + AFC_BLOCK_COUNT_BYTES)
#define AFC_BLOCK_DICT_HEADER_BYTES (AFC_BLOCK_LEAD_BYTES + AFC_BLOCK_COUNT_BYTES + 1)
#define AFC_BLOCK_DEC_HEADER_BYTES (AFC_BLOCK_LEAD_BYTES + AFC_BLOCK_COUNT_BYTES + 3)
#define AFC_BLOCK_DICTDEC_HEADER_BYTES (AFC_BLOCK_LEAD_BYTES + AFC_BLOCK_COUNT_BYTES + 4)
#define AFC_BLOCK_RD_HEADER_BYTES (AFC_BLOCK_LEAD_BYTES + AFC_BLOCK_COUNT_BYTES + 2)

#define AFC_BLOCK_DEC_CORR_HEADER_BYTES 1
#define AFC_BLOCK_DICTDEC_CORR_HEADER_BYTES 2

/*
 * AFC_BT_RLE -- one `value` repeated `count` times.
 *
 *   uint8 lead:
 *     bits  0-2   block_type = 0
 *     bit   3     narrow
 *     bits  4-7   value_len, 0 to 8 (0 to 4 when narrow=1)
 *   uint16 count: bits 0-14 count - 1; count 1 to
 *                 GLOBAL_MAX_ROWS_PER_COMPRESSION (32767); bit 15 unused
 *   value: the `value_len` high bytes of the word, low byte first; the word
 *          is the float32 bits (4 bytes) when narrow=1, else the double
 *          bits (8 bytes); its other, low bytes are 0. The float32 value
 *          widens back bit-for-bit
 */
typedef struct AFCBlockRLE
{
	uint32 count;
	bool narrow;
	uint8 value_len;
	uint64 double_value;
	uint32 float_value;
} AFCBlockRLE;

extern void afc_block_rle_init_double(AFCBlockRLE *block, uint32 count, uint64 double_value);
extern void afc_block_rle_init_float(AFCBlockRLE *block, uint32 count, uint32 float_value);

static inline uint64
afc_block_rle_value_double(const AFCBlockRLE *block)
{
	return block->double_value;
}

static inline uint32
afc_block_rle_value_float(const AFCBlockRLE *block)
{
	return block->float_value;
}

/*
 * AFC_BT_RAW -- `count` values stored verbatim (or narrowed).
 *
 *   uint8 lead:
 *     bits  0-2   block_type = 1
 *     bit   3     narrow
 *     bits  4-7   unused
 *   uint8 count: count - 1; count 1 to 256
 *   body: count * 4 bytes of float32 bits when narrow=1, else
 *         count * 8 bytes of double bits; little-endian words
 */
typedef struct AFCBlockRAW
{
	uint32 count;
	bool narrow;
	uint8 *body;
	size_t body_size;
} AFCBlockRAW;

extern void afc_block_raw_init(AFCBlockRAW *block, uint32 count, bool narrow, uint8 *body);

/*
 * AFC_BT_DICT_RAW -- dictionary of RAW values
 *
 *  - `K` keys stored verbatim
 *  - `count` indices into the keys
 *  - the indices packed at `W_idx` bits using FastLanes packing
 *  - `narrow` is 1 when the keys are float32 bits, else 0 for double bits.
 *  - `zigzag_idxs` is 1 when the indices are zigzag encoded
 *
 * Note: this encoding is used when the dictionary keys cannot be encoded as
 *       decimals. if the keys can be encoded as decimal integers, the DICT_DEC
 *       encoding is used instead (AFC_BT_DICT_DEC)
 *
 *   uint8 lead:
 *     bits  0-2   block_type = 2
 *     bit   3     narrow
 *     bit   4     zigzag_idxs
 *     bits  5-7   W_idx - 1; W_idx 1 to 8
 *   uint8 count: count - 1; count 1 to 256
 *   uint8 K:     K - 1; K 2 to AFC_DICT_K_CEIL (128); bit 7 unused
 *   keys:    K * 4 bytes of float32 bits when narrow=1, else
 *            K * 8 bytes of double bits; little-endian words
 *   indices: count values packed at `W_idx` bits, where the zigzag
 *            values use FL_ELEM_W16, and the raw values use FL_ELEM_W8
 *            for the FastLanes packing
 */
typedef struct AFCBlockDICT
{
	uint32 count;
	uint16 K;
	uint8 W_idx;
	bool zigzag_idxs;
	bool narrow;
	uint8 *keys_body;
	uint8 *idx_body;
	size_t packed_keys_size;
	size_t packed_idx_size;
} AFCBlockDICT;

extern void afc_block_dict_init(AFCBlockDICT *block, uint32 count, uint16 K, bool narrow,
								uint8 W_idx, bool zigzag_idxs, uint8 *keys_body, uint8 *idx_body);

#define AFC_SCALAR_SLOT_BYTES 8
#define AFC_FL_PACKED_MAX_BYTES 4096
#define AFC_CORR_SECTION_MAX_BYTES                                                                 \
	(1 + AFC_FIXED_BLOCK_MAX_COUNT + AFC_FIXED_BLOCK_MAX_COUNT * sizeof(uint64))

/*
 * the common correction section of AFC_BT_DECIMAL and AFC_BT_DICT_DEC
 *
 * a decimal encoding stores one pair (e, f) for the whole block and one
 * integer per value. the integer is value * 10^e / 10^f, rounded, and
 * decodes as integer * 10^f * 10^-e.
 *
 * most integers decode back to the value's exact bits.
 * two kinds of value do not:
 *
 *   miss:   the integer decodes to a different value, usually one unit in
 *           the last place (ULP) away because the decode rounds. rarely it
 *           is farther, for example when the integer rounds to 0
 *
 *   filler: a value with no integer (negative zero, an infinity, a NaN, or
 *           out of range). it is stored in two parts:
 *             integers:    0 at its position, so it decodes to the value of
 *                          the block's smallest integer
 *             corrections: a code for the difference from those decoded
 *                          bits to the value's bits
 *
 * for each such position the section stores a correction value that turns
 * the decoded bits into the value's bits.
 *
 * (see more explanation in the README.md file)
 *
 * - `m` is the number of corrected positions (value indices, or key indices in AFC_BT_DICT_DEC).
 * - `W_pd` and `W_c` are the bit widths of the largest position delta and the largest code.
 *
 *   position deltas: `m` entries packed at `W_pd` bits with FL_ELEM_W8, one per
 *           corrected position in increasing order: the first entry is the
 *           first corrected position, every further entry is the distance to the
 *           previous corrected position (at least 1).
 *           `W_pd` is the bit width of the largest entry
 *   uint8:  `W_c`, 0 to 64; at most 32 on a float32 stream
 *   corrections: `m` corrections packed at `W_c` bits, using the smallest
 *           FastLanes element width that holds `W_c`
 */
typedef struct AFCCorrSection
{
	uint16 m;
	uint8 W_pd;
	uint8 W_c;
	uint8 *position_deltas_body;
	uint8 *corrections_body;
	size_t packed_position_deltas_size;
	size_t packed_corrections_size;
} AFCCorrSection;

static inline size_t
afc_corr_section_size(const AFCCorrSection *sec)
{
	return sec->m > 0 ? 1 + sec->packed_position_deltas_size + sec->packed_corrections_size : 0;
}

/*
 * AFC_BT_DECIMAL -- values stored as decimals using the (e, f) scaling factor.
 *
 * The `row` is the lookup value pointing to a given row of afc_ef_array in afc_ef_array.h.
 * with the `row` index we can get e = afc_ef_array[row].e and  f = afc_ef_array[row].f
 * for the double values. For float values, the `row` is used to store `d` in the pair
 * (d, 0).
 *
 * - `count` is the number of values in the block
 * - `W_int` is the bit width of the packed integer offsets from base
 * - `W_pd` is the bit width of the position deltas of the correction positions
 * - `base` is the base value for the integer component of the decimals
 * - `base_len` is the stored length of the base with the variable length encoding
 * - `integers` is the integer part of the encoded decimals, minus base
 *
 *   uint8 lead:
 *     bits  0-2   block_type = 3
 *     bit   3     skip_corrections: 1 when the block has no correction section
 *     bits  4-7   `W_pd` of the correction section, 0 to 8; 0 when
 *                 skip_corrections=1
 *   uint8 count: count - 1; count 1 to 256
 *   uint8 W_int: 0 to 64; bit 7 unused; at most 32 on a float32 stream
 *   uint8 row:   the pair array row, 0 to AFC_EF_ARRAY_ROWS - 1 (239); on a
 *                float32 stream the digit count d, 0 to 10, of the pair (d, 0)
 *   uint8 base_len: 0 to 8, at most 4 on a float32 stream;
 *   base:        base_len bytes, two's complement, sign-extended   [omitted when 0]
 *   integers:    count values (enc - base) packed at W_int bits, using the
 *                smallest FastLanes element width that holds W_int
 *   corrections: absent when skip_corrections=1, otherwise
 *     uint8 m - 1; m 1 to count
 *     the correction section over the count values
 */
typedef struct AFCBlockDEC
{
	uint32 count;
	uint8 row;
	uint8 W_int;
	uint8 base_len;
	uint8 *base_body;
	uint8 *int_body;
	size_t packed_int_size;
	AFCCorrSection corr;
} AFCBlockDEC;

extern void afc_block_dec_init(AFCBlockDEC *block, uint32 count, uint8 row, uint8 W_int, int64 base,
							   uint8 base_len, uint8 *base_body, uint8 *int_body, uint16 m,
							   uint8 W_pd, uint8 W_c, uint8 *section);

/*
 * AFC_BT_DICT_DEC -- dictionary encoding applied on the decimal values
 *
 * - `K` keys stored as decimal integers
 * - `count` is the number of values in the block
 * - `W_idx` is the bit width of the packed indices into the keys
 * - `W_key` is the bit width of the packed integer offsets from key_base
 * - `W_pd` is the bit width of the position deltas of the correction positions
 * - `key_base` is the base value for the integer component of the dictionary keys
 * - `key_base_len` is the stored length of the key_base with the variable length encoding
 * - `zigzag_idxs` is 1 when the indices are zigzag encoded
 * - `row` has the same meaning as in AFC_BT_DECIMAL
 *
 *   uint8 lead:
 *     bits  0-2   block_type = 4
 *     bit   3     skip_corrections: 1 when the block has no correction section
 *     bit   4     zigzag_idxs
 *     bits  5-7   W_idx - 1; W_idx 1 to 8
 *   uint8 count: count - 1; count 1 to 256
 *   uint8 K:     K - 1; K 2 to AFC_DICT_K_CEIL (128); bit 7 unused
 *   uint8 W_key: 0 to 64; bit 7 unused; at most 32 on a float32 stream
 *   uint8 row:   the pair array row, 0 to AFC_EF_ARRAY_ROWS - 1 (239); on a
 *                float32 stream the digit count d, 0 to 10, of the pair (d, 0)
 *   uint8 key_base_len: bits 0-3 key_base_len, 0 to 8, at most 4 on a float32
 *                stream
 *   key_base:    key_base_len bytes, two's complement, sign-extended
 *                                                                 [omitted when 0]
 *   keys:        K values (key - key_base) packed at W_key bits, using the
 *                smallest FastLanes element width that holds W_key
 *   indices:     count values packed at W_idx bits, where the zigzag
 *                values use FL_ELEM_W16, and the raw values use FL_ELEM_W8
 *                for the FastLanes packing
 *   corrections: absent when skip_corrections=1, otherwise
 *     uint8 m - 1; m 1 to K
 *     uint8 W_pd: 0 to 7
 *     the correction section over the K keys
 */
typedef struct AFCBlockDICTDEC
{
	uint32 count;
	uint16 K;
	uint8 W_idx;
	bool zigzag_idxs;
	uint8 row;
	uint8 W_key;
	uint8 key_base_len;
	uint8 *key_base_body;
	uint8 *keys_body;
	uint8 *idx_body;
	size_t packed_keys_size;
	size_t packed_idx_size;
	AFCCorrSection corr;
} AFCBlockDICTDEC;

extern void afc_block_dictdec_init(AFCBlockDICTDEC *block, uint32 count, uint16 K, uint8 W_idx,
								   bool zigzag_idxs, uint8 row, uint8 W_key, int64 key_base,
								   uint8 key_base_len, uint8 *key_base_body, uint8 *keys_body,
								   uint8 *idx_body, uint16 m, uint8 W_pd, uint8 W_c,
								   uint8 *section);

/*
 *AFC_BT_ALP_RD -- ALP_RD block
 *
 *   values split into a left part (the top l bits of the word) and a
 *   right part (the low r bits). The word is the double's bits, or the
 *   float32 bits when narrow=1 (B = 64 or 32 bits, r = B - l).
 *
 * - `count` is the number of values in the block
 * - `K` is the number of distinct keys in the dictionary
 * - `keys` is the left parts of the keys, packed with FastLanes
 * - `indices` is the indices into the keys, packed at bitwidth(K-1) bits with FastLanes
 * - the right parts are stored verbatim
 *
 *   uint8 lead:
 *     bits  0-2   block_type = 5
 *     bit   3     narrow
 *     bits  4-7   unused
 *   uint8 count: count - 1; count 1 to 256
 *   uint8 l:     1 to B - 1; bits 6-7 unused
 *   uint8 K:     K - 1; K 1 to min(count, 128); bit 7 unused
 *   keys:    K left parts packed at l bits, using the smallest FastLanes
 *            element width that holds l
 *   indices: count values packed at he bit width of (K - 1) bits with
 *            FL_ELEM_W8                                [omitted when K = 1]
 *   right:   count values packed at r bits, using the smallest FastLanes
 *            element width that holds r
 */
typedef struct AFCBlockRD
{
	uint32 count;
	bool narrow;
	uint8 l;
	uint16 K;
	uint8 *keys_body;
	uint8 *idx_body;
	uint8 *right_body;
	size_t packed_keys_size;
	size_t packed_idx_size;
	size_t packed_right_size;
} AFCBlockRD;

extern void afc_block_rd_init(AFCBlockRD *block, uint32 count, bool narrow, uint8 l, uint16 K,
							  uint8 *keys_body, uint8 *idx_body, uint8 *right_body);

typedef union AFCBlockData
{
	AFCBlockRLE rle;
	AFCBlockRAW raw;
	AFCBlockDICT dict;
	AFCBlockDEC dec;
	AFCBlockDICTDEC dictdec;
	AFCBlockRD rd;
} AFCBlockData;

typedef struct AFCBlock
{
	AFCBlockType type;
	AFCBlockData data;
	struct AFCBlock *next;
} AFCBlock;

extern void afc_free_blocks(AFCBlock *block);
extern size_t afc_total_block_size(AFCBlock *block);
extern bool afc_serialize_blocks(AFCBlock *block, uint8 *dest, size_t max_size);
extern size_t afc_decompress_blocks_double(uint32 num_blocks, StringInfo si, uint8 *dest,
										   uint8 *scratch_buffer, size_t max_elements);
extern size_t afc_parse_one_block(AFCBlock *block, StringInfo si);
extern size_t afc_decompress_one_block_double(const AFCBlock *block, uint8 *dest,
											  uint8 *scratch_buffer);

extern size_t afc_parse_one_block_float(AFCBlock *block, StringInfo si);
extern size_t afc_decompress_blocks_float(uint32 num_blocks, StringInfo si, uint8 *dest,
										  uint8 *scratch_buffer, size_t max_elements);
extern size_t afc_decompress_one_block_float(const AFCBlock *block, uint8 *dest,
											 uint8 *scratch_buffer);
