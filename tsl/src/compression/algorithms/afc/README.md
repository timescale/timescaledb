# Adaptive Floating Point Compressor (AFC)

This compressor works on floating point numbers, and supports both `float`
and `double` types. The input is divided into blocks, and the compressor
chooses an encoding method for each block separately similar to the
Adaptive Integer Compressor (AIC). This allows for flexibility in encoding,
enabling the compressor to mix different encoding methods within the same stream.

The design goals of the Adaptive Floating Point Compressor (AFC) are:

- better decompression speed than Gorilla
- utilize vectorizable algorithms like ALP and FastLanes
- better handle a wide range of data distributions than Gorilla
- better tolerate small batch sizes than Gorilla
- better compression speed than Gorilla

The AFC compressor is built on top of shared code with the AIC compressor, and
it utilizes the fastlanes library, the common dictionary code and the handling of
validity (NULLs). The maximum block size for fixed-length blocks is (256 elements).
The `RLE`  repetition counts are only limited by the maximum element count in the
batch (`GLOBAL_MAX_ROWS_PER_COMPRESSION`).

The compressor separates the NULLs and the valid values into two separate streams.
When there are no NULLs, the NULL stream (called validity) is completely omitted.
The valid value stream only contains valid values, so when NULLs are present, the
NULL stream has a bit for every input, while the value stream only contains the
non-NULL entries.

During decompression, the decompressor takes the NULL (validity) and the
value stream and merges them back via back-scatter.

# The algorithm(s)

Similar to AIC, the new compressor will run an analysis on the buffered data in 256 element blocks. Based on the analysis,
it decides which of the following compressors to use for the block:

- RLE
- Dictionary of floating point values
- ALP
- ALP on top of the dictionary
- ALP_RD
- RAW

Please find a short introduction of the ALP and ALP_RD algorithms below. The long version can be found
in [ALP: Adaptive Lossless floating-Point Compression](https://ir.cwi.nl/pub/33334/33334.pdf)

## Our ALP and ALP_RD

The ALP algorithm is based on the observation, that the majority of the floating point numbers are originally decimals that can
be represented by an integer plus a power of ten scaling factor. The paper describes a smart way to find the best parameters.
The parameters that it calls the (e,f) pair are two exponents of ten: the value is multiplied by 10^e and by 10^-f. The `e` scales
the value to an integer, `f` removes trailing decimal zeros so the integer stays small. Both are applied as multiplications by
precomputed powers of ten, because a multiplication is cheaper than a division.

The ALP algorithm checks if the original `v` value is equal to `decode(encode(v))` based on the (e,f) pair. If it is, then the
value can be represented by the (e,f) pair and an integer, otherwise it will be stored verbatim as an exception. ALP tries to
find the (e,f) pair that is cheapest to use across the block, considering the bit width of the integers and the cost of the exceptions.

The ALP_RD algorithm is a fallback for the cases when the original floating point numbers are not decimals, and the ALP algorithm
cannot find a suitable (e,f) pair. The ALP_RD algorithm splits the floating point numbers into a left and right part, where the left
part contains the exponent and potentially a few bits of the mantissa. This is based on the observation, that this left part often
the same, or low-cardinality for the subsequent floating point numbers. This is conceptually similar to what Gorilla does.

I departed from the original ALP and ALP_RD algorithms in a few ways, because of:

- Our batch size is much smaller than the ALP paper is using. The maximum batch size is 32,767 elements and the default is 1000. This includes NULLs, so in practice the valid elements can be much smaller, even with full batches. Often we don't have full batches, because of multiple factors. For this reason we use a different sampling strategy.
- The ALP paper proposed a brute force search for the best parameters on a sample taken from the batch. I found a better way to find the best parameters, that takes a few steps the majority of the time instead of hundreds.
- The ALP paper glossed over the difference between the 32bit and 64bit floating point numbers. I found that we can further simplify the parameter search for 32bit floats.
- The paper's ALP_RD estimates the cut from a sample of a row group and keeps at most 8 left parts in its dictionary, storing every other left part as an exception. Ours chooses the cut for each block from exact byte counts over all possible cuts, computed in one pass, and allows up to 128 left parts, so no exceptions are needed.
- I found that, when the `decode(encode(v))` round trip fails, the difference between `v` and `decode(encode(v))` is often very small. So the original proposal of storing them verbatim is wasteful. In our version, we store the difference, instead of the original value.

## Why the (e,f) pair matters: the value 0.3

There are seemingly equivalent (e,f) pairs where the difference between them is the same, but one can do the correct round trip
and the other cannot.

The decimal value `0.3` doesn't have an exact binary representation. The duoble value stores it as  0.299999999999999988897769753748434595763683319091796875.

Two pairs with one decimal place (the `e-f` difference) give the same integer, 3, but only one of them decodes back to the original:

| pair (e,f) | encode | integer | decode | back to 0.3? |
|---|---|---|---|---|
| (1,0) | 0.3 * 10^1 = 3.0 | 3 | 3 * 10^-1 = 0.30000000000000004 | no, one ULP too high |
| (14,13) | 0.3 * 10^14 * 10^-13 = 3.0 | 3 | 3 * 10^13 * 10^-14 = 0.3 | yes |

The decode ends with a multiplication by the stored double for 10^-e. For `e>0` the double is never exact, and each exponent
misses in its own direction. The stored 10^-1 is slightly too large, so (1,0) lands one ULP above 0.3. The stored
10^-14 is almost exact, so (14,13) lands on 0.3. The larger `f` scales the product back down, so both pairs store the
same integer. For this reason our (e,f) search starts at exponent 14.

# Main design decisions

The RLE sequence is captured early in the buffering stage, so we can spare the time of further analysis. This is because none of
the other algorithms can compress better or faster. The RLE is the only algorithm that may span larger sequences than 256 elements.

The block size is chosen to be 256 elements, so we can utilize the vectorization capabilities of modern CPUs. This follows the
same approach as in AIC, both rely on our FastLanes library, whose maximum block size is 256.

The `double precision` values in a database often come from single precision values, so with a simple check we can detect if
narrowing and then widening the data results in the same value. In this case we can halve the size with very little effort. This
check is used in:

- the repeated constant for the RLE value
- the RAW dictionary values
- the RAW values

The `single precision` values can be represented with an integer and a single parameter if we do the rounding in the double
precision space. A float32 has a 24-bit significand, so x * 10^d stays within double's 53 bits for d ≤ 10. Because `x * 10^d` is
exact in double precision for d ≤ 10, one scaling factor suffices. We store only d, the number of decimal places, as the
pair `(d, 0)`.

## The analysis of double precision values

The RLE check is done during buffering.

The first check in the block is the DICT check which can reduce the work for later analysis. If the values are low cardinality,
and we can use the DICT algorithm to have a value dictionary and a sequence of dictionary indices.

When the DICT check succeeds, we use the lower cardinality data for the (e,f) pair search, otherwise we use the original data.
With this we can spare redundant work.

Based on the (e,f) search results, we decide if the result is better than storing the values as a sequence of RAW values (storing
them verbatim).

If the RAW values are better, we check if ALP_RD is better than RAW. The ALP_RD check is very expensive despite all efforts, that
is why this is only a fallback when nothing worked before.

When the outcome is either RAW, RLE or RAW_DICTIONARY, we do a narrowing check and if it succeeds, we can store the values as
single precision values, which halves the size.

## The analysis of single precision values

The analysis of `single precision` values is similar with only a few differences:

- we do not need a narrowing check
- we do (d,0) search instead of (e,f) search

## Our (e,f) search for double precision values

Our (e,f) search is different from the original ALP paper. The original paper proposed a brute force search for the best (e,f) pair.
We found that we can do a few steps to find the best (e,f) pair, which is much faster.

The (e,f) search in both cases is driven by looking at the relation of the original value `x` and the `decode(encode(x))` value (we
will call this round trip value `y` going forward). If they are equal, then the value can be represented by the (e,f) pair. The
complication is that many values can be represented by multiple (e,f) pairs. So we need to find the (e,f) pair that can represent
the most values in the block.

Our version compares `x` to `y` and distinguishes between three cases:

- `x == y` - the value can be represented by the (e,f) pair, an "exact match"
- abs(`x - y`) where, x and y are neighbouring floats (one ULP apart, the gap between floats at x's magnitude). I will call this a "near miss"
- or otherwise, a "far miss"

Based on the above categories we can reduce the search space for the next (e,f) pair. This reduction is encoded in a jump table,
where each (e,f) combination has different jump locations for the next (e,f) pair to try. The jump table is based on the observation
that if we have a far miss, then we need to increase the scaling factor, and if we have a near miss, then we need to decrease the
scaling factor. The initial (e,f) pair is chosen based on magnitude of the value. This reduces the original brute force search of
190 (e,f) pairs to about 1.1 checks per sample; the vast majority of blocks need at most one per sample.

## Our (d,0) search for single precision values

Our (d,0) search doesn't need a jump table, because it can calculate the scaling factor needed to represent the value as an integer
in a few steps, based on this observation:

- if |x| ≥ 2^31, there is no decimal form
- if 2^23 ≤ |x| < 2^31: x is a whole number, so d = 0
- if |x| < 2^23: we calculate the scaling factor needed such that `x * 10^d` is an integer, where the product stays below `2^23`, and count the trailing decimal zeros of the product.

ALP in contrast proposes a 66 step search per sampled value.

# Common shorthands and definitions

- `correction` - is the additional data needed to reconstruct a floating point number from the
  encoded decimal representation
- `filler` - in the correction context is a special value that cannot be represented at all as
  a decimal, like NaN or Infinity
- `pd` - position delta, the difference between the current position and the previous position
- `W` - the bit width of the packed integers offsets from base
- `W_pd` - the bit width of the position deltas of the correction positions
- `W_c` - the bit width of the corrections
- `narrowing` - the process of checking if a double precision value can be represented as a single precision value without loss of information, the `narrow` flag is used to indicate if the narrowing check succeeded
- `K` - the number of unique values in a block, used for dictionary encoding
- `base` - the base value for the integer component of the decimals, used for bitpacking the integers with an optional base value subtracted
- `base_len` - the stored length of the base with the variable length encoding
- `decimal representation` - the integer and scaling factor representation of a floating point number, where the integer is the integer part of the decimal representation, and the scaling factor is the number of decimal places
- `(e,f) pair` - the two exponents of ten used in the ALP algorithm, where `e` scales the value to an integer, and with `f` together does the scaling such that the rounnd trip arrives to the original value
- `(d,0) pair` - the single exponent of ten used in the ALP algorithm for single precision values, where `d` scales the value to an integer, and `0` indicates that no trailing decimal zeros need to be removed

# The implementation

The AFC's purpose is to compress floating point numbers, yet the arithmetic is done in the integer space.
This is because the integer arithmetic is exact and has no rounding errors. It is also faster and vectorizes
better.

For the wider `double` values the code uses uint64 and for the narrower `float` values it uses uint32.
The code uses only C and not using any assembly or intrinsics, so the compiler can vectorize the code.
This is to maximize portability.

## The corrections

The `decimal representation` of a floating point number is an integer and a scaling factor(s). The scaling factor(s)
are stored per block, so it may happen that some of the values in the block cannot be represented exactly by the
`decimal representation`. As noted above the difference between the original value and the result of the decoding is
often small and hence we can use the (integer) difference to correct this round trip error.

The differences we need to correct the decoded value is called `corrections`. The corrections are stored as integers,
and the bit width of the corrections is determined by the maximum correction value in the block. The `corrections` are
stored in a separate array, and their `positions` are stored as `position deltas` from the previous correction position.
The position deltas are also stored as integers, and their bit width is determined by the maximum position delta in the
block.

There are two kind of `corrections`: the `miss` that is usually a small integer and the `filler` that is usually a
large integer value. The `filler` is used to represent special values that cannot be represented as a decimal, like
NaN or Infinity.

The correction is built in four steps on the bit patterns, read as unsigned integers with wrapping arithmetic:

```
1. difference = value's bits - decoded bits:
   the exact integer difference of the two. when both lie
   on the same side of zero it counts the steps between neighbouring
   doubles, so the usual one-ULP miss gives -1 or +1.
2. flip the difference when the block's sign is -1:
   at each exponent the decode error leans to one side, so most misses
   at that exponent share one sign. ww_decimal_corr_sign[e] turns the
   usual one into -1. the float32 path skips this step
3. zigzag, which maps 0, -1, 1, -2, 2, ... to 0, 1, 2, 3, 4, ...
   it turns the signed difference into a non-negative number that stays
   small when the difference is small, whatever its sign
4. subtract 1
   a corrected position never has difference 0, so zigzag never gives
   0 here. subtracting 1 hands code 0 to the usual miss

resulting codes: difference -1 -> 0, +1 -> 1, -2 -> 2, +2 -> 3, -3 -> 4

example: a double block of the values 0.1, 0.2, 0.3, NaN at the pair
  (e, f) = (1, 0), so an integer decodes as integer * 0.1. the integers
  are 1, 2, 3, and none for the NaN. the smallest, 1, is the base, and
  the integers section holds integer - base: 0, 1, 2, 0.

   miss 0.3 (=3fd3333333333333 as integer):
     integers:    2, so 3, decodes to 3 * 0.1 = 0.30000000000000004
     corrections: 3fd3333333333333 - 3fd3333333333334 = -1,
                  sign +1 keeps -1, zigzag 1, code 0
     decode:      3fd3333333333334 + -1 = 3fd3333333333333

   filler NaN (=7ff8000000000000 as integer):
     integers:    0, so 1, decodes to 1 * 0.1 = 0.1
     corrections: 7ff8000000000000 - 3fb999999999999a = 403e666666666666,
                  zigzag 807ccccccccccccc, code 807ccccccccccccb
     decode:      3fb999999999999a + 403e666666666666 = 7ff8000000000000

 the correction section holds m = 2, the position deltas 2, 1 (W_pd = 2),
 and the codes 0 and 807ccccccccccccb at W_c = 64.

all corrections of a block are packed at one width W_c, the width of the
largest code. a block whose corrections are all usual misses has only
codes 0, W_c = 0, this is stored at zero bytes with FastLanes. one filler
or far miss widens every code of its block, up to the full value width,
as the NaN above forces W_c = 64. the analyzer counts these bytes in the
block's cost and picks another block type when they make it too large.

the decoder reverses the steps: decoded bits + sign * unzigzag(code + 1).
```

## The block types

The compressed output is a sequence of blocks, and there are multiple
block types, each representing a specific encoding methdod. See more
details in `afc_block.h` and `afc_block.c`. The block types are:

- `AFC_BT_RLE` : RLE block
- `AFC_BT_RAW` : RAW data block
- `AFC_BT_DICT_RAW` : Dicttionary of RAW values
- `AFC_BT_DECIMAL` : Values in decimal representation
- `AFC_BT_DICT_DEC` : Dictionary of values in decimal representation
- `AFC_BT_ALP_RD` : ALP_RD block

## Sampling

The sampling frequency is determined in the `ww_analyze.h`. The default
is that we sample every 16th value, but at least 8. If the block has less
than 8 values, we sample all.
