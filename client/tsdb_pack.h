/* SPDX-License-Identifier: Apache-2.0 */
/*
 * The packed body of an INSERT_VALUES frame (flags & TSDB_PACKED), shared by
 * tsdbd and the C client.
 *
 * Inserts are mostly regular clocks and sensor readings: timestamps that
 * advance by one step, values whose high bytes rarely change. A cheap reshape
 * makes them compress several times better than as raw arrays:
 *
 *   timestamps   zigzag deltas from the previous row (the first from 0), LEB128 varints
 *   values       byte planes: byte 0 of every value, then byte 1, ... (bool: one plane)
 *   valid        the bitmap, unchanged (with TSDB_VALID)
 *   series       zigzag varints of the wrapping 64-bit difference from the previous id (the first from 0), with
 *                TSDB_MANY_SERIES: ids are u64 (protocol 11), and any two differ by some wrapping delta that
 *                fits 10 varint bytes
 *
 * and the whole is one zstd frame. On the wire, after the 16-byte header:
 *
 *   u32 raw_len (bytes of the reshaped body), then the zstd frame
 */
#ifndef TSDB_PACK_H
#define TSDB_PACK_H

#include <stddef.h>
#include <stdint.h>

/* The largest reshaped body of n rows: what an encoder needs and a decoder accepts. */
size_t tsdb_pack_raw_bound(size_t n, unsigned type, int valid, int many);

/* Reshapes rows into out (tsdb_pack_raw_bound bytes); returns its length.
 * values in the wire layout of `type` (bool: one byte each). */
size_t tsdb_pack_reshape(size_t n, unsigned type, const int64_t *ts, const void *values, const uint8_t *valid,
                         const uint64_t *series, uint8_t *out);

/* Undoes tsdb_pack_reshape into the plain wire arrays (ts 8-aligned).
 * Returns 0, or -1 when the body does not hold n rows exactly. */
int tsdb_pack_unshape(const uint8_t *in, size_t len, size_t n, unsigned type, int valid, int many, int64_t *ts,
                      uint8_t *values, uint8_t *valid_out, uint64_t *series);

/* Splits tsdb_pack_unshape for routed many-series frames: decodes timestamps and series ids (validating the whole
 * body's exact length) and records the byte offset of the value planes in *vals_off, without transposing values yet. */
int tsdb_pack_unshape_meta(const uint8_t *in, size_t len, size_t n, unsigned type, int valid, int many, int64_t *ts,
                           uint64_t *series, size_t *vals_off);

/* Completes value byte-plane transposition and optional valid-bitmap copy after tsdb_pack_unshape_meta succeeded. */
void tsdb_pack_unshape_values(const uint8_t *in, size_t vals_off, size_t n, unsigned type, int valid, uint8_t *values,
                              uint8_t *valid_out);

#endif
