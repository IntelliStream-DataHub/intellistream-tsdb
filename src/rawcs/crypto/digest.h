/* SPDX-License-Identifier: AGPL-3.0-only */
/* The digests S3 clients send, and the base64 they send them in (plan section 10b, M8-g-i).
 *
 * These are here for one purpose: to check that the bytes that arrived are the bytes the client
 * says it sent. `x-amz-checksum-crc32` and friends name the algorithm, and `Content-MD5` names
 * itself, so this gateway has to be able to compute whichever one a client chose. Nothing in this
 * system authenticates anything with any of them -- BLAKE3 does that, keyed, in `hash.h` -- and
 * **MD5 and SHA-1 are present because real clients send them and for no other reason**. Their
 * presence here is not an endorsement of either, and neither is used for anything but agreeing
 * with a client about a transfer.
 *
 * One trap worth stating where it cannot be missed: `x-amz-checksum-crc32` is **CRC-32/ISO-HDLC**
 * (the IEEE 802.3 polynomial, the one zlib and gzip use). It is *not* `iso_crc32c`, which is
 * Castagnoli and is what the store uses internally for its own records. The two are different
 * polynomials over the same width, so an implementation that confused them would pass every test
 * written against itself and disagree with every client in the world.
 *
 * The interface is streaming, because a body arrives in buffers and is never held whole.
 */
#ifndef ISO_CRYPTO_DIGEST_H
#define ISO_CRYPTO_DIGEST_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

/* The algorithms a request may name. The names are S3's, lower-cased: the header itself is
 * `x-amz-checksum-crc32`, and `x-amz-sdk-checksum-algorithm: CRC32` names the same thing.
 *
 * NOTE: the numbers are persistent. A multipart part row and the MPU_PART and MPU_COMPLETE log
 * entries keep one (iso_msg_mpu_ck, plan 10c-vii), so each value is written out and a new algorithm
 * takes the next free number; never renumber one. */
typedef enum {
	ISO_DIGEST_NONE = 0,
	ISO_DIGEST_CRC32 = 1,  /* IEEE 802.3 / ISO-HDLC, 4 bytes -- what botocore defaults to */
	ISO_DIGEST_CRC32C = 2, /* Castagnoli, 4 bytes */
	ISO_DIGEST_SHA1 = 3,   /* 20 bytes */
	ISO_DIGEST_SHA256 = 4, /* 32 bytes */
	ISO_DIGEST_MD5 = 5,    /* 16 bytes -- Content-MD5 only; no `x-amz-checksum-md5` exists */
	/* CRC-64/NVME, 8 bytes. What a current SDK computes when the caller chose nothing, which
	 * since AWS turned request checksums on by default is most uploads in the world
	 * (section 10c-i). */
	ISO_DIGEST_CRC64NVME = 6,
	ISO_DIGEST_MAX,
} iso_digest_alg;

#define ISO_DIGEST_MAX_LEN 32

/* The algorithm's name as S3 spells it in `x-amz-sdk-checksum-algorithm` (upper case), or NULL. */
const char *iso_digest_name(iso_digest_alg alg);
/* The name in the *header* suffix, lower case: `crc32`, `crc32c`, `sha1`, `sha256`, `crc64nvme`. NULL for
 * MD5,
 * which has no `x-amz-checksum-` form, and for NONE. */
const char *iso_digest_suffix(iso_digest_alg alg);
/* How many bytes the algorithm produces; 0 for NONE. */
unsigned iso_digest_len(iso_digest_alg alg);

/* An algorithm by name, case-insensitively, as either spelling. ISO_DIGEST_NONE when it is not one
 * this gateway computes -- which a caller must treat as "refuse", never as "ignore": a client that
 * asked for a checksum asked for the body to be checked. */
iso_digest_alg iso_digest_by_name(const char *name, size_t len);

/* The state of one running digest. Opaque in the sense that matters -- a caller updates and
 * finalises it and never reads a field -- but declared here so it can live in a request struct
 * without an allocation, which is the whole point on a path that runs per request. */
typedef struct {
	iso_digest_alg alg;
	uint64_t len;      /* bytes fed so far; the padding of all three hashes needs it */
	uint32_t crc;      /* CRC32 and CRC32C */
	uint64_t crc64;    /* CRC64NVME */
	uint32_t h[8];     /* SHA-1 uses five, SHA-256 eight, MD5 four */
	uint8_t block[64]; /* the partial block not yet compressed */
	unsigned used;     /* bytes in `block` */
} iso_digest;

/* Start one. An unsupported algorithm is a programming error here, not an input error: the caller
 * refuses it at the door with `iso_digest_by_name`. */
void iso_digest_init(iso_digest *d, iso_digest_alg alg);
void iso_digest_update(iso_digest *d, const void *buf, size_t len);
/* Writes `iso_digest_len(alg)` bytes into `out`, which must have room for ISO_DIGEST_MAX_LEN. The
 * digest is finished: update it again and the answer is nonsense. */
void iso_digest_final(iso_digest *d, uint8_t *out);

/* One shot, for a caller that has the whole buffer. */
void iso_digest_buf(iso_digest_alg alg, const void *buf, size_t len, uint8_t *out);

/* ------------------------------------------------------------------ combining CRCs (plan 10c-vii)
 *
 * The CRC of A||B from the CRC of A, the CRC of B and the length of B, which is how a multipart
 * upload's whole-object checksum is had from its parts' without reading a byte of them again.
 * Only the three CRCs combine; SHA-1 and SHA-256 do not, and S3 defines them COMPOSITE only.
 */

/* Whether `alg` can be combined: CRC32, CRC32C and CRC64NVME. */
bool iso_digest_combinable(iso_digest_alg alg);

/* A running fold of parts' CRCs, in order. Starts as the CRC of nothing (zero for all three).
 * `pow` is x^(2^k) mod P for k = 0..ISO_CRC_POW_MAX-1, built once at init; `last_*` keeps the
 * shift of the most recent part length, because nearly every part of an upload is the same size
 * and the shift is then one multiplication rather than up to sixty-four. */
#define ISO_CRC_POW_MAX 67 /* x^(8 * len) for any 64-bit len: bits 3..66 */
typedef struct {
	iso_digest_alg alg;
	unsigned width;   /* 32 or 64 */
	uint64_t poly;    /* the reflected polynomial */
	uint64_t crc;     /* the fold so far, as a value (not bytes) */
	uint64_t len;     /* bytes folded so far; wraps past 2^64, which no object reaches */
	uint64_t last_len;
	uint64_t last_shift;
	bool have_last;
	uint64_t pow[ISO_CRC_POW_MAX];
} iso_crc_combiner;

/* Start a fold. `alg` must be combinable (a programming error otherwise, as for init). */
void iso_crc_combine_init(iso_crc_combiner *c, iso_digest_alg alg);
/* Append a part: `crc` is its checksum as iso_digest_final writes it (big-endian bytes,
 * iso_digest_len(alg) of them) and `len` the number of bytes it was computed over. */
void iso_crc_combine_add(iso_crc_combiner *c, const uint8_t *crc, uint64_t len);
/* The fold's checksum, as iso_digest_final writes it. The fold may go on afterwards. */
void iso_crc_combine_final(const iso_crc_combiner *c, uint8_t *out);

/* ------------------------------------------------------------------ HMAC, and SigV4's key
 *
 * HMAC-SHA256 is here because SigV4 is built out of it and nothing else in this system needs it.
 * As with MD5 and SHA-1 above, its presence is compatibility with what S3 clients do and not a
 * recommendation: the cluster's own frames are authenticated with keyed BLAKE3.
 */

#define ISO_HMAC_SHA256_LEN 32

void iso_hmac_sha256(const void *key, size_t key_len, const void *data, size_t len,
		     uint8_t out[ISO_HMAC_SHA256_LEN]);

/* SigV4's signing key: `HMAC(HMAC(HMAC(HMAC("AWS4"+secret, date), region), service),
 * "aws4_request")`, where `date` is `yyyymmdd` in UTC.
 *
 * It lives here, beside the primitive it is made of, because **both** halves of the system need
 * the same function and neither is a natural owner: the metadata service derives it because it is
 * the only place that holds the secret, and the gateway verifies with it because it is the only
 * place that sees a request. That split is the point -- the key is scoped to one day, one region
 * and one service, so a gateway holding one cannot sign for another day and the secret never
 * travels. `secret` is the secret access key exactly as a client has it, without the `AWS4`
 * prefix, which this adds.
 */
void iso_sigv4_signing_key(const char *secret, const char *date, const char *region,
			   const char *service, uint8_t out[ISO_HMAC_SHA256_LEN]);

/* ------------------------------------------------------------------ base64
 *
 * Every one of these headers carries its value base64-encoded, so the decoder reads
 * attacker-controlled text. It is strict on purpose: exactly the padding the encoding calls for,
 * no whitespace, no alternative alphabet, and the decoded length must be what the caller expected.
 * A decoder that accepts `AAAA=` and a client that sends it do not agree about what was checked,
 * and disagreeing quietly is the failure this whole step exists to stop.
 */

/* Decode `len` characters into `out`, which has room for `cap` bytes. False on any character that
 * is not in the alphabet, on padding in the wrong place or the wrong amount, on a length that is
 * not a multiple of four, and on a result that would not fit. `*out_len` is what was written. */
bool iso_base64_decode(const char *text, size_t len, uint8_t *out, size_t cap, size_t *out_len);

/* Encode `len` bytes into `out`, NUL-terminated. `cap` must be at least
 * `ISO_BASE64_ENCODED_LEN(len)`; returns false if it is not. */
#define ISO_BASE64_ENCODED_LEN(n) (((n) + 2) / 3 * 4 + 1)
bool iso_base64_encode(const void *buf, size_t len, char *out, size_t cap);

#endif /* ISO_CRYPTO_DIGEST_H */
