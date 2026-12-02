/* SPDX-License-Identifier: AGPL-3.0-only */
#include "crypto/hash.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common/clock.h"
#include "common/cpu.h"
#include "common/hex.h"
#include "common/util.h"
#include "crypto/blake3_vectors.h"

ISO_STATIC_ASSERT(ISO_HASH_LEN == BLAKE3_OUT_LEN, "digest length must match BLAKE3_OUT_LEN");
ISO_STATIC_ASSERT(ISO_HASH_KEY_LEN == BLAKE3_KEY_LEN, "key length must match BLAKE3_KEY_LEN");

void iso_hash_buf(iso_hash *out, const void *buf, size_t len)
{
	blake3_hasher h;
	blake3_hasher_init(&h);
	blake3_hasher_update(&h, buf, len);
	blake3_hasher_finalize(&h, out->b, ISO_HASH_LEN);
}

uint64_t iso_hash_64(const void *buf, size_t len)
{
	iso_hash h;
	iso_hash_buf(&h, buf, len);
	return iso_hash_to_64(&h);
}

uint32_t iso_hash_32(const void *buf, size_t len)
{
	iso_hash h;
	iso_hash_buf(&h, buf, len);
	return iso_hash_to_32(&h);
}

void iso_hasher_init(iso_hasher *st)
{
	blake3_hasher_init(&st->h);
}

void iso_hasher_init_keyed(iso_hasher *st, const uint8_t key[ISO_HASH_KEY_LEN])
{
	blake3_hasher_init_keyed(&st->h, key);
}

void iso_hasher_update(iso_hasher *st, const void *buf, size_t len)
{
	blake3_hasher_update(&st->h, buf, len);
}

void iso_hasher_final(iso_hasher *st, iso_hash *out)
{
	blake3_hasher_finalize(&st->h, out->b, ISO_HASH_LEN);
}

void iso_hasher_final_xof(iso_hasher *st, void *out, size_t outlen)
{
	blake3_hasher_finalize(&st->h, out, outlen);
}

void iso_hash_keyed(iso_hash *out, const uint8_t key[ISO_HASH_KEY_LEN], const void *buf,
		    size_t len)
{
	blake3_hasher h;
	blake3_hasher_init_keyed(&h, key);
	blake3_hasher_update(&h, buf, len);
	blake3_hasher_finalize(&h, out->b, ISO_HASH_LEN);
}

void iso_hash_mac16(uint8_t out[16], const uint8_t key[ISO_HASH_KEY_LEN], const void *hdr,
		    size_t hdrlen, const void *payload, size_t paylen)
{
	/* The header is hashed with its own mac field zeroed by the caller, then the payload, so
	 * the MAC covers the framing and the bytes together and a frame cannot be re-pointed at a
	 * different payload. */
	blake3_hasher h;
	blake3_hasher_init_keyed(&h, key);
	blake3_hasher_update(&h, hdr, hdrlen);
	if (paylen)
		blake3_hasher_update(&h, payload, paylen);

	uint8_t full[ISO_HASH_LEN];
	blake3_hasher_finalize(&h, full, sizeof full);
	memcpy(out, full, 16);
	iso_memzero(full, sizeof full);
}

bool iso_hash_mac16_verify(const uint8_t mac[16], const uint8_t key[ISO_HASH_KEY_LEN],
			   const void *hdr, size_t hdrlen, const void *payload, size_t paylen)
{
	uint8_t want[16];
	iso_hash_mac16(want, key, hdr, hdrlen, payload, paylen);
	bool ok = iso_ct_eq(want, mac, sizeof want);
	iso_memzero(want, sizeof want);
	return ok;
}

void iso_hash_derive_key(void *out, size_t outlen, const char *context, const void *key_material,
			 size_t key_len)
{
	blake3_hasher h;
	blake3_hasher_init_derive_key(&h, context);
	blake3_hasher_update(&h, key_material, key_len);
	blake3_hasher_finalize(&h, out, outlen);
}

char *iso_hash_hex(char *out, const iso_hash *h)
{
	return iso_hex_encode(out, ISO_HASH_HEX_LEN, h->b, ISO_HASH_LEN);
}

bool iso_hash_parse_hex(iso_hash *h, const char *hex)
{
	return iso_hex_decode_exact(h->b, ISO_HASH_LEN, hex);
}

char *iso_hash_short(char *out, const iso_hash *h)
{
	return iso_hex_encode(out, 9, h->b, 4);
}

/* ------------------------------------------------------------------ the check (section 26k)
 *
 * The dispatcher's mask and its bits, which are private to blake3_dispatch.c and copied here: a
 * unit test holds them to it through `blake3_simd_degree`, which answers from the same mask. */

extern _Atomic int g_cpu_features;
size_t blake3_simd_degree(void);

#define B3_SSE2 (1 << 0)
#define B3_SSSE3 (1 << 1)
#define B3_SSE41 (1 << 2)
#define B3_AVX (1 << 3)
#define B3_AVX2 (1 << 4)
#define B3_AVX512F (1 << 5)
#define B3_AVX512VL (1 << 6)
#define B3_UNDEFINED (1 << 30)

static const char *hash_level = "detected";

static int b3_detected(void)
{
	return 0;
}

static void b3_level_fn(const uint8_t *key, const char *context, const void *in, size_t len,
			uint8_t *out, size_t outlen)
{
	blake3_hasher h;
	if (key)
		blake3_hasher_init_keyed(&h, key);
	else if (context)
		blake3_hasher_init_derive_key(&h, context);
	else
		blake3_hasher_init(&h);
	blake3_hasher_update(&h, in, len);
	blake3_hasher_finalize(&h, out, outlen);
}

size_t iso_hash_ladder(iso_hash_kernel *out)
{
	(void)b3_detected();
	out[0] = (iso_hash_kernel){ "detected", 0, true, b3_level_fn };
	return 1;
}

static bool b3_check_level(const iso_hash_kernel *k, const uint8_t *input, iso_kcheck *out)
{
	static const char *const modes[] = { "plain", "keyed", "derive_key" };
	uint8_t key[BLAKE3_KEY_LEN];
	memcpy(key, BLAKE3_VEC_KEY, sizeof key);
	bool ok = true;
	for (size_t i = 0; ok && i < BLAKE3_VECTOR_COUNT; i++) {
		const blake3_vector *v = &blake3_vectors[i];
		const char *hex[3] = { v->hash, v->keyed_hash, v->derive_key };
		for (unsigned m = 0; ok && m < 3; m++) {
			uint8_t want[BLAKE3_VEC_XOF_BYTES], got[BLAKE3_VEC_XOF_BYTES];
			if (!iso_hex_decode_exact(want, sizeof want, hex[m]))
				continue;
			k->fn(m == 1 ? key : NULL, m == 2 ? BLAKE3_VEC_CONTEXT : NULL, input,
			      v->input_len, got, sizeof got);
			if (memcmp(got, want, sizeof want) == 0)
				continue;
			ok = false;
			size_t at = 0;
			while (at < sizeof got && got[at] == want[at])
				at++;
			if (!out->why[0])
				snprintf(out->why, sizeof out->why,
					 "the %s BLAKE3 kernels disagree with the official vectors: %s "
					 "over %zu bytes, output byte %zu",
					 k->name, modes[m], v->input_len, at);
		}
	}
	return ok;
}

void iso_hash_check(const iso_hash_kernel *k, size_t n, iso_kcheck *out)
{
	uint64_t t0 = iso_now_ns();
	memset(out, 0, sizeof *out);
	static const iso_hash_kernel portable = { "detected", 0, true, b3_level_fn };
	const iso_hash_kernel *ref = n ? &k[n - 1] : &portable;
	iso_strlcpy(out->family, "blake3", sizeof out->family);
	iso_strlcpy(out->reference, ref->name, sizeof out->reference);
	iso_strlcpy(out->preferred, n ? k[0].name : ref->name, sizeof out->preferred);
	out->chosen_index = n ? (unsigned)(n - 1) : 0;

	size_t max = 0;
	for (size_t i = 0; i < BLAKE3_VECTOR_COUNT; i++)
		if (blake3_vectors[i].input_len > max)
			max = blake3_vectors[i].input_len;
	uint8_t *input = iso_xmalloc(max + 1);
	for (size_t j = 0; j < max; j++)
		input[j] = (uint8_t)(j % 251);

	if (!b3_check_level(ref, input, out)) {
		out->reference_failed = true;
		iso_strlcpy(out->failed[out->n_failed++], ref->name, sizeof out->failed[0]);
	}
	out->n_checked = 1;
	free(input);
	iso_strlcpy(out->chosen, n ? k[out->chosen_index].name : ref->name, sizeof out->chosen);
	out->ns = iso_now_ns() - t0;
}

void iso_hash_use(const iso_hash_kernel *k)
{
	hash_level = k ? k->name : "detected";
}

const char *iso_hash_impl(void)
{
	return hash_level;
}
