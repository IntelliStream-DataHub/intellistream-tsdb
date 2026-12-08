/* SPDX-License-Identifier: Apache-2.0 */
/* The packed INSERT_VALUES body (see tsdb_pack.h). */
#include "tsdb_pack.h"

#include "tsdb_protocol.h"

#include <string.h>

#if defined(__AVX2__)
#include <immintrin.h>
#elif defined(__SSE2__)
#include <emmintrin.h>
#endif

/* Tile width for L1D-resident byte-plane transpose: 1024 values * 8 planes = 8 KiB, with a 64-byte pad per row so
 * the 8 plane buffers never alias in an 8-way 32 KiB L1D cache (4 KiB set stride). When plane stride n is not a
 * multiple of 512 bytes, the planes naturally stagger across L1D sets and we transpose directly without the tile copy. */
#define PACK_TILE 1024u
#define PACK_TILE_STRIDE (PACK_TILE + 64u)

#if defined(__AVX2__)
static void transpose_to_planes_8_avx2(const uint8_t *src, uint8_t *p0d, uint8_t *p1d, uint8_t *p2d, uint8_t *p3d,
                                       uint8_t *p4d, uint8_t *p5d, uint8_t *p6d, uint8_t *p7d, size_t m, size_t *jout)
{
    const __m256i shuf8 = _mm256_setr_epi8(
        0, 8, 1, 9, 2, 10, 3, 11, 4, 12, 5, 13, 6, 14, 7, 15,
        0, 8, 1, 9, 2, 10, 3, 11, 4, 12, 5, 13, 6, 14, 7, 15);
    size_t j = 0;
    for (; j + 32 <= m; j += 32) {
        const uint8_t *s = src + j * 8;
        __m256i y0 = _mm256_shuffle_epi8(_mm256_loadu_si256((const __m256i *)(const void *)(s + 0)), shuf8);
        __m256i y1 = _mm256_shuffle_epi8(_mm256_loadu_si256((const __m256i *)(const void *)(s + 32)), shuf8);
        __m256i y2 = _mm256_shuffle_epi8(_mm256_loadu_si256((const __m256i *)(const void *)(s + 64)), shuf8);
        __m256i y3 = _mm256_shuffle_epi8(_mm256_loadu_si256((const __m256i *)(const void *)(s + 96)), shuf8);
        __m256i y4 = _mm256_shuffle_epi8(_mm256_loadu_si256((const __m256i *)(const void *)(s + 128)), shuf8);
        __m256i y5 = _mm256_shuffle_epi8(_mm256_loadu_si256((const __m256i *)(const void *)(s + 160)), shuf8);
        __m256i y6 = _mm256_shuffle_epi8(_mm256_loadu_si256((const __m256i *)(const void *)(s + 192)), shuf8);
        __m256i y7 = _mm256_shuffle_epi8(_mm256_loadu_si256((const __m256i *)(const void *)(s + 224)), shuf8);

        __m256i t0 = _mm256_permute2x128_si256(y0, y4, 0x20);
        __m256i t1 = _mm256_permute2x128_si256(y0, y4, 0x31);
        __m256i t2 = _mm256_permute2x128_si256(y1, y5, 0x20);
        __m256i t3 = _mm256_permute2x128_si256(y1, y5, 0x31);
        __m256i t4 = _mm256_permute2x128_si256(y2, y6, 0x20);
        __m256i t5 = _mm256_permute2x128_si256(y2, y6, 0x31);
        __m256i t6 = _mm256_permute2x128_si256(y3, y7, 0x20);
        __m256i t7 = _mm256_permute2x128_si256(y3, y7, 0x31);

        __m256i a0 = _mm256_unpacklo_epi16(t0, t1);
        __m256i b0 = _mm256_unpackhi_epi16(t0, t1);
        __m256i a1 = _mm256_unpacklo_epi16(t2, t3);
        __m256i b1 = _mm256_unpackhi_epi16(t2, t3);
        __m256i a2 = _mm256_unpacklo_epi16(t4, t5);
        __m256i b2 = _mm256_unpackhi_epi16(t4, t5);
        __m256i a3 = _mm256_unpacklo_epi16(t6, t7);
        __m256i b3 = _mm256_unpackhi_epi16(t6, t7);

        __m256i c0 = _mm256_unpacklo_epi32(a0, a1);
        __m256i c1 = _mm256_unpackhi_epi32(a0, a1);
        __m256i c2 = _mm256_unpacklo_epi32(a2, a3);
        __m256i c3 = _mm256_unpackhi_epi32(a2, a3);
        __m256i d0 = _mm256_unpacklo_epi32(b0, b1);
        __m256i d1 = _mm256_unpackhi_epi32(b0, b1);
        __m256i d2 = _mm256_unpacklo_epi32(b2, b3);
        __m256i d3 = _mm256_unpackhi_epi32(b2, b3);

        _mm256_storeu_si256((__m256i *)(void *)(p0d + j), _mm256_unpacklo_epi64(c0, c2));
        _mm256_storeu_si256((__m256i *)(void *)(p1d + j), _mm256_unpackhi_epi64(c0, c2));
        _mm256_storeu_si256((__m256i *)(void *)(p2d + j), _mm256_unpacklo_epi64(c1, c3));
        _mm256_storeu_si256((__m256i *)(void *)(p3d + j), _mm256_unpackhi_epi64(c1, c3));
        _mm256_storeu_si256((__m256i *)(void *)(p4d + j), _mm256_unpacklo_epi64(d0, d2));
        _mm256_storeu_si256((__m256i *)(void *)(p5d + j), _mm256_unpackhi_epi64(d0, d2));
        _mm256_storeu_si256((__m256i *)(void *)(p6d + j), _mm256_unpacklo_epi64(d1, d3));
        _mm256_storeu_si256((__m256i *)(void *)(p7d + j), _mm256_unpackhi_epi64(d1, d3));
    }
    *jout = j;
}

static void transpose_to_planes_4_avx2(const uint8_t *src, uint8_t *p0d, uint8_t *p1d, uint8_t *p2d, uint8_t *p3d,
                                       size_t m, size_t *jout)
{
    const __m256i shuf4 = _mm256_setr_epi8(
        0, 4, 8, 12, 1, 5, 9, 13, 2, 6, 10, 14, 3, 7, 11, 15,
        0, 4, 8, 12, 1, 5, 9, 13, 2, 6, 10, 14, 3, 7, 11, 15);
    size_t j = 0;
    for (; j + 32 <= m; j += 32) {
        const uint8_t *s = src + j * 4;
        __m256i y0 = _mm256_shuffle_epi8(_mm256_loadu_si256((const __m256i *)(const void *)(s + 0)), shuf4);
        __m256i y1 = _mm256_shuffle_epi8(_mm256_loadu_si256((const __m256i *)(const void *)(s + 32)), shuf4);
        __m256i y2 = _mm256_shuffle_epi8(_mm256_loadu_si256((const __m256i *)(const void *)(s + 64)), shuf4);
        __m256i y3 = _mm256_shuffle_epi8(_mm256_loadu_si256((const __m256i *)(const void *)(s + 96)), shuf4);

        __m256i t0 = _mm256_permute2x128_si256(y0, y2, 0x20);
        __m256i t1 = _mm256_permute2x128_si256(y0, y2, 0x31);
        __m256i t2 = _mm256_permute2x128_si256(y1, y3, 0x20);
        __m256i t3 = _mm256_permute2x128_si256(y1, y3, 0x31);

        __m256i u0 = _mm256_unpacklo_epi32(t0, t1);
        __m256i u1 = _mm256_unpackhi_epi32(t0, t1);
        __m256i u2 = _mm256_unpacklo_epi32(t2, t3);
        __m256i u3 = _mm256_unpackhi_epi32(t2, t3);

        _mm256_storeu_si256((__m256i *)(void *)(p0d + j), _mm256_unpacklo_epi64(u0, u2));
        _mm256_storeu_si256((__m256i *)(void *)(p1d + j), _mm256_unpackhi_epi64(u0, u2));
        _mm256_storeu_si256((__m256i *)(void *)(p2d + j), _mm256_unpacklo_epi64(u1, u3));
        _mm256_storeu_si256((__m256i *)(void *)(p3d + j), _mm256_unpackhi_epi64(u1, u3));
    }
    *jout = j;
}

static void transpose_from_planes_8_avx2(const uint8_t *p0s, const uint8_t *p1s, const uint8_t *p2s, const uint8_t *p3s,
                                         const uint8_t *p4s, const uint8_t *p5s, const uint8_t *p6s, const uint8_t *p7s,
                                         uint8_t *dst, size_t m, size_t *jout)
{
    size_t j = 0;
    for (; j + 32 <= m; j += 32) {
        __m256i p0 = _mm256_loadu_si256((const __m256i *)(const void *)(p0s + j));
        __m256i p1 = _mm256_loadu_si256((const __m256i *)(const void *)(p1s + j));
        __m256i p2 = _mm256_loadu_si256((const __m256i *)(const void *)(p2s + j));
        __m256i p3 = _mm256_loadu_si256((const __m256i *)(const void *)(p3s + j));
        __m256i p4 = _mm256_loadu_si256((const __m256i *)(const void *)(p4s + j));
        __m256i p5 = _mm256_loadu_si256((const __m256i *)(const void *)(p5s + j));
        __m256i p6 = _mm256_loadu_si256((const __m256i *)(const void *)(p6s + j));
        __m256i p7 = _mm256_loadu_si256((const __m256i *)(const void *)(p7s + j));

        __m256i a0 = _mm256_unpacklo_epi8(p0, p1);
        __m256i b0 = _mm256_unpackhi_epi8(p0, p1);
        __m256i a1 = _mm256_unpacklo_epi8(p2, p3);
        __m256i b1 = _mm256_unpackhi_epi8(p2, p3);
        __m256i a2 = _mm256_unpacklo_epi8(p4, p5);
        __m256i b2 = _mm256_unpackhi_epi8(p4, p5);
        __m256i a3 = _mm256_unpacklo_epi8(p6, p7);
        __m256i b3 = _mm256_unpackhi_epi8(p6, p7);

        __m256i c0 = _mm256_unpacklo_epi16(a0, a1);
        __m256i c1 = _mm256_unpackhi_epi16(a0, a1);
        __m256i c2 = _mm256_unpacklo_epi16(a2, a3);
        __m256i c3 = _mm256_unpackhi_epi16(a2, a3);
        __m256i d0 = _mm256_unpacklo_epi16(b0, b1);
        __m256i d1 = _mm256_unpackhi_epi16(b0, b1);
        __m256i d2 = _mm256_unpacklo_epi16(b2, b3);
        __m256i d3 = _mm256_unpackhi_epi16(b2, b3);

        __m256i e0 = _mm256_unpacklo_epi32(c0, c2);
        __m256i e1 = _mm256_unpackhi_epi32(c0, c2);
        __m256i e2 = _mm256_unpacklo_epi32(c1, c3);
        __m256i e3 = _mm256_unpackhi_epi32(c1, c3);
        __m256i f0 = _mm256_unpacklo_epi32(d0, d2);
        __m256i f1 = _mm256_unpackhi_epi32(d0, d2);
        __m256i f2 = _mm256_unpacklo_epi32(d1, d3);
        __m256i f3 = _mm256_unpackhi_epi32(d1, d3);

        uint8_t *d = dst + j * 8;
        _mm256_storeu_si256((__m256i *)(void *)(d + 0), _mm256_permute2x128_si256(e0, e1, 0x20));
        _mm256_storeu_si256((__m256i *)(void *)(d + 32), _mm256_permute2x128_si256(e2, e3, 0x20));
        _mm256_storeu_si256((__m256i *)(void *)(d + 64), _mm256_permute2x128_si256(f0, f1, 0x20));
        _mm256_storeu_si256((__m256i *)(void *)(d + 96), _mm256_permute2x128_si256(f2, f3, 0x20));
        _mm256_storeu_si256((__m256i *)(void *)(d + 128), _mm256_permute2x128_si256(e0, e1, 0x31));
        _mm256_storeu_si256((__m256i *)(void *)(d + 160), _mm256_permute2x128_si256(e2, e3, 0x31));
        _mm256_storeu_si256((__m256i *)(void *)(d + 192), _mm256_permute2x128_si256(f0, f1, 0x31));
        _mm256_storeu_si256((__m256i *)(void *)(d + 224), _mm256_permute2x128_si256(f2, f3, 0x31));
    }
    *jout = j;
}

static void transpose_from_planes_4_avx2(const uint8_t *p0s, const uint8_t *p1s, const uint8_t *p2s, const uint8_t *p3s,
                                         uint8_t *dst, size_t m, size_t *jout)
{
    size_t j = 0;
    for (; j + 32 <= m; j += 32) {
        __m256i p0 = _mm256_loadu_si256((const __m256i *)(const void *)(p0s + j));
        __m256i p1 = _mm256_loadu_si256((const __m256i *)(const void *)(p1s + j));
        __m256i p2 = _mm256_loadu_si256((const __m256i *)(const void *)(p2s + j));
        __m256i p3 = _mm256_loadu_si256((const __m256i *)(const void *)(p3s + j));

        __m256i a0 = _mm256_unpacklo_epi8(p0, p1);
        __m256i a1 = _mm256_unpackhi_epi8(p0, p1);
        __m256i a2 = _mm256_unpacklo_epi8(p2, p3);
        __m256i a3 = _mm256_unpackhi_epi8(p2, p3);

        __m256i b0 = _mm256_unpacklo_epi16(a0, a2);
        __m256i b1 = _mm256_unpackhi_epi16(a0, a2);
        __m256i b2 = _mm256_unpacklo_epi16(a1, a3);
        __m256i b3 = _mm256_unpackhi_epi16(a1, a3);

        uint8_t *d = dst + j * 4;
        _mm256_storeu_si256((__m256i *)(void *)(d + 0), _mm256_permute2x128_si256(b0, b1, 0x20));
        _mm256_storeu_si256((__m256i *)(void *)(d + 32), _mm256_permute2x128_si256(b2, b3, 0x20));
        _mm256_storeu_si256((__m256i *)(void *)(d + 64), _mm256_permute2x128_si256(b0, b1, 0x31));
        _mm256_storeu_si256((__m256i *)(void *)(d + 96), _mm256_permute2x128_si256(b2, b3, 0x31));
    }
    *jout = j;
}
#endif

static void transpose_to_planes(const uint8_t *v, uint8_t *o, size_t n, unsigned w)
{
    if (n == 0)
        return;
    if (w == 1) {
        memcpy(o, v, n);
        return;
    }
#if defined(__AVX2__)
    if ((w == 8 || w == 4) && (n & 511u) != 0) {
        size_t j = 0;
        if (w == 8) {
            uint8_t *p0 = o, *p1 = o + n, *p2 = o + 2 * n, *p3 = o + 3 * n;
            uint8_t *p4 = o + 4 * n, *p5 = o + 5 * n, *p6 = o + 6 * n, *p7 = o + 7 * n;
            transpose_to_planes_8_avx2(v, p0, p1, p2, p3, p4, p5, p6, p7, n, &j);
            for (; j < n; j++) {
                const uint8_t *s = v + j * 8;
                p0[j] = s[0]; p1[j] = s[1]; p2[j] = s[2]; p3[j] = s[3];
                p4[j] = s[4]; p5[j] = s[5]; p6[j] = s[6]; p7[j] = s[7];
            }
        } else {
            uint8_t *p0 = o, *p1 = o + n, *p2 = o + 2 * n, *p3 = o + 3 * n;
            transpose_to_planes_4_avx2(v, p0, p1, p2, p3, n, &j);
            for (; j < n; j++) {
                const uint8_t *s = v + j * 4;
                p0[j] = s[0]; p1[j] = s[1]; p2[j] = s[2]; p3[j] = s[3];
            }
        }
        return;
    }
#endif
    uint8_t tile[8][PACK_TILE_STRIDE];
    for (size_t i0 = 0; i0 < n; i0 += PACK_TILE) {
        size_t m = n - i0 < PACK_TILE ? n - i0 : PACK_TILE;
        const uint8_t *src = v + i0 * w;
        size_t j = 0;
        if (w == 8) {
#if defined(__AVX2__)
            transpose_to_planes_8_avx2(src, tile[0], tile[1], tile[2], tile[3], tile[4], tile[5], tile[6], tile[7], m, &j);
#elif defined(__SSE2__)
            for (; j + 16 <= m; j += 16) {
                const uint8_t *s = src + j * 8;
                __m128i p0 = _mm_loadu_si128((const __m128i *)(const void *)(s + 0));
                __m128i p1 = _mm_loadu_si128((const __m128i *)(const void *)(s + 16));
                __m128i p2 = _mm_loadu_si128((const __m128i *)(const void *)(s + 32));
                __m128i p3 = _mm_loadu_si128((const __m128i *)(const void *)(s + 48));
                __m128i p4 = _mm_loadu_si128((const __m128i *)(const void *)(s + 64));
                __m128i p5 = _mm_loadu_si128((const __m128i *)(const void *)(s + 80));
                __m128i p6 = _mm_loadu_si128((const __m128i *)(const void *)(s + 96));
                __m128i p7 = _mm_loadu_si128((const __m128i *)(const void *)(s + 112));

                __m128i u0 = _mm_unpacklo_epi64(p0, p4);
                __m128i u1 = _mm_unpackhi_epi64(p0, p4);
                __m128i u2 = _mm_unpacklo_epi64(p1, p5);
                __m128i u3 = _mm_unpackhi_epi64(p1, p5);
                __m128i u4 = _mm_unpacklo_epi64(p2, p6);
                __m128i u5 = _mm_unpackhi_epi64(p2, p6);
                __m128i u6 = _mm_unpacklo_epi64(p3, p7);
                __m128i u7 = _mm_unpackhi_epi64(p3, p7);

                __m128i a0 = _mm_unpacklo_epi8(u0, u1);
                __m128i a1 = _mm_unpacklo_epi8(u2, u3);
                __m128i a2 = _mm_unpacklo_epi8(u4, u5);
                __m128i a3 = _mm_unpacklo_epi8(u6, u7);
                __m128i b0 = _mm_unpackhi_epi8(u0, u1);
                __m128i b1 = _mm_unpackhi_epi8(u2, u3);
                __m128i b2 = _mm_unpackhi_epi8(u4, u5);
                __m128i b3 = _mm_unpackhi_epi8(u6, u7);

                __m128i c0 = _mm_unpacklo_epi16(a0, a1);
                __m128i c1 = _mm_unpackhi_epi16(a0, a1);
                __m128i c2 = _mm_unpacklo_epi16(a2, a3);
                __m128i c3 = _mm_unpackhi_epi16(a2, a3);
                __m128i d0 = _mm_unpacklo_epi16(b0, b1);
                __m128i d1 = _mm_unpackhi_epi16(b0, b1);
                __m128i d2 = _mm_unpacklo_epi16(b2, b3);
                __m128i d3 = _mm_unpackhi_epi16(b2, b3);

                __m128i e0 = _mm_unpacklo_epi32(c0, c2);
                __m128i e1 = _mm_unpackhi_epi32(c0, c2);
                __m128i e2 = _mm_unpacklo_epi32(c1, c3);
                __m128i e3 = _mm_unpackhi_epi32(c1, c3);
                __m128i f0 = _mm_unpacklo_epi32(d0, d2);
                __m128i f1 = _mm_unpackhi_epi32(d0, d2);
                __m128i f2 = _mm_unpacklo_epi32(d1, d3);
                __m128i f3 = _mm_unpackhi_epi32(d1, d3);

                _mm_storeu_si128((__m128i *)(void *)(tile[0] + j), _mm_unpacklo_epi64(e0, f0));
                _mm_storeu_si128((__m128i *)(void *)(tile[1] + j), _mm_unpackhi_epi64(e0, f0));
                _mm_storeu_si128((__m128i *)(void *)(tile[2] + j), _mm_unpacklo_epi64(e1, f1));
                _mm_storeu_si128((__m128i *)(void *)(tile[3] + j), _mm_unpackhi_epi64(e1, f1));
                _mm_storeu_si128((__m128i *)(void *)(tile[4] + j), _mm_unpacklo_epi64(e2, f2));
                _mm_storeu_si128((__m128i *)(void *)(tile[5] + j), _mm_unpackhi_epi64(e2, f2));
                _mm_storeu_si128((__m128i *)(void *)(tile[6] + j), _mm_unpacklo_epi64(e3, f3));
                _mm_storeu_si128((__m128i *)(void *)(tile[7] + j), _mm_unpackhi_epi64(e3, f3));
            }
#endif
            for (; j < m; j++) {
                const uint8_t *s = src + j * 8;
                tile[0][j] = s[0]; tile[1][j] = s[1]; tile[2][j] = s[2]; tile[3][j] = s[3];
                tile[4][j] = s[4]; tile[5][j] = s[5]; tile[6][j] = s[6]; tile[7][j] = s[7];
            }
        } else if (w == 4) {
#if defined(__AVX2__)
            transpose_to_planes_4_avx2(src, tile[0], tile[1], tile[2], tile[3], m, &j);
#elif defined(__SSE2__)
            for (; j + 16 <= m; j += 16) {
                const uint8_t *s = src + j * 4;
                __m128i x0 = _mm_loadu_si128((const __m128i *)(const void *)(s + 0));
                __m128i x1 = _mm_loadu_si128((const __m128i *)(const void *)(s + 16));
                __m128i x2 = _mm_loadu_si128((const __m128i *)(const void *)(s + 32));
                __m128i x3 = _mm_loadu_si128((const __m128i *)(const void *)(s + 48));

                __m128i c0 = _mm_unpacklo_epi32(x0, x2);
                __m128i c1 = _mm_unpackhi_epi32(x0, x2);
                __m128i c2 = _mm_unpacklo_epi32(x1, x3);
                __m128i c3 = _mm_unpackhi_epi32(x1, x3);

                __m128i d0 = _mm_unpacklo_epi64(c0, c2);
                __m128i d1 = _mm_unpackhi_epi64(c0, c2);
                __m128i d2 = _mm_unpacklo_epi64(c1, c3);
                __m128i d3 = _mm_unpackhi_epi64(c1, c3);

                __m128i e0 = _mm_unpacklo_epi8(d0, d1);
                __m128i e1 = _mm_unpackhi_epi8(d0, d1);
                __m128i e2 = _mm_unpacklo_epi8(d2, d3);
                __m128i e3 = _mm_unpackhi_epi8(d2, d3);

                __m128i f0 = _mm_unpacklo_epi16(e0, e2);
                __m128i f1 = _mm_unpackhi_epi16(e0, e2);
                __m128i f2 = _mm_unpacklo_epi16(e1, e3);
                __m128i f3 = _mm_unpackhi_epi16(e1, e3);

                __m128i g0 = _mm_unpacklo_epi32(f0, f2);
                __m128i g1 = _mm_unpackhi_epi32(f0, f2);
                __m128i g2 = _mm_unpacklo_epi32(f1, f3);
                __m128i g3 = _mm_unpackhi_epi32(f1, f3);

                _mm_storeu_si128((__m128i *)(void *)(tile[0] + j), _mm_unpacklo_epi64(g0, g2));
                _mm_storeu_si128((__m128i *)(void *)(tile[1] + j), _mm_unpackhi_epi64(g0, g2));
                _mm_storeu_si128((__m128i *)(void *)(tile[2] + j), _mm_unpacklo_epi64(g1, g3));
                _mm_storeu_si128((__m128i *)(void *)(tile[3] + j), _mm_unpackhi_epi64(g1, g3));
            }
#endif
            for (; j < m; j++) {
                const uint8_t *s = src + j * 4;
                tile[0][j] = s[0]; tile[1][j] = s[1]; tile[2][j] = s[2]; tile[3][j] = s[3];
            }
        } else {
            for (; j < m; j++)
                for (unsigned b = 0; b < w; b++)
                    tile[b][j] = src[j * w + b];
        }
        for (unsigned b = 0; b < w; b++)
            memcpy(o + (size_t)b * n + i0, tile[b], m);
    }
}

static void transpose_from_planes(const uint8_t *p, uint8_t *values, size_t n, unsigned w)
{
    if (n == 0)
        return;
    if (w == 1) {
        memcpy(values, p, n);
        return;
    }
#if defined(__AVX2__)
    if ((w == 8 || w == 4) && (n & 511u) != 0) {
        size_t j = 0;
        if (w == 8) {
            const uint8_t *p0 = p, *p1 = p + n, *p2 = p + 2 * n, *p3 = p + 3 * n;
            const uint8_t *p4 = p + 4 * n, *p5 = p + 5 * n, *p6 = p + 6 * n, *p7 = p + 7 * n;
            transpose_from_planes_8_avx2(p0, p1, p2, p3, p4, p5, p6, p7, values, n, &j);
            for (; j < n; j++) {
                uint8_t *d = values + j * 8;
                d[0] = p0[j]; d[1] = p1[j]; d[2] = p2[j]; d[3] = p3[j];
                d[4] = p4[j]; d[5] = p5[j]; d[6] = p6[j]; d[7] = p7[j];
            }
        } else {
            const uint8_t *p0 = p, *p1 = p + n, *p2 = p + 2 * n, *p3 = p + 3 * n;
            transpose_from_planes_4_avx2(p0, p1, p2, p3, values, n, &j);
            for (; j < n; j++) {
                uint8_t *d = values + j * 4;
                d[0] = p0[j]; d[1] = p1[j]; d[2] = p2[j]; d[3] = p3[j];
            }
        }
        return;
    }
#endif
    uint8_t tile[8][PACK_TILE_STRIDE];
    for (size_t i0 = 0; i0 < n; i0 += PACK_TILE) {
        size_t m = n - i0 < PACK_TILE ? n - i0 : PACK_TILE;
        for (unsigned b = 0; b < w; b++)
            memcpy(tile[b], p + (size_t)b * n + i0, m);
        uint8_t *dst = values + i0 * w;
        size_t j = 0;
        if (w == 8) {
#if defined(__AVX2__)
            transpose_from_planes_8_avx2(tile[0], tile[1], tile[2], tile[3], tile[4], tile[5], tile[6], tile[7], dst, m,
                                         &j);
#elif defined(__SSE2__)
            for (; j + 16 <= m; j += 16) {
                __m128i p0 = _mm_loadu_si128((const __m128i *)(const void *)(tile[0] + j));
                __m128i p1 = _mm_loadu_si128((const __m128i *)(const void *)(tile[1] + j));
                __m128i p2 = _mm_loadu_si128((const __m128i *)(const void *)(tile[2] + j));
                __m128i p3 = _mm_loadu_si128((const __m128i *)(const void *)(tile[3] + j));
                __m128i p4 = _mm_loadu_si128((const __m128i *)(const void *)(tile[4] + j));
                __m128i p5 = _mm_loadu_si128((const __m128i *)(const void *)(tile[5] + j));
                __m128i p6 = _mm_loadu_si128((const __m128i *)(const void *)(tile[6] + j));
                __m128i p7 = _mm_loadu_si128((const __m128i *)(const void *)(tile[7] + j));

                __m128i a0 = _mm_unpacklo_epi8(p0, p1);
                __m128i b0 = _mm_unpackhi_epi8(p0, p1);
                __m128i a1 = _mm_unpacklo_epi8(p2, p3);
                __m128i b1 = _mm_unpackhi_epi8(p2, p3);
                __m128i a2 = _mm_unpacklo_epi8(p4, p5);
                __m128i b2 = _mm_unpackhi_epi8(p4, p5);
                __m128i a3 = _mm_unpacklo_epi8(p6, p7);
                __m128i b3 = _mm_unpackhi_epi8(p6, p7);

                __m128i c0 = _mm_unpacklo_epi16(a0, a1);
                __m128i c1 = _mm_unpackhi_epi16(a0, a1);
                __m128i c2 = _mm_unpacklo_epi16(a2, a3);
                __m128i c3 = _mm_unpackhi_epi16(a2, a3);
                __m128i d0 = _mm_unpacklo_epi16(b0, b1);
                __m128i d1 = _mm_unpackhi_epi16(b0, b1);
                __m128i d2 = _mm_unpacklo_epi16(b2, b3);
                __m128i d3 = _mm_unpackhi_epi16(b2, b3);

                uint8_t *d = dst + j * 8;
                _mm_storeu_si128((__m128i *)(void *)(d + 0), _mm_unpacklo_epi32(c0, c2));
                _mm_storeu_si128((__m128i *)(void *)(d + 16), _mm_unpackhi_epi32(c0, c2));
                _mm_storeu_si128((__m128i *)(void *)(d + 32), _mm_unpacklo_epi32(c1, c3));
                _mm_storeu_si128((__m128i *)(void *)(d + 48), _mm_unpackhi_epi32(c1, c3));
                _mm_storeu_si128((__m128i *)(void *)(d + 64), _mm_unpacklo_epi32(d0, d2));
                _mm_storeu_si128((__m128i *)(void *)(d + 80), _mm_unpackhi_epi32(d0, d2));
                _mm_storeu_si128((__m128i *)(void *)(d + 96), _mm_unpacklo_epi32(d1, d3));
                _mm_storeu_si128((__m128i *)(void *)(d + 112), _mm_unpackhi_epi32(d1, d3));
            }
#endif
            for (; j < m; j++) {
                uint8_t *d = dst + j * 8;
                d[0] = tile[0][j]; d[1] = tile[1][j]; d[2] = tile[2][j]; d[3] = tile[3][j];
                d[4] = tile[4][j]; d[5] = tile[5][j]; d[6] = tile[6][j]; d[7] = tile[7][j];
            }
        } else if (w == 4) {
#if defined(__AVX2__)
            transpose_from_planes_4_avx2(tile[0], tile[1], tile[2], tile[3], dst, m, &j);
#elif defined(__SSE2__)
            for (; j + 16 <= m; j += 16) {
                __m128i p0 = _mm_loadu_si128((const __m128i *)(const void *)(tile[0] + j));
                __m128i p1 = _mm_loadu_si128((const __m128i *)(const void *)(tile[1] + j));
                __m128i p2 = _mm_loadu_si128((const __m128i *)(const void *)(tile[2] + j));
                __m128i p3 = _mm_loadu_si128((const __m128i *)(const void *)(tile[3] + j));

                __m128i a0 = _mm_unpacklo_epi8(p0, p1);
                __m128i a1 = _mm_unpackhi_epi8(p0, p1);
                __m128i a2 = _mm_unpacklo_epi8(p2, p3);
                __m128i a3 = _mm_unpackhi_epi8(p2, p3);

                uint8_t *d = dst + j * 4;
                _mm_storeu_si128((__m128i *)(void *)(d + 0), _mm_unpacklo_epi16(a0, a2));
                _mm_storeu_si128((__m128i *)(void *)(d + 16), _mm_unpackhi_epi16(a0, a2));
                _mm_storeu_si128((__m128i *)(void *)(d + 32), _mm_unpacklo_epi16(a1, a3));
                _mm_storeu_si128((__m128i *)(void *)(d + 48), _mm_unpackhi_epi16(a1, a3));
            }
#endif
            for (; j < m; j++) {
                uint8_t *d = dst + j * 4;
                d[0] = tile[0][j]; d[1] = tile[1][j]; d[2] = tile[2][j]; d[3] = tile[3][j];
            }
        } else {
            for (; j < m; j++)
                for (unsigned b = 0; b < w; b++)
                    dst[j * w + b] = tile[b][j];
        }
    }
}

static inline uint64_t zigzag(int64_t x) { return ((uint64_t)x << 1) ^ (uint64_t)(x >> 63); }
static inline int64_t unzigzag(uint64_t z) { return (int64_t)(z >> 1) ^ -(int64_t)(z & 1); }

static inline uint8_t *put_varint_slow(uint8_t *o, uint64_t x)
{
    while (x >= 0x80u) {
        *o++ = (uint8_t)(x | 0x80u);
        x >>= 7;
    }
    *o++ = (uint8_t)x;
    return o;
}

static inline uint8_t *put_varint(uint8_t *o, uint64_t x)
{
    if (__builtin_expect(x < 0x80u, 1)) {
        *o = (uint8_t)x;
        return o + 1;
    }
    if (__builtin_expect(x < 0x4000u, 1)) {
        o[0] = (uint8_t)(x | 0x80u);
        o[1] = (uint8_t)(x >> 7);
        return o + 2;
    }
    return put_varint_slow(o, x);
}

static uint8_t *encode_deltas_u64(uint8_t *o, const uint64_t *src, size_t n)
{
    uint64_t prev = 0;
    size_t i = 0;
    for (; i + 4 <= n; i += 4) {
        uint64_t v0 = src[i], v1 = src[i + 1], v2 = src[i + 2], v3 = src[i + 3];
        uint64_t z0 = zigzag((int64_t)(v0 - prev));
        uint64_t z1 = zigzag((int64_t)(v1 - v0));
        uint64_t z2 = zigzag((int64_t)(v2 - v1));
        uint64_t z3 = zigzag((int64_t)(v3 - v2));
        prev = v3;
        if (__builtin_expect((z0 | z1 | z2 | z3) < 0x80u, 1)) {
            o[0] = (uint8_t)z0;
            o[1] = (uint8_t)z1;
            o[2] = (uint8_t)z2;
            o[3] = (uint8_t)z3;
            o += 4;
        } else {
            o = put_varint(o, z0);
            o = put_varint(o, z1);
            o = put_varint(o, z2);
            o = put_varint(o, z3);
        }
    }
    for (; i < n; i++) {
        uint64_t v = src[i];
        o = put_varint(o, zigzag((int64_t)(v - prev)));
        prev = v;
    }
    return o;
}

/* false when the varint runs past end or over 10 bytes */
static inline int get_varint_slow(const uint8_t **pp, const uint8_t *end, uint64_t *x)
{
    const uint8_t *p = *pp;
    uint64_t v = 0;
    for (int shift = 0; shift < 70 && p < end; shift += 7) {
        uint8_t b = *p++;
        if (shift == 63 && b > 1u)
            return 0;
        v |= (uint64_t)(b & 0x7fu) << shift;
        if (!(b & 0x80u)) {
            *pp = p;
            *x = v;
            return 1;
        }
    }
    return 0;
}

/* Decodes n zigzag-delta LEB128 varints into dst (wrapping u64 arithmetic, matching i64 two's complement).
 * Returns updated pointer on success, or NULL on truncated/overlong varint. */
static const uint8_t *decode_deltas_u64(const uint8_t *p, const uint8_t *end, uint64_t *dst, size_t n)
{
    uint64_t prev = 0;
    size_t i = 0;
#if defined(__BYTE_ORDER__) && __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
    while (i + 8 <= n && (size_t)(end - p) >= 8) {
        uint64_t w;
        memcpy(&w, p, 8);
        uint64_t hi = w & 0x8080808080808080ULL;
        if (__builtin_expect(hi == 0, 1)) {
            /* 8 consecutive 1-byte varints */
            prev += (uint64_t)unzigzag((uint8_t)w);         dst[i + 0] = prev;
            prev += (uint64_t)unzigzag((uint8_t)(w >> 8));  dst[i + 1] = prev;
            prev += (uint64_t)unzigzag((uint8_t)(w >> 16)); dst[i + 2] = prev;
            prev += (uint64_t)unzigzag((uint8_t)(w >> 24)); dst[i + 3] = prev;
            prev += (uint64_t)unzigzag((uint8_t)(w >> 32)); dst[i + 4] = prev;
            prev += (uint64_t)unzigzag((uint8_t)(w >> 40)); dst[i + 5] = prev;
            prev += (uint64_t)unzigzag((uint8_t)(w >> 48)); dst[i + 6] = prev;
            prev += (uint64_t)unzigzag((uint8_t)(w >> 56)); dst[i + 7] = prev;
            p += 8;
            i += 8;
            continue;
        }
        if (__builtin_expect(hi == 0x0080008000800080ULL, 1)) {
            /* 4 consecutive 2-byte varints (common for 1000ms steady timestamps) */
            uint64_t z0 = (w & 0x7fu) | ((w >> 1) & 0x3f80u);
            uint64_t z1 = ((w >> 16) & 0x7fu) | ((w >> 17) & 0x3f80u);
            uint64_t z2 = ((w >> 32) & 0x7fu) | ((w >> 33) & 0x3f80u);
            uint64_t z3 = ((w >> 48) & 0x7fu) | ((w >> 49) & 0x3f80u);
            prev += (uint64_t)unzigzag(z0); dst[i + 0] = prev;
            prev += (uint64_t)unzigzag(z1); dst[i + 1] = prev;
            prev += (uint64_t)unzigzag(z2); dst[i + 2] = prev;
            prev += (uint64_t)unzigzag(z3); dst[i + 3] = prev;
            p += 8;
            i += 4;
            continue;
        }
        uint64_t z;
        uint8_t b0 = *p++;
        if (__builtin_expect(!(b0 & 0x80u), 1)) {
            z = b0;
        } else {
            uint8_t b1 = *p++;
            if (__builtin_expect(!(b1 & 0x80u), 1)) {
                z = (uint64_t)(b0 & 0x7fu) | ((uint64_t)b1 << 7);
            } else {
                p -= 2;
                if (!get_varint_slow(&p, end, &z))
                    return NULL;
            }
        }
        prev += (uint64_t)unzigzag(z);
        dst[i++] = prev;
    }
#endif
    for (; i < n; i++) {
        uint64_t z;
        if (p < end && !(*p & 0x80u)) {
            z = *p++;
        } else if ((size_t)(end - p) >= 2 && !(p[1] & 0x80u)) {
            z = (uint64_t)(p[0] & 0x7fu) | ((uint64_t)p[1] << 7);
            p += 2;
        } else if (!get_varint_slow(&p, end, &z)) {
            return NULL;
        }
        prev += (uint64_t)unzigzag(z);
        dst[i] = prev;
    }
    return p;
}

size_t tsdb_pack_raw_bound(size_t n, unsigned type, int valid, int many)
{
    return n * (10 + tsdb_wire_width(type)) + (valid ? (n + 7) / 8 : 0) + (many ? n * 10 : 0);
}

size_t tsdb_pack_reshape(size_t n, unsigned type, const int64_t *ts, const void *values, const uint8_t *valid,
                         const uint64_t *series, uint8_t *out)
{
    uint8_t *o = encode_deltas_u64(out, (const uint64_t *)(const void *)ts, n);
    unsigned w = tsdb_wire_width(type);
    transpose_to_planes(values, o, n, w);
    o += n * w;
    if (valid) {
        memcpy(o, valid, (n + 7) / 8);
        o += (n + 7) / 8;
    }
    if (series)
        o = encode_deltas_u64(o, series, n);
    return (size_t)(o - out);
}

int tsdb_pack_unshape_meta(const uint8_t *in, size_t len, size_t n, unsigned type, int valid, int many, int64_t *ts,
                           uint64_t *series, size_t *vals_off)
{
    const uint8_t *p = in, *end = in + len;
    p = decode_deltas_u64(p, end, (uint64_t *)(void *)ts, n);
    if (!p)
        return -1;
    unsigned w = tsdb_wire_width(type);
    if ((size_t)(end - p) < n * w)
        return -1;
    *vals_off = (size_t)(p - in);
    p += n * w;
    if (valid) {
        size_t vb = (n + 7) / 8;
        if ((size_t)(end - p) < vb)
            return -1;
        p += vb;
    }
    if (many) {
        p = decode_deltas_u64(p, end, series, n);
        if (!p)
            return -1;
    }
    return p == end ? 0 : -1;
}

void tsdb_pack_unshape_values(const uint8_t *in, size_t vals_off, size_t n, unsigned type, int valid, uint8_t *values,
                              uint8_t *valid_out)
{
    unsigned w = tsdb_wire_width(type);
    const uint8_t *p = in + vals_off;
    transpose_from_planes(p, values, n, w);
    if (valid)
        memcpy(valid_out, p + n * w, (n + 7) / 8);
}

int tsdb_pack_unshape(const uint8_t *in, size_t len, size_t n, unsigned type, int valid, int many, int64_t *ts,
                      uint8_t *values, uint8_t *valid_out, uint64_t *series)
{
    const uint8_t *p = in, *end = in + len;
    p = decode_deltas_u64(p, end, (uint64_t *)(void *)ts, n);
    if (!p)
        return -1;
    unsigned w = tsdb_wire_width(type);
    if ((size_t)(end - p) < n * w)
        return -1;
    transpose_from_planes(p, values, n, w);
    p += n * w;
    if (valid) {
        size_t vb = (n + 7) / 8;
        if ((size_t)(end - p) < vb)
            return -1;
        memcpy(valid_out, p, vb);
        p += vb;
    }
    if (many) {
        p = decode_deltas_u64(p, end, series, n);
        if (!p)
            return -1;
    }
    return p == end ? 0 : -1;
}
