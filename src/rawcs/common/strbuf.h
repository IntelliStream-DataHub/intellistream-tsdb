/* SPDX-License-Identifier: AGPL-3.0-only */
/* A growable string, for the bodies this code has to emit: XML for S3, JSON and Prometheus text
 * for the admin endpoints. Nothing here parses; it only appends, and it never fails short of
 * running out of memory, which iso_xrealloc treats as fatal. */
#ifndef ISO_COMMON_STRBUF_H
#define ISO_COMMON_STRBUF_H

#include <stddef.h>
#include <stdint.h>

#include "common/util.h"

typedef struct {
	char *p;
	size_t len, cap;
} iso_strbuf;

/* Zero-initialise, or use this. */
#define ISO_STRBUF_INIT { NULL, 0, 0 }

void iso_strbuf_add(iso_strbuf *b, const char *s, size_t n);
void iso_strbuf_str(iso_strbuf *b, const char *s);
void iso_strbuf_addf(iso_strbuf *b, const char *fmt, ...) ISO_PRINTF(2, 3);

/* Text inside an XML element: the five escapes, and a control character (which XML 1.0 cannot
 * carry) as a replacement mark rather than a document a parser rejects. */
void iso_strbuf_xml(iso_strbuf *b, const char *s, size_t n);

/* Text as a URI component: RFC 3986's unreserved set literally, every other byte percent-encoded.
 *
 * The safe set is deliberately the smallest one. S3 clients decode a url-encoded listing with a
 * *form* decoder -- botocore's is literally unquote_plus, and minio-go and rclone use Go's
 * QueryUnescape -- so a literal `+` that went out as `+` comes back to the caller as a space: a
 * key that does not exist. Encoding everything outside the unreserved set makes `+` `%2B`. */
void iso_strbuf_url(iso_strbuf *b, const char *s, size_t n);

/* A JSON string, quotes included: the escapes RFC 8259 requires, and any byte that is not valid
 * UTF-8 as \\ufffd so the document is always parseable whatever a client put in a name. */
void iso_strbuf_json(iso_strbuf *b, const char *s, size_t n);

/* A Prometheus label value, quotes included: backslash, quote and newline escaped. */
void iso_strbuf_promlabel(iso_strbuf *b, const char *s);

void iso_strbuf_free(iso_strbuf *b);

#endif /* ISO_COMMON_STRBUF_H */
