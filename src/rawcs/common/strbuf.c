/* SPDX-License-Identifier: AGPL-3.0-only */
#include "common/strbuf.h"

#include <stdarg.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

void iso_strbuf_add(iso_strbuf *b, const char *s, size_t n)
{
	if (b->len + n + 1 > b->cap) {
		size_t cap = b->cap ? b->cap : 1024;
		while (cap < b->len + n + 1)
			cap *= 2;
		b->p = iso_xrealloc(b->p, cap);
		b->cap = cap;
	}
	memcpy(b->p + b->len, s, n);
	b->len += n;
	b->p[b->len] = '\0';
}

void iso_strbuf_str(iso_strbuf *b, const char *s)
{
	iso_strbuf_add(b, s, strlen(s));
}

void iso_strbuf_addf(iso_strbuf *b, const char *fmt, ...)
{
	char tmp[512];
	va_list ap;
	va_start(ap, fmt);
	int n = vsnprintf(tmp, sizeof tmp, fmt, ap);
	va_end(ap);
	if (n < 0)
		return;
	if ((size_t)n < sizeof tmp) {
		iso_strbuf_add(b, tmp, (size_t)n);
		return;
	}
	char *big = iso_xmalloc((size_t)n + 1);
	va_start(ap, fmt);
	vsnprintf(big, (size_t)n + 1, fmt, ap);
	va_end(ap);
	iso_strbuf_add(b, big, (size_t)n);
	free(big);
}

void iso_strbuf_xml(iso_strbuf *b, const char *s, size_t n)
{
	for (size_t i = 0; i < n; i++) {
		unsigned char ch = (unsigned char)s[i];
		switch (ch) {
		case '&': iso_strbuf_str(b, "&amp;"); break;
		case '<': iso_strbuf_str(b, "&lt;"); break;
		case '>': iso_strbuf_str(b, "&gt;"); break;
		case '"': iso_strbuf_str(b, "&quot;"); break;
		case '\'': iso_strbuf_str(b, "&apos;"); break;
		default:
			if (ch < 0x20 && ch != '\t' && ch != '\n' && ch != '\r')
				iso_strbuf_str(b, "\xEF\xBF\xBD");
			else
				iso_strbuf_add(b, (const char *)&ch, 1);
		}
	}
}

void iso_strbuf_url(iso_strbuf *b, const char *s, size_t n)
{
	static const char HEX[] = "0123456789ABCDEF";
	for (size_t i = 0; i < n; i++) {
		unsigned char ch = (unsigned char)s[i];
		bool plain = (ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z') ||
			     (ch >= '0' && ch <= '9') || ch == '-' || ch == '.' || ch == '_' ||
			     ch == '~';
		if (plain) {
			iso_strbuf_add(b, (const char *)&ch, 1);
		} else {
			char esc[3] = { '%', HEX[ch >> 4], HEX[ch & 0xf] };
			iso_strbuf_add(b, esc, 3);
		}
	}
}

/* How many bytes a well-formed UTF-8 sequence starting at s[0] takes, or 0 when it is not one. */
static size_t utf8_len(const unsigned char *s, size_t n)
{
	unsigned char c = s[0];
	size_t need;
	if (c < 0x80)
		return 1;
	if (c >= 0xC2 && c <= 0xDF)
		need = 2;
	else if (c >= 0xE0 && c <= 0xEF)
		need = 3;
	else if (c >= 0xF0 && c <= 0xF4)
		need = 4;
	else
		return 0;
	if (n < need)
		return 0;
	for (size_t i = 1; i < need; i++)
		if ((s[i] & 0xC0) != 0x80)
			return 0;
	/* Overlongs and surrogates: the shortest-form and range checks of RFC 3629. */
	if (need == 3 && c == 0xE0 && s[1] < 0xA0)
		return 0;
	if (need == 3 && c == 0xED && s[1] >= 0xA0)
		return 0;
	if (need == 4 && c == 0xF0 && s[1] < 0x90)
		return 0;
	if (need == 4 && c == 0xF4 && s[1] >= 0x90)
		return 0;
	return need;
}

void iso_strbuf_json(iso_strbuf *b, const char *s, size_t n)
{
	iso_strbuf_add(b, "\"", 1);
	for (size_t i = 0; i < n;) {
		unsigned char ch = (unsigned char)s[i];
		switch (ch) {
		case '"': iso_strbuf_str(b, "\\\""); i++; continue;
		case '\\': iso_strbuf_str(b, "\\\\"); i++; continue;
		case '\n': iso_strbuf_str(b, "\\n"); i++; continue;
		case '\r': iso_strbuf_str(b, "\\r"); i++; continue;
		case '\t': iso_strbuf_str(b, "\\t"); i++; continue;
		default: break;
		}
		if (ch < 0x20) {
			iso_strbuf_addf(b, "\\u%04x", ch);
			i++;
			continue;
		}
		size_t len = utf8_len((const unsigned char *)s + i, n - i);
		if (len == 0) {
			iso_strbuf_str(b, "\\ufffd");
			i++;
			continue;
		}
		iso_strbuf_add(b, s + i, len);
		i += len;
	}
	iso_strbuf_add(b, "\"", 1);
}

void iso_strbuf_promlabel(iso_strbuf *b, const char *s)
{
	iso_strbuf_add(b, "\"", 1);
	for (; *s; s++) {
		if (*s == '\\')
			iso_strbuf_str(b, "\\\\");
		else if (*s == '"')
			iso_strbuf_str(b, "\\\"");
		else if (*s == '\n')
			iso_strbuf_str(b, "\\n");
		else
			iso_strbuf_add(b, s, 1);
	}
	iso_strbuf_add(b, "\"", 1);
}

void iso_strbuf_free(iso_strbuf *b)
{
	free(b->p);
	b->p = NULL;
	b->len = b->cap = 0;
}
