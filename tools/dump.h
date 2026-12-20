/* SPDX-License-Identifier: AGPL-3.0-only */
/* tsdb export / import: the stream format of docs/export-format.md (tools/dump.c). */
#ifndef TSDB_TOOLS_DUMP_H
#define TSDB_TOOLS_DUMP_H

#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>

#include "tsdb.h"

/* `tsdb <dir> export [args]`: returns the exit status. */
int dump_export_main(const char *dir, int argc, char **argv);

/* `tsdb <dir> import [args]` (or `tsdb import --server ...` / `tsdb import --check ...` with dir == NULL): returns
 * the exit status, or -1 when the input is not an export stream and has no export options: then *csv is the whole
 * input (the bytes already read included) for the CSV import. */
int dump_import_main(const char *dir, int argc, char **argv, FILE **csv);

/* Reusable export stream writer (shared by `tsdb export` and `tsdb cluster backup export`). */
typedef struct dump_writer dump_writer;

/* Opens an export stream (`out_name` NULL or "-" -> stdout; otherwise atomic write via `FILE.partial`) and writes
 * the stream header. Returns 0 on success, 2 on usage error (e.g. tty stdout), or 1 on I/O/OOM error. */
int dump_writer_open(const char *out_name, bool force, int zstd_level, uint32_t src_format, int64_t from, int64_t to,
                     dump_writer **out);

/* Exports all series (optionally filtered by fnmatch `pat[0..npat)`) from open read-only `db` into `w`.
 * When `vol_override` is non-NULL, every series record carries `vol_override` as its volume path; otherwise uses
 * `tsdb_series_path` relative to `db`'s root directory. Returns 0 on success or negative TSDB_ERR_*. */
int dump_writer_export_db(dump_writer *w, tsdb *db, const char *vol_override, char **pat, int npat);

/* Finishes the stream (`commit` true: writes TRAILER, flushes, fsyncs, atomically renames `.partial` and syncs the
 * parent dir; `commit` false: closes and removes `.partial` without writing TRAILER) and frees `w`.
 * Returns 0 on success, 1 on failure. */
int dump_writer_close(dump_writer *w, bool commit, uint64_t *series_out, uint64_t *rows_out, uint64_t *bytes_out);

#ifdef TSDB_TEST_HOOKS
/* Test hook invoked in ex_series right after emitting REC_LOSSY and before tsdb_query_values. */
extern void (*dump_test_after_lossy_rec)(tsdb *db, tsdb_sid id);
#endif

#endif
