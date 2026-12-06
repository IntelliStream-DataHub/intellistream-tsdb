/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Offline cluster backup export (v0.11.0 P2; docs/design-cluster-data.md §14.2 step 4, E42).
 *
 * `tsdb cluster backup export DIR [--cluster-uuid UUID] [--id ID] [--volumes L] -o FILE`
 *
 * Turns an offline physical cluster backup (written by src/bkstore.[ch]) into a portable TSDBDUMP
 * logical export stream (docs/export-format.md, tools/dump.[ch]) without a running cluster:
 *   1. Verifies the backup via bks_verify() before creating any output or scratch files.
 *   2. Checks meta.snap version (META_SNAP_VERSION) and every volume's META/MANIFEST format version
 *      (FORMAT_VERSION), refusing on any mismatch and naming both versions.
 *   3. Per selected volume, materializes a clean read-only plain-engine scratch directory at P
 *      (young .part + decoded objects/<oid>.part as .part + WAL truncated strictly at P + dicts +
 *      FNO + rewritten MANIFEST + plain META, never .ec or replica-only files), opens it read-only,
 *      exports all series with volume path = cluster volume name, and removes the scratch directory
 *      on every exit path.
 */
#ifndef TSDB_TOOLS_BKEXPORT_H
#define TSDB_TOOLS_BKEXPORT_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

struct bkexport_opts {
    const char *dir;          /* backup target directory (required) */
    bool has_cluster_uuid;    /* true if cluster_uuid is specified */
    uint8_t cluster_uuid[16];
    bool has_backup_id;       /* true if backup_id is specified; else newest complete */
    uint64_t backup_id;
    const char *volumes;      /* comma-separated volume names or numbers (NULL/"" = all) */
    const char *out_file;     /* output file path, or "-" / NULL for stdout */
    bool force;               /* overwrite an existing FILE.partial */
    int zstd_level;           /* 0..ZSTD_maxCLevel(); < 0 selects default (1) */
    const char *scratch_root; /* optional scratch parent dir override (NULL = TMPDIR or /tmp) */
};

struct bkexport_stats {
    uint64_t backup_id;
    uint64_t volumes;
    uint64_t series;
    uint64_t rows;
    uint64_t bytes;
};

/* Runs backup export. Returns 0 on success, 1 on refusal/error, 2 on usage/argument error. */
int bkexport_run(const struct bkexport_opts *opts, struct bkexport_stats *stats_out);

/* The volumes of the backup's metadata snapshot that the backup does not hold: "name (N), ..." in `out`, their number in
 * `*nmissing` (0 for a full backup). Returns 0, or an error when the target cannot be read. */
int bkexport_missing_volumes(const char *dir, const uint8_t *want_uuid, uint64_t id, char *out, size_t cap,
                             uint32_t *nmissing);

/* CLI entry point for `tsdb cluster backup export ...` (`argv[0..argc-1]` are args after `export`). */
int bkexport_cli(int argc, char **argv);

/* Planted bugs (gated on TSDB_TEST_HOOKS; TSDB_BKEXPORT_MUTANT=NAME or tests/test_bkexport --mutant NAME). */
enum bkexport_mutant {
    BKEXP_MUT_NONE = 0,
    BKEXP_MUT_PASTP, /* bkexppastp: skips P cap when materializing WAL tail, allowing rows past P */
};

extern int bkexport_mutant;
#ifdef TSDB_TEST_HOOKS
/* Test hook: called with the target directory right after the backup verified, before anything is copied (a writer of
 * the target can change a file in that window). */
extern void (*bkexport_test_after_verify)(const char *dir);
/* Test hook: bytes materialize_file_at wrote by copying (not by hard link). */
extern uint64_t bkexport_test_copied;
#endif
int bkexport_mutant_parse(const char *name);
void bkexport_env_init(void);

#endif
