# Before 1.0: remove the reader of format-8 part headers

**Status: done.**

1. Removed the `v8_ok` branch of `part_open_as`, `PART_HDR_V8`, `PREV_FORMAT_VERSION`, `MUT_V8_HASH48`, `part->hdr_len`
   (always `sizeof(part_header)` = 48), `rewrite_alone`'s v8 test, `v8_parts_account`, `db->parts_v8` / `db->v8_meta`,
   the `parts_v8=` lines in `src/volumes.c`, `src/tierctl.c`, `src/snapshot.c`, `tools/bkexport.c`, `tools/tsdb-cli.c`,
   the v8 part branches in `src/bkstore.c` and `server/restore.c`, and `tsdb_upgrade` (`up_*` in `src/volumes.c`,
   `include/tsdb.h`, the `upgrade` CLI command, `tests/test_upgrade.c`, `tests/data/v8-fixture.tar`, and
   `tests/data/make-v8-fixture.sh`; kept `tests/data/v8-fixture.tsdbdump`). Moved the weekly `TSDB_V010_CLI` columnar
   WAL check into `tests/test_damage.c` and updated `.github/workflows/ci.yml`.
2. `part_open_as` detects a part with a format-8 header (`h.version == 8 && f.version == 8`, checked before the 48-byte
   header size floor), fails like any damaged part (`TSDB_ERR_CORRUPT`), and prints the remedy (run 0.12.x, the last
   release that reads them, until no format-8 part remains, or `tsdb DIR optimize` with it, or export with it and
   import here). Covered by `test_format8_part_refused` in `tests/test_damage.c`.
3. Documented in `docs/compatibility.md`, `CHANGELOG.md`, `docs/tier.md`, and `AGENTS.md`.
