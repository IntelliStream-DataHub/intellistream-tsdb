// SPDX-License-Identifier: AGPL-3.0-only
//! The Rust declarations must lay out every struct exactly as the C compiler does.

use std::mem::{offset_of, size_of};
use tsdb_sys::*;

#[test]
fn structs_match_the_c_header() {
    macro_rules! layout {
        ($($t:ident { $($f:ident),* })*) => {{
            let mut v = Vec::new();
            $(
                v.push((stringify!($t), "sizeof", size_of::<$t>()));
                $(v.push((stringify!($t), stringify!($f), offset_of!($t, $f)));)*
            )*
            v
        }};
    }
    let mut rust = layout! {
        tsdb_options { partition_ms, granule_rows, zstd_level, value_codec, fsync, merge_threads, query_threads,
            buffer_rows, flush_interval_ms, wal_sync_ms, wal_max_batch_rows, max_part_bytes, read_only, follow,
            refresh_ms, merge_idle_s, obsolete_part_lifetime_s, verify_checksums, retention_merge_s, clock_ms,
            clock_arg, create_volumes, request_threads, partition_classes, pin_index, insert_zstd_level,
            stats, stats_sweep_mb_s, latest_cache,
            stats_recompute_s, stats_resident_s, tenants, ntenants }
        tsdb_values { type_, values, valid }
        tsdb_points { ts, values, n, cap }
        tsdb_bucket { start, count, sum, min, max, isum, imin, imax }
        tsdb_query_opts { order, limit, flags, filter }
        tsdb_group { unit, count, timezone }
        tsdb_spread_bucket { b, range, var_pop, var_samp, stddev_pop, stddev_samp }
        tsdb_twa_opts { method, max_gap_ms, order, limit, no_stats, flags }
        tsdb_twa_bucket { start, twa, area, covered_ms, count }
        tsdb_query_stats { elapsed_s, rows, rows_decoded, rows_from_stats, memtable_rows, bytes, bytes_read, parts,
            granules, granules_from_stats, result_rows, max_abs_error, max_rel_error, lossy_flags, lossy_pad_,
            rows_from_summary, granules_from_summary }
        tsdb_stats { parts, partitions, rows, bytes, merges, merged_rows, passthrough_granules, memtable_rows,
            broken_parts, follow_errors }
        tsdb_part_info { name, partition, min_ts, max_ts, rows, bytes, granules, level, created_s, written_s, cls,
            start_ms, end_ms }
        tsdb_multi_query { kind, start, end, starts, ends, opts, interval_ms, intervals, group, bounds, nbounds,
            trim, threshold, twa, resample }
        tsdb_series_result { index, series, status, last, n, ts, values, buckets }
        tsdb_multi_opts { threads, max_rows, max_held_bytes, cancelled, on_wait, budget_take, budget_give,
            on_deferred, hook_ctx }
        tsdb_latest_result { status, kind, type_, ts, v }
        tsdb_latest_opts { end, ends, with_nulls, threads }
        tsdb_series_stat { status, cls, type_, flags, rows, nulls, memtable_rows, logical_bytes, ts_bytes, value_bytes,
            index_bytes, tomb_bytes, parts, partitions, granules, full_granules, first_ts, last_ts, last_write_ms,
            resident_bytes, reads_est, reads_err, writes_est, writes_err, live_rows }
        tsdb_tenant_stats { flags, generation, list_hash, series, series_created, active_series_cur,
            active_series_prev, rows, nulls, logical_bytes, ts_bytes, value_bytes, index_bytes, granules,
            ingested_rows, ingested_bytes, merged_rows, merge_removed_rows, retention_dropped_rows, resident_bytes,
            stale_s }
        tsdb_hot { id, estimate, error }
        tsdb_latest_stats { table, searched, floor_reads, fills_stored, fills_refused, unknown, table_bytes, capped,
            enabled }
        tsdb_lossy { mode, exp, band, from_ts, max_gap_ms }
        tsdb_summary_policy { summarize_after_ms, interval_ms }
        tsdb_summary_rule { id, volume, flags, sel_kind, first_id, policy, pattern }
        tsdb_value_filter { kind, min, max, imin, imax }
        tsdb_first_last_bucket { b, first_ts, last_ts, first, last, ifirst, ilast }
        tsdb_resample_opts { method, max_gap_ms, order, limit, flags }
        tsdb_feed_cursor { feed_id, event, check, volume }
        tsdb_feed_selector { kind, pattern }
        tsdb_feed_opts { ids, nids, selectors, nselectors, volumes, nvolumes, cursors, ncursors, flags, accept,
            accept_ctx }
        tsdb_feed_event { kind, origin, status, value_type, volume, check, feed_id, event, group_last,
            commit_ms, series, name, n, ts, values, start, end, limit_ms, series_flags, reserved }
        tsdb_feed_options { retention_s, max_bytes, min_free_pct }
        tsdb_feed_info { on, feed_id, retention_s, min_free_pct, max_bytes, floor_event, retained_segments,
            retained_bytes, last_event }
    };
    rust.push(("tsdb_type", "sizeof", size_of::<tsdb_type>()));
    rust.push(("tsdb_order", "sizeof", size_of::<tsdb_order>()));
    rust.push(("tsdb_unit", "sizeof", size_of::<tsdb_unit>()));
    rust.push(("tsdb_twa_method", "sizeof", size_of::<tsdb_twa_method>()));
    rust.push(("tsdb_filter_kind", "sizeof", size_of::<tsdb_filter_kind>()));
    rust.push(("tsdb_resample_method", "sizeof", size_of::<tsdb_resample_method>()));
    rust.push(("tsdb_lossy_mode", "sizeof", size_of::<tsdb_lossy_mode>()));
    let c = unsafe {
        let mut n = 0;
        let p = layout::tsdb_sys_layout(&mut n);
        std::slice::from_raw_parts(p, n).to_vec()
    };
    assert_eq!(c.len(), rust.len(), "layout.c and this test list different fields");
    for ((t, f, r), c) in rust.iter().zip(&c) {
        assert_eq!(r, c, "{t}.{f}: Rust {r}, C {c}");
    }
}

#[test]
fn engine_is_linked() {
    let mut o = tsdb_options::default();
    unsafe { tsdb_options_init(&mut o) };
    assert_eq!(o.granule_rows, 8192);
    let level = unsafe { std::ffi::CStr::from_ptr(tsdb_simd_level()) };
    assert!(!level.to_bytes().is_empty());
    eprintln!("simd level: {}", level.to_string_lossy());
}

/// The offsets above only cover the fields listed; a field the header gained (in the middle, at the end, or in
/// what was padding) must be listed too, or the engine reads past the Rust struct or into its padding.
#[test]
fn every_field_of_the_header_is_listed() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let header = std::fs::read_to_string(root.join("../../include/tsdb.h")).unwrap();
    let layout = std::fs::read_to_string(root.join("layout.c")).unwrap();
    let header = strip_comments(&header);
    let mut structs: Vec<&str> = Vec::new();
    for t in layout.split("S(").skip(1).filter_map(|s| s.split(')').next()) {
        if !structs.contains(&t) && header.contains(&format!("typedef struct {t} {{")) {
            structs.push(t);
        }
    }
    assert!(structs.len() >= 8, "found only {structs:?} in layout.c");
    for t in structs {
        let start = header.find(&format!("typedef struct {t} {{")).unwrap();
        let body = &header[start..];
        let body = &body[body.find('{').unwrap() + 1..body.find(&format!("}} {t};")).unwrap()];
        let mut fields = Vec::new();
        for decl in body.split(';').map(str::trim).filter(|d| !d.is_empty()) {
            if let Some(fp) = decl.find("(*") {
                // a function pointer: int64_t (*name)(args)
                fields.push(decl[fp + 2..decl[fp..].find(')').unwrap() + fp].to_string());
                continue;
            }
            let decl = decl.split('[').next().unwrap(); // char name[256]
            // "uint64_t a, b": the names start after the last blank or '*' of the first declarator
            let first = decl.split(',').next().unwrap();
            let names = &decl[first.rfind(|c: char| c.is_whitespace() || c == '*').unwrap() + 1..];
            fields.extend(names.split(',').map(|n| n.trim().trim_start_matches('*').to_string()));
        }
        for f in &fields {
            assert!(layout.contains(&format!("O({t}, {f})")), "{t}.{f} is in tsdb.h but not in layout.c (nor in Rust)");
        }
    }
}

fn strip_comments(s: &str) -> String {
    let mut out = String::new();
    let mut rest = s;
    while let Some(i) = rest.find("/*") {
        out.push_str(&rest[..i]);
        rest = &rest[i + rest[i..].find("*/").unwrap() + 2..];
    }
    out.push_str(rest);
    out.lines().map(|l| l.split("//").next().unwrap()).collect::<Vec<_>>().join("\n")
}

/// tsdb_series_result kept its size when its id became 64 bits while status and last moved, so a size check
/// alone passes with the old declaration: the offsets are pinned here as well (LP64).
#[test]
#[cfg(target_pointer_width = "64")]
fn series_result_has_a_64_bit_id() {
    assert_eq!(size_of::<tsdb_sid>(), 8);
    assert_eq!(offset_of!(tsdb_series_result, series), 8);
    assert_eq!(offset_of!(tsdb_series_result, status), 16);
    assert_eq!(offset_of!(tsdb_series_result, last), 20);
    assert_eq!(size_of::<tsdb_series_result>(), 72);
}

/// The crate is written for one ABI: its constant must match the header and the library it links.
#[test]
fn abi_version_matches_the_header_and_the_library() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let header = std::fs::read_to_string(root.join("../../include/tsdb.h")).unwrap();
    let line = header.lines().find(|l| l.starts_with("#define TSDB_ABI_VERSION ")).expect("TSDB_ABI_VERSION");
    let v: std::ffi::c_int = line.split_whitespace().nth(2).unwrap().parse().unwrap();
    assert_eq!(v, TSDB_ABI_VERSION);
    assert_eq!(unsafe { tsdb_abi_version() }, TSDB_ABI_VERSION);
}
