// SPDX-License-Identifier: AGPL-3.0-only
//! Build script detecting whether the sibling `client/rust` crate provides the v0.12.0 API
//! (`ValueType::Counter`, `SERIES_UNIQUE_TS`, `series_create_ex`, `series_flags`, `series_list`,
//! `counter_add_batch`).

use std::fs;
use std::path::Path;

fn main() {
    println!("cargo::rustc-check-cfg=cfg(tsdb_v012)");

    let client_src = Path::new("../client/rust/src");
    let value_rs = client_src.join("value.rs");
    let client_rs = client_src.join("client.rs");
    println!("cargo::rerun-if-changed={}", value_rs.display());
    println!("cargo::rerun-if-changed={}", client_rs.display());

    let has_counter = fs::read_to_string(&value_rs).map(|s| s.contains("Counter = 5")).unwrap_or(false);
    let has_v012_methods = fs::read_to_string(&client_rs)
        .map(|s| {
            s.contains("pub fn series_list(")
                && s.contains("pub fn series_create_ex(")
                && s.contains("pub fn series_flags(")
                && s.contains("pub fn counter_add_batch(")
        })
        .unwrap_or(false);

    if has_counter && has_v012_methods {
        println!("cargo::rustc-cfg=tsdb_v012");
    }
}
