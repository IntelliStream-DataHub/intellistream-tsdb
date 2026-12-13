// SPDX-License-Identifier: AGPL-3.0-only
//! Detects v0.12.0 `tsdb-client` APIs (`ValueType::Counter`, `series_list`, `series_flags`)
//! so `tsdb-sql` compiles cleanly against both v0.11.0 and v0.12.0 `client/rust` trees.

use std::fs;
use std::path::Path;

fn main() {
    println!("cargo::rustc-check-cfg=cfg(tsdb_v012)");

    let value_path = Path::new("../client/rust/src/value.rs");
    let cluster_path = Path::new("../client/rust/src/cluster.rs");
    println!("cargo::rerun-if-changed={}", value_path.display());
    println!("cargo::rerun-if-changed={}", cluster_path.display());

    let value_rs = fs::read_to_string(value_path).unwrap_or_default();
    let cluster_rs = fs::read_to_string(cluster_path).unwrap_or_default();

    if value_rs.contains("Counter = 5")
        && cluster_rs.contains("pub fn series_list(")
        && cluster_rs.contains("pub fn series_flags(")
    {
        println!("cargo::rustc-cfg=tsdb_v012");
    }
}
