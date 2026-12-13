// SPDX-License-Identifier: AGPL-3.0-only
//! Model Context Protocol (MCP) server crate for the `tsdb` time series database.
//!
//! Exposes `tsdb` series discovery, metadata, range queries, bucketed rollups (including TWA),
//! latest values, series creation, batch inserts, persistent counters, retention management,
//! and cluster/volume observability over standard MCP JSON-RPC 2.0 (stdio and optional HTTP/SSE).

pub mod backend;
pub mod cli;
pub mod http;
pub mod mock;
pub mod protocol;
pub mod time;
pub mod tools;
