// SPDX-License-Identifier: AGPL-3.0-only
//! PostgreSQL-compatible SQL server for `tsdb`, powered by Apache DataFusion and `pgwire`.

pub mod backend;
pub mod catalog;
pub mod pushdown;
pub mod server;
pub mod tables;
pub mod types;
pub mod udf;

pub use backend::{BackendError, LiveTsdbBackend, MemoryTsdbBackend, SeriesMeta, SqlSeriesType, TsdbBackend, TsdbConfig};
pub use catalog::{SqlSession, TsdbCatalogProvider, TsdbSchemaProvider, build_session};
pub use server::{BackendSource, SqlServer};
