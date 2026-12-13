// SPDX-License-Identifier: AGPL-3.0-only
//! Custom DataFusion `CatalogProvider`, `SchemaProvider` (with dynamic per-series
//! table resolution), and lightweight `pg_catalog` schema for `psql` (`\dt`, `\d`).

use std::fmt;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use datafusion::arrow::array::{ArrayRef, BooleanArray, Int16Array, Int32Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{CatalogProvider, MemTable, SchemaProvider, TableProvider};
use datafusion::common::Result as DfResult;
use datafusion::execution::context::SessionContext;
use datafusion::prelude::SessionConfig;

use crate::backend::{SeriesMeta, TsdbBackend};
use crate::tables::per_series::PerSeriesTable;
use crate::tables::points::PointsTable;
use crate::tables::series::SeriesTable;
use crate::udf::{pg_compat_udfs, time_bucket_udf};

const OID_NS_PG_CATALOG: i32 = 11;
const OID_NS_TSDB: i32 = 2200;
const OID_AM_HEAP: i32 = 2;
const OID_ROLE_TSDB: i32 = 10;

/// Schema provider for `tsdb`: serves built-in `series` and `points` tables plus
/// any existing tsdb series dynamically by name (e.g. `SELECT ts, value FROM "cpu.host1"`).
#[derive(Debug)]
pub struct TsdbSchemaProvider {
    backend: Arc<dyn TsdbBackend>,
    series_table: Arc<SeriesTable>,
    points_table: Arc<PointsTable>,
    known_series: RwLock<Vec<SeriesMeta>>,
}

impl TsdbSchemaProvider {
    pub fn new(backend: Arc<dyn TsdbBackend>) -> Self {
        let series_table = Arc::new(SeriesTable::new(Arc::clone(&backend)));
        let points_table = Arc::new(PointsTable::new(Arc::clone(&backend)));
        Self {
            backend,
            series_table,
            points_table,
            known_series: RwLock::new(Vec::new()),
        }
    }

    /// Refresh the cached list of series names so `information_schema.tables`
    /// and `pg_catalog.pg_class` reflect newly created series.
    pub async fn refresh_series_snapshot(&self) {
        if let Ok(list) = self.backend.list_series().await {
            *self.known_series.write().unwrap_or_else(|e| e.into_inner()) = list;
        }
    }

    pub fn snapshot(&self) -> Vec<SeriesMeta> {
        self.known_series.read().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

#[async_trait]
impl SchemaProvider for TsdbSchemaProvider {
    fn table_names(&self) -> Vec<String> {
        let mut names = vec!["points".to_owned(), "series".to_owned()];
        let snap = self.known_series.read().unwrap_or_else(|e| e.into_inner());
        for s in snap.iter() {
            if s.name != "points" && s.name != "series" {
                names.push(s.name.clone());
            }
        }
        names
    }

    async fn table(&self, name: &str) -> DfResult<Option<Arc<dyn TableProvider>>> {
        match name {
            "series" => Ok(Some(Arc::clone(&self.series_table) as Arc<dyn TableProvider>)),
            "points" => Ok(Some(Arc::clone(&self.points_table) as Arc<dyn TableProvider>)),
            other => match self.backend.lookup_series(other).await? {
                Some(meta) => {
                    {
                        let mut snap = self.known_series.write().unwrap_or_else(|e| e.into_inner());
                        if !snap.iter().any(|s| s.name == meta.name) {
                            snap.push(meta.clone());
                        }
                    }
                    Ok(Some(Arc::new(PerSeriesTable::new(Arc::clone(&self.backend), meta))))
                }
                None => Ok(None),
            },
        }
    }

    fn table_exist(&self, name: &str) -> bool {
        if name == "series" || name == "points" {
            return true;
        }
        let snap = self.known_series.read().unwrap_or_else(|e| e.into_inner());
        snap.iter().any(|s| s.name == name)
    }
}

/// Lightweight `pg_catalog` schema backing `psql` introspection (`\dt`, `\dn`, `\d`, etc.).
#[derive(Debug)]
struct PgCatalogSchemaProvider {
    tsdb_schema: Arc<TsdbSchemaProvider>,
}

impl PgCatalogSchemaProvider {
    fn new(tsdb_schema: Arc<TsdbSchemaProvider>) -> Self {
        Self { tsdb_schema }
    }

    fn build_pg_namespace(&self) -> DfResult<Arc<dyn TableProvider>> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("oid", DataType::Int32, false),
            Field::new("nspname", DataType::Utf8, false),
            Field::new("nspowner", DataType::Int32, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![OID_NS_PG_CATALOG, OID_NS_TSDB])) as ArrayRef,
                Arc::new(StringArray::from(vec!["pg_catalog", "tsdb"])),
                Arc::new(Int32Array::from(vec![OID_ROLE_TSDB, OID_ROLE_TSDB])),
            ],
        )?;
        Ok(Arc::new(MemTable::try_new(schema, vec![vec![batch]])?))
    }

    fn build_pg_am(&self) -> DfResult<Arc<dyn TableProvider>> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("oid", DataType::Int32, false),
            Field::new("amname", DataType::Utf8, false),
            Field::new("amtype", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![OID_AM_HEAP])) as ArrayRef,
                Arc::new(StringArray::from(vec!["heap"])),
                Arc::new(StringArray::from(vec!["t"])),
            ],
        )?;
        Ok(Arc::new(MemTable::try_new(schema, vec![vec![batch]])?))
    }

    fn build_pg_roles(&self) -> DfResult<Arc<dyn TableProvider>> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("oid", DataType::Int32, false),
            Field::new("rolname", DataType::Utf8, false),
            Field::new("rolsuper", DataType::Boolean, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![OID_ROLE_TSDB])) as ArrayRef,
                Arc::new(StringArray::from(vec!["tsdb"])),
                Arc::new(BooleanArray::from(vec![true])),
            ],
        )?;
        Ok(Arc::new(MemTable::try_new(schema, vec![vec![batch]])?))
    }

    fn build_pg_database(&self) -> DfResult<Arc<dyn TableProvider>> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("oid", DataType::Int32, false),
            Field::new("datname", DataType::Utf8, false),
            Field::new("datdba", DataType::Int32, false),
            Field::new("encoding", DataType::Int32, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![16384])) as ArrayRef,
                Arc::new(StringArray::from(vec!["tsdb"])),
                Arc::new(Int32Array::from(vec![OID_ROLE_TSDB])),
                Arc::new(Int32Array::from(vec![6])),
            ],
        )?;
        Ok(Arc::new(MemTable::try_new(schema, vec![vec![batch]])?))
    }

    fn build_pg_class(&self) -> DfResult<Arc<dyn TableProvider>> {
        let names = self.tsdb_schema.table_names();
        let n = names.len();
        let oids: Vec<i32> = (0..n).map(|i| 20000 + i as i32).collect();
        let nsp: Vec<i32> = vec![OID_NS_TSDB; n];
        let kind: Vec<&str> = vec!["r"; n];
        let owner: Vec<i32> = vec![OID_ROLE_TSDB; n];
        let am: Vec<i32> = vec![OID_AM_HEAP; n];
        let persistence: Vec<&str> = vec!["p"; n];
        let tablespace: Vec<i32> = vec![0; n];

        let schema = Arc::new(Schema::new(vec![
            Field::new("oid", DataType::Int32, false),
            Field::new("relname", DataType::Utf8, false),
            Field::new("relnamespace", DataType::Int32, false),
            Field::new("relkind", DataType::Utf8, false),
            Field::new("relowner", DataType::Int32, false),
            Field::new("relam", DataType::Int32, false),
            Field::new("relpersistence", DataType::Utf8, false),
            Field::new("reltablespace", DataType::Int32, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(oids)) as ArrayRef,
                Arc::new(StringArray::from(names)),
                Arc::new(Int32Array::from(nsp)),
                Arc::new(StringArray::from(kind)),
                Arc::new(Int32Array::from(owner)),
                Arc::new(Int32Array::from(am)),
                Arc::new(StringArray::from(persistence)),
                Arc::new(Int32Array::from(tablespace)),
            ],
        )?;
        Ok(Arc::new(MemTable::try_new(schema, vec![vec![batch]])?))
    }

    fn build_pg_tables(&self) -> DfResult<Arc<dyn TableProvider>> {
        let names = self.tsdb_schema.table_names();
        let n = names.len();
        let schema = Arc::new(Schema::new(vec![
            Field::new("schemaname", DataType::Utf8, false),
            Field::new("tablename", DataType::Utf8, false),
            Field::new("tableowner", DataType::Utf8, false),
            Field::new("tablespace", DataType::Utf8, true),
            Field::new("hasindexes", DataType::Boolean, false),
            Field::new("hasrules", DataType::Boolean, false),
            Field::new("hastriggers", DataType::Boolean, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["tsdb"; n])) as ArrayRef,
                Arc::new(StringArray::from(names)),
                Arc::new(StringArray::from(vec!["tsdb"; n])),
                Arc::new(StringArray::from(vec![None::<&str>; n])),
                Arc::new(BooleanArray::from(vec![false; n])),
                Arc::new(BooleanArray::from(vec![false; n])),
                Arc::new(BooleanArray::from(vec![false; n])),
            ],
        )?;
        Ok(Arc::new(MemTable::try_new(schema, vec![vec![batch]])?))
    }

    fn build_pg_type(&self) -> DfResult<Arc<dyn TableProvider>> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("oid", DataType::Int32, false),
            Field::new("typname", DataType::Utf8, false),
            Field::new("typnamespace", DataType::Int32, false),
            Field::new("typlen", DataType::Int16, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![16, 20, 23, 25, 700, 701, 1114, 1184])) as ArrayRef,
                Arc::new(StringArray::from(vec![
                    "bool",
                    "int8",
                    "int4",
                    "text",
                    "float4",
                    "float8",
                    "timestamp",
                    "timestamptz",
                ])),
                Arc::new(Int32Array::from(vec![OID_NS_PG_CATALOG; 8])),
                Arc::new(Int16Array::from(vec![1, 8, 4, -1, 4, 8, 8, 8])),
            ],
        )?;
        Ok(Arc::new(MemTable::try_new(schema, vec![vec![batch]])?))
    }

    fn build_pg_attribute(&self) -> DfResult<Arc<dyn TableProvider>> {
        let names = self.tsdb_schema.table_names();
        let snap = self.tsdb_schema.snapshot();
        let mut attrelid = Vec::new();
        let mut attname = Vec::new();
        let mut atttypid = Vec::new();
        let mut attnum = Vec::new();
        let mut attnotnull = Vec::new();
        let mut attisdropped = Vec::new();

        for (i, tname) in names.iter().enumerate() {
            let oid = 20000 + i as i32;
            let cols: Vec<(&str, i32, bool)> = match tname.as_str() {
                "series" => vec![("name", 25, true), ("type", 25, true), ("volume", 23, true), ("retention_ms", 20, true)],
                "points" => vec![
                    ("series", 25, true),
                    ("ts", 1114, true),
                    ("value", 701, false),
                    ("int_value", 20, false),
                    ("bool_value", 16, false),
                    ("state_value", 25, false),
                ],
                other => {
                    let val_oid = snap
                        .iter()
                        .find(|s| s.name == other)
                        .map(|s| match s.value_type {
                            crate::backend::SqlSeriesType::Float32 => 700,
                            crate::backend::SqlSeriesType::Float64 => 701,
                            crate::backend::SqlSeriesType::Int64 | crate::backend::SqlSeriesType::Counter => 20,
                            crate::backend::SqlSeriesType::Bool => 16,
                            crate::backend::SqlSeriesType::State => 25,
                        })
                        .unwrap_or(701);
                    vec![("ts", 1114, true), ("value", val_oid, false)]
                }
            };
            for (cidx, (cname, ctype, notnull)) in cols.into_iter().enumerate() {
                attrelid.push(oid);
                attname.push(cname.to_owned());
                atttypid.push(ctype);
                attnum.push((cidx + 1) as i16);
                attnotnull.push(notnull);
                attisdropped.push(false);
            }
        }

        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("attrelid", DataType::Int32, false),
            Field::new("attname", DataType::Utf8, false),
            Field::new("atttypid", DataType::Int32, false),
            Field::new("attnum", DataType::Int16, false),
            Field::new("attnotnull", DataType::Boolean, false),
            Field::new("attisdropped", DataType::Boolean, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(attrelid)) as ArrayRef,
                Arc::new(StringArray::from(attname)),
                Arc::new(Int32Array::from(atttypid)),
                Arc::new(Int16Array::from(attnum)),
                Arc::new(BooleanArray::from(attnotnull)),
                Arc::new(BooleanArray::from(attisdropped)),
            ],
        )?;
        Ok(Arc::new(MemTable::try_new(schema, vec![vec![batch]])?))
    }
}

#[async_trait]
impl SchemaProvider for PgCatalogSchemaProvider {
    fn table_names(&self) -> Vec<String> {
        vec![
            "pg_am".to_owned(),
            "pg_attribute".to_owned(),
            "pg_class".to_owned(),
            "pg_database".to_owned(),
            "pg_namespace".to_owned(),
            "pg_roles".to_owned(),
            "pg_tables".to_owned(),
            "pg_type".to_owned(),
        ]
    }

    async fn table(&self, name: &str) -> DfResult<Option<Arc<dyn TableProvider>>> {
        match name {
            "pg_namespace" => Ok(Some(self.build_pg_namespace()?)),
            "pg_am" => Ok(Some(self.build_pg_am()?)),
            "pg_roles" => Ok(Some(self.build_pg_roles()?)),
            "pg_database" => Ok(Some(self.build_pg_database()?)),
            "pg_class" => Ok(Some(self.build_pg_class()?)),
            "pg_tables" => Ok(Some(self.build_pg_tables()?)),
            "pg_type" => Ok(Some(self.build_pg_type()?)),
            "pg_attribute" => Ok(Some(self.build_pg_attribute()?)),
            _ => Ok(None),
        }
    }

    fn table_exist(&self, name: &str) -> bool {
        matches!(
            name,
            "pg_namespace"
                | "pg_am"
                | "pg_roles"
                | "pg_database"
                | "pg_class"
                | "pg_tables"
                | "pg_type"
                | "pg_attribute"
        )
    }
}

/// Top-level `tsdb` catalog registering the `tsdb` data schema and `pg_catalog`.
pub struct TsdbCatalogProvider {
    tsdb_schema: Arc<TsdbSchemaProvider>,
    pg_catalog: Arc<PgCatalogSchemaProvider>,
}

impl fmt::Debug for TsdbCatalogProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TsdbCatalogProvider").finish_non_exhaustive()
    }
}

impl TsdbCatalogProvider {
    pub fn new(backend: Arc<dyn TsdbBackend>) -> Self {
        let tsdb_schema = Arc::new(TsdbSchemaProvider::new(backend));
        let pg_catalog = Arc::new(PgCatalogSchemaProvider::new(Arc::clone(&tsdb_schema)));
        Self { tsdb_schema, pg_catalog }
    }

    pub fn tsdb_schema(&self) -> Arc<TsdbSchemaProvider> {
        Arc::clone(&self.tsdb_schema)
    }
}

impl CatalogProvider for TsdbCatalogProvider {
    fn schema_names(&self) -> Vec<String> {
        vec!["tsdb".to_owned(), "pg_catalog".to_owned()]
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        match name {
            "tsdb" | "public" => Some(Arc::clone(&self.tsdb_schema) as Arc<dyn SchemaProvider>),
            "pg_catalog" => Some(Arc::clone(&self.pg_catalog) as Arc<dyn SchemaProvider>),
            _ => None,
        }
    }
}

/// Bundle holding a DataFusion [`SessionContext`] and its [`TsdbSchemaProvider`] handle.
#[derive(Clone)]
pub struct SqlSession {
    pub ctx: SessionContext,
    pub schema: Arc<TsdbSchemaProvider>,
}

impl fmt::Debug for SqlSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SqlSession").finish_non_exhaustive()
    }
}

/// Construct a DataFusion [`SqlSession`] wired to `backend` with `tsdb` catalog/schema,
/// `information_schema`, `pg_catalog`, `time_bucket` UDF, and PostgreSQL compat UDFs.
pub fn build_session(backend: Arc<dyn TsdbBackend>) -> SqlSession {
    let config = SessionConfig::new()
        .with_default_catalog_and_schema("tsdb", "tsdb")
        .with_information_schema(true);
    let ctx = SessionContext::new_with_config(config);

    let catalog = Arc::new(TsdbCatalogProvider::new(backend));
    let schema = catalog.tsdb_schema();
    ctx.register_catalog("tsdb", catalog);

    ctx.register_udf(time_bucket_udf());
    for udf in pg_compat_udfs() {
        ctx.register_udf(udf);
    }

    SqlSession { ctx, schema }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::{MemoryTsdbBackend, SqlSeriesType, TypedValues};
    use datafusion::arrow::array::{Array, Float32Array, Float64Array, Int64Array, StringArray};

    #[tokio::test]
    async fn catalog_queries_pushdown_time_bucket_and_insert() {
        let backend = Arc::new(MemoryTsdbBackend::new());
        let cpu = backend.add_series("cpu.host1", SqlSeriesType::Float32, 0, 86_400_000, false);
        let mem = backend.add_series("mem.host1", SqlSeriesType::Float64, 0, 0, false);
        let req = backend.add_series("http.req", SqlSeriesType::Counter, 0, 0, false);

        backend
            .insert_rows(
                &cpu,
                &[1_000, 60_000, 120_000, 360_000],
                &TypedValues::Float32(vec![10.0, 20.0, 30.0, 40.0]),
                None,
            )
            .await
            .unwrap();
        backend
            .insert_rows(&mem, &[1_000, 60_000], &TypedValues::Float64(vec![1.5, 2.5]), None)
            .await
            .unwrap();
        backend
            .insert_rows(&req, &[1_000, 1_000, 60_000], &TypedValues::Counter(vec![2, 3, 7]), None)
            .await
            .unwrap();

        let session = build_session(Arc::clone(&backend) as Arc<dyn TsdbBackend>);
        session.schema.refresh_series_snapshot().await;

        // 1. series metadata table
        let batches = session
            .ctx
            .sql("SELECT name, type, volume, retention_ms FROM tsdb.series ORDER BY name")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let names = batches[0].column(0).as_any().downcast_ref::<StringArray>().unwrap();
        let types = batches[0].column(1).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(names.len(), 3);
        assert_eq!(names.value(0), "cpu.host1");
        assert_eq!(types.value(0), "float32");
        assert_eq!(names.value(1), "http.req");
        assert_eq!(types.value(1), "counter");

        // 2. Predicate pushdown on `points`: MUST only query `cpu.host1` with pushed range [60_000, 300_000)
        backend.clear_recorded_queries();
        let batches = session
            .ctx
            .sql(
                "SELECT series, ts, value FROM points \
                 WHERE series = 'cpu.host1' \
                   AND ts >= to_timestamp_millis(60000) \
                   AND ts < to_timestamp_millis(300000) \
                 ORDER BY ts",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let recorded = backend.recorded_queries();
        assert_eq!(recorded.len(), 1, "must NOT scan other series");
        assert_eq!(recorded[0].series_name, "cpu.host1");
        assert_eq!(recorded[0].range.start_ms, 60_000);
        assert_eq!(recorded[0].range.end_ms, 300_000);
        let vals = batches[0].column(2).as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(vals.len(), 2);
        assert_eq!(vals.value(0), 20.0);
        assert_eq!(vals.value(1), 30.0);

        // 3. Dynamic per-series table + BETWEEN pushdown + time_bucket GROUP BY
        backend.clear_recorded_queries();
        let batches = session
            .ctx
            .sql(
                "SELECT time_bucket('5 minutes', ts) AS bucket, AVG(value) AS avg_v, COUNT(*) AS cnt \
                 FROM \"cpu.host1\" \
                 WHERE ts BETWEEN to_timestamp_millis(0) AND to_timestamp_millis(360000) \
                 GROUP BY 1 ORDER BY 1",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let recorded = backend.recorded_queries();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].range.start_ms, 0);
        assert_eq!(recorded[0].range.end_ms, 360_001);
        let avgs = batches[0].column(1).as_any().downcast_ref::<Float64Array>().unwrap();
        let cnts = batches[0].column(2).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(avgs.len(), 2);
        assert!((avgs.value(0) - 20.0).abs() < 1e-6);
        assert_eq!(cnts.value(0), 3);
        assert!((avgs.value(1) - 40.0).abs() < 1e-6);
        assert_eq!(cnts.value(1), 1);

        // 4. INSERT INTO points + INSERT INTO per-series table
        let ins = session
            .ctx
            .sql("INSERT INTO points (series, ts, value) VALUES ('cpu.host1', to_timestamp_millis(420000), 55.5)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(ins[0].num_rows(), 1);

        let ins2 = session
            .ctx
            .sql("INSERT INTO \"cpu.host1\" (ts, value) VALUES (to_timestamp_millis(480000), 66.5)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(ins2[0].num_rows(), 1);

        let check = session
            .ctx
            .sql("SELECT value FROM \"cpu.host1\" WHERE ts >= to_timestamp_millis(400000) ORDER BY ts")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let cvals = check[0].column(0).as_any().downcast_ref::<Float32Array>().unwrap();
        assert_eq!(cvals.len(), 2);
        assert_eq!(cvals.value(0), 55.5);
        assert_eq!(cvals.value(1), 66.5);

        // 5. information_schema.tables lists built-in + dynamic series tables
        session.schema.refresh_series_snapshot().await;
        let info = session
            .ctx
            .sql("SELECT table_name FROM information_schema.tables WHERE table_schema = 'tsdb' ORDER BY table_name")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let tnames: Vec<&str> = info[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .iter()
            .flatten()
            .collect();
        assert!(tnames.contains(&"series"));
        assert!(tnames.contains(&"points"));
        assert!(tnames.contains(&"cpu.host1"));
    }

    #[tokio::test]
    async fn insert_select_and_large_multibatch_does_not_drop_rows() {
        let backend = Arc::new(MemoryTsdbBackend::new());
        let src = backend.add_series("bulk.src", SqlSeriesType::Float64, 0, 0, false);
        let _dst = backend.add_series("bulk.dst", SqlSeriesType::Float64, 0, 0, false);

        // 9,000 rows > DataFusion's 8,192 default batch_size, with target_partitions = 4.
        let n: usize = 9_000;
        let ts: Vec<i64> = (0..n).map(|i| 1_700_000_000_000 + (i as i64) * 10).collect();
        let vals: Vec<f64> = (0..n).map(|i| i as f64).collect();
        backend
            .insert_rows(&src, &ts, &TypedValues::Float64(vals), None)
            .await
            .unwrap();

        let config = SessionConfig::new()
            .with_default_catalog_and_schema("tsdb", "tsdb")
            .with_target_partitions(4)
            .with_information_schema(true);
        let ctx = SessionContext::new_with_config(config);
        let catalog = Arc::new(TsdbCatalogProvider::new(Arc::clone(&backend) as Arc<dyn TsdbBackend>));
        ctx.register_catalog("tsdb", catalog);

        // 1. Per-series INSERT ... SELECT
        let r1 = ctx
            .sql("INSERT INTO \"bulk.dst\" SELECT ts, value FROM \"bulk.src\"")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let c1 = r1[0]
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::UInt64Array>()
            .unwrap()
            .value(0);
        assert_eq!(c1, n as u64, "per-series INSERT ... SELECT must not drop any partition/rows");

        let read_dst = ctx
            .sql("SELECT COUNT(*) FROM \"bulk.dst\"")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            read_dst[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0),
            n as i64
        );

        // 2. Unified points INSERT ... SELECT
        let r2 = ctx
            .sql("INSERT INTO points (series, ts, value) SELECT 'bulk.pts', ts, value FROM \"bulk.src\"")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let c2 = r2[0]
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::UInt64Array>()
            .unwrap()
            .value(0);
        assert_eq!(c2, n as u64, "points INSERT ... SELECT must not drop any partition/rows");

        let read_pts = ctx
            .sql("SELECT COUNT(*) FROM points WHERE series = 'bulk.pts'")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            read_pts[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0),
            n as i64
        );
    }
}
