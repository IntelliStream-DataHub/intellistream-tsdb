// SPDX-License-Identifier: AGPL-3.0-only
//! Dynamic per-series table (`SELECT ts, value FROM "cpu.host1"`) with timestamp
//! predicate pushdown and `INSERT INTO "<series>"` DML support.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result as DfResult, exec_err};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::{Distribution, PhysicalExpr};
use datafusion::physical_plan::distribution_requirements::InputDistributionRequirements;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties};
use futures::{StreamExt, stream};

use crate::backend::{SeriesMeta, SqlSeriesType, TsdbBackend, TypedValues};
use crate::pushdown::{PerSeriesPushdown, classify_per_series_filter, extract_per_series_pushdown};
use crate::tables::{
    extract_opt_bool, extract_opt_f64, extract_opt_i64, extract_opt_str, extract_ts_ms, insert_count_batch,
    insert_count_schema, single_partition_properties,
};
use crate::types::{per_series_table_schema, rows_to_per_series_batch};

/// Dynamic `TableProvider` backed by a single tsdb series: `(ts TIMESTAMP_MS, value <typed>)`.
#[derive(Debug)]
pub struct PerSeriesTable {
    backend: Arc<dyn TsdbBackend>,
    meta: SeriesMeta,
    schema: SchemaRef,
}

impl PerSeriesTable {
    pub fn new(backend: Arc<dyn TsdbBackend>, meta: SeriesMeta) -> Self {
        let schema = per_series_table_schema(meta.value_type);
        Self { backend, meta, schema }
    }
}

#[async_trait]
impl TableProvider for PerSeriesTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> DfResult<Vec<TableProviderFilterPushDown>> {
        Ok(filters.iter().map(|f| classify_per_series_filter(f)).collect())
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let proj: Vec<usize> = match projection {
            Some(p) => p.to_vec(),
            None => (0..self.schema.fields().len()).collect(),
        };
        let projected_schema = Arc::new(self.schema.project(&proj)?);
        let pushdown = extract_per_series_pushdown(filters);
        let properties = single_partition_properties(Arc::clone(&projected_schema));
        Ok(Arc::new(PerSeriesScanExec {
            backend: Arc::clone(&self.backend),
            meta: self.meta.clone(),
            projected_schema,
            projection: proj,
            pushdown,
            limit,
            properties,
        }))
    }

    async fn insert_into(
        &self,
        _state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        if insert_op != InsertOp::Append {
            return exec_err!("only INSERT INTO (append) is supported for series '{}'", self.meta.name);
        }
        let properties = single_partition_properties(insert_count_schema());
        Ok(Arc::new(PerSeriesInsertExec {
            backend: Arc::clone(&self.backend),
            meta: self.meta.clone(),
            input,
            properties,
        }))
    }
}

#[derive(Debug)]
struct PerSeriesScanExec {
    backend: Arc<dyn TsdbBackend>,
    meta: SeriesMeta,
    projected_schema: SchemaRef,
    projection: Vec<usize>,
    pushdown: PerSeriesPushdown,
    limit: Option<usize>,
    properties: Arc<PlanProperties>,
}

impl DisplayAs for PerSeriesScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "PerSeriesScanExec: series={}, range=[{}, {}), projection={:?}, limit={:?}",
            self.meta.name, self.pushdown.range.start_ms, self.pushdown.range.end_ms, self.projection, self.limit
        )
    }
}

impl ExecutionPlan for PerSeriesScanExec {
    fn name(&self) -> &str {
        "PerSeriesScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(self: Arc<Self>, _children: Vec<Arc<dyn ExecutionPlan>>) -> DfResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn execute(&self, _partition: usize, _context: Arc<TaskContext>) -> DfResult<SendableRecordBatchStream> {
        let backend = Arc::clone(&self.backend);
        let meta = self.meta.clone();
        let schema = Arc::clone(&self.projected_schema);
        let projection = self.projection.clone();
        let pushdown = self.pushdown;
        let limit = self.limit;

        let fut = async move {
            if pushdown.range.is_empty() || limit == Some(0) {
                let empty = crate::backend::SeriesRows::empty(meta.value_type);
                return rows_to_per_series_batch(backend.as_ref(), &meta, &empty, Some(&projection)).await;
            }
            let effective_limit = if pushdown.all_exact { limit.map(|l| l as u64) } else { None };
            let range = pushdown.range.to_query_range(effective_limit);
            let rows = backend.query_rows(&meta, range).await?;
            rows_to_per_series_batch(backend.as_ref(), &meta, &rows, Some(&projection)).await
        };

        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream::once(fut))))
    }
}

#[derive(Debug)]
struct PerSeriesInsertExec {
    backend: Arc<dyn TsdbBackend>,
    meta: SeriesMeta,
    input: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
}

impl DisplayAs for PerSeriesInsertExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PerSeriesInsertExec: series={}", self.meta.name)
    }
}

impl ExecutionPlan for PerSeriesInsertExec {
    fn name(&self) -> &str {
        "PerSeriesInsertExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        InputDistributionRequirements::new(vec![Distribution::SinglePartition])
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> DfResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return exec_err!("PerSeriesInsertExec requires exactly 1 child");
        }
        Ok(Arc::new(Self {
            backend: Arc::clone(&self.backend),
            meta: self.meta.clone(),
            input: Arc::clone(&children[0]),
            properties: Arc::clone(&self.properties),
        }))
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> DfResult<SendableRecordBatchStream> {
        if partition != 0 {
            return exec_err!(
                "PerSeriesInsertExec only supports single-partition execution (got partition {partition})"
            );
        }
        let backend = Arc::clone(&self.backend);
        let meta = self.meta.clone();
        let input = Arc::clone(&self.input);
        let ctx = Arc::clone(&context);

        let fut = async move {
            let mut ts = Vec::new();
            let mut valid = Vec::new();
            let mut has_null = false;

            let mut f32s = Vec::new();
            let mut f64s = Vec::new();
            let mut i64s = Vec::new();
            let mut bools = Vec::new();
            let mut state_names: Vec<Option<String>> = Vec::new();

            let n_parts = input.output_partitioning().partition_count().max(1);
            for p in 0..n_parts {
                let mut stream = input.execute(p, Arc::clone(&ctx))?;
                while let Some(batch) = stream.next().await {
                    let batch = batch?;
                    if batch.num_columns() < 2 {
                        return exec_err!(
                            "PerSeriesInsertExec expected 2 columns (ts, value), got {}",
                            batch.num_columns()
                        );
                    }
                    let col_ts = batch.column(0);
                    let col_val = batch.column(1);
                    for row in 0..batch.num_rows() {
                        ts.push(extract_ts_ms(col_ts.as_ref(), row)?);
                        match meta.value_type {
                            SqlSeriesType::Float32 => match extract_opt_f64(col_val.as_ref(), row)? {
                                Some(v) => { f32s.push(v as f32); valid.push(true); }
                                None => { f32s.push(0.0); valid.push(false); has_null = true; }
                            },
                            SqlSeriesType::Float64 => match extract_opt_f64(col_val.as_ref(), row)? {
                                Some(v) => { f64s.push(v); valid.push(true); }
                                None => { f64s.push(0.0); valid.push(false); has_null = true; }
                            },
                            SqlSeriesType::Int64 | SqlSeriesType::Counter => match extract_opt_i64(col_val.as_ref(), row)? {
                                Some(v) => { i64s.push(v); valid.push(true); }
                                None => { i64s.push(0); valid.push(false); has_null = true; }
                            },
                            SqlSeriesType::Bool => match extract_opt_bool(col_val.as_ref(), row)? {
                                Some(v) => { bools.push(v); valid.push(true); }
                                None => { bools.push(false); valid.push(false); has_null = true; }
                            },
                            SqlSeriesType::State => {
                                let name = extract_opt_str(col_val.as_ref(), row)?;
                                if name.is_none() {
                                    has_null = true;
                                    valid.push(false);
                                } else {
                                    valid.push(true);
                                }
                                state_names.push(name);
                            }
                        }
                    }
                }
            }

            let count = ts.len() as u64;
            if !ts.is_empty() {
                let tv = match meta.value_type {
                    SqlSeriesType::Float32 => TypedValues::Float32(f32s),
                    SqlSeriesType::Float64 => TypedValues::Float64(f64s),
                    SqlSeriesType::Int64 => TypedValues::Int64(i64s),
                    SqlSeriesType::Bool => TypedValues::Bool(bools),
                    SqlSeriesType::State => {
                        let mut codes = Vec::with_capacity(state_names.len());
                        for opt_name in state_names {
                            match opt_name {
                                Some(name) => codes.push(backend.ensure_state(meta.id, &name).await?),
                                None => codes.push(0),
                            }
                        }
                        TypedValues::State(codes)
                    }
                    SqlSeriesType::Counter => TypedValues::Counter(i64s),
                };
                backend
                    .insert_rows(&meta, &ts, &tv, has_null.then_some(&valid))
                    .await?;
            }
            insert_count_batch(count)
        };

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            insert_count_schema(),
            stream::once(fut),
        )))
    }
}
